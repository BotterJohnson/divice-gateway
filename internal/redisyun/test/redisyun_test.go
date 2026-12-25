// 本文件对 redisyun 进行端到端集成测试，覆盖 UDP 收发、双库 Redis、异步 HTTP 回调与中转。
package redisyun_test

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"gateway-szld/internal/redisclient"
	"gateway-szld/internal/redisyun/gateway"
	"gateway-szld/internal/redisyun/protocol"
	"gateway-szld/internal/redisyun/store"
	"gateway-szld/internal/redisyun/udp"

	"github.com/alicebob/miniredis/v2"
)

// capturedCallback 同时保留原始请求体和解析后的参数，用于核对 PHP 表单兼容性。
type capturedCallback struct {
	Path    string
	Body    string
	Values  url.Values
	EventID string
}

// newTestEnv 用独立 Redis、HTTP 接收器与临时 UDP 端口启动真实处理链路。
// 返回的锁保护回调记录，因为 HTTP worker 会继续异步写入。
func newTestEnv(t *testing.T, echoUnknown bool, withRelay bool) (*udp.Server, *miniredis.Miniredis, *[]capturedCallback, *sync.Mutex, context.CancelFunc) {
	t.Helper()
	return newConfiguredTestEnv(t, echoUnknown, withRelay, false)
}

// newConfiguredTestEnv 可选开启定位，其他用例沿用原有回调和关闭定位的默认配置。
func newConfiguredTestEnv(t *testing.T, echoUnknown, withRelay, locations bool) (*udp.Server, *miniredis.Miniredis, *[]capturedCallback, *sync.Mutex, context.CancelFunc) {
	t.Helper()

	mr := miniredis.RunT(t)

	var mu sync.Mutex
	var captured []capturedCallback
	// 复用测试接收器，定位需返回业务回执，其他回调沿用原响应。
	cbServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bodyBytes, _ := io.ReadAll(r.Body)
		body := string(bodyBytes)
		vals, _ := url.ParseQuery(body)
		mu.Lock()
		captured = append(captured, capturedCallback{
			Path:    r.URL.Path,
			Body:    body,
			Values:  vals,
			EventID: r.Header.Get("X-Gateway-Event-Id"),
		})
		mu.Unlock()
		if r.URL.Path == locationPath {
			if !locations || r.Header.Get("X-Location-Token") != testLocationToken {
				t.Error("定位鉴权异常")
				w.WriteHeader(403)
				return
			}
			_, _ = fmt.Fprintf(w, `{"code":1,"data":{"event_id":%q,"result":"changed"}}`, r.Header.Get("X-Gateway-Event-Id"))
			return
		}
		if r.Header.Get("X-Location-Token") != "" {
			t.Error("普通回调不应携带定位令牌")
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(cbServer.Close)

	ctx, cancel := context.WithCancel(context.Background())

	mainRedis, err := redisclient.NewRedisUtil(ctx, redisclient.RedisConfig{Addr: mr.Addr(), DB: 0})
	if err != nil {
		cancel()
		t.Fatalf("连接 miniredis DB 0 失败: %v", err)
	}
	// 释放测试主库连接。
	t.Cleanup(func() { _ = mainRedis.Close() })

	deviceRedis, err := redisclient.NewRedisUtil(ctx, redisclient.RedisConfig{Addr: mr.Addr(), DB: 12})
	if err != nil {
		cancel()
		t.Fatalf("连接 miniredis DB 12 失败: %v", err)
	}
	// 释放测试设备状态库连接。
	t.Cleanup(func() { _ = deviceRedis.Close() })

	cfg := gateway.Config{
		UDPAddr:                "127.0.0.1:0",
		Shards:                 4,
		ShardQueueSize:         64,
		DevicePrefix:           "gdnjzncdxt_",
		RedisTimeout:           2 * time.Second,
		CallbackURL:            cbServer.URL,
		CallbackHost:           "cbd.cbdjj.com",
		CallbackDialTimeout:    2 * time.Second,
		CallbackRequestTimeout: 3 * time.Second,
		CriticalQueueSize:      128,
		CriticalWorkers:        4,
		DynamicMaxInFlight:     2,
		DynamicMaxQueued:       32,
		HeartbeatQueueSize:     128,
		HeartbeatWorkers:       4,
		LogLevel:               slog.LevelWarn,
		EchoUnknownPacket:      echoUnknown,
		ShutdownTimeout:        3 * time.Second,
	}
	if locations {
		cfg.LocationURL = cbServer.URL + locationPath
		cfg.LocationToken = testLocationToken
		cfg.OutboxPollInterval = 10 * time.Millisecond
		cfg.CoalesceHeartbeat = true
	}
	if withRelay {
		cfg.RelayHost = "127.0.0.1"
		cfg.RelayBind = "127.0.0.1"
		cfg.RelayPort = 0
		cfg.RelaySecret = "test-secret"
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelWarn}))
	st := store.NewStore(mainRedis, deviceRedis, cfg.DevicePrefix, cfg.RedisTimeout)
	srv, err := gateway.StartServer(ctx, cfg, st, logger)
	if err != nil {
		cancel()
		t.Fatalf("启动 redisyun 服务失败: %v", err)
	}
	// 先停止接收，再限时排空回调。
	t.Cleanup(func() {
		cancel()
		drainCtx, drainCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer drainCancel()
		_ = srv.Shutdown(drainCtx)
	})

	return srv, mr, &captured, &mu, cancel
}

// buildDevicePacket 按设备上报格式编码帧，声明长度覆盖两字节指令和业务载荷。
func buildDevicePacket(addrType byte, addrHex string, cmdHigh, cmdLow byte, body []byte) []byte {
	addrBytes, err := hex.DecodeString(addrHex)
	if err != nil {
		panic(err)
	}
	declaredLen := uint16(2 + len(body))
	frame := make([]byte, 0, 6+len(addrBytes)+4+len(body)+2)
	frame = append(frame, 0x3A, 0xA3, 0x00, 0x00, 0x00, addrType)
	frame = append(frame, addrBytes...)
	frame = binary.BigEndian.AppendUint16(frame, declaredLen)
	frame = append(frame, cmdHigh, cmdLow)
	frame = append(frame, body...)
	return protocol.AppendCRC16(frame) //预留2 cap 做crc校验
}

func sendUDPAndReadReply(t *testing.T, target *net.UDPAddr, payload []byte) []byte {
	t.Helper()
	conn, err := net.DialUDP("udp4", nil, target)
	if err != nil {
		t.Fatalf("DialUDP 失败: %v", err)
	}
	defer conn.Close()

	if _, err := conn.Write(payload); err != nil {
		t.Fatalf("Write UDP 失败: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 2048)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("等待 UDP 应答失败: %v", err)
	}
	return buf[:n]
}

// waitFor 有界轮询异步回调或 Redis 副作用，避免断言依赖固定调度时延。
func waitFor(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("等待条件超时: %s", desc)
}

// TestLogonAndHeartbeatFlow 验证登录缓存的机型用于后续心跳解析，设备状态来自另一 Redis 逻辑库。
func TestLogonAndHeartbeatFlow(t *testing.T) {
	srv, mr, captured, mu, _ := newTestEnv(t, false, false)
	const macno = "0862813083763345"

	// 1. 登录报文（09 01）：mtype = 000c（床垫）
	logonBody := make([]byte, 46)
	logonBody[2] = 0x00
	logonBody[3] = 0x0C
	binary.BigEndian.PutUint32(logonBody[4:8], 102)
	binary.BigEndian.PutUint32(logonBody[8:12], 1)
	copy(logonBody[12:20], []byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88})
	copy(logonBody[26:46], []byte("89860401102030405060"))

	logonPkt := buildDevicePacket(0x06, macno, 0x09, 0x01, logonBody)
	reply := sendUDPAndReadReply(t, srv.Addr(), logonPkt)
	wantReply := protocol.BuildLogonReply(logonPkt[:14])
	if hex.EncodeToString(reply) != hex.EncodeToString(wantReply) {
		t.Fatalf("登录应答不匹配: got=%x want=%x", reply, wantReply)
	}

	// 验证 DB 0 写入了 :COM、_is_first_login、_mtype
	if got, err := mr.Get(macno + "_is_first_login"); err != nil || got != "1" {
		t.Fatalf("_is_first_login 异常: got=%q err=%v", got, err)
	}
	if got, err := mr.Get(macno + "_mtype"); err != nil || got != "000c" {
		t.Fatalf("_mtype 异常: got=%q err=%v", got, err)
	}
	if !mr.Exists(macno + ":COM") {
		t.Fatalf("缺少 %s:COM", macno)
	}

	// 2. 在 DB 12 写入设备状态 disable
	mr.Select(12)
	_ = mr.Set("gdnjzncdxt_"+macno, "disable")
	mr.Select(0)

	// 3. 发送床垫扩展心跳（09 02，总长 >= 126，addrLen+18=26 字节为 0x09）
	beatBody := make([]byte, 120)
	// data[26] 对应 body[26-18] = body[8]
	beatBody[8] = 0x09
	// heartbeatDataStart=29 对应 body[29-18] = body[11]
	base := 11
	beatBody[base] = 0x05 // mattress_flag bit0=1, bit2=1
	beatBody[base+1] = 1  // status
	beatBody[base+2] = 3  // s_min
	beatBody[base+3] = 45 // s_sec
	binary.BigEndian.PutUint32(beatBody[base+4:base+8], 9999)
	copy(beatBody[base+12:base+26], []byte("22.5431"))
	copy(beatBody[base+26:base+40], []byte("114.0579"))
	beatBody[base+50] = 0x01
	beatBody[base+51] = 0x02
	beatBody[base+52] = 0x00
	beatBody[base+53] = 0x0C // dev_type = 000c
	beatBody[base+54+7] = 38 // top_left.temp = 38

	beatPkt := buildDevicePacket(0x06, macno, 0x09, 0x02, beatBody)
	beatReply := sendUDPAndReadReply(t, srv.Addr(), beatPkt)
	if len(beatReply) != 14+5+7+1+2 {
		t.Fatalf("心跳应答长度错误: got=%d", len(beatReply))
	}
	// 状态高 4 位应为 1（disable）
	statusWeekByte := beatReply[len(beatReply)-3]
	if statusWeekByte>>4 != 1 {
		t.Fatalf("心跳状态高 4 位应为 1(disable)，实际=%d", statusWeekByte>>4)
	}
	// CRC 校验必须通过
	if protocol.CRC16(beatReply[:len(beatReply)-2]) != binary.BigEndian.Uint16(beatReply[len(beatReply)-2:]) {
		t.Fatalf("心跳应答 CRC16 错误")
	}

	// 验证异步回调包含 logon 和 beat_matt（且含嵌套表单字段）
	waitFor(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(*captured) >= 2
	}, "等待 logon 与 beat_matt 回调")

	mu.Lock()
	var sawLogon, sawBeatMatt bool
	for _, cb := range *captured {
		if cb.Path == "/api/device/notify/type/logon" && cb.Values.Get("macno") == macno {
			sawLogon = true
		}
		if cb.Path == "/api/device/notify/type/beat_matt" && cb.Values.Get("mattress[top_left][temp]") == "38" && cb.Values.Get("mattress_flag[0]") == "1" {
			sawBeatMatt = true
		}
	}
	mu.Unlock()
	if !sawLogon || !sawBeatMatt {
		t.Fatalf("回调缺失: sawLogon=%v sawBeatMatt=%v", sawLogon, sawBeatMatt)
	}
}

// TestCombinedLogonAndHeartbeat 验证同一数据报的登录与心跳按顺序 ACK，并分别投递回调。
func TestCombinedLogonAndHeartbeat(t *testing.T) {
	srv, _, captured, mu, _ := newTestEnv(t, false, false)
	const macno = "0862813083763345"
	logonBody := make([]byte, 26)
	binary.BigEndian.PutUint16(logonBody[2:4], 0x8003)
	logon := buildDevicePacket(0x06, macno, 0x09, 0x01, logonBody)
	beatBody := make([]byte, 65)
	beatBody[8] = 9
	beat := buildDevicePacket(0x06, macno, 0x09, 0x02, beatBody)

	conn, err := net.DialUDP("udp4", nil, srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write(append(logon, beat...)); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 128)
	for _, cmd := range []string{"0901", "0902"} {
		n, err := conn.Read(buf)
		if err != nil {
			t.Fatalf("等待 %s 应答: %v", cmd, err)
		}
		hdr, err := protocol.ParseFrameHeader(buf[:n])
		if err != nil || !hdr.CRCMatch || hdr.CmdHex != cmd {
			t.Fatalf("%s 应答异常: %x, err=%v", cmd, buf[:n], err)
		}
	}

	waitFor(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		var sawLogon, sawBeat bool
		for _, cb := range *captured {
			switch cb.Path {
			case "/api/device/notify/type/logon":
				sawLogon = cb.Values.Get("mtype") == "8003" && cb.Values.Has("ccid") && cb.Values.Get("ccid") == ""
			case "/api/device/notify/type/beat":
				sawBeat = cb.Values.Get("macno") == macno
			}
		}
		return sawLogon && sawBeat
	}, "等待无 CCID 登录和心跳回调")
}

// TestOnlineReplyAndRelay 验证交易应答的回调和 ACK，以及中转下行使用主 UDP 源端口。
func TestOnlineReplyAndRelay(t *testing.T) {
	srv, mr, captured, mu, _ := newTestEnv(t, false, true)
	const macno = "0862813083763345"

	// 预先写入 :response_12345 和动态回调 :start
	var dynHit sync.WaitGroup
	dynHit.Add(1)
	var dynVals url.Values
	dynServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		dynVals, _ = url.ParseQuery(string(b))
		w.WriteHeader(http.StatusOK)
		dynHit.Done()
	}))
	defer dynServer.Close()

	_ = mr.Set(macno+":response_12345", "1")
	_ = mr.Set(macno+":start", `{"url":"`+dynServer.URL+`/cb/start","sign":"abc"}`)

	// 1. 09C0 交易开始应答（subType=1）
	c0Body := make([]byte, 12)
	c0Body[0] = 1
	c0Body[2] = 1 // status
	binary.BigEndian.PutUint32(c0Body[3:7], 12345)
	binary.BigEndian.PutUint32(c0Body[7:11], 67890)
	c0Pkt := buildDevicePacket(0x06, macno, 0x09, 0xC0, c0Body)

	conn, err := net.DialUDP("udp4", nil, srv.Addr())
	if err != nil {
		t.Fatalf("DialUDP 失败: %v", err)
	}
	defer conn.Close()
	_, _ = conn.Write(c0Pkt)

	waitFor(t, 2*time.Second, func() bool {
		return !mr.Exists(macno + ":response_12345")
	}, "等待删除 :response_12345")

	done := make(chan struct{})
	go func() {
		dynHit.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("等待动态 start 回调超时")
	}
	if dynVals.Get("data[sysnum]") != "12345" || dynVals.Get("data[sign]") != "abc" || dynVals.Get("data[mactype]") != "start" {
		t.Fatalf("动态 start 回调参数异常: %v", dynVals)
	}

	// 2. 09C1 新版停止应答，应回复 09C101 + sysnum + A3 + CRC16
	c1Body := make([]byte, 6)
	c1Body[0] = 1
	binary.BigEndian.PutUint32(c1Body[1:5], 7788)
	c1Body[5] = 0x0A
	c1Pkt := buildDevicePacket(0x06, macno, 0x09, 0xC1, c1Body)
	c1Reply := sendUDPAndReadReply(t, srv.Addr(), c1Pkt)
	wantC1 := protocol.BuildOnlineReplyNewAck(c1Pkt[:14], 7788)
	if hex.EncodeToString(c1Reply) != hex.EncodeToString(wantC1) {
		t.Fatalf("09C1 应答不匹配: got=%x want=%x", c1Reply, wantC1)
	}
	waitFor(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, cb := range *captured {
			if cb.Path == "/api/device/notify/type/stop" && cb.Values.Get("data[sysnum]") == "7788" {
				return true
			}
		}
		return false
	}, "等待 09C1 stop 回调")

	// 3. 测试 7519 relay 通过 7518 socket 向设备发包
	fakeDev, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("监听模拟设备 UDP 失败: %v", err)
	}
	defer fakeDev.Close()
	fakeDevAddr := fakeDev.LocalAddr().(*net.UDPAddr)

	relayClient, err := net.DialUDP("udp4", nil, srv.RelayAddr())
	if err != nil {
		t.Fatalf("连接 relay 失败: %v", err)
	}
	defer relayClient.Close()

	relayPayload, _ := json.Marshal(map[string]any{
		"ip":      "127.0.0.1",
		"port":    fakeDevAddr.Port,
		"command": base64.StdEncoding.EncodeToString([]byte{0xDE, 0xAD, 0xBE, 0xEF}),
		"secret":  "test-secret",
	})
	_, _ = relayClient.Write(relayPayload)

	_ = fakeDev.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 64)
	n, from, err := fakeDev.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("模拟设备未收到 relay 指令: %v", err)
	}
	if from.Port != srv.Addr().Port {
		t.Fatalf("relay 下行源端口应为 7518 监听端口 %d，实际=%d", srv.Addr().Port, from.Port)
	}
	if hex.EncodeToString(buf[:n]) != "deadbeef" {
		t.Fatalf("relay 下行载荷不匹配: got=%x", buf[:n])
	}
}

// TestUnknownPacketEchoSwitch 验证主动启用回显时的历史 Received: 格式。
func TestUnknownPacketEchoSwitch(t *testing.T) {
	srv, _, _, _, _ := newTestEnv(t, true, false)
	reply := sendUDPAndReadReply(t, srv.Addr(), []byte("ping"))
	if string(reply) != "Received:ping" {
		t.Fatalf("开启回显时应答异常: got=%q", string(reply))
	}
}

// TestNumericSignCallback 验证 Redis 中的 JSON 数字签名转换成表单字段后仍保留原值。
func TestNumericSignCallback(t *testing.T) {
	srv, mr, _, _, _ := newTestEnv(t, false, false)
	const macno = "0862813083763345"

	var hit sync.WaitGroup
	hit.Add(1)
	var gotSign string
	dynServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(b))
		gotSign = vals.Get("data[sign]")
		w.WriteHeader(http.StatusOK)
		hit.Done()
	}))
	defer dynServer.Close()

	// PHP 历史接口可能把数值型 sign 写入 Redis
	_ = mr.Set(macno+":start", `{"url":"`+dynServer.URL+`/cb/start","sign":987654}`)

	c0Body := make([]byte, 12)
	c0Body[0] = 1
	c0Body[2] = 1
	binary.BigEndian.PutUint32(c0Body[3:7], 555)
	binary.BigEndian.PutUint32(c0Body[7:11], 666)
	c0Pkt := buildDevicePacket(0x06, macno, 0x09, 0xC0, c0Body)

	conn, err := net.DialUDP("udp4", nil, srv.Addr())
	if err != nil {
		t.Fatalf("DialUDP 失败: %v", err)
	}
	defer conn.Close()
	_, _ = conn.Write(c0Pkt)

	done := make(chan struct{})
	go func() {
		hit.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("等待数值 sign 回调超时")
	}
	if gotSign != "987654" {
		t.Fatalf("数值型 sign 解码异常: got=%q want=987654", gotSign)
	}
}

// TestRedisCircuitBreakerShadowFallback 验证 Redis 宕机后熔断器打开，心跳仍能借助影子缓存快速回包；
// 同时验证 Redis 中已删除的状态键会清除影子缓存，不会在后续故障时复活旧状态。
func TestRedisCircuitBreakerShadowFallback(t *testing.T) {
	srv, mr, _, _, _ := newTestEnv(t, false, false)
	const (
		macnoCached  = "0862813083763399"
		macnoDeleted = "0862813083763398"
	)

	_ = mr.Set(macnoCached+"_mtype", "000c")
	_ = mr.Set(macnoDeleted+"_mtype", "000c")
	mr.Select(12)
	_ = mr.Set("gdnjzncdxt_"+macnoCached, "disable")
	_ = mr.Set("gdnjzncdxt_"+macnoDeleted, "disable")
	mr.Select(0)

	beatBody := make([]byte, 120)
	beatBody[8] = 0x09
	pktCached := buildDevicePacket(0x06, macnoCached, 0x09, 0x02, beatBody)
	pktDeleted := buildDevicePacket(0x06, macnoDeleted, 0x09, 0x02, beatBody)

	// 1. 正常状态先发心跳，预热两台设备的 mtype 与 deviceStatus 影子缓存
	firstReply := sendUDPAndReadReply(t, srv.Addr(), pktCached)
	if len(firstReply) != 14+5+7+1+2 || firstReply[len(firstReply)-3]>>4 != 1 {
		t.Fatalf("预热心跳应答异常: len=%d nibble=%d", len(firstReply), firstReply[len(firstReply)-3]>>4)
	}
	delWarmReply := sendUDPAndReadReply(t, srv.Addr(), pktDeleted)
	if len(delWarmReply) != 14+5+7+1+2 || delWarmReply[len(delWarmReply)-3]>>4 != 1 {
		t.Fatalf("待删设备预热心跳应答异常: len=%d nibble=%d", len(delWarmReply), delWarmReply[len(delWarmReply)-3]>>4)
	}

	// 删除 macnoDeleted 在 DB 12 的状态键，再发一次正常心跳确认影子缓存被清除（高 4 位恢复为 0）。
	mr.Select(12)
	mr.Del("gdnjzncdxt_" + macnoDeleted)
	mr.Select(0)
	afterDelReply := sendUDPAndReadReply(t, srv.Addr(), pktDeleted)
	if afterDelReply[len(afterDelReply)-3]>>4 != 0 {
		t.Fatalf("删除状态键后在线心跳高 4 位应为 0，实际=%d", afterDelReply[len(afterDelReply)-3]>>4)
	}

	// 2. 关闭 miniredis 模拟 Redis 宕机，连续发送心跳触发主库与设备库熔断
	mr.Close()
	for i := 0; i < 6; i++ {
		reply := sendUDPAndReadReply(t, srv.Addr(), pktCached)
		if len(reply) != 14+5+7+1+2 {
			t.Fatalf("第 %d 次宕机心跳应答长度错误: got=%d", i+1, len(reply))
		}
		if reply[len(reply)-3]>>4 != 1 {
			t.Fatalf("第 %d 次宕机心跳未命中影子缓存状态: got=%d want=1", i+1, reply[len(reply)-3]>>4)
		}
		if protocol.CRC16(reply[:len(reply)-2]) != binary.BigEndian.Uint16(reply[len(reply)-2:]) {
			t.Fatalf("第 %d 次宕机心跳应答 CRC16 错误", i+1)
		}
	}

	if srv.Metrics().RedisCircuitMainOpen.Load() == 0 {
		t.Fatalf("期望主库熔断器已触发打开，实际 RedisCircuitMainOpen=0")
	}
	if srv.Metrics().RedisCircuitDeviceOpen.Load() == 0 {
		t.Fatalf("期望设备库熔断器已触发打开，实际 RedisCircuitDeviceOpen=0")
	}

	// 3. 熔断打开后：再次发心跳应极速返回（无网络重试阻塞），且已删键设备不会复活旧的 disable 状态。
	start := time.Now()
	fastReply := sendUDPAndReadReply(t, srv.Addr(), pktCached)
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("熔断后回包耗时过长: %v（期望 <200ms）", elapsed)
	}
	if fastReply[len(fastReply)-3]>>4 != 1 {
		t.Fatalf("熔断后快速回包未命中影子缓存: got=%d want=1", fastReply[len(fastReply)-3]>>4)
	}

	deletedOutageReply := sendUDPAndReadReply(t, srv.Addr(), pktDeleted)
	if deletedOutageReply[len(deletedOutageReply)-3]>>4 != 0 {
		t.Fatalf("已删除的状态键在宕机期间不应复活旧 disable，实际高 4 位=%d", deletedOutageReply[len(deletedOutageReply)-3]>>4)
	}
}
