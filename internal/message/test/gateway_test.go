// 本文件使用脱敏后的生产日志，验证 UDP、Redis 和 WebSocket 的完整转发链路。
package test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	"gateway-szld/internal/message/gateway"
	"gateway-szld/internal/redisclient"

	"github.com/alicebob/miniredis/v2"
	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
)

const testTimeout = 5 * time.Second

type devicePacket struct {
	raw     []byte
	udid    string
	payload json.RawMessage
}

// TestProductionLogReplay 用实际网络连接回放生产 UDP 报文的脱敏样例。
func TestProductionLogReplay(t *testing.T) {
	fixtures := loadDevicePackets(t)
	redis := miniredis.RunT(t)
	db := redis.DB(3)
	wsAddr, udpConn, signals := startGateway(t, redis, slog.LevelDebug)

	connections := make(map[string]net.Conn)
	for _, packet := range fixtures {
		if _, exists := connections[packet.udid]; !exists {
			connections[packet.udid] = bindDevice(t, wsAddr, packet.udid)
			checkBinding(t, db, packet.udid)
			if redis.DB(1).Exists(packet.udid) {
				t.Fatalf("绑定被写入 db1: %s", packet.udid)
			}
		}
	}
	for _, packet := range fixtures {
		checkForward(t, udpConn, connections[packet.udid], packet)
	}

	device := fixtures[0]
	oldFD := checkBinding(t, db, device.udid)
	reconnected := bindDevice(t, wsAddr, device.udid)
	newFD := checkBinding(t, db, device.udid)
	select {
	case <-signals.replaced:
	case <-time.After(testTimeout):
		t.Fatal("新连接抢占已有绑定时缺少新旧 fd 告警")
	}
	if oldFD == newFD {
		t.Fatal("新旧连接使用了相同的 fd")
	}
	_ = connections[device.udid].Close()
	waitForKeyRemoval(t, db, reverseKey(oldFD))
	if fd := checkBinding(t, db, device.udid); fd != newFD {
		t.Fatalf("旧连接断开时改变了新绑定，得到 fd %d，期望 %d", fd, newFD)
	}
	checkForward(t, udpConn, reconnected, device)

	_ = reconnected.Close()
	waitForKeyRemoval(t, db, reverseKey(newFD))
	if db.Exists(device.udid) {
		t.Fatalf("终端断开后仍存在正向绑定: %s", device.udid)
	}
	if _, err := udpConn.Write(device.raw); err != nil {
		t.Fatal(err)
	}
	select {
	case <-signals.missed:
	case <-time.After(testTimeout):
		t.Fatal("设备断开后，重新发送 UDP 报文未记录路由未命中")
	}
}

// BenchmarkProductionLogReplay 测量已绑定终端从发送 UDP 报文到收到 WebSocket 文本帧的耗时。
func BenchmarkProductionLogReplay(b *testing.B) {
	fixtures := loadDevicePackets(b)
	wsAddr, udpConn, _ := startGateway(b, miniredis.RunT(b), slog.LevelInfo)

	connections := make(map[string]net.Conn)
	targets := make([]net.Conn, len(fixtures))
	for i, packet := range fixtures {
		if connections[packet.udid] == nil {
			connections[packet.udid] = bindDevice(b, wsAddr, packet.udid)
		}
		targets[i] = connections[packet.udid]
	}

	b.ReportAllocs()
	index := 0
	for b.Loop() {
		// 一次只发送一个包，确保测量包含该包的 Redis 查询和 WebSocket 写入。
		checkForward(b, udpConn, targets[index], fixtures[index])
		index = (index + 1) % len(fixtures)
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "packets/s")
}

// startGateway 启动独立的回环网关，测试和基准共用同一套启动及清理流程。
func startGateway(t testing.TB, redis *miniredis.Miniredis, level slog.Level) (string, net.Conn, *gatewaySignals) {
	t.Helper()
	cfg, err := gateway.LoadConfig("")
	if err != nil {
		t.Fatal(err)
	}
	client, err := redisclient.NewRedisUtil(t.Context(), redisclient.RedisConfig{Addr: redis.Addr(), DB: 3})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })

	wsAddr, udpAddr := localAddresses(t)
	signals := &gatewaySignals{started: make(chan struct{}, 1), missed: make(chan struct{}, 1), replaced: make(chan struct{}, 1)}
	logger := slog.New(slog.NewTextHandler(signals, &slog.HandlerOptions{Level: level}))
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	var runErr error
	go func() {
		runErr = gateway.Run(ctx, wsAddr, udpAddr, cfg, client, logger)
		close(done)
	}()
	t.Cleanup(func() {
		stop()
		select {
		case <-done:
			if runErr != nil {
				t.Errorf("网关退出失败: %v", runErr)
			}
		case <-time.After(testTimeout):
			t.Error("等待网关退出超时")
		}
	})
	select {
	case <-signals.started:
	case <-done:
		t.Fatalf("网关提前退出: %v", runErr)
	case <-time.After(testTimeout):
		t.Fatal("等待网关监听超时")
	}

	udpConn, err := net.Dial("udp4", udpAddr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = udpConn.Close() })
	return wsAddr, udpConn, signals
}

// loadDevicePackets 读取日志中的 UDP 封套，并取出客户端应收到的内层 JSON。
func loadDevicePackets(t testing.TB) []devicePacket {
	t.Helper()
	content, err := os.ReadFile("testdata/device_status.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	var packets []devicePacket
	for line := range bytes.SplitSeq(bytes.TrimSpace(content), []byte("\n")) {
		var envelope struct {
			UDID string `json:"udid"`
			Data struct {
				Payload json.RawMessage `json:"data"`
			} `json:"data"`
		}
		raw := bytes.TrimSpace(line)
		if err := json.Unmarshal(raw, &envelope); err != nil || envelope.UDID == "" || len(envelope.Data.Payload) == 0 {
			t.Fatalf("第 %d 条测试报文无效: %v", len(packets)+1, err)
		}
		packets = append(packets, devicePacket{raw, envelope.UDID, envelope.Data.Payload})
	}
	return packets
}

// localAddresses 为网关获取两个独立的回环端口。
func localAddresses(t testing.TB) (string, string) {
	t.Helper()
	tcp, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer tcp.Close()
	udp, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	return tcp.Addr().String(), udp.LocalAddr().String()
}

// bindDevice 使用生产客户端的下划线消息建立连接并校验回执。
func bindDevice(t testing.TB, address, udid string) net.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	conn, _, _, err := ws.Dial(ctx, "ws://"+address+"/")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetWriteDeadline(time.Now().Add(testTimeout)); err != nil {
		t.Fatal(err)
	}
	if err := wsutil.WriteClientText(conn, []byte("connectinfo_"+udid)); err != nil {
		t.Fatal(err)
	}
	wantText(t, conn, []byte(`{"status":"succees"}`))
	return conn
}

// checkForward 校验指定设备收到完整的内层 JSON 文本帧。
func checkForward(t testing.TB, udp, terminal net.Conn, packet devicePacket) {
	t.Helper()
	if _, err := udp.Write(packet.raw); err != nil {
		t.Fatal(err)
	}
	wantText(t, terminal, packet.payload)
}

// wantText 校验服务端文本帧的内容和接收时限。
func wantText(t testing.TB, conn net.Conn, want []byte) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(testTimeout)); err != nil {
		t.Fatal(err)
	}
	frame, err := ws.ReadFrame(conn)
	if err != nil {
		t.Fatalf("等待文本帧 %s: %v", want, err)
	}
	if frame.Header.OpCode != ws.OpText || !bytes.Equal(frame.Payload, want) {
		t.Fatalf("收到帧类型 %d、内容 %s，期望文本帧 %s", frame.Header.OpCode, frame.Payload, want)
	}
}

// checkBinding 验证 db3 中的正向记录和反向索引指向同一终端。
func checkBinding(t *testing.T, db *miniredis.RedisDB, udid string) uint64 {
	t.Helper()
	raw, err := db.Get(udid)
	if err != nil {
		t.Fatalf("读取 db3 的 %s 绑定: %v", udid, err)
	}
	var binding struct {
		FD   uint64 `json:"fd"`
		Time int64  `json:"time"`
		UDID string `json:"udid"`
	}
	if err := json.Unmarshal([]byte(raw), &binding); err != nil || binding.FD == 0 || binding.UDID != udid || binding.Time <= 0 {
		t.Fatalf("正向绑定异常: %s (%v)", raw, err)
	}
	if value, err := db.Get(reverseKey(binding.FD)); err != nil || value != udid {
		t.Fatalf("反向绑定异常: %q (%v)，期望 %q", value, err, udid)
	}
	return binding.FD
}

func reverseKey(fd uint64) string {
	return "message_" + strconv.FormatUint(fd, 10)
}

// waitForKeyRemoval 等待连接协程完成异步清理。
func waitForKeyRemoval(t *testing.T, db *miniredis.RedisDB, key string) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for db.Exists(key) {
		if time.Now().After(deadline) {
			t.Fatalf("等待删除 Redis 键 %s 超时", key)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type gatewaySignals struct {
	started  chan struct{}
	missed   chan struct{}
	replaced chan struct{}
}

// Write 将网关就绪和路由未命中日志转换成测试同步信号。
func (s *gatewaySignals) Write(p []byte) (int, error) {
	var signal chan struct{}
	switch {
	case bytes.Contains(p, []byte("msg=server.started ")):
		signal = s.started
	case bytes.Contains(p, []byte("level=WARN msg=ws.binding_replaced ")) && bytes.Contains(p, []byte("old_fd=")):
		signal = s.replaced
	case bytes.Contains(p, []byte("level=WARN msg=udp.route_miss ")):
		signal = s.missed
	}
	select {
	case signal <- struct{}{}:
	default:
	}
	return len(p), nil
}
