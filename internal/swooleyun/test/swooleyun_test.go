// 本文件对 swooleyun 控制面做端到端集成测试：用 miniredis、环回 UDP 设备/消息/7519 中转模拟器、
// httptest 回调与固件服务加 api.NewHTTPHandler 组装真实链路，覆盖 EasySwoole 路径兼容、9 个控制接口的同步应答与异步回调。
package swooleyun_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gateway-szld/internal/deviceproto"
	"gateway-szld/internal/redisclient"
	"gateway-szld/internal/swooleyun/api"
	"gateway-szld/internal/swooleyun/httpclient"
	"gateway-szld/internal/swooleyun/ota"
	"gateway-szld/internal/swooleyun/protocol"
	"gateway-szld/internal/swooleyun/store"
	"gateway-szld/internal/swooleyun/udp"

	"github.com/alicebob/miniredis/v2"
)

const (
	cmdStart        uint16 = 0x09C0
	cmdStop         uint16 = 0x09C1
	cmdCheckUpgrade uint16 = 0x09C2
	cmdUpgrade      uint16 = 0x09C3
	cmdMode         uint16 = 0x09C6
	cmdAmap         uint16 = 0x09C8
	cmdPrescription uint16 = 0x09CA

	testMacNo = "0862813083763345"
)

// apiEnvelope 保留 code/data 原始 JSON，便于区分数字 code 与 upgrade 接口返回的字符串 "1"。
type apiEnvelope struct {
	Code json.RawMessage `json:"code"`
	Data json.RawMessage `json:"data"`
	Msg  string          `json:"msg"`
}

// numericCode 断言 code 为数字并返回其值。
func (e apiEnvelope) numericCode(t *testing.T) int {
	t.Helper()
	var n int
	if err := json.Unmarshal(e.Code, &n); err != nil {
		t.Fatalf("code 不是数字: %s", e.Code)
	}
	return n
}

// stringCode 去掉引号后返回 code 文本，用于校验 PHP 兼容接口的字符串型 code。
func (e apiEnvelope) stringCode() string {
	text := strings.TrimSpace(string(e.Code))
	if strings.HasPrefix(text, `"`) {
		var s string
		if json.Unmarshal(e.Code, &s) == nil {
			return s
		}
	}
	return text
}

// dataMap 将 data 解析为 JSON 对象，非对象或空对象时直接失败。
func (e apiEnvelope) dataMap(t *testing.T) map[string]any {
	t.Helper()
	out := make(map[string]any)
	if err := json.Unmarshal(e.Data, &out); err != nil {
		t.Fatalf("data 不是 JSON 对象: %s", e.Data)
	}
	if len(out) == 0 {
		t.Fatalf("data 为空对象: %s", e.Data)
	}
	return out
}

// innerData 校验 redisyun 真实写入的两层应答结构 {"ctime":..., "data":{...}}，
// 并返回内层 data 对象，供断言 data.data.* 字段被原样回填。
func (e apiEnvelope) innerData(t *testing.T) map[string]any {
	t.Helper()
	outer := e.dataMap(t)
	if _, ok := outer["ctime"]; !ok {
		t.Fatalf("两层应答缺少顶层 ctime: %s", e.Data)
	}
	inner, ok := outer["data"].(map[string]any)
	if !ok || len(inner) == 0 {
		t.Fatalf("两层应答缺少内层 data 对象: %s", e.Data)
	}
	return inner
}

// waitFor 在超时前轮询条件，供异步副作用断言使用。
func waitFor(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("等待超时: %s", desc)
}

// asInt 将 JSON 解出的数字转换为 int，便于端口/编号断言。
func asInt(t *testing.T, v any) int {
	t.Helper()
	switch x := v.(type) {
	case float64:
		return int(x)
	case int:
		return x
	case string:
		n, err := strconv.Atoi(x)
		if err != nil {
			t.Fatalf("字符串 %q 无法转为整数", x)
		}
		return n
	default:
		t.Fatalf("无法转为整数: %#v", v)
		return 0
	}
}

// callbackHit 记录一次异步回调请求。
type callbackHit struct {
	Path   string
	Body   string
	Values url.Values
}

// callbackLog 线程安全地累积 httptest 收到的回调。
type callbackLog struct {
	mu   sync.Mutex
	hits []callbackHit
}

func (l *callbackLog) add(hit callbackHit) {
	l.mu.Lock()
	l.hits = append(l.hits, hit)
	l.mu.Unlock()
}

// count 返回指定路径已收到的回调数量。
func (l *callbackLog) count(path string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, hit := range l.hits {
		if hit.Path == path {
			n++
		}
	}
	return n
}

// first 返回指定路径的首条回调记录。
func (l *callbackLog) first(path string) (callbackHit, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, hit := range l.hits {
		if hit.Path == path {
			return hit, true
		}
	}
	return callbackHit{}, false
}

// wait 等待指定路径出现首条回调。
func (l *callbackLog) wait(t *testing.T, path string, timeout time.Duration) callbackHit {
	t.Helper()
	waitFor(t, timeout, func() bool { _, ok := l.first(path); return ok }, "等待回调 "+path)
	hit, _ := l.first(path)
	return hit
}

// waitCount 等待指定路径累计收到 n 条回调。
func (l *callbackLog) waitCount(t *testing.T, path string, n int, timeout time.Duration) {
	t.Helper()
	waitFor(t, timeout, func() bool { return l.count(path) >= n }, fmt.Sprintf("等待回调 %s 达到 %d 次", path, n))
}

// deviceFrame 是设备模拟器解析出的下行帧。
type deviceFrame struct {
	MacNo   string
	Cmd     uint16
	Payload []byte
	Raw     []byte
}

// parseDeviceFrame 校验 3AA3 帧头与声明长度后拆出机号、指令字与载荷。
func parseDeviceFrame(raw []byte) (deviceFrame, bool) {
	if len(raw) < 20 || raw[0] != 0x3A || raw[1] != 0xA3 {
		return deviceFrame{}, false
	}
	bodyLen := int(binary.BigEndian.Uint16(raw[14:16]))
	if bodyLen < 2 || len(raw) != 18+bodyLen {
		return deviceFrame{}, false
	}
	return deviceFrame{
		MacNo:   hex.EncodeToString(raw[6:14]),
		Cmd:     binary.BigEndian.Uint16(raw[16:18]),
		Payload: append([]byte(nil), raw[18:18+bodyLen-2]...),
		Raw:     raw,
	}, true
}

// deviceSim 在本地环回 UDP 端口上模拟设备：校验下行帧、记录指令并按指令写回 Redis 应答键。
type deviceSim struct {
	conn *net.UDPConn
	mr   *miniredis.Miniredis

	mu       sync.Mutex
	frames   []deviceFrame
	errs     []string
	upgrade  func(frame deviceFrame, attempt int, speed string)
	hook     func(frame deviceFrame)
	attempts map[uint32]int
	speeds   map[uint32]string

	// autoStopAck / autoCheckAck 控制同步应答是否自动写回，便于测试缺省键与阻塞时序。
	autoStopAck  bool
	autoCheckAck bool
}

// newDeviceSim 启动监听 127.0.0.1:0 的设备模拟器。
func newDeviceSim(t *testing.T, mr *miniredis.Miniredis) *deviceSim {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("监听设备模拟器 UDP 失败: %v", err)
	}
	d := &deviceSim{
		conn: conn, mr: mr,
		attempts: map[uint32]int{}, speeds: map[uint32]string{},
		autoStopAck: true, autoCheckAck: true,
	}
	go d.serve()
	return d
}

func (d *deviceSim) addr() *net.UDPAddr {
	return d.conn.LocalAddr().(*net.UDPAddr)
}

func (d *deviceSim) close() {
	_ = d.conn.Close()
}

// addErr 记录模拟器在解析、校验或写 Redis 时遇到的异常，供测试末尾统一断言。
func (d *deviceSim) addErr(msg string) {
	d.mu.Lock()
	d.errs = append(d.errs, msg)
	d.mu.Unlock()
}

// errors 返回模拟器累计异常的快照。
func (d *deviceSim) errors() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.errs...)
}

// serve 持续收取下行帧，先校验 CRC16 再分发应答。
func (d *deviceSim) serve() {
	buf := make([]byte, 2048)
	for {
		n, _, err := d.conn.ReadFromUDP(buf)
		if err != nil {
			return
		}
		raw := append([]byte(nil), buf[:n]...)
		frame, ok := parseDeviceFrame(raw)
		if !ok {
			d.addErr("无法解析下行帧: " + hex.EncodeToString(raw))
			continue
		}
		if got, want := deviceproto.CRC16(raw[:len(raw)-2]), binary.BigEndian.Uint16(raw[len(raw)-2:]); got != want {
			d.addErr(fmt.Sprintf("下行帧 CRC16 不匹配: got=%04X want=%04X", got, want))
			continue
		}
		d.mu.Lock()
		d.frames = append(d.frames, frame)
		hook := d.hook
		d.mu.Unlock()
		d.handle(frame)
		// hook 在模拟器协程内执行，供测试按帧时序精确注入应答（如 stop 的负值 sysnum）。
		if hook != nil {
			hook(frame)
		}
	}
}

// handle 模拟设备对同步控制指令的应答；OTA 分块交由测试注册的处理器决定重试与进度行为。
func (d *deviceSim) handle(frame deviceFrame) {
	if frame.Cmd == cmdUpgrade {
		d.mu.Lock()
		offset := binary.BigEndian.Uint32(frame.Payload[3:7])
		d.attempts[offset]++
		attempt := d.attempts[offset]
		speed, _ := d.mr.Get(frame.MacNo + ":upgrade_speed")
		d.speeds[offset] = speed
		fn := d.upgrade
		d.mu.Unlock()
		if fn != nil {
			fn(frame, attempt, speed)
		}
		return
	}

	now := time.Now().Unix()
	autoStop, autoCheck := d.autoAckFlags()
	switch frame.Cmd {
	case cmdStop:
		if !autoStop {
			return
		}
		sysnum := binary.BigEndian.Uint32(frame.Payload[1:5])
		// COMPAT: 缺省流水时生产旧解析器写 <macno>:09C002（无尾随 0）。
		key := fmt.Sprintf("%s:09C002%d", frame.MacNo, sysnum)
		if sysnum == 0 {
			key = frame.MacNo + ":09C002"
		}
		d.writeJSON(key, map[string]any{
			"ctime": now, "sysnum": sysnum, "status": 1, "source": "device",
		})
	case cmdMode:
		// redisyun 真实写入两层结构 {"ctime":..., "data":{macno,...}}，APK 读 data.data。
		d.writeJSON(frame.MacNo+":09C6", map[string]any{
			"ctime": now,
			"data": map[string]any{
				"macno":      frame.MacNo,
				"mode":       frame.Payload[0],
				"max_rate":   frame.Payload[1],
				"min_rate":   frame.Payload[2],
				"start_rate": frame.Payload[3],
				"time":       frame.Payload[4],
				"key":        frame.Payload[5],
				"value1":     frame.Payload[6],
				"value2":     frame.Payload[7],
				"status":     0,
				"result":     0,
			},
		})
	case cmdAmap:
		d.writeJSON(frame.MacNo+":09C8", map[string]any{
			"ctime": now,
			"data": map[string]any{
				"macno": frame.MacNo, "status": 0, "lat": "22.5431", "lng": "114.0579",
			},
		})
	case cmdPrescription:
		d.writeJSON(frame.MacNo+":09CB", map[string]any{
			"ctime": now,
			"data": map[string]any{
				"macno": frame.MacNo, "result": 1, "prescription_no": int(frame.Payload[0]),
			},
		})
	case cmdCheckUpgrade:
		if !autoCheck {
			return
		}
		// check_update 在生产为平铺结构 {macno,status,ctime}。
		d.writeJSON(frame.MacNo+":check_update", map[string]any{
			"macno": frame.MacNo, "status": 1, "ctime": now,
		})
	}
}

// writeJSON 以 JSON 字符串写入 Redis 应答键。
func (d *deviceSim) writeJSON(key string, val any) {
	raw, err := json.Marshal(val)
	if err != nil {
		d.addErr(fmt.Sprintf("序列化 %s 失败: %v", key, err))
		return
	}
	if err := d.mr.Set(key, string(raw)); err != nil {
		d.addErr(fmt.Sprintf("写入 %s 失败: %v", key, err))
	}
}

// writeUpdate 模拟设备上报升级应答（真机 09C3 上行应答 flag 固定为 2）。
func (d *deviceSim) writeUpdate(macno string, status, flag int) {
	d.writeJSON(macno+":update", map[string]any{
		"ctime": time.Now().Unix(), "status": status, "flag": flag,
	})
}

// setUpgradeHandler 注册 OTA 分块处理逻辑。
func (d *deviceSim) setUpgradeHandler(fn func(frame deviceFrame, attempt int, speed string)) {
	d.mu.Lock()
	d.upgrade = fn
	d.mu.Unlock()
}

// setHook 注册下行帧到达后的回调，供测试注入非常规应答。
func (d *deviceSim) setHook(fn func(frame deviceFrame)) {
	d.mu.Lock()
	d.hook = fn
	d.mu.Unlock()
}

// setAutoStopAck 控制是否自动写回 stop 应答键。
func (d *deviceSim) setAutoStopAck(enabled bool) {
	d.mu.Lock()
	d.autoStopAck = enabled
	d.mu.Unlock()
}

// setAutoCheckAck 控制是否自动写回 check_upgrade 应答键。
func (d *deviceSim) setAutoCheckAck(enabled bool) {
	d.mu.Lock()
	d.autoCheckAck = enabled
	d.mu.Unlock()
}

// autoAckFlags 读取当前同步应答开关快照。
func (d *deviceSim) autoAckFlags() (stop, check bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.autoStopAck, d.autoCheckAck
}

// framesOf 返回指定指令已收到的帧快照。
func (d *deviceSim) framesOf(cmd uint16) []deviceFrame {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]deviceFrame, 0, len(d.frames))
	for _, frame := range d.frames {
		if frame.Cmd == cmd {
			out = append(out, frame)
		}
	}
	return out
}

// waitFrames 等待指定指令累计收到至少 n 帧。
func (d *deviceSim) waitFrames(t *testing.T, cmd uint16, n int, timeout time.Duration) []deviceFrame {
	t.Helper()
	waitFor(t, timeout, func() bool { return len(d.framesOf(cmd)) >= n },
		fmt.Sprintf("等待指令 %04X 至少 %d 帧", cmd, n))
	return d.framesOf(cmd)
}

// attemptsOf 返回某个分块偏移已被下发的次数。
func (d *deviceSim) attemptsOf(offset uint32) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.attempts[offset]
}

// speedAt 返回设备收到该分块时读到的 :upgrade_speed 快照。
func (d *deviceSim) speedAt(offset uint32) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.speeds[offset]
}

// messageSink 在本地 UDP 端口模拟 message 网关（线上 127.0.0.1:19999），记录 swooleyun 转发的消息包。
type messageSink struct {
	conn    *net.UDPConn
	mu      sync.Mutex
	packets [][]byte
}

// newMessageSink 启动监听 127.0.0.1:0 的消息网关模拟器。
func newMessageSink(t *testing.T) *messageSink {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("监听消息网关 UDP 失败: %v", err)
	}
	s := &messageSink{conn: conn}
	go s.serve()
	return s
}

func (s *messageSink) addr() *net.UDPAddr {
	return s.conn.LocalAddr().(*net.UDPAddr)
}

func (s *messageSink) close() {
	_ = s.conn.Close()
}

func (s *messageSink) serve() {
	buf := make([]byte, 64<<10)
	for {
		n, _, err := s.conn.ReadFromUDP(buf)
		if err != nil {
			return
		}
		packet := append([]byte(nil), buf[:n]...)
		s.mu.Lock()
		s.packets = append(s.packets, packet)
		s.mu.Unlock()
	}
}

func (s *messageSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.packets)
}

// packetAt 返回第 i 个消息包，越界返回 nil。
func (s *messageSink) packetAt(i int) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i < 0 || i >= len(s.packets) {
		return nil
	}
	return s.packets[i]
}

// waitCount 等待消息网关累计收到至少 n 个包。
func (s *messageSink) waitCount(t *testing.T, n int, timeout time.Duration) {
	t.Helper()
	waitFor(t, timeout, func() bool { return s.count() >= n }, fmt.Sprintf("等待消息网关收到 %d 个包", n))
}

// relayPacket 对应 redisyun 7519 中转监听的 JSON 协议结构。
type relayPacket struct {
	IP      string `json:"ip"`
	Port    int    `json:"port"`
	Command string `json:"command"`
	Secret  string `json:"secret"`
}

// relaySink 模拟 redisyun 7519 中转：记录 JSON 包并把 base64 指令转发给设备模拟器。
type relaySink struct {
	conn    *net.UDPConn
	mu      sync.Mutex
	packets []relayPacket
	errs    []string
}

// newRelaySink 启动监听 127.0.0.1:0 的中转模拟器。
func newRelaySink(t *testing.T) *relaySink {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("监听中转模拟器 UDP 失败: %v", err)
	}
	r := &relaySink{conn: conn}
	go r.serve()
	return r
}

func (r *relaySink) addr() *net.UDPAddr {
	return r.conn.LocalAddr().(*net.UDPAddr)
}

func (r *relaySink) close() {
	_ = r.conn.Close()
}

func (r *relaySink) addErr(msg string) {
	r.mu.Lock()
	r.errs = append(r.errs, msg)
	r.mu.Unlock()
}

// errors 返回中转模拟器累计异常的快照。
func (r *relaySink) errors() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.errs...)
}

func (r *relaySink) serve() {
	buf := make([]byte, 64<<10)
	for {
		n, _, err := r.conn.ReadFromUDP(buf)
		if err != nil {
			return
		}
		var packet relayPacket
		if err := json.Unmarshal(buf[:n], &packet); err != nil {
			r.addErr("中转包不是合法 JSON: " + string(buf[:n]))
			continue
		}
		r.mu.Lock()
		r.packets = append(r.packets, packet)
		r.mu.Unlock()

		command, err := base64.StdEncoding.DecodeString(packet.Command)
		if err != nil {
			r.addErr("中转指令 base64 解码失败: " + err.Error())
			continue
		}
		target, err := net.ResolveUDPAddr("udp4", net.JoinHostPort(packet.IP, strconv.Itoa(packet.Port)))
		if err != nil {
			r.addErr("解析中转目标失败: " + err.Error())
			continue
		}
		if _, err := r.conn.WriteToUDP(command, target); err != nil {
			r.addErr("中转转发失败: " + err.Error())
		}
	}
}

// waitPackets 等待中转模拟器累计收到至少 n 个包。
func (r *relaySink) waitPackets(t *testing.T, n int, timeout time.Duration) []relayPacket {
	t.Helper()
	waitFor(t, timeout, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return len(r.packets) >= n
	}, fmt.Sprintf("等待中转收到 %d 个包", n))
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]relayPacket(nil), r.packets...)
}

// envOptions 覆盖单个测试所需的时序与服务模式差异。
type envOptions struct {
	relay              bool
	immediateStop      bool
	startCallbackDelay time.Duration
	maxStartWatchers   int
	syncWait           time.Duration
	stopWait           time.Duration
	checkUpgradeWait   time.Duration
	pollInterval       time.Duration
	chunkTimeout       time.Duration
	maxWorkers         int // OTA 协程池容量，用于覆盖池满拒单分支
}

// testEnv 组装一套完整的 swooleyun 运行环境。
type testEnv struct {
	mr        *miniredis.Miniredis
	redis     *redisclient.RedisUtil
	store     *store.Store
	sender    *udp.Sender
	otaMgr    *ota.Manager
	handler   *api.Handler
	apiSrv    *httptest.Server
	httpSrv   *httptest.Server
	client    *http.Client
	device    *deviceSim
	messages  *messageSink
	relay     *relaySink
	callbacks *callbackLog
	firmware  []byte
}

// newTestEnv 启动隔离的 Redis、UDP 模拟器、HTTP 模拟服务与真实控制面处理器。
func newTestEnv(t *testing.T, opts envOptions) *testEnv {
	t.Helper()
	if opts.startCallbackDelay <= 0 {
		opts.startCallbackDelay = 200 * time.Millisecond
	}
	if opts.syncWait <= 0 {
		opts.syncWait = time.Second
	}
	if opts.immediateStop {
		opts.stopWait = 0
	} else if opts.stopWait <= 0 {
		opts.stopWait = 2 * time.Second
	}
	if opts.checkUpgradeWait <= 0 {
		opts.checkUpgradeWait = time.Second
	}
	if opts.pollInterval <= 0 {
		opts.pollInterval = 10 * time.Millisecond
	}
	if opts.chunkTimeout <= 0 {
		opts.chunkTimeout = 3 * time.Second
	}
	if opts.maxWorkers <= 0 {
		opts.maxWorkers = 4
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	e := &testEnv{
		client:    &http.Client{Timeout: 10 * time.Second},
		callbacks: &callbackLog{},
		firmware:  buildFirmware(600),
	}
	e.mr = miniredis.RunT(t)

	ctx := context.Background()
	redisUtil, err := redisclient.NewRedisUtil(ctx, redisclient.RedisConfig{Addr: e.mr.Addr(), DB: 0})
	if err != nil {
		t.Fatalf("连接 miniredis 失败: %v", err)
	}
	e.redis = redisUtil
	e.store = store.NewStore(redisUtil, 2*time.Second)

	e.httpSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/firmware.bin":
			w.Header().Set("Content-Length", strconv.Itoa(len(e.firmware)))
			_, _ = w.Write(e.firmware) // HEAD 请求由 net/http 自动丢弃 body
		case "/missing.bin":
			w.WriteHeader(http.StatusNotFound)
		default:
			body, _ := io.ReadAll(r.Body)
			values, _ := url.ParseQuery(string(body))
			e.callbacks.add(callbackHit{Path: r.URL.Path, Body: string(body), Values: values})
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		}
	}))

	e.device = newDeviceSim(t, e.mr)
	e.messages = newMessageSink(t)
	if opts.relay {
		e.relay = newRelaySink(t)
	}

	udpCfg := udp.SenderConfig{MessageAddr: e.messages.addr().String()}
	if opts.relay {
		udpCfg.RelayHost = "127.0.0.1"
		udpCfg.RelayPort = e.relay.addr().Port
		udpCfg.RelaySecret = "test-secret"
	} else {
		udpCfg.BindAddr = "127.0.0.1:0"
	}
	sender, err := udp.NewSender(udpCfg)
	if err != nil {
		t.Fatalf("初始化 UDP 发送器失败: %v", err)
	}
	e.sender = sender

	httpCli := httpclient.New(httpclient.Config{MaxFirmwareBytes: 1 << 20})
	otaMgr, err := ota.NewManager(ota.Config{
		MaxWorkers:   opts.maxWorkers,
		ChunkTimeout: opts.chunkTimeout,
		PollInterval: 20 * time.Millisecond,
		MaxWrong:     5,
	}, e.store, sender, httpCli, logger)
	if err != nil {
		t.Fatalf("初始化 OTA 管理器失败: %v", err)
	}
	e.otaMgr = otaMgr

	e.handler = api.NewHandler(api.HandlerConfig{
		SyncWaitTimeout:     opts.syncWait,
		StopWaitTimeout:     opts.stopWait,
		CheckUpgradeTimeout: opts.checkUpgradeWait,
		StartCallbackDelay:  opts.startCallbackDelay,
		PollInterval:        opts.pollInterval,
		MaxStartWatchers:    opts.maxStartWatchers,
	}, e.store, sender, httpCli, otaMgr, logger)
	e.apiSrv = httptest.NewServer(api.NewHTTPHandler(e.handler, logger))

	t.Cleanup(func() {
		e.apiSrv.Close()
		drainCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = e.handler.Close(drainCtx)
		_ = e.otaMgr.Close(drainCtx)
		_ = e.sender.Close()
		e.httpSrv.Close()
		e.device.close()
		e.messages.close()
		if e.relay != nil {
			e.relay.close()
		}
		_ = e.redis.Close()
	})
	return e
}

// callbackURL 拼接模拟回调服务的完整地址。
func (e *testEnv) callbackURL(path string) string {
	return e.httpSrv.URL + path
}

// setDevice 写入设备的 <macno>:COM 记录。
func (e *testEnv) setDevice(t *testing.T, macno string, lastBeat int64) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"ip": "127.0.0.1", "port": e.device.addr().Port, "lastbeat": lastBeat,
	})
	if err != nil {
		t.Fatalf("序列化设备信息失败: %v", err)
	}
	if err := e.mr.Set(macno+":COM", string(raw)); err != nil {
		t.Fatalf("写入 %s:COM 失败: %v", macno, err)
	}
}

// onlineDevice 将设备标记为在线。
func (e *testEnv) onlineDevice(t *testing.T, macno string) {
	t.Helper()
	e.setDevice(t, macno, time.Now().Unix())
}

// offlineDevice 将设备最后心跳置于在线 TTL 之外。
func (e *testEnv) offlineDevice(t *testing.T, macno string) {
	t.Helper()
	e.setDevice(t, macno, time.Now().Unix()-3600)
}

// setTerminal 写入 message 网关维护的终端绑定记录。
func (e *testEnv) setTerminal(t *testing.T, udid string, at int64) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"fd": 1, "time": at, "udid": udid})
	if err != nil {
		t.Fatalf("序列化终端信息失败: %v", err)
	}
	if err := e.mr.Set(udid, string(raw)); err != nil {
		t.Fatalf("写入终端 %s 失败: %v", udid, err)
	}
}

// multipartField 表示一个 multipart 表单字段，保留发送顺序（含 data[udid] 方括号键）。
type multipartField struct {
	Name  string
	Value string
}

// sendErr 发送原始 HTTP 请求并解析统一 JSON 信封，失败时返回错误而不调用 t.Fatalf，
// 便于在测试协程中并发发起请求（如 check_upgrade 阻塞期间的控制指令验证）。
func (e *testEnv) sendErr(method, path, contentType string, body []byte, query url.Values, headers map[string]string) (apiEnvelope, error) {
	target := e.apiSrv.URL + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, target, reader)
	if err != nil {
		return apiEnvelope{}, fmt.Errorf("构造请求 %s: %w", path, err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		return apiEnvelope{}, fmt.Errorf("请求 %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return apiEnvelope{}, fmt.Errorf("读取 %s 响应: %w", path, err)
	}
	if resp.StatusCode != http.StatusOK {
		return apiEnvelope{}, fmt.Errorf("请求 %s 返回 HTTP %d: %s", path, resp.StatusCode, raw)
	}
	var envelope apiEnvelope
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return apiEnvelope{}, fmt.Errorf("响应不是合法 JSON 信封: %s", raw)
	}
	return envelope, nil
}

// send 发送原始请求并在失败时立即终止测试。
func (e *testEnv) send(t *testing.T, method, path, contentType string, body []byte, query url.Values, headers map[string]string) apiEnvelope {
	t.Helper()
	envelope, err := e.sendErr(method, path, contentType, body, query, headers)
	if err != nil {
		t.Fatalf("请求失败: %v", err)
	}
	return envelope
}

// do 以 application/x-www-form-urlencoded 发送一次请求并解析统一 JSON 信封。
func (e *testEnv) do(t *testing.T, method, path string, form, query url.Values, headers map[string]string) apiEnvelope {
	t.Helper()
	var body []byte
	contentType := ""
	if form != nil {
		body = []byte(form.Encode())
		contentType = "application/x-www-form-urlencoded"
	}
	return e.send(t, method, path, contentType, body, query, headers)
}

// doMultipart 以真实 multipart/form-data 编码发送请求，对齐上游 fast\Http::post 将数组
// 交给 libcurl CURLOPT_POSTFIELDS 时产生的线上请求形态。
func (e *testEnv) doMultipart(t *testing.T, path string, fields []multipartField, query url.Values, headers map[string]string) apiEnvelope {
	t.Helper()
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	for _, field := range fields {
		if err := writer.WriteField(field.Name, field.Value); err != nil {
			t.Fatalf("写入 multipart 字段 %s 失败: %v", field.Name, err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("结束 multipart 编码失败: %v", err)
	}
	return e.send(t, http.MethodPost, path, writer.FormDataContentType(), buf.Bytes(), query, headers)
}

// postAsync 在后台协程发送表单请求，返回带缓冲的结果通道；不调用 t.Fatalf。
func (e *testEnv) postAsync(path string, form url.Values) <-chan asyncEnvelope {
	out := make(chan asyncEnvelope, 1)
	go func() {
		envelope, err := e.sendErr(http.MethodPost, path, "application/x-www-form-urlencoded", []byte(form.Encode()), nil, nil)
		out <- asyncEnvelope{envelope: envelope, err: err}
	}()
	return out
}

// asyncEnvelope 携带后台请求的结果或错误。
type asyncEnvelope struct {
	envelope apiEnvelope
	err      error
}

func (e *testEnv) post(t *testing.T, path string, form url.Values) apiEnvelope {
	t.Helper()
	return e.do(t, http.MethodPost, path, form, nil, nil)
}

func (e *testEnv) postHeaders(t *testing.T, path string, form url.Values, headers map[string]string) apiEnvelope {
	t.Helper()
	return e.do(t, http.MethodPost, path, form, nil, headers)
}

func (e *testEnv) postWithQuery(t *testing.T, path string, form, query url.Values) apiEnvelope {
	t.Helper()
	return e.do(t, http.MethodPost, path, form, query, nil)
}

func (e *testEnv) get(t *testing.T, path string, query url.Values) apiEnvelope {
	t.Helper()
	return e.do(t, http.MethodGet, path, nil, query, nil)
}

// getRaw 返回原始状态码与文本响应，用于校验欢迎页与 404。
func (e *testEnv) getRaw(t *testing.T, path string) (int, string) {
	t.Helper()
	resp, err := e.client.Get(e.apiSrv.URL + path)
	if err != nil {
		t.Fatalf("请求 %s 失败: %v", path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("读取 %s 响应失败: %v", path, err)
	}
	return resp.StatusCode, string(raw)
}

// buildFirmware 生成确定性的测试固件字节。
func buildFirmware(size int) []byte {
	out := make([]byte, size)
	for i := range out {
		out[i] = byte((i*7 + 3) % 251)
	}
	return out
}

// TestEasySwoolePathAndParams 校验 EasySwoole 路径兼容层与 GET/POST 参数合并规则。
func TestEasySwoolePathAndParams(t *testing.T) {
	env := newTestEnv(t, envOptions{startCallbackDelay: 5 * time.Second})
	env.onlineDevice(t, testMacNo)

	// 大小写、.html、/index.html 与尾斜杠都应落到同一处理器（缺参时返回统一“参数错误”）。
	paths := []string{
		"/api/ShouhuojiCtl/modeSet",
		"/api/ShouhuojiCtl/start/index.html",
		"/api/ShouhuojiCtl/amap.html",
		"/api/ShouhuojiCtl/start.html",
		"/api/ShouhuojiCtl/ModeSet/",
	}
	for _, path := range paths {
		resp := env.post(t, path, nil)
		if code := resp.numericCode(t); code != 0 {
			t.Fatalf("%s: code = %d, 期望 0", path, code)
		}
		if resp.Msg != "参数错误" {
			t.Fatalf("%s: msg = %q, 期望 参数错误", path, resp.Msg)
		}
	}

	// sendmessage 无 udid 时返回“终端不在线”，证明请求已进入 SendMessage 处理器。
	if resp := env.post(t, "/api/ShouhuojiCtl/sendmessage", nil); resp.numericCode(t) != 0 || resp.Msg != "终端不在线" {
		t.Fatalf("sendmessage 路径兼容异常: code=%s msg=%q", resp.Code, resp.Msg)
	}

	if status, body := env.getRaw(t, "/api/"); status != http.StatusOK || body != "this is api index" {
		t.Fatalf("/api/ 归一化异常: status=%d body=%q", status, body)
	}
	if status, body := env.getRaw(t, "/"); status != http.StatusOK || !strings.Contains(body, "DLC") {
		t.Fatalf("/ 欢迎页异常: status=%d body=%q", status, body)
	}
	if status, _ := env.getRaw(t, "/api/not-exist"); status != http.StatusNotFound {
		t.Fatalf("未知路径应返回 404, 实际 %d", status)
	}

	// Query 覆盖 PostForm：body 的 sysnum=111 应被 query 的 sysnum=222 覆盖。
	notify := env.callbackURL("/callback/start")
	form := url.Values{
		"macno":      {testMacNo},
		"sysnum":     {"111"},
		"notify_url": {notify},
		"money":      {"500"},
		"type":       {"01"},
		"time":       {"60"},
	}
	resp := env.postWithQuery(t, "/api/shouhuojictl/start", form, url.Values{"sysnum": {"222"}})
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("合并参数后 start 应成功, code=%d msg=%q", code, resp.Msg)
	}
	if !env.mr.Exists(testMacNo + ":response_222") {
		t.Fatalf("Query 的 sysnum 未覆盖 PostForm: 缺少 :response_222")
	}
	if env.mr.Exists(testMacNo + ":response_111") {
		t.Fatalf("PostForm 的 sysnum 不应生效: 出现 :response_111")
	}
	frame := env.device.waitFrames(t, cmdStart, 1, time.Second)[0]
	if got := binary.BigEndian.Uint32(frame.Payload[1:5]); got != 222 {
		t.Fatalf("下发帧 sysnum = %d, 期望 222", got)
	}

	// 方括号键 data[udid]/data[data] 应合并为嵌套对象并被 sendMessage 识别。
	env.setTerminal(t, "udid-bracket", time.Now().Unix())
	resp = env.post(t, "/api/shouhuojictl/sendmessage", url.Values{
		"data[udid]": {"udid-bracket"},
		"data[data]": {`{"cmd":"bracket"}`},
	})
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("方括号键 sendmessage 失败: code=%d msg=%q", code, resp.Msg)
	}
	env.messages.waitCount(t, 1, 2*time.Second)
	var forwarded struct {
		UDID string `json:"udid"`
	}
	if err := json.Unmarshal(env.messages.packetAt(0), &forwarded); err != nil {
		t.Fatalf("转发消息不是合法 JSON: %v", err)
	}
	if forwarded.UDID != "udid-bracket" {
		t.Fatalf("方括号键 udid = %q, 期望 udid-bracket", forwarded.UDID)
	}
}

// TestMultipartFormRequests 覆盖上游 fast\Http::post 真实产生的 multipart/form-data 请求形态：
// start/mode/prescription/sendmessage 均以 multipart 提交，并验证 data[udid] 方括号键与 Query 覆盖。
func TestMultipartFormRequests(t *testing.T) {
	env := newTestEnv(t, envOptions{startCallbackDelay: 5 * time.Second, syncWait: time.Second})
	env.onlineDevice(t, testMacNo)
	notify := env.callbackURL("/callback/multipart-start")

	// start：multipart body 的 sysnum=111 应被 Query 的 sysnum=333 覆盖。
	resp := env.doMultipart(t, "/api/shouhuojictl/start", []multipartField{
		{Name: "macno", Value: testMacNo},
		{Name: "sysnum", Value: "111"},
		{Name: "notify_url", Value: notify},
		{Name: "money", Value: "500"},
		{Name: "type", Value: "01"},
		{Name: "time", Value: "60"},
	}, url.Values{"sysnum": {"333"}}, nil)
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("multipart start 失败: code=%d msg=%q", code, resp.Msg)
	}
	if data := resp.dataMap(t); data["ip"] != "127.0.0.1" {
		t.Fatalf("multipart start 未回显设备信息: %v", data)
	}
	frame := env.device.waitFrames(t, cmdStart, 1, time.Second)[0]
	if got := binary.BigEndian.Uint32(frame.Payload[1:5]); got != 333 {
		t.Fatalf("multipart start 下发帧 sysnum = %d, 期望 333（Query 覆盖）", got)
	}
	if !env.mr.Exists(testMacNo+":response_333") || env.mr.Exists(testMacNo+":response_111") {
		t.Fatalf("multipart start 监控键异常: 应以 Query 的 sysnum=333 建键")
	}

	// mode：multipart 字段应逐项进入协议帧，两层应答完整回填。
	resp = env.doMultipart(t, "/api/shouhuojictl/mode", []multipartField{
		{Name: "macno", Value: testMacNo},
		{Name: "mode", Value: "2"},
		{Name: "max_rate", Value: "3"},
		{Name: "min_rate", Value: "4"},
		{Name: "start_rate", Value: "5"},
		{Name: "time", Value: "6"},
		{Name: "key", Value: "7"},
		{Name: "value1", Value: "8"},
		{Name: "value2", Value: "9"},
	}, nil, nil)
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("multipart mode 失败: code=%d msg=%q", code, resp.Msg)
	}
	if inner := resp.innerData(t); asInt(t, inner["mode"]) != 2 || asInt(t, inner["value2"]) != 9 {
		t.Fatalf("multipart mode 应答 data.data 异常: %s", resp.Data)
	}
	frames := env.device.waitFrames(t, cmdMode, 1, time.Second)
	wantMode, err := protocol.BuildModeFrame(testMacNo, protocol.ModeParams{
		Mode: 2, MaxRate: 3, MinRate: 4, StartRate: 5, Time: 6, Key: 7, Value1: 8, Value2: 9,
	})
	if err != nil {
		t.Fatalf("构造期望 mode 帧失败: %v", err)
	}
	if !bytes.Equal(frames[0].Raw, wantMode) {
		t.Fatalf("multipart mode 下行帧不一致:\n got=%X\nwant=%X", frames[0].Raw, wantMode)
	}

	// prescription：multipart 十六进制处方数据应正常解析并回填 data.data.result。
	resp = env.doMultipart(t, "/api/shouhuojictl/prescription", []multipartField{
		{Name: "macno", Value: testMacNo},
		{Name: "prescription_data", Value: "aabbcc"},
	}, nil, nil)
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("multipart prescription 失败: code=%d msg=%q", code, resp.Msg)
	}
	if inner := resp.innerData(t); asInt(t, inner["result"]) != 1 {
		t.Fatalf("multipart prescription 应答 data.data 异常: %s", resp.Data)
	}
	frames = env.device.waitFrames(t, cmdPrescription, 1, time.Second)
	wantPrescription, err := protocol.BuildPrescriptionFrame(testMacNo, "AABBCC")
	if err != nil {
		t.Fatalf("构造期望 prescription 帧失败: %v", err)
	}
	if !bytes.Equal(frames[0].Raw, wantPrescription) {
		t.Fatalf("multipart prescription 下行帧不一致:\n got=%X\nwant=%X", frames[0].Raw, wantPrescription)
	}

	// sendmessage：data[udid] 方括号键合并为嵌套对象，Query 的同名方括号键覆盖 body 值。
	env.setTerminal(t, "udid-mp-body", time.Now().Unix())
	env.setTerminal(t, "udid-mp-query", time.Now().Unix())
	resp = env.doMultipart(t, "/api/shouhuojictl/sendmessage", []multipartField{
		{Name: "data[udid]", Value: "udid-mp-body"},
		{Name: "data[data]", Value: `{"cmd":"multipart","n":7}`},
	}, url.Values{"data[udid]": {"udid-mp-query"}}, nil)
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("multipart sendmessage 失败: code=%d msg=%q", code, resp.Msg)
	}
	env.messages.waitCount(t, 1, 2*time.Second)
	var forwarded struct {
		UDID string          `json:"udid"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(env.messages.packetAt(0), &forwarded); err != nil {
		t.Fatalf("multipart 转发消息不是合法 JSON: %v", err)
	}
	if forwarded.UDID != "udid-mp-query" {
		t.Fatalf("方括号键 udid = %q, 期望 Query 覆盖值 udid-mp-query", forwarded.UDID)
	}
	var forwardedData string
	if err := json.Unmarshal(forwarded.Data, &forwardedData); err != nil || !strings.Contains(forwardedData, `"cmd":"multipart"`) {
		t.Fatalf("方括号键 data 载荷异常: %s", forwarded.Data)
	}

	// 顶层 udid + JSON 对象 data 的 multipart 形态应保留对象结构。
	env.setTerminal(t, "udid-mp-top", time.Now().Unix())
	resp = env.doMultipart(t, "/api/shouhuojictl/sendmessage", []multipartField{
		{Name: "udid", Value: "udid-mp-top"},
		{Name: "data", Value: `{"cmd":"multipart-object","n":8}`},
	}, nil, nil)
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("multipart 顶层 udid 转发失败: code=%d msg=%q", code, resp.Msg)
	}
	env.messages.waitCount(t, 2, 2*time.Second)
	assertMessagePayload(t, env.messages.packetAt(1), "udid-mp-top", "", map[string]any{
		"cmd": "multipart-object", "n": 8,
	})
}

// TestStartFlow 覆盖 start 的参数校验、离线拒单、成功下发、超时回调与监控键提前删除。
func TestStartFlow(t *testing.T) {
	const callbackDelay = 200 * time.Millisecond
	env := newTestEnv(t, envOptions{startCallbackDelay: callbackDelay})
	env.onlineDevice(t, testMacNo)
	notify := env.callbackURL("/callback/start")

	badForms := []url.Values{
		{"sysnum": {"1"}, "notify_url": {notify}},
		{"macno": {testMacNo}, "notify_url": {notify}},
		{"macno": {testMacNo}, "sysnum": {"0"}, "notify_url": {notify}},
		{"macno": {testMacNo}, "sysnum": {"1"}},
		{"macno": {testMacNo}, "sysnum": {"4294967296"}, "notify_url": {notify}},
	}
	for i, form := range badForms {
		resp := env.post(t, "/api/shouhuojictl/start", form)
		if code := resp.numericCode(t); code != 0 || resp.Msg != "参数错误" {
			t.Fatalf("第 %d 组参数: code=%d msg=%q, 期望 0/参数错误", i, code, resp.Msg)
		}
	}

	if resp := env.post(t, "/api/shouhuojictl/start", url.Values{
		"macno": {"0000000000000001"}, "sysnum": {"1"}, "notify_url": {notify},
	}); resp.numericCode(t) != 0 || resp.Msg != "设备不存在" {
		t.Fatalf("未知设备应返回 设备不存在, 实际 code=%s msg=%q", resp.Code, resp.Msg)
	}

	offlineMac := "0862813083763399"
	env.offlineDevice(t, offlineMac)
	if resp := env.post(t, "/api/shouhuojictl/start", url.Values{
		"macno": {offlineMac}, "sysnum": {"1"}, "notify_url": {notify},
	}); resp.numericCode(t) != 0 || resp.Msg != "设备不在线" {
		t.Fatalf("离线设备应拒单, 实际 code=%s msg=%q", resp.Code, resp.Msg)
	}
	if frames := env.device.framesOf(cmdStart); len(frames) != 0 {
		t.Fatalf("拒单请求不应下发 UDP, 实际收到 %d 帧", len(frames))
	}

	successForm := url.Values{
		"macno":      {testMacNo},
		"sysnum":     {"4242"},
		"money":      {"500"},
		"type":       {"01"},
		"time":       {"60"},
		"notify_url": {notify},
	}
	resp := env.post(t, "/api/shouhuojictl/start", successForm)
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("start 成功响应异常: code=%d msg=%q", code, resp.Msg)
	}
	data := resp.dataMap(t)
	if data["ip"] != "127.0.0.1" {
		t.Fatalf("start 回显 ip = %v, 期望 127.0.0.1", data["ip"])
	}
	if got := asInt(t, data["port"]); got != env.device.addr().Port {
		t.Fatalf("start 回显 port = %d, 期望 %d", got, env.device.addr().Port)
	}
	if raw, err := env.mr.Get(testMacNo + ":start"); err != nil || !strings.Contains(raw, notify) {
		t.Fatalf(":start 回调配置异常: raw=%q err=%v", raw, err)
	}
	respKey := testMacNo + ":response_4242"
	if !env.mr.Exists(respKey) {
		t.Fatalf("缺少 %s 监控键", respKey)
	}

	frames := env.device.waitFrames(t, cmdStart, 1, time.Second)
	wantFrame, err := protocol.BuildStartFrame(testMacNo, 4242, 500, "01", 60)
	if err != nil {
		t.Fatalf("构造期望 start 帧失败: %v", err)
	}
	if !bytes.Equal(frames[0].Raw, wantFrame) {
		t.Fatalf("start 下行帧不一致:\n got=%X\nwant=%X", frames[0].Raw, wantFrame)
	}

	// 无设备应答时应异步回调，并在领取时原子删除监控键。
	hit := env.callbacks.wait(t, "/callback/start", 2*time.Second)
	wantValues := map[string]string{
		"code":          "-1",
		"data[mactype]": "start",
		"data[status]":  "-1",
		"data[sysnum]":  "4242",
		"data[macno]":   testMacNo,
	}
	for key, want := range wantValues {
		if got := hit.Values.Get(key); got != want {
			t.Fatalf("超时回调 %s = %q, 期望 %q（body=%s）", key, got, want, hit.Body)
		}
	}
	if hit.Values.Get("msg") == "" {
		t.Fatalf("超时回调缺少 msg: %s", hit.Body)
	}
	if env.mr.Exists(respKey) {
		t.Fatalf("超时回调后监控键 %s 应已被原子删除", respKey)
	}

	// 提前删除监控键后，超时任务领取失败，不应再触发回调。
	before := env.callbacks.count("/callback/start")
	earlyForm := url.Values{
		"macno":      {testMacNo},
		"sysnum":     {"5252"},
		"notify_url": {notify},
		"type":       {"01"},
	}
	if resp := env.post(t, "/api/shouhuojictl/start", earlyForm); resp.numericCode(t) != 1 {
		t.Fatalf("第二次 start 应成功接单: code=%s msg=%q", resp.Code, resp.Msg)
	}
	earlyKey := testMacNo + ":response_5252"
	if !env.mr.Exists(earlyKey) {
		t.Fatalf("缺少 %s 监控键", earlyKey)
	}
	if !env.mr.Del(earlyKey) {
		t.Fatalf("删除监控键失败: %s 不存在", earlyKey)
	}
	time.Sleep(3 * callbackDelay)
	if after := env.callbacks.count("/callback/start"); after != before {
		t.Fatalf("监控键已删除仍触发超时回调: before=%d after=%d", before, after)
	}
}

// TestStartWatcherCapacity 验证监控池满时既不发包，也不会覆盖已受理的回调配置。
func TestStartWatcherCapacity(t *testing.T) {
	env := newTestEnv(t, envOptions{startCallbackDelay: time.Minute, maxStartWatchers: 1})
	env.onlineDevice(t, testMacNo)
	form := url.Values{
		"macno": {testMacNo}, "sysnum": {"11"}, "type": {"01"},
		"notify_url": {env.callbackURL("/callback/first")},
	}
	if resp := env.post(t, "/api/shouhuojictl/start", form); resp.numericCode(t) != 1 {
		t.Fatalf("首次开机未受理: %+v", resp)
	}
	env.device.waitFrames(t, cmdStart, 1, time.Second)

	form.Set("sysnum", "12")
	form.Set("notify_url", env.callbackURL("/callback/rejected"))
	if resp := env.post(t, "/api/shouhuojictl/start", form); resp.numericCode(t) != 0 || resp.Msg != "服务繁忙" {
		t.Fatalf("监控池满应拒单: %+v", resp)
	}
	if env.mr.Exists(testMacNo + ":response_12") {
		t.Fatal("拒单请求写入了超时监控键")
	}
	raw, err := env.mr.Get(testMacNo + ":start")
	if err != nil || !strings.Contains(raw, "/callback/first") {
		t.Fatalf("已受理的回调配置被覆盖: raw=%q err=%v", raw, err)
	}
	if frames := env.device.framesOf(cmdStart); len(frames) != 1 {
		t.Fatalf("仅首次请求应下发 UDP, 实际收到 %d 帧", len(frames))
	}
}

// TestStartSendFailureReleasesWatcher 验证发包失败后清理监控记录并归还名额。
func TestStartSendFailureReleasesWatcher(t *testing.T) {
	env := newTestEnv(t, envOptions{startCallbackDelay: time.Minute, maxStartWatchers: 1})
	if err := env.mr.Set(testMacNo+":COM", fmt.Sprintf(`{"ip":"invalid","port":7518,"lastbeat":%d}`, time.Now().Unix())); err != nil {
		t.Fatal(err)
	}
	form := url.Values{
		"macno": {testMacNo}, "sysnum": {"31"}, "type": {"01"},
		"notify_url": {env.callbackURL("/callback/start")},
	}
	if resp := env.post(t, "/api/shouhuojictl/start", form); resp.numericCode(t) != 0 || resp.Msg != "发送失败" {
		t.Fatalf("目标地址无效应返回发送失败: %+v", resp)
	}
	if env.mr.Exists(testMacNo + ":response_31") {
		t.Fatal("发送失败后仍保留监控记录")
	}

	env.onlineDevice(t, testMacNo)
	if resp := env.post(t, "/api/shouhuojictl/start", form); resp.numericCode(t) != 1 {
		t.Fatalf("发送失败后监控名额应可复用: %+v", resp)
	}
	env.device.waitFrames(t, cmdStart, 1, time.Second)
}

// TestStartRetryOwnsTimeout 验证重复流水只由最后一次受理的请求触发超时回调。
func TestStartRetryOwnsTimeout(t *testing.T) {
	env := newTestEnv(t, envOptions{startCallbackDelay: 500 * time.Millisecond})
	env.onlineDevice(t, testMacNo)
	form := url.Values{
		"macno": {testMacNo}, "sysnum": {"21"}, "type": {"01"},
		"notify_url": {env.callbackURL("/callback/retry")},
	}
	key := testMacNo + ":response_21"
	var previous string
	for range 2 {
		if resp := env.post(t, "/api/shouhuojictl/start", form); resp.numericCode(t) != 1 {
			t.Fatalf("开机未受理: %+v", resp)
		}
		raw, err := env.mr.Get(key)
		if err != nil || raw == previous {
			t.Fatalf("相同请求应生成不同的监控快照: raw=%q err=%v", raw, err)
		}
		previous = raw
	}

	form.Set("notify_url", env.callbackURL("/callback/latest"))
	if resp := env.post(t, "/api/shouhuojictl/start", form); resp.numericCode(t) != 1 {
		t.Fatalf("最后一次开机未受理: %+v", resp)
	}
	hit := env.callbacks.wait(t, "/callback/latest", 2*time.Second)
	if hit.Values.Has("data[_watch_token]") || env.mr.Exists(key) {
		t.Fatalf("超时回调泄漏监控标识或未清理监控键: %s", hit.Body)
	}
	if count := env.callbacks.count("/callback/retry"); count != 0 {
		t.Fatalf("已有更新请求时旧监控不应回调, 实际 %d 次", count)
	}
}

// TestStopFlow 覆盖 :jump 覆盖 sysnum、设备停止应答回填 data 与 StopWaitTimeout=0 立即返回。
func TestStopFlow(t *testing.T) {
	env := newTestEnv(t, envOptions{stopWait: 2 * time.Second})
	env.onlineDevice(t, testMacNo)

	if err := env.mr.Set(testMacNo+":jump", `{"sysnum":555,"macnum":666}`); err != nil {
		t.Fatalf("写入 :jump 失败: %v", err)
	}
	resp := env.post(t, "/api/shouhuojictl/stop", url.Values{
		"macno":      {testMacNo},
		"sysnum":     {"111"},
		"notify_url": {env.callbackURL("/callback/stop")},
		"sign":       {"abc"},
	})
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("stop 响应异常: code=%d msg=%q", code, resp.Msg)
	}
	data := resp.dataMap(t)
	if got := asInt(t, data["sysnum"]); got != 555 {
		t.Fatalf("stop 回填 sysnum = %d, 期望 555（来自 :jump）", got)
	}
	if data["source"] != "device" {
		t.Fatalf("stop 回填数据不是设备应答: %v", data)
	}

	frames := env.device.waitFrames(t, cmdStop, 1, time.Second)
	wantFrame, err := protocol.BuildStopFrame(testMacNo, 555)
	if err != nil {
		t.Fatalf("构造期望 stop 帧失败: %v", err)
	}
	if !bytes.Equal(frames[0].Raw, wantFrame) {
		t.Fatalf("stop 下行帧未使用 :jump 的 sysnum:\n got=%X\nwant=%X", frames[0].Raw, wantFrame)
	}
	ackKey := fmt.Sprintf("%s:09C002%d", testMacNo, 555)
	if env.mr.Exists(ackKey) {
		t.Fatalf("停止应答键 %s 应已被原子删除", ackKey)
	}
	if raw, err := env.mr.Get(testMacNo + ":stop"); err != nil || !strings.Contains(raw, `"sign":"abc"`) {
		t.Fatalf(":stop 配置异常: raw=%q err=%v", raw, err)
	}

	// StopWaitTimeout=0：发包后立即返回，不轮询应答。
	immediate := newTestEnv(t, envOptions{immediateStop: true})
	immediate.onlineDevice(t, testMacNo)
	startedAt := time.Now()
	resp = immediate.post(t, "/api/shouhuojictl/stop", url.Values{
		"macno":  {testMacNo},
		"sysnum": {"777"},
	})
	elapsed := time.Since(startedAt)
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("立即返回的 stop 响应异常: code=%d msg=%q", code, resp.Msg)
	}
	if got := strings.TrimSpace(string(resp.Data)); got != `""` {
		t.Fatalf("StopWaitTimeout=0 时 data 应为空字符串, 实际 %s", got)
	}
	if elapsed > time.Second {
		t.Fatalf("StopWaitTimeout=0 应立即返回, 实际耗时 %v", elapsed)
	}
}

// TestStopDefaultSysnumAndNegativeAck 覆盖 stop 不传 sysnum 且无 :jump 时轮询 <macno>:09C002（无尾随 0），
// 并验证应答中的负值 sysnum 不会被误判为满足 >= 0 而提前消费。
func TestStopDefaultSysnumAndNegativeAck(t *testing.T) {
	env := newTestEnv(t, envOptions{stopWait: 400 * time.Millisecond, pollInterval: 10 * time.Millisecond})
	env.onlineDevice(t, testMacNo)
	env.device.setAutoStopAck(false)

	// ackQueue 由测试按需投递应答，保证请求已进入轮询后再写入。
	ackQueue := make(chan map[string]any, 2)
	env.device.setHook(func(frame deviceFrame) {
		if frame.Cmd != cmdStop {
			return
		}
		select {
		case payload := <-ackQueue:
			env.device.writeJSON(testMacNo+":09C002", payload)
		default:
		}
	})

	// 预置错误的 :09C0020 诱饵键：若实现仍拼尾随 0，会读到 source=wrong-key 而暴露缺陷。
	if err := env.mr.Set(testMacNo+":09C0020", `{"ctime":1,"sysnum":0,"source":"wrong-key"}`); err != nil {
		t.Fatalf("写入诱饵键失败: %v", err)
	}

	ackQueue <- map[string]any{"ctime": time.Now().Unix(), "sysnum": -1, "source": "negative"}
	resp := env.post(t, "/api/shouhuojictl/stop", url.Values{"macno": {testMacNo}})
	frames := env.device.waitFrames(t, cmdStop, 1, time.Second)
	if got := binary.BigEndian.Uint32(frames[0].Payload[1:5]); got != 0 {
		t.Fatalf("缺省 sysnum 的下发帧流水 = %d, 期望 0", got)
	}
	if got := strings.TrimSpace(string(resp.Data)); got != `""` {
		t.Fatalf("负值 sysnum=-1 不应被判定为有效应答, 实际 data=%s", resp.Data)
	}
	if raw, err := env.mr.Get(testMacNo + ":09C002"); err != nil || !strings.Contains(raw, "-1") {
		t.Fatalf("负值应答应保持未被消费, raw=%q err=%v", raw, err)
	}

	// 覆盖为合法 sysnum=0 的应答后，应命中 :09C002 并被原子删除。
	ackQueue <- map[string]any{"ctime": time.Now().Unix(), "sysnum": 0, "source": "positive"}
	resp = env.post(t, "/api/shouhuojictl/stop", url.Values{"macno": {testMacNo}})
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("stop 响应异常: code=%d msg=%q", code, resp.Msg)
	}
	data := resp.dataMap(t)
	if asInt(t, data["sysnum"]) != 0 || data["source"] != "positive" {
		t.Fatalf("stop 未回填 :09C002 应答: %v", data)
	}
	if env.mr.Exists(testMacNo + ":09C002") {
		t.Fatalf("合法应答应被原子删除: %s 仍存在", testMacNo+":09C002")
	}
	if !env.mr.Exists(testMacNo + ":09C0020") {
		t.Fatalf("实现不应读取 :09C0020 诱饵键")
	}
}

// TestSyncCommandAcks 覆盖 mode/modeSet/prescription/amap/check_upgrade 的 UDP 下发、应答回填与原子删键。
func TestSyncCommandAcks(t *testing.T) {
	env := newTestEnv(t, envOptions{syncWait: time.Second, checkUpgradeWait: time.Second})
	env.onlineDevice(t, testMacNo)

	modeForm := url.Values{
		"macno": {testMacNo}, "mode": {"1"}, "max_rate": {"2"}, "min_rate": {"3"},
		"start_rate": {"4"}, "time": {"5"}, "key": {"6"}, "value1": {"7"}, "value2": {"8"},
	}
	resp := env.post(t, "/api/shouhuojictl/mode", modeForm)
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("mode 响应异常: code=%d msg=%q", code, resp.Msg)
	}
	outer := resp.dataMap(t)
	if len(outer) != 2 {
		t.Fatalf("mode 应答应保留 ctime/data 两层结构, 实际 %v", outer)
	}
	inner := resp.innerData(t)
	if inner["macno"] != testMacNo {
		t.Fatalf("mode 应答 data.data.macno = %v, 期望 %s", inner["macno"], testMacNo)
	}
	wantModeAck := map[string]int{
		"mode": 1, "max_rate": 2, "min_rate": 3, "start_rate": 4,
		"time": 5, "key": 6, "value1": 7, "value2": 8, "status": 0, "result": 0,
	}
	for key, want := range wantModeAck {
		if got := asInt(t, inner[key]); got != want {
			t.Fatalf("mode 应答 data.data[%s] = %d, 期望 %d（%s）", key, got, want, resp.Data)
		}
	}
	if env.mr.Exists(testMacNo + ":09C6") {
		t.Fatalf("mode 应答键未原子删除")
	}
	frames := env.device.waitFrames(t, cmdMode, 1, time.Second)
	wantMode, err := protocol.BuildModeFrame(testMacNo, protocol.ModeParams{
		Mode: 1, MaxRate: 2, MinRate: 3, StartRate: 4, Time: 5, Key: 6, Value1: 7, Value2: 8,
	})
	if err != nil {
		t.Fatalf("构造期望 mode 帧失败: %v", err)
	}
	if !bytes.Equal(frames[0].Raw, wantMode) {
		t.Fatalf("mode 下行帧不一致:\n got=%X\nwant=%X", frames[0].Raw, wantMode)
	}

	// modeSet 同时覆盖 GET 请求路径。
	resp = env.get(t, "/api/shouhuojictl/modeset", url.Values{
		"macno": {testMacNo}, "mode": {"9"}, "max_rate": {"10"}, "min_rate": {"11"},
		"start_rate": {"12"}, "time": {"13"}, "key": {"14"}, "value1": {"15"}, "value2": {"16"},
	})
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("modeSet 响应异常: code=%d msg=%q", code, resp.Msg)
	}
	inner = resp.innerData(t)
	if inner["macno"] != testMacNo || asInt(t, inner["mode"]) != 9 || asInt(t, inner["max_rate"]) != 10 {
		t.Fatalf("modeSet 未完整回填 data.data: %s", resp.Data)
	}
	if env.mr.Exists(testMacNo + ":09C6") {
		t.Fatalf("modeSet 应答键未原子删除")
	}
	frames = env.device.waitFrames(t, cmdMode, 2, time.Second)
	wantModeSet, err := protocol.BuildModeFrame(testMacNo, protocol.ModeParams{
		Mode: 9, MaxRate: 10, MinRate: 11, StartRate: 12, Time: 13, Key: 14, Value1: 15, Value2: 16,
	})
	if err != nil {
		t.Fatalf("构造期望 modeSet 帧失败: %v", err)
	}
	if !bytes.Equal(frames[1].Raw, wantModeSet) {
		t.Fatalf("modeSet 下行帧不一致:\n got=%X\nwant=%X", frames[1].Raw, wantModeSet)
	}

	resp = env.post(t, "/api/shouhuojictl/prescription", url.Values{
		"macno": {testMacNo}, "prescription_data": {"aabbcc"},
	})
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("prescription 响应异常: code=%d msg=%q", code, resp.Msg)
	}
	inner = resp.innerData(t)
	if asInt(t, inner["result"]) != 1 || asInt(t, inner["prescription_no"]) != 0xAA || inner["macno"] != testMacNo {
		t.Fatalf("prescription 未完整回填 data.data: %s", resp.Data)
	}
	if env.mr.Exists(testMacNo + ":09CB") {
		t.Fatalf("prescription 应答键未原子删除")
	}
	frames = env.device.waitFrames(t, cmdPrescription, 1, time.Second)
	wantPrescription, err := protocol.BuildPrescriptionFrame(testMacNo, "AABBCC")
	if err != nil {
		t.Fatalf("构造期望 prescription 帧失败: %v", err)
	}
	if !bytes.Equal(frames[0].Raw, wantPrescription) {
		t.Fatalf("prescription 下行帧不一致:\n got=%X\nwant=%X", frames[0].Raw, wantPrescription)
	}

	resp = env.post(t, "/api/shouhuojictl/amap", url.Values{"macno": {testMacNo}})
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("amap 响应异常: code=%d msg=%q", code, resp.Msg)
	}
	inner = resp.innerData(t)
	if inner["lat"] != "22.5431" || inner["lng"] != "114.0579" || asInt(t, inner["status"]) != 0 || inner["macno"] != testMacNo {
		t.Fatalf("amap 未完整回填 data.data: %s", resp.Data)
	}
	if env.mr.Exists(testMacNo + ":09C8") {
		t.Fatalf("amap 应答键未原子删除")
	}
	frames = env.device.waitFrames(t, cmdAmap, 1, time.Second)
	wantAmap, err := protocol.BuildAmapFrame(testMacNo)
	if err != nil {
		t.Fatalf("构造期望 amap 帧失败: %v", err)
	}
	if !bytes.Equal(frames[0].Raw, wantAmap) {
		t.Fatalf("amap 下行帧不一致:\n got=%X\nwant=%X", frames[0].Raw, wantAmap)
	}

	resp = env.post(t, "/api/shouhuojictl/check_upgrade", url.Values{
		"macno": {testMacNo}, "version": {"1234"}, "dev_type": {"01"},
	})
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("check_upgrade 响应异常: code=%d msg=%q", code, resp.Msg)
	}
	checkData := resp.dataMap(t)
	if asInt(t, checkData["status"]) != 1 || checkData["macno"] != testMacNo {
		t.Fatalf("check_upgrade 平铺应答回填异常: %v", checkData)
	}
	if env.mr.Exists(testMacNo + ":check_update") {
		t.Fatalf("check_upgrade 应答键未原子删除")
	}
	frames = env.device.waitFrames(t, cmdCheckUpgrade, 1, time.Second)
	wantCheck, err := protocol.BuildCheckUpgradeFrame(testMacNo, "1234", "01")
	if err != nil {
		t.Fatalf("构造期望 check_upgrade 帧失败: %v", err)
	}
	if !bytes.Equal(frames[0].Raw, wantCheck) {
		t.Fatalf("check_upgrade 下行帧不一致:\n got=%X\nwant=%X", frames[0].Raw, wantCheck)
	}

	// 缺参与离线都应返回 code 0。
	if resp := env.post(t, "/api/shouhuojictl/check_upgrade", url.Values{"version": {"1234"}}); resp.numericCode(t) != 0 || resp.Msg != "缺少参数" {
		t.Fatalf("check_upgrade 缺参应返回 code 0/缺少参数, 实际 code=%s msg=%q", resp.Code, resp.Msg)
	}
	offlineMac := "0862813083763399"
	env.offlineDevice(t, offlineMac)
	if resp := env.post(t, "/api/shouhuojictl/check_upgrade", url.Values{
		"macno": {offlineMac}, "version": {"1234"}, "dev_type": {"01"},
	}); resp.numericCode(t) != 0 || resp.Msg != "设备不在线" {
		t.Fatalf("check_upgrade 离线应返回 code 0/设备不在线, 实际 code=%s msg=%q", resp.Code, resp.Msg)
	}
}

// TestCheckUpgradeDoesNotBlockControls 验证 check_upgrade 不占用同设备的控制指令锁：
// 在其 20s（测试内 5s）轮询等待期间，同 macno 的 mode/stop 必须立即下发并返回。
func TestCheckUpgradeDoesNotBlockControls(t *testing.T) {
	env := newTestEnv(t, envOptions{
		checkUpgradeWait: 5 * time.Second,
		syncWait:         time.Second,
		stopWait:         time.Second,
		pollInterval:     10 * time.Millisecond,
	})
	env.onlineDevice(t, testMacNo)
	// 静默 check_upgrade 应答，确保请求保持挂起直到测试补写。
	env.device.setAutoCheckAck(false)

	checkCh := env.postAsync("/api/shouhuojictl/check_upgrade", url.Values{
		"macno": {testMacNo}, "version": {"1234"}, "dev_type": {"01"},
	})
	env.device.waitFrames(t, cmdCheckUpgrade, 1, time.Second)

	// mode 不应被 check_upgrade 的 5s 轮询阻塞。
	modeStart := time.Now()
	resp := env.post(t, "/api/shouhuojictl/mode", url.Values{
		"macno": {testMacNo}, "mode": {"1"}, "max_rate": {"2"}, "min_rate": {"3"},
		"start_rate": {"4"}, "time": {"5"}, "key": {"6"}, "value1": {"7"}, "value2": {"8"},
	})
	modeCost := time.Since(modeStart)
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("check_upgrade 等待期间 mode 失败: code=%d msg=%q", code, resp.Msg)
	}
	if modeCost > time.Second {
		t.Fatalf("mode 被 check_upgrade 阻塞, 耗时 %v", modeCost)
	}
	if inner := resp.innerData(t); asInt(t, inner["mode"]) != 1 {
		t.Fatalf("mode 应答异常: %s", resp.Data)
	}

	// stop 同样应立即下发并拿到设备应答。
	stopStart := time.Now()
	resp = env.post(t, "/api/shouhuojictl/stop", url.Values{
		"macno": {testMacNo}, "sysnum": {"42"},
	})
	stopCost := time.Since(stopStart)
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("check_upgrade 等待期间 stop 失败: code=%d msg=%q", code, resp.Msg)
	}
	if stopCost > time.Second {
		t.Fatalf("stop 被 check_upgrade 阻塞, 耗时 %v", stopCost)
	}
	if got := asInt(t, resp.dataMap(t)["sysnum"]); got != 42 {
		t.Fatalf("stop 应答 sysnum = %d, 期望 42", got)
	}
	env.device.waitFrames(t, cmdMode, 1, time.Second)
	env.device.waitFrames(t, cmdStop, 1, time.Second)

	// 控制指令已完成时 check_upgrade 仍应挂起等待设备应答。
	select {
	case result := <-checkCh:
		t.Fatalf("check_upgrade 不应在设备应答前返回: err=%v code=%s", result.err, result.envelope.Code)
	default:
	}

	// 补写 :check_update 平铺应答，check_upgrade 应正常返回。
	ack := fmt.Sprintf(`{"macno":%q,"status":1,"ctime":%d}`, testMacNo, time.Now().Unix())
	if err := env.mr.Set(testMacNo+":check_update", ack); err != nil {
		t.Fatalf("写入 check_update 应答失败: %v", err)
	}
	var result asyncEnvelope
	select {
	case result = <-checkCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("check_upgrade 未在补写应答后返回")
	}
	if result.err != nil {
		t.Fatalf("check_upgrade 请求失败: %v", result.err)
	}
	if code := result.envelope.numericCode(t); code != 1 {
		t.Fatalf("check_upgrade 响应异常: code=%d msg=%q", code, result.envelope.Msg)
	}
	checkData := result.envelope.dataMap(t)
	if asInt(t, checkData["status"]) != 1 || checkData["macno"] != testMacNo {
		t.Fatalf("check_upgrade 应答回填异常: %v", checkData)
	}
}

// assertUpgradeChunk 校验 OTA 分块的 flag、偏移、0xFF 补齐与块内 CRC16。
func assertUpgradeChunk(t *testing.T, frame deviceFrame, wantFlag uint8, wantOffset uint32, wantData []byte) {
	t.Helper()
	if frame.Cmd != cmdUpgrade {
		t.Fatalf("指令字 = %04X, 期望 %04X", frame.Cmd, cmdUpgrade)
	}
	if len(frame.Payload) != 521 {
		t.Fatalf("OTA 分块载荷长度 = %d, 期望 521", len(frame.Payload))
	}
	if frame.Payload[0] != wantFlag {
		t.Fatalf("分块 flag = %d, 期望 %d", frame.Payload[0], wantFlag)
	}
	if got := binary.BigEndian.Uint32(frame.Payload[3:7]); got != wantOffset {
		t.Fatalf("分块偏移 = %d, 期望 %d", got, wantOffset)
	}
	data := frame.Payload[7:519]
	if len(wantData) > len(data) {
		t.Fatalf("期望数据 %d 字节超过分块容量 %d", len(wantData), len(data))
	}
	if !bytes.Equal(data[:len(wantData)], wantData) {
		t.Fatalf("偏移 %d 的分块数据不一致:\n got=%X\nwant=%X", wantOffset, data[:len(wantData)], wantData)
	}
	for i := len(wantData); i < len(data); i++ {
		if data[i] != 0xFF {
			t.Fatalf("偏移 %d 的第 %d 字节应补 0xFF, 实际 %02X", wantOffset, i, data[i])
		}
	}
	if got, want := binary.BigEndian.Uint16(frame.Payload[519:521]), deviceproto.CRC16(data); got != want {
		t.Fatalf("分块 CRC16 = %04X, 期望 %04X", got, want)
	}
}

// TestUpgradeFlow 覆盖升级接单、固件分块重试、真机 flag=2 应答消费、进度写入、成功回调与状态清理。
func TestUpgradeFlow(t *testing.T) {
	env := newTestEnv(t, envOptions{syncWait: time.Second, chunkTimeout: 3 * time.Second})
	env.onlineDevice(t, testMacNo)
	callbackURL := env.callbackURL("/callback/ota")
	firmwarePath := env.httpSrv.URL + "/firmware.bin"

	// HEAD 404 使用独立回调地址，避免失败回调混入后续成功回调的计数。
	missingCB := env.callbackURL("/callback/ota-missing")
	resp := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
		"macno": {testMacNo}, "path": {env.httpSrv.URL + "/missing.bin"}, "url": {missingCB}, "version": {"1234"},
	})
	if code := resp.numericCode(t); code != 0 || resp.Msg != "文件不存在" {
		t.Fatalf("固件 HEAD 404 应返回 code 0/文件不存在, 实际 code=%s msg=%q", resp.Code, resp.Msg)
	}
	missingHit := env.callbacks.wait(t, "/callback/ota-missing", 2*time.Second)
	if missingHit.Values.Get("code") != "0" || missingHit.Values.Get("msg") != "升级失败" {
		t.Fatalf("HEAD 404 应异步回调 code=0/升级失败, 实际 %s", missingHit.Body)
	}

	// 真机 09C3 上行应答的 flag 固定为 2（不回显下行 0/1）。
	// 第一块首次应答 status=1 触发整块重发；最后一块先写入过期时间戳的失败应答再写入正常应答。
	const deviceAckFlag = 2
	env.device.setUpgradeHandler(func(frame deviceFrame, attempt int, speed string) {
		offset := binary.BigEndian.Uint32(frame.Payload[3:7])
		if offset == 0 && attempt == 1 {
			env.device.writeUpdate(testMacNo, 1, deviceAckFlag)
			return
		}
		if offset == 512 {
			env.device.writeJSON(testMacNo+":update", map[string]any{
				"ctime": time.Now().Unix() - 10, "status": 3, "flag": deviceAckFlag,
			})
			time.Sleep(80 * time.Millisecond)
		}
		env.device.writeUpdate(testMacNo, 0, deviceAckFlag)
	})

	resp = env.post(t, "/api/shouhuojictl/upgrade", url.Values{
		"macno": {testMacNo}, "path": {firmwarePath}, "url": {callbackURL}, "version": {"1234"},
	})
	if got := strings.TrimSpace(string(resp.Code)); got != `"1"` {
		t.Fatalf("upgrade 接单 code 应为字符串 \"1\", 实际 %s", resp.Code)
	}
	if !strings.Contains(resp.Msg, "升级中") {
		t.Fatalf("upgrade 接单 msg 异常: %q", resp.Msg)
	}

	hit := env.callbacks.wait(t, "/callback/ota", 5*time.Second)
	if hit.Values.Get("code") != "1" {
		t.Fatalf("升级成功回调 code = %q, 期望 1（body=%s）", hit.Values.Get("code"), hit.Body)
	}
	if !strings.Contains(hit.Values.Get("msg"), "升级成功") || hit.Values.Get("macno") != testMacNo {
		t.Fatalf("升级成功回调内容异常: %s", hit.Body)
	}
	if count := env.callbacks.count("/callback/ota"); count != 1 {
		t.Fatalf("只应有一次成功回调, 实际 %d 次（过期应答不应被消费）", count)
	}

	frames := env.device.waitFrames(t, cmdUpgrade, 3, 2*time.Second)
	if len(frames) != 3 {
		t.Fatalf("OTA 帧数 = %d, 期望 3（2 块 + 首块一次重发）", len(frames))
	}
	assertUpgradeChunk(t, frames[0], 0, 0, env.firmware[:512])
	assertUpgradeChunk(t, frames[1], 0, 0, env.firmware[:512])
	assertUpgradeChunk(t, frames[2], 1, 512, env.firmware[512:])
	if got := env.device.attemptsOf(0); got != 2 {
		t.Fatalf("首块下发次数 = %d, 期望 2", got)
	}
	if got := env.device.attemptsOf(512); got != 1 {
		t.Fatalf("末块下发次数 = %d, 期望 1", got)
	}
	if got := env.device.speedAt(512); got != "50%" {
		t.Fatalf("末块应答前 :upgrade_speed = %q, 期望 50%%", got)
	}
	waitFor(t, 2*time.Second, func() bool {
		return !env.mr.Exists(testMacNo+":upgrade") && !env.mr.Exists(testMacNo+":upgrade_speed")
	}, "升级结束后清理 :upgrade 与 :upgrade_speed")
	if errs := env.device.errors(); len(errs) != 0 {
		t.Fatalf("设备模拟器异常: %v", errs)
	}
}

// TestUpgradeConcurrentRejected 验证同设备并发升级被拒单且不破坏进行中的任务，任务结束后可再次接单。
func TestUpgradeConcurrentRejected(t *testing.T) {
	env := newTestEnv(t, envOptions{syncWait: time.Second, chunkTimeout: 3 * time.Second})
	env.onlineDevice(t, testMacNo)
	// 运行中任务与被拒请求使用不同回调地址，才能证明拒单没有误发失败回调。
	runningCB := env.callbackURL("/callback/ota-running")
	rejectedCB := env.callbackURL("/callback/ota-rejected")
	runningForm := url.Values{
		"macno": {testMacNo}, "path": {env.httpSrv.URL + "/firmware.bin"}, "url": {runningCB}, "version": {"1234"},
	}
	rejectedForm := url.Values{
		"macno": {testMacNo}, "path": {env.httpSrv.URL + "/firmware.bin"}, "url": {rejectedCB}, "version": {"1234"},
	}

	env.device.setUpgradeHandler(func(frame deviceFrame, attempt int, speed string) {
		offset := binary.BigEndian.Uint32(frame.Payload[3:7])
		flag := frame.Payload[0]
		if offset == 0 && attempt == 1 {
			// 拖住首个任务，确保第二个请求落在升级进行中。
			time.Sleep(250 * time.Millisecond)
		}
		env.device.writeUpdate(testMacNo, 0, int(flag))
	})

	first := env.post(t, "/api/shouhuojictl/upgrade", runningForm)
	if first.stringCode() != "1" {
		t.Fatalf("首个升级应接单, code=%s msg=%q", first.Code, first.Msg)
	}

	second := env.post(t, "/api/shouhuojictl/upgrade", rejectedForm)
	if code := second.numericCode(t); code != 0 {
		t.Fatalf("同设备并发升级应被拒单, code=%d msg=%q", code, second.Msg)
	}
	if !strings.Contains(second.Msg, "正在升级中") {
		t.Fatalf("拒单 msg 异常: %q", second.Msg)
	}

	// ErrDeviceBusy 不得触发失败回调，否则会把进行中的任务状态提前解锁或污染上游。
	time.Sleep(200 * time.Millisecond)
	if count := env.callbacks.count("/callback/ota-rejected"); count != 0 {
		hit, _ := env.callbacks.first("/callback/ota-rejected")
		t.Fatalf("同设备拒单误发了 %d 次失败回调: %s", count, hit.Body)
	}

	hit := env.callbacks.wait(t, "/callback/ota-running", 5*time.Second)
	if hit.Values.Get("code") != "1" {
		t.Fatalf("进行中的升级被拒单请求破坏: callback=%s", hit.Body)
	}
	if count := env.callbacks.count("/callback/ota-running"); count != 1 {
		t.Fatalf("运行中任务只应回调一次, 实际 %d 次", count)
	}
	frames := env.device.waitFrames(t, cmdUpgrade, 2, 2*time.Second)
	if len(frames) != 2 {
		t.Fatalf("进行中的任务应仍下发 2 块, 实际 %d 帧", len(frames))
	}
	assertUpgradeChunk(t, frames[0], 0, 0, env.firmware[:512])
	assertUpgradeChunk(t, frames[1], 1, 512, env.firmware[512:])

	// 任务结束后设备互斥锁应释放，可再次接单。
	third := env.post(t, "/api/shouhuojictl/upgrade", runningForm)
	if third.stringCode() != "1" {
		t.Fatalf("升级结束后应可再次接单, code=%s msg=%q", third.Code, third.Msg)
	}
	env.callbacks.waitCount(t, "/callback/ota-running", 2, 5*time.Second)
}

// TestUpgradeRejectFailureCallback 覆盖 OTA 拒单的两条失败回调路径：
// HEAD 404（文件不存在）与协程池满，均须异步 POST code=0&msg=升级失败 解锁上游 is_update=1。
// 同时确认同设备并发拒单（ErrDeviceBusy）不触发失败回调，避免打断进行中的任务。
func TestUpgradeRejectFailureCallback(t *testing.T) {
	t.Run("HEAD 404 触发失败回调", func(t *testing.T) {
		env := newTestEnv(t, envOptions{})
		env.onlineDevice(t, testMacNo)
		cb := env.callbackURL("/callback/ota-missing")
		resp := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno": {testMacNo}, "path": {env.httpSrv.URL + "/missing.bin"}, "url": {cb}, "version": {"1234"},
		})
		if code := resp.numericCode(t); code != 0 || resp.Msg != "文件不存在" {
			t.Fatalf("HEAD 404 应返回 code 0/文件不存在, 实际 code=%s msg=%q", resp.Code, resp.Msg)
		}
		hit := env.callbacks.wait(t, "/callback/ota-missing", 2*time.Second)
		if hit.Values.Get("code") != "0" || hit.Values.Get("msg") != "升级失败" || hit.Values.Get("macno") != testMacNo {
			t.Fatalf("HEAD 404 失败回调内容异常: %s", hit.Body)
		}
		if hit.Values.Get("time") == "" {
			t.Fatalf("HEAD 404 失败回调缺少 time: %s", hit.Body)
		}
	})

	t.Run("协程池满触发失败回调", func(t *testing.T) {
		const (
			busyMac = "0862813083763401"
			fullMac = "0862813083763402"
		)
		env := newTestEnv(t, envOptions{maxWorkers: 1, chunkTimeout: 5 * time.Second})
		env.onlineDevice(t, busyMac)
		env.onlineDevice(t, fullMac)
		busyCB := env.callbackURL("/callback/ota-busy")
		fullCB := env.callbackURL("/callback/ota-full")

		started := make(chan struct{})
		release := make(chan struct{})
		var startOnce, releaseOnce sync.Once
		closeRelease := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(closeRelease)

		env.device.setUpgradeHandler(func(frame deviceFrame, attempt int, speed string) {
			if frame.MacNo == busyMac && binary.BigEndian.Uint32(frame.Payload[3:7]) == 0 {
				startOnce.Do(func() { close(started) })
				select {
				case <-release:
				case <-time.After(20 * time.Second):
				}
			}
			env.device.writeUpdate(frame.MacNo, 0, int(frame.Payload[0]))
		})

		first := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno": {busyMac}, "path": {env.httpSrv.URL + "/firmware.bin"}, "url": {busyCB}, "version": {"1234"},
		})
		if first.stringCode() != "1" {
			t.Fatalf("首个升级应接单, code=%s msg=%q", first.Code, first.Msg)
		}
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatalf("首个升级任务未开始执行")
		}

		// 池容量为 1 且首个任务占满，第二台设备提交应被 ErrPoolFull 拒绝并异步回调失败。
		second := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno": {fullMac}, "path": {env.httpSrv.URL + "/firmware.bin"}, "url": {fullCB}, "version": {"1234"},
		})
		if code := second.numericCode(t); code != 0 {
			t.Fatalf("协程池满应拒单, code=%d msg=%q", code, second.Msg)
		}
		if !strings.Contains(second.Msg, "任务池已满") {
			t.Fatalf("池满拒单 msg 异常: %q", second.Msg)
		}
		fullHit := env.callbacks.wait(t, "/callback/ota-full", 2*time.Second)
		if fullHit.Values.Get("code") != "0" || fullHit.Values.Get("msg") != "升级失败" || fullHit.Values.Get("macno") != fullMac {
			t.Fatalf("池满失败回调内容异常: %s", fullHit.Body)
		}

		// 释放首个任务，进行中的升级应正常成功且不受池满拒单影响。
		closeRelease()
		busyHit := env.callbacks.wait(t, "/callback/ota-busy", 5*time.Second)
		if busyHit.Values.Get("code") != "1" || !strings.Contains(busyHit.Values.Get("msg"), "升级成功") {
			t.Fatalf("进行中的升级被池满拒单破坏: %s", busyHit.Body)
		}
		if count := env.callbacks.count("/callback/ota-full"); count != 1 {
			t.Fatalf("池满拒单只应回调一次, 实际 %d 次", count)
		}
		for _, frame := range env.device.framesOf(cmdUpgrade) {
			if frame.MacNo == fullMac {
				t.Fatalf("被拒设备 %s 不应收到任何升级分块", fullMac)
			}
		}
	})
}

// assertMessagePayload 校验 message 网关收到的信封：udid、trace_id 与 JSON 对象载荷。
func assertMessagePayload(t *testing.T, packet []byte, wantUDID, wantTrace string, wantData map[string]any) {
	t.Helper()
	var envelope struct {
		UDID    string          `json:"udid"`
		Data    json.RawMessage `json:"data"`
		TraceID string          `json:"trace_id"`
	}
	if err := json.Unmarshal(packet, &envelope); err != nil {
		t.Fatalf("消息包不是合法 JSON: %v（%s）", err, packet)
	}
	if envelope.UDID != wantUDID {
		t.Fatalf("消息 udid = %q, 期望 %q", envelope.UDID, wantUDID)
	}
	if envelope.TraceID == "" {
		t.Fatalf("消息缺少 trace_id: %s", packet)
	}
	if wantTrace != "" && envelope.TraceID != wantTrace {
		t.Fatalf("消息 trace_id = %q, 期望 %q", envelope.TraceID, wantTrace)
	}
	trimmed := bytes.TrimSpace(envelope.Data)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		t.Fatalf("消息 data 不是 JSON 对象: %s", envelope.Data)
	}
	var got map[string]any
	if err := json.Unmarshal(trimmed, &got); err != nil {
		t.Fatalf("消息 data 解析失败: %v（%s）", err, envelope.Data)
	}
	for key, want := range wantData {
		if value, ok := got[key]; !ok || fmt.Sprint(value) != fmt.Sprint(want) {
			t.Fatalf("消息 data[%s] = %v, 期望 %v（%s）", key, value, want, envelope.Data)
		}
	}
}

// TestSendMessageFlow 覆盖三层 udid 提取、终端离线拒绝与在线转发到 19999 网关。
func TestSendMessageFlow(t *testing.T) {
	env := newTestEnv(t, envOptions{})
	now := time.Now().Unix()
	for _, udid := range []string{"udid-layer1", "udid-layer2", "udid-layer3"} {
		env.setTerminal(t, udid, now)
	}

	// 第一层：顶层 udid 参数。
	resp := env.postHeaders(t, "/api/shouhuojictl/sendmessage", url.Values{
		"udid": {"udid-layer1"},
		"data": {`{"cmd":"on","n":1}`},
	}, map[string]string{"X-Trace-Id": "trace-layer-1"})
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("第一层 udid 转发失败: code=%d msg=%q", code, resp.Msg)
	}
	var echoed string
	if err := json.Unmarshal(resp.Data, &echoed); err != nil || echoed != `{"cmd":"on","n":1}` {
		t.Fatalf("sendMessage data 回显异常: %s", resp.Data)
	}
	env.messages.waitCount(t, 1, 2*time.Second)
	assertMessagePayload(t, env.messages.packetAt(0), "udid-layer1", "trace-layer-1", map[string]any{"cmd": "on", "n": 1})

	// 第二层：data JSON 对象内嵌 udid。
	resp = env.post(t, "/api/shouhuojictl/sendmessage", url.Values{
		"data": {`{"udid":"udid-layer2","data":{"cmd":"off","n":2}}`},
	})
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("第二层 udid 转发失败: code=%d msg=%q", code, resp.Msg)
	}
	env.messages.waitCount(t, 2, 2*time.Second)
	assertMessagePayload(t, env.messages.packetAt(1), "udid-layer2", "", map[string]any{"cmd": "off", "n": 2})

	// 第三层：data JSON 字符串内层再嵌 udid。
	resp = env.post(t, "/api/shouhuojictl/sendmessage", url.Values{
		"data": {`{"data":"{\"udid\":\"udid-layer3\",\"data\":{\"cmd\":\"ping\",\"n\":3}}"}`},
	})
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("第三层 udid 转发失败: code=%d msg=%q", code, resp.Msg)
	}
	env.messages.waitCount(t, 3, 2*time.Second)
	assertMessagePayload(t, env.messages.packetAt(2), "udid-layer3", "", map[string]any{"cmd": "ping", "n": 3})

	// 终端离线与完全缺参都应拒绝转发。
	if resp := env.post(t, "/api/shouhuojictl/sendmessage", url.Values{
		"udid": {"udid-offline"}, "data": {`{"cmd":"on"}`},
	}); resp.numericCode(t) != 0 || resp.Msg != "终端不在线" {
		t.Fatalf("离线终端应拒单, 实际 code=%s msg=%q", resp.Code, resp.Msg)
	}
	if resp := env.post(t, "/api/shouhuojictl/sendmessage", url.Values{
		"data": {`{"cmd":"on"}`},
	}); resp.numericCode(t) != 0 || resp.Msg != "终端不在线" {
		t.Fatalf("缺 udid 应拒单, 实际 code=%s msg=%q", resp.Code, resp.Msg)
	}
	time.Sleep(100 * time.Millisecond)
	if count := env.messages.count(); count != 3 {
		t.Fatalf("拒单请求不应转发消息, 实际包数 %d", count)
	}
}

// TestRelayMode 验证中转 7519 模式下指令封包、密钥与设备转发，以及同步应答链路。
func TestRelayMode(t *testing.T) {
	env := newTestEnv(t, envOptions{relay: true})
	env.onlineDevice(t, testMacNo)
	if !env.sender.UseRelay() {
		t.Fatalf("期望 UDP 发送器处于中转模式")
	}

	resp := env.post(t, "/api/shouhuojictl/amap", url.Values{"macno": {testMacNo}})
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("中转模式 amap 失败: code=%d msg=%q", code, resp.Msg)
	}
	relayInner := resp.innerData(t)
	if relayInner["lat"] != "22.5431" || relayInner["macno"] != testMacNo {
		t.Fatalf("中转模式未完整回填 data.data: %s", resp.Data)
	}

	frame := env.device.waitFrames(t, cmdAmap, 1, time.Second)[0]
	wantFrame, err := protocol.BuildAmapFrame(testMacNo)
	if err != nil {
		t.Fatalf("构造期望 amap 帧失败: %v", err)
	}
	if !bytes.Equal(frame.Raw, wantFrame) {
		t.Fatalf("中转转发后的 amap 帧不一致:\n got=%X\nwant=%X", frame.Raw, wantFrame)
	}

	packets := env.relay.waitPackets(t, 1, time.Second)
	packet := packets[0]
	if packet.Secret != "test-secret" {
		t.Fatalf("中转包 secret = %q, 期望 test-secret", packet.Secret)
	}
	if packet.IP != "127.0.0.1" || packet.Port != env.device.addr().Port {
		t.Fatalf("中转包目标 = %s:%d, 期望 127.0.0.1:%d", packet.IP, packet.Port, env.device.addr().Port)
	}
	decoded, err := base64.StdEncoding.DecodeString(packet.Command)
	if err != nil || !bytes.Equal(decoded, wantFrame) {
		t.Fatalf("中转包 command 解码不一致: err=%v got=%X", err, decoded)
	}

	// start 也走中转，覆盖异步回调分支。
	resp = env.post(t, "/api/shouhuojictl/start", url.Values{
		"macno": {testMacNo}, "sysnum": {"9001"}, "notify_url": {env.callbackURL("/callback/start")},
		"money": {"100"}, "type": {"01"}, "time": {"30"},
	})
	if code := resp.numericCode(t); code != 1 {
		t.Fatalf("中转模式 start 失败: code=%d msg=%q", code, resp.Msg)
	}
	env.device.waitFrames(t, cmdStart, 1, time.Second)
	env.relay.waitPackets(t, 2, time.Second)
	env.callbacks.wait(t, "/callback/start", 2*time.Second)

	if errs := env.relay.errors(); len(errs) != 0 {
		t.Fatalf("中转模拟器异常: %v", errs)
	}
	if errs := env.device.errors(); len(errs) != 0 {
		t.Fatalf("设备模拟器异常: %v", errs)
	}
}

// TestUpgradeTaskIDPropagationAndLegacyCompat 验证可选 task_id 透传到所有成功与失败回调，且旧请求保持兼容。
func TestUpgradeTaskIDPropagationAndLegacyCompat(t *testing.T) {
	t.Run("成功与旧请求兼容", func(t *testing.T) {
		env := newTestEnv(t, envOptions{chunkTimeout: 3 * time.Second})
		env.onlineDevice(t, testMacNo)
		env.device.setUpgradeHandler(func(frame deviceFrame, attempt int, speed string) {
			env.device.writeUpdate(frame.MacNo, 0, int(frame.Payload[0]))
		})

		withIDCB := env.callbackURL("/callback/ota-with-id")
		resp := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno":   {testMacNo},
			"path":    {env.httpSrv.URL + "/firmware.bin"},
			"url":     {withIDCB},
			"version": {"1234"},
			"task_id": {"task-ok-1"},
		})
		if resp.stringCode() != "1" {
			t.Fatalf("携带 task_id 升级应接单, code=%s msg=%q", resp.Code, resp.Msg)
		}
		hit := env.callbacks.wait(t, "/callback/ota-with-id", 5*time.Second)
		if hit.Values.Get("code") != "1" || hit.Values.Get("msg") != "升级成功" || hit.Values.Get("task_id") != "task-ok-1" {
			t.Fatalf("成功回调未透传 task_id: %s", hit.Body)
		}

		legacyCB := env.callbackURL("/callback/ota-legacy")
		resp = env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno":   {testMacNo},
			"path":    {env.httpSrv.URL + "/firmware.bin"},
			"url":     {legacyCB},
			"version": {"1234"},
		})
		if resp.stringCode() != "1" {
			t.Fatalf("旧请求升级应接单, code=%s msg=%q", resp.Code, resp.Msg)
		}
		legacyHit := env.callbacks.wait(t, "/callback/ota-legacy", 5*time.Second)
		if legacyHit.Values.Get("code") != "1" || legacyHit.Values.Has("task_id") {
			t.Fatalf("旧请求成功回调不应包含 task_id: %s", legacyHit.Body)
		}
	})

	t.Run("分块失败透传 task_id", func(t *testing.T) {
		env := newTestEnv(t, envOptions{chunkTimeout: 3 * time.Second})
		env.onlineDevice(t, testMacNo)
		env.device.setUpgradeHandler(func(frame deviceFrame, attempt int, speed string) {
			env.device.writeUpdate(frame.MacNo, 3, int(frame.Payload[0]))
		})

		cb := env.callbackURL("/callback/ota-chunk-fail")
		resp := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno":   {testMacNo},
			"path":    {env.httpSrv.URL + "/firmware.bin"},
			"url":     {cb},
			"version": {"1234"},
			"task_id": {"task-chunk-fail"},
		})
		if resp.stringCode() != "1" {
			t.Fatalf("升级应接单, code=%s msg=%q", resp.Code, resp.Msg)
		}
		hit := env.callbacks.wait(t, "/callback/ota-chunk-fail", 5*time.Second)
		if hit.Values.Get("code") != "0" || hit.Values.Get("msg") != "升级失败" || hit.Values.Get("task_id") != "task-chunk-fail" {
			t.Fatalf("分块失败回调未透传 task_id: %s", hit.Body)
		}
	})

	t.Run("下载失败透传 task_id 并释放席位", func(t *testing.T) {
		env := newTestEnv(t, envOptions{chunkTimeout: 3 * time.Second})
		env.onlineDevice(t, testMacNo)
		env.device.setUpgradeHandler(func(frame deviceFrame, attempt int, speed string) {
			env.device.writeUpdate(frame.MacNo, 0, int(frame.Payload[0]))
		})

		dlFailSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
		}))
		t.Cleanup(dlFailSrv.Close)

		cb := env.callbackURL("/callback/ota-dl-fail")
		resp := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno":   {testMacNo},
			"path":    {dlFailSrv.URL + "/broken.bin"},
			"url":     {cb},
			"version": {"1234"},
			"task_id": {"task-dl-fail"},
		})
		if resp.stringCode() != "1" {
			t.Fatalf("HEAD 200 后应接单, code=%s msg=%q", resp.Code, resp.Msg)
		}
		hit := env.callbacks.wait(t, "/callback/ota-dl-fail", 5*time.Second)
		if hit.Values.Get("code") != "0" || hit.Values.Get("msg") != "升级失败" || hit.Values.Get("task_id") != "task-dl-fail" {
			t.Fatalf("下载失败回调未透传 task_id: %s", hit.Body)
		}

		retryCB := env.callbackURL("/callback/ota-dl-retry")
		retry := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno":   {testMacNo},
			"path":    {env.httpSrv.URL + "/firmware.bin"},
			"url":     {retryCB},
			"version": {"1234"},
			"task_id": {"task-dl-retry"},
		})
		if retry.stringCode() != "1" {
			t.Fatalf("下载失败后设备席位应释放并可重提, code=%s msg=%q", retry.Code, retry.Msg)
		}
		retryHit := env.callbacks.wait(t, "/callback/ota-dl-retry", 5*time.Second)
		if retryHit.Values.Get("code") != "1" || retryHit.Values.Get("task_id") != "task-dl-retry" {
			t.Fatalf("重提升级回调异常: %s", retryHit.Body)
		}
	})

	t.Run("HEAD 404 透传 task_id 并兼容旧请求", func(t *testing.T) {
		env := newTestEnv(t, envOptions{})
		env.onlineDevice(t, testMacNo)
		env.device.setUpgradeHandler(func(frame deviceFrame, attempt int, speed string) {
			env.device.writeUpdate(frame.MacNo, 0, int(frame.Payload[0]))
		})

		cbWithID := env.callbackURL("/callback/ota-404-id")
		resp := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno":   {testMacNo},
			"path":    {env.httpSrv.URL + "/missing.bin"},
			"url":     {cbWithID},
			"version": {"1234"},
			"task_id": {"task-404-1"},
		})
		if resp.numericCode(t) != 0 || resp.Msg != "文件不存在" {
			t.Fatalf("HEAD 404 响应异常: code=%s msg=%q", resp.Code, resp.Msg)
		}
		hit := env.callbacks.wait(t, "/callback/ota-404-id", 2*time.Second)
		if hit.Values.Get("code") != "0" || hit.Values.Get("msg") != "升级失败" || hit.Values.Get("task_id") != "task-404-1" {
			t.Fatalf("HEAD 404 回调未透传 task_id: %s", hit.Body)
		}

		cbLegacy := env.callbackURL("/callback/ota-404-legacy")
		resp = env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno":   {testMacNo},
			"path":    {env.httpSrv.URL + "/missing.bin"},
			"url":     {cbLegacy},
			"version": {"1234"},
		})
		if resp.numericCode(t) != 0 || resp.Msg != "文件不存在" {
			t.Fatalf("旧请求 HEAD 404 响应异常: code=%s msg=%q", resp.Code, resp.Msg)
		}
		legacyHit := env.callbacks.wait(t, "/callback/ota-404-legacy", 2*time.Second)
		if legacyHit.Values.Get("code") != "0" || legacyHit.Values.Has("task_id") {
			t.Fatalf("旧请求 HEAD 404 回调不应包含 task_id: %s", legacyHit.Body)
		}

		okCB := env.callbackURL("/callback/ota-404-after")
		okResp := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno":   {testMacNo},
			"path":    {env.httpSrv.URL + "/firmware.bin"},
			"url":     {okCB},
			"version": {"1234"},
			"task_id": {"task-after-404"},
		})
		if okResp.stringCode() != "1" {
			t.Fatalf("HEAD 404 后席位应释放并允许新任务, code=%s msg=%q", okResp.Code, okResp.Msg)
		}
		okHit := env.callbacks.wait(t, "/callback/ota-404-after", 5*time.Second)
		if okHit.Values.Get("code") != "1" || okHit.Values.Get("task_id") != "task-after-404" {
			t.Fatalf("后续升级回调异常: %s", okHit.Body)
		}
	})

	t.Run("协程池满透传 task_id 并释放被拒设备席位", func(t *testing.T) {
		const (
			busyMac = "0862813083763411"
			fullMac = "0862813083763412"
		)
		env := newTestEnv(t, envOptions{maxWorkers: 1, chunkTimeout: 5 * time.Second})
		env.onlineDevice(t, busyMac)
		env.onlineDevice(t, fullMac)

		started := make(chan struct{})
		release := make(chan struct{})
		var startOnce, releaseOnce sync.Once
		closeRelease := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(closeRelease)

		env.device.setUpgradeHandler(func(frame deviceFrame, attempt int, speed string) {
			if frame.MacNo == busyMac && binary.BigEndian.Uint32(frame.Payload[3:7]) == 0 {
				startOnce.Do(func() { close(started) })
				select {
				case <-release:
				case <-time.After(10 * time.Second):
				}
			}
			env.device.writeUpdate(frame.MacNo, 0, int(frame.Payload[0]))
		})

		first := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno":   {busyMac},
			"path":    {env.httpSrv.URL + "/firmware.bin"},
			"url":     {env.callbackURL("/callback/ota-pool-busy")},
			"version": {"1234"},
			"task_id": {"task-pool-busy"},
		})
		if first.stringCode() != "1" {
			t.Fatalf("首个升级应接单, code=%s msg=%q", first.Code, first.Msg)
		}
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatalf("首个升级未开始")
		}

		rejected := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno":   {fullMac},
			"path":    {env.httpSrv.URL + "/firmware.bin"},
			"url":     {env.callbackURL("/callback/ota-pool-full")},
			"version": {"1234"},
			"task_id": {"task-pool-full"},
		})
		if rejected.numericCode(t) != 0 || !strings.Contains(rejected.Msg, "任务池已满") {
			t.Fatalf("池满应拒单, code=%s msg=%q", rejected.Code, rejected.Msg)
		}
		fullHit := env.callbacks.wait(t, "/callback/ota-pool-full", 2*time.Second)
		if fullHit.Values.Get("code") != "0" || fullHit.Values.Get("msg") != "升级失败" || fullHit.Values.Get("task_id") != "task-pool-full" {
			t.Fatalf("池满回调未透传 task_id: %s", fullHit.Body)
		}

		closeRelease()
		busyHit := env.callbacks.wait(t, "/callback/ota-pool-busy", 5*time.Second)
		if busyHit.Values.Get("code") != "1" || busyHit.Values.Get("task_id") != "task-pool-busy" {
			t.Fatalf("进行中任务回调异常: %s", busyHit.Body)
		}

		// 等待首个 worker 退出协程池后，被拒设备应可立即再次接单。
		waitFor(t, 2*time.Second, func() bool {
			resp := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
				"macno":   {fullMac},
				"path":    {env.httpSrv.URL + "/firmware.bin"},
				"url":     {env.callbackURL("/callback/ota-pool-retry")},
				"version": {"1234"},
				"task_id": {"task-pool-retry"},
			})
			return resp.stringCode() == "1"
		}, "池空闲后被拒设备可重新接单")
		retryHit := env.callbacks.wait(t, "/callback/ota-pool-retry", 5*time.Second)
		if retryHit.Values.Get("code") != "1" || retryHit.Values.Get("task_id") != "task-pool-retry" {
			t.Fatalf("池满释放后重提回调异常: %s", retryHit.Body)
		}
	})
}

// TestUpgradeReserveBeforeHeadRejectsSameDevice 验证先保留同设备唯一席位再执行 HEAD，
// 同设备在 HEAD 预检或升级进行中收到的重复请求（即使文件不存在）直接拒单且不触发 HEAD 与失败回调。
func TestUpgradeReserveBeforeHeadRejectsSameDevice(t *testing.T) {
	t.Run("HEAD 预检期间拒绝同设备请求且不误发失败回调", func(t *testing.T) {
		env := newTestEnv(t, envOptions{chunkTimeout: 3 * time.Second})
		env.onlineDevice(t, testMacNo)
		env.device.setUpgradeHandler(func(frame deviceFrame, attempt int, speed string) {
			env.device.writeUpdate(frame.MacNo, 0, int(frame.Payload[0]))
		})

		headStarted := make(chan struct{})
		releaseHead := make(chan struct{})
		var startOnce, releaseOnce sync.Once
		closeReleaseHead := func() { releaseOnce.Do(func() { close(releaseHead) }) }
		t.Cleanup(closeReleaseHead)

		var missingHeadCount atomic.Int32
		fwSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/slow.bin":
				if r.Method == http.MethodHead {
					startOnce.Do(func() { close(headStarted) })
					select {
					case <-releaseHead:
					case <-r.Context().Done():
						return
					}
					w.Header().Set("Content-Length", strconv.Itoa(len(env.firmware)))
					w.WriteHeader(http.StatusOK)
					return
				}
				w.Header().Set("Content-Length", strconv.Itoa(len(env.firmware)))
				_, _ = w.Write(env.firmware)
			case "/missing.bin":
				missingHeadCount.Add(1)
				w.WriteHeader(http.StatusNotFound)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		t.Cleanup(fwSrv.Close)

		firstCh := env.postAsync("/api/shouhuojictl/upgrade", url.Values{
			"macno":   {testMacNo},
			"path":    {fwSrv.URL + "/slow.bin"},
			"url":     {env.callbackURL("/callback/ota-head-primary")},
			"version": {"1234"},
			"task_id": {"task-head-primary"},
		})

		select {
		case <-headStarted:
		case <-time.After(2 * time.Second):
			t.Fatalf("首个升级未进入 HEAD 阶段")
		}

		// 首个请求仍在 HEAD 时，同设备携带不存在文件的请求必须先被互斥拒绝。
		dup := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno":   {testMacNo},
			"path":    {fwSrv.URL + "/missing.bin"},
			"url":     {env.callbackURL("/callback/ota-head-dup")},
			"version": {"1234"},
			"task_id": {"task-head-dup"},
		})
		if dup.numericCode(t) != 0 || !strings.Contains(dup.Msg, "正在升级中") {
			t.Fatalf("HEAD 期间同设备重复请求应被互斥拒绝, code=%s msg=%q", dup.Code, dup.Msg)
		}
		if got := missingHeadCount.Load(); got != 0 {
			t.Fatalf("被拒的同设备请求不应发起 HEAD, 实际请求 %d 次", got)
		}

		time.Sleep(150 * time.Millisecond)
		if count := env.callbacks.count("/callback/ota-head-dup"); count != 0 {
			t.Fatalf("同设备拒单不应触发失败回调, 实际 %d 次", count)
		}

		closeReleaseHead()
		firstRes := <-firstCh
		if firstRes.err != nil || firstRes.envelope.stringCode() != "1" {
			t.Fatalf("首个升级放行 HEAD 后应接单成功: err=%v resp=%+v", firstRes.err, firstRes.envelope)
		}
		primaryHit := env.callbacks.wait(t, "/callback/ota-head-primary", 5*time.Second)
		if primaryHit.Values.Get("code") != "1" || primaryHit.Values.Get("task_id") != "task-head-primary" {
			t.Fatalf("首个升级成功回调异常: %s", primaryHit.Body)
		}
		if count := env.callbacks.count("/callback/ota-head-dup"); count != 0 {
			t.Fatalf("被拒请求最终仍不得触发回调, 实际 %d 次", count)
		}
	})

	t.Run("运行中任务拒绝同设备无效文件请求且不误发失败回调", func(t *testing.T) {
		env := newTestEnv(t, envOptions{chunkTimeout: 5 * time.Second})
		env.onlineDevice(t, testMacNo)

		started := make(chan struct{})
		release := make(chan struct{})
		var startOnce, releaseOnce sync.Once
		closeRelease := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(closeRelease)

		env.device.setUpgradeHandler(func(frame deviceFrame, attempt int, speed string) {
			if binary.BigEndian.Uint32(frame.Payload[3:7]) == 0 {
				startOnce.Do(func() { close(started) })
				select {
				case <-release:
				case <-time.After(10 * time.Second):
				}
			}
			env.device.writeUpdate(frame.MacNo, 0, int(frame.Payload[0]))
		})

		var missingHeadCount atomic.Int32
		missingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			missingHeadCount.Add(1)
			w.WriteHeader(http.StatusNotFound)
		}))
		t.Cleanup(missingSrv.Close)

		first := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno":   {testMacNo},
			"path":    {env.httpSrv.URL + "/firmware.bin"},
			"url":     {env.callbackURL("/callback/ota-run-primary")},
			"version": {"1234"},
			"task_id": {"task-run-primary"},
		})
		if first.stringCode() != "1" {
			t.Fatalf("首个升级应接单, code=%s msg=%q", first.Code, first.Msg)
		}
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatalf("首个升级未开始分块下发")
		}

		dup := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno":   {testMacNo},
			"path":    {missingSrv.URL + "/missing.bin"},
			"url":     {env.callbackURL("/callback/ota-run-dup")},
			"version": {"1234"},
			"task_id": {"task-run-dup"},
		})
		if dup.numericCode(t) != 0 || !strings.Contains(dup.Msg, "正在升级中") {
			t.Fatalf("升级进行中同设备无效文件请求应直接报正在升级中, code=%s msg=%q", dup.Code, dup.Msg)
		}
		if got := missingHeadCount.Load(); got != 0 {
			t.Fatalf("被拒请求不应触发 HEAD, 实际 %d 次", got)
		}

		time.Sleep(150 * time.Millisecond)
		if count := env.callbacks.count("/callback/ota-run-dup"); count != 0 {
			t.Fatalf("同设备拒单误发失败回调: %d 次", count)
		}

		closeRelease()
		hit := env.callbacks.wait(t, "/callback/ota-run-primary", 5*time.Second)
		if hit.Values.Get("code") != "1" || hit.Values.Get("task_id") != "task-run-primary" {
			t.Fatalf("运行中任务回调异常: %s", hit.Body)
		}
	})
}

// TestUpgradeShutdownAndAbnormalRelease 验证关停中断 HEAD、关停后拒单与客户端取消请求时的异常释放。
func TestUpgradeShutdownAndAbnormalRelease(t *testing.T) {
	t.Run("HEAD 阶段关停中止预检并透传 task_id 失败回调", func(t *testing.T) {
		env := newTestEnv(t, envOptions{})
		env.onlineDevice(t, testMacNo)

		headStarted := make(chan struct{})
		var startOnce sync.Once
		slowHeadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			startOnce.Do(func() { close(headStarted) })
			<-r.Context().Done()
		}))
		t.Cleanup(slowHeadSrv.Close)

		reqCh := env.postAsync("/api/shouhuojictl/upgrade", url.Values{
			"macno":   {testMacNo},
			"path":    {slowHeadSrv.URL + "/slow.bin"},
			"url":     {env.callbackURL("/callback/ota-close-head")},
			"version": {"1234"},
			"task_id": {"task-close-head"},
		})

		select {
		case <-headStarted:
		case <-time.After(2 * time.Second):
			t.Fatalf("升级请求未进入 HEAD 阶段")
		}

		closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := env.otaMgr.Close(closeCtx); err != nil {
			t.Fatalf("HEAD 阶段关停 OTA 管理器失败: %v", err)
		}

		res := <-reqCh
		if res.err != nil {
			t.Fatalf("关停中断 HEAD 时 HTTP 请求异常: %v", res.err)
		}
		if res.envelope.numericCode(t) != 0 || !strings.Contains(res.envelope.Msg, "正在关停") {
			t.Fatalf("关停中断 HEAD 应返回停机拒绝, code=%s msg=%q", res.envelope.Code, res.envelope.Msg)
		}

		drainCtx, drainCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer drainCancel()
		if err := env.handler.Close(drainCtx); err != nil {
			t.Fatalf("排空拒单回调失败: %v", err)
		}

		hit := env.callbacks.wait(t, "/callback/ota-close-head", 2*time.Second)
		if hit.Values.Get("code") != "0" || hit.Values.Get("msg") != "升级失败" || hit.Values.Get("task_id") != "task-close-head" {
			t.Fatalf("HEAD 阶段关停回调内容异常: %s", hit.Body)
		}
	})

	t.Run("关停后请求直接拒绝且不发起 HEAD", func(t *testing.T) {
		env := newTestEnv(t, envOptions{})
		env.onlineDevice(t, testMacNo)

		var headCount atomic.Int32
		fwSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			headCount.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(fwSrv.Close)

		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := env.otaMgr.Close(closeCtx); err != nil {
			t.Fatalf("关停 OTA 管理器失败: %v", err)
		}

		resp := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno":   {testMacNo},
			"path":    {fwSrv.URL + "/firmware.bin"},
			"url":     {env.callbackURL("/callback/ota-after-close")},
			"version": {"1234"},
			"task_id": {"task-after-close"},
		})
		if resp.numericCode(t) != 0 || !strings.Contains(resp.Msg, "正在关停") {
			t.Fatalf("关停后应直接拒单, code=%s msg=%q", resp.Code, resp.Msg)
		}
		if got := headCount.Load(); got != 0 {
			t.Fatalf("关停后拒单不应发起 HEAD, 实际 %d 次", got)
		}
		hit := env.callbacks.wait(t, "/callback/ota-after-close", 2*time.Second)
		if hit.Values.Get("code") != "0" || hit.Values.Get("msg") != "升级失败" || hit.Values.Get("task_id") != "task-after-close" {
			t.Fatalf("关停后拒单回调异常: %s", hit.Body)
		}
	})

	t.Run("客户端取消 HEAD 请求后释放设备席位", func(t *testing.T) {
		env := newTestEnv(t, envOptions{chunkTimeout: 3 * time.Second})
		env.onlineDevice(t, testMacNo)
		env.device.setUpgradeHandler(func(frame deviceFrame, attempt int, speed string) {
			env.device.writeUpdate(frame.MacNo, 0, int(frame.Payload[0]))
		})

		headStarted := make(chan struct{})
		var startOnce sync.Once
		slowHeadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			startOnce.Do(func() { close(headStarted) })
			<-r.Context().Done()
		}))
		t.Cleanup(slowHeadSrv.Close)

		reqCtx, cancelReq := context.WithCancel(context.Background())
		form := url.Values{
			"macno":   {testMacNo},
			"path":    {slowHeadSrv.URL + "/abort.bin"},
			"url":     {env.callbackURL("/callback/ota-client-abort")},
			"version": {"1234"},
			"task_id": {"task-client-abort"},
		}
		req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, env.apiSrv.URL+"/api/shouhuojictl/upgrade", strings.NewReader(form.Encode()))
		if err != nil {
			t.Fatalf("构造取消测试请求失败: %v", err)
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

		reqDone := make(chan error, 1)
		go func() {
			resp, doErr := env.client.Do(req)
			if resp != nil {
				_ = resp.Body.Close()
			}
			reqDone <- doErr
		}()

		select {
		case <-headStarted:
		case <-time.After(2 * time.Second):
			t.Fatalf("取消测试请求未进入 HEAD 阶段")
		}
		cancelReq()
		<-reqDone

		abortHit := env.callbacks.wait(t, "/callback/ota-client-abort", 2*time.Second)
		if abortHit.Values.Get("code") != "0" || abortHit.Values.Get("task_id") != "task-client-abort" {
			t.Fatalf("客户端取消 HEAD 回调异常: %s", abortHit.Body)
		}

		// 客户端异常断开后设备席位必须已释放，同设备可立即重新升级。
		next := env.post(t, "/api/shouhuojictl/upgrade", url.Values{
			"macno":   {testMacNo},
			"path":    {env.httpSrv.URL + "/firmware.bin"},
			"url":     {env.callbackURL("/callback/ota-after-abort")},
			"version": {"1234"},
			"task_id": {"task-after-abort"},
		})
		if next.stringCode() != "1" {
			t.Fatalf("客户端取消 HEAD 后席位未释放, code=%s msg=%q", next.Code, next.Msg)
		}
		okHit := env.callbacks.wait(t, "/callback/ota-after-abort", 5*time.Second)
		if okHit.Values.Get("code") != "1" || okHit.Values.Get("task_id") != "task-after-abort" {
			t.Fatalf("恢复后升级回调异常: %s", okHit.Body)
		}
	})
}
