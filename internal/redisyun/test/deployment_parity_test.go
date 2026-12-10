// 本文件用同一批 UDP 报文对比独立部署的 RedisYun，并记录功能和压测实测值。
package redisyun_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"gateway-szld/internal/redisyun/protocol"
	"github.com/redis/go-redis/v9"
)

const (
	parityMAC          = "0011223344556677"
	parityPrefix       = "gdnjzncdxt_"
	parityCallbackPath = "/api/device/notify/type/"
)

type parityCallback struct {
	Method string
	Path   string
	Body   string
}

type paritySnapshot struct {
	Redis     map[string]string
	Callbacks []parityCallback
}

// TestDeploymentFixture runs the callback sink and Redis inspection API on an isolated test network.
func TestDeploymentFixture(t *testing.T) {
	listen := os.Getenv("PARITY_FIXTURE_LISTEN")
	if listen == "" {
		t.Skip("deployment fixture is opt-in")
	}
	ctx := context.Background()
	opts := redis.Options{Addr: os.Getenv("PARITY_REDIS"), Password: os.Getenv("PARITY_REDIS_PASSWORD")}
	mainDB := redis.NewClient(&opts)
	opts.DB = 12
	statusDB := redis.NewClient(&opts)
	t.Cleanup(func() { _ = mainDB.Close(); _ = statusDB.Close() })
	if err := mainDB.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if err := statusDB.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var callbacks []parityCallback
	mux := http.NewServeMux()
	mux.HandleFunc("POST /__fixture/seed", func(w http.ResponseWriter, r *http.Request) {
		var seed struct{ Status, CallbackURL string }
		if err := json.NewDecoder(r.Body).Decode(&seed); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		main := mainDB.TxPipeline()
		keys, err := mainDB.Keys(r.Context(), parityMAC+"*").Result()
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		if len(keys) != 0 {
			main.Del(r.Context(), keys...)
		}
		main.Set(r.Context(), parityMAC+":response_12345", "pending", 0)
		for _, kind := range []string{"start", "stop"} {
			value, _ := json.Marshal(map[string]any{"url": seed.CallbackURL + "/dynamic/" + kind, "sign": 987654})
			main.Set(r.Context(), parityMAC+":"+kind, value, 0)
		}
		if _, err := main.Exec(r.Context()); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		if err := statusDB.Set(r.Context(), parityPrefix+parityMAC, seed.Status, 0).Err(); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		mu.Lock()
		callbacks = nil
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /__fixture/snapshot", func(w http.ResponseWriter, r *http.Request) {
		snap := paritySnapshot{Redis: make(map[string]string)}
		keys, err := mainDB.Keys(r.Context(), parityMAC+"*").Result()
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		for _, key := range keys {
			value, err := mainDB.Get(r.Context(), key).Result()
			if err != nil {
				http.Error(w, err.Error(), 500)
				return
			}
			snap.Redis[key] = value
		}
		status, err := statusDB.Get(r.Context(), parityPrefix+parityMAC).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			http.Error(w, err.Error(), 500)
			return
		}
		if err == nil {
			snap.Redis["DB12:"+parityPrefix+parityMAC] = status
		}
		mu.Lock()
		snap.Callbacks = slices.Clone(callbacks)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(snap)
	})
	mux.HandleFunc("POST /__fixture/sign", func(w http.ResponseWriter, r *http.Request) {
		var seed struct{ CallbackURL string }
		if err := json.NewDecoder(r.Body).Decode(&seed); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		value, _ := json.Marshal(map[string]any{"url": seed.CallbackURL + "/dynamic/start", "sign": true})
		if err := mainDB.Set(r.Context(), parityMAC+":start", value, 0).Err(); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /__fixture/count", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		count := len(callbacks)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(count)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		mu.Lock()
		callbacks = append(callbacks, parityCallback{r.Method, r.URL.Path, string(body)})
		mu.Unlock()
		_, _ = io.WriteString(w, "ok")
	})
	server := &http.Server{Addr: listen, Handler: mux, ReadHeaderTimeout: 3 * time.Second}
	t.Fatal(server.ListenAndServe())
}

// parityTarget 区分客户端发包端点、客户端取证端点与服务侧可达的回调端点。
type parityTarget struct{ Name, UDP, Admin, CallbackURL string }

type parityCase struct {
	Name        string
	Input       []byte
	Reply       []byte
	Heartbeat   bool
	Callback    string
	Key         string
	DeletedKey  string
	BooleanSign bool
}

type parityObservation struct {
	Target       string
	UDPResult    string
	ReplyHex     string
	ReplyMS      float64
	RedisChanges map[string]*string
	NewCallbacks []parityCallback
	Checks       []string
}

type parityCaseResult struct {
	Name               string
	InputHex           string
	ExpectedReplyHex   string
	ExpectedCallback   string
	ExpectedRedisKey   string
	ExpectedDeletedKey string
	Observations       []parityObservation
	Differences        []string
}

// parityCases specifies the shared traffic and its expected observable effects.
func parityCases() []parityCase {
	packet := func(command uint16, body []byte) []byte {
		return buildDevicePacket(6, parityMAC, byte(command>>8), byte(command), body)
	}
	logon := make([]byte, 46)
	logon[3] = 0x0c
	binary.BigEndian.PutUint32(logon[4:8], 102)
	binary.BigEndian.PutUint32(logon[8:12], 1)
	copy(logon[12:], []byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88})
	copy(logon[26:], "89860401102030405060")
	beat := make([]byte, 120)
	beat[8], beat[11], beat[12], beat[13], beat[14] = 9, 5, 1, 3, 45
	binary.BigEndian.PutUint32(beat[15:19], 9999)
	copy(beat[23:37], "22.5431")
	copy(beat[37:51], "114.0579")
	beat[61], beat[62], beat[64], beat[72] = 1, 2, 0x0c, 38
	start := []byte{1, 0, 1, 0, 0, 0x30, 0x39, 0, 1, 9, 0x32, 0}
	stop := []byte{2, 0, 1, 0, 0, 0x30, 0x39, 0, 1, 9, 0x32, 0, 0, 0, 0, 0, 0, 0, 0, 0}
	stop[11] = 3
	binary.BigEndian.PutUint32(stop[12:16], 456)
	binary.BigEndian.PutUint32(stop[16:20], 789)
	mode := make([]byte, 48)
	copy(mode, []byte{1, 2, 9, 4, 5, 6, 7, 8, 9, 10, 11, 12, 38})
	newAck := []byte{1, 0, 0, 0x1e, 0x6c, 0x0a}
	amap := make([]byte, 29)
	amap[0] = 1
	copy(amap[1:15], "22.5431")
	copy(amap[15:], "114.0579")
	loginPacket := packet(0x0901, logon)
	newPacket := packet(0x09c1, newAck)
	return []parityCase{
		{Name: "非设备报文回显", Input: []byte("parity-ping"), Reply: []byte("Received:parity-ping")},
		{Name: "0901 床垫登录", Input: loginPacket, Reply: protocol.BuildLogonReply(loginPacket[:14]), Callback: parityCallbackPath + "logon", Key: parityMAC + "_mtype"},
		{Name: "0902 基础心跳", Input: packet(0x0902, make([]byte, 11)), Heartbeat: true},
		{Name: "0902 四区床垫扩展心跳", Input: packet(0x0902, beat), Heartbeat: true, Callback: parityCallbackPath + "beat_matt", Key: parityMAC + ":jump"},
		{Name: "09C0 开始交易", Input: packet(0x09c0, start), Callback: "/dynamic/start", DeletedKey: parityMAC + ":response_12345"},
		{Name: "09C0 结束交易", Input: packet(0x09c0, stop), Callback: "/dynamic/stop"},
		{Name: "09C1 新版交易应答", Input: newPacket, Reply: protocol.BuildOnlineReplyNewAck(newPacket[:14], 7788), Callback: parityCallbackPath + "stop"},
		{Name: "09C2 升级查询", Input: packet(0x09c2, []byte{2, 0, 0, 0, 0, 0, 0, 0, 0, 7}), Callback: parityCallbackPath + "check_update", Key: parityMAC + ":check_update"},
		{Name: "09C3 升级应答", Input: packet(0x09c3, []byte{3, 7}), Key: parityMAC + ":update"},
		{Name: "09C6 床垫模式", Input: packet(0x09c6, mode), Callback: parityCallbackPath + "mode_matt", Key: parityMAC + ":09C6"},
		{Name: "09C8 高德定位", Input: packet(0x09c8, amap), Key: parityMAC + ":09C8"},
		{Name: "09CB 处方回执", Input: packet(0x09cb, []byte{1, 7}), Key: parityMAC + ":09CB"},
		{Name: "088A 电源上报", Input: packet(0x088a, []byte{5, 1, 2}), Key: parityMAC + ":088A"},
		{Name: "09C0 布尔 sign 兼容性", Input: packet(0x09c0, start), Callback: "/dynamic/start", BooleanSign: true},
	}
}

// parityHTTP exchanges fixture control data and reports the full error response on failure.
func parityHTTP(target parityTarget, path string, body any, result any) error {
	client := &http.Client{Timeout: 3 * time.Second}
	var resp *http.Response
	var err error
	if body == nil {
		resp, err = client.Get(target.Admin + path)
	} else {
		encoded, encodeErr := json.Marshal(body)
		if encodeErr != nil {
			return encodeErr
		}
		resp, err = client.Post(target.Admin+path, "application/json", bytes.NewReader(encoded))
	}
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("%s %s: %s", target.Name, resp.Status, msg)
	}
	if result == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(result)
}

// parityExchange sends one datagram and distinguishes silence from transport errors.
func parityExchange(conn *net.UDPConn, input []byte, timeout time.Duration) ([]byte, time.Duration, error) {
	start := time.Now()
	if err := conn.SetDeadline(start.Add(timeout)); err != nil {
		return nil, 0, err
	}
	if _, err := conn.Write(input); err != nil {
		return nil, time.Since(start), err
	}
	buffer := make([]byte, 512)
	n, err := conn.Read(buffer)
	return buffer[:n], time.Since(start), err
}

// parityCheckHeartbeat validates time, weekday, state, CRC and every invariant byte.
func parityCheckHeartbeat(reply, input []byte, now time.Time, status string) error {
	if len(reply) != 29 {
		return fmt.Errorf("心跳应答长度=%d，预期 29", len(reply))
	}
	beijing := time.FixedZone("UTC+8", 8*3600)
	stamp := time.Date(int(binary.BigEndian.Uint16(reply[19:21])), time.Month(reply[21]), int(reply[22]), int(reply[23]), int(reply[24]), int(reply[25]), 0, beijing)
	stampBytes := protocol.FormatTimeBytes(stamp)
	if !bytes.Equal(stampBytes[:], reply[19:26]) || now.Sub(stamp).Abs() > 5*time.Second {
		return fmt.Errorf("心跳时间域 %x (%s)，发包时间 %s", reply[19:26], stamp, now.In(beijing))
	}
	if want := protocol.BuildHeartbeatReply(input[:14], status, stamp); !bytes.Equal(reply, want) {
		return fmt.Errorf("心跳应答=%x，预期=%x", reply, want)
	}
	return nil
}

// observeParity waits for expected asynchronous outputs and preserves the raw wire and store evidence.
func observeParity(t *testing.T, target parityTarget, conn *net.UDPConn, tc parityCase, before paritySnapshot) (parityObservation, paritySnapshot) {
	t.Helper()
	obs := parityObservation{Target: target.Name, RedisChanges: make(map[string]*string)}
	now := time.Now()
	reply, elapsed, err := parityExchange(conn, tc.Input, 450*time.Millisecond)
	obs.ReplyHex, obs.ReplyMS = hex.EncodeToString(reply), float64(elapsed)/float64(time.Millisecond)
	if err != nil {
		obs.UDPResult = "error: " + err.Error()
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			obs.UDPResult = "timeout"
		}
	} else {
		obs.UDPResult = "reply"
	}
	switch {
	case tc.Heartbeat:
		if err := parityCheckHeartbeat(reply, tc.Input, now, "disable"); err != nil {
			obs.Checks = append(obs.Checks, err.Error())
		}
	case len(tc.Reply) != 0:
		if !bytes.Equal(reply, tc.Reply) {
			obs.Checks = append(obs.Checks, "UDP 应答与预期不符")
		}
	default:
		if obs.UDPResult != "timeout" {
			obs.Checks = append(obs.Checks, "预期 UDP 静默")
		}
	}
	var after paritySnapshot
	until := time.Now().Add(2 * time.Second)
	for {
		if err := parityHTTP(target, "/__fixture/snapshot", nil, &after); err != nil {
			t.Fatal(err)
		}
		_, exists := after.Redis[tc.Key]
		_, deletedExists := after.Redis[tc.DeletedKey]
		callbackReady := tc.Callback == "" || len(after.Callbacks) > len(before.Callbacks)
		if ((tc.Key == "" || exists) && (tc.DeletedKey == "" || !deletedExists) && callbackReady) || time.Now().After(until) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	for k, v := range after.Redis {
		if old, ok := before.Redis[k]; !ok || old != v {
			obs.RedisChanges[k] = &v
		}
	}
	for k := range before.Redis {
		if _, ok := after.Redis[k]; !ok {
			obs.RedisChanges[k] = nil
		}
	}
	obs.NewCallbacks = slices.Clone(after.Callbacks[len(before.Callbacks):])
	if tc.Key != "" && after.Redis[tc.Key] == "" {
		obs.Checks = append(obs.Checks, "缺少 Redis 键 "+tc.Key)
	}
	if _, exists := after.Redis[tc.DeletedKey]; tc.DeletedKey != "" && exists {
		obs.Checks = append(obs.Checks, "Redis 键仍存在 "+tc.DeletedKey)
	}
	if tc.Callback != "" && (len(obs.NewCallbacks) != 1 || obs.NewCallbacks[0].Path != tc.Callback || obs.NewCallbacks[0].Method != "POST") {
		obs.Checks = append(obs.Checks, "HTTP 回调数量、方法或路径与预期不符")
	}
	if tc.Callback == "" && len(obs.NewCallbacks) != 0 {
		obs.Checks = append(obs.Checks, "出现非预期回调")
	}
	return obs, after
}

// parityRedis normalizes server-generated time and socket metadata while preserving the remaining JSON types.
func parityRedis(snapshot paritySnapshot) map[string]any {
	result := make(map[string]any)
	for k, v := range snapshot.Redis {
		if k == parityMAC+":start" || k == parityMAC+":stop" {
			continue
		}
		var object map[string]any
		if json.Unmarshal([]byte(v), &object) == nil && object != nil {
			parityNormalizeTimes(object)
			if k == parityMAC+":COM" {
				if ip, ok := object["ip"].(string); ok && net.ParseIP(ip) != nil {
					object["ip"] = "<ip>"
				}
				if port, ok := object["port"].(float64); ok && port > 0 && port <= 65535 {
					object["port"] = "<port>"
				}
			}
			result[k] = object
		} else {
			result[k] = v
		}
	}
	return result
}

// parityNormalizeTimes replaces valid generated Unix seconds while retaining missing or malformed fields.
func parityNormalizeTimes(object map[string]any) {
	for field, value := range object {
		if nested, ok := value.(map[string]any); ok {
			parityNormalizeTimes(nested)
		}
		if field != "ctime" && field != "lastbeat" {
			continue
		}
		if seconds, ok := value.(float64); ok && seconds == float64(int64(seconds)) && parityRecentTime(time.Unix(int64(seconds), 0)) {
			object[field] = "<timestamp>"
		}
	}
}

func parityRecentTime(value time.Time) bool { return time.Since(value).Abs() <= 10*time.Minute }

// parityForms decodes callbacks without discarding payload values or duplicate parameters.
func parityForms(callbacks []parityCallback) []string {
	var normal []string
	for _, cb := range callbacks {
		values, err := url.ParseQuery(cb.Body)
		if err != nil {
			normal = append(normal, cb.Method+" "+cb.Path+" invalid "+cb.Body)
			continue
		}
		for _, key := range []string{"ctime", "data[ctime]"} {
			for i, value := range values[key] {
				if seconds, err := strconv.ParseInt(value, 10, 64); err == nil && parityRecentTime(time.Unix(seconds, 0)) {
					values[key][i] = "<timestamp>"
				}
			}
		}
		normal = append(normal, cb.Method+" "+cb.Path+" "+values.Encode())
	}
	slices.Sort(normal)
	return normal
}

type parityLoadResult struct {
	Target, Workload                                                     string
	Concurrency, Requested, Valid, Timeouts, OtherErrors, InvalidReplies int
	CallbacksBefore, CallbacksByDeadline, ExpectedCallbacks              int
	WallSeconds, RequestRate, ValidRate, P50MS, P95MS, P99MS, MaxMS      float64
	ErrorSamples                                                         []string
}

// parityLoad uses one in-flight datagram per worker and verifies the contents of every received reply.
func parityLoad(t *testing.T, target parityTarget, workers, total int, extended bool) parityLoadResult {
	t.Helper()
	result := parityLoadResult{Target: target.Name, Workload: "basic_heartbeat", Concurrency: workers, Requested: total}
	body := make([]byte, 11)
	if extended {
		result.Workload, result.ExpectedCallbacks = "extended_heartbeat", total
		body = make([]byte, 65)
		body[8], body[11] = 9, 1
	}
	if err := parityHTTP(target, "/__fixture/count", nil, &result.CallbacksBefore); err != nil {
		t.Fatal(err)
	}
	addr, err := net.ResolveUDPAddr("udp4", target.UDP)
	if err != nil {
		t.Fatal(err)
	}
	type sample struct {
		Duration time.Duration
		Err      error
		Invalid  bool
	}
	samples := make(chan sample, total)
	var wg sync.WaitGroup
	started := time.Now()
	for worker := range workers {
		wg.Go(func() {
			conn, err := net.DialUDP("udp4", nil, addr)
			if err != nil {
				for i := worker; i < total; i += workers {
					samples <- sample{Err: err}
				}
				return
			}
			defer conn.Close()
			for i := worker; i < total; i += workers {
				// A unique device address tags each request so delayed replies cannot count as success.
				group := workers
				if extended {
					group += 0x1000
				}
				mac := fmt.Sprintf("0000%04x%08x", group, i+1)
				input := buildDevicePacket(6, mac, 9, 2, body)
				now := time.Now()
				reply, latency, err := parityExchange(conn, input, 450*time.Millisecond)
				if err != nil {
					samples <- sample{Duration: latency, Err: err}
					continue
				}
				check := parityCheckHeartbeat(reply, input, now, "")
				samples <- sample{Duration: latency, Err: check, Invalid: check != nil}
			}
		})
	}
	wg.Wait()
	close(samples)
	result.WallSeconds = time.Since(started).Seconds()
	var latencies []time.Duration
	for item := range samples {
		switch {
		case item.Invalid:
			result.InvalidReplies++
		case item.Err == nil:
			result.Valid++
			latencies = append(latencies, item.Duration)
		default:
			if e, ok := item.Err.(net.Error); ok && e.Timeout() {
				result.Timeouts++
			} else {
				result.OtherErrors++
			}
		}
		if item.Err != nil && len(result.ErrorSamples) < 5 {
			result.ErrorSamples = append(result.ErrorSamples, item.Err.Error())
		}
	}
	slices.Sort(latencies)
	if n := len(latencies); n > 0 {
		ms := func(p int) float64 { return float64(latencies[(n*p+99)/100-1]) / float64(time.Millisecond) }
		result.P50MS, result.P95MS, result.P99MS, result.MaxMS = ms(50), ms(95), ms(99), ms(100)
	}
	result.RequestRate = float64(total) / result.WallSeconds
	result.ValidRate = float64(result.Valid) / result.WallSeconds
	until := time.Now().Add(3 * time.Second)
	for {
		if err := parityHTTP(target, "/__fixture/count", nil, &result.CallbacksByDeadline); err != nil {
			t.Fatal(err)
		}
		if result.CallbacksByDeadline-result.CallbacksBefore >= result.ExpectedCallbacks || time.Now().After(until) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	return result
}

// TestDeploymentParity is an opt-in black-box comparison that writes machine-readable evidence even on mismatch.
func TestDeploymentParity(t *testing.T) {
	file := os.Getenv("PARITY_TARGETS")
	if file == "" {
		t.Skip("set PARITY_TARGETS to run against two deployed services")
	}
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var targets []parityTarget
	if err := json.Unmarshal(data, &targets); err != nil {
		t.Fatal(err)
	}
	if len(targets) != 2 {
		t.Fatal("需要两个测试目标")
	}
	output := struct {
		Started  time.Time
		Targets  []parityTarget
		Business []parityCaseResult
		Load     []parityLoadResult
	}{Started: time.Now(), Targets: targets}
	t.Cleanup(func() {
		data, err := json.MarshalIndent(output, "", "  ")
		if err != nil {
			t.Error(err)
			return
		}
		if path := os.Getenv("PARITY_RESULTS"); path != "" {
			if err := os.WriteFile(path, append(data, '\n'), 0644); err != nil {
				t.Error(err)
			}
		}
	})
	conns := make([]*net.UDPConn, len(targets))
	before := make([]paritySnapshot, len(targets))
	for i, target := range targets {
		if err := parityHTTP(target, "/__fixture/seed", map[string]string{"Status": "disable", "CallbackURL": target.CallbackURL}, nil); err != nil {
			t.Fatal(err)
		}
		if err := parityHTTP(target, "/__fixture/snapshot", nil, &before[i]); err != nil {
			t.Fatal(err)
		}
		addr, err := net.ResolveUDPAddr("udp4", target.UDP)
		if err != nil {
			t.Fatal(err)
		}
		conns[i], err = net.DialUDP("udp4", nil, addr)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conns[i].Close() })
	}
	for _, tc := range parityCases() {
		t.Run(tc.Name, func(t *testing.T) {
			row := parityCaseResult{Name: tc.Name, InputHex: hex.EncodeToString(tc.Input), ExpectedReplyHex: hex.EncodeToString(tc.Reply), ExpectedCallback: tc.Callback, ExpectedRedisKey: tc.Key, ExpectedDeletedKey: tc.DeletedKey}
			defer func() { output.Business = append(output.Business, row) }()
			for i, target := range targets {
				if tc.BooleanSign {
					if err := parityHTTP(target, "/__fixture/sign", map[string]string{"CallbackURL": target.CallbackURL}, nil); err != nil {
						t.Fatal(err)
					}
				}
				obs, after := observeParity(t, target, conns[i], tc, before[i])
				row.Observations = append(row.Observations, obs)
				before[i] = after
				if len(obs.Checks) > 0 {
					t.Errorf("%s: %v", target.Name, obs.Checks)
				}
			}
			a, b := row.Observations[0], row.Observations[1]
			if a.UDPResult != b.UDPResult || (!tc.Heartbeat && a.ReplyHex != b.ReplyHex) {
				row.Differences = append(row.Differences, "UDP")
			}
			aRedis, bRedis := parityRedis(before[0]), parityRedis(before[1])
			for k, v := range aRedis {
				if !reflect.DeepEqual(v, bRedis[k]) {
					row.Differences = append(row.Differences, "Redis "+k)
				}
			}
			for k := range bRedis {
				if _, ok := aRedis[k]; !ok {
					row.Differences = append(row.Differences, "Redis "+k)
				}
			}
			if !slices.Equal(parityForms(a.NewCallbacks), parityForms(b.NewCallbacks)) {
				row.Differences = append(row.Differences, "HTTP 回调")
			}
			slices.Sort(row.Differences)
			if len(row.Differences) > 0 {
				t.Errorf("两端输出差异: %v", row.Differences)
			}
		})
	}
	if os.Getenv("PARITY_LOAD") != "1" {
		return
	}
	for _, stage := range []struct {
		Workers, Total int
		Extended       bool
	}{{1, 200, false}, {8, 1000, false}, {32, 3000, false}, {16, 1000, true}} {
		for _, target := range targets {
			result := parityLoad(t, target, stage.Workers, stage.Total, stage.Extended)
			output.Load = append(output.Load, result)
			t.Logf("%s %s concurrency=%d requests=%d valid=%d timeout=%d errors=%d invalid=%d callbacks=%d/%d rate=%.1f/s p95=%.2fms", target.Name, result.Workload, result.Concurrency, result.Requested, result.Valid, result.Timeouts, result.OtherErrors, result.InvalidReplies, result.CallbacksByDeadline-result.CallbacksBefore, result.ExpectedCallbacks, result.ValidRate, result.P95MS)
			if result.Valid != result.Requested || result.CallbacksByDeadline-result.CallbacksBefore != result.ExpectedCallbacks {
				t.Errorf("%s 压测结果不符合预期", target.Name)
			}
		}
	}
}

// TestDeploymentLoadControl repeats the high-concurrency case from the Go server's host.
func TestDeploymentLoadControl(t *testing.T) {
	udp := os.Getenv("PARITY_CONTROL_UDP")
	admin := os.Getenv("PARITY_CONTROL_ADMIN")
	if udp == "" || admin == "" {
		t.Skip("same-host load control is opt-in")
	}
	target := parityTarget{Name: "Go-linux-same-host", UDP: udp, Admin: admin}
	result := parityLoad(t, target, 32, 3000, false)
	data, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("control-result %s", data)
	if result.Valid != result.Requested || result.CallbacksBefore != result.CallbacksByDeadline {
		t.Error("同机对照未收到全部预期应答")
	}
}
