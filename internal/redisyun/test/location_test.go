package redisyun_test

import (
	"encoding/json"
	"testing"
	"time"
)

const (
	locationPath      = "/api/device_location/report"
	testLocationToken = "development-only-placeholder-key"
)

// locationBeat 构造完整扩展心跳，非零运行状态不表示定位失败。
func locationBeat(mac, lng, lat string) []byte {
	body := make([]byte, 120)
	body[8], body[11], body[12] = 9, 5, 1
	copy(body[23:37], lat)
	copy(body[37:51], lng)
	return buildDevicePacket(6, mac, 9, 2, body)
}

// locationReply 构造 09C8 定位响应，状态 0 表示指令成功，坐标还需单独校验。
func locationReply(mac, lng, lat string, status byte) []byte {
	body := make([]byte, 29)
	body[0] = status
	copy(body[1:15], lat)
	copy(body[15:29], lng)
	return buildDevicePacket(6, mac, 9, 0xC8, body)
}

// TestDeviceLocationFlow 从真实 UDP 输入验证三类心跳、手动回包与旧业务缓存，覆盖同点、折返和无效值。
func TestDeviceLocationFlow(t *testing.T) {
	srv, mr, captured, mu, _ := newConfiguredTestEnv(t, false, false, true)
	const mac = "0011223344556677"
	a := locationBeat(mac, "113.000000", "23")
	b := locationBeat(mac, "113.000001", "23")
	basic := buildDevicePacket(6, mac, 9, 2, nil)
	// 每次均等待心跳 ACK，合包把 09C8 和后续心跳排在同设备的同一队列。
	send := func(pkt []byte) {
		t.Helper()
		if reply := sendUDPAndReadReply(t, srv.Addr(), pkt); len(reply) != 29 {
			t.Fatalf("ACK 长度 %d", len(reply))
		}
	}
	send(basic)
	send(locationBeat(mac, "0", "0"))
	send(locationBeat(mac, "", "23"))
	send(locationBeat(mac, "181", "23"))
	bad := locationBeat(mac, "119", "23")
	bad[len(bad)-1] ^= 1
	send(bad)
	short := make([]byte, 51)
	short[8] = 9
	copy(short[23:37], "24")
	copy(short[37:51], "119")
	send(buildDevicePacket(6, mac, 9, 2, short))
	send(a)
	send(a)
	send(append(locationReply(mac, "114", "22", 1), basic...))
	send(append(locationReply(mac, "0", "0", 0), basic...))
	send(append(locationReply(mac, "113.000001", "23", 0), b...))
	send(append(locationReply(mac, "113.000001", "23", 0), basic...))
	send(b)
	if err := mr.Set(mac+"_mtype", "000c"); err != nil {
		t.Fatal(err)
	}
	send(a)
	if err := mr.Set(mac+"_mtype", "0030"); err != nil {
		t.Fatal(err)
	}
	send(locationBeat(mac, "0", "23"))
	send(locationBeat(mac, "0", "0"))
	// 等待最后一条成功确认，同时验证保留的原有心跳通知总数。
	waitFor(t, 3*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return srv.Metrics().CallbackDurableSucceeded.Load() >= 4 && len(*captured) >= 16
	}, "获取定位回执和原始心跳通知")
	mu.Lock()
	defer mu.Unlock()
	var got []capturedCallback
	counts := map[string]int{}
	for _, cb := range *captured {
		counts[cb.Path]++
		if cb.Path == locationPath {
			got = append(got, cb)
		}
	}
	if len(got) != 4 || srv.Metrics().CallbackDurableSaved.Load() != 4 || counts["/api/device/notify/type/beat"] != 9 || counts["/api/device/notify/type/beat_matt"] != 1 || counts["/api/device/notify/type/beat_bed"] != 2 {
		t.Fatalf("回调数量 %v, saved=%d", counts, srv.Metrics().CallbackDurableSaved.Load())
	}
	for i, cb := range got {
		v := cb.Values
		if v.Get("macno") != mac || v.Get("source") != []string{"0902", "09C8", "0902", "0902"}[i] || v.Get("lng_e6") != []string{"113000000", "113000001", "113000000", "0"}[i] || v.Get("lat_e6") != "23000000" || len(cb.EventID) != 32 {
			t.Fatalf("event %d: %v", i, cb)
		}
	}
	raw, err := mr.Get(mac + ":09C8")
	var last struct{ Data struct{ Lng string } }
	if err != nil || json.Unmarshal([]byte(raw), &last) != nil || last.Data.Lng != "113.000001" {
		t.Fatal("原手动定位回包丢失")
	}
	if !mr.Exists(mac + ":jump") {
		t.Fatal("旧心跳缓存丢失")
	}
}
