package store

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2/server"
)

// TestLocationFIFO 验证每台设备只投递队首，失败重试和重启后也保持顺序，交易回调不受影响。
func TestLocationFIFO(t *testing.T) {
	s, mr := newOutboxStore(t)
	q := NewLocationQueue(s)
	ctx := t.Context()
	// 模拟同一设备 A、B、A 三次变更和另一台设备独立上报。
	save := func(id, mac string, want CallbackSaveResult) {
		t.Helper()
		rec := CallbackRecord{EventID: id, Event: "location", URL: "/api/device_location/report", Body: "macno=" + mac}
		res, err := q.SaveCallback(ctx, rec, "", time.Hour, 4)
		if err != nil || res != want {
			t.Fatalf("save %s: %v %v", id, res, err)
		}
	}
	save("a", "001", CallbackCreated)
	save("a", "001", CallbackAlreadyPending)
	save("b", "001", CallbackCreated)
	save("c", "001", CallbackCreated)
	save("d", "002", CallbackCreated)
	save("e", "003", CallbackQueueFull)
	if mr.Exists(callbackPendingKey) {
		t.Fatal("不应占用交易队列")
	}
	now := time.Now().Add(time.Second)
	// 测试中只比较已认领的事件集合，不假定不同设备的到达顺序。
	claim := func(owner string, want ...string) map[string]CallbackRecord {
		t.Helper()
		recs, err := q.ClaimCallbacks(ctx, now, 8, time.Minute, owner)
		if err != nil || len(recs) != len(want) {
			t.Fatalf("%s: %v %v", owner, recs, err)
		}
		m := make(map[string]CallbackRecord)
		for _, r := range recs {
			m[r.EventID] = r
		}
		for _, id := range want {
			if m[id].Lease != owner {
				t.Fatalf("missing %s", id)
			}
		}
		return m
	}
	leased := claim("first", "a", "d")
	claim("other")
	if err := q.CompleteCallback(ctx, "a", "wrong", time.Minute); err == nil {
		t.Fatal("旧租约不能确认")
	}
	if err := q.CompleteCallback(ctx, "d", "first", time.Minute); err != nil {
		t.Fatal(err)
	}
	save("d", "002", CallbackAlreadyDelivered)
	if err := q.RetryCallback(ctx, leased["a"], now.Add(time.Minute), time.Hour); err != nil {
		t.Fatal(err)
	}
	claim("blocked")
	q = NewLocationQueue(s)
	now = now.Add(time.Minute)
	claim("restart", "a")
	if err := q.ReleaseCallback(ctx, "a", "restart"); err != nil {
		t.Fatal(err)
	}
	claim("again", "a")
	if err := q.CompleteCallback(ctx, "a", "again", time.Minute); err != nil {
		t.Fatal(err)
	}
	b := claim("next", "b")["b"]
	if err := q.DeadLetterCallback(ctx, b, now, time.Hour); err != nil {
		t.Fatal(err)
	}
	claim("last", "c")
	mr.FastForward(time.Minute * 2)
	claim("recovered", "c")
	if err := q.CompleteCallback(ctx, "c", "recovered", time.Minute); err != nil {
		t.Fatal(err)
	}
	claim("empty")
	if mr.Exists(locationPrefix+"index") || !mr.Exists(locationPrefix+"dead") || mr.Exists(locationPrefix+"queue:001") {
		t.Fatal(mr.Keys())
	}
}

// TestLocationSaveTimeout 验证 Redis 完全无响应时，新增投递不会占满原有一秒操作窗口。
func TestLocationSaveTimeout(t *testing.T) {
	s, mr := newOutboxStore(t)
	q := NewLocationQueue(s)
	// 吞掉测试命令模拟服务无应答，客户端必须自行超时。
	mr.Server().SetPreHook(func(*server.Peer, string, ...string) bool { return true })
	rec := CallbackRecord{EventID: "slow", Event: "location", URL: "/api/device_location/report", Body: "macno=01"}
	start := time.Now()
	_, err := q.SaveCallback(t.Context(), rec, "", time.Hour, 10)
	if elapsed := time.Since(start); err == nil || elapsed > 500*time.Millisecond {
		t.Fatalf("耗时=%s 错误=%v", elapsed, err)
	}
}

// TestLocationExpiredHead 验证已过期的队首可以清掉，同设备的新坐标仍可投递。
func TestLocationExpiredHead(t *testing.T) {
	s, mr := newOutboxStore(t)
	q := NewLocationQueue(s)
	ctx := t.Context()
	for _, id := range []string{"old", "fresh"} {
		rec := CallbackRecord{EventID: id, Event: "location", URL: "/api/device_location/report", Body: "macno=000123"}
		if _, err := q.SaveCallback(ctx, rec, "", time.Hour, 2); err != nil {
			t.Fatal(err)
		}
		if id == "old" {
			mr.FastForward(2 * time.Hour)
		}
	}
	now := time.Now().Add(time.Minute)
	if recs, err := q.ClaimCallbacks(ctx, now, 2, time.Second, "first"); len(recs) != 0 || err == nil {
		t.Fatalf("expired: %v %v", recs, err)
	}
	if recs, err := q.ClaimCallbacks(ctx, now, 2, time.Second, "next"); len(recs) != 1 || recs[0].EventID != "fresh" || err != nil {
		t.Fatalf("fresh: %v %v", recs, err)
	}
}
