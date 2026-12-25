package location

import (
	"context"
	"errors"
	"net/url"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"gateway-szld/internal/redisyun/callback"
)

const device = "0011223344556677"

// TestTrackerTransitions 确认同点跨天、跨指令只投一次，途中折返仍按先后投递，旧确认不会覆盖新点。
func TestTrackerTransitions(t *testing.T) {
	var events []callback.TransactionEvent
	// 收集实际入队表单，用它模拟 PHP 对不同版本的确认。
	publish := func(_ context.Context, e callback.TransactionEvent) error {
		events = append(events, e)
		return nil
	}
	var tr Tracker
	a, b := Point{113123456, 23123456}, Point{113123457, 23123456}
	now := time.Now()
	// 允许两帧时间戳相同，网关按同一设备的接收顺序补足微秒精度。
	send := func(p Point, source string) {
		t.Helper()
		if err := tr.Observe(t.Context(), device, source, p, now, publish); err != nil {
			t.Fatal(err)
		}
	}
	send(a, "0902")
	for range 10000 {
		send(a, "09C8")
	}
	send(Point{}, "0902")
	send(b, "09C8")
	send(a, "0902")
	if len(events) != 3 {
		t.Fatalf("events=%d", len(events))
	}
	var last int64
	for i, e := range events {
		v, err := url.ParseQuery(e.Body)
		if err != nil || v.Get("macno") != device || v.Get("source") != []string{"0902", "09C8", "0902"}[i] || len(e.EventID) != 32 || v.Get("lng_e6") != []string{"113123456", "113123457", "113123456"}[i] || v.Get("lat_e6") != "23123456" {
			t.Fatalf("event %d: %v", i, e)
		}
		stamp, err := strconv.ParseInt(v.Get("received_us"), 10, 64)
		if err != nil || stamp <= last {
			t.Fatalf("timestamp %d: %v", stamp, err)
		}
		last = stamp
	}
	if events[0].EventID == events[2].EventID {
		t.Fatal("折返必须使用新事件")
	}
	tr.Settle(events[0].Body, events[0].EventID, false)
	send(a, "09C8")
	tr.Settle(events[2].Body, events[2].EventID, true)
	now = now.Add(24 * time.Hour)
	send(a, "0902")
	if len(events) != 3 {
		t.Fatal("旧结果或跨天触发了重复投递")
	}
	send(b, "09C8")
	tr.Settle(events[3].Body, events[3].EventID, false)
	send(b, "0902")
	if len(events) != 5 {
		t.Fatal("失败未释放待确认坐标")
	}
}

// TestTrackerConcurrencyAndRetry 并发重复只预占一次，Redis 写失败后下次心跳可立即补投。
func TestTrackerConcurrencyAndRetry(t *testing.T) {
	var tr Tracker
	now := time.Now()
	var calls atomic.Int32
	// 首次模拟队列已满，第二次接受，后续相同上报应该直接命中缓存。
	publish := func(_ context.Context, _ callback.TransactionEvent) error {
		if calls.Add(1) == 1 {
			return errors.New("full")
		}
		return nil
	}
	p := Point{1, 1}
	if tr.Observe(t.Context(), device, "0902", p, now, publish) == nil {
		t.Fatal("写失败未返回")
	}
	var wg sync.WaitGroup
	for range 128 {
		// 模拟同一设备的突发重复上报，使用真实分片锁。
		wg.Go(func() {
			if err := tr.Observe(t.Context(), device, "0902", p, now, publish); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if calls.Load() != 2 {
		t.Fatal(calls.Load())
	}
	if err := tr.Observe(t.Context(), device, "0902", p, now.Add(pendingTTL+time.Minute), publish); err != nil || calls.Load() != 3 {
		t.Fatal("超时未自愈")
	}
}

// TestTrackerCapacity 验证上限和单条记录大小，避免离线机号永久堆积。
func TestTrackerCapacity(t *testing.T) {
	var tr Tracker
	now := time.Now()
	// 容量测试省略网络 I/O，只验证内存索引。
	publish := func(context.Context, callback.TransactionEvent) error { return nil }
	for i := range maxEntries + 1000 {
		if err := tr.Observe(t.Context(), strconv.Itoa(i), "0902", Point{1, 2}, now, publish); err != nil {
			t.Fatal(err)
		}
	}
	n := 0
	for i := range tr.shards {
		n += len(tr.shards[i].entries)
	}
	if n > maxEntries || n < maxEntries*9/10 || unsafe.Sizeof(entry{}) > 32 {
		t.Fatalf("size=%d, records=%d", unsafe.Sizeof(entry{}), n)
	}
}

// BenchmarkTrackerMemory 按实际分片和键类型填充指定条目，GC 后测存活堆增量，建议以 -benchtime=1x 独立运行。
func BenchmarkTrackerMemory(b *testing.B) {
	for _, count := range []int{10_000, maxEntries} {
		// 分片达到上限时跳过该机号，保证每组都包含指定数量的不同设备。
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			for b.Loop() {
				var before, after runtime.MemStats
				runtime.GC()
				runtime.ReadMemStats(&before)
				var tr Tracker
				us := time.Now().UnixMicro()
				for i, n := 0, 0; n < count; i++ {
					mac := strconv.Itoa(1_000_000_000_000_000 + i)
					s, key := tr.bucket(mac)
					if len(s.entries) == maxEntries/shardCount {
						continue
					}
					if _, ok := s.reserve(key, Point{113123456, 23123456}, us); ok {
						n++
					}
				}
				runtime.GC()
				runtime.ReadMemStats(&after)
				runtime.KeepAlive(&tr)
				b.ReportMetric(float64(after.HeapAlloc-before.HeapAlloc)/(1<<20), "MiB-live")
			}
		})
	}
}

// BenchmarkRepeatedHeartbeat 只测同坐标心跳的新增工作，包含解析和缓存比较。
func BenchmarkRepeatedHeartbeat(b *testing.B) {
	var tr Tracker
	now := time.Now()
	// 预热一次模拟首次投递，循环中重复调用视为错误。
	publish := func(_ context.Context, e callback.TransactionEvent) error {
		tr.Settle(e.Body, e.EventID, true)
		return nil
	}
	p, _ := ParsePoint("113.123456", "23.123456")
	if err := tr.Observe(b.Context(), device, "0902", p, now, publish); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		p, _ := ParsePoint("113.123456", "23.123456")
		if err := tr.Observe(b.Context(), device, "0902", p, now, nil); err != nil {
			b.Fatal(err)
		}
	}
}
