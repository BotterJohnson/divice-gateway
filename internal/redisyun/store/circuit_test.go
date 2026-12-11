// 本文件验证 redisyun 熔断器的状态流转（含代次防迟到串改）、错误归类与兜底缓存的读写、失效和容量保护。
package store

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// fakeClock 是可手动推进的时钟，避免测试依赖真实时间。
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock(t time.Time) *fakeClock {
	return &fakeClock{t: t}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func newTestBreaker(t *testing.T, failureThreshold int, openDuration time.Duration) (*circuitBreaker, *fakeClock) {
	t.Helper()
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	breaker := newCircuitBreaker(failureThreshold, openDuration)
	breaker.nowFn = clock.Now
	return breaker, clock
}

func TestCircuitBreakerDefaults(t *testing.T) {
	breaker := newCircuitBreaker(0, 0)
	if breaker.failureThreshold != defaultFailureThreshold {
		t.Fatalf("默认失败阈值 = %d, 期望 %d", breaker.failureThreshold, defaultFailureThreshold)
	}
	if breaker.openDuration != defaultOpenDuration {
		t.Fatalf("默认冷却期 = %v, 期望 %v", breaker.openDuration, defaultOpenDuration)
	}
	if _, ok := breaker.Allow(); !ok {
		t.Fatal("初始状态应放行调用")
	}
	if breaker.IsOpen() {
		t.Fatal("初始状态不应为打开态")
	}
}

func TestCircuitBreakerOpensAfterThreshold(t *testing.T) {
	breaker, _ := newTestBreaker(t, 3, 3*time.Second)

	for i := 1; i < 3; i++ {
		tok, ok := breaker.Allow()
		if !ok {
			t.Fatalf("第 %d 次调用应放行", i)
		}
		if opened := breaker.RecordFailure(tok); opened {
			t.Fatalf("第 %d 次失败不应打开熔断", i)
		}
		if breaker.IsOpen() {
			t.Fatalf("第 %d 次失败后熔断器不应打开", i)
		}
	}

	tok, ok := breaker.Allow()
	if !ok {
		t.Fatal("第 3 次调用应放行")
	}
	if opened := breaker.RecordFailure(tok); !opened {
		t.Fatal("第 3 次连续失败应打开熔断")
	}
	if !breaker.IsOpen() {
		t.Fatal("达到阈值后熔断器应处于打开态")
	}
	if _, ok := breaker.Allow(); ok {
		t.Fatal("打开态在冷却期内应拒绝调用")
	}
}

func TestCircuitBreakerSuccessResetsFailureCount(t *testing.T) {
	breaker, _ := newTestBreaker(t, 3, 3*time.Second)

	tok, _ := breaker.Allow()
	breaker.RecordFailure(tok)
	breaker.RecordFailure(tok)
	if closed := breaker.RecordSuccess(tok); closed {
		t.Fatal("关闭态下的成功不应报告为恢复")
	}
	breaker.RecordFailure(tok)
	breaker.RecordFailure(tok)
	if breaker.IsOpen() {
		t.Fatal("成功已清零计数，后续两次失败不应打开熔断")
	}
	if opened := breaker.RecordFailure(tok); !opened {
		t.Fatal("清零后重新累计到阈值应打开熔断")
	}
}

func TestCircuitBreakerHalfOpenAllowsSingleProbe(t *testing.T) {
	breaker, clock := newTestBreaker(t, 1, 3*time.Second)
	tok, _ := breaker.Allow()
	breaker.RecordFailure(tok)

	clock.Advance(2 * time.Second)
	if _, ok := breaker.Allow(); ok {
		t.Fatal("冷却期未结束时应拒绝调用")
	}
	if !breaker.IsOpen() {
		t.Fatal("冷却期内应保持打开态")
	}

	clock.Advance(time.Second)
	if _, ok := breaker.Allow(); !ok {
		t.Fatal("冷却期结束后应放行一个探测请求")
	}
	if _, ok := breaker.Allow(); ok {
		t.Fatal("半开态只允许一个探测并发")
	}
	if breaker.IsOpen() {
		t.Fatal("已放行探测时状态应转为半开")
	}
}

func TestCircuitBreakerProbeSuccessCloses(t *testing.T) {
	breaker, clock := newTestBreaker(t, 2, time.Second)
	tok, _ := breaker.Allow()
	breaker.RecordFailure(tok)
	breaker.RecordFailure(tok)
	clock.Advance(time.Second)

	probeTok, ok := breaker.Allow()
	if !ok {
		t.Fatal("冷却期结束后应放行探测")
	}
	if closed := breaker.RecordSuccess(probeTok); !closed {
		t.Fatal("探测成功应报告为刚从熔断恢复")
	}
	if breaker.IsOpen() {
		t.Fatal("探测成功后应回到关闭态")
	}
	for i := 0; i < 5; i++ {
		if _, ok := breaker.Allow(); !ok {
			t.Fatal("恢复关闭后应放行全部调用")
		}
	}
	if closed := breaker.RecordSuccess(probeTok); closed {
		t.Fatal("已关闭状态下重复旧令牌成功不应报告为恢复")
	}
}

func TestCircuitBreakerProbeFailureReopens(t *testing.T) {
	breaker, clock := newTestBreaker(t, 5, 3*time.Second)
	tok, _ := breaker.Allow()
	for i := 0; i < 5; i++ {
		breaker.RecordFailure(tok)
	}
	clock.Advance(3 * time.Second)

	probeTok, ok := breaker.Allow()
	if !ok {
		t.Fatal("冷却期结束后应放行探测")
	}
	if opened := breaker.RecordFailure(probeTok); !opened {
		t.Fatal("探测失败应重新打开熔断")
	}
	if !breaker.IsOpen() {
		t.Fatal("探测失败后应处于打开态")
	}
	if _, ok := breaker.Allow(); ok {
		t.Fatal("重新打开后应重新进入冷却期并拒绝调用")
	}
	if opened := breaker.RecordFailure(probeTok); opened {
		t.Fatal("打开态中重复失败不应再次报告打开")
	}

	clock.Advance(2 * time.Second)
	if _, ok := breaker.Allow(); ok {
		t.Fatal("新冷却期未满时应继续拒绝")
	}
	clock.Advance(time.Second)
	if _, ok := breaker.Allow(); !ok {
		t.Fatal("新冷却期结束后应再次放行探测")
	}
}

// TestCircuitBreakerStaleTokenIgnored 验证熔断前请求或超时旧探测的迟到结果不会改写当前状态。
func TestCircuitBreakerStaleTokenIgnored(t *testing.T) {
	breaker, clock := newTestBreaker(t, 1, 3*time.Second)

	// 1. 熔断前发出的两个请求持有相同旧令牌；一个失败触发熔断后，另一个迟到成功不能提前关闭熔断。
	preTok1, ok1 := breaker.Allow()
	preTok2, ok2 := breaker.Allow()
	if !ok1 || !ok2 {
		t.Fatal("关闭态应放行调用")
	}
	if !breaker.RecordFailure(preTok1) {
		t.Fatal("应触发熔断打开")
	}
	if breaker.RecordSuccess(preTok2) {
		t.Fatal("熔断前请求的迟到成功不应关闭当前熔断")
	}
	if !breaker.IsOpen() {
		t.Fatal("熔断器应保持打开态")
	}

	// 2. 冷却期满放行探测 1，超时后放行探测 2；探测 1 迟到的成功或失败都不能影响探测 2。
	clock.Advance(3 * time.Second)
	probe1, ok := breaker.Allow()
	if !ok {
		t.Fatal("应放行探测 1")
	}
	clock.Advance(3 * time.Second)
	probe2, ok := breaker.Allow()
	if !ok || probe2 == probe1 {
		t.Fatalf("探测 1 超时后应放行新代次探测 2: probe1=%d probe2=%d ok=%v", probe1, probe2, ok)
	}
	if breaker.RecordSuccess(probe1) {
		t.Fatal("过期探测 1 迟到成功不应关闭熔断")
	}
	if breaker.RecordFailure(probe1) {
		t.Fatal("过期探测 1 迟到失败不应重新打开熔断")
	}
	if breaker.IsOpen() {
		t.Fatal("过期探测 1 不应改变半开状态")
	}
	if !breaker.RecordSuccess(probe2) {
		t.Fatal("当前探测 2 成功应恢复关闭")
	}
}

// TestCircuitBreakerReleaseProbe 验证半开探测遇到单键错误或取消时，ReleaseProbe 会立即释放名额而不必苦等冷却期。
func TestCircuitBreakerReleaseProbe(t *testing.T) {
	breaker, clock := newTestBreaker(t, 1, 3*time.Second)
	tok, _ := breaker.Allow()
	breaker.RecordFailure(tok)
	clock.Advance(3 * time.Second)

	probe1, ok := breaker.Allow()
	if !ok {
		t.Fatal("冷却期结束后应放行探测 1")
	}
	if _, ok := breaker.Allow(); ok {
		t.Fatal("探测 1 在途期间应拒绝其他请求")
	}

	// 探测 1 遇到 WRONGTYPE 或取消，释放探测名额后无需等待 3s 即可放行探测 2。
	breaker.ReleaseProbe(probe1)
	probe2, ok := breaker.Allow()
	if !ok || probe2 == probe1 {
		t.Fatalf("ReleaseProbe 后应立即放行新代次探测 2: probe1=%d probe2=%d ok=%v", probe1, probe2, ok)
	}
	// 旧探测 1 的迟到回报仍应被忽略。
	if breaker.RecordFailure(probe1) || breaker.RecordSuccess(probe1) {
		t.Fatal("已释放的旧探测 1 不应再影响熔断状态")
	}
	if !breaker.RecordSuccess(probe2) {
		t.Fatal("探测 2 成功应恢复关闭")
	}
}

func TestCircuitBreakerConcurrentHalfOpenSingleProbe(t *testing.T) {
	breaker, clock := newTestBreaker(t, 1, time.Second)
	tok, _ := breaker.Allow()
	breaker.RecordFailure(tok)
	clock.Advance(time.Second)

	const goroutines = 64
	var allowed atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, ok := breaker.Allow(); ok {
				allowed.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := allowed.Load(); got != 1 {
		t.Fatalf("半开态放行的探测数 = %d, 期望 1", got)
	}
}

func TestCircuitBreakerConcurrentSafe(t *testing.T) {
	breaker, clock := newTestBreaker(t, 5, time.Millisecond)

	const goroutines = 32
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				switch (i + j) % 3 {
				case 0:
					if tok, ok := breaker.Allow(); ok {
						breaker.RecordSuccess(tok)
					}
				case 1:
					if tok, ok := breaker.Allow(); ok {
						breaker.RecordFailure(tok)
					}
				default:
					_ = breaker.IsOpen()
				}
			}
		}(i)
	}
	wg.Wait()

	if state := breaker.state; state != circuitClosed && state != circuitOpen && state != circuitHalfOpen {
		t.Fatalf("并发后出现非法状态: %d", state)
	}
	clock.Advance(time.Second)
	tok, ok := breaker.Allow()
	if !ok {
		t.Fatal("推进冷却期后应放行探测或调用")
	}
	breaker.RecordSuccess(tok)
	if breaker.IsOpen() {
		t.Fatal("记录成功后应回到关闭态")
	}
	if _, ok := breaker.Allow(); !ok {
		t.Fatal("关闭态应放行调用")
	}
}

type fakeRedisErr string

func (e fakeRedisErr) Error() string { return string(e) }
func (e fakeRedisErr) RedisError()   {}

// TestIsBreakerFailure 验证错误归类：取消、redis.Nil、单键 WRONGTYPE 不触发整库熔断，超时与连接错误触发熔断。
func TestIsBreakerFailure(t *testing.T) {
	bg := context.Background()
	canceledCtx, cancel := context.WithCancel(bg)
	cancel()

	if isBreakerFailure(bg, nil) {
		t.Fatal("nil 不应算故障")
	}
	if isBreakerFailure(bg, redis.Nil) {
		t.Fatal("redis.Nil 不应算故障")
	}
	if isBreakerFailure(bg, context.Canceled) {
		t.Fatal("context.Canceled 不应算故障")
	}
	if isBreakerFailure(canceledCtx, context.DeadlineExceeded) {
		t.Fatal("父上下文已取消时的超时不应算故障")
	}
	if isBreakerFailure(bg, fakeRedisErr("WRONGTYPE Operation against a key holding the wrong kind of value")) {
		t.Fatal("单键 WRONGTYPE 不应误熔断整库")
	}
	if !isBreakerFailure(bg, context.DeadlineExceeded) {
		t.Fatal("Redis 操作超时应算故障")
	}
	if !isBreakerFailure(bg, errors.New("dial tcp 127.0.0.1:6379: connect: connection refused")) {
		t.Fatal("连接拒绝应算故障")
	}
	if !isBreakerFailure(bg, fakeRedisErr("LOADING Redis is loading the dataset in memory")) {
		t.Fatal("Redis LOADING 应算实例级故障")
	}
}

func TestShadowCacheDefaults(t *testing.T) {
	cache := newShadowCache(0)
	if cache.maxEntries != defaultShadowMaxEntries {
		t.Fatalf("默认容量 = %d, 期望 %d", cache.maxEntries, defaultShadowMaxEntries)
	}
}

func TestShadowCacheSetGetDeleteTTLAndMaxValue(t *testing.T) {
	clock := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	cache := newShadowCache(16)
	cache.nowFn = clock.Now

	if _, ok := cache.Get("missing_mtype"); ok {
		t.Fatal("未写入的键不应命中")
	}
	cache.Set("dev_mtype", "kq")
	if value, ok := cache.Get("dev_mtype"); !ok || value != "kq" {
		t.Fatalf("读取结果 = (%q, %v), 期望 (\"kq\", true)", value, ok)
	}
	// Delete 后不再命中
	cache.Delete("dev_mtype")
	if _, ok := cache.Get("dev_mtype"); ok {
		t.Fatal("删除后的键不应再命中")
	}

	// 超长值拒绝缓存并清除旧值
	cache.Set("gdnjzncdxt_dev", "enable")
	cache.Set("gdnjzncdxt_dev", strings.Repeat("x", defaultShadowMaxValueBytes+1))
	if _, ok := cache.Get("gdnjzncdxt_dev"); ok {
		t.Fatal("超长值不应进入影子缓存")
	}

	// 超过 TTL 后自动失效
	cache.Set("ttl_key", "disable")
	clock.Advance(defaultShadowTTL + time.Second)
	if _, ok := cache.Get("ttl_key"); ok {
		t.Fatal("超过 TTL 的缓存不应再命中")
	}
}

func TestShadowCacheCapacity(t *testing.T) {
	const maxEntries = 20
	cache := newShadowCache(maxEntries)

	for i := 0; i < 500; i++ {
		cache.Set(keyForIndex(i), "v")
		if size := len(cache.entries); size > maxEntries {
			t.Fatalf("第 %d 次写入后容量 = %d, 超过上限 %d", i, size, maxEntries)
		}
	}

	cache.Set("latest", "v")
	if value, ok := cache.Get("latest"); !ok || value != "v" {
		t.Fatalf("淘汰后的新键读取 = (%q, %v), 期望 (\"v\", true)", value, ok)
	}
}

func TestShadowCacheMinimalCapacity(t *testing.T) {
	cache := newShadowCache(1)
	cache.Set("a", "1")
	cache.Set("b", "2")
	if len(cache.entries) > 1 {
		t.Fatalf("容量 = %d, 超过上限 1", len(cache.entries))
	}
	if value, ok := cache.Get("b"); !ok || value != "2" {
		t.Fatalf("最新键读取 = (%q, %v), 期望 (\"2\", true)", value, ok)
	}
}

func TestShadowCacheConcurrent(t *testing.T) {
	const writes = 1600
	cache := newShadowCache(writes * 2)

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				key := keyForIndex(i*100 + j)
				cache.Set(key, "v")
				if value, ok := cache.Get(key); !ok || value != "v" {
					t.Errorf("并发读写键 %s 结果 = (%q, %v)", key, value, ok)
					return
				}
			}
		}(i)
	}
	wg.Wait()

	if size := len(cache.entries); size != writes {
		t.Fatalf("并发写入后键数 = %d, 期望 %d", size, writes)
	}
}

func TestShadowCacheConcurrentEviction(t *testing.T) {
	const maxEntries = 50
	cache := newShadowCache(maxEntries)

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				cache.Set(keyForIndex(i*100+j), "v")
			}
		}(i)
	}
	wg.Wait()

	if size := len(cache.entries); size > maxEntries {
		t.Fatalf("并发写入后容量 = %d, 超过上限 %d", size, maxEntries)
	}
}

func keyForIndex(i int) string {
	return "dev_" + strconv.Itoa(i)
}
