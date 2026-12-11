// 本文件提供 redisyun 访问 Redis 时使用的熔断器与熔断期间的本地兜底缓存。
// 熔断以单个 Redis 实例为粒度，避免故障实例拖垮 UDP 处理协程；兜底缓存只在熔断期间承担读取。
package store

import (
	"errors"
	"sync"
	"time"
)

// ErrCircuitOpen 表示本次 Redis 调用被熔断器拒绝，调用方应改用兜底缓存或跳过本次写入。
var ErrCircuitOpen = errors.New("redis circuit breaker open")

const (
	defaultFailureThreshold    = 5                // 默认连续失败 5 次后打开熔断。
	defaultOpenDuration        = 3 * time.Second  // 默认冷却 3 秒后进入半开探测。
	defaultShadowMaxEntries    = 100000           // 兜底缓存默认最多保存的键数量。
	defaultShadowMaxValueBytes = 64               // 单条兜底缓存值的最大字节数（mtype/status 均在数字节内）。
	defaultShadowTTL           = 30 * time.Minute // 兜底缓存默认有效期，防止陈旧状态无限期生效。
	shadowEvictDivisor         = 10               // 容量打满时按 1/10 的比例淘汰旧键。
)

// circuitState 表示熔断器的三种状态。
type circuitState int

const (
	circuitClosed   circuitState = iota // 正常状态，放行全部调用。
	circuitOpen                         // 打开状态，冷却期内拒绝全部调用。
	circuitHalfOpen                     // 半开状态，只放行一个探测请求。
)

// circuitBreaker 是保护单个 Redis 实例的轻量线程安全熔断器。
// 每次状态切换或新半开探测都递增 generation 令牌，确保旧请求的迟到结果不会改写当前熔断状态。
type circuitBreaker struct {
	mu               sync.Mutex
	failureThreshold int              // 打开熔断所需的连续失败次数。
	openDuration     time.Duration    // 打开态到半开探测之间的冷却期。
	state            circuitState     // 当前状态。
	generation       uint64           // 状态代次令牌，用于过滤熔断前或过期探测的迟到回报。
	failures         int              // 当前连续失败次数，成功后清零。
	openedAt         time.Time        // 最近一次打开熔断的时刻，作为冷却期起点。
	probeDeadline    time.Time        // 半开探测的截止时刻，超时视为探测丢失以允许重新放行。
	nowFn            func() time.Time // 时钟注入点，测试可替换。
}

// newCircuitBreaker 创建熔断器；参数非正时回落到默认的 5 次失败与 3 秒冷却期。
func newCircuitBreaker(failureThreshold int, openDuration time.Duration) *circuitBreaker {
	if failureThreshold <= 0 {
		failureThreshold = defaultFailureThreshold
	}
	if openDuration <= 0 {
		openDuration = defaultOpenDuration
	}
	return &circuitBreaker{
		failureThreshold: failureThreshold,
		openDuration:     openDuration,
		state:            circuitClosed,
		nowFn:            time.Now,
	}
}

// Allow 判断是否允许发起本次 Redis 调用，并返回本次调用归属的代次令牌。
// 打开态在冷却期结束后转入半开并放行一个探测；半开态只允许一个探测并发，其余拒绝。
func (b *circuitBreaker) Allow() (token uint64, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.nowFn()
	switch b.state {
	case circuitOpen:
		if now.Sub(b.openedAt) < b.openDuration {
			return 0, false
		}
		b.generation++
		b.state = circuitHalfOpen
		b.probeDeadline = now.Add(b.openDuration)
		return b.generation, true
	case circuitHalfOpen:
		// 探测长时间没有结果（调用方异常未回报）时递增代次并放行新探测，旧探测迟到回报将被自动忽略。
		if now.Before(b.probeDeadline) {
			return 0, false
		}
		b.generation++
		b.probeDeadline = now.Add(b.openDuration)
		return b.generation, true
	default:
		return b.generation, true
	}
}

// RecordSuccess 记录一次成功调用，清零连续失败并回到关闭态。
// 若 token 不是当前代次（例如熔断前或已超时的旧探测迟到返回），则直接忽略。
func (b *circuitBreaker) RecordSuccess(token uint64) (closedNow bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if token != b.generation || b.state == circuitOpen {
		return false
	}
	if b.state == circuitHalfOpen {
		b.generation++
		b.state = circuitClosed
		b.failures = 0
		return true
	}
	b.failures = 0
	return false
}

// RecordFailure 记录一次失败调用，累计连续失败次数；达到阈值或半开探测失败时打开熔断。
// 若 token 不是当前代次（例如旧请求或过期探测迟到失败），则直接忽略。
func (b *circuitBreaker) RecordFailure(token uint64) (openedNow bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if token != b.generation || b.state == circuitOpen {
		return false
	}
	b.failures++
	if b.state == circuitHalfOpen || b.failures >= b.failureThreshold {
		b.generation++
		b.state = circuitOpen
		b.openedAt = b.nowFn()
		b.failures = 0
		return true
	}
	return false
}

// ReleaseProbe 在半开探测遇到非实例级错误（如调用方取消或单键 WRONGTYPE）时立即释放探测名额，
// 避免半开状态空等满一个冷却周期才允许下一个正常请求探测恢复。
func (b *circuitBreaker) ReleaseProbe(token uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if token != b.generation || b.state != circuitHalfOpen {
		return
	}
	b.generation++
	b.probeDeadline = time.Time{}
}

// IsOpen 报告熔断器当前是否处于打开态。
// 冷却期结束后仍需经 Allow 放行探测才会转入半开，因此这里只反映状态本身。
func (b *circuitBreaker) IsOpen() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state == circuitOpen
}

type shadowEntry struct {
	value     string
	updatedAt time.Time
}

// shadowCache 是 Redis 熔断期间使用的内存兜底缓存，用于保住 mtype 与 DB 12 设备状态。
// 同时限制条目数量、单值字节长度与有效期，防止异常超长值或已删旧值长期残留。
type shadowCache struct {
	mu            sync.RWMutex
	maxEntries    int                    // 最多保存的键数量，防止内存无限增长。
	maxValueBytes int                    // 单条值的最大字节数，超过时不缓存。
	ttl           time.Duration          // 缓存有效期，超过后视作过期不返回。
	nowFn         func() time.Time       // 时钟注入点，测试可替换。
	entries       map[string]shadowEntry // 键值快照，值与 Redis 中的字符串形式一致。
}

// newShadowCache 创建兜底缓存；maxEntries 非正时使用默认上限 100000。
func newShadowCache(maxEntries int) *shadowCache {
	if maxEntries <= 0 {
		maxEntries = defaultShadowMaxEntries
	}
	return &shadowCache{
		maxEntries:    maxEntries,
		maxValueBytes: defaultShadowMaxValueBytes,
		ttl:           defaultShadowTTL,
		nowFn:         time.Now,
		entries:       make(map[string]shadowEntry, maxEntries/8+1),
	}
}

// Set 写入一条兜底数据；超过单值上限时清除旧值并跳过写入，键数量达到上限时先淘汰一批旧键。
func (c *shadowCache) Set(key, value string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.maxValueBytes > 0 && len(value) > c.maxValueBytes {
		delete(c.entries, key)
		return
	}
	if _, exists := c.entries[key]; !exists && len(c.entries) >= c.maxEntries {
		c.evictLocked()
	}
	c.entries[key] = shadowEntry{
		value:     value,
		updatedAt: c.nowFn(),
	}
}

// Delete 移除一条已确认在 Redis 中不存在的兜底数据，避免已删键在下次故障时复活。
func (c *shadowCache) Delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, key)
}

// Get 读取一条兜底数据；键不存在或已过期时返回 ("", false)。
func (c *shadowCache) Get(key string) (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	entry, ok := c.entries[key]
	if !ok {
		return "", false
	}
	if c.ttl > 0 && c.nowFn().Sub(entry.updatedAt) > c.ttl {
		return "", false
	}
	return entry.value, true
}

// evictLocked 按固定比例淘汰一批键。
// map 遍历顺序随机，等价于近似随机淘汰，无需额外的 LRU 结构；调用方必须持有写锁。
func (c *shadowCache) evictLocked() {
	batch := c.maxEntries / shadowEvictDivisor
	if batch < 1 {
		batch = 1
	}
	for key := range c.entries {
		delete(c.entries, key)
		batch--
		if batch <= 0 {
			return
		}
	}
}
