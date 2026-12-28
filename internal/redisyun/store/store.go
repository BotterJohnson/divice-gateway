// 本文件封装 redisyun 对 Redis DB 0 与 DB 12 的数据读写操作。
// COMPAT: 对应 PHP gfun.php:3-60 与 gfun1.php:3-15；改用连接池并附加单次操作超时（默认 2s），
// 仅迁移 redisyun 实际使用的键读写，未迁移 gfun.php:20-600 中未被 redisyun 调用的历史工具方法。
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"gateway-szld/internal/geo2"

	"gateway-szld/internal/redisclient"
	"gateway-szld/internal/redisyun/metrics"

	"github.com/redis/go-redis/v9"
)

// Store 封装主业务库（DB 0）和设备状态库（DB 12）的 Redis 读写。
// 设备登录标记与型号键沿用 PHP 的下划线命名，其他业务键用冒号，写入时保留既有的无 TTL 约定。
type Store struct {
	main          *redisclient.RedisUtil // 设备在线地址、型号、交易与指令结果所在的业务库。
	device        *redisclient.RedisUtil // 查询心跳应答状态的独立逻辑库。
	devicePrefix  string                 // 状态库键前缀，后接机号。
	timeout       time.Duration          // 单次 Redis 操作可使用的时限。
	mainBreaker   *circuitBreaker        // 主业务库（DB 0）熔断器，连续故障时快速降级防雪崩。
	deviceBreaker *circuitBreaker        // 设备状态库（DB 12）熔断器，独立于主库互不影响。
	mtypeShadow   *shadowCache           // 机型本地影子缓存，主库熔断期间兜住心跳/模式解析分支。
	statusShadow  *shadowCache           // 设备状态本地影子缓存，状态库熔断期间兜住心跳开关位。
	metrics       *metrics.Metrics       // 可选运行指标，用于记录熔断触发次数。
}

// CallbackTarget 表示存储在 Redis 中的动态回调配置（<macno>:start / <macno>:stop）。
type CallbackTarget struct {
	Attempt string // 同一流水续开时区分两次下发，原 PHP 缓存为空。
	URL     string // 异步交易回调地址。
	Sign    string // 送给下游的签名字段，已转换为表单标量。
}

// rawCallbackTarget 保留 Redis 中的原始签名类型，便于按 PHP 表单规则转换。
type rawCallbackTarget struct {
	Attempt string          `json:"_attempt"`
	URL     string          `json:"url"`
	Sign    json.RawMessage `json:"sign"`
}

// NewStore 创建 redisyun 的 Redis 存储封装。
func NewStore(mainRedis, deviceRedis *redisclient.RedisUtil, devicePrefix string, timeout time.Duration) *Store {
	if timeout <= 0 {
		timeout = 500 * time.Millisecond
	}
	return &Store{
		main:          mainRedis,
		device:        deviceRedis,
		devicePrefix:  devicePrefix,
		timeout:       timeout,
		mainBreaker:   newCircuitBreaker(defaultFailureThreshold, defaultOpenDuration),
		deviceBreaker: newCircuitBreaker(defaultFailureThreshold, defaultOpenDuration),
		mtypeShadow:   newShadowCache(0),
		statusShadow:  newShadowCache(0),
	}
}

// SetMetrics 绑定共享运行指标，用于记录 DB 0 / DB 12 熔断事件。
func (s *Store) SetMetrics(m *metrics.Metrics) {
	s.metrics = m
}

func (s *Store) recordMainSuccess(ctx context.Context, token uint64) {
	if s.mainBreaker.RecordSuccess(token) {
		slog.Default().InfoContext(ctx, "redis.circuit_closed", "db", "main")
	}
}

func (s *Store) recordMainFailure(ctx context.Context, token uint64, err error) {
	if !isBreakerFailure(ctx, err) {
		s.mainBreaker.ReleaseProbe(token)
		return
	}
	if s.mainBreaker.RecordFailure(token) {
		if s.metrics != nil {
			s.metrics.RedisCircuitMainOpen.Add(1)
		}
		slog.Default().WarnContext(ctx, "redis.circuit_open", "db", "main", "error", err)
	}
}

func (s *Store) recordDeviceSuccess(ctx context.Context, token uint64) {
	if s.deviceBreaker.RecordSuccess(token) {
		slog.Default().InfoContext(ctx, "redis.circuit_closed", "db", "device")
	}
}

func (s *Store) recordDeviceFailure(ctx context.Context, token uint64, err error) {
	if !isBreakerFailure(ctx, err) {
		s.deviceBreaker.ReleaseProbe(token)
		return
	}
	if s.deviceBreaker.RecordFailure(token) {
		if s.metrics != nil {
			s.metrics.RedisCircuitDeviceOpen.Add(1)
		}
		slog.Default().WarnContext(ctx, "redis.circuit_open", "db", "device", "error", err)
	}
}

// isBreakerFailure 判断一次 Redis 错误是否属于实例级故障，决定是否计入熔断器。
// 调用方主动取消（context.Canceled / 父 ctx 已结束）以及单键类型错误（如 WRONGTYPE）不应误熔断整库。
func isBreakerFailure(parentCtx context.Context, err error) bool {
	if err == nil || errors.Is(err, redis.Nil) || errors.Is(err, context.Canceled) {
		return false
	}
	if parentCtx != nil && parentCtx.Err() != nil {
		return false
	}
	var redisErr redis.Error
	if errors.As(err, &redisErr) {
		msg := redisErr.Error()
		if strings.HasPrefix(msg, "WRONGTYPE") {
			return false
		}
		if strings.HasPrefix(msg, "ERR ") && !strings.Contains(msg, "max number of clients") {
			return false
		}
	}
	return true
}

// withTimeout 为一次 Redis 操作设置期限，调用方较短的期限优先。
func (s *Store) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, s.timeout)
}

// SetCOM 保存设备最新的 UDP 地址与心跳时间（<macno>:COM）。
// 任意可解析帧头的设备报文都可刷新这条记录，lastbeat 是沿用的 JSON 字段名。
func (s *Store) SetCOM(ctx context.Context, macno, ip string, port int, now int64) error {
	payload, err := json.Marshal(struct {
		IP       string `json:"ip"`
		Port     int    `json:"port"`
		LastBeat int64  `json:"lastbeat"`
	}{
		IP:       ip,
		Port:     port,
		LastBeat: now,
	})
	if err != nil {
		return err
	}
	token, ok := s.mainBreaker.Allow()
	if !ok {
		return ErrCircuitOpen
	}
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	key := macno + ":COM"
	err = s.main.Set(rctx, key, string(payload), 0)
	if err != nil {
		s.recordMainFailure(ctx, token, err)
		return err
	}
	s.recordMainSuccess(ctx, token)
	if slog.Default().Enabled(ctx, slog.LevelDebug) {
		slog.Default().DebugContext(ctx, "redis.set_com", "key", key, "ip", ip, "port", port, "cost", time.Since(start))
	}
	return nil
}

// SetFirstLogin 写入设备首次登录标记（<macno>_is_first_login = 1）。
func (s *Store) SetFirstLogin(ctx context.Context, macno string) error {
	token, ok := s.mainBreaker.Allow()
	if !ok {
		return ErrCircuitOpen
	}
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	key := macno + "_is_first_login"
	err := s.main.Set(rctx, key, 1, 0)
	if err != nil {
		s.recordMainFailure(ctx, token, err)
		return err
	}
	s.recordMainSuccess(ctx, token)
	if slog.Default().Enabled(ctx, slog.LevelDebug) {
		slog.Default().DebugContext(ctx, "redis.set_first_login", "key", key, "val", 1, "cost", time.Since(start))
	}
	return nil
}

// SetMType 保存设备类型（<macno>_mtype），同时更新本地影子缓存以防熔断期间丢失机型。
func (s *Store) SetMType(ctx context.Context, macno, mtype string) error {
	s.mtypeShadow.Set(macno, mtype)
	token, ok := s.mainBreaker.Allow()
	if !ok {
		return ErrCircuitOpen
	}
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	key := macno + "_mtype"
	err := s.main.Set(rctx, key, mtype, 0)
	if err != nil {
		s.recordMainFailure(ctx, token, err)
		return err
	}
	s.recordMainSuccess(ctx, token)
	if slog.Default().Enabled(ctx, slog.LevelDebug) {
		slog.Default().DebugContext(ctx, "redis.set_mtype", "key", key, "mtype", mtype, "cost", time.Since(start))
	}
	return nil
}

// GetMType 读取设备类型（<macno>_mtype）；键不存在时返回 ("", false, nil)。
// 当主库熔断或查询失败时，优先回退到本地影子缓存，确保心跳与模式仍按正确机型解析。
func (s *Store) GetMType(ctx context.Context, macno string) (string, bool, error) {
	token, ok := s.mainBreaker.Allow()
	if !ok {
		if cached, ok := s.mtypeShadow.Get(macno); ok {
			slog.Default().DebugContext(ctx, "redis.get_mtype_shadow", "macno", macno, "mtype", cached)
			return cached, true, nil
		}
		return "", false, ErrCircuitOpen
	}
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	key := macno + "_mtype"
	val, err := s.main.Get(rctx, key)
	if errors.Is(err, redis.Nil) {
		s.recordMainSuccess(ctx, token)
		// 键已确认不存在，清除本地影子缓存，防止下次故障时旧机型复活。
		s.mtypeShadow.Delete(macno)
		slog.Default().DebugContext(ctx, "redis.get_mtype", "key", key, "found", false, "cost", time.Since(start))
		return "", false, nil
	}
	if err != nil {
		s.recordMainFailure(ctx, token, err)
		if cached, ok := s.mtypeShadow.Get(macno); ok {
			slog.Default().DebugContext(ctx, "redis.get_mtype_shadow", "macno", macno, "mtype", cached)
			return cached, true, nil
		}
		return "", false, err
	}
	s.recordMainSuccess(ctx, token)
	s.mtypeShadow.Set(macno, val)
	slog.Default().DebugContext(ctx, "redis.get_mtype", "key", key, "found", true, "mtype", val, "cost", time.Since(start))
	return val, true, nil
}

// SetJSON 将任意可序列化结构以 JSON 字符串写入 DB 0 指定键。
func (s *Store) SetJSON(ctx context.Context, key string, value any) error {
	token, ok := s.mainBreaker.Allow()
	if !ok {
		return ErrCircuitOpen
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	err = s.main.Set(rctx, key, string(raw), 0)
	if err != nil {
		s.recordMainFailure(ctx, token, err)
		return err
	}
	s.recordMainSuccess(ctx, token)
	if slog.Default().Enabled(ctx, slog.LevelDebug) {
		slog.Default().DebugContext(ctx, "redis.set_json", "key", key, "bytes", len(raw), "cost", time.Since(start))
	}
	return nil
}

// DelResponse 删除交易开始超时监控键（<macno>:response_<sysnum>）。
func (s *Store) DelResponse(ctx context.Context, macno string, sysnum uint64) error {
	token, ok := s.mainBreaker.Allow()
	if !ok {
		return ErrCircuitOpen
	}
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	key := fmt.Sprintf("%s:response_%d", macno, sysnum)
	deleted, err := s.main.Del(rctx, key)
	if err != nil {
		s.recordMainFailure(ctx, token, err)
		return err
	}
	s.recordMainSuccess(ctx, token)
	if slog.Default().Enabled(ctx, slog.LevelDebug) {
		slog.Default().DebugContext(ctx, "redis.del_response", "key", key, "deleted", deleted, "cost", time.Since(start))
	}
	return nil
}

// GetCallbackTarget 读取 <macno>:start 或 <macno>:stop 的动态回调目标。
// COMPAT: 对应 PHP redisreal.php:362-387 与 409-434；PHP 弱类型透传任意类型 sign，
// Go 经 decodeFlexString 兼容字符串与数值型 sign（null/空转 ""）。
// 布尔值也兼容 PHP 的 1/0。键缺失、值为空或 URL 为空时，返回 found=false 和 nil 错误。
func (s *Store) GetCallbackTarget(ctx context.Context, macno, suffix string) (CallbackTarget, bool, error) {
	token, ok := s.mainBreaker.Allow()
	if !ok {
		return CallbackTarget{}, false, ErrCircuitOpen
	}
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	key := macno + ":" + suffix
	raw, err := s.main.Get(rctx, key)
	if errors.Is(err, redis.Nil) {
		s.recordMainSuccess(ctx, token)
		slog.Default().DebugContext(ctx, "redis.get_callback", "key", key, "found", false, "cost", time.Since(start))
		return CallbackTarget{}, false, nil
	}
	if err != nil {
		s.recordMainFailure(ctx, token, err)
		return CallbackTarget{}, false, err
	}
	s.recordMainSuccess(ctx, token)
	if raw == "" {
		slog.Default().DebugContext(ctx, "redis.get_callback", "key", key, "found", false, "cost", time.Since(start))
		return CallbackTarget{}, false, nil
	}
	var rawTarget rawCallbackTarget
	if err := json.Unmarshal([]byte(raw), &rawTarget); err != nil {
		return CallbackTarget{}, false, fmt.Errorf("解析 %s:%s 缓存 JSON 失败: %w", macno, suffix, err)
	}
	if rawTarget.URL == "" {
		slog.Default().DebugContext(ctx, "redis.get_callback", "key", key, "found", false, "cost", time.Since(start))
		return CallbackTarget{}, false, nil
	}
	target := CallbackTarget{
		Attempt: rawTarget.Attempt,
		URL:     rawTarget.URL,
		Sign:    decodeFlexString(rawTarget.Sign),
	}
	slog.Default().DebugContext(ctx, "redis.get_callback", "key", key, "found", true, "url", target.URL, "cost", time.Since(start))
	return target, true, nil
}

// decodeFlexString 兼容 PHP 写入的字符串、数值或布尔型 sign 字段（与 PHP http_build_query 对齐：true->"1"，false->"0"）。
func decodeFlexString(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	switch trimmed {
	case "", "null":
		return ""
	case "true":
		return "1"
	case "false":
		return "0"
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	return trimmed
}

// GetDeviceStatus 从 DB 12 读取设备状态（带前缀 gdnjzncdxt_），区分缺键与故障。
// COMPAT: 对应 PHP gfun1.php:3-15（原版每次短连接 connect/close，Go 复用连接池）。
// 调用方已传入带前缀的键时会保留原键。返回值通常为 enable、disable 或 hidden。
func (s *Store) GetDeviceStatus(ctx context.Context, macno string) (string, bool, error) {
	key := macno
	if s.devicePrefix != "" && strings.HasPrefix(key, s.devicePrefix) {
		key = strings.TrimPrefix(key, s.devicePrefix)
	}
	fullKey := s.devicePrefix + key
	token, ok := s.deviceBreaker.Allow()
	if !ok {
		if cached, ok := s.statusShadow.Get(fullKey); ok {
			slog.Default().DebugContext(ctx, "redis.get_status_shadow", "key", fullKey, "status", cached)
			return cached, true, nil
		}
		return "", false, ErrCircuitOpen
	}
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	val, err := s.device.Get(rctx, fullKey)
	if errors.Is(err, redis.Nil) {
		s.recordDeviceSuccess(ctx, token)
		// 键已确认不存在，清除本地影子缓存，防止下次故障时旧状态（如 disable）复活。
		s.statusShadow.Delete(fullKey)
		slog.Default().DebugContext(ctx, "redis.get_status", "key", fullKey, "found", false, "cost", time.Since(start))
		return "", false, nil
	}
	if err != nil {
		s.recordDeviceFailure(ctx, token, err)
		if cached, ok := s.statusShadow.Get(fullKey); ok {
			slog.Default().DebugContext(ctx, "redis.get_status_shadow", "key", fullKey, "status", cached)
			return cached, true, nil
		}
		return "", false, err
	}
	s.recordDeviceSuccess(ctx, token)
	if val == "enable" || val == "disable" || val == "hidden" {
		s.statusShadow.Set(fullKey, val)
	} else {
		s.statusShadow.Delete(fullKey)
	}
	slog.Default().DebugContext(ctx, "redis.get_status", "key", fullKey, "found", true, "status", val, "cost", time.Since(start))
	return val, true, nil
}

// Geo2Store 复用主库连接，独立的定位键和操作时限由两端共享的存储层管理。
func (s *Store) Geo2Store() *geo2.Store {
	return s.main.Geo2Store()
}
