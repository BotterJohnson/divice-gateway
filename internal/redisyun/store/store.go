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

	"gateway-szld/internal/redisclient"

	"github.com/redis/go-redis/v9"
)

// Store 封装主业务库（DB 0）和设备状态库（DB 12）的 Redis 读写。
// 设备登录标记与型号键沿用 PHP 的下划线命名，其他业务键用冒号，写入时保留既有的无 TTL 约定。
type Store struct {
	main         *redisclient.RedisUtil // 设备在线地址、型号、交易与指令结果所在的业务库。
	device       *redisclient.RedisUtil // 查询心跳应答状态的独立逻辑库。
	devicePrefix string                 // 状态库键前缀，后接机号。
	timeout      time.Duration          // 单次 Redis 操作可使用的时限。
}

// CallbackTarget 表示存储在 Redis 中的动态回调配置（<macno>:start / <macno>:stop）。
type CallbackTarget struct {
	URL  string // 异步交易回调地址。
	Sign string // 送给下游的签名字段，已转换为表单标量。
}

// rawCallbackTarget 保留 Redis 中的原始签名类型，便于按 PHP 表单规则转换。
type rawCallbackTarget struct {
	URL  string          `json:"url"`
	Sign json.RawMessage `json:"sign"`
}

// NewStore 创建 redisyun 的 Redis 存储封装。
func NewStore(mainRedis, deviceRedis *redisclient.RedisUtil, devicePrefix string, timeout time.Duration) *Store {
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	return &Store{
		main:         mainRedis,
		device:       deviceRedis,
		devicePrefix: devicePrefix,
		timeout:      timeout,
	}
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
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	key := macno + ":COM"
	err = s.main.Set(rctx, key, string(payload), 0)
	if err == nil && slog.Default().Enabled(ctx, slog.LevelDebug) {
		slog.Default().DebugContext(ctx, "redis.set_com", "key", key, "ip", ip, "port", port, "cost", time.Since(start))
	}
	return err
}

// SetFirstLogin 写入设备首次登录标记（<macno>_is_first_login = 1）。
func (s *Store) SetFirstLogin(ctx context.Context, macno string) error {
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	key := macno + "_is_first_login"
	err := s.main.Set(rctx, key, 1, 0)
	if err == nil && slog.Default().Enabled(ctx, slog.LevelDebug) {
		slog.Default().DebugContext(ctx, "redis.set_first_login", "key", key, "val", 1, "cost", time.Since(start))
	}
	return err
}

// SetMType 保存设备类型（<macno>_mtype）。
func (s *Store) SetMType(ctx context.Context, macno, mtype string) error {
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	key := macno + "_mtype"
	err := s.main.Set(rctx, key, mtype, 0)
	if err == nil && slog.Default().Enabled(ctx, slog.LevelDebug) {
		slog.Default().DebugContext(ctx, "redis.set_mtype", "key", key, "mtype", mtype, "cost", time.Since(start))
	}
	return err
}

// GetMType 读取设备类型（<macno>_mtype）；键不存在时返回 ("", false, nil)。
func (s *Store) GetMType(ctx context.Context, macno string) (string, bool, error) {
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	key := macno + "_mtype"
	val, err := s.main.Get(rctx, key)
	if errors.Is(err, redis.Nil) {
		slog.Default().DebugContext(ctx, "redis.get_mtype", "key", key, "found", false, "cost", time.Since(start))
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	slog.Default().DebugContext(ctx, "redis.get_mtype", "key", key, "found", true, "mtype", val, "cost", time.Since(start))
	return val, true, nil
}

// SetJSON 将任意可序列化结构以 JSON 字符串写入 DB 0 指定键。
func (s *Store) SetJSON(ctx context.Context, key string, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	err = s.main.Set(rctx, key, string(raw), 0)
	if err == nil && slog.Default().Enabled(ctx, slog.LevelDebug) {
		slog.Default().DebugContext(ctx, "redis.set_json", "key", key, "bytes", len(raw), "cost", time.Since(start))
	}
	return err
}

// DelResponse 删除交易开始超时监控键（<macno>:response_<sysnum>）。
func (s *Store) DelResponse(ctx context.Context, macno string, sysnum uint64) error {
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	key := fmt.Sprintf("%s:response_%d", macno, sysnum)
	deleted, err := s.main.Del(rctx, key)
	if err == nil && slog.Default().Enabled(ctx, slog.LevelDebug) {
		slog.Default().DebugContext(ctx, "redis.del_response", "key", key, "deleted", deleted, "cost", time.Since(start))
	}
	return err
}

// GetCallbackTarget 读取 <macno>:start 或 <macno>:stop 的动态回调目标。
// COMPAT: 对应 PHP redisreal.php:362-387 与 409-434；PHP 弱类型透传任意类型 sign，
// Go 经 decodeFlexString 兼容字符串与数值型 sign（null/空转 ""）。
// 布尔值也兼容 PHP 的 1/0。键缺失、值为空或 URL 为空时，返回 found=false 和 nil 错误。
func (s *Store) GetCallbackTarget(ctx context.Context, macno, suffix string) (CallbackTarget, bool, error) {
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	key := macno + ":" + suffix
	raw, err := s.main.Get(rctx, key)
	if errors.Is(err, redis.Nil) {
		slog.Default().DebugContext(ctx, "redis.get_callback", "key", key, "found", false, "cost", time.Since(start))
		return CallbackTarget{}, false, nil
	}
	if err != nil {
		return CallbackTarget{}, false, err
	}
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
		URL:  rawTarget.URL,
		Sign: decodeFlexString(rawTarget.Sign),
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
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	val, err := s.device.Get(rctx, fullKey)
	if errors.Is(err, redis.Nil) {
		slog.Default().DebugContext(ctx, "redis.get_status", "key", fullKey, "found", false, "cost", time.Since(start))
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	slog.Default().DebugContext(ctx, "redis.get_status", "key", fullKey, "found", true, "status", val, "cost", time.Since(start))
	return val, true, nil
}
