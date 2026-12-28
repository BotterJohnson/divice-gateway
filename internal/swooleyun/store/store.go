// 本文件封装 swooleyun 对 Redis 主业务库（DB 0）的读写与原子领取操作。
// COMPAT: 键名、JSON 结构与无 TTL 写入习惯严格对齐原 PHP ShouhuojiCtl.php 及 Go redisyun/message。
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"time"

	"gateway-szld/internal/geo2"

	"gateway-szld/internal/redisclient"

	"github.com/redis/go-redis/v9"
)

// DeviceInfo 对应 Redis 中的 <macno>:COM JSON 结构。
type DeviceInfo struct {
	IP       string `json:"ip"`
	Port     int    `json:"port"`
	LastBeat int64  `json:"lastbeat"`
	// Raw 保留原始 JSON 对象，便于 start 接口原样回显给上游调用方。
	Raw map[string]any `json:"-"`
}

// JumpInfo 对应 Redis 中的 <macno>:jump JSON 结构（stop 时用于覆盖 sysnum/macnum）。
type JumpInfo struct {
	SysNum uint32
	MacNum uint32
	HasSys bool
	HasMac bool
}

// TerminalInfo 对应 message 网关写入 Redis 的 <udid> 绑定 JSON（含活跃时间戳）。
type TerminalInfo struct {
	FD   uint64 `json:"fd"`
	Time int64  `json:"time"`
	UDID string `json:"udid"`
}

// Store 封装 swooleyun 的 Redis 访问并统一附加单次操作超时。
type Store struct {
	redis   *redisclient.RedisUtil
	timeout time.Duration
}

// NewStore 创建 swooleyun Redis 存储实例。
func NewStore(redis *redisclient.RedisUtil, timeout time.Duration) *Store {
	if timeout <= 0 {
		timeout = 1500 * time.Millisecond
	}
	return &Store{
		redis:   redis,
		timeout: timeout,
	}
}

func (s *Store) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(ctx, s.timeout)
}

// GetDeviceInfo 读取 <macno>:COM，键不存在时返回 (nil, false, nil)。
func (s *Store) GetDeviceInfo(ctx context.Context, macno string) (*DeviceInfo, bool, error) {
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()

	rawStr, err := s.redis.Get(rctx, macno+":COM")
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}

	rawMap := make(map[string]any)
	if err := json.Unmarshal([]byte(rawStr), &rawMap); err != nil {
		return nil, false, fmt.Errorf("unmarshal %s:COM: %w", macno, err)
	}
	if len(rawMap) == 0 {
		return nil, false, nil
	}
	info := &DeviceInfo{
		IP:       flexString(rawMap["ip"]),
		Port:     int(flexInt64(rawMap["port"])),
		LastBeat: flexInt64(rawMap["lastbeat"]),
		Raw:      rawMap,
	}
	if info.IP == "" || info.Port <= 0 {
		return nil, false, nil
	}
	return info, true, nil
}

// GetJumpInfo 读取 <macno>:jump，键不存在或非合法 JSON 时返回 (nil, false, nil)。
func (s *Store) GetJumpInfo(ctx context.Context, macno string) (*JumpInfo, bool, error) {
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()

	rawStr, err := s.redis.Get(rctx, macno+":jump")
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	rawMap := make(map[string]any)
	if err := json.Unmarshal([]byte(rawStr), &rawMap); err != nil {
		return nil, false, nil
	}
	j := &JumpInfo{}
	if v, ok := rawMap["sysnum"]; ok && v != nil {
		j.SysNum = uint32(flexInt64(v))
		j.HasSys = true
	}
	if v, ok := rawMap["macnum"]; ok && v != nil {
		j.MacNum = uint32(flexInt64(v))
		j.HasMac = true
	}
	return j, true, nil
}

// GetTerminalInfo 读取 <udid> 终端绑定记录，键不存在时返回 (nil, false, nil)。
func (s *Store) GetTerminalInfo(ctx context.Context, udid string) (*TerminalInfo, bool, error) {
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()

	rawStr, err := s.redis.Get(rctx, udid)
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	rawMap := make(map[string]any)
	if err := json.Unmarshal([]byte(rawStr), &rawMap); err != nil {
		return nil, false, nil
	}
	return &TerminalInfo{
		FD:   uint64(flexInt64(rawMap["fd"])),
		Time: flexInt64(rawMap["time"]),
		UDID: flexString(rawMap["udid"]),
	}, true, nil
}

// SetJSON 将任意可序列化对象以 JSON 字符串写入指定键（沿用无 TTL 约定）。
func (s *Store) SetJSON(ctx context.Context, key string, val any) error {
	payload, err := json.Marshal(val)
	if err != nil {
		return err
	}
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	return s.redis.Set(rctx, key, string(payload), 0)
}

// SetString 写入字符串值到指定键。
func (s *Store) SetString(ctx context.Context, key, val string) error {
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	return s.redis.Set(rctx, key, val, 0)
}

// SetStartWatch 同时保存设备回调地址与流水监控记录，并返回监控记录的原始快照。
func (s *Store) SetStartWatch(ctx context.Context, macno, responseKey, notifyURL, token string, data map[string]any) (string, error) {
	// COMPAT: 同一订单可多次续开。只在网关内部保存本次下发标识，设备协议保持不变。
	callback, err := json.Marshal(map[string]string{"url": notifyURL, "_attempt": token})
	if err != nil {
		return "", err
	}
	snapshot := maps.Clone(data)
	// COMPAT: 唯一标识只写入 Redis，超时回调仍使用原始业务字段。
	snapshot["_watch_token"] = token
	payload, err := json.Marshal(snapshot)
	if err != nil {
		return "", err
	}

	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	_, err = s.redis.Eval(rctx, "return redis.call('MSET', KEYS[1], ARGV[1], KEYS[2], ARGV[2])",
		[]string{macno + ":start", responseKey}, string(callback), string(payload))
	return string(payload), err
}

// GetJSON 读取指定键并反序列化为 map[string]any，键不存在时返回 (nil, false, nil)。
func (s *Store) GetJSON(ctx context.Context, key string) (map[string]any, bool, error) {
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()

	rawStr, err := s.redis.Get(rctx, key)
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	out := make(map[string]any)
	if err := json.Unmarshal([]byte(rawStr), &out); err != nil {
		return nil, false, nil
	}
	return out, true, nil
}

// Delete 删除一个或多个 Redis 键。
func (s *Store) Delete(ctx context.Context, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	_, err := s.redis.Del(rctx, keys...)
	return err
}

// GetRaw 读取指定键的原始字符串，键不存在时返回 ("", false, nil)。
func (s *Store) GetRaw(ctx context.Context, key string) (string, bool, error) {
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()

	rawStr, err := s.redis.Get(rctx, key)
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return rawStr, true, nil
}

// compareAndDelScript 仅当键值与读取到的快照完全一致时删除，防止误删并发写入的新应答。
const compareAndDelScript = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
`

// DeleteIfEqual 原子比较键值并在相等时删除。
func (s *Store) DeleteIfEqual(ctx context.Context, key, expected string) error {
	_, err := s.CompareAndDelete(ctx, key, expected)
	return err
}

// CompareAndDelete 报告是否原子删除了值与快照匹配的记录。
func (s *Store) CompareAndDelete(ctx context.Context, key, expected string) (bool, error) {
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()

	res, err := s.redis.Eval(rctx, compareAndDelScript, []string{key}, expected)
	return res == int64(1), err
}

// FlexInt64 从 Redis JSON 解码出的任意标量（float64/int/string）安全提取 int64。
func FlexInt64(v any) int64 {
	n, _ := FlexInt64OK(v)
	return n
}

// FlexInt64OK 解析任意标量为 int64，并明确区分缺失/非法值与合法的 0。
func FlexInt64OK(v any) (int64, bool) {
	switch x := v.(type) {
	case float64:
		return int64(x), true
	case int64:
		return x, true
	case int:
		return int64(x), true
	case uint32:
		return int64(x), true
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		return n, err == nil
	case json.Number:
		n, err := x.Int64()
		return n, err == nil
	default:
		return 0, false
	}
}

func flexInt64(v any) int64 {
	switch x := v.(type) {
	case float64:
		return int64(x)
	case int64:
		return x
	case int:
		return int64(x)
	case uint32:
		return int64(x)
	case string:
		n, _ := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		return n
	case json.Number:
		n, _ := x.Int64()
		return n
	default:
		return 0
	}
}

func flexString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case float64:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	default:
		if v == nil {
			return ""
		}
		return fmt.Sprint(v)
	}
}

// Geo2Store 为下发端提供与收包端一致的心跳、请求登记和撤销操作。
func (s *Store) Geo2Store() *geo2.Store {
	return s.redis.Geo2Store()
}

// Geo2Upgrading 只读 OTA 分块下发状态，定位不能抢占或释放升级席位。
func (s *Store) Geo2Upgrading(ctx context.Context, mac string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	return s.redis.Exists(ctx, mac+":upgrade")
}
