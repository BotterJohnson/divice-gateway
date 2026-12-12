// 本文件保存与 PHP 服务兼容的终端绑定和反向索引。
package binding

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"gateway-szld/internal/logutil"
	"gateway-szld/internal/redisclient"

	"github.com/redis/go-redis/v9"
)

const redisTimeout = 3 * time.Second

// Store 负责终端绑定和路由索引的持久化。
type Store struct {
	redis *redisclient.RedisUtil
	logs  *logutil.Limiter
}

// NewStore 使用共享 Redis 客户端创建终端绑定服务。
func NewStore(redis *redisclient.RedisUtil, logs *logutil.Limiter) *Store {
	return &Store{redis: redis, logs: logs}
}

type terminalBinding struct {
	FD   uint64 `json:"fd"`
	Time int64  `json:"time"`
	UDID string `json:"udid"`
}

const bindingOwnership = `
local function is_owned(key, fd)
    local value = redis.pcall('GET', key)
    if type(value) ~= 'string' then
        return false
    end
    local ok, binding = pcall(cjson.decode, value)
    return ok and type(binding) == 'table' and tonumber(binding.fd) == tonumber(fd)
end
`

const bindTerminalScript = bindingOwnership + `
-- 只在同一终端更换连接时上报，定时续期不产生替换告警。
local previous = redis.pcall('GET', KEYS[2])
local old = redis.call('GET', KEYS[1])
redis.call('MSET', KEYS[2], ARGV[2], KEYS[1], KEYS[2])
if old and old ~= KEYS[1] and old ~= KEYS[2] and is_owned(old, ARGV[1]) then
    redis.call('DEL', old)
end
if type(previous) == 'string' then
    local ok, binding = pcall(cjson.decode, previous)
    if ok and type(binding) == 'table' and type(binding.fd) == 'number' and binding.fd ~= tonumber(ARGV[1]) then
        return binding.fd
    end
end
return 0
`

const releaseTerminalScript = bindingOwnership + `
local udid = redis.call('GET', KEYS[1])
if not udid then
    return ''
end
if udid ~= KEYS[1] and is_owned(udid, ARGV[1]) then
    redis.call('DEL', udid)
end
redis.call('DEL', KEYS[1])
return udid
`

func reverseKey(fd uint64) string {
	return "message_" + strconv.FormatUint(fd, 10)
}

// bindTerminal 同时写入正向绑定和反向索引，重绑时清理当前连接的旧索引。
func (s *Store) bindTerminal(ctx context.Context, fd uint64, udid string) error {
	binding, err := json.Marshal(terminalBinding{FD: fd, Time: time.Now().Unix(), UDID: udid})
	if err != nil {
		return err
	}
	result, err := s.redis.Eval(ctx, bindTerminalScript, []string{reverseKey(fd), udid}, fd, binding)
	if prev, ok := result.(int64); err == nil && ok && prev > 0 {
		s.logs.LimitedContext(ctx, slog.LevelWarn, "ws.binding_replaced", "udid", udid, "old_fd", prev, "fd", fd)
	}
	return err
}

// releaseTerminal 在 Redis 内核对连接归属，避免旧连接断开时误删新连接的绑定。
func (s *Store) releaseTerminal(ctx context.Context, fd uint64) (string, error) {
	result, err := s.redis.Eval(ctx, releaseTerminalScript, []string{reverseKey(fd)}, fd)
	if err != nil {
		return "", err
	}
	udid, _ := result.(string)
	return udid, nil
}

// Lookup 查找设备的连接编号。缺少记录时 found 为 false，无效记录的连接编号为零。
func (s *Store) Lookup(ctx context.Context, udid string) (fd uint64, found bool, err error) {
	start := time.Now()
	lookup, cancel := context.WithTimeout(ctx, redisTimeout)
	value, err := s.redis.Get(lookup, udid)
	cancel()
	if errors.Is(err, redis.Nil) {
		s.logs.DebugContext(ctx, "redis.route_lookup", "udid", udid, "found", false, "cost", time.Since(start))
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	fd = bindingFD(value)
	s.logs.DebugContext(ctx, "redis.route_lookup", "udid", udid, "found", true, "fd", fd, "cost", time.Since(start))
	return fd, true, nil
}

// bindingFD 接受 Redis 中保存的正整数 fd，也兼容旧记录里的十进制字符串。
func bindingFD(binding string) uint64 {
	var fields map[string]json.RawMessage
	if json.Unmarshal([]byte(binding), &fields) != nil {
		return 0
	} // 转换失败
	var fd uint64
	raw := fields["fd"] //拿到fd的原始字节数组
	if json.Unmarshal(raw, &fd) == nil {
		return fd
	}
	// str 尝试转uint若能转成功就返回fd，否则就是默认0
	var value string
	if json.Unmarshal(raw, &value) != nil {
		return 0
	}
	fd, err := strconv.ParseUint(strings.TrimSpace(value), 10, 64)
	if err != nil {
		return 0
	}
	return fd
}
