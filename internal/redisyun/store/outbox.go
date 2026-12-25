// 本文件实现交易回调的 DB0 待投队列：原子持久化、带租约的到期认领、完成去重与死信。
// 队列使用 ZSET 记录到期时间、字符串保存投递内容、独立键保存租约与去重标记。
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
)

// ErrCallbackRecordInvalid 表示待投记录内容缺失或无法解析，需要清理孤立索引。
var ErrCallbackRecordInvalid = errors.New("待投回调记录无效")

const (
	// 待投队列的键前缀，便于用 ZCARD / ZRANGE 直接观测积压与死信。
	callbackKeyPrefix  = "redisyun:cb:"
	callbackPendingKey = callbackKeyPrefix + "pending"
	callbackDeadKey    = callbackKeyPrefix + "dead"
)

// DefaultCallbackRetention 是待投记录和死信记录在 Redis 中的默认保留时长。
const DefaultCallbackRetention = 7 * 24 * time.Hour

// DefaultCallbackDedupeTTL 是成功投递后去重标记的默认保留时长。
const DefaultCallbackDedupeTTL = 24 * time.Hour

// Lua 脚本把到期索引、投递内容与租约放进同一原子操作，避免进程崩溃后出现半条记录。
const (
	// saveCallbackScript 写入一条待投记录，并在同一脚本内删除开机监控键。
	// KEYS: 1 记录、2 待投 ZSET、3 去重标记、4 死信 ZSET、5 监控键（空字符串表示无）。
	// ARGV: 1 事件 ID、2 记录 JSON、3 到期毫秒时间戳、4 保留毫秒数、5 待投数量上限。
	// 返回 0 已投递、1 已在排队、2 新写入、3 队列已满。
	saveCallbackScript = `
if redis.call('EXISTS', KEYS[3]) == 1 then
    if KEYS[5] ~= '' then redis.call('DEL', KEYS[5]) end
    return 0
end
if redis.call('ZSCORE', KEYS[2], ARGV[1]) and redis.call('EXISTS', KEYS[1]) == 1 then
    if KEYS[5] ~= '' then redis.call('DEL', KEYS[5]) end
    return 1
end
if redis.call('ZCARD', KEYS[2]) >= tonumber(ARGV[5]) then
    return 3
end
redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[4])
redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
redis.call('ZREM', KEYS[4], ARGV[1])
if KEYS[5] ~= '' then
    redis.call('DEL', KEYS[5])
end
return 2
`

	// claimCallbacksScript 返回已成功取得租约的到期事件 ID。
	// KEYS: 1 待投 ZSET。ARGV: 1 当前毫秒、2 数量上限、3 租约毫秒、4 租约键前缀、5 持有者。
	claimCallbacksScript = `
-- 跳过前排在途请求，避免慢目标占用所有可见名额。
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]) + 64)
local claimed = {}
for i = 1, #ids do
    if redis.call('SET', ARGV[4] .. ids[i], ARGV[5], 'NX', 'PX', ARGV[3]) then
        claimed[#claimed + 1] = ids[i]
        if #claimed >= tonumber(ARGV[2]) then break end
    end
end
return claimed
`

	// completeCallbackScript 删除已投递记录并保留去重标记。
	// KEYS: 1 记录、2 待投 ZSET、3 去重标记、4 租约。ARGV: 1 事件 ID、2 去重标记毫秒。
	completeCallbackScript = `
if (redis.call('GET', KEYS[4]) or '') ~= ARGV[#ARGV] then return 0 end
redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('SET', KEYS[3], '1', 'PX', ARGV[2])
redis.call('DEL', KEYS[4])
return 1
`

	// retryCallbackScript 覆盖记录内容并安排下次投递时间，同时释放租约。
	// KEYS: 1 记录、2 待投 ZSET、3 租约。ARGV: 1 事件 ID、2 记录 JSON、3 下次毫秒、4 保留毫秒。
	retryCallbackScript = `
if (redis.call('GET', KEYS[3]) or '') ~= ARGV[#ARGV] then return 0 end
redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[4])
redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
redis.call('DEL', KEYS[3])
return 1
`

	// deadCallbackScript 把记录移出待投队列并放入死信 ZSET。
	// KEYS: 1 记录、2 待投 ZSET、3 死信 ZSET、4 租约。ARGV: 1 事件 ID、2 记录 JSON、3 当前毫秒、4 保留毫秒。
	deadCallbackScript = `
if (redis.call('GET', KEYS[4]) or '') ~= ARGV[#ARGV] then return 0 end
redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[4])
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('ZADD', KEYS[3], ARGV[3], ARGV[1])
redis.call('DEL', KEYS[4])
return 1
`

	// dropCallbackScript 清理内容已丢失或无法解析的孤立索引。
	// KEYS: 1 记录、2 待投 ZSET、3 租约。ARGV: 1 事件 ID。
	dropCallbackScript = `
if (redis.call('GET', KEYS[3]) or '') ~= ARGV[#ARGV] then return 0 end
redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('DEL', KEYS[3])
return 1
`
)

// CallbackRecord 是一条已经持久化、等待 HTTP 投递的交易回调。
// 时间为毫秒时间戳，便于直接与 ZSET 分值比较。
type CallbackRecord struct {
	Lease     string `json:"-"`                    // 仅供本轮认领回写，防止旧请求覆盖新租约。
	EventID   string `json:"event_id"`             // 稳定事件 ID，同一设备报文重复到达时保持不变。
	Event     string `json:"event"`                // 业务事件名，如 start、stop、09C1_stop。
	URL       string `json:"url"`                  // 原始回调地址，投递前仍会应用回调改写配置。
	Body      string `json:"body"`                 // 已编码的表单请求体。
	TraceID   string `json:"trace_id,omitempty"`   // 源 UDP 请求的 trace_id。
	CreatedAt int64  `json:"created_at"`           // 首次写入时间。
	Attempts  int    `json:"attempts"`             // 已失败的投递次数。
	NextAt    int64  `json:"next_at"`              // 下次可投递时间。
	LastError string `json:"last_error,omitempty"` // 最近一次失败原因，便于运维排查。
}

// CallbackSaveResult 表示一次待投记录的写入结果。
type CallbackSaveResult int

const (
	// CallbackCreated 表示新记录已写入待投队列。
	CallbackCreated CallbackSaveResult = iota
	// CallbackAlreadyPending 表示同一事件已在排队，本次未重复写入。
	CallbackAlreadyPending
	// CallbackAlreadyDelivered 表示同一事件在去重窗口内已投递完成。
	CallbackAlreadyDelivered
	// CallbackQueueFull 表示待投数量已达到上限，调用方需保留开机监控或改用兜底路径。
	CallbackQueueFull
)

func callbackJobKey(eventID string) string {
	return callbackKeyPrefix + "job:" + eventID
}

func callbackDoneKey(eventID string) string {
	return callbackKeyPrefix + "done:" + eventID
}

func callbackLeaseKey(eventID string) string {
	return callbackKeyPrefix + "lease:" + eventID
}

// SaveCallback 在 DB0 原子写入一条待投记录。
// monitorKey 非空时，同一脚本在记录落库后删除开机监控键；脚本失败或队列已满时监控键保持不变。
// maxPending 是待投队列的数量上限，防止下游长时间不可用时无限占用 Redis 内存。
func (s *Store) SaveCallback(ctx context.Context, rec CallbackRecord, monitorKey string, retention time.Duration, maxPending int) (CallbackSaveResult, error) {
	if rec.EventID == "" {
		return CallbackCreated, errors.New("待投回调缺少事件 ID")
	}
	if retention <= 0 {
		retention = DefaultCallbackRetention
	}
	if maxPending <= 0 {
		maxPending = 100000
	}
	now := time.Now().UnixMilli()
	if rec.CreatedAt == 0 {
		rec.CreatedAt = now
	}
	if rec.NextAt == 0 {
		rec.NextAt = now
	}
	payload, err := json.Marshal(rec)
	if err != nil {
		return CallbackCreated, fmt.Errorf("编码待投回调失败: %w", err)
	}

	res, err := s.callbackEval(ctx, "save", saveCallbackScript, []string{
		callbackJobKey(rec.EventID),
		callbackPendingKey,
		callbackDoneKey(rec.EventID),
		callbackDeadKey,
		monitorKey,
	}, rec.EventID, string(payload), rec.NextAt, retention.Milliseconds(), maxPending)
	if err != nil {
		return CallbackCreated, err
	}
	switch asInt64(res) {
	case 0:
		return CallbackAlreadyDelivered, nil
	case 1:
		return CallbackAlreadyPending, nil
	case 3:
		return CallbackQueueFull, nil
	default:
		return CallbackCreated, nil
	}
}

// ClaimCallbacks 认领最多 limit 条到期记录，并为每条获取租约。
// 租约在进程异常退出后自动过期，其他实例或重启后的进程可再次认领。
func (s *Store) ClaimCallbacks(ctx context.Context, due time.Time, limit int, leaseTTL time.Duration, owner string) ([]CallbackRecord, error) {
	return s.claimFrom(ctx, due, limit, leaseTTL, owner, callbackKeyPrefix, s)
}

// leaseManager 负责清理指定队列的失效记录或释放租约，定位队列还需要推进同设备的下一条。
type leaseManager interface {
	DropCallback(context.Context, string, string) error
	ReleaseCallback(context.Context, string, string) error
}

// claimFrom 复用租约和容错逻辑，交易与定位各自只认领本队列的记录。
func (s *Store) claimFrom(ctx context.Context, due time.Time, limit int, leaseTTL time.Duration, owner, prefix string, queue leaseManager) ([]CallbackRecord, error) {
	if limit <= 0 {
		return nil, nil
	}
	if leaseTTL <= 0 {
		leaseTTL = 30 * time.Second
	}

	res, err := s.callbackEval(ctx, "claim", claimCallbacksScript, []string{prefix + "pending"},
		due.UnixMilli(), limit, leaseTTL.Milliseconds(), prefix+"lease:", owner)
	if err != nil {
		return nil, err
	}
	ids := toStringSlice(res)
	records := make([]CallbackRecord, 0, len(ids))
	var firstErr error
	for _, id := range ids {
		rec, err := s.loadCallbackAt(ctx, prefix, id)
		if err != nil {
			if errors.Is(err, ErrCallbackRecordInvalid) || errors.Is(err, redis.Nil) {
				// 内容缺失或损坏时清理孤立索引，避免它一直占据到期队列。
				_ = queue.DropCallback(context.WithoutCancel(ctx), id, owner)
			} else {
				// Redis 瞬时故障不能当作内容缺失，释放租约后留待下次认领。
				_ = queue.ReleaseCallback(context.WithoutCancel(ctx), id, owner)
			}
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		rec.Lease = owner
		records = append(records, rec)
	}
	return records, firstErr
}

// CompleteCallback 删除已成功投递的记录、保留去重标记并释放租约。
func (s *Store) CompleteCallback(ctx context.Context, eventID, owner string, dedupeTTL time.Duration) error {
	if dedupeTTL <= 0 {
		dedupeTTL = DefaultCallbackDedupeTTL
	}
	_, err := s.callbackEval(ctx, "complete", completeCallbackScript, []string{
		callbackJobKey(eventID),
		callbackPendingKey,
		callbackDoneKey(eventID),
		callbackLeaseKey(eventID),
	}, eventID, dedupeTTL.Milliseconds(), owner)
	return err
}

// RetryCallback 更新失败次数与下次投递时间，并立即释放租约。
func (s *Store) RetryCallback(ctx context.Context, rec CallbackRecord, nextAt time.Time, retention time.Duration) error {
	if retention <= 0 {
		retention = DefaultCallbackRetention
	}
	rec.NextAt = nextAt.UnixMilli()
	payload, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("编码重试回调失败: %w", err)
	}
	_, err = s.callbackEval(ctx, "retry", retryCallbackScript, []string{
		callbackJobKey(rec.EventID),
		callbackPendingKey,
		callbackLeaseKey(rec.EventID),
	}, rec.EventID, string(payload), rec.NextAt, retention.Milliseconds(), rec.Lease)
	return err
}

// DeadLetterCallback 把超过最大尝试次数的记录移入死信 ZSET，供人工排查或补投。
func (s *Store) DeadLetterCallback(ctx context.Context, rec CallbackRecord, now time.Time, retention time.Duration) error {
	if retention <= 0 {
		retention = DefaultCallbackRetention
	}
	payload, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("编码死信回调失败: %w", err)
	}
	_, err = s.callbackEval(ctx, "dead", deadCallbackScript, []string{
		callbackJobKey(rec.EventID),
		callbackPendingKey,
		callbackDeadKey,
		callbackLeaseKey(rec.EventID),
	}, rec.EventID, string(payload), now.UnixMilli(), retention.Milliseconds(), rec.Lease)
	return err
}

// ReleaseCallback 仅释放租约，记录仍留在待投队列，交由下次认领或启动恢复重试。
func (s *Store) ReleaseCallback(ctx context.Context, eventID, owner string) error {
	_, err := s.callbackEval(ctx, "release", `if redis.call('GET',KEYS[1]) == ARGV[1] then return redis.call('DEL',KEYS[1]) end return 0`, []string{callbackLeaseKey(eventID)}, owner)
	return err
}

// DropCallback 删除无法继续投递的孤立记录，避免它反复出现在认领结果中。
func (s *Store) DropCallback(ctx context.Context, eventID, owner string) error {
	_, err := s.callbackEval(ctx, "drop", dropCallbackScript, []string{
		callbackJobKey(eventID),
		callbackPendingKey,
		callbackLeaseKey(eventID),
	}, eventID, owner)
	return err
}

// loadCallback 读取单条待投记录；记录键已过期时返回 redis.Nil，内容损坏时返回 ErrCallbackRecordInvalid。
func (s *Store) loadCallback(ctx context.Context, eventID string) (CallbackRecord, error) {
	return s.loadCallbackAt(ctx, callbackKeyPrefix, eventID)
}

// loadCallbackAt 按队列前缀读取内容，核对事件号，避免损坏的记录误删另一条任务。
func (s *Store) loadCallbackAt(ctx context.Context, prefix, eventID string) (CallbackRecord, error) {
	token, ok := s.mainBreaker.Allow()
	if !ok {
		return CallbackRecord{}, ErrCircuitOpen
	}
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	raw, err := s.main.Get(rctx, prefix+"job:"+eventID)
	if err != nil {
		s.recordMainFailure(ctx, token, err)
		return CallbackRecord{}, err
	}
	s.recordMainSuccess(ctx, token)

	var rec CallbackRecord
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return CallbackRecord{}, fmt.Errorf("%w: 解析 %s 失败: %v", ErrCallbackRecordInvalid, eventID, err)
	}
	if rec.EventID == "" || rec.EventID != eventID || rec.URL == "" {
		return CallbackRecord{}, fmt.Errorf("%w: %s 缺少事件 ID 或地址", ErrCallbackRecordInvalid, eventID)
	}
	return rec, nil
}

// callbackEval 执行一次待投队列脚本，统一使用主库熔断器与操作超时。
func (s *Store) callbackEval(ctx context.Context, action, script string, keys []string, args ...any) (any, error) {
	token, ok := s.mainBreaker.Allow()
	if !ok {
		return nil, ErrCircuitOpen
	}
	start := time.Now()
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	res, err := s.main.Eval(rctx, script, keys, args...)
	if err != nil {
		s.recordMainFailure(ctx, token, err)
		return nil, err
	}
	s.recordMainSuccess(ctx, token)
	if slog.Default().Enabled(ctx, slog.LevelDebug) {
		slog.Default().DebugContext(ctx, "redis.callback_queue", "action", action, "cost", time.Since(start))
	}
	return res, nil
}

// asInt64 把 Lua 返回的数字转换为 int64，其他类型返回 -1。
func asInt64(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	default:
		return -1
	}
}

// toStringSlice 把 Lua 返回的数组转换为字符串切片，兼容 go-redis 的不同解码结果。
func toStringSlice(v any) []string {
	switch list := v.(type) {
	case []string:
		return list
	case []any:
		out := make([]string, 0, len(list))
		for _, item := range list {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}
