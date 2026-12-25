package store

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"time"
)

const locationPrefix = "redisyun:geo:"

// 只有队首参与公共到期索引。index 反查设备并限制总积压量，即使内容过期也能推进队列。
// KEYS 为任务、成功标记、索引、设备队列、待投集合。ARGV 为事件号、机号、任务、到期时间、保留时间和容量。
const saveLocationScript = `
if redis.call('EXISTS',KEYS[2]) == 1 then return 0 end
if redis.call('HEXISTS',KEYS[3],ARGV[1]) == 1 or redis.call('EXISTS',KEYS[1]) == 1 then return 1 end
if redis.call('HLEN',KEYS[3]) >= tonumber(ARGV[6]) then return 3 end
redis.call('SET',KEYS[1],ARGV[3],'PX',ARGV[5])
redis.call('HSET',KEYS[3],ARGV[1],ARGV[2])
if redis.call('RPUSH',KEYS[4],ARGV[1]) == 1 then
    redis.call('ZADD',KEYS[5],ARGV[4],ARGV[1])
end
return 2
`

// KEYS 为任务、租约、成功标记、索引、待投集合、死信集合。ARGV 为事件号、租约、队列前缀、结局、时长、时间和死信内容。
// 仅有效租约持有者能出队。完成、死信、过期清理均原子推进队首，避免 A→B→A 的后一个 A 先投递。
const finishLocationScript = `
if redis.call('GET',KEYS[2]) ~= ARGV[2] then return 0 end
local mac = redis.call('HGET',KEYS[4],ARGV[1])
if mac then
    local list = ARGV[3] .. mac
    if redis.call('LINDEX',list,0) ~= ARGV[1] then return 0 end
    redis.call('LPOP',list)
    local nextID = redis.call('LINDEX',list,0)
    if nextID then redis.call('ZADD',KEYS[5],0,nextID) end
    redis.call('HDEL',KEYS[4],ARGV[1])
end
redis.call('DEL',KEYS[1],KEYS[2])
redis.call('ZREM',KEYS[5],ARGV[1])
if ARGV[4] == 'done' then
    redis.call('SET',KEYS[3],'1','PX',ARGV[5])
elseif ARGV[4] == 'dead' then
    redis.call('SET',KEYS[1],ARGV[7],'PX',ARGV[5])
    redis.call('ZREMRANGEBYSCORE',KEYS[6],'-inf',tonumber(ARGV[6])-tonumber(ARGV[5]))
    redis.call('ZADD',KEYS[6],ARGV[6],ARGV[1])
    redis.call('PEXPIRE',KEYS[6],ARGV[5])
end
return 1
`

// LocationQueue 复用主库连接和 Outbox 的投递逻辑，独立限制容量和并发，不挤占交易队列。
type LocationQueue struct{ store *Store }

// NewLocationQueue 独立统计熔断，定位队列失败不触发订单和在线状态的熔断。
func NewLocationQueue(s *Store) *LocationQueue {
	return &LocationQueue{store: &Store{main: s.main, timeout: s.timeout, metrics: s.metrics,
		mainBreaker: newCircuitBreaker(defaultFailureThreshold, defaultOpenDuration)}}
}

// SaveCallback 将定位事件排到该设备末尾，定位没有开机监控键。
func (q *LocationQueue) SaveCallback(ctx context.Context, rec CallbackRecord, monitorKey string, retention time.Duration, maxPending int) (CallbackSaveResult, error) {
	form, err := url.ParseQuery(rec.Body)
	mac := form.Get("macno")
	if err != nil || mac == "" || len(mac) > 16 || rec.EventID == "" || rec.Event != "location" || monitorKey != "" || retention <= 0 || maxPending <= 0 {
		return CallbackCreated, errors.New("定位事件或待投参数无效")
	}
	rec.CreatedAt = time.Now().UnixMilli()
	rec.NextAt = rec.CreatedAt
	data, err := json.Marshal(rec)
	if err != nil {
		return CallbackCreated, err
	}
	p, id := locationPrefix, rec.EventID
	// 首报和变更仍在 UDP 处理路径，单次新增 Redis 等待最多 100 ms。失败后由下一条有效心跳补报。
	writeCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	result, err := q.store.callbackEval(writeCtx, "geo.save", saveLocationScript, []string{
		p + "job:" + id, p + "done:" + id, p + "index", p + "queue:" + mac, p + "pending",
	}, id, mac, string(data), rec.NextAt, retention.Milliseconds(), maxPending)
	if err != nil {
		return CallbackCreated, err
	}
	switch asInt64(result) {
	case 0:
		return CallbackAlreadyDelivered, nil
	case 1:
		return CallbackAlreadyPending, nil
	case 2:
		return CallbackCreated, nil
	case 3:
		return CallbackQueueFull, nil
	default:
		return CallbackCreated, errors.New("定位入队结果无效")
	}
}

// ClaimCallbacks 只认领已到期的定位队首，交易和定位的键互不重叠。
func (q *LocationQueue) ClaimCallbacks(ctx context.Context, due time.Time, limit int, lease time.Duration, owner string) ([]CallbackRecord, error) {
	return q.store.claimFrom(ctx, due, limit, lease, owner, locationPrefix, q)
}

// finish 在确认出队后才允许网关更新内存缓存，旧租约的迟到应答不能确认新任务。
func (q *LocationQueue) finish(ctx context.Context, id, owner, action string, ttl time.Duration, now time.Time, data string) error {
	p := locationPrefix
	res, err := q.store.callbackEval(ctx, "geo."+action, finishLocationScript, []string{
		p + "job:" + id, p + "lease:" + id, p + "done:" + id, p + "index", p + "pending", p + "dead",
	}, id, owner, p+"queue:", action, ttl.Milliseconds(), now.UnixMilli(), data)
	if err != nil {
		return err
	}
	if asInt64(res) != 1 {
		return errors.New("定位任务租约或队首已变化")
	}
	return nil
}

// CompleteCallback 在 PHP 确认后原子出队并保留短期幂等标记。
func (q *LocationQueue) CompleteCallback(ctx context.Context, id, owner string, ttl time.Duration) error {
	return q.finish(ctx, id, owner, "done", ttl, time.Now(), "")
}

// RetryCallback 仅更新队首下次可投递时间，后续事件不能越过它。
func (q *LocationQueue) RetryCallback(ctx context.Context, rec CallbackRecord, nextAt time.Time, ttl time.Duration) error {
	rec.NextAt = nextAt.UnixMilli()
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	p, id := locationPrefix, rec.EventID
	_, err = q.store.callbackEval(ctx, "geo.retry", retryCallbackScript, []string{p + "job:" + id, p + "pending", p + "lease:" + id},
		id, string(data), rec.NextAt, ttl.Milliseconds(), rec.Lease)
	return err
}

// DeadLetterCallback 超过重试上限后保留有期限的死信供核查，放行下一次坐标变化。
func (q *LocationQueue) DeadLetterCallback(ctx context.Context, rec CallbackRecord, now time.Time, ttl time.Duration) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return q.finish(ctx, rec.EventID, rec.Lease, "dead", ttl, now, string(data))
}

// DropCallback 清掉过期或损坏的队首，防止阻塞后续有效上报。
func (q *LocationQueue) DropCallback(ctx context.Context, id, owner string) error {
	return q.finish(ctx, id, owner, "drop", 0, time.Now(), "")
}

// ReleaseCallback 关停时只释放当前持有的租约，未投递任务留给下次启动。
func (q *LocationQueue) ReleaseCallback(ctx context.Context, id, owner string) error {
	_, err := q.store.callbackEval(ctx, "geo.release", `if redis.call('GET',KEYS[1]) == ARGV[1] then return redis.call('DEL',KEYS[1]) end return 0`, []string{locationPrefix + "lease:" + id}, owner)
	return err
}
