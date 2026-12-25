package location

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"hash/maphash"
	"net/url"
	"strconv"
	"sync"
	"time"

	"gateway-szld/internal/logutil"
	"gateway-szld/internal/redisyun/callback"
)

const (
	maxEntries = 100_000
	shardCount = 16
	idleTTL    = 48 * time.Hour
	// 正常以回执清除待投状态。Redis 记录意外丢失或由其他实例投递时，允许心跳重新核对。
	pendingTTL = time.Hour
)

var shardSeed = maphash.MakeSeed()

// entry 仅保留最新坐标。pending 非空代表等待业务确认，用事件号区分 A→B→A 中的两个 A。
type entry struct {
	point   Point
	stamp   int64
	pending [16]byte
}

type shard struct {
	mu        sync.Mutex
	entries   map[[16]byte]entry
	nextSweep int64
}

// Tracker 由同一个 UDP 实例的各类设备报文共享，零值即可用。
type Tracker struct {
	shards [shardCount]shard
}

// bucket 按完整机号分片，不把前导零不同的长、短地址转换成相同的数字。
func (t *Tracker) bucket(mac string) (*shard, [16]byte) {
	var key [16]byte
	copy(key[:], mac)
	return &t.shards[maphash.String(shardSeed, mac)%shardCount], key
}

// reserve 在分片锁内只比较和预占，网络请求和表单编码均在锁外。
// 同一设备的报文由 UDP 调度器串行处理，因此重试期间仍按最近一次收到的坐标判断折返。
func (s *shard) reserve(key [16]byte, p Point, us int64) (entry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = make(map[[16]byte]entry)
	}
	if us >= s.nextSweep {
		for k, v := range s.entries {
			if us-v.stamp >= idleTTL.Microseconds() {
				delete(s.entries, k)
			}
		}
		s.nextSweep = us + (10 * time.Minute).Microseconds()
	}
	prev, hit := s.entries[key]
	if hit && prev.point == p {
		age := us - prev.stamp
		if prev.pending == [16]byte{} && age < idleTTL.Microseconds() {
			prev.stamp = max(prev.stamp, us)
			s.entries[key] = prev
			return entry{}, false
		}
		if age < pendingTTL.Microseconds() {
			return entry{}, false
		}
	}
	if !hit && len(s.entries) >= maxEntries/shardCount {
		// 满载时淘汰一条，额外的冷启动上报仍由 PHP 幂等判定。
		for k := range s.entries {
			delete(s.entries, k)
			break
		}
	}
	next := entry{point: p, stamp: max(us, prev.stamp+1)}
	rand.Read(next.pending[:])
	s.entries[key] = next
	return next, true
}

// Observe 只为首次或变化的有效点写待投队列，保留原有心跳和手动定位的返回路径。
func (t *Tracker) Observe(ctx context.Context, mac, source string, p Point, at time.Time, publish func(context.Context, callback.TransactionEvent) error) error {
	if p == (Point{}) || len(mac) == 0 || len(mac) > 16 {
		return nil
	}
	s, key := t.bucket(mac)
	next, send := s.reserve(key, p, at.UnixMicro())
	if !send {
		return nil
	}
	body := url.Values{
		"macno": {mac}, "source": {source}, "received_us": {strconv.FormatInt(next.stamp, 10)},
		"lng_e6": {strconv.FormatInt(int64(p.Lng), 10)}, "lat_e6": {strconv.FormatInt(int64(p.Lat), 10)},
	}.Encode()
	event := callback.TransactionEvent{
		EventID: hex.EncodeToString(next.pending[:]), Event: "location", URL: "/api/device_location/report",
		Body: body, TraceID: logutil.TraceIDFromContext(ctx),
	}
	err := publish(ctx, event)
	if err != nil {
		t.Settle(body, event.EventID, false)
	}
	return err
}

// Settle 按事件号核销最新一次提交。写失败、死信或迟到的坐标都不能作为已确认位置。
func (t *Tracker) Settle(body, eventID string, accepted bool) {
	values, err := url.ParseQuery(body)
	if err != nil {
		return
	}
	id, err := hex.DecodeString(eventID)
	if err != nil || len(id) != 16 {
		return
	}
	s, key := t.bucket(values.Get("macno"))
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.entries[key]
	if !ok || v.pending != [16]byte(id) {
		return
	}
	if !accepted {
		delete(s.entries, key)
		return
	}
	v.pending = [16]byte{}
	s.entries[key] = v
}
