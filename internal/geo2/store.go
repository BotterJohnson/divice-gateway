// Package geo2 管理两个网关共享的定位端点与请求。
package geo2

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

const prefix = "redisyun:geo2:"
const operationTimeout = 200 * time.Millisecond

type Store struct{ client redis.UniversalClient }

// NewStore 复用网关连接。
func NewStore(client redis.UniversalClient) *Store { return &Store{client} }

type Endpoint struct {
	IP                string
	Port              int
	Hardware, Version string
	ReceivedUS        int64
	AddrType          byte
}

type waiting struct {
	ID   string `json:"id"`
	IP   string `json:"ip"`
	Port int    `json:"port"`
	End  int64  `json:"end"`
}

// SaveHeartbeat 保存一分钟在线快照。
func (s *Store) SaveHeartbeat(ctx context.Context, mac string, ep Endpoint) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	b, _ := json.Marshal(ep)
	return s.client.Set(ctx, prefix+"hb:"+mac, b, time.Minute).Err()
}

// Endpoint 读取设备最近的心跳。
func (s *Store) Endpoint(ctx context.Context, mac string) (ep Endpoint, err error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	b, err := s.client.Get(ctx, prefix+"hb:"+mac).Bytes()
	if err == nil {
		err = json.Unmarshal(b, &ep)
	}
	return ep, err
}

// Reserve 按请求号去重，单台设备每分钟只下发一次。
func (s *Store) Reserve(ctx context.Context, mac, id string, ep Endpoint, now, expires int64) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	key := prefix + "req:" + id
	ok, err := s.client.SetNX(ctx, key, mac, 24*time.Hour).Result()
	if err != nil {
		return "", err
	}
	if !ok {
		owner, err := s.client.Get(ctx, key).Result()
		if owner == mac {
			return "duplicate", err
		}
		return "conflict", err
	}
	ok, err = s.client.SetNX(ctx, prefix+"cd:"+mac, id, time.Minute).Result()
	if err != nil {
		return "", err
	}
	if !ok {
		return "busy", s.client.Del(ctx, key).Err()
	}
	end := min(now+15_000_000, expires)
	b, _ := json.Marshal(waiting{id, ep.IP, ep.Port, end})
	ttl := max(time.Second, time.Duration(end-now)*time.Microsecond)
	if err = s.client.Set(ctx, prefix+"wait:"+mac, b, ttl).Err(); err != nil {
		return "", errors.Join(err, s.Cancel(context.WithoutCancel(ctx), mac, id))
	}
	return "accepted", nil
}

// Cancel 在中继发送失败时释放本次登记。
func (s *Store) Cancel(ctx context.Context, mac, id string) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	return s.client.Del(ctx, prefix+"wait:"+mac, prefix+"cd:"+mac, prefix+"req:"+id).Err()
}

// ClaimReply 端点和窗口匹配后，仅删除成功的一方可投递。
func (s *Store) ClaimReply(ctx context.Context, mac, ip string, port int, receivedUS int64) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	key := prefix + "wait:" + mac
	b, err := s.client.Get(ctx, key).Bytes()
	if err == redis.Nil {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	var w waiting
	if err = json.Unmarshal(b, &w); err != nil || w.IP != ip || w.Port != port || receivedUS > w.End {
		return "", err
	}
	n, err := s.client.Del(ctx, key).Result()
	if n != 1 {
		return "", err
	}
	return w.ID, err
}
