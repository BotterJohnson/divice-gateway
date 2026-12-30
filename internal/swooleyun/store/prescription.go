package store

import (
	"context"

	"github.com/redis/go-redis/v9"
)

// SubscribePrescriptionReply 限制订阅建立时间，返回后由共享订阅中心读取通知并管理关闭。
func (s *Store) SubscribePrescriptionReply(ctx context.Context) (*redis.PubSub, error) {
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	return s.redis.SubscribePrescriptionReply(rctx)
}
