package store

import (
	"context"

	"github.com/redis/go-redis/v9"
)

// SubscribeOTAUpdate 限制订阅建立时间，返回后由升级任务读取通知并关闭订阅。
func (s *Store) SubscribeOTAUpdate(ctx context.Context, macno string) (*redis.PubSub, error) {
	rctx, cancel := s.withTimeout(ctx)
	defer cancel()
	return s.redis.SubscribeOTAUpdate(rctx, macno)
}
