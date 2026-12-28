package store

import (
	"context"
	"time"
)

// PublishOTAUpdate 限制通知耗时，发布权限或网络异常不计入主库读写熔断，保留轮询兜底。
func (s *Store) PublishOTAUpdate(ctx context.Context, macno string) error {
	ctx, cancel := context.WithTimeout(ctx, min(s.timeout, 50*time.Millisecond))
	defer cancel()
	return s.main.PublishOTAUpdate(ctx, macno)
}
