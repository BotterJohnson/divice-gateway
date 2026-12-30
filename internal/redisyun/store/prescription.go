package store

import (
	"context"
	"time"
)

// PublishPrescriptionReply 限制通知耗时，发布失败或超时不计入主库读写熔断，保留轮询兜底。
func (s *Store) PublishPrescriptionReply(ctx context.Context, macno string) error {
	ctx, cancel := context.WithTimeout(ctx, min(s.timeout, 50*time.Millisecond))
	defer cancel()
	return s.main.PublishPrescriptionReply(ctx, macno)
}
