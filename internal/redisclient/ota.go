package redisclient

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// otaUpdateChannel 将库号写入频道名，因为 Redis 发布订阅跨逻辑库广播。
func (r *RedisUtil) otaUpdateChannel(macno string) string {
	return fmt.Sprintf("szld:ota:ack:%d:%s", r.client.Options().DB, strings.ToUpper(macno))
}

// PublishOTAUpdate 只通知订阅方重新读取应答键，不广播设备数据。
func (r *RedisUtil) PublishOTAUpdate(ctx context.Context, macno string) error {
	return r.client.Publish(ctx, r.otaUpdateChannel(macno), "1").Err()
}

// SubscribeOTAUpdate 等到指定频道订阅成功才交给调用方，调用方在任务结束时关闭订阅。
func (r *RedisUtil) SubscribeOTAUpdate(ctx context.Context, macno string) (*redis.PubSub, error) {
	const timeout = 100 * time.Millisecond
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	channel := r.otaUpdateChannel(macno)
	sub := r.client.Subscribe(ctx)
	if err := sub.Subscribe(ctx, channel); err != nil {
		_ = sub.Close()
		return nil, err
	}
	// go-redis v9.24.1 的 Channel 独立读取，建连期限只约束首次订阅确认。
	reply, err := sub.ReceiveTimeout(ctx, timeout)
	if err != nil {
		_ = sub.Close()
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = sub.Close()
		return nil, err
	}
	ack, ok := reply.(*redis.Subscription)
	if !ok || ack.Kind != "subscribe" || ack.Channel != channel {
		_ = sub.Close()
		return nil, fmt.Errorf("OTA 订阅确认不匹配")
	}
	return sub, nil
}
