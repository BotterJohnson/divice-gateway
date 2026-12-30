package redisclient

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// prescriptionAckChannel 将库号写入频道名，避免不同逻辑库之间串扰唤醒。
func (r *RedisUtil) prescriptionAckChannel() string {
	return fmt.Sprintf("szld:prescription:ack:%d", r.client.Options().DB)
}

// PublishPrescriptionReply 仅通知订阅方重新读取对应设备的 09CB 应答键，不广播业务数据。
func (r *RedisUtil) PublishPrescriptionReply(ctx context.Context, macno string) error {
	return r.client.Publish(ctx, r.prescriptionAckChannel(), strings.ToUpper(strings.TrimSpace(macno))).Err()
}

// SubscribePrescriptionReply 建立处方应答共享订阅，确认成功后再返回给调用方管理生命周期。
func (r *RedisUtil) SubscribePrescriptionReply(ctx context.Context) (*redis.PubSub, error) {
	const timeout = 100 * time.Millisecond
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	channel := r.prescriptionAckChannel()
	sub := r.client.Subscribe(ctx)
	if err := sub.Subscribe(ctx, channel); err != nil {
		_ = sub.Close()
		return nil, err
	}
	// go-redis 的 Channel 独立读取，建连期限只约束首次订阅确认。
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
		return nil, fmt.Errorf("处方应答订阅确认不匹配")
	}
	return sub, nil
}
