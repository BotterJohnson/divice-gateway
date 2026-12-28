// 本文件封装消息服务的 Redis 连接和常用键操作。
package redisclient

import (
	"context"
	"fmt"
	"time"

	"gateway-szld/internal/geo2"

	"github.com/redis/go-redis/v9"
)

// T0 TODO: 对redis中的键名优化，查键起来也太混乱了。

// T1 TODO: 同链路下需要设置`SET :COM` → `SET _is_first_login` → `SET _mtype` ，那么其实是有3次redis rtt，
// 优化方向： 做pipline 优化，或者一条lua原子命令，【减少3次网络 为1次网络io，延迟感下降】

/*
这个工具是用来做redis 操作的工具类
*/
type RedisUtil struct {
	client *redis.Client
}

// NewRedisUtil 创建可并发复用的 Redis 客户端，并验证连接。
func NewRedisUtil(ctx context.Context, cfg RedisConfig) (*RedisUtil, error) {
	util := NewRedisUtilNoPing(cfg)
	if err := util.Ping(ctx); err != nil {
		_ = util.Close()
		return nil, fmt.Errorf("Redis PING %s 失败: %w", cfg.Addr, err)
	}
	return util, nil
}

// NewRedisUtilNoPing 创建可并发复用的 Redis 客户端，不在构造阶段执行 PING。
// 适用于允许在 Redis 短暂不可用时仍继续提供降级服务的进程。
func NewRedisUtilNoPing(cfg RedisConfig) *RedisUtil {
	opts := &redis.Options{
		Addr:                  cfg.Addr,
		Password:              cfg.Password,
		DB:                    cfg.DB,
		ContextTimeoutEnabled: true, // Redis 命令同时受调用方上下文的期限约束。
	}
	if cfg.PoolSize > 0 {
		opts.PoolSize = cfg.PoolSize
	}
	if cfg.MinIdleConns > 0 {
		opts.MinIdleConns = cfg.MinIdleConns
	}
	if cfg.DialTimeout > 0 {
		opts.DialTimeout = cfg.DialTimeout
	}
	if cfg.ReadTimeout > 0 {
		opts.ReadTimeout = cfg.ReadTimeout
	}
	if cfg.WriteTimeout > 0 {
		opts.WriteTimeout = cfg.WriteTimeout
	}
	return &RedisUtil{client: redis.NewClient(opts)}
}

// Ping 验证 Redis 连接可用性。
func (r *RedisUtil) Ping(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}

// Set 写入键值，expiration 为 0 时不设置过期时间。
func (r *RedisUtil) Set(ctx context.Context, key string, value any, expiration time.Duration) error {
	return r.client.Set(ctx, key, value, expiration).Err()
}

// Get 读取字符串值，键不存在时返回 redis.Nil。
func (r *RedisUtil) Get(ctx context.Context, key string) (string, error) {
	return r.client.Get(ctx, key).Result()
}

// HSet 写入哈希字段，支持一次传入多组 field/value。
func (r *RedisUtil) HSet(ctx context.Context, key string, values ...any) error {
	return r.client.HSet(ctx, key, values...).Err()
}

// HGet 读取哈希字段值，键或字段不存在时返回 redis.Nil。
func (r *RedisUtil) HGet(ctx context.Context, key, field string) (string, error) {
	return r.client.HGet(ctx, key, field).Result()
}

// Del 删除指定键并返回实际删除的键数量。
func (r *RedisUtil) Del(ctx context.Context, keys ...string) (int64, error) {
	return r.client.Del(ctx, keys...).Result()
}

// Exists 检查指定键是否存在。
func (r *RedisUtil) Exists(ctx context.Context, key string) (bool, error) {
	count, err := r.client.Exists(ctx, key).Result()
	return count > 0, err
}

// Expire 以毫秒为单位设置键的过期时间，键不存在时返回 false。
func (r *RedisUtil) Expire(ctx context.Context, key string, expiration time.Duration) (bool, error) {
	return r.client.PExpire(ctx, key, expiration).Result()
}

// Eval 在 Redis 内原子执行脚本并返回脚本结果。
func (r *RedisUtil) Eval(ctx context.Context, script string, keys []string, args ...any) (any, error) {
	return r.client.Eval(ctx, script, keys, args...).Result()
}

// Close 释放 Redis 客户端的连接池。
func (r *RedisUtil) Close() error {
	return r.client.Close()
}

// Geo2Store 复用本服务已配置的 Redis 连接池，连接仍由 RedisUtil 统一关闭。
func (r *RedisUtil) Geo2Store() *geo2.Store {
	return geo2.NewStore(r.client)
}
