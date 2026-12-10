// 本文件是网关程序的启动入口。
// 本文件负责应用启动、Redis 连接与进程退出信号。
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"gateway-szld/internal/logutil"
	"gateway-szld/internal/message/gateway"
	"gateway-szld/internal/redisclient"

	"github.com/redis/go-redis/v9"
)

// main 检查 Redis 启动依赖，并在连接失败时返回非零退出码。
func main() {
	logger := newLogger()
	slog.SetDefault(logger)
	redis.SetLogger(redisLogger{logger.With("component", "redis")})
	if err := run(); err != nil {
		slog.Error("网关运行失败", "error", err)
		os.Exit(1)
	}
}

// run 读取项目配置，验证 Redis 连接并释放客户端。
// Redis 就绪后开始监听 WebSocket 和 UDP，收到退出信号时关闭服务。
func run() error {
	envFile := filepath.Join("internal", ".env")
	gatewayCfg, err := gateway.LoadConfig(envFile)
	if err != nil {
		return err
	}
	cfg, err := redisclient.LoadRedisConfig(envFile)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	connectCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	client, err := redisclient.NewRedisUtil(connectCtx, cfg)
	cancel()
	if err != nil {
		return err
	}
	defer client.Close()

	logger := slog.Default()
	logger.Info("Redis 连接成功", "addr", cfg.Addr, "db", cfg.DB)
	return gateway.Run(ctx, "0.0.0.0:9999", "0.0.0.0:19999", gatewayCfg, client, logger)
}

// 本文件配置应用日志，并将 Redis 驱动的日志接入统一输出。

// newLogger 为启动过程、网关和 gnet 创建统一的文本日志。
func newLogger() *slog.Logger {
	level := slog.LevelInfo
	value := os.Getenv("MESSAGE_LOG_LEVEL")
	if value != "" && level.UnmarshalText([]byte(value)) != nil {
		logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{AddSource: true}))
		logger.Warn("MESSAGE_LOG_LEVEL 无效，使用 INFO", "value", value)
		return logger
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level, AddSource: true}))
}

type redisLogger struct{ *slog.Logger }

// Printf 将 Redis 驱动的诊断消息交给同一个文本日志。
func (l redisLogger) Printf(ctx context.Context, format string, args ...any) {
	logutil.FromCaller(ctx, l.Logger, slog.LevelWarn, fmt.Sprintf(format, args...))
}
