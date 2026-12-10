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
	if err := run(); err != nil {
		slog.Error("网关运行失败", "error", err)
		os.Exit(1)
	}
}

// run 读取项目配置，验证 Redis 连接并释放客户端。
// Redis 就绪后开始监听 WebSocket 和 UDP，收到退出信号时关闭服务。
func run() error {
	envFile := os.Getenv("MESSAGE_ENV_FILE")
	if envFile == "" {
		envFile = filepath.Join("internal", "message", ".env")
	}
	gatewayCfg, err := gateway.LoadConfig(envFile)
	if err != nil {
		return err
	}

	logger, dailyLog := logutil.SetupLogger(gatewayCfg.LogDir, "message", gatewayCfg.LogLevel, gatewayCfg.LogRetentionDays)
	if dailyLog != nil {
		defer dailyLog.Close()
	}
	slog.SetDefault(logger)
	redis.SetLogger(redisLogger{logger.With("component", "redis")})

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

	logger.Info("Redis 连接成功", "addr", cfg.Addr, "db", cfg.DB)
	return gateway.Run(ctx, "0.0.0.0:9999", "0.0.0.0:19999", gatewayCfg, client, logger)
}

type redisLogger struct{ *slog.Logger }

// Printf 将 Redis 驱动的诊断消息交给同一个文本日志。
func (l redisLogger) Printf(ctx context.Context, format string, args ...any) {
	logutil.FromCaller(ctx, l.Logger, slog.LevelWarn, fmt.Sprintf(format, args...))
}
