// 本文件是 swooleyun HTTP 控制面网关程序的启动入口。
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
	"gateway-szld/internal/redisclient"
	"gateway-szld/internal/swooleyun/gateway"
	"gateway-szld/internal/swooleyun/store"

	"github.com/redis/go-redis/v9"
)

func main() {
	envFile := os.Getenv("SWOOLEYUN_ENV_FILE")
	if envFile == "" {
		envFile = filepath.Join("internal", "swooleyun", ".env")
	}

	cfg, err := gateway.LoadConfig(envFile)
	if err != nil {
		slog.Error("加载 swooleyun 配置失败", "error", err)
		os.Exit(1)
	}

	logger, dailyLog := logutil.SetupLogger(cfg.LogDir, "swooleyun", cfg.LogLevel, cfg.LogRetentionDays)
	slog.SetDefault(logger)
	redis.SetLogger(redisLogger{logger.With("component", "redis")})

	runErr := run(cfg, logger)
	if runErr != nil {
		logger.Error("swooleyun 运行失败", "error", runErr)
	}
	if dailyLog != nil {
		_ = dailyLog.Close()
	}
	if runErr != nil {
		os.Exit(1)
	}
}

func run(cfg gateway.Config, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	redisUtil := redisclient.NewRedisUtilNoPing(cfg.Redis)
	defer redisUtil.Close()

	pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	if err := redisUtil.Ping(pingCtx); err != nil {
		logger.Warn("启动探活 Redis 失败，服务将继续启动", "addr", cfg.Redis.Addr, "db", cfg.Redis.DB, "error", err)
	} else {
		logger.Info("Redis 连接成功", "addr", cfg.Redis.Addr, "db", cfg.Redis.DB)
	}
	cancel()

	st := store.NewStore(redisUtil, cfg.RedisTimeout)
	return gateway.Run(ctx, cfg, st, logger)
}

type redisLogger struct{ *slog.Logger }

func (l redisLogger) Printf(ctx context.Context, format string, args ...any) {
	logutil.FromCaller(ctx, l.Logger, slog.LevelWarn, fmt.Sprintf(format, args...))
}
