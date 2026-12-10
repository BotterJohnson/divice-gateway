// 本文件是 redisyun UDP 设备网关程序的启动入口。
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
	"gateway-szld/internal/redisyun/gateway"
	"gateway-szld/internal/redisyun/store"

	"github.com/redis/go-redis/v9"
)

// main 根据启动目录或环境变量定位配置文件，并将服务日志写到标准错误。
func main() {
	envFile := os.Getenv("REDISYUN_ENV_FILE")
	if envFile == "" {
		envFile = filepath.Join("internal", "redisyun", ".env")
	}

	cfg, err := gateway.LoadConfig(envFile)
	if err != nil {
		slog.Error("加载 redisyun 配置失败", "error", err)
		os.Exit(1)
	}

	logger, dailyLog := logutil.SetupLogger(cfg.LogDir, "redisyun", cfg.LogLevel, cfg.LogRetentionDays)
	if dailyLog != nil {
		defer dailyLog.Close()
	}
	slog.SetDefault(logger)
	redis.SetLogger(redisLogger{logger.With("component", "redis")})

	if err := run(cfg, logger); err != nil {
		logger.Error("redisyun 运行失败", "error", err)
		os.Exit(1)
	}
}

// run 管理两个 Redis 客户端的生命周期，并将退出信号交给网关处理。
func run(cfg gateway.Config, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 与原 PHP 服务保持一致：启动阶段不因 Redis 短暂故障阻断 UDP 7518 监听，仅做探活告警。
	mainRedis := redisclient.NewRedisUtilNoPing(cfg.MainRedis)
	defer mainRedis.Close()
	deviceRedis := redisclient.NewRedisUtilNoPing(cfg.DeviceRedis)
	defer deviceRedis.Close()

	// 双库探活共用 3 秒窗口，等待故障 Redis 的时间不会按库数累加。
	pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	mainErr := mainRedis.Ping(pingCtx)
	deviceErr := deviceRedis.Ping(pingCtx)
	cancel()

	if mainErr != nil {
		logger.Warn("启动探活主 Redis 失败，服务将继续降级运行", "addr", cfg.MainRedis.Addr, "db", cfg.MainRedis.DB, "error", mainErr)
	}
	if deviceErr != nil {
		logger.Warn("启动探活设备状态 Redis 失败，心跳将按默认状态降级应答", "addr", cfg.DeviceRedis.Addr, "db", cfg.DeviceRedis.DB, "error", deviceErr)
	}
	if mainErr == nil && deviceErr == nil {
		logger.Info("Redis 双库连接成功",
			"addr", cfg.MainRedis.Addr,
			"main_db", cfg.MainRedis.DB,
			"device_db", cfg.DeviceRedis.DB,
			"device_prefix", cfg.DevicePrefix,
		)
	}

	st := store.NewStore(mainRedis, deviceRedis, cfg.DevicePrefix, cfg.RedisTimeout)
	return gateway.Run(ctx, cfg, st, logger)
}

// redisLogger 将 go-redis 的日志接入服务的结构化日志。
type redisLogger struct{ *slog.Logger }

// Printf 转发 go-redis 日志，由 FromCaller 保留依赖中实际发出日志的位置。
func (l redisLogger) Printf(ctx context.Context, format string, args ...any) {
	logutil.FromCaller(ctx, l.Logger, slog.LevelWarn, fmt.Sprintf(format, args...))
}
