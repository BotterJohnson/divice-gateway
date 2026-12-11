// 本文件负责组装 redisyun 的存储、异步回调、业务处理器与 UDP 服务并管理其生命周期。
package gateway

import (
	"context"
	"log/slog"

	"gateway-szld/internal/logutil"
	"gateway-szld/internal/redisyun/callback"
	"gateway-szld/internal/redisyun/handler"
	"gateway-szld/internal/redisyun/metrics"
	"gateway-szld/internal/redisyun/store"
	"gateway-szld/internal/redisyun/udp"
)

// Run 启动 redisyun UDP 服务并阻塞直到 ctx 取消，随后限时排空并优雅退出。
func Run(ctx context.Context, cfg Config, st *store.Store, logger *slog.Logger) error {
	srv, err := StartServer(ctx, cfg, st, logger)
	if err != nil {
		return err
	}
	<-ctx.Done()

	// 收包上下文已取消，排空使用独立的期限，让在途报文仍可回包和投递回调。
	drainCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	return srv.Shutdown(drainCtx)
}

// StartServer 组装各子模块并启动 UDP 监听，便于生产运行与集成测试。
// 成功后，回调分发器由返回的服务在 Shutdown 中关闭；调用方需提供独立的排空上下文。
// 若 UDP 启动失败，本函数负责关闭已创建的分发器。
func StartServer(ctx context.Context, cfg Config, st *store.Store, logger *slog.Logger) (*udp.Server, error) {
	if logger == nil {
		logger = slog.Default()
	}

	logs := logutil.NewLimiter(logger)
	m := &metrics.Metrics{} // 维护 记录收包 等信息
	if st != nil {
		st.SetMetrics(m)
	}
	cb := callback.NewDispatcher(callback.Config{
		CallbackURL:            cfg.CallbackURL,
		CallbackHost:           cfg.CallbackHost,
		CallbackDialTimeout:    cfg.CallbackDialTimeout,
		CallbackRequestTimeout: cfg.CallbackRequestTimeout,
		CriticalQueueSize:      cfg.CriticalQueueSize,
		CriticalWorkers:        cfg.CriticalWorkers,
		DynamicMaxInFlight:     cfg.DynamicMaxInFlight,
		DynamicMaxQueued:       cfg.DynamicMaxQueued,
		HeartbeatQueueSize:     cfg.HeartbeatQueueSize,
		HeartbeatWorkers:       cfg.HeartbeatWorkers,
		LocalLoopbackHosts:     cfg.LocalLoopbackHosts,
	}, logs, m) // 定义回调器

	h := handler.NewHandler(handler.Config{
		EchoUnknownPacket: cfg.EchoUnknownPacket,
	}, st, cb, logger, logs, m) // 定义处理器

	srv, err := udp.StartServer(ctx, udp.Config{
		UDPAddr:           cfg.UDPAddr,
		RelayHost:         cfg.RelayHost,
		RelayBind:         cfg.RelayBind,
		RelayPort:         cfg.RelayPort,
		RelayAllowIPs:     cfg.RelayAllowIPs,
		RelaySecret:       cfg.RelaySecret,
		Workers:           cfg.Workers,
		MaxPendingBytes:   cfg.MaxPendingBytes,
		CoalesceHeartbeat: cfg.CoalesceHeartbeat,
		Shards:            cfg.Shards,
		ShardQueueSize:    cfg.ShardQueueSize,
		EchoUnknownPacket: cfg.EchoUnknownPacket,
		ShutdownTimeout:   cfg.ShutdownTimeout,
	}, h, logger, logs, m, cb.Close) // 启动udp 并 传入参数
	if err != nil {
		_ = cb.Close(context.Background())
		return nil, err
	}
	return srv, nil
}
