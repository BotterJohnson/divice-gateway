// 本文件负责组装 redisyun 的存储、异步回调、可靠待投队列、业务处理器与 UDP 服务并管理其生命周期。
package gateway

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"gateway-szld/internal/logutil"
	"gateway-szld/internal/redisyun/callback"
	"gateway-szld/internal/redisyun/handler"
	"gateway-szld/internal/redisyun/location"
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
// 成功后，回调分发器与待投队列由返回的服务在 Shutdown 中关闭；调用方需提供独立的排空上下文。
// 若 UDP 启动失败，本函数负责关闭已创建的分发器和待投队列。
func StartServer(ctx context.Context, cfg Config, st *store.Store, logger *slog.Logger) (*udp.Server, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if st == nil {
		return nil, errors.New("redisyun 启动需要 Redis 存储")
	}

	if err := cfg.validateLocation(); err != nil {
		return nil, err
	}
	logs := logutil.NewLimiter(logger)
	m := &metrics.Metrics{} // 维护 记录收包 等信息
	st.SetMetrics(m)

	cbCfg := callback.Config{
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
		OutboxWorkers:          cfg.OutboxWorkers,
		OutboxPollInterval:     cfg.OutboxPollInterval,
		OutboxLeaseTTL:         cfg.OutboxLeaseTTL,
		OutboxRetention:        cfg.OutboxRetention,
		OutboxDedupeTTL:        cfg.OutboxDedupeTTL,
		OutboxRetryBase:        cfg.OutboxRetryBase,
		OutboxRetryMax:         cfg.OutboxRetryMax,
		OutboxMaxAttempts:      cfg.OutboxMaxAttempts,
		OutboxMaxPending:       cfg.OutboxMaxPending,
		OutboxWakeQueue:        cfg.OutboxWakeQueue,
	}
	cb := callback.NewDispatcher(cbCfg, logs, m) // 定义回调器
	outbox := callback.NewOutbox(cbCfg, st, logs, m)

	hc := handler.Config{EchoUnknownPacket: cfg.EchoUnknownPacket}
	var geo *callback.Outbox
	if cfg.LocationURL != "" {
		var tracker location.Tracker
		geoCfg := cbCfg
		geoCfg.Location = &callback.LocationTarget{URL: cfg.LocationURL, Token: cfg.LocationToken, Settled: tracker.Settle}
		// 限制集中上电时的定位并发，交易投递仍拥有原来的全部 worker。
		geoCfg.OutboxWorkers = 2
		geo = callback.NewOutbox(geoCfg, store.NewLocationQueue(st), logs, m)
		// 重复点只访问内存。首报和变更等待一次有时限的入队，HTTP 和逆地理编码不阻塞 UDP。
		hc.ReportLocation = func(ctx context.Context, mac, source string, p location.Point, at time.Time) error {
			return tracker.Observe(ctx, mac, source, p, at, geo.Publish)
		}
	}
	h := handler.NewHandler(hc, st, cb, outbox, logger, logs, m)

	// 回调通道与待投队列共用关停期限并发排空，避免一方耗尽期限后另一方被迫中断。
	onDrain := func(drainCtx context.Context) error {
		var (
			wg        sync.WaitGroup
			outboxErr error
			geoErr    error
			cbErr     error
		)
		if geo != nil {
			// 定位单独排空，超时由 Redis 租约恢复。
			wg.Go(func() { geoErr = geo.Close(drainCtx) })
		}
		wg.Add(2)
		// 交易投递与其他回调共享同一个关停期限。
		go func() {
			defer wg.Done()
			outboxErr = outbox.Close(drainCtx)
		}()
		// 排空普通心跳和高优先级回调。
		go func() {
			defer wg.Done()
			cbErr = cb.Close(drainCtx)
		}()
		wg.Wait()
		return errors.Join(outboxErr, cbErr, geoErr)
	}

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
		PreserveLocations: geo != nil,
		Shards:            cfg.Shards,
		ShardQueueSize:    cfg.ShardQueueSize,
		EchoUnknownPacket: cfg.EchoUnknownPacket,
		ShutdownTimeout:   cfg.ShutdownTimeout,
	}, h, logger, logs, m, onDrain) // 启动udp 并 传入参数
	if err != nil {
		_ = onDrain(context.Background())
		return nil, err
	}
	return srv, nil
}
