// 本文件负责启动消息网关及管理 WebSocket 和 UDP 服务的生命周期。
package gateway

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"gateway-szld/internal/logutil"
	"gateway-szld/internal/message/binding"
	"gateway-szld/internal/message/udp"
	"gateway-szld/internal/message/websocket"
	"gateway-szld/internal/redisclient"

	"github.com/panjf2000/gnet/v2"
)

// Run 监听 WebSocket 和 UDP，退出前等待终端绑定清理完成。
func Run(ctx context.Context, wsAddr, udpAddr string, cfg Config, redis *redisclient.RedisUtil, logger *slog.Logger) error {
	if cfg.UDPWorkers < 1 {
		return errors.New("UDPWorkers 必须是正整数")
	}
	return serve(ctx, wsAddr, udpAddr, cfg, redis, logger)
}

// serve 持有 UDP 监听器，协调两种协议的启动和退出。
func serve(ctx context.Context, wsAddr, udpAddr string, cfg Config, redis *redisclient.RedisUtil, logger *slog.Logger) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	logs := logutil.NewLimiter(logger)
	bindings := binding.NewStore(redis, logs)
	wsServer := websocket.NewServer(bindings, logs)
	udpServer := udp.NewServer(bindings, wsServer.DeliverText, logs)
	wsEngine := &engineLifecycle{EventHandler: wsServer, ready: make(chan struct{})}
	udpEngine := &engineLifecycle{EventHandler: udpServer, ready: make(chan struct{})}

	// 新建带有一个缓冲容量的通道存放error，并启动协程
	wsDone := make(chan error, 1)
	udpDone := make(chan error, 1)
	gnetLog := gnet.WithLogger(gnetLogger{logger.With("component", "gnet")})
	go func() {
		// 切换时旧连接可能仍处于 TIME_WAIT，允许重绑已停止监听的 TCP 地址。
		wsDone <- gnet.Run(wsEngine, "tcp4://"+wsAddr, gnet.WithReuseAddr(true), gnet.WithNumEventLoop(10), gnet.WithTicker(true), gnetLog)
	}()
	go func() {
		udpListenAddr := "udp4://" + udpAddr //监听ipv4网卡上的udp接口
		udpDone <- gnet.Run(udpEngine, udpListenAddr, gnet.WithNumEventLoop(1), gnet.WithReadBufferCap(64<<10), gnetLog)
	}()

	var udpWorkers sync.WaitGroup
	// 启动 cfg.UDPWorkers 个协程来调度分配
	for range cfg.UDPWorkers {
		udpWorkers.Go(func() { udpServer.ReadPackets(ctx) })
	}

	wsReady, udpReady := wsEngine.ready, udpEngine.ready
	var err error
	for wsDone != nil && udpDone != nil && ctx.Err() == nil {
		// 只有两个地址都已绑定才输出网关就绪日志。
		select {
		case <-wsReady:
			wsReady = nil
			if udpReady == nil {
				logger.Info("server.started", "websocket", wsAddr, "udp", udpAddr, "udp_workers", cfg.UDPWorkers)
			}
		case <-udpReady:
			udpReady = nil
			if wsReady == nil {
				logger.Info("server.started", "websocket", wsAddr, "udp", udpAddr, "udp_workers", cfg.UDPWorkers)
			}
		case err = <-wsDone:
			wsDone = nil
		case err = <-udpDone:
			udpDone = nil
		case <-ctx.Done():
		}
	}

	cancel()
	err = errors.Join(err, udpEngine.stopEngine(udpDone), wsEngine.stopWebSocket(wsDone))
	udpWorkers.Wait()
	wsServer.Wait()
	return err
}
