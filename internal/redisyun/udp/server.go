// 本文件实现 redisyun 的 UDP 主监听、按设备独立排队（小纸箱）调度与优雅退出。
// COMPAT: 对应 PHP redisyun.php:12-34, 73-105, 140-211；
// 由 Swoole 多进程（worker_num=8 / max_request=60 / daemonize / Xdebug）改为 Go 单进程每设备串行队列 + 共享 worker 池；
// 收进应用层的报文不再因固定分片满 256 而丢弃，改由全局内存预算 + 背压与队尾同类心跳合并保障吞吐与零应用丢包。
package udp

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"gateway-szld/internal/logutil"
	"gateway-szld/internal/redisyun/metrics"
	"gateway-szld/internal/redisyun/protocol"
)

// udpReadBufferSize 是单次读取数据报的缓冲区大小，与内核 socket 队列容量分开设置。
const udpReadBufferSize = 64 << 10

// PacketHandler 定义单帧 UDP 报文处理器接口。
type PacketHandler interface {
	// HandlePacket 在同一设备维度内串行执行，跨设备并发执行。
	// 返回的非空报文按切片顺序由主 UDP socket 发回来源地址。
	HandlePacket(ctx context.Context, data []byte, remote *net.UDPAddr) [][]byte
}

// ParsedPacketHandler 为可选快速路径：收包侧已解析过帧头时直接复用，避免重复调用 ParseFrameHeader。
type ParsedPacketHandler interface {
	HandleParsedPacket(ctx context.Context, data []byte, remote *net.UDPAddr, hdr protocol.FrameHeader) [][]byte
}

// HeaderErrorHandler 为可选快速路径：收包侧帧头解析失败时直接交由处理器记录，避免 worker 重复解析。
type HeaderErrorHandler interface {
	HandleHeaderError(ctx context.Context, data []byte, remote *net.UDPAddr, err error)
}

// Config 描述 UDP 主监听与可选本地中转监听的运行参数。
type Config struct {
	UDPAddr string // 设备主监听的 IPv4 地址和端口，例如 0.0.0.0:7518。

	RelayHost     string   // 非空时启动中转，网关配置还会用它推导 RelayBind 的默认值。
	RelayBind     string   // 中转监听的本地 IP，直接调用 StartServer 时留空绑定 127.0.0.1。
	RelayPort     int      // 中转接收端口，配置加载默认 7519，程序内可用 0 分配临时端口。
	RelayAllowIPs []string // 中转请求的来源 IP 白名单，未配置时使用内建的本地来源规则。
	RelaySecret   string   // 非空时要求中转报文的 JSON secret 字段匹配。

	Workers           int   // 共享业务 worker 协程数（默认 64；未设置时兼容回落到 Shards）。
	MaxPendingBytes   int64 // 每设备队列的全局内存预算上限（字节，默认 128 MiB），达到时触发背压等待。
	CoalesceHeartbeat bool  // 是否开启同设备队尾相邻 0902 心跳原地合并，减少积压。

	// 兼容旧配置字段：Shards 在 Workers<=0 时作为回落值；ShardQueueSize 仅保留兼容不再触发 256 满即丢。
	Shards         int
	ShardQueueSize int

	EchoUnknownPacket bool          // 仅用于启动日志。是否回显由 handler.Config.EchoUnknownPacket 决定。
	ShutdownTimeout   time.Duration // 保留的配置值。Shutdown 的实际期限由调用方传入的 ctx 决定。
}

// Server 管理 UDP 主监听、可选本地 relay 监听、每设备独立调度器与优雅退出。
type Server struct {
	cfg              Config                      // 启动时确定的 UDP 配置，中转校验也从这里读取密钥。
	logger           *slog.Logger                // 记录服务启停、配置错误和关停汇总。
	logs             *logutil.Limiter            // 对高频收发错误和水位事件限流。
	metrics          *metrics.Metrics            // UDP、业务处理和回调共用的原子计数器。
	handler          PacketHandler               // 处理设备指令并生成待写回的协议应答。
	parsedHandler    ParsedPacketHandler         // 若 handler 实现该接口，则直接复用已解析帧头。
	headerErrHandler HeaderErrorHandler          // 若 handler 实现该接口，则直接复用帧头解析失败结果。
	onDrain          func(context.Context) error // UDP worker 退出后调用，使用剩余关停时间排空 HTTP 回调。

	deviceConn   *net.UDPConn            // 收设备报文、发送应答和转发中转指令共用的主 socket。
	relayConn    *net.UDPConn            // 单独接收中转请求，未启用时为 nil。
	hasAllowList bool                    // 是否明确提供了名单。全部地址解析失败时仍按显式名单拒绝请求。
	allowIPs     map[netip.Addr]struct{} // 启动时解析后的来源 IP 集合，运行期只读。

	scheduler         *deviceScheduler   // 按 macno 维护独立小纸箱队列与共享 worker 调度。
	stopping          atomic.Bool        // 标记已开始关停，唤醒后的收包循环据此退出。
	readEnqueueCtx    context.Context    // 独立于停收信号，让已读出的报文先完成入队，仅在关停超时时取消。
	readEnqueueCancel context.CancelFunc // 关停超时时唤醒仍卡在背压上的收包协程。
	workerCtx         context.Context    // 独立于收包上下文，停收期间继续处理已入队的报文。
	workerCancel      context.CancelFunc // 排空超时后取消在途处理，并让 worker 停止领取后续任务。
	readWG            sync.WaitGroup     // 等待主监听和可选中转监听的收包循环退出。
	workerWG          sync.WaitGroup     // 等待全部业务 worker 退出，再结束回调投递。
}

// StartServer 绑定 UDP 端口并启动收包循环与共享 worker 池。
// onDrain 在所有已入队报文排空之后、deviceConn 关闭之前执行（用于排空异步回调）。
// 取消 ctx 后，阻塞中的收包仍需由 Shutdown 设置读期限唤醒。
func StartServer(ctx context.Context, cfg Config, h PacketHandler, logger *slog.Logger, logs *logutil.Limiter, m *metrics.Metrics, onDrain func(context.Context) error) (*Server, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if logs == nil {
		logs = logutil.NewLimiter(logger)
	}
	if m == nil {
		m = &metrics.Metrics{}
	}
	if cfg.Workers < 1 {
		if cfg.Shards > 0 {
			cfg.Workers = cfg.Shards
		} else {
			cfg.Workers = 64
		}
	}
	// 至少保证单条最大 UDP 数据报（64 KiB + 固定开销）可入队，避免极端小配置导致无法收包。
	const minServerPendingBytes = int64(udpReadBufferSize) + taskOverheadBytes
	if cfg.MaxPendingBytes <= 0 {
		cfg.MaxPendingBytes = defaultSchedulerMaxBytes
	} else if cfg.MaxPendingBytes < minServerPendingBytes {
		cfg.MaxPendingBytes = minServerPendingBytes
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 10 * time.Second
	}

	udpAddr, err := net.ResolveUDPAddr("udp4", cfg.UDPAddr)
	if err != nil {
		return nil, fmt.Errorf("解析 UDP 地址 %q 失败: %w", cfg.UDPAddr, err)
	}
	deviceConn, err := net.ListenUDP("udp4", udpAddr)
	if err != nil {
		return nil, fmt.Errorf("监听 UDP %s 失败: %w", cfg.UDPAddr, err)
	}
	// 尝试扩大内核收发缓冲至 4 MiB 吸收突发流量，实际容量受系统 net.core.rmem_max/wmem_max 约束。
	_ = deviceConn.SetReadBuffer(4 << 20)
	_ = deviceConn.SetWriteBuffer(4 << 20)

	var relayConn *net.UDPConn
	if cfg.RelayHost != "" {
		bind := cfg.RelayBind
		if bind == "" {
			bind = "127.0.0.1"
		}
		relayListenAddr := net.JoinHostPort(bind, strconv.Itoa(cfg.RelayPort))
		rAddr, err := net.ResolveUDPAddr("udp4", relayListenAddr)
		if err != nil {
			_ = deviceConn.Close()
			return nil, fmt.Errorf("解析 Relay 地址 %q 失败: %w", relayListenAddr, err)
		}
		relayConn, err = net.ListenUDP("udp4", rAddr)
		if err != nil {
			_ = deviceConn.Close()
			return nil, fmt.Errorf("监听 Relay UDP %s 失败: %w", relayListenAddr, err)
		}
	}

	hasAllowList := len(cfg.RelayAllowIPs) > 0
	allowIPs := make(map[netip.Addr]struct{}, len(cfg.RelayAllowIPs))
	for _, raw := range cfg.RelayAllowIPs {
		if ip, err := netip.ParseAddr(raw); err == nil {
			allowIPs[ip.Unmap()] = struct{}{}
		} else {
			logger.Warn("relay.invalid_allow_ip", "ip", raw)
		}
	}

	sched := newDeviceScheduler(
		cfg.MaxPendingBytes,
		cfg.CoalesceHeartbeat,
		func(pending, limit int64) {
			m.SoftWatermarkHits.Add(1)
			logs.Limited(slog.LevelWarn, "udp.queue_soft_watermark",
				"pending_bytes", pending,
				"max_bytes", limit,
			)
		},
		func(pending, limit int64) {
			m.BackpressureWaits.Add(1)
			logs.Limited(slog.LevelWarn, "udp.backpressure_wait",
				"pending_bytes", pending,
				"max_bytes", limit,
			)
		},
		func() {
			m.PacketsCoalesced.Add(1)
		},
	)

	// 停收、已读入队与业务处理使用独立取消信号：
	// 停收后已读出的报文可先完成入队，已入队报文可继续处理并写回应答，仅在关停超时后才强制中止。
	readEnqueueCtx, readEnqueueCancel := context.WithCancel(context.Background())
	workerCtx, workerCancel := context.WithCancel(context.Background())
	parsedHandler, _ := h.(ParsedPacketHandler)
	headerErrHandler, _ := h.(HeaderErrorHandler)

	s := &Server{
		cfg:               cfg,
		logger:            logger,
		logs:              logs,
		metrics:           m,
		handler:           h,
		parsedHandler:     parsedHandler,
		headerErrHandler:  headerErrHandler,
		onDrain:           onDrain,
		deviceConn:        deviceConn,
		relayConn:         relayConn,
		hasAllowList:      hasAllowList,
		allowIPs:          allowIPs,
		scheduler:         sched,
		readEnqueueCtx:    readEnqueueCtx,
		readEnqueueCancel: readEnqueueCancel,
		workerCtx:         workerCtx,
		workerCancel:      workerCancel,
	}

	// 启动共享 worker 池；每台设备在同一时刻最多只会被 1 个 worker 持有，严格保序且互不阻塞。
	for i := range cfg.Workers {
		workerID := i
		s.workerWG.Go(func() { s.runWorker(workerID) })
	}

	s.readWG.Go(func() { s.readDeviceLoop(ctx) })
	if s.relayConn != nil {
		s.readWG.Go(func() { s.readRelayLoop(ctx) })
	}

	logger.Info("redisyun.started",
		"udp_addr", deviceConn.LocalAddr().String(),
		"workers", cfg.Workers,
		"max_pending_bytes", cfg.MaxPendingBytes,
		"coalesce_heartbeat", cfg.CoalesceHeartbeat,
		"relay_enabled", relayConn != nil,
		"echo_unknown", cfg.EchoUnknownPacket,
	)
	return s, nil
}

// Addr 返回主 UDP 监听的实际地址。
func (s *Server) Addr() *net.UDPAddr {
	if s.deviceConn == nil {
		return nil
	}
	addr, _ := s.deviceConn.LocalAddr().(*net.UDPAddr)
	return addr
}

// RelayAddr 返回可选中转监听的实际地址（未启用时为 nil）。
func (s *Server) RelayAddr() *net.UDPAddr {
	if s.relayConn == nil {
		return nil
	}
	addr, _ := s.relayConn.LocalAddr().(*net.UDPAddr)
	return addr
}

// Metrics 返回实时指标对象。
func (s *Server) Metrics() *metrics.Metrics {
	return s.metrics
}

// Shutdown 按顺序优雅退出：先停收新包 -> 等已读报文完成入队 -> 关闭调度器并排空所有设备队列 -> 执行 onDrain -> 关闭 7518 socket。
func (s *Server) Shutdown(ctx context.Context) error {
	// 首个调用负责清理，后续调用立即返回。
	if !s.stopping.CompareAndSwap(false, true) {
		return nil
	}
	var shutdownErr error

	// 先设置读期限停止接收新包；此时不关闭调度器，让已从 socket 读出的报文在 worker 消费腾出空间后顺利入队。
	now := time.Now()
	if s.relayConn != nil {
		_ = s.relayConn.SetReadDeadline(now)
	}
	if s.deviceConn != nil {
		_ = s.deviceConn.SetReadDeadline(now)
	}

	readDone := make(chan struct{})
	go func() {
		s.readWG.Wait()
		close(readDone)
	}()
	select {
	case <-readDone:
	case <-ctx.Done():
		shutdownErr = ctx.Err()
		s.logs.Limited(slog.LevelWarn, "redisyun.read_drain_timeout", "error", ctx.Err())
		s.readEnqueueCancel()
		s.scheduler.Close()
		select {
		case <-readDone:
		case <-time.After(500 * time.Millisecond):
		}
	}
	s.readEnqueueCancel()
	// 收包协程全部退出后再关闭调度器，确保所有已读出报文都已进入排空集合。
	s.scheduler.Close()

	if s.relayConn != nil {
		_ = s.relayConn.Close()
	}

	workersDone := make(chan struct{})
	go func() {
		s.workerWG.Wait()
		close(workersDone)
	}()
	select {
	case <-workersDone:
	case <-ctx.Done():
		if shutdownErr == nil {
			shutdownErr = ctx.Err()
		}
		s.logs.Limited(slog.LevelWarn, "redisyun.worker_drain_timeout", "error", ctx.Err())
		s.workerCancel()
		if s.deviceConn != nil {
			// 立即打断可能阻塞在 WriteToUDP 的在途回包，避免关停无限挂起。
			_ = s.deviceConn.SetWriteDeadline(time.Now())
		}
		select {
		case <-workersDone:
		case <-time.After(500 * time.Millisecond):
			s.logs.Limited(slog.LevelWarn, "redisyun.worker_drain_forced", "error", shutdownErr)
		}
	}
	s.workerCancel()

	// 所有设备队列排空后才结束回调投递，HTTP 通道沿用剩余的关停时间，超时错误合并到返回值。
	if s.onDrain != nil {
		if drainErr := s.onDrain(ctx); drainErr != nil && shutdownErr == nil {
			shutdownErr = drainErr
		}
	}

	var closeErr error
	if s.deviceConn != nil {
		closeErr = s.deviceConn.Close()
	}
	snap := s.metrics.Snapshot()
	s.logger.Info("redisyun.stopped",
		"packets_received", snap.PacketsReceived,
		"packets_coalesced", snap.PacketsCoalesced,
		"packets_dropped_full", snap.PacketsDroppedFull,
		"backpressure_waits", snap.BackpressureWaits,
		"replies_sent", snap.RepliesSent,
		"callback_succeeded", snap.CallbackSucceeded,
		"callback_failed", snap.CallbackFailed,
	)
	return errors.Join(shutdownErr, closeErr)
}

// readDeviceLoop 接收数据报、单次解析帧头并投递到对应设备的小纸箱队列。
func (s *Server) readDeviceLoop(ctx context.Context) {
	buf := make([]byte, udpReadBufferSize)
	for {
		if s.stopping.Load() || ctx.Err() != nil {
			return
		}
		n, remote, err := s.deviceConn.ReadFromUDP(buf)
		if err != nil {
			if s.stopping.Load() || ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				if s.stopping.Load() || ctx.Err() != nil {
					return
				}
				continue
			}
			s.logs.Limited(slog.LevelWarn, "udp.read_failed", "error", err)
			continue
		}
		if n == 0 {
			continue
		}

		s.metrics.PacketsReceived.Add(1)
		receivedAt := time.Now()
		// 队列中的数据必须独立于下一次读取时复用的缓冲区。
		packet := bytes.Clone(buf[:n])
		traceID := logutil.NewTraceID()

		task := scheduledTask{
			data:       packet,
			remote:     remote,
			traceID:    traceID,
			receivedAt: receivedAt,
		}
		key := ""
		if protocol.IsDeviceFrame(packet) {
			if hdr, err := protocol.ParseFrameHeader(packet); err == nil {
				task.hasHeader = true
				task.hdr = hdr
				task.coalesceCmd = coalesceCmdOf(packet, hdr)
				key = hdr.MacNo.String()
			} else {
				task.headerErr = err
			}
		}
		if key == "" && remote != nil {
			key = remote.String()
		}

		// 使用 readEnqueueCtx 而非外部 ctx：正常停收时让已读出的包先完成入队，不丢包。
		if !s.scheduler.Enqueue(s.readEnqueueCtx, key, task) {
			s.metrics.PacketsDroppedFull.Add(1)
			s.logs.Limited(slog.LevelWarn, "udp.packet_dropped_shutdown", "key", key, "len", len(packet))
			return
		}
	}
}

// runWorker 从调度器领取就绪设备并串行处理该设备的一帧报文，处理完后归还设备所有权。
func (s *Server) runWorker(workerID int) {
	for {
		box, task, ok := s.scheduler.Pop()
		if !ok {
			return
		}
		if s.workerCtx.Err() == nil {
			s.processTask(workerID, task)
		}
		s.scheduler.Done(box)
	}
}

func (s *Server) processTask(workerID int, task scheduledTask) {
	workerStart := time.Now()
	receivedAt := task.receivedAt
	if receivedAt.IsZero() {
		receivedAt = workerStart
	}
	taskCtx := logutil.WithTraceStart(logutil.WithTraceID(s.workerCtx, task.traceID), receivedAt)
	tracker := logutil.NewTraceTracker(s.logger, taskCtx, receivedAt)
	taskCtx = logutil.WithTraceTracker(taskCtx, tracker)

	if s.logger.Enabled(taskCtx, slog.LevelDebug) {
		s.logger.DebugContext(taskCtx, "udp.packet_received",
			"worker", workerID,
			"active_devices", s.scheduler.ActiveDevices(),
			"pending_bytes", s.scheduler.PendingBytes(),
			"queue_wait", workerStart.Sub(receivedAt),
			"remote", remoteString(task.remote),
			"len", len(task.data),
			"hex", hex.EncodeToString(task.data),
		)
	}

	var replies [][]byte
	switch {
	case task.hasHeader && s.parsedHandler != nil:
		replies = s.parsedHandler.HandleParsedPacket(taskCtx, task.data, task.remote, task.hdr)
	case task.headerErr != nil && s.headerErrHandler != nil:
		s.headerErrHandler.HandleHeaderError(taskCtx, task.data, task.remote, task.headerErr)
	default:
		replies = s.handler.HandlePacket(taskCtx, task.data, task.remote)
	}

	sentCount := 0
	for _, reply := range replies {
		if len(reply) == 0 || task.remote == nil {
			continue
		}
		if _, err := s.deviceConn.WriteToUDP(reply, task.remote); err != nil {
			s.metrics.ReplySendErrors.Add(1)
			s.logs.LimitedContext(taskCtx, slog.LevelWarn, "udp.write_reply_failed", "remote", task.remote.String(), "error", err)
			continue
		}
		s.metrics.RepliesSent.Add(1)
		sentCount++
		if s.logger.Enabled(taskCtx, slog.LevelDebug) {
			s.logger.DebugContext(taskCtx, "udp.reply_sent",
				"remote", task.remote.String(),
				"len", len(reply),
				"hex", hex.EncodeToString(reply),
			)
		}
	}
	udpCost := time.Since(receivedAt)
	s.logger.DebugContext(taskCtx, "udp.packet_done",
		"total_cost", udpCost,
		"handle_cost", time.Since(workerStart),
		"queue_wait", workerStart.Sub(receivedAt),
		"worker", workerID,
		"replies", sentCount,
	)
	tracker.FinishUDP(sentCount, udpCost)
}

func remoteString(addr *net.UDPAddr) string {
	if addr == nil {
		return ""
	}
	return addr.String()
}
