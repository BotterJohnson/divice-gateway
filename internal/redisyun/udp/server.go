// 本文件实现 redisyun 的 UDP 主监听、按设备独立排队（小纸箱）调度与优雅退出。
//
// 整体数据流：
//
//	设备 UDP 报文 -> readDeviceLoop（单次解析帧头、生成 trace_id）
//	               -> deviceScheduler（按 macno 独立 FIFO 队列，全局内存预算背压，可选队尾 0902 心跳合并）
//	               -> 共享 worker 池（runWorker -> processTask：同设备严格串行、跨设备并发）
//	               -> 业务 Handler 处理并经主 socket（7518）回包 + 异步投递 HTTP 回调
//
// 生命周期与三级取消信号（避免停机丢包与关闭后写 socket）：
//  1. 外部 ctx：仅控制“是否继续从 socket 读新包”；取消后收包循环不再接收新报文。
//  2. readEnqueueCtx：仅在关停超时时取消；正常停收时让已从 socket 读出的最后一包先完成入队，再关闭调度器。
//  3. workerCtx：仅在排空超时时取消；正常关停期间所有 worker 继续排空已入队报文并写回设备 ACK。
//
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

// udpReadBufferSize 是单次 ReadFromUDP 的接收缓冲区大小（64 KiB，覆盖 IPv4 UDP 理论最大载荷）。
// 它与内核 socket 接收队列容量（SetReadBuffer 的 4 MiB）是两个概念。
const udpReadBufferSize = 64 << 10

// PacketHandler 定义单帧 UDP 报文处理器接口（通用回退路径，例如非设备帧或未实现快速路径的自定义处理器）。
type PacketHandler interface {
	// HandlePacket 在同一设备维度内串行执行，跨设备并发执行。
	// 返回的非空报文按切片顺序由主 UDP socket 发回来源地址。
	HandlePacket(ctx context.Context, data []byte, remote *net.UDPAddr) [][]byte
}

// ParsedPacketHandler 为可选快速路径：收包侧已成功解析帧头时直接透传 hdr，避免 worker 重复调用 ParseFrameHeader。
type ParsedPacketHandler interface {
	HandleParsedPacket(ctx context.Context, data []byte, remote *net.UDPAddr, hdr protocol.FrameHeader) [][]byte
}

// HeaderErrorHandler 为可选快速路径：收包侧检测到设备帧头截断/解析失败时直接透传错误，避免 worker 再次解析。
type HeaderErrorHandler interface {
	HandleHeaderError(ctx context.Context, data []byte, remote *net.UDPAddr, err error)
}

// Config 描述 UDP 主监听、可选本地中转监听与调度器的运行参数。
type Config struct {
	UDPAddr string // 设备主监听的 IPv4 地址和端口，例如 0.0.0.0:7518。

	RelayHost     string   // 非空时启动本地中转监听，网关配置还会用它推导 RelayBind 的默认值。
	RelayBind     string   // 中转监听的本地 IP，直接调用 StartServer 时留空默认绑定 127.0.0.1。
	RelayPort     int      // 中转接收端口，配置加载默认 7519，测试中可传 0 分配随机临时端口。
	RelayAllowIPs []string // 中转请求的来源 IP 白名单；未配置时使用内建的本地/私网来源规则。
	RelaySecret   string   // 非空时要求中转报文的 JSON secret 字段完全匹配。

	Workers int // 共享业务 worker 协程数（默认 64；未设置时兼容回落到 Shards）。
	// MaxPendingBytes 是“所有活跃设备队列合计”的全局内存预算硬上限（字节，默认 128 MiB，非单设备上限）。
	// 单个设备队列没有 256 条固定限制；仅当全部设备积压总估算字节达到此上限时，收包侧进入背压等待以防 OOM。
	MaxPendingBytes int64
	// CoalesceHeartbeat 控制是否合并同设备队尾相邻的 0902 心跳（默认 true）。
	// 仅合并紧挨队尾、同来源地址、CRC/长度正常且同类型（基础心跳与 >=106B 完整扩展心跳互不覆盖）的 0902 心跳；
	// 其他所有指令（登录、交易、升级、模式等）一律不合并，也绝不跨越中间事件。
	CoalesceHeartbeat bool
	PreserveLocations bool // 开启定位时保留队尾不同坐标的扩展心跳。

	// 兼容旧配置字段：Shards 在 Workers<=0 时作为回落值；ShardQueueSize 仅保留兼容，不再触发 256 满即丢。
	Shards         int
	ShardQueueSize int

	EchoUnknownPacket bool          // 仅用于启动日志展示；实际是否回显由 handler.Config.EchoUnknownPacket 决定。
	ShutdownTimeout   time.Duration // 保留的配置值；Shutdown 的实际超时期限由调用方传入的 ctx 决定。
}

// Server 管理 UDP 主监听、可选本地 relay 监听、每设备独立调度器与优雅退出。
type Server struct {
	cfg              Config                      // 启动时固化的 UDP 配置，中转校验也从这里读取密钥。
	logger           *slog.Logger                // 记录服务启停、配置警告、全链路 DEBUG 日志和关停汇总。
	logs             *logutil.Limiter            // 对高频收发错误、水位告警和关停超时日志按事件名限流（1 次/秒）。
	metrics          *metrics.Metrics            // UDP 收发、业务处理、Redis 熔断与 HTTP 回调共用的原子计数器。
	handler          PacketHandler               // 核心业务处理器，生成待写回设备的协议应答。
	parsedHandler    ParsedPacketHandler         // 若 handler 实现该接口，则走免重复解析帧头的快速路径。
	headerErrHandler HeaderErrorHandler          // 若 handler 实现该接口，则直接透传帧头解析错误。
	onDrain          func(context.Context) error // 所有 UDP worker 退出后调用，使用剩余关停时间排空异步 HTTP 回调。

	deviceConn   *net.UDPConn            // 收设备报文、回写设备 ACK 和转发中转下行指令共用的主 socket（7518）。
	relayConn    *net.UDPConn            // 单独接收中转请求的 socket（7519），未启用中转时为 nil。
	hasAllowList bool                    // 是否显式配置了白名单；若配置但全部解析失败，仍按显式名单拒绝所有请求。
	allowIPs     map[netip.Addr]struct{} // 启动时解析好的合法中转来源 IP 集合，运行期只读无锁。

	scheduler         *deviceScheduler   // 按 macno 维护独立小纸箱 FIFO 队列与共享 worker 调度器。
	stopping          atomic.Bool        // 原子关停标记，保证 Shutdown 幂等，并通知收包循环不再继续读新包。
	readEnqueueCtx    context.Context    // 供 readDeviceLoop 入队使用，与停收信号解耦，让已读出的报文先完成入队。
	readEnqueueCancel context.CancelFunc // 仅在 Shutdown 排空超时时取消，强制唤醒卡在背压上的收包协程。
	workerCtx         context.Context    // 传给业务处理的根上下文，停收期间保持有效以排空所有已入队报文。
	workerCancel      context.CancelFunc // 仅在 Shutdown 排空超时时取消，通知在途处理尽快结束并跳过未执行任务。
	readWG            sync.WaitGroup     // 追踪主收包循环（readDeviceLoop）和可选中转循环（readRelayLoop）。
	workerWG          sync.WaitGroup     // 追踪全部共享业务 worker（runWorker），全部退出后才排空 HTTP 回调。
}

// StartServer 绑定 UDP 端口并启动收包循环与共享 worker 池。
//
// 参数说明：
//   - ctx：外部运行上下文；取消后收包循环会在下一轮或读期限唤醒后停止接收新包（阻塞中的 ReadFromUDP 仍由 Shutdown 设置读期限立即唤醒）。
//   - onDrain：在所有已入队 UDP 报文排空之后、deviceConn 关闭之前执行，通常传入 callback.Dispatcher.Close。
func StartServer(ctx context.Context, cfg Config, h PacketHandler, logger *slog.Logger, logs *logutil.Limiter, m *metrics.Metrics, onDrain func(context.Context) error) (*Server, error) {
	// 1. 补齐默认依赖与调度参数。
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
	// 全局预算至少要容纳单条最大 UDP 数据报（64 KiB + 固定结构开销），防止误配极小值导致无法入队。
	const minServerPendingBytes = int64(udpReadBufferSize) + taskOverheadBytes
	if cfg.MaxPendingBytes <= 0 {
		cfg.MaxPendingBytes = defaultSchedulerMaxBytes
	} else if cfg.MaxPendingBytes < minServerPendingBytes {
		cfg.MaxPendingBytes = minServerPendingBytes
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 10 * time.Second
	}

	// 2. 监听主 UDP 端口（默认 0.0.0.0:7518），并尝试扩大内核收发缓冲至 4 MiB 以吸收短时突发流量。
	udpAddr, err := net.ResolveUDPAddr("udp4", cfg.UDPAddr)
	if err != nil {
		return nil, fmt.Errorf("解析 UDP 地址 %q 失败: %w", cfg.UDPAddr, err)
	}
	deviceConn, err := net.ListenUDP("udp4", udpAddr)
	if err != nil {
		return nil, fmt.Errorf("监听 UDP %s 失败: %w", cfg.UDPAddr, err)
	}
	// 实际生效大小受操作系统 net.core.rmem_max / wmem_max 限制，失败不影响启动。
	_ = deviceConn.SetReadBuffer(4 << 20)
	_ = deviceConn.SetWriteBuffer(4 << 20)

	// 3. 若配置了 RelayHost，则开启可选本地中转监听（默认 7519），供旧 PHP 服务借由本进程 7518 下发指令。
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

	// 预解析中转白名单，启动后只读，避免收包热路径反复解析 IP。
	hasAllowList := len(cfg.RelayAllowIPs) > 0
	allowIPs := make(map[netip.Addr]struct{}, len(cfg.RelayAllowIPs))
	for _, raw := range cfg.RelayAllowIPs {
		if ip, err := netip.ParseAddr(raw); err == nil {
			allowIPs[ip.Unmap()] = struct{}{}
		} else {
			logger.Warn("relay.invalid_allow_ip", "ip", raw)
		}
	}

	// 4. 创建按设备串行的调度器，并挂载软水位、背压等待和心跳合并三类观测回调（均在调度器锁外触发）。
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

	sched.preserveLocations = cfg.PreserveLocations

	// 5. 初始化独立的入队上下文与业务处理上下文，并探测 handler 支持的快速路径接口。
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

	// 6. 先启动共享 worker 池，再启动收包协程，确保首个报文到达时即可被立即消费。
	// 每台设备在任意时刻最多只会被 1 个 worker 持有，既保序又跨设备并行。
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
		"relay_addr", s.RelayAddr(),
		"echo_unknown", cfg.EchoUnknownPacket,
	)
	return s, nil
}

// Addr 返回主 UDP 监听实际绑定的地址（监听端口传 0 时可借此获取系统分配的端口）。
func (s *Server) Addr() *net.UDPAddr {
	if s.deviceConn == nil {
		return nil
	}
	addr, _ := s.deviceConn.LocalAddr().(*net.UDPAddr)
	return addr
}

// RelayAddr 返回可选中转监听实际绑定的地址（未启用中转时为 nil）。
func (s *Server) RelayAddr() *net.UDPAddr {
	if s.relayConn == nil {
		return nil
	}
	addr, _ := s.relayConn.LocalAddr().(*net.UDPAddr)
	return addr
}

// Metrics 返回与业务处理和回调共享的实时指标对象。
func (s *Server) Metrics() *metrics.Metrics {
	return s.metrics
}

// Shutdown 按严格顺序执行优雅退出，确保正常停机期间不丢失已读报文、不提前关闭回包 socket，
// 并在超过 ctx 期限时有界收尾、通过返回值反映超时错误。
//
// 执行顺序：
//  1. 置位 stopping 并立即设置读期限，停止从 socket 接收新包（此时不关调度器，也不关主 socket）。
//  2. 等待收包协程把已读出的报文完成入队并退出；仅当 ctx 超时才提前取消 readEnqueueCtx。
//  3. 关闭调度器（不再接受新入队），等待全部 worker 排空所有设备队列中的积压报文。
//  4. 调用 onDrain 排空异步 HTTP 回调队列（沿用剩余关停时间）。
//  5. 关闭主 UDP socket 并输出停机指标汇总。
func (s *Server) Shutdown(ctx context.Context) error {
	// 幂等保护：仅首个调用方执行清理流程，重复调用立即返回。
	if !s.stopping.CompareAndSwap(false, true) {
		return nil
	}
	var shutdownErr error

	// 阶段 1：通过设置当前时刻为读期限，立刻唤醒阻塞在 ReadFromUDP 上的收包协程；
	// 此时故意不关闭 deviceConn，保留其 WriteToUDP 能力供在途 worker 继续回写设备 ACK。
	now := time.Now()
	if s.relayConn != nil {
		_ = s.relayConn.SetReadDeadline(now)
	}
	if s.deviceConn != nil {
		_ = s.deviceConn.SetReadDeadline(now)
	}

	// 阶段 2：等待收包协程自然退出（若正卡在背压 Enqueue 中，worker 仍在消费腾空间，可顺利完成入队）。
	readDone := make(chan struct{})
	go func() {
		s.readWG.Wait()
		close(readDone)
	}()
	select {
	case <-readDone:
	case <-ctx.Done():
		// 关停期限已到但收包协程仍未退出（例如背压阻塞且 worker 消费过慢），强制唤醒并限时等待。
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
	// 所有收包协程已退出后关闭调度器，确保所有已从 socket 读出的报文都进入排空集合，且不再有新入队。
	s.scheduler.Close()

	// 中转循环已退出，可提前关闭中转监听 socket。
	if s.relayConn != nil {
		_ = s.relayConn.Close()
	}

	// 阶段 3：等待共享 worker 池把所有设备小纸箱里的积压报文 100% 处理完并退出。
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
		// 取消在途业务上下文，并立刻设置写期限打断可能阻塞在 WriteToUDP 的回包，防止关停无限挂起。
		s.workerCancel()
		if s.deviceConn != nil {
			_ = s.deviceConn.SetWriteDeadline(time.Now())
		}
		select {
		case <-workersDone:
		case <-time.After(500 * time.Millisecond):
			s.logs.Limited(slog.LevelWarn, "redisyun.worker_drain_forced", "error", shutdownErr)
		}
	}
	s.workerCancel()

	// 阶段 4：所有 UDP worker 退出后不会再产生新回调，此时排空 HTTP 回调通道，并合并可能的超时错误。
	if s.onDrain != nil {
		if drainErr := s.onDrain(ctx); drainErr != nil && shutdownErr == nil {
			shutdownErr = drainErr
		}
	}

	// 阶段 5：关闭主 7518 socket，并打印本次运行周期的收包、合并、背压、回包与回调汇总指标。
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
		"callback_durable_saved", snap.CallbackDurableSaved,
		"callback_durable_retried", snap.CallbackDurableRetried,
		"callback_durable_dead", snap.CallbackDurableDead,
	)
	return errors.Join(shutdownErr, closeErr)
}

// readDeviceLoop 在独立协程中持续读取主 UDP 端口的数据报，完成单次帧头解析后投递到对应设备的小纸箱队列。
// 收包循环不做任何 Redis 或 HTTP IO，只负责“读包 -> 拷贝 -> 解析帧头 -> 入队”，最大化内核收包速率。
func (s *Server) readDeviceLoop(ctx context.Context) {
	// 复用单块 64 KiB 栈/堆缓冲做内核拷贝，避免每次 ReadFromUDP 都分配大切片。
	buf := make([]byte, udpReadBufferSize)
	for {
		// 每次阻塞读之前先检查停收信号，避免外部 ctx 已取消或开始 Shutdown 后继续收新包。
		if s.stopping.Load() || ctx.Err() != nil {
			return
		}
		n, remote, err := s.deviceConn.ReadFromUDP(buf)
		if err != nil {
			// 正常停机或 socket 关闭时直接退出；短暂超时（非停机）则继续下一轮读取。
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

		// 立即记录收包时间与全链路 trace_id，用于后续统计排队等待耗时与端到端总耗时（trace.done）。
		s.metrics.PacketsReceived.Add(1)
		receivedAt := time.Now()
		packet := buf[:n]
		frames := [][]byte{packet}
		// 收包侧单次解析帧头：
		// - 成功时提取 macno 作为设备排队键、缓存 FrameHeader 供 worker 直接复用，并推导心跳合并标记；
		// - 帧头截断/失败时记录 headerErr 交由 worker 限流告警，避免二次解析；
		// - 非设备帧或解析失败时回落到来源地址 remote.String() 作为排队键。
		var hdr protocol.FrameHeader
		var headerErr error
		isDevice := protocol.IsDeviceFrame(packet)
		if isDevice {
			hdr, headerErr = protocol.ParseFrameHeader(packet)
			if headerErr == nil && !hdr.CRCMatch {
				frames = protocol.SplitFrames(packet)
			}
		}
		split := len(frames) > 1
		if split && s.logger.Enabled(ctx, slog.LevelDebug) {
			s.logger.DebugContext(ctx, "udp.packet_split",
				"remote", remoteString(remote), "len", n, "frames", len(frames))
		}

		for _, frame := range frames {
			if split {
				// SplitFrames 已确认每条子帧的帧头和 CRC16。
				hdr, _ = protocol.ParseFrameHeader(frame)
			}
			// buf 会在下一次 ReadFromUDP 被覆盖，入队前必须按实际长度克隆独立切片。
			task := scheduledTask{
				data:       bytes.Clone(frame),
				remote:     remote,
				traceID:    logutil.NewTraceID(),
				receivedAt: receivedAt,
				headerErr:  headerErr,
			}
			key := ""
			if isDevice && headerErr == nil {
				task.hasHeader = true
				task.hdr = hdr
				// 合包内每条心跳都独立处理，避免队列合并吞掉其中一条的应答。
				if !split {
					task.coalesceCmd = coalesceCmdOf(frame, hdr)
				}
				key = hdr.MacNo.String()
			}
			if key == "" && remote != nil {
				key = remote.String()
			}

			// 入队使用独立的 readEnqueueCtx 而非外部 ctx：
			// 这样收到退出信号时，已经从 socket 读出的这包仍能完成入队并排空；
			// 只有在关停超时强制中止时 Enqueue 才会返回 false，此时计入丢弃指标并退出循环。
			if !s.scheduler.Enqueue(s.readEnqueueCtx, key, task) {
				s.metrics.PacketsDroppedFull.Add(1)
				s.logs.Limited(slog.LevelWarn, "udp.packet_dropped_shutdown", "key", key, "len", len(frame))
				return
			}
		}
	}
}

// runWorker 是共享 worker 池中的单个消费协程。
// 每次通过 scheduler.Pop 领取一台就绪设备的队首报文，处理完成后必须调用 scheduler.Done 归还该设备，
// 调度器据此保证“同一设备绝不会同时被两个 worker 并行处理”。
func (s *Server) runWorker(workerID int) {
	for {
		box, task, ok := s.scheduler.Pop()
		if !ok {
			// 仅当调度器已关闭且所有设备队列彻底排空时返回 false，worker 安全退出。
			return
		}
		// 仅在关停超时触发 workerCancel 后跳过剩余积压，加快进程退出；正常关停期间仍会逐条处理完。
		if s.workerCtx.Err() == nil {
			s.processTask(workerID, task)
		}
		s.scheduler.Done(box)
	}
}

// processTask 执行单帧报文的完整处理链路：注入全链路 trace 上下文 -> 调用业务处理器 -> 写回 UDP 应答 -> 结束同步阶段追踪。
func (s *Server) processTask(workerID int, task scheduledTask) {
	workerStart := time.Now()
	receivedAt := task.receivedAt
	if receivedAt.IsZero() {
		receivedAt = workerStart
	}

	// 将收包时生成的 trace_id、链路起点与异步回调追踪器挂载到上下文，串联 UDP / Redis / HTTP 全链路日志。
	// 处理耗时允许回退到 worker 时钟，但业务上下文只能携带真实收包时间。
	taskCtx := logutil.WithTraceStart(logutil.WithTraceID(s.workerCtx, task.traceID), task.receivedAt)
	tracker := logutil.NewTraceTracker(s.logger, taskCtx, receivedAt)
	taskCtx = logutil.WithTraceTracker(taskCtx, tracker)

	// 仅在 DEBUG 级别执行 hex 编码，保证生产 INFO 级别零额外字符串分配。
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

	// 按收包侧预解析结果选择最快分派路径，避免重复解析帧头。
	var replies [][]byte
	switch {
	case task.hasHeader && s.parsedHandler != nil:
		replies = s.parsedHandler.HandleParsedPacket(taskCtx, task.data, task.remote, task.hdr)
	case task.headerErr != nil && s.headerErrHandler != nil:
		s.headerErrHandler.HandleHeaderError(taskCtx, task.data, task.remote, task.headerErr)
	default:
		replies = s.handler.HandlePacket(taskCtx, task.data, task.remote)
	}

	// 将处理器生成的协议应答逐帧写回设备来源地址。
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

	// 标记同步 UDP 阶段完成；若本包没有异步回调（或回调已先结束），tracker 会在此自动输出 trace.done 汇总。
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

// remoteString 安全格式化 UDP 来源地址，避免 remote 为 nil 时触发空指针解引用。
func remoteString(addr *net.UDPAddr) string {
	if addr == nil {
		return ""
	}
	return addr.String()
}
