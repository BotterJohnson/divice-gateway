// 本文件实现 redisyun 的 UDP 主监听、按机号固定分片调度与优雅退出。
// COMPAT: 对应 PHP redisyun.php:12-34, 73-105, 140-211；
// 由 Swoole 多进程（worker_num=8 / max_request=60 / daemonize / Xdebug）改为 Go 单进程按 macno 哈希分片协程池；
// 分片队列满时直接丢弃并计入 PacketsDroppedFull。
package udp

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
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
	// HandlePacket 在同一分片内串行执行，跨分片可能并发执行。
	// 返回的非空报文按切片顺序由主 UDP socket 发回来源地址。
	HandlePacket(ctx context.Context, data []byte, remote *net.UDPAddr) [][]byte
}

// Config 描述 UDP 主监听与可选本地中转监听的运行参数。
type Config struct {
	UDPAddr string // 设备主监听的 IPv4 地址和端口，例如 0.0.0.0:7518。

	RelayHost     string   // 非空时启动中转，网关配置还会用它推导 RelayBind 的默认值。
	RelayBind     string   // 中转监听的本地 IP，直接调用 StartServer 时留空绑定 127.0.0.1。
	RelayPort     int      // 中转接收端口，配置加载默认 7519，程序内可用 0 分配临时端口。
	RelayAllowIPs []string // 中转请求的来源 IP 白名单，未配置时使用内建的本地来源规则。
	RelaySecret   string   // 非空时要求中转报文的 JSON secret 字段匹配。

	Shards         int // 数据报分片数，每个分片由一个 worker 串行消费，默认 32。
	ShardQueueSize int // 每分片等待队列容量，默认 256，满时丢弃新进入该分片的报文。

	EchoUnknownPacket bool          // 仅用于启动日志。是否回显由 handler.Config.EchoUnknownPacket 决定。
	ShutdownTimeout   time.Duration // 保留的配置值。Shutdown 的实际期限由调用方传入的 ctx 决定。
}

// udpTask 持有独立的报文副本、来源地址、全链路 trace_id 与收包时刻，供分片 worker 异步消费。
type udpTask struct {
	data       []byte       // 读取下一帧时仍可安全使用的报文字节。
	remote     *net.UDPAddr // 数据报来源和协议应答的发送目标。
	traceID    string       // 单个 UDP 请求的全链路追踪 ID。
	receivedAt time.Time    // UDP socket 收到该数据报的时刻，用于计算排队与端到端总耗时。
}

// Server 管理 UDP 主监听、可选本地 relay 监听、固定设备分片与优雅退出。
type Server struct {
	cfg     Config                // 启动时确定的 UDP 配置，中转校验也从这里读取密钥。
	logger  *slog.Logger          // 记录服务启停、配置错误和关停汇总。
	logs    *logutil.Limiter      // 对高频收发错误和队列满事件限流。
	metrics *metrics.Metrics      // UDP、业务处理和回调共用的原子计数器。
	handler PacketHandler         // 处理设备指令并生成待写回的协议应答。
	onDrain func(context.Context) // UDP worker 退出后调用，使用剩余关停时间排空 HTTP 回调。

	deviceConn   *net.UDPConn            // 收设备报文、发送应答和转发中转指令共用的主 socket。
	relayConn    *net.UDPConn            // 单独接收中转请求，未启用时为 nil。
	hasAllowList bool                    // 是否明确提供了名单。全部地址解析失败时仍按显式名单拒绝请求。
	allowIPs     map[netip.Addr]struct{} // 启动时解析后的来源 IP 集合，运行期只读。

	shards       []chan udpTask     // 每个 channel 对应一条分片 FIFO，关闭前必须先等收包循环退出。
	stopping     atomic.Bool        // 标记已开始关停，唤醒后的收包循环据此退出。
	workerCtx    context.Context    // 独立于收包上下文，停收期间继续处理已入队的报文。
	workerCancel context.CancelFunc // 排空超时后取消在途处理，并让 worker 停止领取后续任务。
	readWG       sync.WaitGroup     // 等待主监听和可选中转监听的收包循环退出。
	workerWG     sync.WaitGroup     // 等待全部分片 worker 退出，再结束回调投递。
}

// StartServer 绑定 UDP 端口并启动收包循环与分片消费者。
// onDrain 在分片队列排空之后、deviceConn 关闭之前执行（用于排空异步回调）。
// 取消 ctx 后，阻塞中的收包仍需由 Shutdown 设置读期限唤醒。
func StartServer(ctx context.Context, cfg Config, h PacketHandler, logger *slog.Logger, logs *logutil.Limiter, m *metrics.Metrics, onDrain func(context.Context)) (*Server, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if logs == nil {
		logs = logutil.NewLimiter(logger)
	}
	if m == nil {
		m = &metrics.Metrics{}
	}
	if cfg.Shards < 1 {
		cfg.Shards = 32
	}
	if cfg.ShardQueueSize < 1 {
		cfg.ShardQueueSize = 256
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 5 * time.Second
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

	shards := make([]chan udpTask, cfg.Shards)
	for i := range shards {
		shards[i] = make(chan udpTask, cfg.ShardQueueSize)
	}

	// 停收与处理使用独立取消信号，停止监听新包后仍可处理积压并写回应答。
	workerCtx, workerCancel := context.WithCancel(context.Background())

	s := &Server{
		cfg:          cfg,
		logger:       logger,
		logs:         logs,
		metrics:      m,
		handler:      h,
		onDrain:      onDrain,
		deviceConn:   deviceConn,
		relayConn:    relayConn,
		hasAllowList: hasAllowList,
		allowIPs:     allowIPs,
		shards:       shards,
		workerCtx:    workerCtx,
		workerCancel: workerCancel,
	}

	// 每个分片一个固定消费者，确保同设备报文按入队顺序串行处理。
	for idx, ch := range s.shards {
		shardID, shardCh := idx, ch
		s.workerWG.Go(func() { s.runShardWorker(shardID, shardCh) })
	}

	s.readWG.Go(func() { s.readDeviceLoop(ctx) })
	if s.relayConn != nil {
		s.readWG.Go(func() { s.readRelayLoop(ctx) })
	}

	logger.Info("redisyun.started",
		"udp_addr", deviceConn.LocalAddr().String(),
		"shards", cfg.Shards,
		"shard_queue", cfg.ShardQueueSize,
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

// Shutdown 按顺序优雅退出：先停收包 -> 排空分片队列并完成 UDP 回包 -> 执行 onDrain（排空 HTTP 回调）-> 关闭 7518 socket。
func (s *Server) Shutdown(ctx context.Context) error {
	// 首个调用负责清理，后续调用立即返回。
	if !s.stopping.CompareAndSwap(false, true) {
		return nil
	}
	// 只设置读期限，保留主 socket 的发送能力，供排空中的 worker 回包。
	now := time.Now()
	if s.relayConn != nil {
		_ = s.relayConn.SetReadDeadline(now)
	}
	if s.deviceConn != nil {
		_ = s.deviceConn.SetReadDeadline(now)
	}
	s.readWG.Wait()

	if s.relayConn != nil {
		_ = s.relayConn.Close()
	}

	// 关闭各分片队列，等待在途报文处理完毕并通过仍处于打开状态的 deviceConn 回包。
	for _, ch := range s.shards {
		close(ch)
	}
	workersDone := make(chan struct{})
	go func() {
		s.workerWG.Wait()
		close(workersDone)
	}()
	select {
	case <-workersDone:
	case <-ctx.Done():
		s.logs.Limited(slog.LevelWarn, "redisyun.shard_drain_timeout", "error", ctx.Err())
		s.workerCancel()
		// 等待 handler 响应取消并退出，避免它在关闭 socket 后继续写入。
		<-workersDone
	}
	s.workerCancel()

	// 分片排空后才结束回调投递，HTTP 通道沿用剩余的关停时间。
	if s.onDrain != nil {
		s.onDrain(ctx)
	}

	var err error
	if s.deviceConn != nil {
		err = s.deviceConn.Close()
	}
	snap := s.metrics.Snapshot()
	s.logger.Info("redisyun.stopped",
		"packets_received", snap.PacketsReceived,
		"packets_dropped_full", snap.PacketsDroppedFull,
		"replies_sent", snap.RepliesSent,
		"callback_succeeded", snap.CallbackSucceeded,
		"callback_failed", snap.CallbackFailed,
	)
	return err
}

// readDeviceLoop 接收数据报并按设备入队，单个分片积压时仍能继续接收其他分片的报文。
func (s *Server) readDeviceLoop(ctx context.Context) {
	buf := make([]byte, udpReadBufferSize)
	for {
		n, remote, err := s.deviceConn.ReadFromUDP(buf)
		if err != nil {
			if s.stopping.Load() || ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				// Shutdown 触发的立即超时会唤醒读循环检查退出状态。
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
		// 队列中的数据必须独立于下一次读取时复用的缓冲区。
		receivedAt := time.Now()
		packet := bytes.Clone(buf[:n])
		traceID := logutil.NewTraceID()
		idx := s.shardIndex(packet, remote)
		select {
		case s.shards[idx] <- udpTask{data: packet, remote: remote, traceID: traceID, receivedAt: receivedAt}:
		default:
			s.metrics.PacketsDroppedFull.Add(1)
			dropCtx := logutil.WithTraceID(ctx, traceID)
			s.logs.LimitedContext(dropCtx, slog.LevelWarn, "udp.shard_queue_full", "shard", idx, "remote", remoteString(remote))
		}
	}
}

// runShardWorker 按入队顺序处理当前分片，并通过设备主监听回包。
func (s *Server) runShardWorker(shardID int, ch <-chan udpTask) {
	for task := range ch {
		if s.workerCtx.Err() != nil {
			return
		}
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
				"shard", shardID,
				"queue_len", len(ch),
				"queue_wait", workerStart.Sub(receivedAt),
				"remote", remoteString(task.remote),
				"len", len(task.data),
				"hex", hex.EncodeToString(task.data),
			)
		}
		replies := s.handler.HandlePacket(taskCtx, task.data, task.remote)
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
			"shard", shardID,
			"replies", sentCount,
		)
		tracker.FinishUDP(sentCount, udpCost)
	}
}

// shardIndex 优先使用机号分片，让设备更换来源地址后仍进入同一分片。
// 无法解析机号时使用来源地址和端口。
func (s *Server) shardIndex(packet []byte, remote *net.UDPAddr) int {
	key := ""
	if protocol.IsDeviceFrame(packet) {
		if hdr, err := protocol.ParseFrameHeader(packet); err == nil {
			key = hdr.MacNo.String()
		}
	}
	if key == "" && remote != nil {
		key = remote.String()
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(len(s.shards)))
}

func remoteString(addr *net.UDPAddr) string {
	if addr == nil {
		return ""
	}
	return addr.String()
}
