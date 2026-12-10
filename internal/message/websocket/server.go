// 本文件处理 WebSocket 握手、帧和终端连接事件。
// gnet 回调维护连接状态，并调用握手和读帧逻辑。
package websocket

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"gateway-szld/internal/logutil"

	"github.com/gobwas/ws"
	"github.com/panjf2000/gnet/v2"
)

const (
	heartbeatCheck = 40 * time.Second
	idleTimeout    = 60 * time.Second
)

// TerminalHandler 处理每条连接的业务消息，并在连接关闭后清理业务状态。
type TerminalHandler interface {
	Reply(fd uint64, message string) []byte
	Close(fd uint64)
}

// Server 管理 WebSocket 会话和每条连接的消息协程。
type Server struct {
	gnet.BuiltinEventEngine
	handler     TerminalHandler
	logs        *logutil.Limiter
	connections atomic.Uint64 //保证多并发下原子操作
	sessions    sync.Map      //注意线程安全？
	workers     sync.WaitGroup
}

// NewServer 创建 WebSocket 服务，分配本次启动的连接编号起点。
func NewServer(handler TerminalHandler, logs *logutil.Limiter) *Server {
	s := &Server{handler: handler, logs: logs}
	// Redis 中的 fd 可能跨重启残留，随机起点降低旧路由命中新连接的概率。
	// TODO: 解决fd可能仍有旧连接占用，导致udp消息转发错误的客户端
	s.connections.Store(rand.Uint64N(1 << 52))
	return s
}

// Wait 等待已关闭连接的业务清理全部结束。
func (s *Server) Wait() {
	s.workers.Wait()
}

// 定义结构体
type terminal struct {
	conn       gnet.Conn
	fd         uint64
	lastActive atomic.Int64    // 原子类型
	ctx        context.Context // 上下文
	cancel     context.CancelFunc
	messages   chan []byte
	upgraded   bool //是否协议升级了
	opcode     ws.OpCode
	fragments  []byte
}

// OnOpen 为 TCP 连接创建会话，握手成功后才启动消息处理。
func (s *Server) OnOpen(c gnet.Conn) ([]byte, gnet.Action) {
	// ws 协议需要通过http协议中携带升级协议 才能升级为ws
	// 本函数主要为tcp连接事件
	ctx, cancel := context.WithCancel(context.Background())
	t := &terminal{conn: c, fd: s.connections.Add(1), ctx: ctx, cancel: cancel}
	t.lastActive.Store(time.Now().UnixNano()) // 设置一个上次登录的现在Unix时间
	c.SetContext(t)
	s.sessions.Store(t.fd, t)
	return nil, gnet.None
}

// OnTraffic 从 TCP 缓冲区逐条消费完整的 HTTP 握手和 WebSocket 帧。
func (s *Server) OnTraffic(c gnet.Conn) gnet.Action {
	t := c.Context().(*terminal) // 从上写文中拿到terminal
	t.lastActive.Store(time.Now().UnixNano())
	if !t.upgraded { // 尝试升级协议
		ready, action := s.upgrade(t)
		if !ready {
			return action
		}
	}
	for c.InboundBuffered() > 0 {
		ready, action := t.readFrame()
		if !ready || action != gnet.None {
			return action
		}
	}
	return gnet.None
}

// OnClose 移除本地路由，并通知终端协程按绑定的处理顺序执行清理。
func (s *Server) OnClose(c gnet.Conn, _ error) gnet.Action {
	if t, ok := c.Context().(*terminal); ok {
		s.sessions.Delete(t.fd)
		t.cancel()
	}
	return gnet.None
}

// OnTick 回收超过空闲时间且仍未收到数据的连接。
func (s *Server) OnTick() (time.Duration, gnet.Action) {
	cutoff := time.Now().Add(-idleTimeout).UnixNano()
	s.sessions.Range(func(_, value any) bool {
		t := value.(*terminal)
		if t.lastActive.Load() <= cutoff {
			_ = t.conn.Close()
		}
		return true
	})
	return heartbeatCheck, gnet.None
}

// handleTerminal 串行执行同一连接的绑定，并在断连后清理 Redis 索引。
func (s *Server) handleTerminal(t *terminal) {
	defer s.handler.Close(t.fd)
	for {
		select {
		case <-t.ctx.Done():
			return
		case message := <-t.messages:
			if t.ctx.Err() != nil {
				return
			}
			start := time.Now()
			msgCtx := logutil.WithTraceStart(logutil.WithTraceID(t.ctx, logutil.NewTraceID()), start)
			s.logs.DebugContext(msgCtx, "ws.message_received", "fd", t.fd, "bytes", len(message))
			reply := s.handler.Reply(t.fd, string(message))
			s.pushText(t, reply, "ws.ack_failed")
			s.logs.DebugContext(msgCtx, "trace.done", "total_cost", time.Since(start), "fd", t.fd, "reply_bytes", len(reply))
		}
	}
}
