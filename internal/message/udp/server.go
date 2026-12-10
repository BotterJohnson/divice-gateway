// 本文件接收 UDP 数据报并交给业务协程处理。
package udp

import (
	"bytes"
	"context"
	"log/slog"
	"time"

	"gateway-szld/internal/logutil"

	"github.com/panjf2000/gnet/v2"
)

// Routes 从设备编号查找目标连接，found 表示存在 Redis 记录。
type Routes interface {
	Lookup(ctx context.Context, udid string) (fd uint64, found bool, err error)
}

type udpPacket struct {
	data       []byte
	receivedAt time.Time
	traceID    string
}

// Server 接收数据报，并在收包回调之外执行转发。
type Server struct {
	gnet.BuiltinEventEngine
	routes  Routes
	deliver func(fd uint64, payload []byte, failureEvent string) (found, accepted bool)
	logs    *logutil.Limiter
	packets chan udpPacket
}

// NewServer 创建 UDP 服务，deliver 将消息提交给本地连接。
func NewServer(routes Routes, deliver func(uint64, []byte, string) (bool, bool), logs *logutil.Limiter) *Server {
	return &Server{routes: routes, deliver: deliver, logs: logs, packets: make(chan udpPacket, 128)}
}

// OnTraffic 将一个 UDP 数据报交给业务协程，保持 gnet 事件循环可继续收包。
func (u *Server) OnTraffic(conn gnet.Conn) gnet.Action {
	packet, err := conn.Next(conn.InboundBuffered())
	if err != nil {
		u.logs.Limited(slog.LevelWarn, "udp.read_failed", "error", err)
		return gnet.None
	}
	// gnet 会复用读缓冲区，离开回调前复制仍需处理的数据。
	receivedAt := time.Now()
	traceID := logutil.NewTraceID()
	select {
	case u.packets <- udpPacket{data: bytes.Clone(packet), receivedAt: receivedAt, traceID: traceID}:
	default:
		dropCtx := logutil.WithTraceID(context.Background(), traceID)
		u.logs.LimitedContext(dropCtx, slog.LevelWarn, "udp.queue_full", "packet_bytes", len(packet))
	}
	return gnet.None
}

// ReadPackets 读取 UDP 数据报，直到套接字关闭或出现读取错误。
func (u *Server) ReadPackets(ctx context.Context) {
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case pkt := <-u.packets:
			u.forwardPacket(ctx, pkt)
		}
	}
}
