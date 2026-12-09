// 本文件将业务消息写入 WebSocket 连接所属的事件循环。
package websocket

import (
	"context"
	"errors"
	"log/slog"

	"github.com/gobwas/ws"
	"github.com/panjf2000/gnet/v2"
)

// pushText 在所属事件循环写出一帧，确认提交后再让调用方继续发送。
func (s *Server) pushText(t *terminal, payload []byte, failureEvent string) bool {
	if t.ctx.Err() != nil {
		return false
	}
	written := make(chan error, 1)
	err := t.conn.EventLoop().Execute(t.ctx, gnet.RunnableFunc(func(ctx context.Context) error {
		if ctx.Err() != nil {
			return nil
		}
		//返回当前缓冲区可以读取的字节数。它不是并发安全的，必须在 EventHandler 的任何方法中调用它。
		if t.conn.OutboundBuffered() > maxMessageSize {
			_ = t.conn.EventLoop().Close(t.conn)
			written <- errors.New("待写数据过多")
			return nil
		}
		//written <- ws.WriteFrame(t.conn, ws.NewBinaryFrame(payload))
		//实际上将缓冲中的数据发送到客户端
		written <- ws.WriteFrame(t.conn, ws.NewTextFrame(payload))
		return nil
	}))
	if err == nil {
		select {
		case err = <-written:
		case <-t.ctx.Done():
			return false
		}
	}
	if err == nil {
		return true
	}
	s.logs.Limited(slog.LevelWarn, failureEvent, "fd", t.fd, "error", err)
	return false
}

// DeliverText 查找本地连接，并报告连接是否存在以及消息是否已提交写出。
func (s *Server) DeliverText(fd uint64, payload []byte, failureEvent string) (found, accepted bool) {
	value, ok := s.sessions.Load(fd)
	if !ok {
		return false, false
	}
	return true, s.pushText(value.(*terminal), payload, failureEvent)
}
