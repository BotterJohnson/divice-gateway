// 本文件处理 WebSocket 的 HTTP 升级握手。
package websocket

import (
	"bytes"
	"io"
	"log/slog"

	"github.com/gobwas/ws"
	"github.com/panjf2000/gnet/v2"
)

const maxHandshakeSize = 16 << 10

// upgrade 等待完整的 HTTP 头，只消费握手数据，保留同一批 TCP 数据中的后续帧。
func (s *Server) upgrade(t *terminal) (bool, gnet.Action) {
	c := t.conn
	// 直接拿缓冲区的所有数据，当缓冲区数据足够大时只拿默认maxHandshakeSize的大小数据
	// 注意Peek方法不会推动Reader指针
	peek, err := c.Peek(min(c.InboundBuffered(), maxHandshakeSize)) // 通过连接拿到原始报文
	if err != nil {
		return false, gnet.Close
	}
	/*
		GET / HTTP/1.1\r\n
		Host: example.com\r\n
		Upgrade: websocket\r\n
		\r\n
	*/
	end := bytes.Index(peek, []byte("\r\n\r\n")) //拿到的是upgrade前面的数据

	// TODO : 应该循环读取报文信息的
	if end < 0 { // 头没有收全，直接返回
		if len(peek) == maxHandshakeSize {
			return false, gnet.Close
		}
		return false, gnet.None
	}
	header, err := c.Next(end + 4) // 指针移动到请求头后面,若移动失败就关闭连接
	if err != nil {
		return false, gnet.Close
	}
	stream := struct {
		io.Reader
		io.Writer
	}{bytes.NewReader(header), c}
	/**
	ws.Upgrader 是 gobwas/ws 库里的一个结构体，负责 WebSocket 握手。{} 表示用零值（所有字段取默认），也就是一套默认配置：
	默认校验 Sec-WebSocket-Key、默认回 101 Switching Protocols、默认的协议版本检查等。
	*/
	if _, err := (ws.Upgrader{}).Upgrade(stream); err != nil {
		s.logs.Limited(slog.LevelWarn, "ws.handshake_failed", "fd", t.fd, "error", err)
		return false, gnet.Close
	}
	// 更新连接中的信息，协议已经升级
	t.upgraded = true
	t.messages = make(chan []byte, 8)
	s.workers.Go(func() { s.handleTerminal(t) })
	s.logs.Debug("ws.open", "fd", t.fd)
	return true, gnet.None
}
