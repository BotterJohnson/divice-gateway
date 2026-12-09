// 本文件读取和校验 WebSocket 帧，处理控制帧并组装消息。
package websocket

import (
	"bytes"
	"errors"
	"io"
	"unicode/utf8"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/panjf2000/gnet/v2"
)

const maxMessageSize = 2 << 20

// readFrame 读取一个完整帧，校验掩码和分片状态后处理控制帧或拼接消息。
func (t *terminal) readFrame() (bool, gnet.Action) {
	c := t.conn
	buffered := c.InboundBuffered()
	peek, err := c.Peek(min(buffered, ws.MaxHeaderSize))
	if err != nil {
		return false, gnet.Close
	}
	reader := bytes.NewReader(peek)
	header, err := ws.ReadHeader(reader)
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return false, gnet.None
	}
	state := ws.StateServerSide
	if t.opcode != 0 {
		state |= ws.StateFragmented
	}
	if err != nil || ws.CheckHeader(header, state) != nil {
		return false, t.closeFrame(ws.StatusProtocolError)
	}
	if header.Length > maxMessageSize || (!header.OpCode.IsControl() && int64(len(t.fragments))+header.Length > maxMessageSize) {
		return false, t.closeFrame(ws.StatusMessageTooBig)
	}
	headerSize := len(peek) - reader.Len()
	size := headerSize + int(header.Length)
	if buffered < size {
		return false, gnet.None
	}
	frame, err := c.Next(size)
	if err != nil {
		return false, gnet.Close
	}
	payload := frame[headerSize:]
	ws.Cipher(payload, header.Mask, 0)
	if header.OpCode.IsControl() {
		if header.OpCode == ws.OpClose && len(payload) == 1 {
			return false, t.closeFrame(ws.StatusProtocolError)
		}
		if err := wsutil.HandleClientControlMessage(c, wsutil.Message{OpCode: header.OpCode, Payload: payload}); err != nil {
			return false, gnet.Close
		}
		return true, gnet.None
	}
	return true, t.acceptMessage(header, payload)
}

// acceptMessage 把分片合并成独立消息，并交给终端协程处理。
func (t *terminal) acceptMessage(header ws.Header, payload []byte) gnet.Action {
	if header.OpCode != ws.OpContinuation {
		t.opcode = header.OpCode
	}
	t.fragments = append(t.fragments, payload...)
	if !header.Fin {
		return gnet.None
	}

	message := t.fragments
	opcode := t.opcode
	t.fragments, t.opcode = nil, 0
	if opcode == ws.OpText && !utf8.Valid(message) {
		return t.closeFrame(ws.StatusInvalidFramePayloadData)
	}
	select {
	case t.messages <- message:
		return gnet.None
	default:
		return t.closeFrame(ws.StatusPolicyViolation)
	}
}

func (t *terminal) closeFrame(code ws.StatusCode) gnet.Action {
	_ = ws.WriteFrame(t.conn, ws.NewCloseFrame(ws.NewCloseFrameBody(code, "")))
	return gnet.Close
}
