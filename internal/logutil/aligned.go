// 本文件提供列对齐的 slog.Handler，让时间、级别、trace_id、源码位置与事件名在终端和日志文件中纵向对齐。
package logutil

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"strconv"
	"strings"
	"sync"
)

const (
	alignedTimeLayout = "2006-01-02 15:04:05.000"
	colLevelWidth     = 5  // DEBUG / INFO / WARN / ERROR
	colTraceWidth     = 16 // 16 位十六进制 trace_id，无 trace 时显示 "-"
	colSourceWidth    = 44 // 仓库相对路径（保留 IDE 可点击跳转能力），如 internal/redisyun/handler/handler.go:190
	colMsgWidth       = 24 // 事件名列宽
)

// AlignedHandler 按固定列宽输出结构化文本日志，并自动从 ctx 提取 trace_id。
type AlignedHandler struct {
	w      io.Writer
	mu     *sync.Mutex
	level  slog.Leveler
	attrs  []slog.Attr
	groups []string
}

// NewAlignedHandler 创建列对齐的 slog.Handler，输出格式为：
//
//	2026-12-10 14:53:38.099 | INFO  | 441bad9d00000001 | handler/handler.go:190     | device.logon             | macno=...
func NewAlignedHandler(w io.Writer, level slog.Leveler) *AlignedHandler {
	if level == nil {
		level = slog.LevelInfo
	}
	return &AlignedHandler{
		w:     w,
		mu:    &sync.Mutex{},
		level: level,
	}
}

func (h *AlignedHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.level.Level()
}

func (h *AlignedHandler) Handle(ctx context.Context, r slog.Record) error {
	traceID := TraceIDFromContext(ctx)
	if traceID == "" {
		traceID = "-"
	}
	source := shortSource(r.PC)

	var buf bytes.Buffer
	buf.Grow(256)

	buf.WriteString(r.Time.Format(alignedTimeLayout))
	buf.WriteString(" | ")
	writePadded(&buf, r.Level.String(), colLevelWidth)
	buf.WriteString(" | ")
	writePadded(&buf, traceID, colTraceWidth)
	buf.WriteString(" | ")
	writePadded(&buf, source, colSourceWidth)
	buf.WriteString(" | ")
	writePadded(&buf, r.Message, colMsgWidth)

	prefix := ""
	if len(h.groups) > 0 {
		prefix = strings.Join(h.groups, ".") + "."
	}

	firstAttr := true
	appendAttr := func(a slog.Attr) {
		a.Value = a.Value.Resolve()
		if a.Equal(slog.Attr{}) || a.Key == "trace_id" {
			return
		}
		if firstAttr {
			buf.WriteString(" | ")
			firstAttr = false
		} else {
			buf.WriteByte(' ')
		}
		buf.WriteString(prefix)
		buf.WriteString(a.Key)
		buf.WriteByte('=')
		writeAttrValue(&buf, a.Value)
	}

	for _, a := range h.attrs {
		appendAttr(a)
	}
	r.Attrs(func(a slog.Attr) bool {
		appendAttr(a)
		return true
	})
	buf.WriteByte('\n')

	h.mu.Lock()
	_, err := h.w.Write(buf.Bytes())
	h.mu.Unlock()
	return err
}

func (h *AlignedHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	cloned := make([]slog.Attr, len(h.attrs), len(h.attrs)+len(attrs))
	copy(cloned, h.attrs)
	cloned = append(cloned, attrs...)
	return &AlignedHandler{
		w:      h.w,
		mu:     h.mu,
		level:  h.level,
		attrs:  cloned,
		groups: h.groups,
	}
}

func (h *AlignedHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	cloned := make([]string, len(h.groups), len(h.groups)+1)
	copy(cloned, h.groups)
	cloned = append(cloned, name)
	return &AlignedHandler{
		w:      h.w,
		mu:     h.mu,
		level:  h.level,
		attrs:  h.attrs,
		groups: cloned,
	}
}

func shortSource(pc uintptr) string {
	if pc == 0 {
		return "-"
	}
	frame, _ := runtime.CallersFrames([]uintptr{pc}).Next()
	if frame.File == "" {
		return "-"
	}
	return trimSourcePath(frame.File) + ":" + strconv.Itoa(frame.Line)
}

func writePadded(buf *bytes.Buffer, s string, width int) {
	buf.WriteString(s)
	// 中文字符按 2 列宽估算，尽量保持中英文消息列对齐。
	visual := 0
	for _, r := range s {
		if r > 0x7F {
			visual += 2
		} else {
			visual++
		}
	}
	for i := visual; i < width; i++ {
		buf.WriteByte(' ')
	}
}

func writeAttrValue(buf *bytes.Buffer, v slog.Value) {
	switch v.Kind() {
	case slog.KindString:
		s := v.String()
		if needsQuote(s) {
			buf.WriteString(strconv.Quote(s))
		} else {
			buf.WriteString(s)
		}
	case slog.KindInt64:
		buf.WriteString(strconv.FormatInt(v.Int64(), 10))
	case slog.KindUint64:
		buf.WriteString(strconv.FormatUint(v.Uint64(), 10))
	case slog.KindBool:
		buf.WriteString(strconv.FormatBool(v.Bool()))
	case slog.KindFloat64:
		buf.WriteString(strconv.FormatFloat(v.Float64(), 'f', -1, 64))
	case slog.KindDuration:
		buf.WriteString(v.Duration().String())
	case slog.KindTime:
		buf.WriteString(v.Time().Format(alignedTimeLayout))
	default:
		s := fmt.Sprint(v.Any())
		if needsQuote(s) {
			buf.WriteString(strconv.Quote(s))
		} else {
			buf.WriteString(s)
		}
	}
}

func needsQuote(s string) bool {
	if s == "" {
		return true
	}
	for _, r := range s {
		if r <= ' ' || r == '"' || r == '=' || r == 0x7F {
			return true
		}
	}
	return false
}
