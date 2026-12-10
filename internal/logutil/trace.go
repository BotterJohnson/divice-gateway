// 本文件提供全链路 trace_id 生成与透传、slog 上下文注入及短 source 路径格式化。
package logutil

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

type (
	traceIDKey      struct{}
	traceStartKey   struct{}
	traceTrackerKey struct{}
)

var (
	tracePrefix = initTracePrefix()
	traceSeq    atomic.Uint32
)

func initTracePrefix() uint32 {
	var b [4]byte
	if _, err := rand.Read(b[:]); err == nil {
		return binary.BigEndian.Uint32(b[:])
	}
	return 0x5A1D0001
}

// NewTraceID 生成 16 位十六进制全链路追踪 ID（进程随机前缀 + 原子递增序号，零锁零系统调用）。
func NewTraceID() string {
	seq := traceSeq.Add(1)
	return fmt.Sprintf("%08x%08x", tracePrefix, seq)
}

// WithTraceID 将 trace_id 写入上下文，供下游业务、Redis 与异步回调共享。
func WithTraceID(ctx context.Context, traceID string) context.Context {
	if traceID == "" {
		return ctx
	}
	return context.WithValue(ctx, traceIDKey{}, traceID)
}

// TraceIDFromContext 从上下文读取 trace_id，不存在时返回空字符串。
func TraceIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(traceIDKey{}).(string)
	return id
}

// WithTraceStart 记录整条请求链路的起始时间（通常为 UDP 收包时刻），供后续阶段计算端到端总耗时。
func WithTraceStart(ctx context.Context, start time.Time) context.Context {
	if start.IsZero() {
		return ctx
	}
	return context.WithValue(ctx, traceStartKey{}, start)
}

// TraceStartFromContext 从上下文读取链路起始时间，未设置时返回零值。
func TraceStartFromContext(ctx context.Context) time.Time {
	if ctx == nil {
		return time.Time{}
	}
	t, _ := ctx.Value(traceStartKey{}).(time.Time)
	return t
}

// TraceTracker 跟踪单条 UDP 请求（同步处理 + 所有异步回调）的完整生命周期，
// 在最后一个环节结束时输出一条带 total_cost 的 trace.done 汇总日志。
type TraceTracker struct {
	logger           *slog.Logger
	ctx              context.Context
	start            time.Time
	pending          atomic.Int32
	replies          atomic.Int32
	udpCostNS        atomic.Int64
	callbacksOK      atomic.Int32
	callbacksFail    atomic.Int32
	callbacksDropped atomic.Int32
}

// NewTraceTracker 创建链路计时器，初始引用计数为 1（代表同步 UDP 处理阶段）。
func NewTraceTracker(logger *slog.Logger, ctx context.Context, start time.Time) *TraceTracker {
	t := &TraceTracker{
		logger: logger,
		ctx:    ctx,
		start:  start,
	}
	t.pending.Store(1)
	return t
}

// WithTraceTracker 将 TraceTracker 写入上下文，供下游异步任务挂接。
func WithTraceTracker(ctx context.Context, tracker *TraceTracker) context.Context {
	if tracker == nil {
		return ctx
	}
	return context.WithValue(ctx, traceTrackerKey{}, tracker)
}

// TraceTrackerFromContext 从上下文获取 TraceTracker，不存在时返回 nil。
func TraceTrackerFromContext(ctx context.Context) *TraceTracker {
	if ctx == nil {
		return nil
	}
	t, _ := ctx.Value(traceTrackerKey{}).(*TraceTracker)
	return t
}

// AddCallback 在投递异步回调前增加引用计数。
func (t *TraceTracker) AddCallback() {
	if t == nil {
		return
	}
	t.pending.Add(1)
}

// RecordCallbackDropped 记录被丢弃的回调（未进入异步执行，不增加引用计数）。
func (t *TraceTracker) RecordCallbackDropped() {
	if t == nil {
		return
	}
	t.callbacksDropped.Add(1)
}

// CancelCallback 在已 AddCallback 但入队失败时回滚计数并记为丢弃。
func (t *TraceTracker) CancelCallback() {
	if t == nil {
		return
	}
	t.callbacksDropped.Add(1)
	t.release()
}

// FinishCallback 标记一条异步回调执行结束。
func (t *TraceTracker) FinishCallback(succeeded bool) {
	if t == nil {
		return
	}
	if succeeded {
		t.callbacksOK.Add(1)
	} else {
		t.callbacksFail.Add(1)
	}
	t.release()
}

// FinishUDP 标记同步 UDP 收包处理与回包结束。
func (t *TraceTracker) FinishUDP(replies int, udpCost time.Duration) {
	if t == nil {
		return
	}
	t.replies.Store(int32(replies))
	t.udpCostNS.Store(int64(udpCost))
	t.release()
}

func (t *TraceTracker) release() {
	if t.pending.Add(-1) != 0 {
		return
	}
	if t.logger == nil || !t.logger.Enabled(t.ctx, slog.LevelDebug) {
		return
	}
	t.logger.InfoContext(t.ctx, "trace.done",
		"total_cost", time.Since(t.start),
		"udp_cost", time.Duration(t.udpCostNS.Load()),
		"replies", t.replies.Load(),
		"cb_ok", t.callbacksOK.Load(),
		"cb_fail", t.callbacksFail.Load(),
		"cb_drop", t.callbacksDropped.Load(),
	)
}

// ShortSourceReplaceAttr 将 slog 的 source 字段由绝对路径缩短为仓库相对路径（如 internal/redisyun/handler/handler.go），
// 既去掉冗长的本地盘符/目录前缀，又保留 IDE 控制台点击跳转到源码行号的能力。
func ShortSourceReplaceAttr(_ []string, a slog.Attr) slog.Attr {
	if a.Key != slog.SourceKey {
		return a
	}
	src, ok := a.Value.Any().(*slog.Source)
	if !ok || src == nil || src.File == "" {
		return a
	}
	src.File = trimSourcePath(src.File)
	return a
}

// trimSourcePath 优先截取从 internal/ 或 cmd/ 开始的仓库相对路径，便于 IDE 识别可点击文件链接。
func trimSourcePath(file string) string {
	slash := filepath.ToSlash(file)
	for _, anchor := range []string{"/internal/", "/cmd/", "/pkg/"} {
		if idx := strings.LastIndex(slash, anchor); idx >= 0 {
			return slash[idx+1:]
		}
	}
	parts := strings.Split(slash, "/")
	if len(parts) >= 2 {
		return parts[len(parts)-2] + "/" + parts[len(parts)-1]
	}
	return parts[len(parts)-1]
}

// traceHandler 包装底层 slog.Handler，自动把 ctx 中的 trace_id 前置写入每条日志。
type traceHandler struct {
	base slog.Handler
}

// NewTraceHandler 返回会自动注入 ctx 中 trace_id 的 slog.Handler。
func NewTraceHandler(base slog.Handler) slog.Handler {
	return &traceHandler{base: base}
}

func (h *traceHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.base.Enabled(ctx, level)
}

func (h *traceHandler) Handle(ctx context.Context, r slog.Record) error {
	id := TraceIDFromContext(ctx)
	if id == "" {
		return h.base.Handle(ctx, r)
	}
	cloned := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	cloned.AddAttrs(slog.String("trace_id", id))
	r.Attrs(func(a slog.Attr) bool {
		if a.Key != "trace_id" {
			cloned.AddAttrs(a)
		}
		return true
	})
	return h.base.Handle(ctx, cloned)
}

func (h *traceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &traceHandler{base: h.base.WithAttrs(attrs)}
}

func (h *traceHandler) WithGroup(name string) slog.Handler {
	return &traceHandler{base: h.base.WithGroup(name)}
}
