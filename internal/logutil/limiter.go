// 本文件在多个组件之间共享日志限频状态。
// 网关业务日志也在此按事件名限频。
package logutil

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// Limiter 在多个组件之间共享按事件名限频的日志状态。
type Limiter struct {
	*slog.Logger
	mu   sync.Mutex
	last map[string]time.Time
}

// NewLimiter 使用已有日志器创建各组件共享的限频状态。
func NewLimiter(logger *slog.Logger) *Limiter {
	return &Limiter{Logger: logger, last: make(map[string]time.Time)}
}

// Limited 对高频错误按事件名限频，保留每次输出对应的连接或数据包上下文。
func (l *Limiter) Limited(level slog.Level, event string, attrs ...any) {
	l.LimitedContext(context.Background(), level, event, attrs...)
}

// LimitedContext 在按事件名限频的同时透传 ctx（用于自动附带 trace_id）。
func (l *Limiter) LimitedContext(ctx context.Context, level slog.Level, event string, attrs ...any) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !l.Logger.Enabled(ctx, level) {
		return
	}
	now := time.Now()
	l.mu.Lock()
	if now.Sub(l.last[event]) < time.Second {
		l.mu.Unlock()
		return
	}
	l.last[event] = now
	l.mu.Unlock()
	FromCaller(ctx, l.Logger, level, event, attrs...)
}
