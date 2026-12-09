// 本文件为转发日志保留原始打印位置。
package logutil

import (
	"context"
	"log/slog"
	"runtime"
	"strings"
	"time"
)

// FromCaller 记录调用方的位置，并跳过依赖库的日志转发层。
func FromCaller(ctx context.Context, logger *slog.Logger, level slog.Level, message string, attrs ...any) {
	handler := logger.Handler()
	if !handler.Enabled(ctx, level) {
		return
	}

	var pcs [4]uintptr
	// 跳过 runtime.Callers、FromCaller 和调用它的适配方法。
	n := runtime.Callers(3, pcs[:])
	var source uintptr
	for _, pc := range pcs[:n] {
		source = pc
		frame, _ := runtime.CallersFrames([]uintptr{pc}).Next()
		if !strings.HasPrefix(frame.Function, "github.com/panjf2000/gnet/v2/pkg/logging.") &&
			frame.Function != "github.com/redis/go-redis/v9/internal.(*atomicLogger).Printf" {
			break
		}
	}

	record := slog.NewRecord(time.Now(), level, message, source)
	record.Add(attrs...)
	_ = handler.Handle(ctx, record)
}
