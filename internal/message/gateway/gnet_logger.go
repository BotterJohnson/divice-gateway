// 本文件将 gnet 日志接入网关的文本日志。
package gateway

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"gateway-szld/internal/logutil"
)

type gnetLogger struct{ *slog.Logger }

func (l gnetLogger) Debugf(format string, args ...any) {
	logutil.FromCaller(context.Background(), l.Logger, slog.LevelDebug, fmt.Sprintf(format, args...))
}

func (l gnetLogger) Infof(format string, args ...any) {
	logutil.FromCaller(context.Background(), l.Logger, slog.LevelInfo, fmt.Sprintf(format, args...))
}

func (l gnetLogger) Warnf(format string, args ...any) {
	logutil.FromCaller(context.Background(), l.Logger, slog.LevelWarn, fmt.Sprintf(format, args...))
}

func (l gnetLogger) Errorf(format string, args ...any) {
	logutil.FromCaller(context.Background(), l.Logger, slog.LevelError, fmt.Sprintf(format, args...))
}

// Fatalf 记下 gnet 的致命错误后结束进程，保留框架对 Fatalf 的约定。
func (l gnetLogger) Fatalf(format string, args ...any) {
	logutil.FromCaller(context.Background(), l.Logger, slog.LevelError, fmt.Sprintf(format, args...), "fatal", true)
	os.Exit(1)
}
