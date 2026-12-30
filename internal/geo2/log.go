package geo2

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"gateway-szld/internal/logutil"
)

type Logger struct {
	TokenDir string
	writer   *logutil.DailyFileWriter
	async    *logutil.AsyncWriter
	replacer atomic.Pointer[strings.Replacer]
}

// NewLogger 复用按天轮转和清理的文件写入器。
func NewLogger(dir string, days int) (*Logger, error) {
	w, err := logutil.NewDailyFileWriter(dir, "geo2", days)
	if err != nil {
		return nil, err
	}
	return &Logger{writer: w, async: logutil.NewAsyncWriter(w, 256, 32<<10, 200*time.Millisecond)}, nil
}

// SetSecrets 配置需从日志文本中剔除的凭证原文（空串自动忽略）。
func (l *Logger) SetSecrets(secrets ...string) {
	if l == nil {
		return
	}
	pairs := make([]string, 0, len(secrets)*2)
	for _, s := range secrets {
		if s != "" {
			pairs = append(pairs, s, "[已排除凭证]")
		}
	}
	l.replacer.Store(strings.NewReplacer(pairs...))
}

// Write 序列化单条 JSON 事件并异步入队，任何错误均不向业务路径传播。
func (l *Logger) Write(event string, fields ...slog.Attr) {
	if l == nil {
		return
	}
	attrs := make(map[string]any, len(fields))
	for _, f := range fields {
		attrs[f.Key] = f.Value.Any()
	}
	line, err := json.Marshal(map[string]any{"time": time.Now(), "event": event, "fields": attrs})
	if err != nil {
		return
	}
	if l.TokenDir != "" {
		for _, name := range []string{"command.token", "callback.token"} {
			if value := readTokenFile(l.TokenDir, name, ""); value != "" {
				line = bytes.ReplaceAll(line, []byte(value), []byte("[已排除凭证]"))
			}
		}
	}
	if r := l.replacer.Load(); r != nil {
		line = []byte(r.Replace(string(line)))
	}
	_, _ = l.async.Write(append(line, '\n'))
}

// Close 等待日志排空后再关文件。
func (l *Logger) Close() error {
	if l == nil {
		return nil
	}
	_ = l.async.Close()
	return l.writer.Close()
}
