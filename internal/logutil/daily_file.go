// 本文件实现按日期滚动的本地日志文件写入器，支持自动建目录、跨天切分与按天数清理过期日志。
package logutil

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const dateLayout = "2006-01-02"

// DailyFileWriter 按天（YYYY-MM-DD）自动切分日志文件，文件或目录不存在时自动创建。
type DailyFileWriter struct {
	dir           string
	prefix        string
	retentionDays int
	nowFn         func() time.Time

	mu          sync.Mutex
	currentDate string
	file        *os.File
	onClose     func() error // 由 SetupLogger 挂载，关闭文件前先排空并刷盘异步日志队列。
}

// NewDailyFileWriter 创建按日期滚动的日志文件写入器，并在启动时执行一次过期日志清理。
// 文件名格式为 <dir>/<prefix>-YYYY-MM-DD.log；retentionDays <= 0 时不自动清理旧日志。
func NewDailyFileWriter(dir, prefix string, retentionDays int) (*DailyFileWriter, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, fmt.Errorf("日志目录不能为空")
	}
	if strings.TrimSpace(prefix) == "" {
		prefix = "app"
	}
	w := &DailyFileWriter{
		dir:           dir,
		prefix:        prefix,
		retentionDays: retentionDays,
		nowFn:         time.Now,
	}
	if err := w.rotateLocked(w.nowFn()); err != nil {
		return nil, err
	}
	return w, nil
}

// Write 将日志写入当天的日志文件；跨天或文件被外部移走/未打开时自动重建。
func (w *DailyFileWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	now := w.nowFn()
	today := now.Format(dateLayout)
	if w.file == nil || w.currentDate != today {
		if err := w.rotateLocked(now); err != nil {
			return 0, err
		}
	}
	return w.file.Write(p)
}

// Close 先排空关联的异步日志缓冲（若有），再关闭当前打开的日志文件。
func (w *DailyFileWriter) Close() error {
	w.mu.Lock()
	fn := w.onClose
	w.onClose = nil
	w.mu.Unlock()

	var drainErr error
	if fn != nil {
		// 必须在无锁状态下执行，以便异步写入器把剩余日志写进 DailyFileWriter.Write。
		drainErr = fn()
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return drainErr
	}
	closeErr := w.file.Close()
	w.file = nil
	if drainErr != nil {
		return drainErr
	}
	return closeErr
}

// CurrentFilePath 返回当前写入的日志文件路径。
func (w *DailyFileWriter) CurrentFilePath() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.currentDate == "" {
		return ""
	}
	return filepath.Join(w.dir, fmt.Sprintf("%s-%s.log", w.prefix, w.currentDate))
}

func (w *DailyFileWriter) rotateLocked(now time.Time) error {
	if err := os.MkdirAll(w.dir, 0o755); err != nil {
		return fmt.Errorf("创建日志目录 %q 失败: %w", w.dir, err)
	}
	today := now.Format(dateLayout)
	path := filepath.Join(w.dir, fmt.Sprintf("%s-%s.log", w.prefix, today))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("打开日志文件 %q 失败: %w", path, err)
	}
	if w.file != nil {
		_ = w.file.Close()
	}
	w.file = f
	w.currentDate = today

	if w.retentionDays > 0 {
		_, _ = CleanupDailyLogs(w.dir, w.prefix, w.retentionDays, now)
	}
	return nil
}

// CleanupDailyLogs 清理 <dir> 中超过 retentionDays 天的 <prefix>-YYYY-MM-DD.log 文件，返回实际删除数量。
// 仅按文件名中的日期判断并删除匹配前缀的 .log 文件，不会误删目录内脚本或其他文件。
func CleanupDailyLogs(dir, prefix string, retentionDays int, now time.Time) (int, error) {
	if retentionDays <= 0 {
		return 0, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}

	// 保留最近 retentionDays 天（含今天），例如 retentionDays=15 时保留今天及过去 14 天。
	todayMidnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	cutoff := todayMidnight.AddDate(0, 0, -(retentionDays - 1))

	filePrefix := prefix + "-"
	const suffix = ".log"
	removed := 0
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, filePrefix) || !strings.HasSuffix(name, suffix) {
			continue
		}
		dateStr := strings.TrimSuffix(strings.TrimPrefix(name, filePrefix), suffix)
		fileDate, err := time.ParseInLocation(dateLayout, dateStr, now.Location())
		if err != nil {
			continue
		}
		if fileDate.Before(cutoff) {
			if err := os.Remove(filepath.Join(dir, name)); err == nil {
				removed++
			}
		}
	}
	return removed, nil
}

// SetupLogger 统一初始化带列对齐和按天落盘的 slog.Logger（供 message 与 redisyun 共用）。
// 若 dir 非空，日志经异步批量缓冲同时写入 stderr 与 <dir>/<prefix>-YYYY-MM-DD.log，
// 并在启动/跨天时自动清理超期日志；调用方退出前必须 defer daily.Close() 以排空缓冲。
func SetupLogger(dir, prefix string, level slog.Level, retentionDays int) (*slog.Logger, *DailyFileWriter) {
	var output io.Writer = os.Stderr
	var daily *DailyFileWriter
	if strings.TrimSpace(dir) != "" {
		w, err := NewDailyFileWriter(dir, prefix, retentionDays)
		if err != nil {
			slog.Error("初始化按日期日志文件失败，将仅输出到标准错误", "log_dir", dir, "prefix", prefix, "error", err)
		} else {
			daily = w
			async := NewAsyncWriter(io.MultiWriter(os.Stderr, w), 0, 0, 0)
			daily.onClose = async.Close
			output = async
		}
	}
	logger := slog.New(NewAlignedHandler(output, level))
	if daily != nil {
		logger.Info("日志文件已就绪", "path", daily.CurrentFilePath(), "retention_days", retentionDays)
	}
	return logger, daily
}
