// 本文件验证 AsyncWriter 的并发写入排空、慢目标非阻塞防拖垮与 SetupLogger 关闭刷盘。
package logutil

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestAsyncWriterDrainOnClose 验证并发写入万条日志后 Close 能 100% 排空且支持重复关闭。
func TestAsyncWriterDrainOnClose(t *testing.T) {
	var dst syncBuffer
	w := NewAsyncWriter(&dst, 16384, 64<<10, 50*time.Millisecond)

	const (
		goroutines = 8
		perRoutine = 500
	)
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < perRoutine; i++ {
				line := fmt.Sprintf("g=%d i=%d\n", gid, i)
				if _, err := w.Write([]byte(line)); err != nil {
					t.Errorf("写入失败: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	if err := w.Close(); err != nil {
		t.Fatalf("首次 Close 失败: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("重复 Close 失败: %v", err)
	}
	if _, err := w.Write([]byte("after-close\n")); err == nil {
		t.Fatal("Close 后继续 Write 应返回错误")
	}

	gotLines := strings.Count(dst.String(), "\n")
	wantLines := goroutines * perRoutine
	if gotLines != wantLines {
		t.Fatalf("排空后行数 = %d，期望 %d", gotLines, wantLines)
	}
}

type blockingWriter struct {
	gate chan struct{}
	dst  syncBuffer
}

func (b *blockingWriter) Write(p []byte) (int, error) {
	<-b.gate
	return b.dst.Write(p)
}

// TestAsyncWriterNonBlockingAndDropNotice 验证底层 IO 卡住时业务 Write 仍立即返回，满队丢弃后输出汇总告警。
func TestAsyncWriterNonBlockingAndDropNotice(t *testing.T) {
	bw := &blockingWriter{gate: make(chan struct{})}
	w := NewAsyncWriter(bw, 4, 16, 10*time.Millisecond)

	start := time.Now()
	for i := 0; i < 50; i++ {
		if _, err := w.Write([]byte("0123456789abcdef0123456789abcdef\n")); err != nil {
			t.Fatalf("Write 失败: %v", err)
		}
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("慢 IO 场景下异步 Write 阻塞过久: %v", elapsed)
	}

	// 放行底层 writer，随后 Close 排空并核对丢弃汇总提示。
	close(bw.gate)
	_ = w.Close()

	out := bw.dst.String()
	if !strings.Contains(out, "log.async_dropped") {
		t.Fatalf("队列溢出后期望输出 log.async_dropped 告警，实际输出:\n%s", out)
	}
}

// TestSetupLoggerAsyncFlushesOnDailyClose 验证 SetupLogger 异步写入后调用 daily.Close() 会将全部含 trace_id 的日志刷盘。
func TestSetupLoggerAsyncFlushesOnDailyClose(t *testing.T) {
	dir := t.TempDir()
	logger, daily := SetupLogger(dir, "asynctest", slog.LevelInfo, 15)
	if daily == nil {
		t.Fatal("期望返回非空 DailyFileWriter")
	}
	logPath := daily.CurrentFilePath()

	ctx := WithTraceID(context.Background(), "aabbccdd00000001")
	for i := 0; i < 100; i++ {
		logger.InfoContext(ctx, "device.logon", "seq", i)
	}
	if err := daily.Close(); err != nil {
		t.Fatalf("daily.Close 失败: %v", err)
	}

	raw, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("读取日志文件失败: %v", err)
	}
	content := string(raw)
	if !strings.Contains(content, "aabbccdd00000001") {
		t.Fatalf("日志文件缺少 trace_id: %s", content)
	}
	if count := strings.Count(content, "device.logon"); count != 100 {
		t.Fatalf("刷盘后 device.logon 条数 = %d，期望 100", count)
	}
}
