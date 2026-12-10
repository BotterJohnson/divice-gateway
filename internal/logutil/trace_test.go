package logutil

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
)

func TestTraceHandlerAndShortSource(t *testing.T) {
	var buf bytes.Buffer
	base := slog.NewTextHandler(&buf, &slog.HandlerOptions{
		Level:       slog.LevelDebug,
		AddSource:   true,
		ReplaceAttr: ShortSourceReplaceAttr,
	})
	logger := slog.New(NewTraceHandler(base))
	limiter := NewLimiter(logger)

	traceID := NewTraceID()
	if len(traceID) != 16 {
		t.Fatalf("trace_id 长度应为 16，实际=%q", traceID)
	}
	ctx := WithTraceID(context.Background(), traceID)

	logger.InfoContext(ctx, "device.logon", "macno", "0866663067140622")
	limiter.LimitedContext(ctx, slog.LevelWarn, "packet.logon_short", "macno", "0866663067140622")

	out := buf.String()
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 2 {
		t.Fatalf("期望输出 2 行日志，实际=%d:\n%s", len(lines), out)
	}
	for i, line := range lines {
		if !strings.Contains(line, "trace_id="+traceID) {
			t.Fatalf("第 %d 行缺少 trace_id=%s: %s", i+1, traceID, line)
		}
		if !strings.Contains(line, "source=internal/logutil/trace_test.go:") {
			t.Fatalf("第 %d 行 source 未缩短为仓库相对路径: %s", i+1, line)
		}
		if strings.Contains(line, "gateway-szld") {
			t.Fatalf("第 %d 行 source 仍包含全路径前缀: %s", i+1, line)
		}
	}
}

func TestAlignedHandlerFormat(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(NewAlignedHandler(&buf, slog.LevelDebug))
	limiter := NewLimiter(logger)

	traceID := NewTraceID()
	ctx := WithTraceID(context.Background(), traceID)

	logger.Info("redisyun.started", "udp_addr", "0.0.0.0:7518")
	logger.DebugContext(ctx, "udp.packet_received", "len", 66)
	limiter.LimitedContext(ctx, slog.LevelWarn, "callback.post_failed", "event", "logon")

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("期望 3 行日志，实际=%d:\n%s", len(lines), buf.String())
	}
	// 验证所有行的管道分隔符 '|' 所在列位置一致（时间、级别、trace_id、source、msg 全部纵向对齐）
	refCols := pipeIndices(lines[0])
	if len(refCols) < 5 {
		t.Fatalf("日志格式缺少列分隔符: %s", lines[0])
	}
	for i := 1; i < len(lines); i++ {
		cols := pipeIndices(lines[i])
		if len(cols) < 5 {
			t.Fatalf("第 %d 行缺少列分隔符: %s", i+1, lines[i])
		}
		for c := 0; c < 5; c++ {
			if cols[c] != refCols[c] {
				t.Fatalf("第 %d 行第 %d 个分隔符未对齐 (got=%d want=%d):\n%s", i+1, c, cols[c], refCols[c], buf.String())
			}
		}
	}
	t.Logf("对齐效果预览:\n%s", buf.String())
}

func pipeIndices(s string) []int {
	var out []int
	for i := 0; i < len(s); i++ {
		if s[i] == '|' {
			out = append(out, i)
		}
	}
	return out
}
