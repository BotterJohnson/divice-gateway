package logutil

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDailyFileWriterRotateAndRetention(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested", "log")
	day1 := time.Date(2026, 12, 10, 10, 0, 0, 0, time.Local)
	current := day1

	// 预先放入一份 20 天前的过期日志、一份 14 天前的保留日志、一份无关脚本文件
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("创建测试目录失败: %v", err)
	}
	expiredFile := filepath.Join(dir, "redisyun-2026-11-20.log")
	keepFile := filepath.Join(dir, "redisyun-2026-11-26.log")
	scriptFile := filepath.Join(dir, "cleanup_logs.sh")
	for _, p := range []string{expiredFile, keepFile, scriptFile} {
		if err := os.WriteFile(p, []byte("test"), 0o644); err != nil {
			t.Fatalf("写入预置文件 %s 失败: %v", p, err)
		}
	}

	w := &DailyFileWriter{
		dir:           dir,
		prefix:        "redisyun",
		retentionDays: 15,
		nowFn:         func() time.Time { return current },
	}
	t.Cleanup(func() { _ = w.Close() })

	if _, err := w.Write([]byte("line-day1\n")); err != nil {
		t.Fatalf("写入第 1 天日志失败: %v", err)
	}

	// 验证当天文件自动创建、过期日志被删、15 天内日志和脚本文件均保留
	day1File := filepath.Join(dir, "redisyun-2026-12-10.log")
	if _, err := os.Stat(day1File); err != nil {
		t.Fatalf("未自动创建当天日志文件 %s: %v", day1File, err)
	}
	if _, err := os.Stat(expiredFile); !os.IsNotExist(err) {
		t.Fatalf("超过 15 天的过期日志未被清理: %s", expiredFile)
	}
	if _, err := os.Stat(keepFile); err != nil {
		t.Fatalf("15 天内的日志不应被删除: %s", keepFile)
	}
	if _, err := os.Stat(scriptFile); err != nil {
		t.Fatalf("非日志文件不应被删除: %s", scriptFile)
	}

	// 模拟跨天到 2026-12-11，自动切换到新文件
	current = day1.AddDate(0, 0, 1)
	if _, err := w.Write([]byte("line-day2\n")); err != nil {
		t.Fatalf("写入第 2 天日志失败: %v", err)
	}
	day2File := filepath.Join(dir, "redisyun-2026-12-11.log")
	b2, err := os.ReadFile(day2File)
	if err != nil || !strings.Contains(string(b2), "line-day2") {
		t.Fatalf("跨天日志未写入新文件 %s: content=%q err=%v", day2File, string(b2), err)
	}
	// 跨天后 2026-11-26 距 2026-12-11 已满 15 天（保留 11-27..12-11 共 15 天），应被自动清理
	if _, err := os.Stat(keepFile); !os.IsNotExist(err) {
		t.Fatalf("跨天后过期日志 %s 应被清理", keepFile)
	}
}
