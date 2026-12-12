// 本文件验证回调异常识别和敏感信息保护。
package logutil

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestSuppressionCount 验证不同事件互不影响，重复量在下一次输出时展示。
func TestSuppressionCount(t *testing.T) {
	var b bytes.Buffer
	logs := NewLimiter(slog.New(slog.NewTextHandler(&b, nil)))
	for range 3 {
		logs.Limited(slog.LevelWarn, "retry")
	}
	logs.Limited(slog.LevelError, "failed")
	logs.last["retry"] = time.Now().Add(-2 * time.Second)
	logs.Limited(slog.LevelWarn, "retry")
	if strings.Count(b.String(), "msg=retry") != 2 || !strings.Contains(b.String(), "msg=retry suppressed=2") || !strings.Contains(b.String(), "msg=failed") {
		t.Fatal(b.String())
	}
}

// TestCallbackDiagnostics 覆盖数字、字符串、空响应和超长响应。
func TestCallbackDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		body string
		warn bool
	}{
		{`{"code":0,"msg":"private"}`, true}, {`{"code":"0"}`, true}, {`{"code":-1}`, true}, {`{"success":false}`, true},
		{`{"code":"1"}`, false}, {"", false}, {"OK", false}, {`{"data":{"code":0}}`, false}, {strings.Repeat(" ", 4096) + `{"code":0}`, false},
	} {
		var buf bytes.Buffer
		logs := NewLimiter(slog.New(slog.NewTextHandler(&buf, nil)))
		resp := &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(tc.body))}
		logs.ObserveCallback(t.Context(), resp, "start", "evt", "data%5Bmacno%5D=123&sign=private")
		line := buf.String()
		if strings.Contains(line, "private") || tc.warn != strings.Contains(line, "level=WARN msg=callback.business_failed") || (tc.warn && !strings.Contains(line, "macno=123")) {
			t.Fatalf("warn=%t log=%q", tc.warn, line)
		}
	}
}
