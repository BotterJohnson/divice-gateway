// 本文件验证设备应答和 HTTP 业务结果日志。
package api

import (
	"bytes"
	"context"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gateway-szld/internal/logutil"
	"gateway-szld/internal/redisclient"
	"gateway-szld/internal/swooleyun/store"
	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
)

// TestTerminalOfflineDiagnostics 验证未打开页面和心跳过期的日志级别不同。
func TestTerminalOfflineDiagnostics(t *testing.T) {
	mr := miniredis.RunT(t)
	db, err := redisclient.NewRedisUtil(t.Context(), redisclient.RedisConfig{Addr: mr.Addr()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var b bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&b, &slog.HandlerOptions{Level: slog.LevelDebug}))
	h := &Handler{store: store.NewStore(db, time.Second), logger: logger, logs: logutil.NewLimiter(logger)}
	r := NewRouter(h, logger)
	for _, reason := range []string{"binding_missing", "binding_expired"} {
		b.Reset()
		if reason == "binding_expired" {
			if err := mr.Set("cbd_123", `{"fd":1,"time":1}`); err != nil {
				t.Fatal(err)
			}
		}
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", "/api/shouhuojictl/sendmessage?udid=cbd_123", nil))
		if w.Code != 200 || !strings.Contains(w.Body.String(), `"code":0`) || !strings.Contains(b.String(), "offline_reason="+reason) || strings.Contains(b.String(), "level=WARN") != (reason == "binding_expired") {
			t.Fatalf("%s %s", w.Body.String(), b.String())
		}
	}
}

// TestAckDiagnostics 区分正常等待、超时、格式错误、取消和应答成功。
func TestAckDiagnostics(t *testing.T) {
	mr := miniredis.RunT(t)
	db, err := redisclient.NewRedisUtil(t.Context(), redisclient.RedisConfig{Addr: mr.Addr()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var b bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&b, &slog.HandlerOptions{Level: slog.LevelDebug}))
	h := &Handler{store: store.NewStore(db, time.Second), logger: logger, logs: logutil.NewLimiter(logger)}
	for _, tc := range []struct{ key, value, event string }{
		{"09C002", "", "INFO msg=stop.wait_empty"}, {"09CB", "", "WARN msg=ack.timeout"}, {"09C8", "bad", "ERROR msg=ack.lookup_failed"}, {"09C6", `{"value":1}`, "DEBUG msg=ack.received"}, {"cancel", "", "INFO msg=ack.canceled"},
	} {
		b.Reset()
		key := "123:" + tc.key
		if tc.value != "" {
			if err := mr.Set(key, tc.value); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		if tc.key == "cancel" {
			cancel()
		}
		ack := h.pollRedisReply(ctx, key, 100*time.Millisecond, 5*time.Millisecond, nil)
		cancel()
		if (ack != nil) != (tc.key == "09C6") || !strings.Contains(b.String(), tc.event) || !strings.Contains(b.String(), "macno=123") {
			t.Fatalf("%s: %s", tc.key, b.String())
		}
	}
}

// TestBusinessFailureLog 确保 HTTP 200 的拒单有独立告警，响应保持原格式。
func TestBusinessFailureLog(t *testing.T) {
	var b bytes.Buffer
	r := gin.New()
	r.Use(traceAndAccessLogMiddleware(slog.New(slog.NewTextHandler(&b, nil))))
	r.POST("/", func(c *gin.Context) { c.Set("macno", "123"); writeJSON(c, 0, "", "设备不在线") })
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest("POST", "/", nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"code":0`) || !strings.Contains(b.String(), "http.business_failed") || !strings.Contains(b.String(), "business_code=0") {
		t.Fatal(b.String(), w.Body.String())
	}
}
