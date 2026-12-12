// 本文件为设备回调提供限长响应诊断，不参与投递和重试决策。
package logutil

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
)

// ObserveCallback 只记录明确的业务失败信号，不把响应正文、签名和完整 URL 写入告警。
func (l *Limiter) ObserveCallback(ctx context.Context, resp *http.Response, event, eventID, form string) {
	const limit = 4096
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	var name string
	var result struct {
		Code    json.RawMessage `json:"code"`
		Success *bool           `json:"success"`
	}
	switch {
	case resp.StatusCode >= 400:
		// redisyun 已有带重试次数的状态日志。
		if event != "swooleyun" {
			return
		}
		name = "callback.http_status"
	case err != nil:
		name = "callback.response_read_failed"
	case len(body) > limit || len(body) == 0 || json.Unmarshal(body, &result) != nil:
		return
	case string(result.Code) == "0" || string(result.Code) == `"0"` || string(result.Code) == "-1" || string(result.Code) == `"-1"` || (result.Success != nil && !*result.Success):
		name = "callback.business_failed"
	default:
		return
	}
	fields, _ := url.ParseQuery(form)
	macno := fields.Get("macno")
	if macno == "" {
		macno = fields.Get("data[macno]")
	}
	host := ""
	if resp.Request != nil && resp.Request.URL != nil {
		host = resp.Request.URL.Hostname()
	}
	attrs := []any{"event", event, "event_id", eventID, "macno", macno, "host", host, "status", resp.StatusCode}
	if name == "callback.business_failed" {
		reason := "success_false"
		if result.Success == nil || *result.Success {
			reason = "code_" + strings.Trim(string(result.Code), `"`)
		}
		attrs = append(attrs, "reason", reason)
	}
	l.LimitedContext(ctx, slog.LevelWarn, name, attrs...)
}
