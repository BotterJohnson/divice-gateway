package callback

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gateway-szld/internal/redisyun/store"
)

// TestLocationResponse 校验业务回执，防止 HTTP 200 的错误页或其他任务的回执误删待投记录。
func TestLocationResponse(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		want   error
	}{
		{200, `{"code":1,"data":{"result":"changed","event_id":"aa"}}`, nil},
		{200, `{"code":1,"data":{"result":"unchanged","event_id":"aa"}}`, nil},
		{200, `{"code":1,"data":{"result":"stale","event_id":"aa"}}`, errLocationStale},
		{200, `{"code":0,"data":{"result":"changed","event_id":"aa"}}`, errLocationAck},
		{200, `{"code":1,"data":{"result":"unknown","event_id":"aa"}}`, errLocationAck},
		{200, `{"code":1,"data":{"result":"changed","event_id":"bb"}}`, errLocationAck},
		{503, `{"code":1,"data":{"result":"changed","event_id":"aa"}}`, errLocationAck},
		{200, "<html>", errLocationAck},
		{200, strings.Repeat(" ", 4097) + `{"code":1,"data":{"result":"changed","event_id":"aa"}}`, errLocationAck},
	} {
		resp := &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(tc.body))}
		if got := checkLocationResponse(resp, "aa"); got != tc.want {
			t.Fatalf("status=%d got=%v want=%v", tc.status, got, tc.want)
		}
	}
}

type locationTransport struct {
	t     *testing.T
	calls atomic.Int32
}

// RoundTrip 用进程内桩依次返回重定向、业务失败、成功和过时，检查密钥只发到配置的固定地址。
func (rt *locationTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.String() != "https://example.test/api/device_location/report" || r.Header.Get("X-Location-Token") != strings.Repeat("x", 32) || r.Method != "POST" {
		rt.t.Error("定位目标或凭据异常")
	}
	response := &http.Response{StatusCode: 200, Header: make(http.Header), Request: r}
	body := `{"code":0}`
	switch rt.calls.Add(1) {
	case 1:
		response.StatusCode = 307
		response.Header.Set("Location", "https://redirect.invalid")
	case 3:
		body = `{"code":1,"data":{"result":"changed","event_id":"first"}}`
	case 4:
		body = `{"code":1,"data":{"result":"stale","event_id":"second"}}`
	}
	response.Body = io.NopCloser(strings.NewReader(body))
	return response, nil
}

// TestLocationOutbox 真实运行投递协程，检查失败退避、死信和定位缓存的最终确认。
func TestLocationOutbox(t *testing.T) {
	e := newOutboxEnv(t)
	e.cfg.OutboxMaxAttempts = 3
	done := make(chan string, 8)
	e.cfg.Location = &LocationTarget{URL: "https://example.test/api/device_location/report", Token: strings.Repeat("x", 32),
		// 记录每条任务的最终处理结果，重复确认也会使顺序断言失败。
		Settled: func(body, id string, ok bool) {
			if ok {
				done <- id
			} else {
				done <- "!" + id
			}
		},
	}
	rt := &locationTransport{t: t}
	o := NewOutbox(e.cfg, store.NewLocationQueue(e.st), e.logs, e.m)
	defer o.Close(context.Background())
	o.client.Transport = rt
	for _, id := range []string{"first", "second", "third"} {
		err := o.Publish(t.Context(), TransactionEvent{EventID: id, Event: "location", URL: "https://untrusted.invalid", Body: "macno=001"})
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []string{"first", "!second", "!third"} {
		select {
		case got := <-done:
			if got != want {
				t.Fatalf("got %s want %s", got, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("等待回执超时")
		}
	}
	if rt.calls.Load() != 7 || e.m.CallbackDurableDead.Load() != 1 || e.m.CallbackDurableRetried.Load() != 4 {
		t.Fatalf("calls=%d", rt.calls.Load())
	}
	for _, key := range e.mr.Keys() {
		if raw, err := e.mr.Get(key); err == nil && strings.Contains(raw, e.cfg.Location.Token) {
			t.Fatal("密钥不应写入 Redis")
		}
	}
}
