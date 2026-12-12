// 本文件用 miniredis 与环回 HTTP 接收器隔离验证交易回调待投队列的投递、重试、重启、去重与关停。
package callback

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"gateway-szld/internal/logutil"
	"gateway-szld/internal/redisclient"
	"gateway-szld/internal/redisyun/metrics"
	"gateway-szld/internal/redisyun/store"

	"github.com/alicebob/miniredis/v2"
)

// outboxEnv 提供独立的 Redis DB0、存储实例和一份偏短的待投参数，避免测试等待真实重试周期。
type outboxEnv struct {
	mr   *miniredis.Miniredis
	st   *store.Store
	m    *metrics.Metrics
	logs *logutil.Limiter
	cfg  Config
}

// newOutboxEnv 创建隔离测试环境；Redis 客户端只连接 DB0。
func newOutboxEnv(t *testing.T) *outboxEnv {
	t.Helper()
	mr := miniredis.RunT(t)
	util, err := redisclient.NewRedisUtil(context.Background(), redisclient.RedisConfig{Addr: mr.Addr(), DB: 0})
	if err != nil {
		t.Fatalf("连接 miniredis 失败: %v", err)
	}
	t.Cleanup(func() { _ = util.Close() })

	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	return &outboxEnv{
		mr:   mr,
		st:   store.NewStore(util, util, "", time.Second),
		m:    &metrics.Metrics{},
		logs: logutil.NewLimiter(logger),
		cfg: Config{
			CallbackDialTimeout:    time.Second,
			CallbackRequestTimeout: time.Second,
			OutboxWorkers:          2,
			OutboxPollInterval:     20 * time.Millisecond,
			OutboxLeaseTTL:         2 * time.Second,
			OutboxRetention:        time.Hour,
			OutboxDedupeTTL:        time.Minute,
			OutboxRetryBase:        20 * time.Millisecond,
			OutboxRetryMax:         100 * time.Millisecond,
			OutboxMaxAttempts:      5,
			OutboxWakeQueue:        16,
		},
	}
}

// start 启动待投队列并注册限时关停，确保测试结束时投递协程及时退出。
func (e *outboxEnv) start(t *testing.T) *Outbox {
	t.Helper()
	ob := NewOutbox(e.cfg, e.st, e.logs, e.m)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = ob.Close(ctx)
	})
	return ob
}

// waitUntil 有界轮询异步投递结果，避免断言依赖固定调度时延。
func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("等待条件超时: %s", desc)
}

// hit 保存一次被接收的交易回调关键字段。
type hit struct {
	EventID     string
	Body        string
	ContentType string
}

// hitRecorder 并发安全地记录接收到的回调，并按调用序号决定响应状态码与延迟。
type hitRecorder struct {
	mu     sync.Mutex
	hits   []hit
	status func(n int) int
	delay  time.Duration
}

// server 启动记录型 HTTP 接收器。
func (r *hitRecorder) server(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		r.hits = append(r.hits, hit{
			EventID:     req.Header.Get("X-Gateway-Event-Id"),
			Body:        string(body),
			ContentType: req.Header.Get("Content-Type"),
		})
		n := len(r.hits)
		r.mu.Unlock()
		if r.delay > 0 {
			time.Sleep(r.delay)
		}
		status := http.StatusOK
		if r.status != nil {
			status = r.status(n)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func (r *hitRecorder) snapshot() []hit {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]hit(nil), r.hits...)
}

// TestOutboxPublishDeliversWithStableHeader 验证首次投递携带稳定事件 ID 并写入完成标记，重复事件不再投递。
func TestOutboxPublishDeliversWithStableHeader(t *testing.T) {
	env := newOutboxEnv(t)
	rec := &hitRecorder{}
	srv := rec.server(t)
	ob := env.start(t)

	ev := TransactionEvent{
		EventID: "start-0862813083763345-12345-67890-1-cbd.cbdjj.com",
		Event:   "start",
		URL:     srv.URL + "/api/device/notify/type/start",
		Body:    "code=1&data%5Bsysnum%5D=12345",
		TraceID: "trace-1",
	}
	if err := ob.Publish(context.Background(), ev); err != nil {
		t.Fatalf("写入待投记录失败: %v", err)
	}

	// HTTP 处理器记录请求后，投递协程还要读取响应、更新指标并写回 Redis。
	waitUntil(t, 3*time.Second, func() bool { return len(rec.snapshot()) == 1 && env.mr.Exists("redisyun:cb:done:"+ev.EventID) }, "等待首次投递写回完成标记")
	got := rec.snapshot()[0]
	if got.EventID != ev.EventID {
		t.Fatalf("事件 ID 头异常: got=%q want=%q", got.EventID, ev.EventID)
	}
	if got.Body != ev.Body {
		t.Fatalf("回调体异常: got=%q want=%q", got.Body, ev.Body)
	}
	if !strings.HasPrefix(got.ContentType, "application/x-www-form-urlencoded") {
		t.Fatalf("表单 Content-Type 异常: %q", got.ContentType)
	}
	if env.m.CallbackDurableSaved.Load() != 1 || env.m.CallbackDurableSucceeded.Load() != 1 {
		t.Fatalf("指标异常: saved=%d succeeded=%d", env.m.CallbackDurableSaved.Load(), env.m.CallbackDurableSucceeded.Load())
	}
	if !env.mr.Exists("redisyun:cb:done:" + ev.EventID) {
		t.Fatalf("成功投递后应写入去重标记")
	}

	if err := ob.Publish(context.Background(), ev); err != nil {
		t.Fatalf("重复写入不应报错: %v", err)
	}
	time.Sleep(150 * time.Millisecond)
	if hits := rec.snapshot(); len(hits) != 1 {
		t.Fatalf("重复事件不应再次投递: %+v", hits)
	}
	if env.m.CallbackDurableDuplicates.Load() == 0 {
		t.Fatalf("应记录重复事件指标")
	}
}

// TestOutboxRetriesAfterHTTPFailure 验证下游 500 后按退避重试，且两次投递使用同一事件 ID。
func TestOutboxRetriesAfterHTTPFailure(t *testing.T) {
	env := newOutboxEnv(t)
	rec := &hitRecorder{status: func(n int) int {
		if n == 1 {
			return http.StatusInternalServerError
		}
		return http.StatusOK
	}}
	srv := rec.server(t)
	ob := env.start(t)

	ev := TransactionEvent{
		EventID: "start-retry",
		Event:   "start",
		URL:     srv.URL + "/api/device/notify/type/start",
		Body:    "code=1",
	}
	if err := ob.Publish(context.Background(), ev); err != nil {
		t.Fatalf("写入待投记录失败: %v", err)
	}

	waitUntil(t, 5*time.Second, func() bool { return len(rec.snapshot()) >= 2 && env.mr.Exists("redisyun:cb:done:"+ev.EventID) }, "等待失败后重试成功")
	hits := rec.snapshot()
	for _, h := range hits {
		if h.EventID != ev.EventID {
			t.Fatalf("重试应保持同一事件 ID: %+v", hits)
		}
	}
	if env.m.CallbackDurableRetried.Load() == 0 {
		t.Fatalf("应记录重试指标")
	}
	if env.m.CallbackDurableSucceeded.Load() != 1 {
		t.Fatalf("应最终成功一次: %d", env.m.CallbackDurableSucceeded.Load())
	}
}

// TestBusinessWarningDoesNotRetry 验证业务告警不会造成交易重复投递。
func TestBusinessWarningDoesNotRetry(t *testing.T) {
	env := newOutboxEnv(t)
	var logs strings.Builder
	env.logs = logutil.NewLimiter(slog.New(slog.NewTextHandler(&logs, nil)))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"code":0}`)
	}))
	defer srv.Close()
	ob := env.start(t)
	ev := TransactionEvent{EventID: "test-reject", Event: "start", URL: srv.URL, Body: "data%5Bmacno%5D=123"}
	if err := ob.Publish(t.Context(), ev); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, time.Second, func() bool { return env.mr.Exists("redisyun:cb:done:" + ev.EventID) }, "等待完成标记")
	if env.m.CallbackDurableRetried.Load() != 0 || !strings.Contains(logs.String(), "callback.business_failed") || !strings.Contains(logs.String(), "macno=123") {
		t.Fatal(logs.String())
	}
}

// TestOutboxRecoversPendingAfterRestart 验证进程重启后仍能投递上次已落库但未发送的记录。
func TestOutboxRecoversPendingAfterRestart(t *testing.T) {
	env := newOutboxEnv(t)
	rec := &hitRecorder{}
	srv := rec.server(t)

	// 直接写队列，模拟上一次进程在投递前退出。
	if _, err := env.st.SaveCallback(context.Background(), store.CallbackRecord{
		EventID: "restart-1",
		Event:   "09C1_stop",
		URL:     srv.URL + "/api/device/notify/type/stop",
		Body:    "code=1",
	}, "", time.Hour, env.cfg.OutboxMaxPending); err != nil {
		t.Fatalf("预置待投记录失败: %v", err)
	}

	env.start(t)
	waitUntil(t, 3*time.Second, func() bool { return len(rec.snapshot()) == 1 }, "重启后应补投积压记录")
	if got := rec.snapshot()[0].EventID; got != "restart-1" {
		t.Fatalf("补投事件 ID 异常: %q", got)
	}
}

// TestOutboxConcurrentInstancesDeliverOnce 验证两个实例同时认领时租约只放行一个投递。
func TestOutboxConcurrentInstancesDeliverOnce(t *testing.T) {
	env := newOutboxEnv(t)
	rec := &hitRecorder{}
	srv := rec.server(t)

	if _, err := env.st.SaveCallback(context.Background(), store.CallbackRecord{
		EventID: "lease-1",
		Event:   "start",
		URL:     srv.URL + "/cb/start",
		Body:    "code=1",
	}, "", time.Hour, env.cfg.OutboxMaxPending); err != nil {
		t.Fatalf("预置待投记录失败: %v", err)
	}

	env.start(t)
	env.start(t)
	waitUntil(t, 3*time.Second, func() bool { return len(rec.snapshot()) >= 1 }, "至少一个实例完成投递")
	time.Sleep(200 * time.Millisecond)
	if hits := rec.snapshot(); len(hits) != 1 {
		t.Fatalf("租约应保证只投递一次: %+v", hits)
	}
}

// TestOutboxWakeQueueFullKeepsAll 验证本地唤醒通道满时记录仍留在 Redis，并由轮询全部补投。
func TestOutboxWakeQueueFullKeepsAll(t *testing.T) {
	env := newOutboxEnv(t)
	env.cfg.OutboxWakeQueue = 1
	env.cfg.OutboxWorkers = 2
	rec := &hitRecorder{delay: 5 * time.Millisecond}
	srv := rec.server(t)
	ob := env.start(t)

	const total = 24
	for i := 0; i < total; i++ {
		ev := TransactionEvent{
			EventID: fmt.Sprintf("burst-%02d", i),
			Event:   "09C1_stop",
			URL:     srv.URL + "/cb/stop",
			Body:    "code=1",
		}
		if err := ob.Publish(context.Background(), ev); err != nil {
			t.Fatalf("第 %d 条写入失败: %v", i, err)
		}
	}
	waitUntil(t, 5*time.Second, func() bool { return len(rec.snapshot()) == total }, "唤醒通道满时不应丢失记录")
}

// TestOutboxDeadLettersAfterMaxAttempts 验证超过最大尝试次数后停止补投并转入死信。
func TestOutboxDeadLettersAfterMaxAttempts(t *testing.T) {
	env := newOutboxEnv(t)
	env.cfg.OutboxMaxAttempts = 2
	rec := &hitRecorder{status: func(int) int { return http.StatusInternalServerError }}
	srv := rec.server(t)
	ob := env.start(t)

	ev := TransactionEvent{EventID: "dead-1", Event: "stop", URL: srv.URL + "/cb/stop", Body: "code=1"}
	if err := ob.Publish(context.Background(), ev); err != nil {
		t.Fatalf("写入待投记录失败: %v", err)
	}

	waitUntil(t, 5*time.Second, func() bool { return env.m.CallbackDurableDead.Load() == 1 }, "等待转入死信")
	if hits := len(rec.snapshot()); hits != 2 {
		t.Fatalf("最大尝试次数应为 2，实际=%d", hits)
	}
	if members, err := env.mr.ZMembers("redisyun:cb:dead"); err != nil || len(members) != 1 {
		t.Fatalf("死信索引异常: members=%v err=%v", members, err)
	}
}

// TestOutboxPublishFailureKeepsMonitor 验证队列不可用时返回错误且不删除开机监控键。
func TestOutboxPublishFailureKeepsMonitor(t *testing.T) {
	env := newOutboxEnv(t)
	rec := &hitRecorder{}
	rec.server(t)
	ob := env.start(t)

	const monitorKey = "0862813083763345:response_12345"
	env.mr.Set(monitorKey, "1")
	env.mr.SetError("LOADING Redis is loading the dataset in memory")

	err := ob.Publish(context.Background(), TransactionEvent{
		EventID:    "persist-fail",
		Event:      "start",
		URL:        "http://cbd.cbdjj.com/api/device/notify/type/start",
		Body:       "code=1",
		MonitorKey: monitorKey,
	})
	if err == nil {
		t.Fatalf("队列不可用时应返回错误")
	}
	env.mr.SetError("")
	if !env.mr.Exists(monitorKey) {
		t.Fatalf("落库失败时不得删除开机监控键")
	}
	if env.m.CallbackDurablePersistFailed.Load() == 0 {
		t.Fatalf("应记录落库失败指标")
	}
	time.Sleep(150 * time.Millisecond)
	if hits := rec.snapshot(); len(hits) != 0 {
		t.Fatalf("落库失败时不应产生投递: %+v", hits)
	}
}

// TestOutboxCloseReleasesLeaseWhenDrainTimesOut 验证关停超时后取消在途请求、释放租约并保留待投记录。
func TestOutboxCloseReleasesLeaseWhenDrainTimesOut(t *testing.T) {
	env := newOutboxEnv(t)
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		// 客户端取消后连接会被关闭，这里由测试收尾放行，避免 httptest.Server.Close 一直等待。
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })

	ob := NewOutbox(env.cfg, env.st, env.logs, env.m)
	if err := ob.Publish(context.Background(), TransactionEvent{
		EventID: "slow-1",
		Event:   "start",
		URL:     srv.URL + "/cb/start",
		Body:    "code=1",
	}); err != nil {
		t.Fatalf("写入待投记录失败: %v", err)
	}

	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("等待投递开始超时")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := ob.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("关停应返回超时错误，实际=%v", err)
	}

	waitUntil(t, 3*time.Second, func() bool { return !env.mr.Exists("redisyun:cb:lease:slow-1") }, "关停后应释放租约")
	if members, err := env.mr.ZMembers("redisyun:cb:pending"); err != nil || len(members) != 1 {
		t.Fatalf("未完成记录应留在待投队列: members=%v err=%v", members, err)
	}
}
