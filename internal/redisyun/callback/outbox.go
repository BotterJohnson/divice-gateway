// 本文件实现交易和定位回调的可靠投递：DB0 待投记录、租约认领、有限并发、重试与死信、关停释放。
// 交易回调先原子落库再删除开机监控，HTTP 失败、队列压力和进程重启都由待投队列补投。
package callback

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"gateway-szld/internal/logutil"
	"gateway-szld/internal/redisyun/metrics"
	"gateway-szld/internal/redisyun/store"
)

const (
	// outboxStoreTimeout 是待投队列状态回写可使用的独立时限，与 HTTP 请求超时无关。
	outboxStoreTimeout = 2 * time.Second
	// headerEventID 是发给下游的稳定事件 ID 头，PHP 侧据此按订单和事件去重。
	headerEventID = "X-Gateway-Event-Id"
)

// ErrOutboxFull 表示待投队列达到数量上限，调用方需要保留开机监控或走兜底路径。
var ErrOutboxFull = errors.New("交易回调待投队列已满")

// DurableQueue 是交易回调待投队列的存储接口，生产环境由 Redis DB0 实现。
type DurableQueue interface {
	SaveCallback(ctx context.Context, rec store.CallbackRecord, monitorKey string, retention time.Duration, maxPending int) (store.CallbackSaveResult, error)
	ClaimCallbacks(ctx context.Context, due time.Time, limit int, leaseTTL time.Duration, owner string) ([]store.CallbackRecord, error)
	CompleteCallback(ctx context.Context, eventID, owner string, dedupeTTL time.Duration) error
	RetryCallback(ctx context.Context, rec store.CallbackRecord, nextAt time.Time, retention time.Duration) error
	DeadLetterCallback(ctx context.Context, rec store.CallbackRecord, now time.Time, retention time.Duration) error
	ReleaseCallback(ctx context.Context, eventID, owner string) error
}

// TransactionEvent 是一次需要可靠投递的回调。
// 交易事件号来自稳定报文字段，定位事件号在首次观察到变化时生成，重试时均保持不变。
type TransactionEvent struct {
	EventID    string // 稳定事件 ID，同一业务事件重复到达时保持不变。
	Event      string // 业务事件名，用于日志和排查。
	URL        string // 原始回调地址，投递时仍会应用回调改写配置。
	Body       string // 已编码的表单请求体。
	TraceID    string // 源 UDP 请求的 trace_id，可为空。
	MonitorKey string // 非空时在记录落库成功后原子删除该开机监控键。
}

// Outbox 负责把待投交易回调从 Redis 认领出来并发送，失败按退避重试，超过上限转入死信。
type Outbox struct {
	cfg     Config
	queue   DurableQueue
	client  *http.Client
	logs    *logutil.Limiter
	metrics *metrics.Metrics
	owner   string // 租约持有者标识，便于排查多实例并发。

	wake    chan struct{}             // 新记录写入后的本地唤醒信号，满时由轮询兜底。
	jobs    chan store.CallbackRecord // 已取得租约、等待投递的记录。
	ctx     context.Context           // 在途 HTTP 请求的上下文，关停超时时取消。
	cancel  context.CancelFunc        // 中断在途请求并结束投递协程。
	stopCh  chan struct{}             // 关闭后轮询协程不再认领新记录。
	stopOne sync.Once                 // 保证 stopCh 只关闭一次。
	wg      sync.WaitGroup            // 等待轮询与投递协程退出。
}

// NewOutbox 按队列创建可靠投递器并启动轮询与投递协程，定位请求禁止跨地址重定向。
func NewOutbox(cfg Config, queue DurableQueue, logs *logutil.Limiter, m *metrics.Metrics) *Outbox {
	cfg = withOutboxDefaults(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	o := &Outbox{
		cfg:     cfg,
		queue:   queue,
		client:  newCallbackHTTPClient(cfg),
		logs:    logs,
		metrics: m,
		owner:   fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano()),
		wake:    make(chan struct{}, cfg.OutboxWakeQueue),
		jobs:    make(chan store.CallbackRecord, cfg.OutboxWorkers*2),
		ctx:     ctx,
		cancel:  cancel,
		stopCh:  make(chan struct{}),
	}

	if cfg.Location != nil {
		// 禁止把定位令牌或表单随重定向发给其他目标。
		o.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	}
	o.wg.Go(o.runPoller)
	for range cfg.OutboxWorkers {
		o.wg.Go(o.runWorker)
	}
	return o
}

// withOutboxDefaults 补齐可靠投递的缺省参数，保证测试构造的最小配置也能运行。
func withOutboxDefaults(cfg Config) Config {
	if cfg.OutboxWorkers <= 0 {
		cfg.OutboxWorkers = 4
	}
	if cfg.OutboxPollInterval <= 0 {
		cfg.OutboxPollInterval = 500 * time.Millisecond
	}
	if cfg.OutboxLeaseTTL <= 0 {
		cfg.OutboxLeaseTTL = 30 * time.Second
	}
	// 租约必须覆盖整次请求，否则请求还在途时记录会被其他实例重复认领。
	if cfg.CallbackRequestTimeout > 0 && cfg.OutboxLeaseTTL < 2*cfg.CallbackRequestTimeout {
		cfg.OutboxLeaseTTL = 2 * cfg.CallbackRequestTimeout
	}
	if cfg.OutboxRetention <= 0 {
		cfg.OutboxRetention = store.DefaultCallbackRetention
	}
	if cfg.OutboxDedupeTTL <= 0 {
		cfg.OutboxDedupeTTL = store.DefaultCallbackDedupeTTL
	}
	if cfg.OutboxRetryBase <= 0 {
		cfg.OutboxRetryBase = time.Second
	}
	if cfg.OutboxRetryMax <= 0 {
		cfg.OutboxRetryMax = 5 * time.Minute
	}
	if cfg.OutboxRetryMax < cfg.OutboxRetryBase {
		cfg.OutboxRetryMax = cfg.OutboxRetryBase
	}
	if cfg.OutboxWakeQueue <= 0 {
		cfg.OutboxWakeQueue = 256
	}
	if cfg.OutboxMaxPending <= 0 {
		cfg.OutboxMaxPending = 100000
	}
	return cfg
}

// Publish 持久化一条交易回调并唤醒投递协程；返回错误时调用方必须保留开机监控等兜底手段。
func (o *Outbox) Publish(ctx context.Context, ev TransactionEvent) error {
	if ev.EventID == "" {
		return errors.New("交易回调缺少事件 ID")
	}
	rec := store.CallbackRecord{
		EventID: ev.EventID,
		Event:   ev.Event,
		URL:     ev.URL,
		Body:    ev.Body,
		TraceID: ev.TraceID,
	}
	res, err := o.queue.SaveCallback(ctx, rec, ev.MonitorKey, o.cfg.OutboxRetention, o.cfg.OutboxMaxPending)
	if err != nil {
		o.metrics.CallbackDurablePersistFailed.Add(1)
		return err
	}
	switch res {
	case store.CallbackCreated:
		o.metrics.CallbackDurableSaved.Add(1)
		o.logs.DebugContext(ctx, "callback.outbox_saved", "event", ev.Event, "event_id", ev.EventID, "monitor_deleted", ev.MonitorKey != "")
	case store.CallbackAlreadyPending, store.CallbackAlreadyDelivered:
		// 设备重传或下游重复触发时保持同一事件 ID，下游按订单和事件去重即可。
		o.metrics.CallbackDurableDuplicates.Add(1)
		o.logs.DebugContext(ctx, "callback.outbox_duplicate", "event", ev.Event, "event_id", ev.EventID)
	case store.CallbackQueueFull:
		o.metrics.CallbackDurablePersistFailed.Add(1)
		return ErrOutboxFull
	}
	o.notify()
	return nil
}

// notify 非阻塞地唤醒轮询协程；唤醒通道满时由定时轮询兜底，不会丢弃已落库记录。
func (o *Outbox) notify() {
	select {
	case o.wake <- struct{}{}:
	default:
	}
}

// Close 停止认领并在 ctx 期限排空已取得租约的记录；超时后中断在途请求并释放剩余租约。
// 未完成的记录仍留在待投队列，重启或租约过期后继续补投。
func (o *Outbox) Close(ctx context.Context) error {
	o.stopOne.Do(func() { close(o.stopCh) })

	done := make(chan struct{})
	go func() {
		o.wg.Wait()
		close(done)
	}()

	var drainErr error
	select {
	case <-done:
	case <-ctx.Done():
		drainErr = ctx.Err()
		o.logs.Limited(slog.LevelWarn, "callback.outbox_drain_timeout", "error", drainErr)
		o.cancel()
		select {
		case <-done:
		case <-time.After(500 * time.Millisecond):
			o.logs.Limited(slog.LevelWarn, "callback.outbox_drain_forced", "error", drainErr)
		}
	}
	o.cancel()
	o.client.CloseIdleConnections()
	return drainErr
}

// runPoller 按唤醒信号和轮询间隔认领到期记录，并交给投递协程。
func (o *Outbox) runPoller() {
	ticker := time.NewTicker(o.cfg.OutboxPollInterval)
	defer ticker.Stop()
	defer close(o.jobs)

	for {
		select {
		case <-o.stopCh:
			return
		case <-o.ctx.Done():
			return
		case <-ticker.C:
		case <-o.wake:
		}
		o.claim()
	}
}

// claim 一次认领至多空闲投递槽位数量的到期记录，并放入本地任务通道。
func (o *Outbox) claim() {
	free := cap(o.jobs) - len(o.jobs)
	if free <= 0 {
		return
	}
	records, err := o.queue.ClaimCallbacks(o.ctx, time.Now(), free, o.cfg.OutboxLeaseTTL, fmt.Sprintf("%s-%d", o.owner, time.Now().UnixNano()))
	if err != nil {
		o.logs.LimitedContext(o.ctx, slog.LevelWarn, "callback.outbox_claim_failed", "error", err)
	}
	for _, rec := range records {
		select {
		case o.jobs <- rec:
		case <-o.stopCh:
			// 关停时未投递的记录立即释放租约，重启后无需等待租约过期。
			o.release(rec.EventID, rec.Lease)
			return
		case <-o.ctx.Done():
			o.release(rec.EventID, rec.Lease)
			return
		}
	}
}

// runWorker 消费已取得租约的记录。
func (o *Outbox) runWorker() {
	for rec := range o.jobs {
		o.deliver(rec)
	}
}

// deliver 投递一条记录，成功则完成，失败则按剩余尝试次数重试或转入死信。
func (o *Outbox) deliver(rec store.CallbackRecord) {
	if o.ctx.Err() != nil {
		o.release(rec.EventID, rec.Lease)
		return
	}
	target, ok := rewriteCallbackURL(o.cfg.CallbackURL, o.cfg.CallbackHost, rec.URL)
	if o.cfg.Location != nil {
		target, ok = o.cfg.Location.URL, true
	}
	if !ok {
		// 配置要求跳过该目标，记录已没有投递价值，直接完成以免永久占用队列。
		o.metrics.CallbackDurableSkipped.Add(1)
		o.logs.LimitedContext(o.ctx, slog.LevelInfo, "callback.outbox_target_skipped", "event", rec.Event, "event_id", rec.EventID, "url", rec.URL)
		o.complete(rec, false)
		return
	}

	start := time.Now()
	status, err := o.post(target, rec)
	stale := errors.Is(err, errLocationStale)
	if (err == nil || stale) && status < http.StatusBadRequest {
		o.metrics.CallbackDurableSucceeded.Add(1)
		o.logs.DebugContext(logutil.WithTraceID(o.ctx, rec.TraceID), "callback.outbox_delivered", "scope", "http", "event", rec.Event, "event_id", rec.EventID, "status", status, "cost", time.Since(start), "url", target)
		o.complete(rec, !stale)
		return
	}
	o.scheduleRetry(rec, status, err)
}

// post 仅在定位请求中注入专用令牌并核对业务回执。网络错误时状态码为 0。
func (o *Outbox) post(target string, rec store.CallbackRecord) (int, error) {
	jobCtx := logutil.WithTraceID(o.ctx, rec.TraceID)
	req, err := http.NewRequestWithContext(jobCtx, http.MethodPost, target, strings.NewReader(rec.Body))
	if err != nil {
		return 0, err
	}
	if rec.Body != "" {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	if rec.TraceID != "" {
		req.Header.Set("X-Trace-Id", rec.TraceID)
	}
	// 稳定事件 ID 随每次重试保持一致，下游据此幂等处理补投和迟到回调。
	req.Header.Set(headerEventID, rec.EventID)
	// 补投沿用首次入队时间，避免迟到的开机通知覆盖停机状态。
	req.Header.Set("X-Gateway-Created-Ms", fmt.Sprint(rec.CreatedAt))
	req.Header.Set("User-Agent", defaultUserAgent)
	if o.cfg.Location != nil {
		req.Header.Set("X-Location-Token", o.cfg.Location.Token)
	}

	resp, err := o.client.Do(req)
	if err != nil {
		return 0, err
	}
	if o.cfg.Location != nil {
		defer resp.Body.Close()
		return resp.StatusCode, checkLocationResponse(resp, rec.EventID)
	}
	// 交易回调保持原有应答观测逻辑。
	o.logs.ObserveCallback(jobCtx, resp, rec.Event, rec.EventID, rec.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

// complete 删除已投递记录并保留去重标记，过时的定位事件不能写入已确认缓存。
func (o *Outbox) complete(rec store.CallbackRecord, accepted bool) {
	ctx, cancel := context.WithTimeout(logutil.WithTraceID(context.Background(), rec.TraceID), outboxStoreTimeout)
	defer cancel()
	if err := o.queue.CompleteCallback(ctx, rec.EventID, rec.Lease, o.cfg.OutboxDedupeTTL); err != nil {
		// 完成回写失败时租约到期后会再次投递；下游按事件 ID 去重，不会重复结算。
		o.logs.LimitedContext(ctx, slog.LevelError, "callback.outbox_complete_failed", "event", rec.Event, "event_id", rec.EventID, "error", err)
		return
	}
	o.settleLocation(rec.Body, rec.EventID, accepted)
}

// scheduleRetry 记录失败原因并安排下一次投递，超过上限时转入死信。
func (o *Outbox) scheduleRetry(rec store.CallbackRecord, status int, err error) {
	ctx, cancel := context.WithTimeout(logutil.WithTraceID(context.Background(), rec.TraceID), outboxStoreTimeout)
	defer cancel()

	rec.Attempts++
	rec.LastError = failureText(status, err)
	if o.cfg.OutboxMaxAttempts > 0 && rec.Attempts >= o.cfg.OutboxMaxAttempts {
		if err := o.queue.DeadLetterCallback(ctx, rec, time.Now(), o.cfg.OutboxRetention); err != nil {
			o.logs.LimitedContext(ctx, slog.LevelError, "callback.outbox_dead_write_failed", "event", rec.Event, "event_id", rec.EventID, "error", err)
			return
		}
		o.settleLocation(rec.Body, rec.EventID, false)
		o.metrics.CallbackDurableDead.Add(1)
		o.logs.LimitedContext(ctx, slog.LevelError, "callback.outbox_dead_letter", "event", rec.Event, "event_id", rec.EventID, "attempts", rec.Attempts, "status", status, "error", rec.LastError)
		return
	}

	nextAt := time.Now().Add(o.backoff(rec.Attempts))
	if err := o.queue.RetryCallback(ctx, rec, nextAt, o.cfg.OutboxRetention); err != nil {
		o.logs.LimitedContext(ctx, slog.LevelError, "callback.outbox_retry_write_failed", "event", rec.Event, "event_id", rec.EventID, "error", err)
		return
	}
	o.metrics.CallbackDurableRetried.Add(1)
	o.logs.LimitedContext(ctx, slog.LevelWarn, "callback.outbox_retry", "event", rec.Event, "event_id", rec.EventID, "attempts", rec.Attempts, "next_at", nextAt.Format(time.RFC3339), "status", status, "error", rec.LastError)
}

// release 释放租约，让重启后的进程或其他实例立即重新认领。
func (o *Outbox) release(eventID, owner string) {
	ctx, cancel := context.WithTimeout(context.Background(), outboxStoreTimeout)
	defer cancel()
	if err := o.queue.ReleaseCallback(ctx, eventID, owner); err != nil {
		o.logs.LimitedContext(ctx, slog.LevelWarn, "callback.outbox_release_failed", "event_id", eventID, "error", err)
	}
}

// backoff 返回第 attempt 次失败后的重试间隔，按指数增长并以配置上限封顶。
func (o *Outbox) backoff(attempt int) time.Duration {
	d := o.cfg.OutboxRetryBase
	for i := 1; i < attempt && d < o.cfg.OutboxRetryMax; i++ {
		d *= 2
	}
	if d > o.cfg.OutboxRetryMax {
		d = o.cfg.OutboxRetryMax
	}
	return d
}

// failureText 把一次投递失败整理成可读的原因。
func failureText(status int, err error) string {
	switch {
	case err != nil:
		return err.Error()
	case status >= http.StatusBadRequest:
		return fmt.Sprintf("HTTP %d", status)
	default:
		return ""
	}
}
