// 本文件实现异步 HTTP 回调分发器：固定高优通道 + 动态目标隔离通道 + 按 Host 隔离心跳通道 + 本机回环直连。
// COMPAT: 对应 PHP redisyun.php:107-134 (onTask)、redisreal.php:1076-1110 (Monitor::createtask) 与 request.php:5-52 (Request::post2)。
// 主要差异：
// 1. 仅支持 type==1 的 HTTP POST 回调，未保留 createtask 未使用的 $type/$anotherdata 扩展参数。
// 2. 拆分为固定高优/动态目标/按 Host 隔离心跳多有界队列，队列满时直接丢弃并告警（PHP 为 Swoole Task IPC 队列）。
// 3. 增加总请求超时 CallbackRequestTimeout（默认 8s），PHP Request::post2 仅设 CURLOPT_CONNECTTIMEOUT=5。
// 4. 空 Body 仍发 POST（PHP post2 在 $post_data==” 时不设 CURLOPT_POST）；本机回环显式绕过 HTTP_PROXY；对 HTTP >=400 计入失败指标。
package callback

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"gateway-szld/internal/logutil"
	"gateway-szld/internal/redisyun/metrics"
)

const (
	defaultUserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/61.0.3163.91 Safari/537.36"
	hostCBD          = "cbd.cbdjj.com"
	hostGZH          = "gzh.cbdjj.com"
)

// Config 描述异步 HTTP 回调分发器的运行参数。
type Config struct {
	CallbackURL  string // 选中的固定目标改用此基地址和原路径，留空时保留原地址。
	CallbackHost string // 改写时允许的原始 CBD 或 GZH 域名，另一个固定域名跳过投递。

	CallbackDialTimeout    time.Duration // 建立 TCP 连接的时限。
	CallbackRequestTimeout time.Duration // 整次 HTTP 请求的时限，含重定向和读取响应体。
	CriticalQueueSize      int           // 登录、模式、停止等固定高优任务的等待队列容量。
	CriticalWorkers        int           // 固定高优队列的 worker 数。
	DynamicMaxInFlight     int           // 所有动态 09C0 目标共享的 worker 数。
	DynamicMaxQueued       int           // 动态队列总容量，也是单目标排队加执行中的配额。
	HeartbeatQueueSize     int           // CBD、GZH 各自的队列容量，其他目标共享 max(128, 此值/4)。
	HeartbeatWorkers       int           // CBD、GZH 各自的 worker 数，其他目标共享 max(2, 此值/4)。
	LocalLoopbackHosts     []string      // 端口 80 的连接改拨 127.0.0.1:80，原请求 Host 保留。
}

// Lane 表示回调任务的优先级通道。
type Lane int

const (
	// LaneCritical 用于交易、登录、模式、升级查询等高优业务回调。
	LaneCritical Lane = iota
	// LaneHeartbeat 用于高频心跳回调（beat / beat_matt / beat_bed）。
	LaneHeartbeat
)

// Job 描述一次异步 HTTP POST 回调。
type Job struct {
	TraceID    string                // 透传自源 UDP 请求的全链路 trace_id，用于串联收包、业务与回调日志。
	TraceStart time.Time             // 源 UDP 收包时刻，用于在回调完成时输出整条链路的端到端总耗时。
	Tracker    *logutil.TraceTracker // 可选全链路计时器，最后一个环节结束时输出 trace.done 汇总。
	Event      string                // 稳定的事件名，用于关联回调日志。
	URL        string                // 业务目标 URL，入队时应用可选的 URL 改写。
	Body       string                // 已编码的表单请求体。
	Lane       Lane                  // 选择高优或心跳队列。
	IsDynamic  bool                  // 高优任务的目标来自 Redis 时走独立的动态队列。
}

// Dispatcher 管理固定高优通道、动态目标通道与按 Host 隔离的心跳通道。
type Dispatcher struct {
	cfg           Config              // 创建通道和执行回调使用的配置快照。
	client        *http.Client        // 所有 worker 复用的 HTTP 客户端和连接池。
	logs          *logutil.Limiter    // 对队列满及下游故障日志限流。
	metrics       *metrics.Metrics    // 与 UDP 服务共享的回调运行指标。
	loopbackHosts map[string]struct{} // 创建客户端时规范化的本机回环目标集合。

	// 固定高优通道与动态 09C0 通道物理隔离，确保慢第三方 Host 绝不阻塞登录/停止/模式等核心回调。
	criticalCh chan Job // 固定地址的高优业务回调。
	dynamicCh  chan Job // 从 Redis 读取目标地址的 09C0 回调。
	cbdBeatCh  chan Job // 最终目标为 CBD 的心跳回调。
	gzhBeatCh  chan Job // 最终目标为 GZH 的心跳回调。
	miscBeatCh chan Job // 其他目标的心跳回调，包含改写到其他域名的心跳。

	dynMu     sync.Mutex     // 保护动态目标的配额表。
	dynQueued map[string]int // 按目标主机统计排队中和执行中的动态回调。

	reqCtx    context.Context    // 在 UDP 停收后仍有效，供 HTTP 请求继续排空。
	reqCancel context.CancelFunc // 排空超时时中断在途请求，随后 worker 跳过积压任务。

	closeMu sync.RWMutex   // 串行化关闭操作与入队，防止向已关闭的通道发送。
	closed  bool           // 已停止接收任务，由 closeMu 保护。
	wg      sync.WaitGroup // 等待五条通道的全部 worker 退出。
}

// NewDispatcher 创建并启动异步回调工作池。
func NewDispatcher(cfg Config, logs *logutil.Limiter, m *metrics.Metrics) *Dispatcher {
	loopback := make(map[string]struct{}, len(cfg.LocalLoopbackHosts))
	for _, h := range cfg.LocalLoopbackHosts {
		loopback[strings.ToLower(strings.TrimSpace(h))] = struct{}{}
	}

	dialer := &net.Dialer{
		Timeout:   cfg.CallbackDialTimeout,
		KeepAlive: 30 * time.Second,
	}
	transport := &http.Transport{
		// COMPAT: 对应 PHP request.php:35-39 (CURLOPT_RESOLVE)；Go 额外对本机回环目标绕过 HTTP_PROXY/HTTPS_PROXY，
		// 确保直连 127.0.0.1:80 且保留原 Host 头。
		Proxy: func(req *http.Request) (*url.URL, error) {
			if req != nil && req.URL != nil {
				port := req.URL.Port()
				// 省略端口也参与代理判断，实际改拨到环回仍取决于 DialContext 收到的端口是否为 80。
				if port == "" || port == "80" {
					if _, ok := loopback[strings.ToLower(req.URL.Hostname())]; ok {
						return nil, nil
					}
				}
			}
			return http.ProxyFromEnvironment(req)
		},
		MaxIdleConns:        256,              // 全局最大空闲长连接数，覆盖高优与多 Host 心跳并发
		MaxIdleConnsPerHost: 64,               // 单 Host 最大空闲连接数（高于默认 2，减少高频回调频繁建连）
		IdleConnTimeout:     90 * time.Second, // 空闲连接最长保活时间
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err == nil && port == "80" {
				if _, ok := loopback[strings.ToLower(host)]; ok {
					return dialer.DialContext(ctx, network, "127.0.0.1:80")
				}
			}
			return dialer.DialContext(ctx, network, addr)
		},
	}

	// COMPAT: 对应 PHP request.php:47（仅设 CURLOPT_CONNECTTIMEOUT=5，无总超时）；
	// Go 增设总请求超时 CallbackRequestTimeout（默认 8s），防止慢下游拖满 worker。
	client := &http.Client{
		Transport: transport,
		Timeout:   cfg.CallbackRequestTimeout,
	}

	// 回调可在 UDP 停收后继续发送，直到排空结束或排空期限耗尽。
	reqCtx, reqCancel := context.WithCancel(context.Background())

	dynamicQueueSize := max(1, cfg.DynamicMaxQueued)
	dynamicWorkers := max(1, cfg.DynamicMaxInFlight)

	d := &Dispatcher{
		cfg:           cfg,
		client:        client,
		logs:          logs,
		metrics:       m,
		loopbackHosts: loopback,
		criticalCh:    make(chan Job, max(1, cfg.CriticalQueueSize)),
		dynamicCh:     make(chan Job, dynamicQueueSize),
		cbdBeatCh:     make(chan Job, max(1, cfg.HeartbeatQueueSize)),
		gzhBeatCh:     make(chan Job, max(1, cfg.HeartbeatQueueSize)),
		miscBeatCh:    make(chan Job, max(128, cfg.HeartbeatQueueSize/4)),
		dynQueued:     make(map[string]int),
		reqCtx:        reqCtx,
		reqCancel:     reqCancel,
	}

	for range max(1, cfg.CriticalWorkers) {
		d.wg.Go(func() { d.runWorker(d.criticalCh) })
	}
	for range dynamicWorkers {
		d.wg.Go(func() { d.runWorker(d.dynamicCh) })
	}
	for range max(1, cfg.HeartbeatWorkers) {
		d.wg.Go(func() { d.runWorker(d.cbdBeatCh) })
		d.wg.Go(func() { d.runWorker(d.gzhBeatCh) })
	}
	for range max(2, cfg.HeartbeatWorkers/4) {
		d.wg.Go(func() { d.runWorker(d.miscBeatCh) })
	}

	return d
}

// Enqueue 将回调任务投递到对应通道，不阻塞调用方。
// URL 为空或被路由规则过滤、分发器已关停、配额用尽或队列满时返回 false。
func (d *Dispatcher) Enqueue(job Job) bool {
	targetURL, ok := d.rewriteURL(job.URL)
	if !ok {
		return false
	}
	job.URL = targetURL

	// 投递持有读锁，确保队列在检查关闭状态与发送任务之间仍然打开。
	d.closeMu.RLock()
	defer d.closeMu.RUnlock()
	if d.closed {
		return false
	}

	// 根据最终发送目标分配通道。改写到其他域名时，心跳进入 miscBeatCh。
	logCtx := logutil.WithTraceID(context.Background(), job.TraceID)
	host := extractHost(job.URL)
	if job.Lane == LaneCritical {
		if job.IsDynamic {
			if !d.reserveDynamicHost(host) {
				job.Tracker.RecordCallbackDropped()
				d.metrics.CallbackDroppedQuota.Add(1)
				d.logs.LimitedContext(logCtx, slog.LevelWarn, "callback.dynamic_host_queue_full", "event", job.Event, "host", host)
				return false
			}
			job.Tracker.AddCallback()
			select {
			case d.dynamicCh <- job:
				d.metrics.CallbackEnqueued.Add(1)
				d.logs.DebugContext(logCtx, "callback.enqueued", "event", job.Event, "url", job.URL, "lane", "dynamic")
				return true
			default:
				// 未成功提交给 worker，配额由投递侧立即归还。
				d.releaseDynamicHost(host)
				job.Tracker.CancelCallback()
				d.metrics.CallbackDroppedCrit.Add(1)
				// TODO: 高优交易队列满时当前按原版内存队列策略丢弃并告警；后续如需严格保交易不丢，可引入本地持久化/Redis 兜底队列。
				d.logs.LimitedContext(logCtx, slog.LevelError, "callback.dynamic_queue_full", "event", job.Event, "host", host)
				return false
			}
		}

		job.Tracker.AddCallback()
		select {
		case d.criticalCh <- job:
			d.metrics.CallbackEnqueued.Add(1)
			d.logs.DebugContext(logCtx, "callback.enqueued", "event", job.Event, "url", job.URL, "lane", "critical")
			return true
		default:
			job.Tracker.CancelCallback()
			d.metrics.CallbackDroppedCrit.Add(1)
			// TODO: 高优交易队列满时当前按原版内存队列策略丢弃并告警；后续如需严格保交易不丢，可引入本地持久化/Redis 兜底队列。
			d.logs.LimitedContext(logCtx, slog.LevelError, "callback.critical_queue_full", "event", job.Event, "host", host)
			return false
		}
	}

	// 心跳通道按固定 Host 隔离，避免 gzh 慢拖垮 cbd。
	ch := d.miscBeatCh
	switch host {
	case hostCBD:
		ch = d.cbdBeatCh
	case hostGZH:
		ch = d.gzhBeatCh
	}
	job.Tracker.AddCallback()
	select {
	case ch <- job:
		d.metrics.CallbackEnqueued.Add(1)
		d.logs.DebugContext(logCtx, "callback.enqueued", "event", job.Event, "url", job.URL, "lane", "heartbeat", "host", host)
		return true
	default:
		job.Tracker.CancelCallback()
		d.metrics.CallbackDroppedBeat.Add(1)
		// TODO: 心跳队列满时当前直接丢弃新包；后续可按设备维度合并最新心跳（last-write-wins）减少无效积压。
		d.logs.LimitedContext(logCtx, slog.LevelWarn, "callback.heartbeat_queue_full", "event", job.Event, "host", host)
		return false
	}
}

// Close 停止接收新回调并在 ctx 超时前排空已入队任务；超时则取消在途请求并等待 worker 退出。
// Close 停止接收新任务，并按 ctx 期限排空已入队回调；超时后取消在途请求并限时收尾，返回超时错误。
func (d *Dispatcher) Close(ctx context.Context) error {
	d.closeMu.Lock()
	if d.closed {
		d.closeMu.Unlock()
		return nil
	}
	d.closed = true
	close(d.criticalCh)
	close(d.dynamicCh)
	close(d.cbdBeatCh)
	close(d.gzhBeatCh)
	close(d.miscBeatCh)
	d.closeMu.Unlock()

	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()

	var drainErr error
	select {
	case <-done:
	case <-ctx.Done():
		drainErr = ctx.Err()
		d.logs.Limited(slog.LevelWarn, "callback.drain_timeout", "error", drainErr)
		d.reqCancel()
		select {
		case <-done:
		case <-time.After(500 * time.Millisecond):
			d.logs.Limited(slog.LevelWarn, "callback.drain_forced", "error", drainErr)
		}
	}
	d.reqCancel()
	d.client.CloseIdleConnections()
	return drainErr
}

// runWorker 消费单个通道，关闭通道后继续处理已入队任务。
func (d *Dispatcher) runWorker(ch <-chan Job) {
	for job := range ch {
		d.execute(job)
	}
}

// execute 发送一条回调并记录结果，动态目标的配额在任务退出时归还。
func (d *Dispatcher) execute(job Job) {
	if job.Lane == LaneCritical && job.IsDynamic {
		defer d.releaseDynamicHost(extractHost(job.URL))
	}
	succeeded := false
	defer func() {
		job.Tracker.FinishCallback(succeeded)
	}()
	// 关停超时后跳过尚未发出的积压任务。这些任务仍在入队计数中。
	if d.reqCtx.Err() != nil {
		return
	}

	jobCtx := logutil.WithTraceID(d.reqCtx, job.TraceID)
	// 首版维持单次尝试不自动重试（下游 start 回调涉及扣减套餐时长，非幂等）。
	// COMPAT: PHP request.php:40-43 在 $post_data=='' 时不设 CURLOPT_POST（退化为 GET），Go 统一使用 POST。
	req, err := http.NewRequestWithContext(jobCtx, http.MethodPost, job.URL, strings.NewReader(job.Body))
	if err != nil {
		d.metrics.CallbackFailed.Add(1)
		d.logs.LimitedContext(jobCtx, slog.LevelWarn, "callback.request_build_failed", "event", job.Event, "url", job.URL, "error", err)
		return
	}
	if job.Body != "" {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	if job.TraceID != "" {
		// 透传全链路 trace_id，便于下游 PHP 或联动调用 message 网关时串联同一条请求日志。
		req.Header.Set("X-Trace-Id", job.TraceID)
	}
	req.Header.Set("User-Agent", defaultUserAgent)

	start := time.Now()
	traceElapsed := func() time.Duration {
		if !job.TraceStart.IsZero() {
			return time.Since(job.TraceStart)
		}
		return time.Since(start)
	}
	d.logs.DebugContext(jobCtx, "callback.sending", "event", job.Event, "url", job.URL, "body", job.Body)

	resp, err := d.client.Do(req)
	if err != nil {
		d.metrics.CallbackFailed.Add(1)
		d.logs.LimitedContext(jobCtx, slog.LevelWarn, "callback.post_failed", "trace_cost", traceElapsed(), "http_cost", time.Since(start), "event", job.Event, "url", job.URL, "error", err)
		return
	}
	// 忽略回调响应内容。小响应读完后连接可复用，大响应最多读取 4 KiB。
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()

	// COMPAT: PHP redisyun.php:123-126 仅判断 curl_exec === false，Go 额外对 HTTP >= 400 计入 CallbackFailed。
	if resp.StatusCode >= 400 {
		d.metrics.CallbackFailed.Add(1)
		d.logs.LimitedContext(jobCtx, slog.LevelWarn, "callback.http_status", "trace_cost", traceElapsed(), "http_cost", time.Since(start), "status", resp.StatusCode, "event", job.Event, "url", job.URL)
		return
	}
	succeeded = true
	d.metrics.CallbackSucceeded.Add(1)
	d.logs.DebugContext(jobCtx, "callback.succeeded", "trace_cost", traceElapsed(), "http_cost", time.Since(start), "status", resp.StatusCode, "event", job.Event, "url", job.URL)
}

// rewriteURL 将选中的 CBD 或 GZH 回调指向配置的基地址，其他动态目标保留原地址。
// 第二个返回值表示是否继续投递，未选中的固定目标在改写模式下直接跳过。
func (d *Dispatcher) rewriteURL(raw string) (string, bool) {
	if raw == "" {
		return "", false
	}
	if d.cfg.CallbackURL == "" {
		return raw, true
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return raw, true
	}
	host := strings.ToLower(parsed.Hostname())
	if host == hostCBD || host == hostGZH {
		wantHost := strings.ToLower(d.cfg.CallbackHost)
		if wantHost == "" {
			wantHost = hostCBD
		}
		if host != wantHost {
			return "", false
		}
		// 对齐 PHP redisreal.php:1078-1086 rtrim($callbackUrl, '/') . parse_url($url, PHP_URL_PATH)：保留原始转义路径，不附带原 query。
		return strings.TrimRight(d.cfg.CallbackURL, "/") + parsed.EscapedPath(), true
	}
	return raw, true
}

// reserveDynamicHost 为动态目标预留一个待处理名额，覆盖任务排队和执行两个阶段。
func (d *Dispatcher) reserveDynamicHost(host string) bool {
	limit := max(1, d.cfg.DynamicMaxQueued)
	d.dynMu.Lock()
	defer d.dynMu.Unlock()
	if d.dynQueued[host] >= limit {
		return false
	}
	d.dynQueued[host]++
	return true
}

// releaseDynamicHost 归还名额，并移除没有待处理任务的目标记录。
func (d *Dispatcher) releaseDynamicHost(host string) {
	d.dynMu.Lock()
	defer d.dynMu.Unlock()
	if d.dynQueued[host] <= 1 {
		delete(d.dynQueued, host)
		return
	}
	d.dynQueued[host]--
}

// extractHost 返回用于队列选择和计数的主机名，忽略端口和大小写。
func extractHost(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return strings.ToLower(parsed.Hostname())
}
