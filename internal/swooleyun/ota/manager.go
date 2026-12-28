// 本文件实现设备分块 OTA 固件升级管理器（0x09C3）。
// COMPAT: 对应 PHP ShouhuojiCtl::upgrade / updatefile / updatecommand (ShouhuojiCtl.php:486-634)；
// 改用 ants 有界协程池与同设备互斥，避免 PHP 整文件转 hex 数组占用大量内存及同机并发覆盖状态。
package ota

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"gateway-szld/internal/logutil"
	"gateway-szld/internal/swooleyun/httpclient"
	"gateway-szld/internal/swooleyun/protocol"
	"gateway-szld/internal/swooleyun/store"
	"gateway-szld/internal/swooleyun/udp"

	"github.com/panjf2000/ants/v2"
	"github.com/redis/go-redis/v9"
)

const (
	chunkSize            = 512
	defaultPollInterval  = 300 * time.Millisecond
	defaultMaxRetryWrong = 5
	maxChunkAttempts     = len(middleChunkWaits)
)

// 中间包连续超时可用完全部发送次数，首末包混合重传也受同一总上限约束。
var middleChunkWaits = [...]time.Duration{
	500 * time.Millisecond, 500 * time.Millisecond, 500 * time.Millisecond,
	3 * time.Second, 5 * time.Second, 8 * time.Second, 15 * time.Second,
}

var (
	// ErrDeviceBusy 表示同一台设备已有正在执行的 OTA 升级任务。
	ErrDeviceBusy = errors.New("设备正在升级中")
	// ErrPoolFull 表示 OTA 有界协程池已满，无法受理新任务。
	ErrPoolFull = errors.New("OTA 任务池已满")
	// ErrManagerClosed 表示服务正在关停，拒绝新的升级任务。
	ErrManagerClosed = errors.New("服务正在关停，拒绝新的升级任务")
	// ErrInvalidMacNo 表示设备号为空，无法预留升级席位。
	ErrInvalidMacNo = errors.New("设备号不能为空")
	// ErrInvalidReservation 表示升级席位无效、已释放或与任务设备号不匹配。
	ErrInvalidReservation = errors.New("升级席位无效或已释放")
)

// Config 控制 OTA 升级工作池容量与分块超时策略。
type Config struct {
	MaxWorkers   int
	ChunkTimeout time.Duration
	PollInterval time.Duration
	MaxWrong     int
}

// Task 表示一次提交给 OTA 管理器的设备升级任务。
type Task struct {
	MacNo       string
	FileURL     string
	CallbackURL string
	Version     string
	TaskID      string
	TraceID     string
}

// Reservation 表示已为单台设备预留的唯一升级席位。
type Reservation struct {
	mgr   *Manager
	macNo string
	done  bool // 受 mgr.mu 保护，标记席位已释放或已移交工作协程。
}

// Manager 管理有界 OTA 升级任务池与同设备互斥状态。
type Manager struct {
	cfg     Config
	store   *store.Store
	sender  *udp.Sender
	httpCli *httpclient.Client
	logger  *slog.Logger
	pool    *ants.Pool

	mu       sync.Mutex
	closed   bool
	inFlight map[string]*Reservation

	baseCtx    context.Context
	baseCancel context.CancelFunc
	wg         sync.WaitGroup
}

// NewManager 创建 OTA 管理器并初始化有界协程池。
func NewManager(cfg Config, st *store.Store, sender *udp.Sender, httpCli *httpclient.Client, logger *slog.Logger) (*Manager, error) {
	if cfg.MaxWorkers <= 0 {
		cfg.MaxWorkers = 8
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.MaxWrong <= 0 {
		cfg.MaxWrong = defaultMaxRetryWrong
	}
	if logger == nil {
		logger = slog.Default()
	}

	pool, err := ants.NewPool(cfg.MaxWorkers, ants.WithNonblocking(true))
	if err != nil {
		return nil, fmt.Errorf("初始化 OTA 协程池失败: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	return &Manager{
		cfg:        cfg,
		store:      st,
		sender:     sender,
		httpCli:    httpCli,
		logger:     logger.With("component", "ota"),
		pool:       pool,
		inFlight:   make(map[string]*Reservation),
		baseCtx:    ctx,
		baseCancel: cancel,
	}, nil
}

// Reserve 在执行固件预检前预留单台设备的唯一升级席位。
func (m *Manager) Reserve(macno string) (*Reservation, error) {
	macno = strings.TrimSpace(macno)
	if macno == "" {
		return nil, ErrInvalidMacNo
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrManagerClosed
	}
	if _, busy := m.inFlight[macno]; busy {
		m.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrDeviceBusy, macno)
	}
	res := &Reservation{
		mgr:   m,
		macNo: macno,
	}
	m.inFlight[macno] = res
	// 在持锁且确认未关停时纳入 WaitGroup，防止与 Close 的 Wait 竞态。
	m.wg.Add(1)
	m.mu.Unlock()
	return res, nil
}

// Context 返回同时受上游上下文与管理器关停约束的子上下文。
func (r *Reservation) Context(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	if r == nil || r.mgr == nil {
		return ctx, cancel
	}
	stop := context.AfterFunc(r.mgr.baseCtx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

// Closed 报告所属 OTA 管理器是否已进入关停状态。
func (r *Reservation) Closed() bool {
	if r == nil || r.mgr == nil {
		return true
	}
	r.mgr.mu.Lock()
	defer r.mgr.mu.Unlock()
	return r.mgr.closed
}

// Release 幂等释放尚未移交工作协程的设备升级席位。
func (r *Reservation) Release() {
	if r == nil || r.mgr == nil {
		return
	}
	m := r.mgr
	m.mu.Lock()
	if r.done {
		m.mu.Unlock()
		return
	}
	r.done = true
	if m.inFlight[r.macNo] == r {
		delete(m.inFlight, r.macNo)
	}
	m.mu.Unlock()
	m.wg.Done()
}

// Start 将已预留的设备席位提交到有界协程池执行；失败时自动释放席位。
func (r *Reservation) Start(task Task) error {
	if r == nil || r.mgr == nil {
		return ErrInvalidReservation
	}
	if task.MacNo == "" {
		task.MacNo = r.macNo
	} else if task.MacNo != r.macNo {
		r.Release()
		return ErrInvalidReservation
	}

	m := r.mgr
	m.mu.Lock()
	if r.done || m.inFlight[r.macNo] != r {
		m.mu.Unlock()
		return ErrInvalidReservation
	}
	if m.closed {
		r.done = true
		delete(m.inFlight, r.macNo)
		m.mu.Unlock()
		m.wg.Done()
		return ErrManagerClosed
	}

	var releaseOnce sync.Once
	releaseSlot := func() {
		releaseOnce.Do(func() {
			m.mu.Lock()
			if m.inFlight[r.macNo] == r {
				delete(m.inFlight, r.macNo)
			}
			m.mu.Unlock()
		})
	}

	// 在锁内提交非阻塞协程池，避免 Close 并发释放协程池或误报池满。
	err := m.pool.Submit(func() {
		defer m.wg.Done()
		defer releaseSlot()
		m.runTask(task, releaseSlot)
	})
	if err != nil {
		r.done = true
		delete(m.inFlight, r.macNo)
		m.mu.Unlock()
		m.wg.Done()
		if errors.Is(err, ants.ErrPoolClosed) {
			return ErrManagerClosed
		}
		return fmt.Errorf("%w: %v", ErrPoolFull, err)
	}

	r.done = true
	m.mu.Unlock()
	return nil
}

// Submit 提交单台设备的异步升级任务；若服务正在关停、该设备正在升级中或任务池已满则返回错误。
// 只有在成功占得设备互斥锁与协程池名额后才初始化 Redis 升级状态，避免被拒请求破坏进行中的任务。
func (m *Manager) Submit(task Task) error {
	res, err := m.Reserve(task.MacNo)
	if err != nil {
		return err
	}
	defer res.Release()
	return res.Start(task)
}

// Close 停止接单、取消进行中的 OTA 任务并在期限内等待工作协程退出。
func (m *Manager) Close(ctx context.Context) error {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()

	m.baseCancel()
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()

	var err error
	select {
	case <-done:
	case <-ctx.Done():
		err = ctx.Err()
	}
	m.pool.Release()
	return err
}

// transferStats 只由单个升级协程累计，重传数按实际发出的数据包统计。
type transferStats struct {
	total, confirmed, attempts, retries, timeoutRetries, offset int
}

// runTask 按设备串行升级，先释放状态与席位，再通知业务方。
func (m *Manager) runTask(task Task, releaseSlot func()) {
	ctx := logutil.WithTraceID(m.baseCtx, task.TraceID)
	callbackURL := task.CallbackURL
	started := time.Now()
	var stats transferStats
	// 只记录线上帧实际使用的末四位版本号，避免将未校验的输入原样写入日志。
	version := strings.TrimSpace(task.Version)
	if len(version) > 4 {
		version = version[len(version)-4:]
	}
	logger := m.logger.With("macno", task.MacNo, "task_id", task.TaskID, "version", version)

	var cleaned, notified bool
	var sub *redis.PubSub
	// 关停时仍用独立上下文清理状态，避免影响下一次升级。
	cleanup := func() {
		if cleaned || m.store == nil {
			return
		}
		cleaned = true
		// 先关闭本任务订阅，再清理状态、释放席位并回调，异常退出也走此处。
		if sub != nil {
			if err := sub.Close(); err != nil {
				logger.WarnContext(ctx, "ota.unsubscribe_failed", "error_type", fmt.Sprintf("%T", err))
			}
		}
		cleanCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = m.store.Delete(cleanCtx, task.MacNo+":upgrade", task.MacNo+":upgrade_speed")
	}
	// 回调只发一次，沿用历史表单字段。
	notify := func(code int, msg string) {
		if notified || callbackURL == "" || m.httpCli == nil {
			return
		}
		notified = true
		form := url.Values{}
		form.Set("macno", task.MacNo)
		form.Set("code", strconv.Itoa(code))
		form.Set("msg", msg)
		form.Set("time", strconv.FormatInt(time.Now().Unix(), 10))
		if task.TaskID != "" {
			form.Set("task_id", task.TaskID)
		}
		cbCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		status, err := m.httpCli.PostForm(cbCtx, callbackURL, form.Encode())
		if err != nil {
			logger.WarnContext(ctx, "ota.callback_failed", "error_type", fmt.Sprintf("%T", err))
		} else {
			m.logger.InfoContext(ctx, "ota.callback_sent", "macno", task.MacNo, "task_id", task.TaskID, "code", code, "http_status", status)
		}
	}
	// 在回调之前记录传输耗时，避免把业务回调延迟算进设备升级时间。
	finish := func(code int, msg string) {
		logger.InfoContext(ctx, "ota.task_finished", "code", code, "chunks", stats.total,
			"confirmed", stats.confirmed, "offset", stats.offset, "attempts", stats.attempts,
			"retries", stats.retries, "timeout_retries", stats.timeoutRetries,
			"wrong_retries", stats.retries-stats.timeoutRetries, "elapsed", time.Since(started))
		// 先清理 Redis 升级状态再释放设备席位，避免回调触发的新任务状态被旧任务误删或撞锁。
		cleanup()
		releaseSlot()
		notify(code, msg)
	}
	// 异常路径仍保证收尾与失败通知，避免输出带地址的 panic 值。
	defer func() {
		if recovered := recover(); recovered != nil {
			m.logger.ErrorContext(ctx, "ota.task_panic", "macno", task.MacNo, "task_id", task.TaskID, "panic_type", fmt.Sprintf("%T", recovered))
			finish(0, "升级失败")
			return
		}
		cleanup()
		releaseSlot()
	}()

	if err := m.store.Delete(ctx, task.MacNo+":upgrade", task.MacNo+":upgrade_speed"); err != nil {
		logger.WarnContext(ctx, "ota.reset_failed", "error", err)
		finish(0, "升级失败")
		return
	}
	if callbackURL != "" {
		_ = m.store.Delete(ctx, "upgrade_"+task.MacNo)
		_ = m.store.SetJSON(ctx, "upgrade_"+task.MacNo, map[string]string{"url": callbackURL})
	} else {
		if row, ok, err := m.store.GetJSON(ctx, "upgrade_"+task.MacNo); err == nil && ok {
			if u, _ := row["url"].(string); u != "" {
				callbackURL = u
			}
		}
	}

	fwBytes, err := m.httpCli.DownloadFirmware(ctx, task.FileURL)
	if err != nil {
		logger.WarnContext(ctx, "ota.download_failed", "reason", downloadFailure(err))
		finish(0, "升级失败")
		return
	}

	// 每次升级仅订阅一次，首包前完成确认。订阅异常仍可由原有轮询读取应答。
	var events ackEvents
	sub, err = m.store.SubscribeOTAUpdate(ctx, task.MacNo)
	if err != nil {
		logger.WarnContext(ctx, "ota.poll_fallback", "error_type", fmt.Sprintf("%T", err))
	} else {
		events.updates = sub.Channel()
	}
	_ = m.store.SetJSON(ctx, task.MacNo+":upgrade", map[string]int{"status": 1})

	// COMPAT: 对齐 PHP 512 字节分块；当固件恰为 512 整数倍时，Go 将最后一个真实块标 flag=1，
	// FIXME: 原 PHP while(!feof($fp)) 对整 512B 倍数固件会多读出一个空块并用 0xFF 填充后标 flag=1，
	// 需用 512 整数倍真机固件实测确认设备端是否依赖额外全 0xFF 尾块。
	logger = logger.With("fw_bytes", len(fwBytes))
	stats.total = (len(fwBytes) + chunkSize - 1) / chunkSize
	for i := 0; i < stats.total; i++ {
		start := i * chunkSize
		stats.offset = start
		end := min(start+chunkSize, len(fwBytes))
		flag := uint8(0)
		if i+1 == stats.total {
			flag = 1
		}
		blockLog := logger.With("chunk", i+1, "total", stats.total, "offset", start, "chunk_bytes", end-start)
		frame, err := protocol.BuildUpgradeChunkFrame(task.MacNo, flag, task.Version, uint32(start), fwBytes[start:end])
		if err != nil {
			blockLog.WarnContext(ctx, "ota.build_frame_failed", "error_type", fmt.Sprintf("%T", err))
			finish(0, "升级失败")
			return
		}
		attempts, err := m.sendAndWaitChunk(ctx, task.MacNo, frame, &stats, &events, blockLog)
		if err != nil {
			blockLog.WarnContext(ctx, "ota.chunk_failed", "attempt", attempts, "error", err)
			finish(0, "升级失败")
			return
		}
		stats.confirmed++
		speed := fmt.Sprintf("%d%%", stats.confirmed*100/stats.total)
		if err := m.store.SetString(ctx, task.MacNo+":upgrade_speed", speed); err != nil {
			blockLog.WarnContext(ctx, "ota.progress_failed", "error", err)
		}
		blockLog.DebugContext(ctx, "ota.chunk_result", "status", 0, "speed", speed)
		// 09C3 应答无偏移量。重传成功后留出一轮静默时间，下一块发送前再清除迟到的重复应答。
		if attempts > 1 && flag == 0 {
			select {
			case <-ctx.Done():
				blockLog.WarnContext(ctx, "ota.cancelled", "error", ctx.Err())
				finish(0, "升级失败")
				return
			case <-time.After(m.cfg.PollInterval):
			}
		}
	}
	logger.InfoContext(ctx, "ota.succeeded", "chunks", stats.total)
	finish(1, "升级成功")
}

// downloadFailure 仅保留下载器自身生成的状态和大小错误，网络错误不得输出含签名的目标 URL。
func downloadFailure(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "任务取消"
	case errors.Is(err, context.DeadlineExceeded):
		return "下载超时"
	case strings.HasPrefix(err.Error(), "下载固件失败: HTTP "), strings.HasPrefix(err.Error(), "固件体积超过上限 "), err.Error() == "固件文件内容为空":
		return err.Error()
	}
	var network *url.Error
	if errors.As(err, &network) {
		if network.Timeout() {
			return "下载超时"
		}
		return fmt.Sprintf("请求失败 (%T)", network.Err)
	}
	return fmt.Sprintf("下载失败 (%T)", err)
}

// chunkWaits 返回含首次发送的等待档位，单包按末包处理，档位耗尽后不再超时重传。
func chunkWaits(first, last bool) []time.Duration {
	if !first && !last {
		return middleChunkWaits[:]
	}
	initial := 15 * time.Second
	if last {
		initial = 30 * time.Second
	}
	return []time.Duration{initial, 5 * time.Second, 8 * time.Second, 15 * time.Second}
}

// chunkWait 按超时次数选档，固定时长只覆盖等待时间，不改变可重传次数。
func (cfg Config) chunkWait(first, last bool, timeouts int) time.Duration {
	if cfg.ChunkTimeout > 0 {
		return cfg.ChunkTimeout
	}
	return chunkWaits(first, last)[timeouts]
}

// sendAndWaitChunk 每次重新取地址并复用原帧，错误应答不换档，两类重传共用单包发送上限。
func (m *Manager) sendAndWaitChunk(ctx context.Context, macno string, frame []byte, stats *transferStats, events *ackEvents, logger *slog.Logger) (int, error) {
	first, last := stats.confirmed == 0, stats.confirmed+1 == stats.total
	maxTimeoutRetries := len(chunkWaits(first, last)) - 1
	var timeouts, wrong int
	key := macno + ":update"
	reason := "initial"
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return attempt - 1, err
		}
		info, found, err := m.store.GetDeviceInfo(ctx, macno)
		if err != nil {
			return attempt - 1, fmt.Errorf("读取设备地址失败: %w", err)
		}
		if !found {
			return attempt - 1, errors.New("设备地址不存在")
		}
		if err := m.store.Delete(ctx, key); err != nil {
			return attempt - 1, fmt.Errorf("清除旧应答失败: %w", err)
		}
		if err := ctx.Err(); err != nil {
			return attempt - 1, err
		}
		sent := time.Now()
		if err := m.sender.SendDevice(info.IP, info.Port, frame); err != nil {
			return attempt, fmt.Errorf("发送失败: %w", err)
		}
		stats.attempts++
		if attempt > 1 {
			stats.retries++
			if reason == "timeout" {
				stats.timeoutRetries++
			}
		}
		timeout := m.cfg.chunkWait(first, last, timeouts)
		logger.InfoContext(ctx, "ota.chunk_sent", "timeout", timeout, "attempt", attempt, "reason", reason, "frame_bytes", len(frame))
		status, acked, err := m.waitAck(ctx, key, sent.Unix(), timeout, events)
		if err != nil {
			return attempt, err
		}
		if !acked {
			logger.WarnContext(ctx, "ota.chunk_timeout", "attempt", attempt, "elapsed", time.Since(sent))
			if timeouts >= maxTimeoutRetries {
				return attempt, errors.New("超时重传次数已耗尽")
			}
			timeouts++
			reason = "timeout"
		} else {
			logger.InfoContext(ctx, "ota.chunk_ack", "attempt", attempt, "elapsed", time.Since(sent), "status", status, "source", events.source)
			switch status {
			case 0:
				return attempt, nil
			case 1, 2:
				if wrong >= m.cfg.MaxWrong {
					return attempt, errors.New("错误应答重传次数已耗尽")
				}
				wrong++
				reason = "wrong_ack"
			default:
				return attempt, fmt.Errorf("未知应答状态 %d", status)
			}
		}
		if attempt >= maxChunkAttempts {
			return attempt, errors.New("单包总发送次数已耗尽")
		}
	}
}

// ackEvents 仅在单任务的升级协程内复用，记录本次读取来源和仍可用的通知通道。
type ackEvents struct {
	updates <-chan *redis.Message
	source  string
}

// waitAck 在截止时也读取一次应答。只有读成功且无有效应答才算超时，取消或截止读取失败直接返回。
func (m *Manager) waitAck(ctx context.Context, key string, sent int64, timeout time.Duration, events *ackEvents) (int64, bool, error) {
	// 无效或重复通知不重置本次发送的截止时间，也不影响固定轮询节奏。
	until := time.Now().Add(timeout)
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(m.cfg.PollInterval)
	defer ticker.Stop()
	for {
		expired := false
		select {
		case <-ctx.Done():
			return 0, false, ctx.Err()
		case <-deadline.C:
			events.source = "deadline"
			expired = true
		case <-ticker.C:
			events.source = "poll"
		case _, open := <-events.updates:
			if !open {
				// 禁用关闭的通道，避免空读忙循环，后续分包沿用轮询。
				events.updates = nil
				continue
			}
			// 消息只用于唤醒，真实状态必须取自设备的应答键。
			events.source = "event"
		}
		if !expired && !time.Now().Before(until) {
			expired = true
			events.source = "deadline"
		}
		raw, ok, err := m.store.GetRaw(ctx, key)
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
		if err != nil {
			// 沿用轮询容错；截止仍无法读到 Redis 时，不将存储故障记作设备超时。
			if expired {
				return 0, false, fmt.Errorf("读取应答失败: %w", err)
			}
			continue
		}
		if ok {
			// COMPAT: 设备上行 flag=2，并非下行分块标志。数字字符串与整数均可，禁止将小数截断为成功。
			var ack struct {
				CTime  json.Number `json:"ctime"`
				Status json.Number `json:"status"`
			}
			if json.Unmarshal([]byte(raw), &ack) == nil {
				ctime, tsErr := ack.CTime.Int64()
				status, statusErr := ack.Status.Int64()
				if tsErr == nil && ctime >= sent && statusErr == nil {
					if err := m.store.DeleteIfEqual(ctx, key, raw); err != nil {
						return 0, false, fmt.Errorf("消费应答失败: %w", err)
					}
					return status, true, nil
				}
			}
		}
		if expired {
			return 0, false, nil
		}
	}
}
