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
	"math"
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
)

const (
	chunkSize            = 512
	defaultChunkTimeout  = 15 * time.Second
	defaultPollInterval  = 300 * time.Millisecond
	defaultMaxRetryWrong = 5
)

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
	if cfg.ChunkTimeout <= 0 {
		cfg.ChunkTimeout = defaultChunkTimeout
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

func (m *Manager) runTask(task Task, releaseSlot func()) {
	ctx := logutil.WithTraceID(m.baseCtx, task.TraceID)
	callbackURL := task.CallbackURL

	var cleaned, notified bool
	cleanup := func() {
		if cleaned || m.store == nil {
			return
		}
		cleaned = true
		cleanCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = m.store.Delete(cleanCtx, task.MacNo+":upgrade", task.MacNo+":upgrade_speed")
	}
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
			m.logger.WarnContext(ctx, "ota.callback_failed", "macno", task.MacNo, "task_id", task.TaskID, "url", callbackURL, "error", err)
		} else {
			m.logger.InfoContext(ctx, "ota.callback_sent", "macno", task.MacNo, "task_id", task.TaskID, "code", code, "http_status", status)
		}
	}
	finish := func(code int, msg string) {
		// 先清理 Redis 升级状态再释放设备席位，避免回调触发的新任务状态被旧任务误删或撞锁。
		cleanup()
		releaseSlot()
		notify(code, msg)
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			m.logger.ErrorContext(ctx, "ota.task_panic", "macno", task.MacNo, "task_id", task.TaskID, "panic", recovered)
			finish(0, "升级失败")
			return
		}
		cleanup()
		releaseSlot()
	}()

	_ = m.store.Delete(ctx, task.MacNo+":upgrade")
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
		m.logger.WarnContext(ctx, "ota.download_failed", "macno", task.MacNo, "task_id", task.TaskID, "url", task.FileURL, "error", err)
		finish(0, "升级失败")
		return
	}

	_ = m.store.SetJSON(ctx, task.MacNo+":upgrade", map[string]int{"status": 1})

	// COMPAT: 对齐 PHP 512 字节分块；当固件恰为 512 整数倍时，Go 将最后一个真实块标 flag=1，
	// FIXME: 原 PHP while(!feof($fp)) 对整 512B 倍数固件会多读出一个空块并用 0xFF 填充后标 flag=1，
	// 需用 512 整数倍真机固件实测确认设备端是否依赖额外全 0xFF 尾块。
	totalChunks := (len(fwBytes) + chunkSize - 1) / chunkSize
	wrong := 0

	for i := 0; i < totalChunks; i++ {
		if ctx.Err() != nil {
			m.logger.WarnContext(ctx, "ota.cancelled", "macno", task.MacNo, "task_id", task.TaskID, "chunk", i, "total", totalChunks)
			finish(0, "升级失败")
			return
		}

		start := i * chunkSize
		end := start + chunkSize
		if end > len(fwBytes) {
			end = len(fwBytes)
		}
		flag := uint8(0)
		if i+1 == totalChunks {
			flag = 1
		}

		res := m.sendAndWaitChunk(ctx, task.MacNo, flag, uint32(start), fwBytes[start:end], task.Version)
		speed := fmt.Sprintf("%d%%", int(math.Ceil(float64(i+1)/float64(totalChunks)*100)))
		_ = m.store.SetString(ctx, task.MacNo+":upgrade_speed", speed)
		m.logger.DebugContext(ctx, "ota.chunk_result", "macno", task.MacNo, "task_id", task.TaskID, "chunk", i, "total", totalChunks, "status", res, "speed", speed)

		switch res {
		case 0:
			// 本块成功，继续下一块
		case 1, 2:
			wrong++
			if wrong > m.cfg.MaxWrong {
				m.logger.WarnContext(ctx, "ota.max_retry_exceeded", "macno", task.MacNo, "task_id", task.TaskID, "wrong", wrong)
				finish(0, "升级失败")
				return
			}
			i-- // 重发当前块
		default:
			m.logger.WarnContext(ctx, "ota.chunk_failed", "macno", task.MacNo, "task_id", task.TaskID, "chunk", i, "status", res)
			finish(0, "升级失败")
			return
		}
	}

	m.logger.InfoContext(ctx, "ota.succeeded", "macno", task.MacNo, "task_id", task.TaskID, "chunks", totalChunks)
	finish(1, "升级成功")
}

func (m *Manager) sendAndWaitChunk(ctx context.Context, macno string, flag uint8, offset uint32, chunk []byte, version string) int {
	frame, err := protocol.BuildUpgradeChunkFrame(macno, flag, version, offset, chunk)
	if err != nil {
		m.logger.WarnContext(ctx, "ota.build_frame_failed", "macno", macno, "offset", offset, "error", err)
		return -1
	}

	info, found, err := m.store.GetDeviceInfo(ctx, macno)
	if err != nil || !found {
		m.logger.WarnContext(ctx, "ota.device_not_found", "macno", macno, "error", err)
		return -1
	}

	sendTime := time.Now().Unix()
	_ = m.store.Delete(ctx, macno+":update")
	if err := m.sender.SendDevice(info.IP, info.Port, frame); err != nil {
		m.logger.ErrorContext(ctx, "ota.send_failed", "macno", macno, "offset", offset, "error", err)
		return -1
	}

	deadline := time.NewTimer(m.cfg.ChunkTimeout)
	defer deadline.Stop()
	ticker := time.NewTicker(m.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			m.logger.InfoContext(ctx, "ota.chunk_canceled", "macno", macno, "offset", offset)
			return -1
		case <-deadline.C:
			m.logger.WarnContext(ctx, "ota.chunk_timeout", "macno", macno, "offset", offset, "timeout", m.cfg.ChunkTimeout)
			return -1
		case <-ticker.C:
			rawStr, ok, err := m.store.GetRaw(ctx, macno+":update")
			if err != nil || !ok {
				continue
			}
			var res map[string]any
			if err := json.Unmarshal([]byte(rawStr), &res); err != nil {
				continue
			}
			if store.FlexInt64(res["ctime"]) < sendTime {
				continue
			}
			// 校验 status 字段存在且为合法数字，避免缺失/非法字段被误判为成功值 0。
			statusVal, statusOK := store.FlexInt64OK(res["status"])
			if !statusOK {
				continue
			}
			// 若设备应答包含 flag 字段，须与当前块标志匹配，防止消费不同阶段的迟到应答。
			if rawFlag, hasFlag := res["flag"]; hasFlag {
				if ackFlag, ok := store.FlexInt64OK(rawFlag); ok && ackFlag != int64(flag) {
					continue
				}
			}
			_ = m.store.DeleteIfEqual(ctx, macno+":update", rawStr)
			return int(statusVal)
		}
	}
}
