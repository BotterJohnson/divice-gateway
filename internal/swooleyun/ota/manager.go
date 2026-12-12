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
	TraceID     string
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
	inFlight map[string]struct{}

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
		inFlight:   make(map[string]struct{}),
		baseCtx:    ctx,
		baseCancel: cancel,
	}, nil
}

// Submit 提交单台设备的异步升级任务；若服务正在关停、该设备正在升级中或任务池已满则返回错误。
// 只有在成功占得设备互斥锁与协程池名额后才初始化 Redis 升级状态，避免被拒请求破坏进行中的任务。
func (m *Manager) Submit(task Task) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return ErrManagerClosed
	}
	if _, busy := m.inFlight[task.MacNo]; busy {
		m.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrDeviceBusy, task.MacNo)
	}
	m.inFlight[task.MacNo] = struct{}{}
	m.mu.Unlock()

	m.wg.Add(1)
	err := m.pool.Submit(func() {
		defer m.wg.Done()
		defer func() {
			m.mu.Lock()
			delete(m.inFlight, task.MacNo)
			m.mu.Unlock()
		}()
		m.runTask(task)
	})
	if err != nil {
		m.wg.Done()
		m.mu.Lock()
		delete(m.inFlight, task.MacNo)
		m.mu.Unlock()
		return fmt.Errorf("%w: %v", ErrPoolFull, err)
	}
	return nil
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

func (m *Manager) runTask(task Task) {
	ctx := logutil.WithTraceID(m.baseCtx, task.TraceID)
	_ = m.store.Delete(ctx, task.MacNo+":upgrade")
	callbackURL := task.CallbackURL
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

	cleanup := func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = m.store.Delete(cleanCtx, task.MacNo+":upgrade", task.MacNo+":upgrade_speed")
	}
	notify := func(code int, msg string) {
		if callbackURL == "" {
			return
		}
		form := url.Values{}
		form.Set("macno", task.MacNo)
		form.Set("code", strconv.Itoa(code))
		form.Set("msg", msg)
		form.Set("time", strconv.FormatInt(time.Now().Unix(), 10))
		cbCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		status, err := m.httpCli.PostForm(cbCtx, callbackURL, form.Encode())
		if err != nil {
			m.logger.WarnContext(ctx, "ota.callback_failed", "macno", task.MacNo, "url", callbackURL, "error", err)
		} else {
			m.logger.InfoContext(ctx, "ota.callback_sent", "macno", task.MacNo, "code", code, "http_status", status)
		}
	}

	fwBytes, err := m.httpCli.DownloadFirmware(ctx, task.FileURL)
	if err != nil {
		m.logger.WarnContext(ctx, "ota.download_failed", "macno", task.MacNo, "url", task.FileURL, "error", err)
		notify(0, "升级失败")
		cleanup()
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
			m.logger.WarnContext(ctx, "ota.cancelled", "macno", task.MacNo, "chunk", i, "total", totalChunks)
			notify(0, "升级失败")
			cleanup()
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
		m.logger.DebugContext(ctx, "ota.chunk_result", "macno", task.MacNo, "chunk", i, "total", totalChunks, "status", res, "speed", speed)

		switch res {
		case 0:
			// 本块成功，继续下一块
		case 1, 2:
			wrong++
			if wrong > m.cfg.MaxWrong {
				m.logger.WarnContext(ctx, "ota.max_retry_exceeded", "macno", task.MacNo, "wrong", wrong)
				notify(0, "升级失败")
				cleanup()
				return
			}
			i-- // 重发当前块
		default:
			m.logger.WarnContext(ctx, "ota.chunk_failed", "macno", task.MacNo, "chunk", i, "status", res)
			notify(0, "升级失败")
			cleanup()
			return
		}
	}

	m.logger.InfoContext(ctx, "ota.succeeded", "macno", task.MacNo, "chunks", totalChunks)
	notify(1, "升级成功")
	cleanup()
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
		m.logger.WarnContext(ctx, "ota.send_failed", "macno", macno, "offset", offset, "error", err)
		return -1
	}

	deadline := time.NewTimer(m.cfg.ChunkTimeout)
	defer deadline.Stop()
	ticker := time.NewTicker(m.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return -1
		case <-deadline.C:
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
