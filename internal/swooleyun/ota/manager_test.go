// 本文件对 OTA 管理器的设备席位预留、关停排空、异常释放与 task_id 回调透传做隔离单元测试。
package ota

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"gateway-szld/internal/redisclient"
	"gateway-szld/internal/swooleyun/httpclient"
	"gateway-szld/internal/swooleyun/store"
	"gateway-szld/internal/swooleyun/udp"

	"github.com/alicebob/miniredis/v2"
)

type otaTestDeps struct {
	mr      *miniredis.Miniredis
	redis   *redisclient.RedisUtil
	store   *store.Store
	sender  *udp.Sender
	httpCli *httpclient.Client
	logger  *slog.Logger
}

// newOTATestDeps 组装纯本地隔离的 miniredis、UDP 发送器与 HTTP 客户端依赖。
func newOTATestDeps(t *testing.T) *otaTestDeps {
	t.Helper()
	mr := miniredis.RunT(t)
	redisUtil, err := redisclient.NewRedisUtil(context.Background(), redisclient.RedisConfig{
		Addr: mr.Addr(),
		DB:   0,
	})
	if err != nil {
		t.Fatalf("连接 miniredis 失败: %v", err)
	}
	sender, err := udp.NewSender(udp.SenderConfig{
		BindAddr:    "127.0.0.1:0",
		MessageAddr: "127.0.0.1:19999",
	})
	if err != nil {
		_ = redisUtil.Close()
		t.Fatalf("初始化 UDP 发送器失败: %v", err)
	}
	deps := &otaTestDeps{
		mr:      mr,
		redis:   redisUtil,
		store:   store.NewStore(redisUtil, 2*time.Second),
		sender:  sender,
		httpCli: httpclient.New(httpclient.Config{MaxFirmwareBytes: 1 << 20}),
		logger:  slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	}
	t.Cleanup(func() {
		_ = sender.Close()
		_ = redisUtil.Close()
	})
	return deps
}

// TestReservationLifecycleAndAbnormalRelease 验证设备席位互斥、幂等释放、异常释放与错配防误删。
func TestReservationLifecycleAndAbnormalRelease(t *testing.T) {
	deps := newOTATestDeps(t)
	mgr, err := NewManager(Config{MaxWorkers: 2, ChunkTimeout: time.Second, PollInterval: 10 * time.Millisecond}, deps.store, deps.sender, deps.httpCli, deps.logger)
	if err != nil {
		t.Fatalf("创建 OTA 管理器失败: %v", err)
	}

	if _, err := mgr.Reserve("   "); !errors.Is(err, ErrInvalidMacNo) {
		t.Fatalf("空机号应返回 ErrInvalidMacNo, 实际 %v", err)
	}

	const macno = "0862813083763301"
	first, err := mgr.Reserve(macno)
	if err != nil {
		t.Fatalf("首次预留失败: %v", err)
	}
	if _, err := mgr.Reserve(macno); !errors.Is(err, ErrDeviceBusy) {
		t.Fatalf("同设备重复预留应返回 ErrDeviceBusy, 实际 %v", err)
	}

	first.Release()
	second, err := mgr.Reserve(macno)
	if err != nil {
		t.Fatalf("释放后再次预留失败: %v", err)
	}

	// 旧席位重复释放或再次提交不得影响新席位。
	first.Release()
	if err := first.Start(Task{MacNo: macno}); !errors.Is(err, ErrInvalidReservation) {
		t.Fatalf("已释放席位提交应返回 ErrInvalidReservation, 实际 %v", err)
	}
	if _, err := mgr.Reserve(macno); !errors.Is(err, ErrDeviceBusy) {
		t.Fatalf("新席位不应被旧席位重复释放清除, 实际 %v", err)
	}

	// 传入不匹配机号时应拒绝提交并释放当前席位。
	if err := second.Start(Task{MacNo: "0862813083763399"}); !errors.Is(err, ErrInvalidReservation) {
		t.Fatalf("机号不匹配应返回 ErrInvalidReservation, 实际 %v", err)
	}

	// 模拟预检阶段 panic，验证 defer Release 正常归还席位且不阻塞关停。
	func() {
		defer func() {
			if recover() == nil {
				t.Fatalf("期望捕获测试 panic")
			}
		}()
		res, err := mgr.Reserve(macno)
		if err != nil {
			t.Fatalf("错配释放后重新预留失败: %v", err)
		}
		defer res.Release()
		panic("simulated precheck panic")
	}()

	reacquired, err := mgr.Reserve(macno)
	if err != nil {
		t.Fatalf("panic 释放后重新预留失败: %v", err)
	}
	reacquired.Release()

	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := mgr.Close(closeCtx); err != nil {
		t.Fatalf("所有席位释放后 Close 不应超时: %v", err)
	}
}

// TestReservationCloseCancelsContextAndRejectsStart 验证关停期间预留上下文立即取消且提交返回 ErrManagerClosed。
func TestReservationCloseCancelsContextAndRejectsStart(t *testing.T) {
	deps := newOTATestDeps(t)
	mgr, err := NewManager(Config{MaxWorkers: 2, ChunkTimeout: time.Second, PollInterval: 10 * time.Millisecond}, deps.store, deps.sender, deps.httpCli, deps.logger)
	if err != nil {
		t.Fatalf("创建 OTA 管理器失败: %v", err)
	}

	const macno = "0862813083763302"
	res, err := mgr.Reserve(macno)
	if err != nil {
		t.Fatalf("预留失败: %v", err)
	}
	headCtx, cancelHead := res.Context(context.Background())
	defer cancelHead()

	closeDone := make(chan error, 1)
	go func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		closeDone <- mgr.Close(closeCtx)
	}()

	select {
	case <-headCtx.Done():
	case <-time.After(time.Second):
		t.Fatalf("Close 未及时取消预留关联的上下文")
	}
	if !res.Closed() {
		t.Fatalf("关停后 Reservation.Closed 应返回 true")
	}
	if err := res.Start(Task{MacNo: macno}); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("关停后提交席位应返回 ErrManagerClosed, 实际 %v", err)
	}

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("释放席位后 Close 失败: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("释放席位后 Close 未返回")
	}
}

// TestRunTaskPanicRecoveryReleasesSlotAndNotifies 验证工作协程内部 panic 时能兜底释放设备席位并回调失败。
func TestRunTaskPanicRecoveryReleasesSlotAndNotifies(t *testing.T) {
	deps := newOTATestDeps(t)
	cbCh := make(chan url.Values, 1)
	cbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(body))
		cbCh <- vals
		w.WriteHeader(http.StatusOK)
	}))
	defer cbSrv.Close()

	// 刻意传入 nil store 触发 runTask 内部 panic，验证异常恢复与席位释放。
	mgr, err := NewManager(Config{MaxWorkers: 1, ChunkTimeout: time.Second, PollInterval: 10 * time.Millisecond}, nil, deps.sender, deps.httpCli, deps.logger)
	if err != nil {
		t.Fatalf("创建 OTA 管理器失败: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := mgr.Close(ctx); err != nil {
			t.Fatalf("Close 失败: %v", err)
		}
	}()

	const macno = "0862813083763303"
	if err := mgr.Submit(Task{
		MacNo:       macno,
		FileURL:     cbSrv.URL + "/firmware.bin",
		CallbackURL: cbSrv.URL + "/cb",
		Version:     "1000",
		TaskID:      "task-panic-1",
	}); err != nil {
		t.Fatalf("提交任务失败: %v", err)
	}

	select {
	case vals := <-cbCh:
		if vals.Get("code") != "0" || vals.Get("msg") != "升级失败" || vals.Get("task_id") != "task-panic-1" {
			t.Fatalf("panic 兜底回调内容异常: %v", vals)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("未收到 panic 兜底失败回调")
	}

	res, err := mgr.Reserve(macno)
	if err != nil {
		t.Fatalf("panic 恢复后设备席位应已释放: %v", err)
	}
	res.Release()
}

// TestManagerCloseCancelsRunningTaskAndPropagatesTaskID 验证运行中任务被关停中止后清理 Redis 并透传 task_id 回调失败。
func TestManagerCloseCancelsRunningTaskAndPropagatesTaskID(t *testing.T) {
	deps := newOTATestDeps(t)
	const macno = "0862813083763304"

	rawDevice, err := json.Marshal(map[string]any{
		"ip":       "127.0.0.1",
		"port":     17518,
		"lastbeat": time.Now().Unix(),
	})
	if err != nil {
		t.Fatalf("构造设备信息失败: %v", err)
	}
	if err := deps.mr.Set(macno+":COM", string(rawDevice)); err != nil {
		t.Fatalf("写入设备信息失败: %v", err)
	}

	var (
		mu       sync.Mutex
		cbValues []url.Values
	)
	cbReady := make(chan struct{}, 2)
	downloaded := make(chan struct{})
	var dlOnce sync.Once

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fw.bin":
			dlOnce.Do(func() { close(downloaded) })
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("firmware-bytes"))
		case "/dl-fail.bin":
			w.WriteHeader(http.StatusInternalServerError)
		default:
			body, _ := io.ReadAll(r.Body)
			vals, _ := url.ParseQuery(string(body))
			mu.Lock()
			cbValues = append(cbValues, vals)
			mu.Unlock()
			cbReady <- struct{}{}
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	mgr, err := NewManager(Config{MaxWorkers: 2, ChunkTimeout: 5 * time.Second, PollInterval: 20 * time.Millisecond}, deps.store, deps.sender, deps.httpCli, deps.logger)
	if err != nil {
		t.Fatalf("创建 OTA 管理器失败: %v", err)
	}

	// 旧请求不传 task_id，下载失败回调不应包含 task_id 字段。
	if err := mgr.Submit(Task{
		MacNo:       "0862813083763305",
		FileURL:     srv.URL + "/dl-fail.bin",
		CallbackURL: srv.URL + "/cb",
		Version:     "1000",
	}); err != nil {
		t.Fatalf("提交旧请求任务失败: %v", err)
	}
	select {
	case <-cbReady:
	case <-time.After(2 * time.Second):
		t.Fatalf("未收到下载失败回调")
	}
	mu.Lock()
	legacyCB := cbValues[0]
	mu.Unlock()
	if legacyCB.Get("code") != "0" || legacyCB.Has("task_id") {
		t.Fatalf("旧请求下载失败回调不应带 task_id: %v", legacyCB)
	}

	// 新请求携带 task_id，进入分块等待后触发关停。
	if err := mgr.Submit(Task{
		MacNo:       macno,
		FileURL:     srv.URL + "/fw.bin",
		CallbackURL: srv.URL + "/cb",
		Version:     "1000",
		TaskID:      "task-close-42",
	}); err != nil {
		t.Fatalf("提交任务失败: %v", err)
	}
	select {
	case <-downloaded:
	case <-time.After(2 * time.Second):
		t.Fatalf("固件未开始下载")
	}
	// 等任务写完 :upgrade 进入分块等待后再关停。
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !deps.mr.Exists(macno+":upgrade") {
		time.Sleep(10 * time.Millisecond)
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := mgr.Close(closeCtx); err != nil {
		t.Fatalf("关停 OTA 管理器失败: %v", err)
	}

	select {
	case <-cbReady:
	case <-time.After(2 * time.Second):
		t.Fatalf("关停取消任务后未收到失败回调")
	}
	mu.Lock()
	cancelCB := cbValues[1]
	mu.Unlock()
	if cancelCB.Get("code") != "0" || cancelCB.Get("msg") != "升级失败" || cancelCB.Get("task_id") != "task-close-42" {
		t.Fatalf("关停失败回调内容异常: %v", cancelCB)
	}
	if deps.mr.Exists(macno+":upgrade") || deps.mr.Exists(macno+":upgrade_speed") {
		t.Fatalf("关停中止后应清理 :upgrade 与 :upgrade_speed")
	}
}
