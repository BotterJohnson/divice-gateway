// 本文件实现 ShouhuojiCtl 的 9 个兼容控制接口，独立的 09CC 入口见 amap2.go：
// start、stop、mode、modeSet、prescription、amap、check_upgrade、upgrade、sendMessage。
// COMPAT: 行为与原 PHP ShouhuojiCtl.php 对齐，并修复了 start 先发包后写监控键的竞态、
// check_upgrade 离线调用未定义 _return 的缺陷，以及同设备并发覆盖应答键的问题。
package api

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"gateway-szld/internal/logutil"
	"gateway-szld/internal/swooleyun/httpclient"
	"gateway-szld/internal/swooleyun/ota"
	"gateway-szld/internal/swooleyun/protocol"
	"gateway-szld/internal/swooleyun/store"

	"github.com/gin-gonic/gin"
)

const (
	deviceLockShards       = 256
	deviceOnlineTTLSeconds = 60
	defaultSyncWait        = 5 * time.Second
	defaultCheckUpWait     = 20 * time.Second
	defaultStartTimeout    = 15 * time.Second
	defaultPollInterval    = 100 * time.Millisecond
	checkUpPollInterval    = 200 * time.Millisecond
)

// HandlerConfig 控制同步等待时长、超时回调与并发上限。
type HandlerConfig struct {
	Geo2                   Geo2Config      // 仅影响 09CC 采集，不参与旧定位和设备控制。
	SyncWaitTimeout        time.Duration   // mode/modeSet/prescription/amap 默认 5s
	StopWaitTimeout        time.Duration   // stop 默认 5s（配 0 可发包即返回）
	CheckUpgradeTimeout    time.Duration   // check_upgrade 默认 20s
	StartCallbackDelay     time.Duration   // start 无应答超时回调延迟，默认 15s
	PollInterval           time.Duration   // 同步应答轮询间隔，默认 100ms
	PrescriptionRetryWaits []time.Duration // 可选覆盖处方 09CA 错相重试等待档位（主要供测试注入短时长）
	MaxStartWatchers       int             // 允许同时挂起的 start 超时兜底任务上限
}

// Sender 由现有 UDP 发送器实现，便于在本地用内存替身核对发包次序与内容。
type Sender interface {
	SendDevice(ip string, port int, command []byte) error
	SendMessage(payload []byte) error
}

// Handler 承接全部设备控制与消息转发请求。
type Handler struct {
	cfg     HandlerConfig
	store   *store.Store
	sender  Sender
	httpCli *httpclient.Client
	otaMgr  *ota.Manager
	logger  *slog.Logger
	logs    *logutil.Limiter

	// 固定分片锁：保证同 macno 的同步控制指令串行，零内存增长，防止覆盖共享应答键（如 :09C6）。
	deviceLocks [deviceLockShards]sync.Mutex

	// 处方 09CB 共享 Pub/Sub 唤醒中心（进程级复用 1 条订阅连接）。
	presSub *prescriptionSub

	// start 15 秒超时兜底任务的有界并发控制与生命周期管理。
	watcherSem chan struct{}
	closeMu    sync.Mutex
	closed     bool
	baseCtx    context.Context
	baseCancel context.CancelFunc
	wg         sync.WaitGroup
}

// NewHandler 创建业务控制器实例。
func NewHandler(
	cfg HandlerConfig,
	st *store.Store,
	sender Sender,
	httpCli *httpclient.Client,
	otaMgr *ota.Manager,
	logger *slog.Logger,
) *Handler {
	if cfg.SyncWaitTimeout <= 0 {
		cfg.SyncWaitTimeout = defaultSyncWait
	}
	if cfg.StopWaitTimeout < 0 {
		cfg.StopWaitTimeout = defaultSyncWait
	}
	if cfg.CheckUpgradeTimeout <= 0 {
		cfg.CheckUpgradeTimeout = defaultCheckUpWait
	}
	if cfg.StartCallbackDelay <= 0 {
		cfg.StartCallbackDelay = defaultStartTimeout
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.MaxStartWatchers <= 0 {
		cfg.MaxStartWatchers = 2048
	}
	if logger == nil {
		logger = slog.Default()
	}

	apiLogger := logger.With("component", "api")
	logs := logutil.NewLimiter(apiLogger)
	ctx, cancel := context.WithCancel(context.Background())
	return &Handler{
		cfg:        cfg,
		store:      st,
		sender:     sender,
		httpCli:    httpCli,
		otaMgr:     otaMgr,
		logs:       logs,
		logger:     apiLogger,
		presSub:    newPrescriptionSub(st, ctx, logs),
		watcherSem: make(chan struct{}, cfg.MaxStartWatchers),
		baseCtx:    ctx,
		baseCancel: cancel,
	}
}

// Close 停止接受新的 start 超时监控，取消已挂起的定时器并在期限内等待退出。
func (h *Handler) Close(ctx context.Context) error {
	h.closeMu.Lock()
	h.closed = true
	h.closeMu.Unlock()

	h.baseCancel()
	if h.presSub != nil {
		h.presSub.startClose()
	}
	done := make(chan struct{})
	go func() {
		h.wg.Wait()
		if h.presSub != nil {
			h.presSub.wait()
		}
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *Handler) lockDevice(macno string) func() {
	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(macno))
	idx := hasher.Sum32() % deviceLockShards
	h.deviceLocks[idx].Lock()
	return h.deviceLocks[idx].Unlock
}

// apiResponse 保持与 PHP Response::writeJson 一致的 JSON 信封。
// COMPAT: PHP writeJson 把业务 code 传给 HTTP status；Go 统一返回 HTTP 200，业务 code 放在 body 中。
type apiResponse struct {
	Code any    `json:"code"`
	Data any    `json:"data"`
	Msg  string `json:"msg"`
}

func writeJSON(c *gin.Context, code any, data any, msg string) {
	c.Set("business_code", code)
	if code == 0 || code == "0" {
		c.Set("failure_reason", msg)
	}
	c.JSON(http.StatusOK, apiResponse{
		Code: code,
		Data: data,
		Msg:  msg,
	})
}

func isDeviceOnline(info *store.DeviceInfo) bool {
	return info != nil && info.LastBeat+deviceOnlineTTLSeconds >= time.Now().Unix()
}

// Start 处理设备开启指令（0x09C001），并在 15 秒无设备应答时异步触发超时回调。
func (h *Handler) Start(c *gin.Context) {
	ctx := c.Request.Context()
	p := ParseRequestParams(c)

	macno := strings.TrimSpace(p.String("macno", ""))
	c.Set("macno", macno)
	sysnumU64 := p.Uint64("sysnum", 0)
	duration := uint32(p.Uint64("time", 0))
	money := uint32(p.Uint64("money", 0))
	startType := strings.TrimSpace(p.String("type", ""))
	notifyURL := strings.TrimSpace(p.String("notify_url", ""))

	if macno == "" || sysnumU64 == 0 || notifyURL == "" || sysnumU64 > 0xFFFFFFFF {
		writeJSON(c, 0, "", "参数错误")
		return
	}
	sysnum := uint32(sysnumU64)

	info, found, err := h.store.GetDeviceInfo(ctx, macno)
	if err != nil {
		h.logs.LimitedContext(ctx, slog.LevelError, "start.redis_error", "macno", macno, "error", err)
		writeJSON(c, 0, "", "设备不存在")
		return
	}
	if !found {
		writeJSON(c, 0, "", "设备不存在")
		return
	}
	if !isDeviceOnline(info) {
		h.logger.InfoContext(ctx, "start.device_offline", "macno", macno, "lastbeat", info.LastBeat)
		writeJSON(c, 0, "", "设备不在线")
		return
	}

	frame, err := protocol.BuildStartFrame(macno, sysnum, money, startType, duration)
	if err != nil {
		h.logger.WarnContext(ctx, "start.build_frame_failed", "macno", macno, "error", err)
		writeJSON(c, 0, "", "参数错误")
		return
	}

	// COMPAT: PHP 发包后启动轮询。Go 发包前先预留监控名额，池满或关停时拒单。
	if !h.reserveStartWatcher() {
		h.logger.WarnContext(ctx, "start.watcher_unavailable", "macno", macno, "sysnum", sysnum)
		writeJSON(c, 0, "", "服务繁忙")
		return
	}
	watcherStarted := false
	// 发包前退出时收回尚未移交的兜底任务名额。
	defer func() {
		if !watcherStarted {
			h.releaseStartWatcher()
		}
	}()

	watchData := p.Raw()
	watchData["ctime"] = time.Now().Unix()
	respKey := fmt.Sprintf("%s:response_%d", macno, sysnum)

	// COMPAT: PHP 分两次写入，监控记录在发包后才写。Go 同时写入两个键，成功后才发包。
	// FIXME: 设备 ACK 只携带业务流水，迟到的 ACK 仍可能解除同流水重试的监控。
	snapshot, err := h.store.SetStartWatch(ctx, macno, respKey, notifyURL, rand.Text(), watchData)
	if err != nil {
		h.logs.LimitedContext(ctx, slog.LevelError, "start.set_watch_failed", "macno", macno, "key", respKey, "error", err)
		writeJSON(c, 0, "", "发送失败")
		return
	}

	if err := h.sender.SendDevice(info.IP, info.Port, frame); err != nil {
		// :start 是设备级回调地址，沿用 PHP 的保留行为，供已下发指令的迟到应答使用。
		if _, cleanupErr := h.store.CompareAndDelete(context.WithoutCancel(ctx), respKey, snapshot); cleanupErr != nil {
			h.logger.WarnContext(ctx, "start.rollback_watch_failed", "macno", macno, "key", respKey, "error", cleanupErr)
		}
		h.logs.LimitedContext(ctx, slog.LevelError, "start.send_failed", "macno", macno, "target", fmt.Sprintf("%s:%d", info.IP, info.Port), "error", err)
		writeJSON(c, 0, "", "发送失败")
		return
	}

	h.scheduleStartTimeout(macno, sysnum, notifyURL, respKey, snapshot, watchData, logutil.TraceIDFromContext(ctx))
	watcherStarted = true
	h.logger.InfoContext(ctx, "start.sent", "macno", macno, "sysnum", sysnum, "target", fmt.Sprintf("%s:%d", info.IP, info.Port))
	writeJSON(c, 1, info.Raw, "发送成功,请等待回调结果")
}

// reserveStartWatcher 预留监控名额，并将请求纳入关停等待。
func (h *Handler) reserveStartWatcher() bool {
	h.closeMu.Lock()
	defer h.closeMu.Unlock()
	if h.closed {
		return false
	}
	select {
	case h.watcherSem <- struct{}{}:
		h.wg.Add(1)
		return true
	default:
		return false
	}
}

// releaseStartWatcher 归还预留的监控名额。
func (h *Handler) releaseStartWatcher() {
	<-h.watcherSem
	h.wg.Done()
}

// scheduleStartTimeout 使用已预留的名额运行单次超时检查。
// COMPAT: PHP 每 100ms 按键名轮询。Go 到期时只原子领取本次请求写入的快照。
func (h *Handler) scheduleStartTimeout(macno string, sysnum uint32, notifyURL, respKey, snapshot string, data map[string]any, traceID string) {
	go func() {
		defer h.releaseStartWatcher()

		timer := time.NewTimer(h.cfg.StartCallbackDelay)
		defer timer.Stop()

		select {
		case <-h.baseCtx.Done():
			return
		case <-timer.C:
		}

		ctx := logutil.WithTraceID(h.baseCtx, traceID)
		claimed, err := h.store.CompareAndDelete(ctx, respKey, snapshot)
		if err != nil {
			h.logs.LimitedContext(ctx, slog.LevelError, "start.timeout_claim_failed", "macno", macno, "key", respKey, "error", err)
			return
		}
		if !claimed {
			h.logger.DebugContext(ctx, "start.timeout_skipped", "macno", macno, "sysnum", sysnum)
			// 同流水的重试也可能已覆盖原快照。
			// redisyun 已收到设备 09C001 应答并删除监控键，无需触发超时回调。
			return
		}

		h.logger.WarnContext(ctx, "start.ack_timeout", "macno", macno, "sysnum", sysnum)
		payloadData := make(map[string]any, len(data)+2)
		for k, v := range data {
			payloadData[k] = v
		}
		payloadData["status"] = -1
		payloadData["mactype"] = "start"

		body := encodeStartTimeoutForm(payloadData)
		status, err := h.httpCli.PostForm(ctx, notifyURL, body)
		if err != nil {
			h.logger.WarnContext(ctx, "start.timeout_callback_failed", "macno", macno, "sysnum", sysnum, "url", notifyURL, "error", err)
			return
		}
		h.logger.InfoContext(ctx, "start.timeout_callback_sent", "macno", macno, "sysnum", sysnum, "http_status", status)
	}()
}

// encodeStartTimeoutForm 按 PHP http_build_query($result) 编码超时回调表单。
func encodeStartTimeoutForm(data map[string]any) string {
	vals := url.Values{}
	vals.Set("code", "-1")
	vals.Set("msg", "设备无应答，接口请求超时")

	keys := make([]string, 0, len(data))
	for k := range data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if data[k] == nil {
			continue
		}
		vals.Set("data["+k+"]", fmt.Sprint(data[k]))
	}
	return vals.Encode()
}

// Stop 处理设备停止指令（0x09C101）。
func (h *Handler) Stop(c *gin.Context) {
	ctx := c.Request.Context()
	p := ParseRequestParams(c)

	macno := strings.TrimSpace(p.String("macno", ""))
	c.Set("macno", macno)
	sysnum := uint32(p.Uint64("sysnum", 0))
	notifyURL := strings.TrimSpace(p.String("notify_url", ""))
	sign := p.String("sign", "")

	if macno == "" {
		writeJSON(c, 0, "", "参数错误")
		return
	}

	unlock := h.lockDevice(macno)
	defer unlock()

	if err := h.store.SetJSON(ctx, macno+":stop", map[string]any{
		"_attempt": rand.Text(),
		"url":      notifyURL,
		"macno":    macno,
		"sign":     sign,
	}); err != nil {
		h.logs.LimitedContext(ctx, slog.LevelError, "stop.target_write_failed", "macno", macno, "error", err)
	}

	info, found, err := h.store.GetDeviceInfo(ctx, macno)
	if err != nil || !found {
		if err != nil {
			h.logs.LimitedContext(ctx, slog.LevelError, "device.lookup_failed", "macno", macno, "error", err)
		}
		writeJSON(c, 0, "", "设备不存在")
		return
	}

	// COMPAT: 对齐 PHP ShouhuojiCtl.php:75-80，若 :jump 含 sysnum/macnum 则覆盖请求中的 sysnum。
	rawSysnum := strings.TrimSpace(p.String("sysnum", ""))
	hasSysnum := rawSysnum != ""
	if jump, ok, _ := h.store.GetJumpInfo(ctx, macno); ok && jump.HasSys && jump.HasMac {
		sysnum = jump.SysNum
		hasSysnum = true
	}

	frame, err := protocol.BuildStopFrame(macno, sysnum)
	if err != nil {
		writeJSON(c, 0, "", "参数错误")
		return
	}
	if err := h.sender.SendDevice(info.IP, info.Port, frame); err != nil {
		h.logs.LimitedContext(ctx, slog.LevelError, "stop.send_failed", "macno", macno, "error", err)
		writeJSON(c, 0, "", "发送失败")
		return
	}

	h.logger.InfoContext(ctx, "stop.sent", "macno", macno, "sysnum", sysnum)
	if h.cfg.StopWaitTimeout <= 0 {
		writeJSON(c, 1, "", "发送成功")
		return
	}

	// COMPAT: 上游 apk/Index.php:333 调用 stop 不传 sysnum；无 :jump 时 PHP 拼出 <macno>:09C002（无尾随 0）。
	// FIXME: 当前 Go redisyun（及原 PHP 独立 redisyun）的 09C1 路径只发 HTTP 回调、不写 :09C002* 键，
	// 保持默认 SWOOLEYUN_STOP_WAIT_SECONDS=5 会导致每次 stop 空等 5 秒；确认上游仅读 code 后可将其设为 0。
	ackKey := macno + ":09C002"
	if hasSysnum {
		ackKey = fmt.Sprintf("%s:09C002%d", macno, sysnum)
	}
	ack := h.pollRedisReply(ctx, ackKey, h.cfg.StopWaitTimeout, h.cfg.PollInterval, func(m map[string]any) bool {
		ackSys, ok := store.FlexInt64OK(m["sysnum"])
		return ok && ackSys >= int64(sysnum)
	})
	if ack != nil {
		writeJSON(c, 1, ack, "发送成功")
		return
	}
	writeJSON(c, 1, "", "发送成功")
}

// Mode 处理设备模式设置指令（0x09C6）。
func (h *Handler) Mode(c *gin.Context) {
	h.handleMode(c, true)
}

// ModeSet 处理设备模式设置指令（0x09C6，与 mode 共用协议与串行保护）。
func (h *Handler) ModeSet(c *gin.Context) {
	h.handleMode(c, false)
}

func (h *Handler) handleMode(c *gin.Context, checkCtime bool) {
	ctx := c.Request.Context()
	p := ParseRequestParams(c)

	macno := strings.TrimSpace(p.String("macno", ""))
	c.Set("macno", macno)
	if macno == "" {
		writeJSON(c, 0, "", "参数错误")
		return
	}

	unlock := h.lockDevice(macno)
	defer unlock()

	info, found, err := h.store.GetDeviceInfo(ctx, macno)
	if err != nil || !found {
		if err != nil {
			h.logs.LimitedContext(ctx, slog.LevelError, "device.lookup_failed", "macno", macno, "error", err)
		}
		writeJSON(c, 0, "", "设备不存在")
		return
	}
	if !isDeviceOnline(info) {
		writeJSON(c, 0, "", "设备不在线")
		return
	}

	frame, err := protocol.BuildModeFrame(macno, protocol.ModeParams{
		Mode:      p.Uint8("mode", 0),
		MaxRate:   p.Uint8("max_rate", 0),
		MinRate:   p.Uint8("min_rate", 0),
		StartRate: p.Uint8("start_rate", 0),
		Time:      p.Uint8("time", 0),
		Key:       p.Uint8("key", 0),
		Value1:    p.Uint8("value1", 0),
		Value2:    p.Uint8("value2", 0),
	})
	if err != nil {
		writeJSON(c, 0, "", "参数错误")
		return
	}

	// COMPAT: PHP modeSet 不清旧键，此处统一先清旧 :09C6 防止串包；
	// TODO: 若确认下游不再依赖旧应答回显，可将 modeSet 也改为校验 ctime >= sendTime。
	ackKey := macno + ":09C6"
	if err := h.store.Delete(ctx, ackKey); err != nil {
		h.logs.LimitedContext(ctx, slog.LevelError, "ack.clear_failed", "macno", macno, "ack_key", ackKey, "error", err)
	}
	sendTime := time.Now().Unix()

	if err := h.sender.SendDevice(info.IP, info.Port, frame); err != nil {
		h.logs.LimitedContext(ctx, slog.LevelError, "mode.send_failed", "macno", macno, "error", err)
		writeJSON(c, 0, "", "发送失败")
		return
	}

	ack := h.pollRedisReply(ctx, ackKey, h.cfg.SyncWaitTimeout, h.cfg.PollInterval, func(m map[string]any) bool {
		if !checkCtime {
			return true
		}
		return store.FlexInt64(m["ctime"]) >= sendTime
	})
	if ack != nil {
		writeJSON(c, 1, ack, "发送成功")
		return
	}
	writeJSON(c, 1, "", "发送成功")
}

// Prescription 处理处方频率表下发指令（0x09CA），等待 0x09CB 应答。
func (h *Handler) Prescription(c *gin.Context) {
	ctx := c.Request.Context()
	p := ParseRequestParams(c)

	macno := strings.TrimSpace(p.String("macno", ""))
	c.Set("macno", macno)
	presData := strings.ToUpper(strings.TrimSpace(p.String("prescription_data", "")))

	frame, err := protocol.BuildPrescriptionFrame(macno, presData)
	if err != nil {
		writeJSON(c, 0, "", "参数错误")
		return
	}
	expectedNo, ok := expectedPrescriptionNo(frame)
	if !ok {
		writeJSON(c, 0, "", "参数错误")
		return
	}

	unlock := h.lockDevice(macno)
	defer unlock()

	if ctx.Err() != nil {
		h.logger.InfoContext(ctx, "ack.canceled",
			"macno", macno,
			"command", "09CB",
			"prescription_no", expectedNo,
			"attempts", 0,
			"wait_cost", time.Duration(0),
			"redis_errors", 0,
			"invalid_replies", 0,
			"mismatched_replies", 0,
		)
		writeJSON(c, 1, "", "发送成功")
		return
	}

	info, found, err := h.store.GetDeviceInfo(ctx, macno)
	if err != nil || !found {
		if err != nil {
			h.logs.LimitedContext(ctx, slog.LevelError, "device.lookup_failed", "macno", macno, "error", err)
		}
		writeJSON(c, 0, "", "设备不存在")
		return
	}
	if !isDeviceOnline(info) {
		writeJSON(c, 0, "", "设备不在线")
		return
	}

	ack, sent := h.waitPrescriptionReply(ctx, macno, info, frame, expectedNo)
	if !sent {
		writeJSON(c, 0, "", "发送失败")
		return
	}
	if ack != nil {
		writeJSON(c, 1, ack, "发送成功")
		return
	}
	writeJSON(c, 1, "", "发送成功")
}

// Amap 处理高德定位查询指令（0x09C8）。
func (h *Handler) Amap(c *gin.Context) {
	ctx := c.Request.Context()
	p := ParseRequestParams(c)

	macno := strings.TrimSpace(p.String("macno", ""))
	c.Set("macno", macno)
	if macno == "" {
		writeJSON(c, 0, "", "参数错误")
		return
	}

	unlock := h.lockDevice(macno)
	defer unlock()

	info, found, err := h.store.GetDeviceInfo(ctx, macno)
	if err != nil || !found {
		if err != nil {
			h.logs.LimitedContext(ctx, slog.LevelError, "device.lookup_failed", "macno", macno, "error", err)
		}
		writeJSON(c, 0, "", "设备不存在")
		return
	}
	if !isDeviceOnline(info) {
		writeJSON(c, 0, "", "设备不在线")
		return
	}

	frame, err := protocol.BuildAmapFrame(macno)
	if err != nil {
		writeJSON(c, 0, "", "参数错误")
		return
	}

	// COMPAT: PHP amap 不清旧键，此处先清旧 :09C8 防止读到历史定位结果。
	ackKey := macno + ":09C8"
	if err := h.store.Delete(ctx, ackKey); err != nil {
		h.logs.LimitedContext(ctx, slog.LevelError, "ack.clear_failed", "macno", macno, "ack_key", ackKey, "error", err)
	}

	if err := h.sender.SendDevice(info.IP, info.Port, frame); err != nil {
		h.logs.LimitedContext(ctx, slog.LevelError, "amap.send_failed", "macno", macno, "error", err)
		writeJSON(c, 0, "", "发送失败")
		return
	}

	ack := h.pollRedisReply(ctx, ackKey, h.cfg.SyncWaitTimeout, h.cfg.PollInterval, nil)
	if ack != nil {
		writeJSON(c, 1, ack, "发送成功")
		return
	}
	writeJSON(c, 1, "", "发送成功")
}

// CheckUpgrade 处理升级查询指令（0x09C2），同机 OTA 占用期间拒绝查询，否则最长等待 20 秒。
func (h *Handler) CheckUpgrade(c *gin.Context) {
	ctx := c.Request.Context()
	p := ParseRequestParams(c)

	macno := strings.TrimSpace(p.String("macno", ""))
	c.Set("macno", macno)
	version := strings.TrimSpace(p.String("version", "0"))
	devType := strings.TrimSpace(p.String("dev_type", "0"))

	if macno == "" {
		// COMPAT: 修复 PHP ShouhuojiCtl.php:458-460 写错变量名 $ret 而非 $returndata 的缺陷。
		writeJSON(c, 0, "", "缺少参数")
		return
	}

	// 升级入口保留机号大小写，统一用大写检查席位，Redis 键仍使用原机号。
	otaMac := strings.ToUpper(macno)
	if h.otaMgr.Geo2InFlight(otaMac) {
		writeJSON(c, 0, "", "设备升级中")
		return
	}

	// COMPAT: 与原 PHP 一致，check_upgrade 不占用 stop/mode/amap 共用的设备锁，
	// 因为其使用独立键 :check_update，且 20 秒等待会阻塞上游 8 秒超时的用户控制指令。
	// TODO: 后续可针对同设备重复 check_upgrade 单独做轻量去重（singleflight），不影响控制指令。

	info, found, err := h.store.GetDeviceInfo(ctx, macno)
	if err != nil || !found {
		if err != nil {
			h.logs.LimitedContext(ctx, slog.LevelError, "device.lookup_failed", "macno", macno, "error", err)
		}
		writeJSON(c, 0, "", "设备不存在")
		return
	}
	if !isDeviceOnline(info) {
		// COMPAT: 修复 PHP ShouhuojiCtl.php:467 调用未定义方法 $this->_return(-4, "设备不在线") 的致命错误。
		writeJSON(c, 0, "", "设备不在线")
		return
	}

	frame, err := protocol.BuildCheckUpgradeFrame(macno, version, devType)
	if err != nil {
		writeJSON(c, 0, "", "参数错误")
		return
	}

	ackKey := macno + ":check_update"
	if err := h.store.Delete(ctx, ackKey); err != nil {
		h.logs.LimitedContext(ctx, slog.LevelError, "ack.clear_failed", "macno", macno, "ack_key", ackKey, "error", err)
	}
	// Redis 访问期间可能新预留席位，发送前复查，不持锁等待网络或应答。
	if h.otaMgr.Geo2InFlight(otaMac) {
		writeJSON(c, 0, "", "设备升级中")
		return
	}
	sendTime := time.Now().Unix()

	if err := h.sender.SendDevice(info.IP, info.Port, frame); err != nil {
		h.logs.LimitedContext(ctx, slog.LevelError, "check_upgrade.send_failed", "macno", macno, "error", err)
		writeJSON(c, 0, "", "发送失败")
		return
	}

	// 丢弃本次查询之前的升级应答。
	ack := h.pollRedisReply(ctx, ackKey, h.cfg.CheckUpgradeTimeout, checkUpPollInterval, func(m map[string]any) bool {
		return store.FlexInt64(m["ctime"]) >= sendTime
	})
	if ack != nil {
		writeJSON(c, 1, ack, "发送成功")
		return
	}
	writeJSON(c, 1, "", "发送成功")
}

// Upgrade 受理设备 OTA 固件升级请求，校验固件存在后异步分块下发（0x09C3）。
func (h *Handler) Upgrade(c *gin.Context) {
	ctx := c.Request.Context()
	p := ParseRequestParams(c)

	macno := strings.TrimSpace(p.String("macno", ""))
	c.Set("macno", macno)
	filePath := strings.TrimSpace(p.String("path", ""))
	callbackURL := strings.TrimSpace(p.String("url", ""))
	version := strings.TrimSpace(p.String("version", ""))
	taskID := strings.TrimSpace(p.String("task_id", ""))

	if macno == "" || filePath == "" {
		writeJSON(c, 0, "", "参数错误")
		return
	}

	// 先保留同设备唯一升级席位再执行 HEAD，避免重复请求因无效文件误发失败回调。
	res, err := h.otaMgr.Reserve(macno)
	if err != nil {
		h.logger.WarnContext(ctx, "upgrade.reserve_rejected", "macno", macno, "task_id", taskID, "error", err)
		if !errors.Is(err, ota.ErrDeviceBusy) {
			h.notifyOTAFailureAsync(ctx, macno, callbackURL, taskID)
		}
		writeJSON(c, 0, "", err.Error())
		return
	}
	defer res.Release()

	headCtx, cancelHead := res.Context(ctx)
	fileExists := h.httpCli.CheckFileExists(headCtx, filePath)
	cancelHead()
	if !fileExists {
		closed := res.Closed()
		res.Release()
		if closed {
			h.logger.WarnContext(ctx, "upgrade.submit_rejected", "macno", macno, "task_id", taskID, "error", ota.ErrManagerClosed)
			h.notifyOTAFailureAsync(ctx, macno, callbackURL, taskID)
			writeJSON(c, 0, "", ota.ErrManagerClosed.Error())
			return
		}
		// COMPAT: 上游 Device.php:231 忽略本接口返回值并直接置数据库 is_update=1，
		// 若文件不存在且传入了回调 url，主动发失败回调解锁 is_update，防止设备卡死在升级中。
		h.notifyOTAFailureAsync(ctx, macno, callbackURL, taskID)
		writeJSON(c, 0, "", "文件不存在")
		return
	}

	err = res.Start(ota.Task{
		MacNo:       macno,
		FileURL:     filePath,
		CallbackURL: callbackURL,
		Version:     version,
		TaskID:      taskID,
		TraceID:     logutil.TraceIDFromContext(ctx),
	})
	if err != nil {
		h.logger.WarnContext(ctx, "upgrade.submit_rejected", "macno", macno, "task_id", taskID, "error", err)
		// COMPAT: 同机已在升级中（ErrDeviceBusy）时不发失败回调，交由正在运行的任务完成后回调解锁；
		// 若因协程池满/停机被拒，必须异步发失败回调，避免上游 is_update=1 永久卡死。
		if !errors.Is(err, ota.ErrDeviceBusy) {
			h.notifyOTAFailureAsync(ctx, macno, callbackURL, taskID)
		}
		writeJSON(c, 0, "", err.Error())
		return
	}

	// COMPAT: 保留 PHP ShouhuojiCtl.php:497 接单成功时 code 为字符串 "1" 的语义。
	writeJSON(c, "1", "", "升级中，请等待升级结果")
}

// notifyOTAFailureAsync 在 OTA 接单被拒或文件不存在时异步回调上游解锁 is_update 状态。
func (h *Handler) notifyOTAFailureAsync(ctx context.Context, macno, callbackURL, taskID string) {
	if callbackURL == "" {
		return
	}
	traceID := logutil.TraceIDFromContext(ctx)
	// 未关停时纳入关停等待，避免服务退出截断拒单或 404 失败回调。
	h.closeMu.Lock()
	tracked := !h.closed
	if tracked {
		h.wg.Add(1)
	}
	h.closeMu.Unlock()
	go func() {
		if tracked {
			defer h.wg.Done()
		}
		cbCtx, cancel := context.WithTimeout(logutil.WithTraceID(context.Background(), traceID), 8*time.Second)
		defer cancel()
		form := url.Values{}
		form.Set("macno", macno)
		form.Set("code", "0")
		form.Set("msg", "升级失败")
		form.Set("time", strconv.FormatInt(time.Now().Unix(), 10))
		if taskID != "" {
			form.Set("task_id", taskID)
		}
		status, err := h.httpCli.PostForm(cbCtx, callbackURL, form.Encode())
		if err != nil {
			h.logger.WarnContext(cbCtx, "upgrade.reject_callback_failed", "macno", macno, "task_id", taskID, "url", callbackURL, "error", err)
			return
		}
		h.logger.InfoContext(cbCtx, "upgrade.reject_callback_sent", "macno", macno, "task_id", taskID, "http_status", status)
	}()
}

// SendMessage 校验终端在线状态后将消息经 UDP 19999 转发至 message 网关。
func (h *Handler) SendMessage(c *gin.Context) {
	ctx := c.Request.Context()
	p := ParseRequestParams(c)

	rawDataVal, _ := p.RawValue("data")
	var dataStr string
	switch v := rawDataVal.(type) {
	case nil:
		dataStr = ""
	case string:
		dataStr = v
	default:
		if b, err := json.Marshal(v); err == nil {
			dataStr = string(b)
		}
	}
	udid := strings.TrimSpace(p.String("udid", ""))

	// COMPAT: 对齐 PHP ShouhuojiCtl.php:665-687 的三层 udid/data 提取逻辑，
	// 使用 json.RawMessage 保留原始数字精度与对象结构，确保 message/udp/forward.go 可直接解析 data.data。
	var sendPayload any
	if udid != "" {
		var rawObj json.RawMessage
		if json.Valid([]byte(dataStr)) {
			rawObj = json.RawMessage(dataStr)
			sendPayload = rawObj
		} else {
			sendPayload = dataStr
		}
	} else {
		var postMap map[string]json.RawMessage
		if json.Unmarshal([]byte(dataStr), &postMap) == nil {
			if u := extractScalarString(postMap["udid"]); u != "" {
				udid = u
				sendPayload = postMap["data"]
			} else if innerRaw, ok := postMap["data"]; ok {
				var innerMap map[string]json.RawMessage
				// 兼容内层 data 可能是 JSON 字符串或 JSON 对象
				var innerStr string
				if json.Unmarshal(innerRaw, &innerStr) == nil {
					_ = json.Unmarshal([]byte(innerStr), &innerMap)
				} else {
					_ = json.Unmarshal(innerRaw, &innerMap)
				}
				if innerMap != nil {
					if u := extractScalarString(innerMap["udid"]); u != "" {
						udid = u
						sendPayload = innerMap["data"]
					}
				}
			}
		}
	}

	c.Set("udid", udid)
	if udid == "" {
		writeJSON(c, 0, "", "终端不在线")
		return
	}

	term, found, err := h.store.GetTerminalInfo(ctx, udid)
	// 未打开页面时频繁产生无绑定消息，只在 DEBUG 访问日志记录。
	if err != nil {
		h.logs.LimitedContext(ctx, slog.LevelError, "sendmessage.redis_failed", "udid", udid, "error", err)
	} else if !found {
		c.Set("offline_reason", "binding_missing")
	} else if age := time.Now().Unix() - term.Time; age > deviceOnlineTTLSeconds {
		c.Set("offline_reason", "binding_expired")
		h.logs.LimitedContext(ctx, slog.LevelWarn, "sendmessage.binding_expired", "udid", udid, "age_seconds", age)
	} else {
		h.forwardMessage(c, udid, sendPayload, dataStr)
		return
	}
	writeJSON(c, 0, "", "终端不在线")
}

// forwardMessage 将已确认在线的终端消息提交给消息网关。
func (h *Handler) forwardMessage(c *gin.Context, udid string, sendPayload any, dataStr string) {
	ctx := c.Request.Context()
	envelope := map[string]any{
		"udid": udid,
		"data": sendPayload,
	}
	if traceID := logutil.TraceIDFromContext(ctx); traceID != "" {
		// message 网关已支持读取顶层 trace_id 字段串联跨服务日志追踪。
		envelope["trace_id"] = traceID
	}
	encoded, err := json.Marshal(envelope)
	if err != nil {
		writeJSON(c, 0, dataStr, "发送失败")
		return
	}

	if err := h.sender.SendMessage(encoded); err != nil {
		h.logs.LimitedContext(ctx, slog.LevelError, "sendmessage.udp_failed", "udid", udid, "error", err)
		writeJSON(c, 0, dataStr, "发送失败")
		return
	}
	writeJSON(c, 1, dataStr, "发送成功")
}

// extractScalarString 从 JSON RawMessage 安全提取标量字符串/数字，拒绝对象或数组，保留整数精度。
func extractScalarString(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" || trimmed[0] == '{' || trimmed[0] == '[' {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if json.Unmarshal(raw, &s) == nil {
			return strings.TrimSpace(s)
		}
		return ""
	}
	return trimmed
}

// pollRedisReply 在 timeout 期限内轮询指定 Redis 应答键，命中并满足 match 条件后原子比较删除并返回。
func (h *Handler) pollRedisReply(
	ctx context.Context,
	key string,
	timeout time.Duration,
	interval time.Duration,
	match func(map[string]any) bool,
) map[string]any {
	started := time.Now()
	macno, cmd, _ := strings.Cut(key, ":")
	var failures, invalid int
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-waitCtx.Done():
			attrs := []any{"macno", macno, "command", cmd, "wait_cost", time.Since(started), "redis_errors", failures, "invalid_replies", invalid}
			switch {
			case ctx.Err() != nil:
				h.logger.InfoContext(ctx, "ack.canceled", attrs...)
			case failures > 0 || invalid > 0:
				h.logs.LimitedContext(ctx, slog.LevelError, "ack.lookup_failed", attrs...)
			case cmd == "09C002":
				h.logger.InfoContext(ctx, "stop.wait_empty", attrs...)
			default:
				h.logs.LimitedContext(ctx, slog.LevelWarn, "ack.timeout", attrs...)
			}
			return nil
		case <-ticker.C:
			rawStr, ok, err := h.store.GetRaw(waitCtx, key)
			if err != nil && waitCtx.Err() == nil {
				failures++
			}
			if err != nil || !ok || rawStr == "" {
				continue
			}
			var val map[string]any
			if err := json.Unmarshal([]byte(rawStr), &val); err != nil || len(val) == 0 {
				invalid++
				continue
			}
			if match == nil || match(val) {
				if err := h.store.DeleteIfEqual(waitCtx, key, rawStr); err != nil {
					h.logs.LimitedContext(ctx, slog.LevelError, "ack.delete_failed", "macno", macno, "ack_key", key, "error", err)
				}
				h.logger.DebugContext(ctx, "ack.received", "macno", macno, "command", cmd, "wait_cost", time.Since(started), "redis_errors", failures)
				return val
			}
		}
	}
}
