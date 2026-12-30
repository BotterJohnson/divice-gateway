// 本文件实现处方指令（0x09CA / 0x09CB）的进程级共享 Pub/Sub 唤醒、错相短重试与处方编号精确匹配。
package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"strings"
	"sync"
	"time"

	"gateway-szld/internal/logutil"
	"gateway-szld/internal/swooleyun/store"

	"github.com/redis/go-redis/v9"
)

const (
	prescriptionSubRetryDelay     = 5 * time.Second
	prescriptionSubReconnectDelay = 1 * time.Second
)

// defaultPrescriptionWaits 采用 5 档非整秒错相重试窗口（合计 3.0s，发包时刻 0 / 0.28s / 0.65s / 1.25s / 2.25s），
// 首档 280ms 覆盖正常 Wi-Fi/4G RTT，后段在 1.25s 与 2.25s 补发覆盖 1.5~2.2s 短时下行黑洞。
var defaultPrescriptionWaits = [...]time.Duration{
	280 * time.Millisecond,
	370 * time.Millisecond,
	600 * time.Millisecond,
	1000 * time.Millisecond,
	750 * time.Millisecond,
}

// prescriptionSub 在单进程内复用一条 Redis 订阅连接，按大写机号唤醒等待 09CB 的请求。
type prescriptionSub struct {
	store   *store.Store
	baseCtx context.Context
	logs    *logutil.Limiter

	initMu     sync.Mutex
	mu         sync.Mutex
	waiters    map[string]map[chan struct{}]struct{}
	active     bool
	closed     bool
	sub        *redis.PubSub
	retryAfter time.Time
	wg         sync.WaitGroup
}

func newPrescriptionSub(st *store.Store, baseCtx context.Context, logs *logutil.Limiter) *prescriptionSub {
	return &prescriptionSub{
		store:   st,
		baseCtx: baseCtx,
		logs:    logs,
		waiters: make(map[string]map[chan struct{}]struct{}),
	}
}

func normalizePrescriptionKey(macno string) string {
	return strings.ToUpper(strings.TrimSpace(macno))
}

func (s *prescriptionSub) register(macno string) chan struct{} {
	key := normalizePrescriptionKey(macno)
	ch := make(chan struct{}, 1)
	s.mu.Lock()
	set := s.waiters[key]
	if set == nil {
		set = make(map[chan struct{}]struct{})
		s.waiters[key] = set
	}
	set[ch] = struct{}{}
	s.mu.Unlock()
	return ch
}

func (s *prescriptionSub) unregister(macno string, ch chan struct{}) {
	key := normalizePrescriptionKey(macno)
	s.mu.Lock()
	if set := s.waiters[key]; set != nil {
		delete(set, ch)
		if len(set) == 0 {
			delete(s.waiters, key)
		}
	}
	s.mu.Unlock()
}

func (s *prescriptionSub) notify(macno string) {
	key := normalizePrescriptionKey(macno)
	if key == "" {
		return
	}
	s.mu.Lock()
	for ch := range s.waiters[key] {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
}

// ensureStarted 懒建立共享订阅，失败时冷却后重试并由原有轮询兜底。
func (s *prescriptionSub) ensureStarted(ctx context.Context) {
	if s.store == nil || ctx.Err() != nil || (s.baseCtx != nil && s.baseCtx.Err() != nil) {
		return
	}
	now := time.Now()
	s.mu.Lock()
	skip := s.closed || s.active || now.Before(s.retryAfter)
	s.mu.Unlock()
	if skip {
		return
	}

	s.initMu.Lock()
	defer s.initMu.Unlock()

	now = time.Now()
	s.mu.Lock()
	skip = s.closed || s.active || now.Before(s.retryAfter)
	s.mu.Unlock()
	if skip {
		return
	}

	sub, err := s.store.SubscribePrescriptionReply(s.baseCtx)
	if err != nil {
		s.mu.Lock()
		if !s.closed {
			s.retryAfter = time.Now().Add(prescriptionSubRetryDelay)
		}
		s.mu.Unlock()
		if s.logs != nil {
			s.logs.LimitedContext(ctx, slog.LevelWarn, "prescription.poll_fallback", "error", err)
		}
		return
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = sub.Close()
		return
	}
	s.sub = sub
	s.active = true
	s.retryAfter = time.Time{}
	s.wg.Add(1)
	go s.readLoop(sub)
	s.mu.Unlock()
}

func (s *prescriptionSub) readLoop(sub *redis.PubSub) {
	defer func() {
		_ = sub.Close()
		s.mu.Lock()
		if s.sub == sub {
			s.sub = nil
			s.active = false
			if !s.closed {
				s.retryAfter = time.Now().Add(prescriptionSubReconnectDelay)
			}
		}
		s.mu.Unlock()
		s.wg.Done()
	}()

	ch := sub.Channel()
	for {
		select {
		case <-s.baseCtx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			if msg != nil && msg.Payload != "" {
				s.notify(msg.Payload)
			}
		}
	}
}

func (s *prescriptionSub) startClose() {
	s.mu.Lock()
	s.closed = true
	sub := s.sub
	s.sub = nil
	s.active = false
	s.mu.Unlock()
	if sub != nil {
		_ = sub.Close()
	}
}

func (s *prescriptionSub) wait() {
	s.wg.Wait()
}

// prescriptionRetryWaits 计算处方等待档位；显式配置优先，否则受 SyncWaitTimeout 上限截断。
func (h *Handler) prescriptionRetryWaits() []time.Duration {
	if len(h.cfg.PrescriptionRetryWaits) > 0 {
		waits := make([]time.Duration, 0, len(h.cfg.PrescriptionRetryWaits))
		for _, w := range h.cfg.PrescriptionRetryWaits {
			if w > 0 {
				waits = append(waits, w)
			}
		}
		if len(waits) > 0 {
			return waits
		}
	}

	limit := h.cfg.SyncWaitTimeout
	if limit <= 0 {
		limit = defaultSyncWait
	}
	waits := make([]time.Duration, 0, len(defaultPrescriptionWaits))
	remaining := limit
	for _, w := range defaultPrescriptionWaits {
		if remaining <= 0 {
			break
		}
		if w > remaining {
			waits = append(waits, remaining)
			break
		}
		waits = append(waits, w)
		remaining -= w
	}
	if len(waits) == 0 {
		return []time.Duration{limit}
	}
	return waits
}

// expectedPrescriptionNo 从实际下发帧的数据域首字节（frame[18]）读取期望处方编号。
// 不能读取 HTTP 入参 prescription_no，因为部分历史数据帧首字节与数据库编号不同。
func expectedPrescriptionNo(frame []byte) (int64, bool) {
	if len(frame) < 21 {
		return 0, false
	}
	return int64(frame[18]), true
}

// matchPrescriptionReply 校验时间戳不早于首包发送秒且处方编号与下发帧首字节完全一致。
func matchPrescriptionReply(m map[string]any, sendTime int64, expectedNo int64) bool {
	ctime, ok := store.FlexInt64OK(m["ctime"])
	if !ok || ctime < sendTime {
		return false
	}
	data, ok := m["data"].(map[string]any)
	if !ok || len(data) == 0 {
		return false
	}
	rawNo, exists := data["prescription_no"]
	if !exists || rawNo == nil {
		return false
	}
	if f, isFloat := rawNo.(float64); isFloat && f != math.Trunc(f) {
		return false
	}
	gotNo, ok := store.FlexInt64OK(rawNo)
	return ok && gotNo == expectedNo
}

// waitPrescriptionReply 执行处方下发、错相短重试与事件/轮询双通道等待。
// 返回值为 (命中的应答, 首包是否成功发出)。
func (h *Handler) waitPrescriptionReply(
	ctx context.Context,
	macno string,
	info *store.DeviceInfo,
	frame []byte,
	expectedNo int64,
) (map[string]any, bool) {
	started := time.Now()
	if ctx.Err() != nil {
		h.logger.InfoContext(ctx, "ack.canceled",
			"macno", macno,
			"command", "09CB",
			"prescription_no", expectedNo,
			"attempts", 0,
			"wait_cost", time.Since(started),
			"redis_errors", 0,
			"invalid_replies", 0,
			"mismatched_replies", 0,
		)
		return nil, true
	}

	var wakeCh chan struct{}
	if h.presSub != nil {
		h.presSub.ensureStarted(ctx)
		wakeCh = h.presSub.register(macno)
		defer h.presSub.unregister(macno, wakeCh)
	}

	ackKey := macno + ":09CB"
	if err := h.store.Delete(ctx, ackKey); err != nil {
		h.logs.LimitedContext(ctx, slog.LevelError, "ack.clear_failed", "macno", macno, "ack_key", ackKey, "error", err)
	}
	sendTime := time.Now().Unix()
	if wakeCh != nil {
		select {
		case <-wakeCh:
		default:
		}
	}

	waits := h.prescriptionRetryWaits()
	pollInterval := h.cfg.PollInterval
	if pollInterval <= 0 {
		pollInterval = defaultPollInterval
	}

	var (
		failures       int
		invalid        int
		mismatched     int
		attempts       int
		lastMismatched string
		canceled       bool
	)

	for i, wait := range waits {
		if ctx.Err() != nil {
			canceled = true
			break
		}
		attempt := i + 1
		if attempt > 1 {
			nextInfo, found, err := h.store.GetDeviceInfo(ctx, macno)
			if err != nil {
				if ctx.Err() != nil {
					canceled = true
					break
				}
				h.logs.LimitedContext(ctx, slog.LevelWarn, "prescription.retry_lookup_failed",
					"macno", macno, "prescription_no", expectedNo, "attempt", attempt, "error", err)
			} else if !found || !isDeviceOnline(nextInfo) {
				reason := "device_offline"
				if !found {
					reason = "device_missing"
				}
				h.logger.InfoContext(ctx, "prescription.retry_aborted",
					"macno", macno, "prescription_no", expectedNo, "attempt", attempt, "reason", reason)
				break
			} else {
				info = nextInfo
			}
			h.logger.InfoContext(ctx, "prescription.retry",
				"macno", macno, "prescription_no", expectedNo, "attempt", attempt,
				"elapsed", time.Since(started), "next_wait", wait)
		}

		if err := h.sender.SendDevice(info.IP, info.Port, frame); err != nil {
			if attempt == 1 {
				h.logs.LimitedContext(ctx, slog.LevelError, "prescription.send_failed", "macno", macno, "error", err)
				return nil, false
			}
			h.logs.LimitedContext(ctx, slog.LevelError, "prescription.retry_send_failed",
				"macno", macno, "prescription_no", expectedNo, "attempt", attempt, "error", err)
		} else {
			attempts++
		}

		ack, source, matched, isCanceled := h.waitPrescriptionAttempt(
			ctx, macno, ackKey, sendTime, expectedNo, wait, pollInterval, wakeCh,
			&failures, &invalid, &mismatched, &lastMismatched,
		)
		if isCanceled {
			canceled = true
			break
		}
		if matched {
			attrs := []any{
				"macno", macno,
				"command", "09CB",
				"prescription_no", expectedNo,
				"attempt", attempt,
				"source", source,
				"wait_cost", time.Since(started),
				"redis_errors", failures,
				"mismatched_replies", mismatched,
			}
			if attempt > 1 {
				h.logger.InfoContext(ctx, "prescription.ack_recovered", attrs...)
			} else {
				h.logger.DebugContext(ctx, "ack.received", attrs...)
			}
			return ack, true
		}
	}

	attrs := []any{
		"macno", macno,
		"command", "09CB",
		"prescription_no", expectedNo,
		"attempts", attempts,
		"wait_cost", time.Since(started),
		"redis_errors", failures,
		"invalid_replies", invalid,
		"mismatched_replies", mismatched,
	}
	switch {
	case canceled || ctx.Err() != nil:
		h.logger.InfoContext(ctx, "ack.canceled", attrs...)
	case failures > 0 || invalid > 0:
		h.logs.LimitedContext(ctx, slog.LevelError, "ack.lookup_failed", attrs...)
	default:
		h.logs.LimitedContext(ctx, slog.LevelWarn, "ack.timeout", attrs...)
	}
	return nil, true
}

func (h *Handler) waitPrescriptionAttempt(
	ctx context.Context,
	macno string,
	ackKey string,
	sendTime int64,
	expectedNo int64,
	wait time.Duration,
	pollInterval time.Duration,
	wakeCh <-chan struct{},
	failures *int,
	invalid *int,
	mismatched *int,
	lastMismatched *string,
) (map[string]any, string, bool, bool) {
	until := time.Now().Add(wait)
	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		expired := false
		var source string
		select {
		case <-ctx.Done():
			return nil, "", false, true
		case <-deadline.C:
			source = "deadline"
			expired = true
		case <-ticker.C:
			source = "poll"
		case <-wakeCh:
			source = "event"
		}
		if !expired && !time.Now().Before(until) {
			expired = true
			source = "deadline"
		}

		// 到期读取仍使用父请求 ctx，避免用已超时的子上下文导致最后一次读取误报失败。
		rawStr, ok, err := h.store.GetRaw(ctx, ackKey)
		if ctx.Err() != nil {
			return nil, "", false, true
		}
		if err != nil {
			*failures++
		} else if ok && rawStr != "" {
			var val map[string]any
			if err := json.Unmarshal([]byte(rawStr), &val); err != nil || len(val) == 0 {
				*invalid++
			} else if matchPrescriptionReply(val, sendTime, expectedNo) {
				if err := h.store.DeleteIfEqual(ctx, ackKey, rawStr); err != nil {
					h.logs.LimitedContext(ctx, slog.LevelError, "ack.delete_failed", "macno", macno, "ack_key", ackKey, "error", err)
				}
				return val, source, true, false
			} else if rawStr != *lastMismatched {
				*lastMismatched = rawStr
				*mismatched++
			}
		}

		if expired {
			return nil, source, false, false
		}
	}
}
