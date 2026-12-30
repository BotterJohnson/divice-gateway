// 本文件实现 redisyun 核心报文分派与业务处理，对齐 redisreal.php 中 Monitor 的行为。
package handler

import (
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"gateway-szld/internal/geo2"
	"gateway-szld/internal/logutil"
	"gateway-szld/internal/redisyun/callback"
	"gateway-szld/internal/redisyun/location"
	"gateway-szld/internal/redisyun/metrics"
	"gateway-szld/internal/redisyun/protocol"
	"gateway-szld/internal/redisyun/store"
)

// 固定回调沿用 PHP 的路由：登录、床心跳和模式报 CBD，普通心跳、床垫心跳、09C1 和升级查询报两个平台。
const (
	urlCBDLogon       = "http://cbd.cbdjj.com/api/device/notify/type/logon"
	urlCBDStop        = "http://cbd.cbdjj.com/api/device/notify/type/stop"
	urlGZHStop        = "http://gzh.cbdjj.com/api/device/notify/type/stop"
	urlCBDBeat        = "http://cbd.cbdjj.com/api/device/notify/type/beat"
	urlGZHBeat        = "http://gzh.cbdjj.com/api/device/notify/type/beat"
	urlCBDBeatMatt    = "http://cbd.cbdjj.com/api/device/notify/type/beat_matt"
	urlGZHBeatMatt    = "http://gzh.cbdjj.com/api/device/notify/type/beat_matt"
	urlCBDBeatBed     = "http://cbd.cbdjj.com/api/device/notify/type/beat_bed"
	urlCBDCheckUpdate = "http://cbd.cbdjj.com/api/device/notify/type/check_update"
	urlGZHCheckUpdate = "http://gzh.cbdjj.com/api/device/notify/type/check_update"
	urlCBDMode        = "http://cbd.cbdjj.com/api/device/notify/type/mode"
	urlCBDModeMatt    = "http://cbd.cbdjj.com/api/device/notify/type/mode_matt"
	urlCBDModeBed     = "http://cbd.cbdjj.com/api/device/notify/type/mode_bed"
)

// Config 描述业务处理器的可配置行为。
type Config struct {
	// AcceptGeo2 将校验通过的应答交给内存队列。
	AcceptGeo2 func(context.Context, string, string, int, int64, protocol.Geo2Reply) (bool, error)

	Geo2Store         *geo2.Store                                                            // 仅启用定位 2.0 时保存合格心跳的下发快照。
	ReportLocation    func(context.Context, string, string, location.Point, time.Time) error // 为空时不启用额外定位处理。
	EchoUnknownPacket bool                                                                   // REDISYUN_ECHO_UNKNOWN，开启后向非设备 UDP 报文返回 Received:<原文>。
}

// Handler 负责单帧设备报文解析、Redis 读写、异步回调投递与应答帧生成。
type Handler struct {
	cfg       Config               // 控制非设备报文的处理方式。
	store     *store.Store         // 管理设备在线信息、状态和回调地址等双库数据。
	callbacks *callback.Dispatcher // 负责异步通知，由独立的 HTTP worker 发送。
	outbox    *callback.Outbox     // 负责交易回调的持久化补投，失败时提供内存队列兜底。
	logger    *slog.Logger         // 记录登录、交易和设备上报等业务事件。
	logs      *logutil.Limiter     // 对短包、协议校验和依赖错误等高频日志限流。
	metrics   *metrics.Metrics     // 与 UDP 和回调共享的处理计数器。
	nowFn     func() time.Time     // 为应答时间和业务存储时间提供时钟。
}

// NewHandler 创建业务处理器。
func NewHandler(cfg Config, st *store.Store, cb *callback.Dispatcher, outbox *callback.Outbox, logger *slog.Logger, logs *logutil.Limiter, m *metrics.Metrics) *Handler {
	return &Handler{
		cfg:       cfg,
		store:     st,
		callbacks: cb,
		outbox:    outbox,
		logger:    logger,
		logs:      logs,
		metrics:   m,
		nowFn:     time.Now,
	}
}

// HandlePacket 处理单个 UDP 报文并返回需要回写给设备的原始二进制应答列表。
// 帧头解析成功后先刷新 :COM，再区分 09 系列主动上报和其他下发指令的应答。
func (h *Handler) HandlePacket(ctx context.Context, data []byte, remote *net.UDPAddr) [][]byte {
	if !protocol.IsDeviceFrame(data) {
		return h.handleUnknownPacket(data)
	}

	hdr, err := protocol.ParseFrameHeader(data)
	if err != nil {
		h.HandleHeaderError(ctx, data, remote, err)
		return nil
	}
	if !hdr.CRCMatch {
		frames := protocol.SplitFrames(data)
		if len(frames) > 1 {
			var replies [][]byte
			for _, frame := range frames {
				// SplitFrames 已确认每条子帧的帧头和 CRC16。
				frameHeader, _ := protocol.ParseFrameHeader(frame)
				replies = append(replies, h.HandleParsedPacket(ctx, frame, remote, frameHeader)...)
			}
			return replies
		}
	}
	return h.HandleParsedPacket(ctx, data, remote, hdr)
}

// HandleHeaderError 记录收包侧帧头解析失败的报文，避免 worker 再次解析。
func (h *Handler) HandleHeaderError(ctx context.Context, data []byte, remote *net.UDPAddr, err error) {
	h.logs.LimitedContext(ctx, slog.LevelWarn, "packet.header_invalid",
		"len", len(data),
		"remote", remoteString(remote),
		"error", err,
	)
}

// HandleParsedPacket 按实际地址长度分派命令，只有疑似地址损坏的定位帧才走额外隔离检查。
func (h *Handler) HandleParsedPacket(ctx context.Context, data []byte, remote *net.UDPAddr, hdr protocol.FrameHeader) [][]byte {
	// COMPAT: PHP redisreal.php:16-39 未对上行帧做 CRC16 或声明长度自检；
	// Go 记录校验指标与日志，原有业务仍照常处理。只有新增的位置持久化要求通过校验。
	if !hdr.CRCMatch {
		h.metrics.CRCMismatches.Add(1)
		h.logs.LimitedContext(ctx, slog.LevelWarn, "packet.crc_mismatch",
			"macno", hdr.MacNo.String(),
			"cmd", hdr.CmdHex,
			"len", len(data),
		)
	}
	if !hdr.LenMatch {
		h.metrics.LenMismatches.Add(1)
		h.logs.LimitedContext(ctx, slog.LevelDebug, "packet.len_mismatch",
			"macno", hdr.MacNo.String(),
			"cmd", hdr.CmdHex,
			"len", len(data),
			"declared_len", hdr.DeclaredLen,
		)
	}

	now := h.nowFn()
	macno := hdr.MacNo.String()
	h.logger.DebugContext(ctx, "packet.parsed",
		"macno", macno,
		"cmd", hdr.CmdHex,
		"addr_len", hdr.AddrLen,
		"declared_len", hdr.DeclaredLen,
		"len", len(data),
		"crc_match", hdr.CRCMatch,
		"len_match", hdr.LenMatch,
	)

	// 09CC 只允许匹配下发时的快照，即使关闭功能也不能刷新旧地址或返回 ACK。
	if hdr.CmdHex == "09CC" {
		h.handleGeo2(ctx, data, hdr, remote)
		return nil
	}

	// 原有设备包继续刷新 <macno>:COM 连接地址与活跃时间。
	if remote != nil {
		if err := h.store.SetCOM(ctx, macno, remote.IP.String(), remote.Port, now.Unix()); err != nil {
			h.metrics.RedisErrors.Add(1)
			h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.set_com_failed", "macno", macno, "error", err)
		}
	}

	// 0x09 为设备主动上报指令大类（登录、心跳、交易/模式/定位/升级/处方），其余为设备对平台下发指令的应答（对齐 redisreal.php:39）。
	if hdr.CmdHigh == 0x09 {
		return h.handleActiveCmd(ctx, data, hdr, remote, now)
	}
	h.handleDeviceResponse(ctx, data, hdr, now)
	return nil
}

// handleUnknownPacket 仅在开启兼容开关时回显已排除 09CC 的非设备包。
func (h *Handler) handleUnknownPacket(data []byte) [][]byte {
	h.metrics.UnknownPackets.Add(1)
	// COMPAT: PHP redisreal.php:139-147 对非设备帧无条件回显 "Received:" . $data；
	// Go 为防止 UDP 反射放大，生产默认关闭（仅 DEBUG/development 或 REDISYUN_ECHO_UNKNOWN=true 开启）。
	if h.cfg.EchoUnknownPacket {
		h.metrics.UnknownEchoed.Add(1)
		reply := make([]byte, 0, len("Received:")+len(data))
		reply = append(reply, "Received:"...)
		reply = append(reply, data...)
		return [][]byte{reply}
	}
	return nil
}

// handleActiveCmd 分派旧版 09 系列指令，仅心跳需要原始 UDP 端点。
func (h *Handler) handleActiveCmd(ctx context.Context, data []byte, hdr protocol.FrameHeader, remote *net.UDPAddr, now time.Time) [][]byte {
	switch hdr.CmdLow {
	case 0x01: // 登录
		return h.handleLogon(ctx, data, hdr)
	case 0x02: // 心跳
		return h.handleHeartbeat(ctx, data, hdr, remote, now)
	case 0xC0: // 联机交易应答
		h.handleOnlineReply(ctx, data, hdr)
		return nil
	case 0xC1: // 新版联机交易应答
		return h.handleOnlineReplyNew(ctx, data, hdr)
	case 0xC2: // 升级查询
		h.handleCheckUpdate(ctx, data, hdr)
		return nil
	case 0xC3: // 升级应答
		h.handleUpdate(ctx, data, hdr)
		return nil
	case 0xC6: // 设备模式
		h.handleMode(ctx, data, hdr, now)
		return nil
	case 0xC8: // 高德定位
		h.handleAmap(ctx, data, hdr)
		return nil
	case 0xCB: // 处方频率表应答
		h.handlePrescriptionReply(ctx, data, hdr)
		return nil
	default:
		return nil
	}
}

// handleLogon 缓存首次登录标记和设备型号，投递登录回调后生成 ACK。
// 后续心跳和模式报文使用缓存的型号选择解析器，写库失败时仍投递回调并生成设备 ACK。
func (h *Handler) handleLogon(ctx context.Context, data []byte, hdr protocol.FrameHeader) [][]byte {
	macno := hdr.MacNo.String()
	if err := h.store.SetFirstLogin(ctx, macno); err != nil {
		h.metrics.RedisErrors.Add(1)
		h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.set_first_login_failed", "macno", macno, "error", err)
	}

	payload, mtype, short := protocol.ParseLogon(data, hdr)
	if short {
		h.logs.LimitedContext(ctx, slog.LevelWarn, "packet.logon_short", "macno", macno, "len", len(data))
	}
	if err := h.store.SetMType(ctx, macno, mtype); err != nil {
		h.metrics.RedisErrors.Add(1)
		h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.set_mtype_failed", "macno", macno, "error", err)
	}

	h.logger.InfoContext(ctx, "device.logon",
		"macno", macno,
		"mtype", mtype,
		"rtype", payload["rtype"],
		"imei", payload["imei"],
		"ccid", payload["ccid"],
	)

	h.callbacks.Enqueue(h.newCallbackJob(ctx, "logon", urlCBDLogon, protocol.EncodePHPForm(payload), callback.LaneCritical, false))

	return [][]byte{protocol.BuildLogonReply(hdr.PreCmd)}
}

// handleHeartbeat 根据缓存的设备型号处理扩展状态，并用状态库决定心跳应答中的设备状态。
// 状态键缺失或查询失败时，仍按默认状态生成应答。
// 型号缺失时走普通设备分支。基础心跳仍回 ACK，只有扩展心跳才写 :jump 并投递回调。
// 三类心跳仅向 CBD 传递合格的定位收包时间，原表单继续用于 GZH。
func (h *Handler) handleHeartbeat(ctx context.Context, data []byte, hdr protocol.FrameHeader, remote *net.UDPAddr, now time.Time) [][]byte {
	macno := hdr.MacNo.String()

	mtype, _, err := h.store.GetMType(ctx, macno)
	if err != nil {
		h.metrics.RedisErrors.Add(1)
		h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.get_mtype_failed", "macno", macno, "error", err)
	}

	switch {
	case isMattMType(mtype):
		if payload, ok, short := protocol.ParseBeatMatt(data, hdr); ok {
			if short {
				h.logs.LimitedContext(ctx, slog.LevelWarn, "packet.beat_matt_short", "macno", macno, "len", len(data))
			}
			if err := h.store.SetJSON(ctx, macno+":jump", payload); err != nil {
				h.metrics.RedisErrors.Add(1)
				h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.set_jump_failed", "macno", macno, "error", err)
			}
			body := protocol.EncodePHPForm(payload)
			cbd := h.geo2Heartbeat(ctx, data, hdr, remote, payload, short, body)
			h.callbacks.Enqueue(h.newCallbackJob(ctx, "beat_matt", urlCBDBeatMatt, cbd, callback.LaneHeartbeat, false))
			h.callbacks.Enqueue(h.newCallbackJob(ctx, "beat_matt", urlGZHBeatMatt, body, callback.LaneHeartbeat, false))
			h.observeLocation(ctx, hdr, payload, !short)
		}
	case isBedMType(mtype):
		if payload, ok, short := protocol.ParseBeatBed(data, hdr); ok {
			if short {
				h.logs.LimitedContext(ctx, slog.LevelWarn, "packet.beat_bed_short", "macno", macno, "len", len(data))
			}
			if err := h.store.SetJSON(ctx, macno+":jump", payload); err != nil {
				h.metrics.RedisErrors.Add(1)
				h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.set_jump_failed", "macno", macno, "error", err)
			}
			body := protocol.EncodePHPForm(payload)
			// 沿用 PHP redisreal.php:536-537 行为：床心跳仅回调 cbd，不回调 gzh。
			cbd := h.geo2Heartbeat(ctx, data, hdr, remote, payload, short, body)
			h.callbacks.Enqueue(h.newCallbackJob(ctx, "beat_bed", urlCBDBeatBed, cbd, callback.LaneHeartbeat, false))
			h.observeLocation(ctx, hdr, payload, !short)
		}
	default:
		if payload, ok, short := protocol.ParseBeatDefault(data, hdr); ok {
			if short {
				h.logs.LimitedContext(ctx, slog.LevelWarn, "packet.beat_short", "macno", macno, "len", len(data))
			}
			if err := h.store.SetJSON(ctx, macno+":jump", payload); err != nil {
				h.metrics.RedisErrors.Add(1)
				h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.set_jump_failed", "macno", macno, "error", err)
			}
			body := protocol.EncodePHPForm(payload)
			cbd := h.geo2Heartbeat(ctx, data, hdr, remote, payload, short, body)
			h.callbacks.Enqueue(h.newCallbackJob(ctx, "beat", urlCBDBeat, cbd, callback.LaneHeartbeat, false))
			h.callbacks.Enqueue(h.newCallbackJob(ctx, "beat", urlGZHBeat, body, callback.LaneHeartbeat, false))
			h.observeLocation(ctx, hdr, payload, !short)
		}
	}

	status, found, err := h.store.GetDeviceStatus(ctx, macno)
	if err != nil {
		h.metrics.RedisErrors.Add(1)
		h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.get_device_status_failed", "macno", macno, "error", err)
		status = ""
	} else if !found {
		h.metrics.DeviceStatusMisses.Add(1)
		status = ""
	} else if status != "enable" && status != "disable" && status != "hidden" {
		h.logs.LimitedContext(ctx, slog.LevelWarn, "device.status_unexpected", "macno", macno, "status", status)
	}

	h.logger.DebugContext(ctx, "device.heartbeat",
		"macno", macno,
		"mtype", mtype,
		"status", status,
		"status_found", found,
	)
	return [][]byte{protocol.BuildHeartbeatReply(hdr.PreCmd, status, now)}
}

// handleOnlineReply 处理 09C0 开始和结束交易应答，回调目标来自主库的 :start 或 :stop 键。
// 交易回调先写入 DB0 待投队列；开始应答的待投记录落库成功后才删除开机监控键。
// 两种应答设备侧都保持静默。
func (h *Handler) handleOnlineReply(ctx context.Context, data []byte, hdr protocol.FrameHeader) {
	macno := hdr.MacNo.String()
	subType, payload, sysnum, short := protocol.ParseOnlineReply(data, hdr)
	if short {
		h.logs.LimitedContext(ctx, slog.LevelWarn, "packet.onlinereply_short", "macno", macno, "sub_type", subType, "len", len(data))
	}
	if payload == nil {
		return
	}

	switch subType {
	case 1: // 交易开始应答
		target, found, err := h.store.GetCallbackTarget(ctx, macno, "start")
		if err != nil {
			h.metrics.RedisErrors.Add(1)
			h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.get_start_target_failed", "macno", macno, "error", err)
			// 无法确定回调目标时不删除监控键，交由下发侧超时机制兜底。
			return
		}
		if !found {
			// 没有回调目标时仍要解除本次流水的开机监控（保持原行为）。
			h.delResponse(ctx, macno, sysnum)
			return
		}
		payload["sign"] = target.Sign
		payload["mactype"] = "start"
		envelope := map[string]any{
			"code": 1,
			"msg":  "设备执行成功",
			"data": payload,
		}
		h.logger.InfoContext(ctx, "device.online_start", "macno", macno, "sysnum", sysnum, "url", target.URL)
		eventID := callback.BuildEventID("start", macno, strconv.FormatUint(sysnum, 10),
			fmt.Sprint(payload["macnum"]), fmt.Sprint(payload["status"]), callbackHost(target.URL), target.Attempt)
		ev := callback.TransactionEvent{
			EventID:    eventID,
			Event:      "start",
			URL:        target.URL,
			Body:       protocol.EncodePHPForm(envelope),
			TraceID:    logutil.TraceIDFromContext(ctx),
			MonitorKey: responseKey(macno, sysnum),
		}
		if err := h.outbox.Publish(ctx, ev); err != nil {
			// 监控键随脚本原子保留，下发侧 15s 超时会回调失败结果，不再重复投递成功回调。
			h.logs.LimitedContext(ctx, slog.LevelError, "callback.outbox_publish_failed",
				"macno", macno, "event", "start", "event_id", eventID, "error", err)
		}
	case 2: // 交易完成应答
		target, found, err := h.store.GetCallbackTarget(ctx, macno, "stop")
		if err != nil {
			h.metrics.RedisErrors.Add(1)
			h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.get_stop_target_failed", "macno", macno, "error", err)
			return
		}
		if !found {
			return
		}
		payload["sign"] = target.Sign
		payload["mactype"] = "stop"
		envelope := map[string]any{
			"code": 1,
			"msg":  "设备执行成功",
			"data": payload,
		}
		h.logger.InfoContext(ctx, "device.online_stop", "macno", macno, "sysnum", sysnum, "url", target.URL)
		eventID := callback.BuildEventID("stop", macno, strconv.FormatUint(sysnum, 10),
			fmt.Sprint(payload["macnum"]), fmt.Sprint(payload["status"]), callbackHost(target.URL), target.Attempt)
		h.publishTransaction(ctx, "stop", target.URL, eventID, protocol.EncodePHPForm(envelope), true)
	}
}

// handleOnlineReplyNew 处理 09C1 停止通知，持久化两个固定目标的回调并向设备确认流水号。
// 仅处理子类型 1，设备 ACK 在回调落库后生成，无需等待 HTTP 结果。
func (h *Handler) handleOnlineReplyNew(ctx context.Context, data []byte, hdr protocol.FrameHeader) [][]byte {
	macno := hdr.MacNo.String()
	subType, payload, sysnum, short := protocol.ParseOnlineReplyNew(data, hdr)
	if short {
		h.logs.LimitedContext(ctx, slog.LevelWarn, "packet.onlinereplynew_short", "macno", macno, "sub_type", subType, "len", len(data))
	}
	if subType != 1 || payload == nil {
		return nil
	}

	envelope := map[string]any{
		"code": 1,
		"msg":  "设备停止运行",
		"data": payload,
	}
	body := protocol.EncodePHPForm(envelope)
	h.logger.InfoContext(ctx, "device.online_new_stop", "macno", macno, "sysnum", sysnum, "stop_type", payload["stop_type"])
	// 两个平台使用不同的原始域名生成事件 ID，避免任一平台按事件去重时误伤另一平台。
	// 设备自主停机没有独立下发标识，按最近一次开机区分同订单的多次使用。
	start, _, _ := h.store.GetCallbackTarget(ctx, macno, "start")
	for _, targetURL := range []string{urlCBDStop, urlGZHStop} {
		eventID := callback.BuildEventID("09C1_stop", macno, strconv.FormatUint(uint64(sysnum), 10), fmt.Sprint(payload["stop_type"]), callbackHost(targetURL), start.Attempt)
		h.publishTransaction(ctx, "09C1_stop", targetURL, eventID, body, false)
	}

	return [][]byte{protocol.BuildOnlineReplyNewAck(hdr.PreCmd, sysnum)}
}

// publishTransaction 先持久化交易回调；队列不可用时退回内存队列做尽力投递，事件 ID 保持不变。
func (h *Handler) publishTransaction(ctx context.Context, event, targetURL, eventID, body string, isDynamic bool) {
	ev := callback.TransactionEvent{
		EventID: eventID,
		Event:   event,
		URL:     targetURL,
		Body:    body,
		TraceID: logutil.TraceIDFromContext(ctx),
	}
	err := h.outbox.Publish(ctx, ev)
	if err == nil {
		return
	}
	// 落库失败说明 DB0 暂不可用，保留原有内存回调路径尽量避免结果丢失。
	h.logs.LimitedContext(ctx, slog.LevelError, "callback.outbox_publish_failed", "event", event, "event_id", eventID, "error", err)
	job := h.newCallbackJob(ctx, event, targetURL, body, callback.LaneCritical, isDynamic)
	job.EventID = eventID
	if !h.callbacks.Enqueue(job) {
		h.logs.LimitedContext(ctx, slog.LevelError, "callback.fallback_enqueue_failed", "event", event, "event_id", eventID)
	}
}

// delResponse 删除交易开始超时监控键，失败只记录日志。
func (h *Handler) delResponse(ctx context.Context, macno string, sysnum uint64) {
	if err := h.store.DelResponse(ctx, macno, sysnum); err != nil {
		h.metrics.RedisErrors.Add(1)
		h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.del_response_failed", "macno", macno, "sysnum", sysnum, "error", err)
	}
}

// handleCheckUpdate 保存升级查询的设备状态，供回调下游决定后续升级流程。
// 其他子类型也会写入仅含机号的记录，并向两个平台投递回调。
func (h *Handler) handleCheckUpdate(ctx context.Context, data []byte, hdr protocol.FrameHeader) {
	macno := hdr.MacNo.String()
	payload, short := protocol.ParseCheckUpdate(data, hdr)
	if short {
		h.logs.LimitedContext(ctx, slog.LevelWarn, "packet.check_update_short", "macno", macno, "len", len(data))
	}
	if err := h.store.SetJSON(ctx, macno+":check_update", payload); err != nil {
		h.metrics.RedisErrors.Add(1)
		h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.set_check_update_failed", "macno", macno, "error", err)
	}
	body := protocol.EncodePHPForm(payload)
	h.logger.InfoContext(ctx, "device.check_update", "macno", macno, "status", payload["status"])
	h.callbacks.Enqueue(h.newCallbackJob(ctx, "check_update", urlCBDCheckUpdate, body, callback.LaneCritical, false))
	h.callbacks.Enqueue(h.newCallbackJob(ctx, "check_update", urlGZHCheckUpdate, body, callback.LaneCritical, false))
}

// handleUpdate 写入主库 :update 成功后才通知订阅方重读，发布失败仍可轮询原键。
// 下游可读取该键获取结果，此路径没有平台回调或设备 ACK。
func (h *Handler) handleUpdate(ctx context.Context, data []byte, hdr protocol.FrameHeader) {
	macno := hdr.MacNo.String()
	payload, short := protocol.ParseUpdate(data, hdr)
	if short {
		h.logs.LimitedContext(ctx, slog.LevelWarn, "packet.update_short", "macno", macno, "len", len(data))
	}
	if err := h.store.SetJSON(ctx, macno+":update", payload); err != nil {
		h.metrics.RedisErrors.Add(1)
		h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.set_update_failed", "macno", macno, "error", err)
	} else if err := h.store.PublishOTAUpdate(ctx, macno); err != nil {
		h.metrics.RedisErrors.Add(1)
		h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.publish_update_failed", "macno", macno, "error", err)
	}
	h.logger.DebugContext(ctx, "device.update", "macno", macno, "flag", payload["flag"], "status", payload["status"])
}

// handleMode 按设备型号解析模式数据，并将同一份业务字段用于主库记录和回调。
// Redis 记录包入 ctime/data，CBD 回调直接使用内部业务字段。
func (h *Handler) handleMode(ctx context.Context, data []byte, hdr protocol.FrameHeader, now time.Time) {
	macno := hdr.MacNo.String()
	mtype, _, err := h.store.GetMType(ctx, macno)
	if err != nil {
		h.metrics.RedisErrors.Add(1)
		h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.get_mtype_failed", "macno", macno, "error", err)
	}

	var (
		payload map[string]any
		short   bool
		event   string
		cbURL   string
	)
	switch {
	case isMattMType(mtype):
		payload, short = protocol.ParseModeMatt(data, hdr)
		event = "mode_matt"
		cbURL = urlCBDModeMatt
	case isBedMType(mtype):
		payload, short = protocol.ParseModeBed(data, hdr)
		event = "mode_bed"
		cbURL = urlCBDModeBed
	default:
		payload, short = protocol.ParseModeDefault(data, hdr)
		event = "mode"
		cbURL = urlCBDMode
	}
	if short {
		h.logs.LimitedContext(ctx, slog.LevelWarn, "packet.mode_short", "macno", macno, "event", event, "len", len(data))
	}
	if err := h.store.SetJSON(ctx, macno+":09C6", map[string]any{"ctime": now.Unix(), "data": payload}); err != nil {
		h.metrics.RedisErrors.Add(1)
		h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.set_09C6_failed", "macno", macno, "error", err)
	}
	h.logger.DebugContext(ctx, "device.mode", "macno", macno, "event", event, "mtype", mtype)
	h.callbacks.Enqueue(h.newCallbackJob(ctx, event, cbURL, protocol.EncodePHPForm(payload), callback.LaneCritical, false))
}

// observeLocation 复用现有协议解析结果，仅对完整且校验通过的帧做定位处理。
func (h *Handler) observeLocation(ctx context.Context, hdr protocol.FrameHeader, payload map[string]any, complete bool) {
	if h.cfg.ReportLocation == nil || !complete || !hdr.LenMatch || !hdr.CRCMatch {
		return
	}
	lng, _ := payload["lng"].(string)
	lat, _ := payload["lat"].(string)
	p, ok := location.ParsePoint(lng, lat)
	if !ok {
		return
	}
	received := logutil.TraceStartFromContext(ctx)
	if received.IsZero() {
		received = h.nowFn()
	}
	if err := h.cfg.ReportLocation(ctx, hdr.MacNo.String(), hdr.CmdHex, p, received); err != nil {
		h.logs.LimitedContext(ctx, slog.LevelWarn, "location.enqueue_failed", "macno", hdr.MacNo.String(), "source", hdr.CmdHex, "error", err)
	}
}

// handleAmap 始终保存原 09C8 应答供手动操作读取，只有定位成功的完整帧才尝试更新历史。
// 按下发端约定，坐标位于 data，外层 ctime 记录服务端接收时间。
func (h *Handler) handleAmap(ctx context.Context, data []byte, hdr protocol.FrameHeader) {
	macno := hdr.MacNo.String()
	payload, short := protocol.ParseAmap(data, hdr)
	if short {
		h.logs.LimitedContext(ctx, slog.LevelWarn, "packet.amap_short", "macno", macno, "len", len(data))
	}
	if err := h.store.SetJSON(ctx, macno+":09C8", map[string]any{"ctime": h.nowFn().Unix(), "data": payload}); err != nil {
		h.metrics.RedisErrors.Add(1)
		h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.set_09C8_failed", "macno", macno, "error", err)
	}
	h.observeLocation(ctx, hdr, payload, !short && protocol.CompleteAmap(data, hdr) && payload["status"] == 0)
	h.logger.InfoContext(ctx, "device.amap", "macno", macno, "status", payload["status"])
}

// handlePrescriptionReply 保存处方频率表应答，供下发端按 09CB 指令查询结果。
func (h *Handler) handlePrescriptionReply(ctx context.Context, data []byte, hdr protocol.FrameHeader) {
	macno := hdr.MacNo.String()
	payload, short := protocol.ParsePrescriptionReply(data, hdr)
	if short {
		h.logs.LimitedContext(ctx, slog.LevelWarn, "packet.prescription_short", "macno", macno, "len", len(data))
	}
	if err := h.store.SetJSON(ctx, macno+":09CB", map[string]any{"ctime": h.nowFn().Unix(), "data": payload}); err != nil {
		h.metrics.RedisErrors.Add(1)
		h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.set_09CB_failed", "macno", macno, "error", err)
	} else if err := h.store.PublishPrescriptionReply(ctx, macno); err != nil {
		h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.publish_09CB_failed", "macno", macno, "error", err)
	}
	h.logger.InfoContext(ctx, "device.prescription_reply",
		"macno", macno,
		"result", payload["result"],
		"prescription_no", payload["prescription_no"],
	)
}

// handleDeviceResponse 将非 09 系列下发应答写入 <macno>:<CmdHex>。
// 0084 和 0004 的地址端口结果也写 Redis。
func (h *Handler) handleDeviceResponse(ctx context.Context, data []byte, hdr protocol.FrameHeader, now time.Time) {
	macno := hdr.MacNo.String()
	save, isServerInfo, short := protocol.ParseDeviceResponse(data, hdr, now.Unix())
	if short {
		h.logs.LimitedContext(ctx, slog.LevelWarn, "packet.response_short",
			"macno", macno,
			"com", hdr.CmdHex,
			"len", len(data),
			"data", hex.EncodeToString(data),
		)
	}
	if err := h.store.SetJSON(ctx, macno+":"+hdr.CmdHex, map[string]any{"ctime": now.Unix(), "data": save}); err != nil {
		h.metrics.RedisErrors.Add(1)
		h.logs.LimitedContext(ctx, slog.LevelWarn, "redis.set_response_failed", "macno", macno, "com", hdr.CmdHex, "error", err)
	}
	if isServerInfo {
		h.logger.InfoContext(ctx, "device.server_info",
			"macno", macno,
			"com", hdr.CmdHex,
			"server", save["server"],
			"port", save["port"],
		)
	} else {
		h.logger.DebugContext(ctx, "device.response", "macno", macno, "com", hdr.CmdHex)
	}
}

// isMattMType 匹配登录缓存（<macno>_mtype）中的床垫系列型号（对齐 redisreal.php:74,216）：
//   - "000c", "800c"：带四区加热（top_left/lower_left/top_right/lower_right）与 48h 定时字段；
//   - "001c", "801c"：基础床垫型号，扩展心跳不含四区加热字段。
func isMattMType(mtype string) bool {
	switch mtype {
	case "000c", "800c", "001c", "801c":
		return true
	default:
		return false
	}
}

// isBedMType 匹配智能床系列型号（"0030", "8030"，对齐 redisreal.php:76,218），采用独立背部与腿部加热字段布局。
func isBedMType(mtype string) bool {
	return mtype == "0030" || mtype == "8030"
}

func (h *Handler) newCallbackJob(ctx context.Context, event, url, body string, lane callback.Lane, isDynamic bool) callback.Job {
	return callback.Job{
		TraceID:    logutil.TraceIDFromContext(ctx),
		TraceStart: logutil.TraceStartFromContext(ctx),
		Tracker:    logutil.TraceTrackerFromContext(ctx),
		Event:      event,
		URL:        url,
		Body:       body,
		Lane:       lane,
		IsDynamic:  isDynamic,
	}
}

// responseKey 返回交易开始流水对应的开机监控键，由下发侧写入、设备应答后删除。
func responseKey(macno string, sysnum uint64) string {
	return fmt.Sprintf("%s:response_%d", macno, sysnum)
}

// callbackHost 返回回调地址的原始主机（含端口），用于给两个平台的同一次交易分配不同事件 ID。
// 这里用改写前的地址，避免测试或灰度环境把 CBD 与 GZH 改写到同一基地址后事件 ID 冲突。
func callbackHost(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" {
		return "unknown"
	}
	return strings.ToLower(parsed.Host)
}

func remoteString(addr *net.UDPAddr) string {
	if addr == nil {
		return ""
	}
	return addr.String()
}
