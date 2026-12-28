package handler

import (
	"context"
	"encoding/binary"
	"log/slog"
	"net"
	"strconv"
	"time"

	"gateway-szld/internal/geo2"
	"gateway-szld/internal/logutil"
	"gateway-szld/internal/redisyun/protocol"
)

// handleGeo2 将校验通过的 09CC 应答与真实 UDP 端点交给认领逻辑，失败时静默返回。
func (h *Handler) handleGeo2(ctx context.Context, data []byte, hdr protocol.FrameHeader, remote *net.UDPAddr) {
	at, ok := geo2Source(ctx, remote)
	if !ok || h.cfg.AcceptGeo2 == nil {
		return
	}
	reply, err := protocol.ParseGeo2(data)
	if err != nil {
		h.logs.LimitedContext(ctx, slog.LevelWarn, "geo2.invalid_reply", "len", len(data))
		return
	}
	if _, err := h.cfg.AcceptGeo2(ctx, hdr.MacNo.String(), remote.IP.String(), remote.Port, at.UnixMicro(), reply); err != nil {
		h.logs.LimitedContext(ctx, slog.LevelWarn, "geo2.enqueue_failed", "macno", hdr.MacNo.String())
	}
}

// geo2Source 校验真实 IPv4 来源和收包时间。
func geo2Source(ctx context.Context, remote *net.UDPAddr) (time.Time, bool) {
	at := logutil.TraceStartFromContext(ctx)
	if remote == nil || remote.Port <= 0 || remote.Port > 65535 || remote.IP.To4() == nil ||
		remote.IP.IsUnspecified() || remote.IP.IsMulticast() || remote.IP.Equal(net.IPv4bcast) ||
		at.IsZero() || at.After(time.Now()) {
		return time.Time{}, false
	}
	return at, true
}

// geo2HeartbeatComplete 按硬件类型检查扩展段长度。
func geo2HeartbeatComplete(data []byte) bool {
	if len(data) < 83+2 || data[5] != 6 {
		return false
	}
	switch binary.BigEndian.Uint16(data[81:83]) {
	case 0x0030, 0x8030:
		return len(data) >= 106+2
	case 0x000c, 0x800c:
		return len(data) >= 126+2
	default:
		return true
	}
}

// geo2Heartbeat 保存合格扩展心跳的 60 秒端点快照，并向 CBD 表单附加收包微秒。
func (h *Handler) geo2Heartbeat(ctx context.Context, data []byte, hdr protocol.FrameHeader, remote *net.UDPAddr, payload map[string]any, short bool, body string) string {
	if h.cfg.Geo2Store == nil || short || !hdr.CRCMatch || !hdr.LenMatch || !geo2HeartbeatComplete(data) {
		return body
	}
	hardware, _ := payload["dev_type"].(string)
	version, _ := payload["version"].(string)
	at, ok := geo2Source(ctx, remote)
	if len(hardware) != 4 || len(version) != 4 || !ok || time.Since(at) >= time.Minute {
		return body
	}
	ep := geo2.Endpoint{
		IP: remote.IP.String(), Port: remote.Port, Hardware: hardware, Version: version,
		ReceivedUS: at.UnixMicro(), AddrType: data[5],
	}
	if err := h.cfg.Geo2Store.SaveHeartbeat(ctx, hdr.MacNo.String(), ep); err != nil {
		h.metrics.RedisErrors.Add(1)
		h.logs.LimitedContext(ctx, slog.LevelWarn, "geo2.heartbeat_failed", "macno", hdr.MacNo.String())
		return body
	}
	return body + "&usage_received_us=" + strconv.FormatInt(ep.ReceivedUS, 10)
}
