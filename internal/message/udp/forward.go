// 本文件解析 UDP 消息，按 Redis 绑定把内层 JSON 转发到 WebSocket。
package udp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"gateway-szld/internal/logutil"
)

// forwardPacket 校验封套，通过 UDID 查找连接，仅转发 data.data 的 JSON 文本。
// 若上游在封套顶层传入 trace_id 字段（例如由 redisyun -> 业务回调联动透传），优先沿用以串联跨服务链路。
func (u *Server) forwardPacket(ctx context.Context, pkt udpPacket) {
	workerStart := time.Now()
	receivedAt := pkt.receivedAt
	if receivedAt.IsZero() {
		receivedAt = workerStart
	}
	packet := pkt.data
	traceID := pkt.traceID
	if traceID == "" {
		traceID = logutil.NewTraceID()
	}

	var fields, data map[string]json.RawMessage
	var invalidType *json.UnmarshalTypeError
	err := json.Unmarshal(packet, &fields)

	// 优先沿用上游封套传入的 trace_id，便于 redisyun 与 message 跨服务追踪同一条业务链路。
	if err == nil {
		if upstreamTrace := scalarTraceID(fields["trace_id"]); upstreamTrace != "" {
			traceID = upstreamTrace
		}
	}

	traceCtx := logutil.WithTraceStart(logutil.WithTraceID(ctx, traceID), receivedAt)
	queueWait := workerStart.Sub(receivedAt)
	u.logs.DebugContext(traceCtx, "udp.packet_received", "packet_bytes", len(packet), "queue_wait", queueWait)

	var (
		udid     string
		fd       uint64
		accepted bool
	)
	defer func() {
		u.logs.DebugContext(traceCtx, "trace.done",
			"total_cost", time.Since(receivedAt),
			"handle_cost", time.Since(workerStart),
			"queue_wait", queueWait,
			"udid", udid,
			"fd", fd,
			"accepted", accepted,
		)
	}()

	// 先过滤不合法的数据
	if !utf8.Valid(packet) || (err != nil && !errors.As(err, &invalidType)) {
		u.logs.LimitedContext(traceCtx, slog.LevelWarn, "udp.invalid_json", "packet_bytes", len(packet), "原始数据", string(packet))
		return
	}
	_ = json.Unmarshal(fields["data"], &data)
	udid = scalarUDID(fields["udid"])
	payload, ok := data["data"]
	if udid == "" || !ok {
		u.logs.LimitedContext(traceCtx, slog.LevelWarn, "udp.invalid_fields", "packet_bytes", len(packet), "udid", udid)
		return
	}

	var found bool
	fd, found, err = u.routes.Lookup(traceCtx, udid)
	if err != nil {
		u.logs.LimitedContext(traceCtx, slog.LevelError, "redis.route_lookup_failed", "udid", udid, "error", err)
		return
	}
	if !found {
		u.logs.LimitedContext(traceCtx, slog.LevelWarn, "udp.route_miss", "udid", udid, "reason", "binding_missing")
		return
	}

	if fd == 0 {
		u.logs.LimitedContext(traceCtx, slog.LevelWarn, "redis.invalid_binding", "udid", udid)
		return
	}
	// 保留内层 JSON 的类型、键顺序和数字精度，包括 null。
	var text bytes.Buffer
	if err := json.Compact(&text, payload); err != nil {
		u.logs.LimitedContext(traceCtx, slog.LevelWarn, "udp.payload_encode_failed", "udid", udid, "fd", fd, "error", err)
		return
	}
	found, accepted = u.deliver(fd, text.Bytes(), "udp.push_failed")
	if !found {
		u.logs.LimitedContext(traceCtx, slog.LevelWarn, "udp.session_missing", "udid", udid, "fd", fd)
	} else if !accepted {
		u.logs.LimitedContext(traceCtx, slog.LevelError, "udp.push_rejected", "udid", udid, "fd", fd)
	}
	if accepted {
		u.logs.DebugContext(traceCtx, "udp.push_accepted", "udid", udid, "fd", fd, "payload_bytes", text.Len())
	}
}

func scalarTraceID(raw json.RawMessage) string {
	if len(raw) == 0 || raw[0] != '"' {
		return ""
	}
	var id string
	if json.Unmarshal(raw, &id) != nil {
		return ""
	}
	return strings.TrimSpace(id)
}

// scalarUDID 按 PHP 的标量转字符串规则生成 Redis 查询键。
func scalarUDID(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	switch raw[0] { // 首字节判断
	case '"':
		var udid string
		_ = json.Unmarshal(raw, &udid)
		return udid
	case 't':
		return "1"
	case 'f', 'n', '[', '{':
		return ""
	}
	if integer, err := strconv.ParseInt(string(raw), 10, 64); err == nil {
		return strconv.FormatInt(integer, 10)
	}
	number, err := strconv.ParseFloat(string(raw), 64)
	if err != nil {
		return ""
	}
	// 将合法的科学计数转换一下
	formatted := strconv.FormatFloat(number, 'G', 14, 64)
	mantissa, exponent, scientific := strings.Cut(formatted, "E")
	if !scientific {
		return formatted
	}
	if !strings.Contains(mantissa, ".") {
		mantissa += ".0"
	}
	return mantissa + "E" + exponent[:1] + strings.TrimLeft(exponent[1:], "0")
}
