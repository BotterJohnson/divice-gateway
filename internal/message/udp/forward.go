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
	"unicode/utf8"
)

// forwardPacket 校验封套，通过 UDID 查找连接，仅转发 data.data 的 JSON 文本。
func (u *Server) forwardPacket(ctx context.Context, packet []byte) {
	var fields, data map[string]json.RawMessage
	var invalidType *json.UnmarshalTypeError
	err := json.Unmarshal(packet, &fields)
	// 先过滤不合法的数据
	if !utf8.Valid(packet) || (err != nil && !errors.As(err, &invalidType)) {
		u.logs.Limited(slog.LevelWarn, "udp.invalid_json", "packet_bytes", len(packet), "原始数据", packet)
		return
	}
	_ = json.Unmarshal(fields["data"], &data)
	udid := scalarUDID(fields["udid"])
	payload, ok := data["data"]
	if udid == "" || !ok {
		u.logs.Limited(slog.LevelWarn, "udp.invalid_fields", "packet_bytes", len(packet), "udid", udid)
		return
	}

	fd, found, err := u.routes.Lookup(ctx, udid)
	if err != nil {
		u.logs.Limited(slog.LevelError, "redis.route_lookup_failed", "udid", udid, "error", err)
		return
	}
	if !found {
		u.logs.Debug("udp.route_miss", "udid", udid)
		return
	}

	if fd == 0 {
		u.logs.Limited(slog.LevelWarn, "redis.invalid_binding", "udid", udid)
		return
	}
	// 保留内层 JSON 的类型、键顺序和数字精度，包括 null。
	var text bytes.Buffer
	if err := json.Compact(&text, payload); err != nil {
		u.logs.Limited(slog.LevelWarn, "udp.payload_encode_failed", "udid", udid, "fd", fd, "error", err)
		return
	}
	found, accepted := u.deliver(fd, text.Bytes(), "udp.push_failed")
	if !found {
		u.logs.Debug("udp.route_miss", "udid", udid, "fd", fd)
	}
	if accepted {
		u.logs.Debug("udp.push_accepted", "udid", udid, "fd", fd)
	}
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
