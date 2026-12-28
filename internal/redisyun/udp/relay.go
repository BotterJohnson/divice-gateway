// 本文件实现可选的本地 UDP 中转监听（默认 7519），用于本地开发通过 7518 socket 向设备下行发包。
// COMPAT: 对应 PHP redisyun.php:35-70。
package udp

import (
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"

	"gateway-szld/internal/logutil"
	"gateway-szld/internal/redisyun/protocol"
)

// relayPacket 是中转监听接收的 JSON 指令，指定下行目标与原始设备报文。
type relayPacket struct {
	IP string `json:"ip"` // 目标设备 IPv4 地址。
	// COMPAT: PHP redisyun.php:60-63 弱类型允许字符串端口（如 "7518"），Go 强类型仅接受 JSON 整数。
	Port    int    `json:"port"`    // 目标设备 UDP 端口，范围 1–65535。
	Command string `json:"command"` // 下发到设备的原始二进制报文，使用标准 Base64 编码。
	Secret  string `json:"secret"`  // 发起方提供的中转共享密钥。
}

// readRelayLoop 接收中转指令，并在关停时结束中转读循环。
func (s *Server) readRelayLoop(ctx context.Context) {
	buf := make([]byte, udpReadBufferSize)
	for {
		n, remote, err := s.relayConn.ReadFromUDP(buf)
		if err != nil {
			if s.stopping.Load() || ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				if s.stopping.Load() || ctx.Err() != nil {
					return
				}
				continue
			}
			s.logs.Limited(slog.LevelWarn, "relay.read_failed", "error", err)
			continue
		}
		s.handleRelayPacket(buf[:n], remote)
	}
}

// handleRelayPacket 校验来源、共享密钥和目标地址，再通过主监听向设备发送指令。
func (s *Server) handleRelayPacket(data []byte, remote *net.UDPAddr) {
	if remote == nil || !s.isRelaySourceAllowed(remote.IP) {
		s.metrics.RelayRejected.Add(1)
		return
	}
	var pkt relayPacket
	if err := json.Unmarshal(data, &pkt); err != nil {
		s.metrics.RelayRejected.Add(1)
		return
	}
	if s.cfg.RelaySecret != "" && subtle.ConstantTimeCompare([]byte(s.cfg.RelaySecret), []byte(pkt.Secret)) != 1 {
		s.metrics.RelayRejected.Add(1)
		return
	}
	ip := net.ParseIP(pkt.IP)
	if ip == nil || ip.To4() == nil || pkt.Port < 1 || pkt.Port > 65535 || pkt.Command == "" {
		s.metrics.RelayRejected.Add(1)
		return
	}
	cmd, err := base64.StdEncoding.DecodeString(pkt.Command)
	if err != nil {
		s.metrics.RelayRejected.Add(1)
		return
	}
	// 设备侧看到的是主监听的源端口，与普通协议下行报文一致。
	target := &net.UDPAddr{IP: ip.To4(), Port: pkt.Port}
	if _, err := s.deviceConn.WriteToUDP(cmd, target); err != nil {
		s.metrics.ReplySendErrors.Add(1)
		relayCtx := logutil.WithTraceID(context.Background(), logutil.NewTraceID())
		fields := append(relayOTAFields(cmd), "target", target.String(), "error", err)
		s.logs.LimitedContext(relayCtx, slog.LevelWarn, "relay.forward_failed", fields...)
		return
	}
	s.metrics.RelayForwarded.Add(1)
	// 写入本机 UDP 成功不能证明设备已应答。
	if fields := relayOTAFields(cmd); fields != nil {
		relayCtx := logutil.WithTraceID(context.Background(), logutil.NewTraceID())
		s.logger.InfoContext(relayCtx, "relay.ota_chunk_written", append(fields, "target", target.String())...)
	}
}

// isRelaySourceAllowed 优先使用显式白名单，配置错误导致名单为空时仍拒绝请求。
func (s *Server) isRelaySourceAllowed(ip net.IP) bool {
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return false
	}
	addr = addr.Unmap()
	if s.hasAllowList {
		_, allowed := s.allowIPs[addr]
		return allowed
	}
	// COMPAT: 对应 PHP redisyun.php:50-52 (FILTER_FLAG_NO_PRIV_RANGE|FILTER_FLAG_NO_RES_RANGE)；
	// 未配置白名单时仅允许环回/私网/链路本地/未指定地址，边缘 IANA 保留段（如 CGNAT 100.64.0.0/10）未放行。
	return addr.IsLoopback() || addr.IsPrivate() || addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() || addr.IsUnspecified()
}

// relayOTAFields 只识别固定 512 字节固件区的下行块，校验结果仅用于日志，不干预中转。
func relayOTAFields(cmd []byte) []any {
	if len(cmd) != 541 || !protocol.IsDeviceFrame(cmd) || cmd[5] != 0x06 || cmd[18] > 1 {
		return nil
	}
	h, err := protocol.ParseFrameHeader(cmd)
	if err != nil || h.CmdHex != "09C3" || !h.LenMatch || !h.CRCMatch || protocol.CRC16(cmd[25:537]) != binary.BigEndian.Uint16(cmd[537:539]) {
		return nil
	}
	return []any{"macno", h.MacNo.Raw, "version", fmt.Sprintf("%X", cmd[19:21]), "offset", binary.BigEndian.Uint32(cmd[21:25]), "flag", cmd[18], "bytes", len(cmd)}
}
