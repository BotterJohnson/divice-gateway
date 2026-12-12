// 本文件实现 swooleyun 向设备下发 UDP 指令与向 message 网关转发消息的复用发送器。
// COMPAT: 对应 PHP ShouhuojiCtl::send (ShouhuojiCtl.php:416-447) 与 send19999 (ShouhuojiCtl.php:707-721)；
// 改用长生命周期复用的 UDPConn，避免每次 HTTP 请求反复创建/销毁 socket。
package udp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// SenderConfig 描述设备下行与消息转发的 UDP 参数。
type SenderConfig struct {
	// BindAddr 为直连设备时绑定的本地 IPv4 地址与端口（默认 0.0.0.0:7518，对齐线上 PHP）。
	BindAddr string
	// RelayHost 非空时启用中转模式，将指令封包为 JSON 发往 RelayHost:RelayPort。
	RelayHost   string
	RelayPort   int
	RelaySecret string
	// MessageAddr 为 message 网关的 UDP 接收地址（默认 127.0.0.1:19999）。
	MessageAddr  string
	WriteTimeout time.Duration
}

// relayPayload 对应 redisyun 7519 中转监听的 JSON 协议结构。
type relayPayload struct {
	IP      string `json:"ip"`
	Port    int    `json:"port"`
	Command string `json:"command"`
	Secret  string `json:"secret,omitempty"`
}

// Sender 线程安全地管理设备下行与消息转发 UDP socket。
type Sender struct {
	cfg          SenderConfig
	useRelay     bool
	relayAddr    *net.UDPAddr
	messageAddr  *net.UDPAddr
	deviceConn   *net.UDPConn
	messageConn  *net.UDPConn
	deviceMu     sync.Mutex // 保护 SetWriteDeadline + WriteToUDP 的配对调用
	messageMu    sync.Mutex
	writeTimeout time.Duration
}

// NewSender 初始化复用的 UDP 发送器。
// 当 RelayHost 为空时按线上模式绑定 BindAddr（默认 0.0.0.0:7518）；非空时走中转模式。
func NewSender(cfg SenderConfig) (*Sender, error) {
	wt := cfg.WriteTimeout
	if wt <= 0 {
		wt = 500 * time.Millisecond
	}
	msgAddrStr := strings.TrimSpace(cfg.MessageAddr)
	if msgAddrStr == "" {
		msgAddrStr = "127.0.0.1:19999"
	}
	msgAddr, err := net.ResolveUDPAddr("udp4", msgAddrStr)
	if err != nil {
		return nil, fmt.Errorf("解析消息网关 UDP 地址 %q 失败: %w", msgAddrStr, err)
	}

	s := &Sender{
		cfg:          cfg,
		messageAddr:  msgAddr,
		writeTimeout: wt,
	}

	if host := strings.TrimSpace(cfg.RelayHost); host != "" {
		port := cfg.RelayPort
		if port <= 0 {
			port = 7519
		}
		rAddr, err := net.ResolveUDPAddr("udp4", net.JoinHostPort(host, strconv.Itoa(port)))
		if err != nil {
			return nil, fmt.Errorf("解析中转 UDP 地址失败: %w", err)
		}
		conn, err := net.ListenUDP("udp4", nil)
		if err != nil {
			return nil, fmt.Errorf("创建中转 UDP socket 失败: %w", err)
		}
		s.useRelay = true
		s.relayAddr = rAddr
		s.deviceConn = conn
	} else {
		bindAddr := strings.TrimSpace(cfg.BindAddr)
		if bindAddr == "" {
			bindAddr = "0.0.0.0:7518"
		}
		lc := net.ListenConfig{Control: setReusePort}
		pc, err := lc.ListenPacket(context.Background(), "udp4", bindAddr)
		if err != nil {
			return nil, fmt.Errorf("绑定设备直连 UDP 地址 %q 失败: %w", bindAddr, err)
		}
		udpConn, ok := pc.(*net.UDPConn)
		if !ok {
			_ = pc.Close()
			return nil, fmt.Errorf("监听 %q 未返回 *net.UDPConn", bindAddr)
		}
		s.deviceConn = udpConn
	}

	msgConn, err := net.ListenUDP("udp4", nil)
	if err != nil {
		_ = s.deviceConn.Close()
		return nil, fmt.Errorf("创建消息转发 UDP socket 失败: %w", err)
	}
	s.messageConn = msgConn
	return s, nil
}

// UseRelay 返回当前是否处于中转发送模式。
func (s *Sender) UseRelay() bool {
	return s.useRelay
}

// SendDevice 向目标设备发送原始二进制指令。
func (s *Sender) SendDevice(ip string, port int, command []byte) error {
	if strings.TrimSpace(ip) == "" || port <= 0 || port > 65535 {
		return fmt.Errorf("非法设备目标地址 %s:%d", ip, port)
	}
	if s.useRelay {
		payload, err := json.Marshal(relayPayload{
			IP:      ip,
			Port:    port,
			Command: base64.StdEncoding.EncodeToString(command),
			Secret:  s.cfg.RelaySecret,
		})
		if err != nil {
			return err
		}
		s.deviceMu.Lock()
		defer s.deviceMu.Unlock()
		_ = s.deviceConn.SetWriteDeadline(time.Now().Add(s.writeTimeout))
		_, err = s.deviceConn.WriteToUDP(payload, s.relayAddr)
		return err
	}

	parsedIP := net.ParseIP(strings.TrimSpace(ip))
	if parsedIP == nil || parsedIP.To4() == nil {
		return fmt.Errorf("非法设备 IPv4 地址 %q", ip)
	}
	target := &net.UDPAddr{IP: parsedIP.To4(), Port: port}

	s.deviceMu.Lock()
	defer s.deviceMu.Unlock()
	_ = s.deviceConn.SetWriteDeadline(time.Now().Add(s.writeTimeout))
	_, err := s.deviceConn.WriteToUDP(command, target)
	return err
}

// SendMessage 将 JSON 载荷转发至 message 网关 UDP 端口（默认 19999）。
func (s *Sender) SendMessage(payload []byte) error {
	s.messageMu.Lock()
	defer s.messageMu.Unlock()
	_ = s.messageConn.SetWriteDeadline(time.Now().Add(s.writeTimeout))
	_, err := s.messageConn.WriteToUDP(payload, s.messageAddr)
	return err
}

// Close 释放内部持有的 UDP socket。
func (s *Sender) Close() error {
	var firstErr error
	if s.deviceConn != nil {
		if err := s.deviceConn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if s.messageConn != nil {
		if err := s.messageConn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
