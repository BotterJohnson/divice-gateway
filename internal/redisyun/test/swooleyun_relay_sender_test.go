// 本文件验证 swooleyun 的中转发送器与真实 redisyun 中转监听之间的端到端下发链路，
// 覆盖设备收到的原始指令内容与下行报文的源端口归属。
package redisyun_test

import (
	"bytes"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	redisyun "gateway-szld/internal/redisyun/gateway"
	swooleyun "gateway-szld/internal/swooleyun/gateway"
	swooleyunudp "gateway-szld/internal/swooleyun/udp"
)

// TestRelayConfigDefaults 验证两个独立进程使用同一环回端点，并兼容旧配置显式关闭中转。
func TestRelayConfigDefaults(t *testing.T) {
	for _, key := range []string{"DEVICE_RELAY_HOST", "DEVICE_RELAY_PORT", "DEVICE_RELAY_BIND"} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name, settings, host string
	}{
		{"默认环回", "", "127.0.0.1"},
		{"显式关闭", "DEVICE_RELAY_HOST=\n", ""},
		{"空端口", "DEVICE_RELAY_PORT=\n", "127.0.0.1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), ".env")
			if err := os.WriteFile(path, []byte(tc.settings), 0600); err != nil {
				t.Fatal(err)
			}
			receiver, err := redisyun.LoadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			sender, err := swooleyun.LoadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			if receiver.RelayHost != tc.host || receiver.RelayBind != tc.host || sender.RelayHost != tc.host {
				t.Fatalf("中转配置不匹配: 接收端 %q 绑定 %q, 发送端 %q", receiver.RelayHost, receiver.RelayBind, sender.RelayHost)
			}
			if receiver.RelayPort != 7519 || sender.RelayPort != receiver.RelayPort {
				t.Fatalf("中转端口不匹配: 接收端 %d, 发送端 %d", receiver.RelayPort, sender.RelayPort)
			}
		})
	}
}

// TestRelayEnvironmentOverrides 验证进程环境覆盖两端旧配置，并保留密钥的完整字节。
func TestRelayEnvironmentOverrides(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")
	if err := os.WriteFile(path, []byte("DEVICE_RELAY_HOST=\nDEVICE_RELAY_PORT=7519\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DEVICE_RELAY_HOST", "127.0.0.1")
	t.Setenv("DEVICE_RELAY_BIND", "127.0.0.1")
	t.Setenv("DEVICE_RELAY_PORT", "17519")
	t.Setenv("DEVICE_RELAY_SECRET", " test secret ")
	receiver, err := redisyun.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	sender, err := swooleyun.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if receiver.RelayHost != "127.0.0.1" || sender.RelayHost != receiver.RelayHost ||
		receiver.RelayPort != 17519 || sender.RelayPort != receiver.RelayPort {
		t.Fatal("环境变量未覆盖两端的中转地址")
	}
	if receiver.RelaySecret != " test secret " || sender.RelaySecret != receiver.RelaySecret {
		t.Fatal("两端应保留相同的原始密钥")
	}
}

// TestSwooleYunSenderRelayDeliversRawCommand 复用 newTestEnv 启动的 redisyun（主监听与中转监听都由系统分配随机端口），
// 用真实 swooleyun/udp.NewSender 的中转模式下发指令，断言设备侧收到原始字节且源端口为主监听端口。
func TestSwooleYunSenderRelayDeliversRawCommand(t *testing.T) {
	srv, _, _, _, _ := newTestEnv(t, false, true)

	relayAddr := srv.RelayAddr()
	if relayAddr == nil {
		t.Fatalf("newTestEnv(withRelay=true) 应启动中转监听，实际为 nil")
	}
	mainAddr := srv.Addr()
	if mainAddr == nil {
		t.Fatalf("redisyun 主监听未绑定地址")
	}

	// 模拟设备占用随机本地端口，避免与并行用例或本机已有 UDP 服务抢固定端口。
	device, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("监听模拟设备 UDP 失败: %v", err)
	}
	defer device.Close()
	deviceAddr := device.LocalAddr().(*net.UDPAddr)

	sender, err := swooleyunudp.NewSender(swooleyunudp.SenderConfig{
		RelayHost:    relayAddr.IP.String(),
		RelayPort:    relayAddr.Port,
		RelaySecret:  "test-secret", // 与 newTestEnv 中 RelaySecret 保持一致
		WriteTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("初始化 swooleyun 中转发送器失败: %v", err)
	}
	defer sender.Close()
	if !sender.UseRelay() {
		t.Fatalf("RelayHost 非空时发送器应处于中转模式")
	}

	// 载荷刻意保留 0x00 与高位字节，确保 Base64 编解码后仍逐字节还原。
	command := []byte{0x3A, 0xA3, 0x00, 0x7F, 0xDE, 0xAD, 0xBE, 0xEF}
	if err := sender.SendDevice(deviceAddr.IP.String(), deviceAddr.Port, command); err != nil {
		t.Fatalf("经中转发送指令失败: %v", err)
	}

	_ = device.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 2048)
	n, from, err := device.ReadFromUDP(buf)
	if err != nil {
		t.Fatalf("模拟设备未收到中转下发指令: %v", err)
	}
	if !bytes.Equal(buf[:n], command) {
		t.Fatalf("设备收到的内容不是原始指令: got=%x want=%x", buf[:n], command)
	}
	if from.Port != mainAddr.Port {
		t.Fatalf("下行源端口应为主监听端口 %d，实际=%d", mainAddr.Port, from.Port)
	}
	if !from.IP.Equal(mainAddr.IP) {
		t.Fatalf("下行源地址应为主监听地址 %s，实际=%s", mainAddr.IP, from.IP)
	}
	waitFor(t, time.Second, func() bool {
		return srv.Metrics().RelayForwarded.Load() == 1
	}, "等待中转发送计数更新")
}
