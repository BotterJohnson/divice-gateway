// 本文件提供直连本机运行中 cmd/redisyun（默认 127.0.0.1:7518）的联调发包测试，
// 用于在 IDE 调试正在运行的 cmd/redisyun 服务时触发断点、单步跟踪真实业务链路。
package redisyun_test

import (
	"encoding/binary"
	"encoding/hex"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestSendToLiveRedisyun 直接向正在运行的 cmd/redisyun（默认 127.0.0.1:7518）发送真实线上 UDP 报文。
// 使用方式：
//  1. 先以 Debug 模式启动 cmd/redisyun（监听 0.0.0.0:7518），在 handler.go / parser.go 等处打好断点；
//  2. 在 IDE 中直接点击本方法（或任意子用例）左侧的「运行 ▶」按钮，即可向 127.0.0.1:7518 发包并命中服务断点。
//
// 自动化执行 `go test ./...` 时会自动跳过，不影响正常单测。
func TestSendToLiveRedisyun(t *testing.T) {
	addrStr := os.Getenv("REDISYUN_LIVE_ADDR")
	if addrStr == "" {
		if !isExplicitLiveRun() {
			t.Skip("手动联调用例：请在 IDE 直接运行 TestSendToLiveRedisyun，或设置 REDISYUN_LIVE_ADDR=127.0.0.1:7518")
		}
		addrStr = "127.0.0.1:7518"
	}

	target, err := net.ResolveUDPAddr("udp4", addrStr)
	if err != nil {
		t.Fatalf("解析目标地址 %q 失败: %v", addrStr, err)
	}

	// 单步调试时预留充足的等待回包时间，避免看变量时测试端提前超时。
	const debugReadTimeout = 5 * time.Minute

	sendAndLog := func(t *testing.T, pkt []byte, expectReply bool) {
		t.Helper()
		conn, err := net.DialUDP("udp4", nil, target)
		if err != nil {
			t.Fatalf("连接 %s 失败: %v", target, err)
		}
		defer conn.Close()

		t.Logf("发送 UDP -> %s (%d 字节): %X", target, len(pkt), pkt)
		if _, err := conn.Write(pkt); err != nil {
			t.Fatalf("发送 UDP 失败: %v", err)
		}
		if !expectReply {
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(debugReadTimeout))
		buf := make([]byte, 2048)
		n, err := conn.Read(buf)
		if err != nil {
			t.Fatalf("等待 %s 回包失败（请确认 cmd/redisyun 已启动）: %v", target, err)
		}
		t.Logf("收到应答 <- %s (%d 字节): %X", target, n, buf[:n])
	}

	t.Run("Logon_Full", func(t *testing.T) {
		pkt := buildProdLogonPacket(t, "0868777056419165", "808c", 15, 0, "0868777056419165", "898604E6192391461728")
		sendAndLog(t, pkt, true)
	})
	t.Run("Logon_Full_Batch", func(t *testing.T) {
		for i := 0; i < 10000; i++ {
			pkt := buildProdLogonPacket(t, "0868777056419165", "808c", 15, 0, "0868777056419165", "898604E6192391461728")
			sendAndLog(t, pkt, true)
		}
	})

	t.Run("Logon_Short46B", func(t *testing.T) {
		raw, err := hex.DecodeString("3aa3000000060866663067140622001c0901000080030000000d0000000008666630671406220000000000004bac")
		if err != nil {
			t.Fatalf("解码 hex 失败: %v", err)
		}
		sendAndLog(t, raw, true)
	})

	t.Run("Heartbeat_0902", func(t *testing.T) {
		body := make([]byte, 70)
		body[8] = 0x09 // 扩展心跳标识（addrLen+18 = 26）
		base := 11     // 正文起点 heartbeatDataStart=29 对应 body[11]
		body[base] = 1 // status=1（运行中）
		body[base+1] = 2
		body[base+2] = 50
		binary.BigEndian.PutUint32(body[base+4:base+8], 10001)
		copy(body[base+12:base+26], []byte("22.5431"))
		copy(body[base+26:base+40], []byte("114.0579"))
		body[base+50] = 0x01
		body[base+51] = 0x00
		body[base+52] = 0x80
		body[base+53] = 0x8C
		pkt := buildDevicePacket(0x06, "0868777056419165", 0x09, 0x02, body)
		sendAndLog(t, pkt, true)
	})

	t.Run("Stop_09C1", func(t *testing.T) {
		pkt := buildDevicePacket(0x06, "0868777056400751", 0x09, 0xC1, []byte{0x01, 0x00, 0x00, 0x00, 0x00, 0xA0})
		sendAndLog(t, pkt, true)
	})

	t.Run("Prescription_09CB", func(t *testing.T) {
		pkt := buildDevicePacket(0x06, "0862813081106075", 0x09, 0xCB, []byte{0x01, 137})
		sendAndLog(t, pkt, false)
	})
}

func logonSingleDeviceBurst(t *testing.T) {
	t.Run("Logon_SingleDevice_Burst", func(t *testing.T) {
		addrStr := os.Getenv("REDISYUN_LIVE_ADDR")
		if addrStr == "" {
			if !isExplicitLiveRun() {
				t.Skip("手动联调用例：请在 IDE 直接运行 TestSendToLiveRedisyun，或设置 REDISYUN_LIVE_ADDR=127.0.0.1:7518")
			}
			addrStr = "127.0.0.1:7518"
		}

		target, err := net.ResolveUDPAddr("udp4", addrStr)
		const total = 10000
		pkt := buildProdLogonPacket(t, "0868777056419165", "808c", 15, 0, "0868777056419165", "898604E6192391461728")

		conn, err := net.DialUDP("udp4", nil, target)
		if err != nil {
			t.Fatalf("连接失败: %v", err)
		}
		defer conn.Close()
		_ = conn.SetReadBuffer(4 << 20)
		_ = conn.SetWriteBuffer(4 << 20)

		// 1. 单独起读协程，专门收 ACK 并计数
		var received atomic.Int64
		readDone := make(chan struct{})
		go func() {
			defer close(readDone)
			buf := make([]byte, 2048)
			for received.Load() < total {
				_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
				n, err := conn.Read(buf)
				if err != nil {
					return // 3秒没新回包就结束统计
				}
				if n > 0 {
					received.Add(1)
				}
			}
		}()

		// 2. 一口气发完（也可以起多个 goroutine 共用这一个 conn 并发 Write）
		start := time.Now()
		for i := 0; i < total; i++ {
			if _, err := conn.Write(pkt); err != nil {
				t.Fatalf("第 %d 包发送失败: %v", i, err)
			}
		}
		sendCost := time.Since(start)

		<-readDone
		totalCost := time.Since(start)
		got := received.Load()
		t.Logf("单设备突发: 发送=%d 收到ACK=%d 发送耗时=%v 总耗时=%v 吞吐=%.0f pkt/s",
			total, got, sendCost, totalCost, float64(got)/totalCost.Seconds())
	})
}

// isExplicitLiveRun 判断是否是在 IDE/命令行中显式指定运行 TestSendToLiveRedisyun。
func isExplicitLiveRun() bool {
	for _, arg := range os.Args {
		if strings.Contains(arg, "TestSendToLiveRedisyun") {
			return true
		}
	}
	return false
}
