// 本文件用并发 UDP 发送端和 WebSocket 接收端测量网关的吞吐及丢包率。
package test

import (
	"bytes"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gobwas/ws"
)

const (
	loadWindow  = time.Second
	drainWindow = 250 * time.Millisecond
	sendTick    = 2 * time.Millisecond

	sequenceField = `"last_time":`
	sequenceBase  = 1_000_000_000
	sequenceWidth = 10
)

type throughputStream struct {
	sender, receiver net.Conn
	packet, payload  []byte
	sendOffset       int
	receiveOffset    int
}

type throughputResult struct {
	sent, delivered, drained int64
	elapsed                  time.Duration
}

// BenchmarkGatewayConcurrentThroughput 逐档提高发包速率，记录实际转发速率和丢包率。
func BenchmarkGatewayConcurrentThroughput(b *testing.B) {
	fixtures := loadDevicePackets(b)
	var devices []devicePacket
	seen := make(map[string]bool)
	for _, packet := range fixtures {
		if !seen[packet.udid] {
			seen[packet.udid] = true
			devices = append(devices, packet)
		}
	}

	for _, rate := range []int{1000, 2000, 4000, 5000, 6000, 7000, 8000, 16000, 32000} {
		b.Run(fmt.Sprintf("target_%d_pkt_s", rate), func(b *testing.B) {
			wsAddr, udpConn, _ := startGateway(b, miniredis.RunT(b), slog.LevelInfo)
			senders := []net.Conn{udpConn}
			for range devices[1:] {
				conn, err := net.Dial("udp4", udpConn.RemoteAddr().String())
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { _ = conn.Close() })
				senders = append(senders, conn)
			}

			var total throughputResult
			trial := 0
			for b.Loop() {
				b.StopTimer()
				trial++
				streams := prepareThroughputStreams(b, wsAddr, senders, devices, trial)
				b.StartTimer()
				result := runThroughputWindow(b, streams, rate)
				total.sent += result.sent
				total.delivered += result.delivered
				total.drained += result.drained
				total.elapsed += result.elapsed
			}
			if total.sent == 0 {
				b.Fatal("负载窗口内没有发出 UDP 报文")
			}
			seconds := total.elapsed.Seconds()
			// 一次 benchmark 迭代对应整个负载窗口，按包速率报告更便于比较。
			b.ReportMetric(0, "ns/op")
			b.ReportMetric(float64(len(devices)), "clients")
			b.ReportMetric(float64(total.sent)/seconds, "sent-pkt/s")
			b.ReportMetric(float64(total.delivered)/seconds, "forwarded-pkt/s")
			b.ReportMetric(100*float64(total.sent-total.drained)/float64(total.sent), "loss-pct")
		})
	}
}

// prepareThroughputStreams 为每轮负载建立独立的设备绑定，隔离上一轮晚到的 UDP 报文。
func prepareThroughputStreams(b *testing.B, address string, senders []net.Conn, devices []devicePacket, trial int) []throughputStream {
	b.Helper()
	streams := make([]throughputStream, 0, len(devices))
	for i, device := range devices {
		serial := fmt.Sprintf("9%010d%05d", trial, i)
		udid := "cbd_" + serial
		oldSerial := []byte(device.udid[len("cbd_"):])
		packet := bytes.ReplaceAll(device.raw, oldSerial, []byte(serial))
		payload := bytes.ReplaceAll(device.payload, oldSerial, []byte(serial))
		sendOffset := bytes.Index(packet, []byte(sequenceField))
		receiveOffset := bytes.Index(payload, []byte(sequenceField))
		if sendOffset < 0 || receiveOffset < 0 {
			b.Fatal("压测报文缺少 last_time 字段")
		}
		sendOffset += len(sequenceField)
		receiveOffset += len(sequenceField)
		if sendOffset+sequenceWidth >= len(packet) || receiveOffset+sequenceWidth >= len(payload) ||
			packet[sendOffset+sequenceWidth] != ',' || payload[receiveOffset+sequenceWidth] != ',' {
			b.Fatal("压测报文的 last_time 必须是 10 位时间戳")
		}
		conn := bindDevice(b, address, udid)
		if err := conn.SetReadDeadline(time.Time{}); err != nil {
			b.Fatal(err)
		}
		streams = append(streams, throughputStream{senders[i], conn, packet, payload, sendOffset, receiveOffset})
	}
	return streams
}

// runThroughputWindow 同时发包和收包，分别统计负载窗口内及额外等待后的交付量。
func runThroughputWindow(b *testing.B, streams []throughputStream, rate int) throughputResult {
	b.Helper()
	var sent, received atomic.Int64
	var writers, readers sync.WaitGroup
	failures := make(chan error, 2*len(streams))
	closing := make(chan struct{})

	for i, stream := range streams {
		sourceRate := (rate + i) / len(streams)
		readers.Go(func() {
			if err := receiveThroughputFrames(stream, sourceRate, &received); err != nil {
				select {
				case <-closing:
				default:
					failures <- err
				}
			}
		})
	}

	start := time.Now()
	for i, stream := range streams {
		sourceRate := (rate + i) / len(streams)
		writers.Go(func() {
			n, err := sendThroughputPackets(stream, sourceRate, start)
			sent.Add(int64(n))
			if err != nil {
				failures <- err
			}
		})
	}
	writers.Wait()
	result := throughputResult{sent: sent.Load(), delivered: received.Load(), elapsed: time.Since(start)}

	// 给已经排队的报文留出转发时间，避免把窗口末尾的在途数据算成丢包。
	deadline := time.Now().Add(drainWindow)
	for received.Load() < result.sent && time.Now().Before(deadline) {
		time.Sleep(sendTick)
	}
	result.drained = received.Load()

	close(closing)
	for _, stream := range streams {
		_ = stream.receiver.Close()
	}
	readers.Wait()
	select {
	case err := <-failures:
		b.Fatal(err)
	default:
	}
	return result
}

// sendThroughputPackets 按目标速率持续发包，并限制调度延迟造成的集中补发。
func sendThroughputPackets(stream throughputStream, rate int, start time.Time) (int, error) {
	if err := stream.sender.SetWriteDeadline(start.Add(loadWindow + testTimeout)); err != nil {
		return 0, err
	}
	ticker := time.NewTicker(sendTick)
	defer ticker.Stop()
	maxBurst := max(1, int((time.Duration(rate)*2*sendTick+time.Second-1)/time.Second))
	sent, scheduled := 0, 0
	for range ticker.C {
		elapsed := time.Since(start)
		expected := int(min(elapsed, loadWindow) * time.Duration(rate) / time.Second)
		count := min(expected-scheduled, maxBurst)
		scheduled = expected
		for range count {
			// 使用原有的 10 位 last_time 字段携带序号，保持报文大小和结构。
			_ = strconv.AppendInt(stream.packet[:stream.sendOffset], int64(sequenceBase+sent+1), 10)
			if _, err := stream.sender.Write(stream.packet); err != nil {
				return sent, fmt.Errorf("发送 UDP 负载: %w", err)
			}
			sent++
		}
		if elapsed >= loadWindow {
			return sent, nil
		}
	}
	return sent, nil
}

// receiveThroughputFrames 校验转发的字段和序号，确保重复帧不会计入吞吐。
func receiveThroughputFrames(stream throughputStream, maxPackets int, received *atomic.Int64) error {
	seen := make([]bool, maxPackets+1)
	start, end := stream.receiveOffset, stream.receiveOffset+sequenceWidth
	for {
		frame, err := ws.ReadFrame(stream.receiver)
		if err != nil {
			return fmt.Errorf("读取 WebSocket 负载: %w", err)
		}
		payload := frame.Payload
		if frame.Header.OpCode != ws.OpText || len(payload) != len(stream.payload) ||
			!bytes.Equal(payload[:start], stream.payload[:start]) ||
			!bytes.Equal(payload[end:], stream.payload[end:]) {
			return fmt.Errorf("WebSocket 转发字段不匹配: %s", payload)
		}
		sequence, err := strconv.Atoi(string(payload[start:end]))
		sequence -= sequenceBase
		if err != nil || sequence < 1 || sequence > maxPackets || seen[sequence] {
			return fmt.Errorf("WebSocket 报文序号无效或重复: %s", payload[start:end])
		}
		seen[sequence] = true
		received.Add(1)
	}
}
