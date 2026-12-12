// 本文件端到端验证 09C0 开停机与 09C1 停机回调的可靠落库、监控键删除顺序、重复报文去重和事件 ID 透传。
package redisyun_test

import (
	"encoding/binary"
	"net"
	"sync"
	"testing"
	"time"
)

// TestTransactionCallbacksDurable 验证交易回调先落库再解除开机监控，重复设备报文只投递一次。
func TestTransactionCallbacksDurable(t *testing.T) {
	srv, mr, captured, mu, _ := newTestEnv(t, false, false)
	const macno = "0862813083763345"

	// 下发侧预置开机监控与动态回调目标；回调主机走 CBD，匹配测试环境的回调改写配置。
	_ = mr.Set(macno+":response_4242", "1")
	_ = mr.Set(macno+":start", `{"url":"http://cbd.cbdjj.com/cb/start","sign":"s1"}`)
	_ = mr.Set(macno+":stop", `{"url":"http://cbd.cbdjj.com/cb/stop","sign":"s2"}`)

	// 1. 09C0 交易开始应答，连续发两帧模拟设备重传。
	startBody := make([]byte, 12)
	startBody[0] = 1
	startBody[2] = 1
	binary.BigEndian.PutUint32(startBody[3:7], 4242)
	binary.BigEndian.PutUint32(startBody[7:11], 99)
	startPkt := buildDevicePacket(0x06, macno, 0x09, 0xC0, startBody)

	conn, err := net.DialUDP("udp4", nil, srv.Addr())
	if err != nil {
		t.Fatalf("DialUDP 失败: %v", err)
	}
	defer conn.Close()
	for i := 0; i < 2; i++ {
		if _, err := conn.Write(startPkt); err != nil {
			t.Fatalf("发送 09C0 开始应答失败: %v", err)
		}
	}

	// 记录落库后脚本才删除监控键，因此该键消失即代表持久化已完成。
	waitFor(t, 3*time.Second, func() bool { return !mr.Exists(macno + ":response_4242") }, "等待删除开机监控键")
	waitFor(t, 3*time.Second, func() bool { return countPath(captured, mu, "/cb/start") == 1 }, "等待唯一一次 start 回调")
	time.Sleep(200 * time.Millisecond)
	if got := countPath(captured, mu, "/cb/start"); got != 1 {
		t.Fatalf("重复 09C0 报文不应重复投递: got=%d", got)
	}

	mu.Lock()
	var startHit capturedCallback
	for _, cb := range *captured {
		if cb.Path == "/cb/start" {
			startHit = cb
		}
	}
	mu.Unlock()
	if startHit.Values.Get("data[mactype]") != "start" || startHit.Values.Get("data[sign]") != "s1" {
		t.Fatalf("start 回调参数异常: %v", startHit.Values)
	}
	if want := "start-" + macno + "-4242-99-1-cbd.cbdjj.com"; startHit.EventID != want {
		t.Fatalf("start 事件 ID 异常: got=%q want=%q", startHit.EventID, want)
	}

	// 2. 09C0 交易完成应答，回调目标来自 :stop。
	stopBody := make([]byte, 20)
	stopBody[0] = 2
	stopBody[2] = 1
	binary.BigEndian.PutUint32(stopBody[3:7], 4243)
	binary.BigEndian.PutUint32(stopBody[7:11], 100)
	stopBody[11] = 2
	binary.BigEndian.PutUint32(stopBody[12:16], 880)
	binary.BigEndian.PutUint32(stopBody[16:20], 600)
	stopPkt := buildDevicePacket(0x06, macno, 0x09, 0xC0, stopBody)
	if _, err := conn.Write(stopPkt); err != nil {
		t.Fatalf("发送 09C0 完成应答失败: %v", err)
	}
	waitFor(t, 3*time.Second, func() bool { return countPath(captured, mu, "/cb/stop") == 1 }, "等待 stop 回调")
	mu.Lock()
	var stopHit capturedCallback
	for _, cb := range *captured {
		if cb.Path == "/cb/stop" {
			stopHit = cb
		}
	}
	mu.Unlock()
	if want := "stop-" + macno + "-4243-100-1-cbd.cbdjj.com"; stopHit.EventID != want {
		t.Fatalf("stop 事件 ID 异常: got=%q want=%q", stopHit.EventID, want)
	}

	// 3. 09C1 停止通知：CBD 固定目标投递，GZH 目标按回调改写配置跳过。
	c1Body := make([]byte, 6)
	c1Body[0] = 1
	binary.BigEndian.PutUint32(c1Body[1:5], 7788)
	c1Body[5] = 0x0A
	c1Pkt := buildDevicePacket(0x06, macno, 0x09, 0xC1, c1Body)
	if _, err := conn.Write(c1Pkt); err != nil {
		t.Fatalf("发送 09C1 停止通知失败: %v", err)
	}
	waitFor(t, 3*time.Second, func() bool {
		return countPath(captured, mu, "/api/device/notify/type/stop") == 1
	}, "等待 09C1 stop 回调")
	mu.Lock()
	var c1Hit capturedCallback
	for _, cb := range *captured {
		if cb.Path == "/api/device/notify/type/stop" {
			c1Hit = cb
		}
	}
	mu.Unlock()
	if want := "09C1_stop-" + macno + "-7788-0A-cbd.cbdjj.com"; c1Hit.EventID != want {
		t.Fatalf("09C1 事件 ID 异常: got=%q want=%q", c1Hit.EventID, want)
	}
	if got := srv.Metrics().CallbackDurableSkipped.Load(); got != 1 {
		t.Fatalf("GZH 目标应在改写模式下跳过一次，实际=%d", got)
	}
	// 同一笔订单再次开机时，流水和设备应答可能不变，下发标识用于区分本次交易。
	_ = mr.Set(macno+":response_4242", "2")
	_ = mr.Set(macno+":start", `{"url":"http://cbd.cbdjj.com/cb/start","_attempt":"resume"}`)
	if _, err := conn.Write(startPkt); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, func() bool {
		return !mr.Exists(macno+":response_4242") && countPath(captured, mu, "/cb/start") == 2
	}, "同流水续开必须重新投递")
}

// TestStartCallbackKeepsMonitorWhenRedisFails 验证 Redis 不可用时不会删除开机监控键，由下发侧超时兜底。
func TestStartCallbackKeepsMonitorWhenRedisFails(t *testing.T) {
	srv, mr, captured, mu, _ := newTestEnv(t, false, false)
	const macno = "0862813083763399"

	_ = mr.Set(macno+":response_5150", "1")
	_ = mr.Set(macno+":start", `{"url":"http://cbd.cbdjj.com/cb/start","sign":"s1"}`)

	// 目标读取与待投写入都会失败，此时既不能投递也不能删除监控键。
	mr.SetError("LOADING Redis is loading the dataset in memory")
	defer mr.SetError("")

	body := make([]byte, 12)
	body[0] = 1
	body[2] = 1
	binary.BigEndian.PutUint32(body[3:7], 5150)
	pkt := buildDevicePacket(0x06, macno, 0x09, 0xC0, body)
	conn, err := net.DialUDP("udp4", nil, srv.Addr())
	if err != nil {
		t.Fatalf("DialUDP 失败: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write(pkt); err != nil {
		t.Fatalf("发送 09C0 开始应答失败: %v", err)
	}

	time.Sleep(300 * time.Millisecond)
	if !mr.Exists(macno + ":response_5150") {
		t.Fatalf("Redis 故障时不得删除开机监控键")
	}
	if got := countPath(captured, mu, "/cb/start"); got != 0 {
		t.Fatalf("无法持久化时不应投递成功回调: got=%d", got)
	}
}

// countPath 返回已捕获回调中指定路径的数量。
func countPath(captured *[]capturedCallback, mu *sync.Mutex, path string) int {
	mu.Lock()
	defer mu.Unlock()
	count := 0
	for _, cb := range *captured {
		if cb.Path == path {
			count++
		}
	}
	return count
}
