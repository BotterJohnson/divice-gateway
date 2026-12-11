// 本文件覆盖设备调度器的同设备 FIFO、跨设备并发、队尾心跳安全合并、空闲回收、
// 全局内存硬上限背压与关停排空等行为。
package udp

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gateway-szld/internal/redisyun/protocol"
)

// testTask 构造带序号的定长测试报文，序号写在报文头部便于校验顺序。
func testTask(seq, size int) scheduledTask {
	data := make([]byte, size)
	binary.BigEndian.PutUint32(data, uint32(seq))
	return scheduledTask{
		data:       data,
		remote:     &net.UDPAddr{IP: net.IPv4(192, 0, 2, 10), Port: 7518},
		traceID:    fmt.Sprintf("trace-%04d", seq),
		receivedAt: time.Now(),
	}
}

// testTaskSeq 读取测试报文中的序号。
func testTaskSeq(task scheduledTask) int {
	if len(task.data) < 4 {
		return -1
	}
	return int(binary.BigEndian.Uint32(task.data))
}

// testHeartbeatTask 构造一条合法基础心跳报文，coalesceCmd 按帧头与载荷推导。
func testHeartbeatTask(seq int) scheduledTask {
	task := testTask(seq, 128)
	task.hasHeader = true
	task.hdr = protocol.FrameHeader{
		AddrLen:  8,
		CmdHigh:  0x09,
		CmdLow:   0x02,
		CRCMatch: true,
		LenMatch: true,
	}
	task.coalesceCmd = coalesceCmdOf(task.data, task.hdr)
	return task
}

// testExtendedHeartbeatTask 构造一条带 0x09 扩展标记的合法扩展心跳报文。
func testExtendedHeartbeatTask(seq, size int) scheduledTask {
	if size < 32 {
		size = 32
	}
	task := testTask(seq, size)
	task.data[26] = 0x09 // AddrLen(8) + 18 == 26
	task.hasHeader = true
	task.hdr = protocol.FrameHeader{
		AddrLen:  8,
		CmdHigh:  0x09,
		CmdLow:   0x02,
		CRCMatch: true,
		LenMatch: true,
	}
	task.coalesceCmd = coalesceCmdOf(task.data, task.hdr)
	return task
}

// startTestWorkers 启动 n 个消费协程，模拟集成层的 worker 循环。
func startTestWorkers(sched *deviceScheduler, n int, handle func(box *deviceBox, task scheduledTask)) *sync.WaitGroup {
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Go(func() {
			for {
				box, task, ok := sched.Pop()
				if !ok {
					return
				}
				handle(box, task)
				sched.Done(box)
			}
		})
	}
	return &wg
}

// waitTestWorkers 等待 worker 退出，超时即视为排空逻辑失效。
func waitTestWorkers(t *testing.T, wg *sync.WaitGroup, timeout time.Duration) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatal("worker 未在超时内退出，排空或唤醒逻辑存在问题")
	}
}

// TestSchedulerSameDeviceFIFO 验证多 worker 并发消费时单设备严格 FIFO 且绝不同时在途。
func TestSchedulerSameDeviceFIFO(t *testing.T) {
	const (
		total    = 100
		key      = "dev-fifo"
		workersN = 8
	)
	sched := newDeviceScheduler(0, false, nil, nil, nil)

	var (
		mu       sync.Mutex
		got      []int
		inFlight atomic.Int32
		overlaps atomic.Int32
	)
	workers := startTestWorkers(sched, workersN, func(box *deviceBox, task scheduledTask) {
		if box.key != key {
			t.Errorf("设备标识不一致：%q", box.key)
		}
		if inFlight.Add(1) > 1 {
			overlaps.Add(1)
		}
		time.Sleep(time.Millisecond)
		mu.Lock()
		got = append(got, testTaskSeq(task))
		mu.Unlock()
		inFlight.Add(-1)
	})

	for i := 0; i < total; i++ {
		if !sched.Enqueue(context.Background(), key, testTask(i, 96)) {
			t.Fatalf("第 %d 条报文入队失败", i)
		}
	}
	sched.Close()
	waitTestWorkers(t, workers, 5*time.Second)

	if n := overlaps.Load(); n != 0 {
		t.Errorf("同一设备出现 %d 次并行处理", n)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != total {
		t.Fatalf("处理条数 = %d，期望 %d", len(got), total)
	}
	for i, seq := range got {
		if seq != i {
			t.Fatalf("第 %d 条处理序号 = %d，期望 %d（FIFO 被破坏）", i, seq, i)
		}
	}
}

// TestSchedulerDifferentDevicesConcurrent 验证设备 A 阻塞时设备 B 仍能立即完成。
func TestSchedulerDifferentDevicesConcurrent(t *testing.T) {
	sched := newDeviceScheduler(0, false, nil, nil, nil)
	release := make(chan struct{})
	aStarted := make(chan struct{}, 1)
	bDone := make(chan struct{}, 1)

	workers := startTestWorkers(sched, 2, func(box *deviceBox, task scheduledTask) {
		switch box.key {
		case "dev-a":
			aStarted <- struct{}{}
			<-release
		case "dev-b":
			bDone <- struct{}{}
		}
	})

	if !sched.Enqueue(context.Background(), "dev-a", testTask(1, 96)) {
		t.Fatal("设备 A 入队失败")
	}
	select {
	case <-aStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("设备 A 未被 worker 领取")
	}
	if !sched.Enqueue(context.Background(), "dev-b", testTask(2, 96)) {
		t.Fatal("设备 B 入队失败")
	}
	select {
	case <-bDone:
	case <-time.After(2 * time.Second):
		t.Fatal("设备 A 阻塞期间设备 B 未完成，跨设备并发失效")
	}
	close(release)
	sched.Close()
	waitTestWorkers(t, workers, 5*time.Second)
}

// TestSchedulerHeartbeatCoalesce 验证同类同来源合法心跳合并、且绝不误覆盖不同类型/不同来源/坏帧/跨指令。
func TestSchedulerHeartbeatCoalesce(t *testing.T) {
	var coalesced atomic.Int32
	sched := newDeviceScheduler(0, true, nil, nil, func() { coalesced.Add(1) })
	ctx := context.Background()

	for i := 1; i <= 5; i++ {
		if !sched.Enqueue(ctx, "dev-hb", testHeartbeatTask(i)) {
			t.Fatalf("第 %d 条心跳入队失败", i)
		}
	}
	if got := sched.ActiveDevices(); got != 1 {
		t.Errorf("活跃设备数 = %d，期望 1", got)
	}
	if got, want := sched.PendingBytes(), estimateTaskBytes(testTask(5, 128).data); got != want {
		t.Errorf("合并后占用 = %d，期望 %d", got, want)
	}
	if got := coalesced.Load(); got != 4 {
		t.Errorf("合并回调次数 = %d，期望 4", got)
	}

	// 关闭后再投递同类心跳必须被拒绝，不能覆盖待排空的队尾。
	sched.Close()
	if sched.Enqueue(ctx, "dev-hb", testHeartbeatTask(6)) {
		t.Fatal("Close 后不应允许心跳合并或入队")
	}

	box, task, ok := sched.Pop()
	if !ok {
		t.Fatal("合并后应仍有一条待处理心跳")
	}
	if seq := testTaskSeq(task); seq != 5 {
		t.Fatalf("合并结果序号 = %d，期望最新一条 5", seq)
	}
	sched.Done(box)
	if _, _, ok := sched.Pop(); ok {
		t.Fatal("队列已空时 Pop 不应返回报文")
	}

	// 扩展心跳不能被基础心跳或短扩展心跳覆盖，来源地址变化也不能合并，CRC 异常也不能合并。
	safe := newDeviceScheduler(0, true, nil, nil, nil)
	safe.Enqueue(ctx, "dev-safe", testExtendedHeartbeatTask(10, 128))
	safe.Enqueue(ctx, "dev-safe", testExtendedHeartbeatTask(100, 64)) // 短扩展心跳（<106B）不得覆盖完整扩展心跳
	safe.Enqueue(ctx, "dev-safe", testHeartbeatTask(11))              // 基础心跳不得覆盖扩展心跳
	otherAddr := testHeartbeatTask(12)
	otherAddr.remote = &net.UDPAddr{IP: net.IPv4(192, 0, 2, 10), Port: 9999}
	safe.Enqueue(ctx, "dev-safe", otherAddr) // 端口变化不得覆盖旧来源
	badCRC := testHeartbeatTask(13)
	badCRC.hdr.CRCMatch = false
	badCRC.coalesceCmd = coalesceCmdOf(badCRC.data, badCRC.hdr)
	safe.Enqueue(ctx, "dev-safe", badCRC) // CRC 异常不得合并
	safe.Close()

	var safeOrder []int
	for {
		b, tk, ok := safe.Pop()
		if !ok {
			break
		}
		safeOrder = append(safeOrder, testTaskSeq(tk))
		safe.Done(b)
	}
	if want := []int{10, 100, 11, 12, 13}; fmt.Sprint(safeOrder) != fmt.Sprint(want) {
		t.Fatalf("安全合并边界顺序 = %v，期望 %v（不应误合并）", safeOrder, want)
	}

	// 中间夹入 09C1 后，新心跳只能追加而不能跨过它合并。
	var other protocol.FrameHeader
	other.CmdHigh, other.CmdLow, other.CRCMatch, other.LenMatch = 0x09, 0xC1, true, true
	if cmd := coalesceCmdOf(nil, other); cmd != 0 {
		t.Fatalf("非心跳指令可合并标记 = %#x，期望 0", cmd)
	}
	crossing := newDeviceScheduler(0, true, nil, nil, nil)
	crossing.Enqueue(ctx, "dev-mix", testHeartbeatTask(1))
	mixed := testTask(2, 128)
	mixed.hasHeader = true
	mixed.hdr = other
	mixed.coalesceCmd = coalesceCmdOf(mixed.data, other)
	crossing.Enqueue(ctx, "dev-mix", mixed)
	crossing.Enqueue(ctx, "dev-mix", testHeartbeatTask(3))
	crossing.Enqueue(ctx, "dev-mix", testHeartbeatTask(4))
	crossing.Close()

	var order []int
	for {
		box, task, ok := crossing.Pop()
		if !ok {
			break
		}
		order = append(order, testTaskSeq(task))
		crossing.Done(box)
	}
	if want := []int{1, 2, 4}; fmt.Sprint(order) != fmt.Sprint(want) {
		t.Fatalf("跨指令合并顺序 = %v，期望 %v", order, want)
	}
}

// TestSchedulerHardCapNotExceededByLargerCoalesce 验证无论空队列超大包还是更大的心跳替换，pendingBytes 都绝不突破硬上限。
func TestSchedulerHardCapNotExceededByLargerCoalesce(t *testing.T) {
	small := testExtendedHeartbeatTask(1, 128)
	large := testExtendedHeartbeatTask(2, 512)
	oversized := testExtendedHeartbeatTask(3, 1024)
	// 硬上限刚好能装下 1 条 large（768B），也能装下 2 条 small（384B*2=768B），
	// 但不能同时装下 1 条 small + 1 条 large（1152B），也不能装下 oversized（1280B）。
	maxBytes := estimateTaskBytes(large.data)
	sched := newDeviceScheduler(maxBytes, true, nil, nil, nil)
	ctx := context.Background()

	// 1. 即使队列为空，单条超过 maxBytes 的任务也必须被拒绝，严守硬上限。
	if sched.Enqueue(ctx, "dev-huge", oversized) {
		t.Fatal("超过硬上限的单条任务即使在空队列也不应入队")
	}
	if got := sched.PendingBytes(); got != 0 {
		t.Fatalf("拒绝超大包后 pendingBytes = %d，期望 0", got)
	}

	// 2. 两台设备各入队 1 条 small，总占用 768B == maxBytes。
	if !sched.Enqueue(ctx, "dev-other", small) {
		t.Fatal("dev-other 入队失败")
	}
	if !sched.Enqueue(ctx, "dev-cap", small) {
		t.Fatal("dev-cap 首条小扩展心跳入队失败")
	}

	// 3. dev-cap 尝试用 large 替换队尾，差值 +384B 会突破 maxBytes，必须进入背压等待。
	done := make(chan bool, 1)
	go func() {
		done <- sched.Enqueue(ctx, "dev-cap", large)
	}()
	select {
	case ok := <-done:
		t.Fatalf("超预算大心跳立即返回 %v，期望触发背压阻塞而不突破硬上限", ok)
	case <-time.After(120 * time.Millisecond):
	}
	if got := sched.PendingBytes(); got > maxBytes {
		t.Fatalf("pendingBytes = %d 超过硬上限 %d", got, maxBytes)
	}

	// 4. 消费掉 dev-other 后腾出 384B，足够支付合并差额，dev-cap 唤醒并原地合并，总占用仍 == maxBytes。
	box, _, ok := sched.Pop()
	if !ok {
		t.Fatal("Pop 应取出 dev-other")
	}
	sched.Done(box)
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("腾出差额空间后 large 应合并成功")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("腾出差额空间后 large 仍阻塞")
	}
	if got := sched.PendingBytes(); got != maxBytes {
		t.Fatalf("合并后 pendingBytes = %d，期望 %d", got, maxBytes)
	}
	sched.Close()
}

// TestSchedulerIdleReclaim 验证全部报文处理完后设备与内存占用都被回收。
func TestSchedulerIdleReclaim(t *testing.T) {
	sched := newDeviceScheduler(0, false, nil, nil, nil)
	var processed atomic.Int32
	workers := startTestWorkers(sched, 4, func(_ *deviceBox, _ scheduledTask) {
		processed.Add(1)
	})

	keys := []string{"dev-1", "dev-2", "dev-3"}
	for _, key := range keys {
		for i := 0; i < 10; i++ {
			if !sched.Enqueue(context.Background(), key, testTask(i, 96)) {
				t.Fatalf("设备 %s 第 %d 条入队失败", key, i)
			}
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for processed.Load() < 30 {
		if time.Now().After(deadline) {
			t.Fatalf("仅处理 %d 条报文，排空超时", processed.Load())
		}
		time.Sleep(time.Millisecond)
	}
	sched.Close()
	waitTestWorkers(t, workers, 5*time.Second)

	if got := sched.ActiveDevices(); got != 0 {
		t.Errorf("空闲设备数 = %d，期望 0", got)
	}
	if got := sched.PendingBytes(); got != 0 {
		t.Errorf("残留待处理字节 = %d，期望 0", got)
	}
}

// TestSchedulerBackpressure 验证达到全局硬上限后 Enqueue 阻塞、腾出空间后继续且不丢包。
func TestSchedulerBackpressure(t *testing.T) {
	const (
		payloadLen = 256
		capacity   = 4
		key        = "dev-bp"
	)
	unitBytes := estimateTaskBytes(make([]byte, payloadLen))
	maxBytes := unitBytes * capacity
	var backpressure atomic.Int32
	sched := newDeviceScheduler(maxBytes, false, nil,
		func(pending, limit int64) {
			if limit != maxBytes {
				t.Errorf("背压回调上限 = %d，期望 %d", limit, maxBytes)
			}
			backpressure.Add(1)
		}, nil)
	ctx := context.Background()

	for i := 1; i <= capacity; i++ {
		if !sched.Enqueue(ctx, key, testTask(i, payloadLen)) {
			t.Fatalf("第 %d 条报文入队失败", i)
		}
	}
	if got := sched.PendingBytes(); got != maxBytes {
		t.Fatalf("占用 = %d，期望达到上限 %d", got, maxBytes)
	}
	if n := backpressure.Load(); n != 0 {
		t.Errorf("未超限时背压回调次数 = %d，期望 0", n)
	}

	enqueued := make(chan bool, 1)
	go func() { enqueued <- sched.Enqueue(ctx, key, testTask(5, payloadLen)) }()
	select {
	case ok := <-enqueued:
		t.Fatalf("预算耗尽时 Enqueue 立即返回 %v，期望阻塞等待", ok)
	case <-time.After(150 * time.Millisecond):
	}
	if n := backpressure.Load(); n != 1 {
		t.Errorf("背压回调次数 = %d，期望 1", n)
	}

	// 消费一条腾出空间，等待中的入队应被唤醒并成功。
	box, task, ok := sched.Pop()
	if !ok {
		t.Fatal("Pop 未取到待处理报文")
	}
	if seq := testTaskSeq(task); seq != 1 {
		t.Fatalf("首个被消费报文序号 = %d，期望 1", seq)
	}
	select {
	case ok := <-enqueued:
		if !ok {
			t.Fatal("腾出空间后 Enqueue 仍失败，报文被丢弃")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("腾出空间后 Enqueue 仍阻塞")
	}

	var mu sync.Mutex
	processed := []int{testTaskSeq(task)}
	workers := startTestWorkers(sched, 2, func(_ *deviceBox, task scheduledTask) {
		mu.Lock()
		processed = append(processed, testTaskSeq(task))
		mu.Unlock()
	})
	sched.Done(box)
	sched.Close()
	waitTestWorkers(t, workers, 5*time.Second)

	mu.Lock()
	defer mu.Unlock()
	if want := []int{1, 2, 3, 4, 5}; fmt.Sprint(processed) != fmt.Sprint(want) {
		t.Fatalf("背压前后处理顺序 = %v，期望 %v", processed, want)
	}
}

// TestSchedulerEnqueueStopOnContextCancel 验证无论预算是否充足，已取消的 ctx 均返回 false。
func TestSchedulerEnqueueStopOnContextCancel(t *testing.T) {
	unitBytes := estimateTaskBytes(make([]byte, 256))
	sched := newDeviceScheduler(unitBytes, false, nil, nil, nil)

	// 预算充足时，已取消的 ctx 也必须拒绝入队。
	alreadyCanceled, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	if sched.Enqueue(alreadyCanceled, "dev-ctx", testTask(0, 256)) {
		t.Fatal("预算充足时已取消的 ctx 也不应入队")
	}

	ctx := context.Background()
	if !sched.Enqueue(ctx, "dev-ctx", testTask(1, 256)) {
		t.Fatal("首条报文入队失败")
	}

	cancelCtx, cancel := context.WithCancel(context.Background())
	done := make(chan bool, 1)
	go func() { done <- sched.Enqueue(cancelCtx, "dev-ctx", testTask(2, 256)) }()
	select {
	case ok := <-done:
		t.Fatalf("预算耗尽时 Enqueue 立即返回 %v，期望阻塞等待", ok)
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("ctx 取消后 Enqueue 应返回 false")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ctx 取消后 Enqueue 未退出")
	}
	sched.Close()
}

// TestSchedulerCloseDrains 验证关闭后已入队报文 100% 处理完，worker 随后才全部退出。
func TestSchedulerCloseDrains(t *testing.T) {
	const (
		devices   = 8
		perDevice = 25
	)
	sched := newDeviceScheduler(1<<20, false, nil, nil, nil)
	ctx := context.Background()
	for d := 0; d < devices; d++ {
		key := fmt.Sprintf("dev-%d", d)
		for i := 0; i < perDevice; i++ {
			if !sched.Enqueue(ctx, key, testTask(i, 96)) {
				t.Fatalf("设备 %s 第 %d 条入队失败", key, i)
			}
		}
	}
	sched.Close()
	if sched.Enqueue(ctx, "dev-0", testTask(perDevice, 96)) {
		t.Fatal("关闭后不应再接受新报文")
	}

	var (
		mu      sync.Mutex
		seqs    = make(map[string][]int, devices)
		totalIn atomic.Int32
	)
	workers := startTestWorkers(sched, 6, func(box *deviceBox, task scheduledTask) {
		mu.Lock()
		seqs[box.key] = append(seqs[box.key], testTaskSeq(task))
		mu.Unlock()
		totalIn.Add(1)
	})
	waitTestWorkers(t, workers, 5*time.Second)

	if got := totalIn.Load(); got != devices*perDevice {
		t.Fatalf("关闭后处理条数 = %d，期望 %d", got, devices*perDevice)
	}
	mu.Lock()
	defer mu.Unlock()
	for d := 0; d < devices; d++ {
		key := fmt.Sprintf("dev-%d", d)
		got := seqs[key]
		if len(got) != perDevice {
			t.Fatalf("设备 %s 处理条数 = %d，期望 %d", key, len(got), perDevice)
		}
		for i, seq := range got {
			if seq != i {
				t.Fatalf("设备 %s 第 %d 条序号 = %d，排空顺序被破坏", key, i, seq)
			}
		}
	}
	if sched.ActiveDevices() != 0 || sched.PendingBytes() != 0 {
		t.Fatalf("排空后仍残留设备 %d 与字节 %d", sched.ActiveDevices(), sched.PendingBytes())
	}
}
