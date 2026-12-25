// 本文件实现按设备串行、跨设备并发的 UDP 报文调度器：同设备严格 FIFO 且绝不同时在途，
// 队尾同类合法心跳可原地合并，全局内存预算不足时对入队方施加背压，关停时保证已入队报文排空。
package udp

import (
	"context"
	"net"
	"sync"
	"time"

	"gateway-szld/internal/redisyun/protocol"
)

const (
	// defaultSchedulerMaxBytes 是未指定全局内存预算时的默认值，128 MiB。
	defaultSchedulerMaxBytes int64 = 128 << 20
	// softWatermarkPercent 是软水位占硬上限的百分比，用于提前告警。
	softWatermarkPercent int64 = 60
	// taskOverheadBytes 是单条任务结构体、地址与队列槽位的固定估算开销，避免大量小包突破内存预算。
	taskOverheadBytes int64 = 256
	// heartbeatBasicCoalesceCmd 是基础心跳（无 0x09 扩展域）的合并标识。
	heartbeatBasicCoalesceCmd uint16 = 0x0902
	// heartbeatExtendedCoalesceCmd 是扩展心跳（带 0x09 扩展域）的合并标识，避免与基础心跳互相覆盖。
	heartbeatExtendedCoalesceCmd uint16 = 0x0903
)

// coalesceCmdOf 返回帧头对应的可合并心跳类别；仅 CRC 与声明长度均正常的 0902 心跳允许合并，
// 且基础心跳与完整扩展心跳（>= ExtendedHeartbeatMinLen）区分标识，避免短包或基础心跳覆盖完整扩展心跳。
func coalesceCmdOf(data []byte, hdr protocol.FrameHeader) uint16 {
	if hdr.CmdHigh != 0x09 || hdr.CmdLow != 0x02 {
		return 0
	}
	if !hdr.CRCMatch || !hdr.LenMatch {
		return 0
	}
	if protocol.HasExtendedHeartbeat(data, hdr) {
		if len(data) < protocol.ExtendedHeartbeatMinLen {
			return 0
		}
		return heartbeatExtendedCoalesceCmd
	}
	return heartbeatBasicCoalesceCmd
}

// udpAddrEqual 判断两个 UDP 来源地址是否相同（IP、Port、Zone 一致），避免合并后旧来源收不到 ACK。
func udpAddrEqual(a, b *net.UDPAddr) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.Port == b.Port && a.Zone == b.Zone && a.IP.Equal(b.IP)
}

// scheduledTask 是调度队列中的单帧报文及其处理上下文。
type scheduledTask struct {
	data       []byte               // 报文副本，与收包缓冲区解耦。
	remote     *net.UDPAddr         // 回包目标地址。
	traceID    string               // 全链路追踪 ID。
	receivedAt time.Time            // socket 收到该报文的时刻，用于统计排队与端到端耗时。
	hasHeader  bool                 // 是否成功解析出帧头。
	hdr        protocol.FrameHeader // 解析后的帧头，hasHeader 为 false 时无效。
	headerErr  error                // 设备帧头解析失败时的错误，避免 worker 重复解析。
	// coalesceCmd 非 0 表示允许与队尾同类同来源的心跳合并；基础心跳为 0x0902，扩展心跳为 0x0903，其余为 0。
	coalesceCmd uint16
}

// estimateTaskBytes 估算单条任务占用的内存（报文载荷 + 结构体/地址/队列槽位固定开销）。
func estimateTaskBytes(data []byte) int64 {
	return int64(len(data)) + taskOverheadBytes
}

// deviceBox 保存一台设备的待处理队列，同一设备任意时刻最多被一个 worker 持有。
type deviceBox struct {
	key       string          // 设备标识（机号或来源地址）。
	queue     []scheduledTask // 待处理报文，队首优先。
	scheduled bool            // 是否已在 ready 队列中排队等待处理。
}

// deviceScheduler 按设备串行调度报文，并为全局待处理字节数设置硬上限。
type deviceScheduler struct {
	mu            sync.Mutex            // 保护下列全部字段。
	boxes         map[string]*deviceBox // 已注册设备，仅含未处理完报文的设备。
	ready         []*deviceBox          // 等待 worker 领取的设备队列。
	pendingBytes  int64                 // 已入队但未被 pop 的估算字节数。
	maxBytes      int64                 // 全局内存硬上限，达到后 Enqueue 阻塞。
	softWatermark int64                 // 软水位，超过时回调告警。

	coalesceHeartbeat bool                               // 是否允许合并队尾心跳报文。
	preserveLocations bool                               // 定位开启后禁止不同坐标互相覆盖。
	onSoftWatermark   func(pendingBytes, maxBytes int64) // 越过软水位时的回调，在锁外执行。
	onBackpressure    func(pendingBytes, maxBytes int64) // 触发背压等待前的回调，在锁外执行。
	onCoalesced       func()                             // 成功合并一条心跳后的回调，在锁外执行。

	closed    bool       // 已调用 Close，Enqueue 不再接受新报文。
	cond      *sync.Cond // 唤醒等待 ready 的 worker。
	spaceCond *sync.Cond // 唤醒等待内存预算释放的 Enqueue。
}

// newDeviceScheduler 创建调度器。maxBytes <= 0 时使用默认 128 MiB，软水位取硬上限的 60%。
func newDeviceScheduler(
	maxBytes int64,
	coalesceHeartbeat bool,
	onSoftWatermark func(pendingBytes, maxBytes int64),
	onBackpressure func(pendingBytes, maxBytes int64),
	onCoalesced func(),
) *deviceScheduler {
	if maxBytes <= 0 {
		maxBytes = defaultSchedulerMaxBytes
	}
	s := &deviceScheduler{
		boxes:             make(map[string]*deviceBox),
		maxBytes:          maxBytes,
		softWatermark:     maxBytes * softWatermarkPercent / 100,
		coalesceHeartbeat: coalesceHeartbeat,
		onSoftWatermark:   onSoftWatermark,
		onBackpressure:    onBackpressure,
		onCoalesced:       onCoalesced,
	}
	s.cond = sync.NewCond(&s.mu)
	s.spaceCond = sync.NewCond(&s.mu)
	return s
}

// tryCoalesceLocked 在持有 mu 的前提下尝试与队尾同类同来源心跳合并。
// 若合并会导致总估算字节数突破 maxBytes，则放弃原地合并，交由外层走背压等待。
func (s *deviceScheduler) tryCoalesceLocked(key string, task scheduledTask, taskBytes int64) bool {
	if !s.coalesceHeartbeat || task.coalesceCmd == 0 {
		return false
	}
	box, ok := s.boxes[key]
	if !ok || len(box.queue) == 0 {
		return false
	}
	last := &box.queue[len(box.queue)-1]
	if last.coalesceCmd != task.coalesceCmd || !udpAddrEqual(last.remote, task.remote) {
		return false
	}
	if s.preserveLocations && task.coalesceCmd == heartbeatExtendedCoalesceCmd && !protocol.SameHeartbeatCoordinates(last.data, task.data) {
		return false
	}
	delta := taskBytes - estimateTaskBytes(last.data)
	if delta > 0 && s.pendingBytes+delta > s.maxBytes {
		return false
	}
	*last = task
	s.pendingBytes += delta
	if delta < 0 {
		// 合并后占用变小，广播唤醒所有等待中的入队方。
		s.spaceCond.Broadcast()
	}
	return true
}

// Enqueue 将报文追加到对应设备队列尾部，成功入队返回 true。
// 若队尾是同类同来源合法心跳且合并后不突破预算，则原地替换并立即返回；
// 全局预算不足时阻塞等待消费腾出空间，ctx 取消或调度器已关闭时返回 false。
func (s *deviceScheduler) Enqueue(ctx context.Context, key string, task scheduledTask) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return false
	}
	taskBytes := estimateTaskBytes(task.data)

	// 单条任务本身超过全局硬上限时直接拒绝，确保 pendingBytes 绝不突破 maxBytes 且不会永久死锁。
	if taskBytes > s.maxBytes {
		return false
	}

	s.mu.Lock()
	if s.closed || ctx.Err() != nil {
		s.mu.Unlock()
		return false
	}

	// 合并只针对队尾同类同来源合法心跳：中间夹入其他指令时队尾不再匹配，自然不会跨越合并。
	if s.tryCoalesceLocked(key, task, taskBytes) {
		s.mu.Unlock()
		if s.onCoalesced != nil {
			s.onCoalesced()
		}
		return true
	}

	// 全局预算不足时先告警再阻塞，严格守住 pendingBytes <= maxBytes。
	if s.pendingBytes+taskBytes > s.maxBytes && !s.closed {
		pending, maxBytes := s.pendingBytes, s.maxBytes
		s.mu.Unlock()
		if s.onBackpressure != nil {
			s.onBackpressure(pending, maxBytes)
		}
		s.mu.Lock()
		// 重新确认预算：唤醒后若合并差额已足够也可立即合并，不必等待整条任务空间。
		for s.pendingBytes+taskBytes > s.maxBytes && !s.closed {
			if ctx.Err() != nil {
				s.mu.Unlock()
				return false
			}
			if s.tryCoalesceLocked(key, task, taskBytes) {
				s.mu.Unlock()
				if s.onCoalesced != nil {
					s.onCoalesced()
				}
				return true
			}
			s.waitSpace(ctx)
		}
	}
	if s.closed || ctx.Err() != nil {
		s.mu.Unlock()
		return false
	}

	// 预算满足后再尝试一次队尾合并。
	if s.tryCoalesceLocked(key, task, taskBytes) {
		s.mu.Unlock()
		if s.onCoalesced != nil {
			s.onCoalesced()
		}
		return true
	}

	box, ok := s.boxes[key]
	if !ok {
		box = &deviceBox{key: key}
		s.boxes[key] = box
	}
	box.queue = append(box.queue, task)
	s.pendingBytes += taskBytes

	softHit := s.pendingBytes >= s.softWatermark
	pending, maxBytes := s.pendingBytes, s.maxBytes

	// 同一设备只允许一个在途槽位，保证严格 FIFO 且不同时处理。
	if !box.scheduled {
		box.scheduled = true
		s.ready = append(s.ready, box)
		s.cond.Signal()
	}
	s.mu.Unlock()

	// 观测回调放在锁外，避免调用方回调再次进入调度器时自锁。
	if softHit && s.onSoftWatermark != nil {
		s.onSoftWatermark(pending, maxBytes)
	}
	return true
}

// waitSpace 在持有 mu 的前提下等待预算释放；ctx 取消通过一次广播唤醒等待者重新检查。
func (s *deviceScheduler) waitSpace(ctx context.Context) {
	// 回调只做唤醒，不改状态，因此不会与等待者争抢语义；注册时持有的 mu 保证唤醒不会丢失。
	stop := context.AfterFunc(ctx, func() {
		s.mu.Lock()
		s.spaceCond.Broadcast()
		s.mu.Unlock()
	})
	defer stop()
	s.spaceCond.Wait()
}

// Pop 取出一台设备队首的报文，返回的设备必须在处理完成后交回 Done。
// 仅在已关闭且没有任何设备残留报文时才返回 false。
func (s *deviceScheduler) Pop() (*deviceBox, scheduledTask, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		for len(s.ready) == 0 {
			// 只剩在途设备时继续等待：最后一个 Done 会把残留报文放回 ready。
			if s.closed && len(s.boxes) == 0 {
				return nil, scheduledTask{}, false
			}
			s.cond.Wait()
		}
		box := s.ready[0]
		// 清空已弹出的槽位，避免 ready 底层数组滞留设备引用。
		s.ready[0] = nil
		s.ready = s.ready[1:]
		if len(box.queue) == 0 {
			// 空设备不应出现在 ready 中，兜底清理后继续取下一个。
			box.scheduled = false
			if s.boxes[box.key] == box {
				delete(s.boxes, box.key)
			}
			continue
		}
		task := box.queue[0]
		box.queue[0] = scheduledTask{}
		box.queue = box.queue[1:]
		s.pendingBytes -= estimateTaskBytes(task.data)
		if s.pendingBytes < 0 {
			s.pendingBytes = 0
		}
		s.spaceCond.Broadcast()
		return box, task, true
	}
}

// Done 归还处理完的设备：仍有残留报文时重新排队，否则立即释放该设备并唤醒等待者。
func (s *deviceScheduler) Done(box *deviceBox) {
	if box == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.boxes[box.key] != box {
		// 已被回收的设备盒（例如重复 Done）不再参与调度。
		return
	}
	if len(box.queue) > 0 {
		box.scheduled = true
		s.ready = append(s.ready, box)
		s.cond.Signal()
		return
	}
	box.scheduled = false
	delete(s.boxes, box.key)
	if s.closed && len(s.boxes) == 0 {
		// 关停后最后一个设备也排空了，唤醒全部 worker 退出。
		s.cond.Broadcast()
	}
}

// Close 停止接收新报文并唤醒全部等待者，已入队报文仍会被 Pop 排空。
func (s *deviceScheduler) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	s.cond.Broadcast()
	s.spaceCond.Broadcast()
}

// PendingBytes 返回已入队未处理的估算字节数。
func (s *deviceScheduler) PendingBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pendingBytes
}

// ActiveDevices 返回仍有报文待处理的设备数量。
func (s *deviceScheduler) ActiveDevices() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.boxes)
}
