// 本文件维护 redisyun 的轻量原子运行指标，用于压测与线上观测。
package metrics

import "sync/atomic"

// Metrics 记录收包、协议校验、Redis 与回调队列的关键计数器。
type Metrics struct {
	PacketsReceived        atomic.Uint64 // 主监听收到的非空 UDP 数据报，包含非设备报文。
	PacketsDroppedFull     atomic.Uint64 // 历史兼容指标：原固定分片满时丢弃计数；现采用弹性小纸箱队列，常态应为 0。
	PacketsCoalesced       atomic.Uint64 // 同设备队尾同类状态报文（如 0902 心跳）合并省去的次数。
	BackpressureWaits      atomic.Uint64 // 全局内存缓冲达到硬上限时，收包侧触发背压等待的次数。
	SoftWatermarkHits      atomic.Uint64 // 全局内存缓冲超过软水位（60%）的告警次数。
	RepliesSent            atomic.Uint64 // 写入主 UDP socket 的应答数，包含回显。设备实收需在客户端统计。
	ReplySendErrors        atomic.Uint64 // 写入 UDP socket 失败的次数，含设备应答和中转指令。
	UnknownPackets         atomic.Uint64 // 业务入口认定为非设备帧的报文数。
	UnknownEchoed          atomic.Uint64 // 业务层生成 Received: 回显的次数，发送结果由 UDP 层统计。
	CRCMismatches          atomic.Uint64 // 帧头可解析但 CRC16 不匹配的报文数，供观测。
	LenMismatches          atomic.Uint64 // 实际帧长与长度字段推导结果不匹配的报文数，供观测。
	RelayForwarded         atomic.Uint64 // 校验通过并成功写入主 socket 的中转指令数。
	RelayRejected          atomic.Uint64 // 未通过来源、格式、密钥或目标校验的中转请求数。
	RedisErrors            atomic.Uint64 // 业务读写 Redis 返回错误的次数。
	RedisCircuitMainOpen   atomic.Uint64 // 主业务库（DB 0）触发熔断的次数。
	RedisCircuitDeviceOpen atomic.Uint64 // 设备状态库（DB 12）触发熔断的次数。
	DeviceStatusMisses     atomic.Uint64 // 状态键缺失次数，Redis 查询错误另计。
	CallbackEnqueued       atomic.Uint64 // 成功进入任一回调队列的任务数，包含关停时跳过的积压任务。
	CallbackSucceeded      atomic.Uint64 // 获取到最终 HTTP 状态码且小于 400 的回调数。
	CallbackFailed         atomic.Uint64 // 构造、发送请求失败或 HTTP 状态码至少为 400 的回调数。
	CallbackDroppedCrit    atomic.Uint64 // 固定或动态高优队列已满时拒绝的任务数。
	CallbackDroppedBeat    atomic.Uint64 // 三条心跳队列已满时拒绝的任务总数。
	CallbackDroppedQuota   atomic.Uint64 // 动态目标占用的待处理配额用尽时的拒绝数。

	CallbackDurableSaved         atomic.Uint64 // 成功写入 DB0 待投队列的交易回调数。
	CallbackDurableDuplicates    atomic.Uint64 // 事件 ID 已排队或已投递而跳过重复写入的次数。
	CallbackDurablePersistFailed atomic.Uint64 // 待投记录写入失败、回落到内存队列或依赖开机监控兜底的次数。
	CallbackDurableSucceeded     atomic.Uint64 // 待投记录完成 HTTP 投递并从队列移除的次数。
	CallbackDurableRetried       atomic.Uint64 // 待投记录投递失败后安排重试的次数。
	CallbackDurableDead          atomic.Uint64 // 超过最大尝试次数而转入死信队列的次数。
	CallbackDurableSkipped       atomic.Uint64 // 按回调改写规则跳过目标的待投记录数，已从队列移除。
}

// Snapshot 是指标的只读快照。
// 字段对应 Metrics 的累积计数，统计口径相同。
type Snapshot struct {
	PacketsReceived        uint64
	PacketsDroppedFull     uint64
	PacketsCoalesced       uint64
	BackpressureWaits      uint64
	SoftWatermarkHits      uint64
	RepliesSent            uint64
	ReplySendErrors        uint64
	UnknownPackets         uint64
	UnknownEchoed          uint64
	CRCMismatches          uint64
	LenMismatches          uint64
	RelayForwarded         uint64
	RelayRejected          uint64
	RedisErrors            uint64
	RedisCircuitMainOpen   uint64
	RedisCircuitDeviceOpen uint64
	DeviceStatusMisses     uint64
	CallbackEnqueued       uint64
	CallbackSucceeded      uint64
	CallbackFailed         uint64
	CallbackDroppedCrit    uint64
	CallbackDroppedBeat    uint64
	CallbackDroppedQuota   uint64

	CallbackDurableSaved         uint64
	CallbackDurableDuplicates    uint64
	CallbackDurablePersistFailed uint64
	CallbackDurableSucceeded     uint64
	CallbackDurableRetried       uint64
	CallbackDurableDead          uint64
	CallbackDurableSkipped       uint64
}

// Snapshot 返回当前所有指标的一致性读值。
// 指标逐项原子读取，服务运行期间，各字段可能来自相邻时刻。
func (m *Metrics) Snapshot() Snapshot {
	return Snapshot{
		PacketsReceived:        m.PacketsReceived.Load(),
		PacketsDroppedFull:     m.PacketsDroppedFull.Load(),
		PacketsCoalesced:       m.PacketsCoalesced.Load(),
		BackpressureWaits:      m.BackpressureWaits.Load(),
		SoftWatermarkHits:      m.SoftWatermarkHits.Load(),
		RepliesSent:            m.RepliesSent.Load(),
		ReplySendErrors:        m.ReplySendErrors.Load(),
		UnknownPackets:         m.UnknownPackets.Load(),
		UnknownEchoed:          m.UnknownEchoed.Load(),
		CRCMismatches:          m.CRCMismatches.Load(),
		LenMismatches:          m.LenMismatches.Load(),
		RelayForwarded:         m.RelayForwarded.Load(),
		RelayRejected:          m.RelayRejected.Load(),
		RedisErrors:            m.RedisErrors.Load(),
		RedisCircuitMainOpen:   m.RedisCircuitMainOpen.Load(),
		RedisCircuitDeviceOpen: m.RedisCircuitDeviceOpen.Load(),
		DeviceStatusMisses:     m.DeviceStatusMisses.Load(),
		CallbackEnqueued:       m.CallbackEnqueued.Load(),
		CallbackSucceeded:      m.CallbackSucceeded.Load(),
		CallbackFailed:         m.CallbackFailed.Load(),
		CallbackDroppedCrit:    m.CallbackDroppedCrit.Load(),
		CallbackDroppedBeat:    m.CallbackDroppedBeat.Load(),
		CallbackDroppedQuota:   m.CallbackDroppedQuota.Load(),

		CallbackDurableSaved:         m.CallbackDurableSaved.Load(),
		CallbackDurableDuplicates:    m.CallbackDurableDuplicates.Load(),
		CallbackDurablePersistFailed: m.CallbackDurablePersistFailed.Load(),
		CallbackDurableSucceeded:     m.CallbackDurableSucceeded.Load(),
		CallbackDurableRetried:       m.CallbackDurableRetried.Load(),
		CallbackDurableDead:          m.CallbackDurableDead.Load(),
		CallbackDurableSkipped:       m.CallbackDurableSkipped.Load(),
	}
}
