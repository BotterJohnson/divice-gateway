package protocol

import "bytes"

// SameHeartbeatCoordinates 只在调度器合并完整心跳前比较两段原始字段，避免提前覆盖变更。
// 三种扩展心跳的坐标使用相同偏移，文本格式不同则保留两帧，由处理器按整数微度去重。
func SameHeartbeatCoordinates(a, b []byte) bool {
	const start, end = heartbeatDataStart + 12, heartbeatDataStart + 40
	return len(a) >= end && len(b) >= end && bytes.Equal(a[start:end], b[start:end])
}

// CompleteAmap 检查 09C8 的状态和两段坐标都在正文内，避免把 CRC 当成坐标的一部分。
func CompleteAmap(data []byte, h FrameHeader) bool {
	return len(data) >= h.AddrLen+payloadBase+1+14+14+crcLen
}
