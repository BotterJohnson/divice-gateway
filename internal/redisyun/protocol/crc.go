// 本文件转发共享包 deviceproto 的 CRC-16 校验实现，保持 redisyun/protocol 对外 API 不变。
package protocol

import "gateway-szld/internal/deviceproto"

// CRC16 计算 data 的 CRC-16 校验值，初值 0xA1EC、多项式 0x1021、无反转、无最终异或。
func CRC16(data []byte) uint16 {
	return deviceproto.CRC16(data)
}

// CRC16Bytes 返回 CRC16 的大端序两字节表示。
func CRC16Bytes(data []byte) [2]byte {
	return deviceproto.CRC16Bytes(data)
}

// CRC16Hex 返回四位大写十六进制校验值，不足四位左侧补零，例如 "03F2"。
func CRC16Hex(data []byte) string {
	return deviceproto.CRC16Hex(data)
}

// AppendCRC16 在 frame 末尾追加两字节大端 CRC16 并返回结果；容量足够时复用原底层数组。
func AppendCRC16(frame []byte) []byte {
	return deviceproto.AppendCRC16(frame)
}
