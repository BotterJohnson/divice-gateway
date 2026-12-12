// 本文件实现设备协议共享的 CRC-16 校验（初值 0xA1EC、多项式 0x1021、MSB-first、无反转、无异或），
// 结果与 PHP 端 gfun::getcrc16 / CommonFun::getcrc16 逐 bit 一致，供 redisyun 与 swooleyun 共用。
package deviceproto

import "fmt"

const (
	// crc16Init 为寄存器初值，沿用 PHP 端的 0xA1EC。
	crc16Init uint16 = 0xA1EC
	// crc16Polynomial 为 CCITT 风格生成多项式，MSB-first 且不做输入输出反转。
	crc16Polynomial uint16 = 0x1021
)

// crc16Table 是 256 项预计算表，按零初值寄存器逐 bit 推导，供 MSB-first 查表使用。
var crc16Table = func() [256]uint16 {
	var table [256]uint16
	for i := range table {
		crc := uint16(i) << 8
		for bit := 0; bit < 8; bit++ {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ crc16Polynomial
			} else {
				crc <<= 1
			}
		}
		table[i] = crc
	}
	return table
}()

// CRC16 计算 data 的 CRC-16 校验值，初值 0xA1EC、多项式 0x1021、无反转、无最终异或。
func CRC16(data []byte) uint16 {
	crc := crc16Init
	for _, b := range data {
		crc = crc<<8 ^ crc16Table[byte(crc>>8)^b]
	}
	return crc
}

// CRC16Bytes 返回 CRC16 的大端序两字节表示。
func CRC16Bytes(data []byte) [2]byte {
	sum := CRC16(data)
	return [2]byte{byte(sum >> 8), byte(sum)}
}

// CRC16Hex 返回四位大写十六进制校验值，不足四位左侧补零，例如 "03F2"。
func CRC16Hex(data []byte) string {
	return fmt.Sprintf("%04X", CRC16(data))
}

// AppendCRC16 在 frame 末尾追加两字节大端 CRC16 并返回结果；容量足够时复用原底层数组。
func AppendCRC16(frame []byte) []byte {
	sum := CRC16(frame)
	return append(frame, byte(sum>>8), byte(sum))
}
