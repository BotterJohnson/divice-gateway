// 本文件实现 swooleyun 下行控制指令的二进制组帧与校验。
// COMPAT: 对应 PHP ShouhuojiCtl.php 中的 09C0/09C1/09C2/09C3/09C6/09C8/09CA 指令编码，
// 统一使用共享包 deviceproto.CRC16，避免 PHP CommonFun::getcrc16 的奇数长度截断缺陷。
package protocol

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"gateway-szld/internal/deviceproto"
)

var (
	// ErrInvalidMacNo 表示设备机号为空或包含非法十六进制字符。
	ErrInvalidMacNo = errors.New("invalid macno")
	// ErrInvalidHexPayload 表示指令参数不是合法的偶数位十六进制字符串。
	ErrInvalidHexPayload = errors.New("invalid hex payload")
)

// framePrefix 为 3AA3 设备协议下行固定帧头（魔数 3AA3 + 4 字节保留/地址类型 00000006）。
var framePrefix = [6]byte{0x3A, 0xA3, 0x00, 0x00, 0x00, 0x06}

// NormalizeMacNo 将设备机号规范化为 16 位大写十六进制（左侧补零、超过取末 16 位），并解码为 8 字节。
// COMPAT: 对齐 PHP substr("0000000000000000" . $macno, -16) 的截断补零语义。
func NormalizeMacNo(macno string) ([8]byte, error) {
	var out [8]byte
	macno = strings.TrimSpace(macno)
	if macno == "" {
		return out, ErrInvalidMacNo
	}
	if len(macno) > 16 {
		macno = macno[len(macno)-16:]
	}
	padded := strings.Repeat("0", 16-len(macno)) + macno
	b, err := hex.DecodeString(padded)
	if err != nil || len(b) != 8 {
		return out, fmt.Errorf("%w: %q", ErrInvalidMacNo, macno)
	}
	copy(out[:], b)
	return out, nil
}

// buildFrame 拼装完整下行帧：6B 帧头 + 8B 机号 + 2B 长度(含 2B 指令字) + 2B 指令字 + payload + 2B CRC16。
func buildFrame(macno string, cmd uint16, payload []byte) ([]byte, error) {
	macBytes, err := NormalizeMacNo(macno)
	if err != nil {
		return nil, err
	}
	bodyLen := len(payload) + 2
	if bodyLen > 0xFFFF {
		return nil, fmt.Errorf("payload too large: %d", len(payload))
	}

	frame := make([]byte, 0, 6+8+2+bodyLen+2)
	frame = append(frame, framePrefix[:]...)
	frame = append(frame, macBytes[:]...)
	frame = binary.BigEndian.AppendUint16(frame, uint16(bodyLen))
	frame = binary.BigEndian.AppendUint16(frame, cmd)
	frame = append(frame, payload...)
	return deviceproto.AppendCRC16(frame), nil
}

// BuildStartFrame 构造设备开启指令（0x09C0 子命令 0x01）。
// COMPAT: 对应 PHP ShouhuojiCtl.php:135-137，pipe 固定为 1，duration 取低 3 字节（uint24）。
func BuildStartFrame(macno string, sysnum uint32, money uint32, startType string, duration uint32) ([]byte, error) {
	typeHex := strings.TrimSpace(startType)
	if len(typeHex) == 1 {
		typeHex = "0" + typeHex
	}
	typeBytes, err := hex.DecodeString(typeHex)
	if err != nil || len(typeBytes) != 1 {
		return nil, fmt.Errorf("%w: type=%q", ErrInvalidHexPayload, startType)
	}

	var payload [18]byte
	payload[0] = 0x01 // 子命令：开始
	binary.BigEndian.PutUint32(payload[1:5], sysnum)
	payload[5] = 0x09                            // 固定字段
	binary.BigEndian.PutUint32(payload[6:10], 1) // pipe 固定为 1
	binary.BigEndian.PutUint32(payload[10:14], money)
	payload[14] = typeBytes[0]
	// duration 按 3 字节大端写入（对应 PHP substr("0000000" . dechex($time), -6)）
	payload[15] = byte(duration >> 16)
	payload[16] = byte(duration >> 8)
	payload[17] = byte(duration)

	return buildFrame(macno, 0x09C0, payload[:])
}

// BuildStopFrame 构造设备停止指令（0x09C1 子命令 0x01，尾字节 0xA2）。
// COMPAT: 对应 PHP ShouhuojiCtl.php:82-83。
func BuildStopFrame(macno string, sysnum uint32) ([]byte, error) {
	var payload [6]byte
	payload[0] = 0x01
	binary.BigEndian.PutUint32(payload[1:5], sysnum)
	payload[5] = 0xA2
	return buildFrame(macno, 0x09C1, payload[:])
}

// ModeParams 表示 0x09C6 模式设置指令的 8 字节数据域参数。
type ModeParams struct {
	Mode      uint8
	MaxRate   uint8
	MinRate   uint8
	StartRate uint8
	Time      uint8
	Key       uint8
	Value1    uint8
	Value2    uint8
}

// BuildModeFrame 构造设备模式指令（0x09C6），供 mode 与 modeSet 接口共用。
// COMPAT: 对应 PHP ShouhuojiCtl.php:207-212 与 324-329，字段顺序固定为 mode/max_rate/min_rate/start_rate/time/key/value1/value2。
func BuildModeFrame(macno string, p ModeParams) ([]byte, error) {
	payload := [8]byte{
		p.Mode,
		p.MaxRate,
		p.MinRate,
		p.StartRate,
		p.Time,
		p.Key,
		p.Value1,
		p.Value2,
	}
	return buildFrame(macno, 0x09C6, payload[:])
}

// BuildPrescriptionFrame 构造处方频率表下发指令（0x09CA）。
// COMPAT: 对应 PHP ShouhuojiCtl.php:267-271。
func BuildPrescriptionFrame(macno string, prescriptionHex string) ([]byte, error) {
	clean := strings.TrimSpace(prescriptionHex)
	if clean == "" || len(clean)%2 != 0 {
		return nil, fmt.Errorf("%w: prescription_data", ErrInvalidHexPayload)
	}
	payload, err := hex.DecodeString(clean)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidHexPayload, err)
	}
	return buildFrame(macno, 0x09CA, payload)
}

// BuildAmapFrame 构造高德定位查询指令（0x09C8，数据域固定为 0x00）。
// COMPAT: 对应 PHP ShouhuojiCtl.php:373-377。
func BuildAmapFrame(macno string) ([]byte, error) {
	return buildFrame(macno, 0x09C8, []byte{0x00})
}

// BuildCheckUpgradeFrame 构造升级查询指令（0x09C2，数据域为 0x01 + version + dev_type）。
// COMPAT: 对应 PHP ShouhuojiCtl.php:462-468，version 与 dev_type 为十六进制字符串直接拼接。
func BuildCheckUpgradeFrame(macno, versionHex, devTypeHex string) ([]byte, error) {
	combined := "01" + strings.TrimSpace(versionHex) + strings.TrimSpace(devTypeHex)
	if len(combined)%2 != 0 {
		return nil, fmt.Errorf("%w: check_upgrade payload=%q", ErrInvalidHexPayload, combined)
	}
	payload, err := hex.DecodeString(combined)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidHexPayload, err)
	}
	return buildFrame(macno, 0x09C2, payload)
}

// BuildUpgradeChunkFrame 构造 OTA 固件分块下发指令（0x09C3）。
// chunk 不足 512 字节时右侧以 0xFF 补齐，随后附加 2 字节块内 CRC16，再计算整帧 CRC16。
// COMPAT: 对应 PHP ShouhuojiCtl.php:567、608-614。
func BuildUpgradeChunkFrame(macno string, flag uint8, versionHex string, offset uint32, chunk []byte) ([]byte, error) {
	if len(chunk) > 512 {
		return nil, fmt.Errorf("upgrade chunk too large: %d", len(chunk))
	}
	ver := strings.TrimSpace(versionHex)
	if len(ver) > 4 {
		ver = ver[len(ver)-4:]
	}
	ver = strings.Repeat("0", 4-len(ver)) + ver
	verBytes, err := hex.DecodeString(ver)
	if err != nil || len(verBytes) != 2 {
		return nil, fmt.Errorf("%w: version=%q", ErrInvalidHexPayload, versionHex)
	}

	var padded [512]byte
	for i := range padded {
		padded[i] = 0xFF
	}
	copy(padded[:], chunk)
	chunkCRC := deviceproto.CRC16Bytes(padded[:])

	// 1B flag + 2B version + 4B offset + 512B data + 2B chunkCRC = 521B
	payload := make([]byte, 0, 1+2+4+512+2)
	payload = append(payload, flag)
	payload = append(payload, verBytes...)
	payload = binary.BigEndian.AppendUint32(payload, offset)
	payload = append(payload, padded[:]...)
	payload = append(payload, chunkCRC[:]...)

	return buildFrame(macno, 0x09C3, payload)
}

// BuildAmap2 仅接受 0x06 的完整机号，避免旧组帧逻辑裁剪或补零后发给其他设备。
func BuildAmap2(macno string) ([]byte, error) {
	if len(macno) != 16 || strings.TrimSpace(macno) != macno {
		return nil, ErrInvalidMacNo
	}
	return buildFrame(macno, 0x09CC, []byte{0})
}
