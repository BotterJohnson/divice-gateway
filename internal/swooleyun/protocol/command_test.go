// 本文件逐字节校验 swooleyun 下行控制指令的组帧结果与 CRC16，
// 对照原 PHP ShouhuojiCtl.php + CommonFun::getcrc16 的组帧规则。
package protocol

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

// crc16Bitwise 是 PHP CommonFun::getcrc16 的逐位参考实现，初值 0xA1EC、多项式 0x1021。
// 与生产代码使用的 deviceproto.CRC16 查表实现相互独立，用于核对组帧整帧 CRC 金标准。
func crc16Bitwise(data []byte) uint16 {
	crc := uint16(0xA1EC)
	const polynomial = uint16(0x1021)
	for _, b := range data {
		for i := 0; i < 8; i++ {
			bit := uint16(b>>(7-i)) & 1
			c15 := (crc >> 15) & 1
			crc <<= 1
			if c15^bit == 1 {
				crc ^= polynomial
			}
		}
	}
	return crc & 0xFFFF
}

// refFrame 按 PHP 组帧布局手工拼出期望帧，并用逐位 CRC 作为金标准。
func refFrame(t *testing.T, mac [8]byte, cmd uint16, payload []byte) []byte {
	t.Helper()
	frame := make([]byte, 0, 6+8+2+2+len(payload)+2)
	frame = append(frame, 0x3A, 0xA3, 0x00, 0x00, 0x00, 0x06)
	frame = append(frame, mac[:]...)
	frame = binary.BigEndian.AppendUint16(frame, uint16(len(payload)+2))
	frame = binary.BigEndian.AppendUint16(frame, cmd)
	frame = append(frame, payload...)
	crc := crc16Bitwise(frame)
	return append(frame, byte(crc>>8), byte(crc))
}

// assertGoldenHex 校验实际帧十六进制（大小写不敏感）与硬编码金标准一致。
func assertGoldenHex(t *testing.T, got []byte, want string) {
	t.Helper()
	if !strings.EqualFold(hex.EncodeToString(got), want) {
		t.Fatalf("金标准不一致:\n got=%X\nwant=%s", got, want)
	}
}

// assertFrame 校验实际帧与手工金标准帧逐字节一致。
func assertFrame(t *testing.T, got []byte, mac [8]byte, cmd uint16, payload []byte) {
	t.Helper()
	want := refFrame(t, mac, cmd, payload)
	if hex.EncodeToString(got) != hex.EncodeToString(want) {
		t.Fatalf("帧不一致:\n got=%X\nwant=%X", got, want)
	}
}

// TestNormalizeMacNo 校验机号补零、截断与非法输入报错。
func TestNormalizeMacNo(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want [8]byte
		err  error
	}{
		{"标准 16 位", "0862813083763345", [8]byte{0x08, 0x62, 0x81, 0x30, 0x83, 0x76, 0x33, 0x45}, nil},
		{"短机号左补零", "12345678", [8]byte{0x00, 0x00, 0x00, 0x00, 0x12, 0x34, 0x56, 0x78}, nil},
		{"超长取末 16 位", "123456789012345678", [8]byte{0x34, 0x56, 0x78, 0x90, 0x12, 0x34, 0x56, 0x78}, nil},
		{"首尾空白裁剪", " 0862813083763345 ", [8]byte{0x08, 0x62, 0x81, 0x30, 0x83, 0x76, 0x33, 0x45}, nil},
		{"空机号报错", "", [8]byte{}, ErrInvalidMacNo},
		{"非法十六进制报错", "08628130837633ZZ", [8]byte{}, ErrInvalidMacNo},
	}
	for _, c := range cases {
		got, err := NormalizeMacNo(c.in)
		if c.err != nil {
			if !errors.Is(err, c.err) {
				t.Errorf("%s: 期望错误 %v, 实际 %v", c.name, c.err, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: 未预期错误 %v", c.name, err)
			continue
		}
		if got != c.want {
			t.Errorf("%s: 归一化结果 %X, 期望 %X", c.name, got, c.want)
		}
	}
}

// TestBuildStartFrame 校验开启指令（09C0）与 PHP ShouhuojiCtl.php:135-137 逐字节一致。
func TestBuildStartFrame(t *testing.T) {
	mac := [8]byte{0x08, 0x62, 0x81, 0x30, 0x83, 0x76, 0x33, 0x45}
	payload := []byte{
		0x01,                   // 子命令：开始
		0x11, 0x22, 0x33, 0x44, // sysnum
		0x09,                   // 固定字段
		0x00, 0x00, 0x00, 0x01, // pipe 固定 1
		0x00, 0x00, 0x01, 0xF4, // money=500
		0x01,             // type
		0x00, 0x00, 0x3C, // duration=60 (uint24)
	}
	got, err := BuildStartFrame("0862813083763345", 0x11223344, 500, "01", 60)
	if err != nil {
		t.Fatalf("BuildStartFrame 报错: %v", err)
	}
	assertFrame(t, got, mac, 0x09C0, payload)
	// 金标准整帧（含逐位 CRC）
	assertGoldenHex(t, got, "3AA3000000060862813083763345001409C001112233440900000001000001F40100003C7DE4")

	// type 单字符应补零为 "01"。
	if single, err := BuildStartFrame("0862813083763345", 1, 0, "1", 0); err != nil {
		t.Fatalf("单字符 type 报错: %v", err)
	} else if single[6+8+2+2+14] != 0x01 {
		// 帧内 type 字节位于 payload 偏移 14，即 frame 偏移 6+8+2+2+14。
		t.Fatalf("单字符 type 未归一化为 0x01: %X", single)
	}

	if _, err := BuildStartFrame("", 1, 0, "01", 0); !errors.Is(err, ErrInvalidMacNo) {
		t.Errorf("空机号期望 ErrInvalidMacNo, 实际 %v", err)
	}
	if _, err := BuildStartFrame("0862813083763345", 1, 0, "ZZ", 0); !errors.Is(err, ErrInvalidHexPayload) {
		t.Errorf("非法 type 期望 ErrInvalidHexPayload, 实际 %v", err)
	}
}

// TestBuildStopFrame 校验停止指令（09C1）与 PHP ShouhuojiCtl.php:82 逐字节一致。
func TestBuildStopFrame(t *testing.T) {
	mac := [8]byte{0x08, 0x62, 0x81, 0x30, 0x83, 0x76, 0x33, 0x45}
	payload := []byte{0x01, 0x00, 0x00, 0x77, 0x88, 0xA2}
	got, err := BuildStopFrame("0862813083763345", 0x7788)
	if err != nil {
		t.Fatalf("BuildStopFrame 报错: %v", err)
	}
	assertFrame(t, got, mac, 0x09C1, payload)
	assertGoldenHex(t, got, "3AA3000000060862813083763345000809C10100007788A2660D")
	if _, err := BuildStopFrame("GG", 1); !errors.Is(err, ErrInvalidMacNo) {
		t.Errorf("非法机号期望 ErrInvalidMacNo, 实际 %v", err)
	}
}

// TestBuildModeFrame 校验模式指令（09C6）字段顺序与 PHP ShouhuojiCtl.php:207-212 一致。
func TestBuildModeFrame(t *testing.T) {
	mac := [8]byte{0x08, 0x62, 0x81, 0x30, 0x83, 0x76, 0x33, 0x45}
	payload := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}
	got, err := BuildModeFrame("0862813083763345", ModeParams{
		Mode: 1, MaxRate: 2, MinRate: 3, StartRate: 4, Time: 5, Key: 6, Value1: 7, Value2: 8,
	})
	if err != nil {
		t.Fatalf("BuildModeFrame 报错: %v", err)
	}
	assertFrame(t, got, mac, 0x09C6, payload)
	assertGoldenHex(t, got, "3AA3000000060862813083763345000A09C60102030405060708A113")
}

// TestBuildPrescriptionFrame 校验处方下发（09CA）与非法参数报错。
func TestBuildPrescriptionFrame(t *testing.T) {
	mac := [8]byte{0x08, 0x62, 0x81, 0x30, 0x83, 0x76, 0x33, 0x45}
	got, err := BuildPrescriptionFrame("0862813083763345", "AABBCCDD")
	if err != nil {
		t.Fatalf("BuildPrescriptionFrame 报错: %v", err)
	}
	assertFrame(t, got, mac, 0x09CA, []byte{0xAA, 0xBB, 0xCC, 0xDD})
	assertGoldenHex(t, got, "3AA3000000060862813083763345000609CAAABBCCDD24A4")

	if _, err := BuildPrescriptionFrame("0862813083763345", "AAB"); !errors.Is(err, ErrInvalidHexPayload) {
		t.Errorf("奇数长度期望 ErrInvalidHexPayload, 实际 %v", err)
	}
	if _, err := BuildPrescriptionFrame("0862813083763345", ""); !errors.Is(err, ErrInvalidHexPayload) {
		t.Errorf("空载荷期望 ErrInvalidHexPayload, 实际 %v", err)
	}
	if _, err := BuildPrescriptionFrame("0862813083763345", "GGHH"); !errors.Is(err, ErrInvalidHexPayload) {
		t.Errorf("非法十六进制期望 ErrInvalidHexPayload, 实际 %v", err)
	}
}

// TestBuildAmapFrame 校验高德定位查询（09C8）数据域固定 0x00。
func TestBuildAmapFrame(t *testing.T) {
	mac := [8]byte{0x08, 0x62, 0x81, 0x30, 0x83, 0x76, 0x33, 0x45}
	got, err := BuildAmapFrame("0862813083763345")
	if err != nil {
		t.Fatalf("BuildAmapFrame 报错: %v", err)
	}
	assertFrame(t, got, mac, 0x09C8, []byte{0x00})
	assertGoldenHex(t, got, "3AA3000000060862813083763345000309C800635F")
}

// TestBuildCheckUpgradeFrame 校验升级查询（09C2）version/dev_type 拼接与非法参数报错。
func TestBuildCheckUpgradeFrame(t *testing.T) {
	mac := [8]byte{0x08, 0x62, 0x81, 0x30, 0x83, 0x76, 0x33, 0x45}
	got, err := BuildCheckUpgradeFrame("0862813083763345", "1234", "01")
	if err != nil {
		t.Fatalf("BuildCheckUpgradeFrame 报错: %v", err)
	}
	assertFrame(t, got, mac, 0x09C2, []byte{0x01, 0x12, 0x34, 0x01})
	assertGoldenHex(t, got, "3AA3000000060862813083763345000609C2011234016174")

	// version="12"、dev_type="0" 拼出奇数位 "01120"，应报错。
	if _, err := BuildCheckUpgradeFrame("0862813083763345", "12", "0"); !errors.Is(err, ErrInvalidHexPayload) {
		t.Errorf("奇数长度期望 ErrInvalidHexPayload, 实际 %v", err)
	}
	if _, err := BuildCheckUpgradeFrame("0862813083763345", "ZZ", "0"); !errors.Is(err, ErrInvalidHexPayload) {
		t.Errorf("非法十六进制期望 ErrInvalidHexPayload, 实际 %v", err)
	}
}

// TestBuildUpgradeChunkFrame 校验 OTA 分块（09C3）的 0xFF 补齐、块内 CRC 与整帧 CRC。
func TestBuildUpgradeChunkFrame(t *testing.T) {
	// 3 字节分块应右侧补 0xFF 至 512 字节，块内 CRC 为 8753。
	got, err := BuildUpgradeChunkFrame("0862813083763345", 0, "1234", 0, []byte{0x01, 0x02, 0x03})
	if err != nil {
		t.Fatalf("BuildUpgradeChunkFrame 报错: %v", err)
	}
	if len(got) != 541 {
		t.Fatalf("帧长 = %d, 期望 541", len(got))
	}
	// 帧头 + 机号 + 长度 0x020B + 指令 09C3。
	if prefix := hex.EncodeToString(got[:18]); prefix != "3aa3000000060862813083763345020b09c3" {
		t.Fatalf("帧前缀不一致: %s", prefix)
	}
	// flag=0、version=1234、offset=0。
	if got[18] != 0x00 || got[19] != 0x12 || got[20] != 0x34 || binary.BigEndian.Uint32(got[21:25]) != 0 {
		t.Fatalf("flag/version/offset 字段异常: %X", got[18:25])
	}
	// 数据域：前 3 字节为原块，其余 509 字节均为 0xFF。
	data := got[25:537]
	if data[0] != 0x01 || data[1] != 0x02 || data[2] != 0x03 {
		t.Fatalf("块数据前 3 字节异常: %X", data[:3])
	}
	for i := 3; i < len(data); i++ {
		if data[i] != 0xFF {
			t.Fatalf("块数据第 %d 字节应为 0xFF, 实际 %02X", i, data[i])
		}
	}
	// 块内 CRC16（独立逐位实现）应为 8753。
	if chunkCRC := crc16Bitwise(data); chunkCRC != 0x8753 {
		t.Fatalf("块内 CRC16 = %04X, 期望 8753", chunkCRC)
	}
	if got[537] != 0x87 || got[538] != 0x53 {
		t.Fatalf("块内 CRC 字节异常: %X", got[537:539])
	}
	// 整帧 CRC16（独立逐位实现）应为 0666。
	if whole := crc16Bitwise(got[:539]); whole != 0x0666 {
		t.Fatalf("整帧 CRC16 = %04X, 期望 0666", whole)
	}
	if got[539] != 0x06 || got[540] != 0x66 {
		t.Fatalf("整帧 CRC 字节异常: %X", got[539:541])
	}

	// flag=1 且 version 超长截取末 4 位、offset=512。
	full, err := BuildUpgradeChunkFrame("0862813083763345", 1, "123456", 512, []byte{0xAA, 0xBB})
	if err != nil {
		t.Fatalf("flag=1 BuildUpgradeChunkFrame 报错: %v", err)
	}
	if full[18] != 0x01 {
		t.Fatalf("flag 应为 1, 实际 %d", full[18])
	}
	if full[19] != 0x34 || full[20] != 0x56 {
		t.Fatalf("version 应截取末 4 位 3456, 实际 %X", full[19:21])
	}
	if binary.BigEndian.Uint32(full[21:25]) != 512 {
		t.Fatalf("offset 应为 512, 实际 %d", binary.BigEndian.Uint32(full[21:25]))
	}

	// 超过 512 字节的分块应报错。
	if _, err := BuildUpgradeChunkFrame("0862813083763345", 0, "1234", 0, make([]byte, 513)); err == nil || !strings.Contains(err.Error(), "too large") {
		t.Errorf("超长分块期望报错, 实际 %v", err)
	}
	// 非法 version 应报错。
	if _, err := BuildUpgradeChunkFrame("0862813083763345", 0, "ZZ", 0, []byte{0x01}); !errors.Is(err, ErrInvalidHexPayload) {
		t.Errorf("非法 version 期望 ErrInvalidHexPayload, 实际 %v", err)
	}
}
