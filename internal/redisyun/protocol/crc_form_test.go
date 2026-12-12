// 本文件校验 CRC-16 查表实现与逐位参考实现一致，并覆盖 PHP 兼容表单编码的各类型场景。
package protocol

import (
	"encoding/hex"
	"testing"
)

// crc16Bitwise 是逐位参考实现，直接照搬 PHP gfun::getcrc16 的寄存器流程。
func crc16Bitwise(data []byte) uint16 {
	const (
		crc16Init       uint16 = 0xA1EC
		crc16Polynomial uint16 = 0x1021
	)
	crc := crc16Init
	for _, b := range data {
		for i := 0; i < 8; i++ {
			bit := uint16(b>>(7-i)) & 1
			c15 := (crc >> 15) & 1
			crc <<= 1
			if c15^bit == 1 {
				crc ^= crc16Polynomial
			}
		}
	}
	return crc & 0xFFFF
}

func TestCRC16Vectors(t *testing.T) {
	cases := []struct {
		name string
		hex  string
		want uint16
	}{
		{"空切片", "", 0xA1EC},
		{"单字节 0x00", "00", 0x49CB},
		{"两字节 0xFF00", "FF00", 0x1112},
		{"ASCII 123456789", "313233343536373839", 0xA320},
		{"ASCII hello", "68656C6C6F", 0x888F},
		{"真实设备帧", "3AA30000000608628130837633450003090100", 0xCF93},
	}
	for _, c := range cases {
		data, err := hex.DecodeString(c.hex)
		if err != nil {
			t.Fatalf("%s: 十六进制解析失败: %v", c.name, err)
		}
		if got := CRC16(data); got != c.want {
			t.Errorf("%s: CRC16 = %04X, 期望 %04X", c.name, got, c.want)
		}
		if got := crc16Bitwise(data); got != c.want {
			t.Errorf("%s: 参考实现 = %04X, 期望 %04X", c.name, got, c.want)
		}
	}
}

func TestCRC16TableMatchesBitwise(t *testing.T) {
	// 固定种子的线性同余序列，覆盖 0~1 字节边界和较长的随机报文。
	seed := uint32(0x12345678)
	data := make([]byte, 0, 256)
	for size := 0; size <= 256; size++ {
		if got, want := CRC16(data), crc16Bitwise(data); got != want {
			t.Fatalf("长度 %d: 查表值 %04X, 逐位值 %04X", size, got, want)
		}
		seed = seed*1664525 + 1013904223
		data = append(data, byte(seed>>24))
	}
}

func TestCRC16Bytes(t *testing.T) {
	data, _ := hex.DecodeString("3AA30000000608628130837633450003090100")
	if got := CRC16Bytes(data); got != [2]byte{0xCF, 0x93} {
		t.Errorf("CRC16Bytes = %02X%02X, 期望 CF93", got[0], got[1])
	}
}

func TestCRC16Hex(t *testing.T) {
	cases := []struct {
		data []byte
		want string
	}{
		{nil, "A1EC"},
		{[]byte{0x00}, "49CB"},
	}
	for _, c := range cases {
		if got := CRC16Hex(c.data); got != c.want {
			t.Errorf("CRC16Hex(%X) = %q, 期望 %q", c.data, got, c.want)
		}
	}
}

func TestAppendCRC16(t *testing.T) {
	frame := []byte{0x3A, 0xA3}
	got := AppendCRC16(frame)
	want := []byte{0x3A, 0xA3, byte(CRC16(frame) >> 8), byte(CRC16(frame))}
	if len(got) != len(frame)+2 {
		t.Fatalf("长度 = %d, 期望 %d", len(got), len(frame)+2)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("AppendCRC16 = %X, 期望 %X", got, want)
		}
	}

	if empty := AppendCRC16(nil); len(empty) != 2 || empty[0] != 0xA1 || empty[1] != 0xEC {
		t.Errorf("AppendCRC16(nil) = %X, 期望 A1EC", empty)
	}
}

func TestEncodePHPForm(t *testing.T) {
	cases := []struct {
		name string
		data map[string]any
		want string
	}{
		{
			name: "扁平字段按字典序",
			data: map[string]any{"macno": "310000000001", "rtype": 0, "addr": int64(12)},
			want: "addr=12&macno=310000000001&rtype=0",
		},
		{
			name: "嵌套 data[macno]",
			data: map[string]any{"data": map[string]any{"macno": "310001"}},
			want: "data%5Bmacno%5D=310001",
		},
		{
			name: "多层嵌套 mattress[top_left][temp]",
			data: map[string]any{"mattress": map[string]any{"top_left": map[string]any{"temp": 35}}},
			want: "mattress%5Btop_left%5D%5Btemp%5D=35",
		},
		{
			name: "切片 mattress_flag[0]",
			data: map[string]any{"mattress_flag": []string{"1", "0"}},
			want: "mattress_flag%5B0%5D=1&mattress_flag%5B1%5D=0",
		},
		{
			name: "通用切片与布尔值",
			data: map[string]any{"flags": []any{"1", 0, true}},
			want: "flags%5B0%5D=1&flags%5B1%5D=0&flags%5B2%5D=1",
		},
		{
			name: "中文字符",
			data: map[string]any{"name": "测试"},
			want: "name=%E6%B5%8B%E8%AF%95",
		},
		{
			name: "空字符串保留等号",
			data: map[string]any{"mtype": ""},
			want: "mtype=",
		},
		{
			name: "nil 值跳过",
			data: map[string]any{"macno": "310001", "imei": nil, "nested": map[string]any{"ccid": nil}},
			want: "macno=310001",
		},
		{
			name: "空格编码为加号",
			data: map[string]any{"msg": "hello world"},
			want: "msg=hello+world",
		},
		{
			name: "浮点数与布尔",
			data: map[string]any{"temp": 35.5, "online": true, "offline": false},
			want: "offline=0&online=1&temp=35.5",
		},
		{
			name: "空 map",
			data: map[string]any{},
			want: "",
		},
	}
	for _, c := range cases {
		if got := EncodePHPForm(c.data); got != c.want {
			t.Errorf("%s: EncodePHPForm = %q, 期望 %q", c.name, got, c.want)
		}
	}
}
