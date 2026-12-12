// 本文件为设备帧头、应答帧构造与各报文解析函数提供逐字节单元测试，
// 并验证任意长度的截断报文都不会触发 panic。
package protocol

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"testing"
	"time"
)

const (
	// longAddrType 是 8 字节长地址设备的地址类型字节。
	longAddrType byte = 0x06
	// longAddrLen 是长地址设备的地址字段字节数。
	longAddrLen = 8
	// shortAddrType 是 2 字节短地址设备的地址类型字节。
	shortAddrType byte = 0x00
	// shortAddrLen 是短地址设备的地址字段字节数。
	shortAddrLen = 2
)

// longAddr 是长地址设备的固定地址字段，十六进制形态需要保留前导零。
var longAddr = []byte{0x08, 0x62, 0x81, 0x30, 0x83, 0x76, 0x33, 0x45}

// shortAddr 是短地址设备的固定地址字段，数值形态为 12345。
var shortAddr = []byte{0x30, 0x39}

// frameBuilder 按绝对下标组装测试帧，末尾统一补 CRC16，
// 使解析函数读到的位置与线上报文保持一致。
type frameBuilder struct {
	data []byte
	// addrLen 是地址字段字节数，决定声明长度与指令的绝对下标。
	addrLen int
	// payloadStart 是数据域绝对下标，等于 addrLen+payloadBase。
	payloadStart int
}

// newFrame 以给定地址类型与地址字段组装构建器，body 指定数据域字节数并按零值填充。
func newFrame(addrType byte, addr []byte, body int) *frameBuilder {
	addrLen := len(addr)
	// 布局：前导 6 字节 + 地址 + 声明长度 2 字节 + 指令 2 字节 + 数据域 body 字节。
	data := make([]byte, addrFieldStart+addrLen+declaredLenSize+2+body)
	copy(data, Header[:])
	data[addrTypeIndex] = addrType
	copy(data[addrFieldStart:], addr)
	return &frameBuilder{data: data, addrLen: addrLen, payloadStart: addrLen + payloadBase}
}

// at 在绝对下标 i 处写入单字节。
func (b *frameBuilder) at(i int, v byte) *frameBuilder {
	b.data[i] = v
	return b
}

// atBytes 从绝对下标 i 起依次写入多个字节。
func (b *frameBuilder) atBytes(i int, v ...byte) *frameBuilder {
	copy(b.data[i:], v)
	return b
}

// declared 写入数据区前 2 字节的大端声明长度。
func (b *frameBuilder) declared(n uint16) *frameBuilder {
	binary.BigEndian.PutUint16(b.data[addrFieldStart+b.addrLen:], n)
	return b
}

// autoDeclared 写入与实际长度相符的声明长度：指令 2 字节加数据域，令帧头自检通过。
func (b *frameBuilder) autoDeclared() *frameBuilder {
	return b.declared(uint16(len(b.data) - addrFieldStart - b.addrLen - declaredLenSize))
}

// cmd 写入指令高字节与低字节。
func (b *frameBuilder) cmd(hi, lo byte) *frameBuilder {
	base := addrFieldStart + b.addrLen + declaredLenSize
	b.at(base, hi)
	b.at(base+1, lo)
	return b
}

// frame 返回补上 CRC16 的完整帧，底层数组复制一份以免后续写入影响已产出的帧。
func (b *frameBuilder) frame() []byte {
	return AppendCRC16(append([]byte(nil), b.data...))
}

// mustHeader 解析测试帧的帧头，失败即终止当前用例。
func mustHeader(t *testing.T, data []byte) FrameHeader {
	t.Helper()
	h, err := ParseFrameHeader(data)
	if err != nil {
		t.Fatalf("ParseFrameHeader(%X) 返回错误: %v", data, err)
	}
	return h
}

// wantInt 断言 payload[key] 为期望的 int 值。
func wantInt(t *testing.T, payload map[string]any, key string, want int) {
	t.Helper()
	got, ok := payload[key].(int)
	if !ok {
		t.Errorf("%s 的类型为 %T，期望 int", key, payload[key])
		return
	}
	if got != want {
		t.Errorf("%s = %d，期望 %d", key, got, want)
	}
}

// wantInt64 断言 payload[key] 为期望的 int64 值。
func wantInt64(t *testing.T, payload map[string]any, key string, want int64) {
	t.Helper()
	got, ok := payload[key].(int64)
	if !ok {
		t.Errorf("%s 的类型为 %T，期望 int64", key, payload[key])
		return
	}
	if got != want {
		t.Errorf("%s = %d，期望 %d", key, got, want)
	}
}

// wantUint 断言 payload[key] 为期望的 uint64 值。
func wantUint(t *testing.T, payload map[string]any, key string, want uint64) {
	t.Helper()
	got, ok := payload[key].(uint64)
	if !ok {
		t.Errorf("%s 的类型为 %T，期望 uint64", key, payload[key])
		return
	}
	if got != want {
		t.Errorf("%s = %d，期望 %d", key, got, want)
	}
}

// wantUint32 断言 payload[key] 为期望的 uint32 值，用于系统流水为 32 位的应答。
func wantUint32(t *testing.T, payload map[string]any, key string, want uint32) {
	t.Helper()
	got, ok := payload[key].(uint32)
	if !ok {
		t.Errorf("%s 的类型为 %T，期望 uint32", key, payload[key])
		return
	}
	if got != want {
		t.Errorf("%s = %d，期望 %d", key, got, want)
	}
}

// wantString 断言 payload[key] 为期望的 string 值。
func wantString(t *testing.T, payload map[string]any, key, want string) {
	t.Helper()
	got, ok := payload[key].(string)
	if !ok {
		t.Errorf("%s 的类型为 %T，期望 string", key, payload[key])
		return
	}
	if got != want {
		t.Errorf("%s = %q，期望 %q", key, got, want)
	}
}

// wantMissing 断言 payload 中不存在键 key，用于确认分支未写入该字段。
func wantMissing(t *testing.T, payload map[string]any, key string) {
	t.Helper()
	if _, ok := payload[key]; ok {
		t.Errorf("payload 不应包含键 %q", key)
	}
}

// wantFlags 断言 payload[key] 为期望的位标志切片。
func wantFlags(t *testing.T, payload map[string]any, key string, want []string) {
	t.Helper()
	got, ok := payload[key].([]string)
	if !ok {
		t.Errorf("%s 的类型为 %T，期望 []string", key, payload[key])
		return
	}
	if len(got) != len(want) {
		t.Errorf("%s 长度 = %d，期望 %d", key, len(got), len(want))
		return
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("%s[%d] = %q，期望 %q", key, i, got[i], want[i])
		}
	}
}

// wantCRCTail 断言帧尾 2 字节大端 CRC16 是前面所有字节的校验值。
func wantCRCTail(t *testing.T, frame []byte) {
	t.Helper()
	if len(frame) < crcLen {
		t.Errorf("帧长度 %d 不足以容纳 CRC", len(frame))
		return
	}
	body, tail := frame[:len(frame)-crcLen], frame[len(frame)-crcLen:]
	sum := CRC16(body)
	if tail[0] != byte(sum>>8) || tail[1] != byte(sum) {
		t.Errorf("帧尾 CRC = %X，期望 %04X", tail, sum)
	}
}

// fillRegions 从 base 起写入四个加热区域，各字段取值随区域序号递增，便于发现顺序错位。
func fillRegions(f *frameBuilder, base int) {
	for i := range mattressTitles {
		start := base + i*mattRegionSpan
		f.atBytes(start,
			byte(1+i*10), byte(2+i*10), byte(3+i*10), byte(4+i*10),
			byte(5+i*10), byte(6+i*10), byte(7+i*10), byte(30+i))
	}
}

// wantRegions 断言四个加热区域按 mattressTitles 的顺序解析成功。
func wantRegions(t *testing.T, payload map[string]any) {
	t.Helper()
	for i, title := range mattressTitles {
		wantRegion(t, payload, title, [8]int{
			1 + i*10, 2 + i*10, 3 + i*10, 4 + i*10,
			5 + i*10, 6 + i*10, 7 + i*10, 30 + i,
		})
	}
}

// wantRegion 断言某个加热区域的八个字段，顺序为 flag、时间、设定值、设定温度与当前温度。
func wantRegion(t *testing.T, payload map[string]any, title string, want [8]int) {
	t.Helper()
	regions, ok := payload["mattress"].(map[string]any)
	if !ok {
		t.Errorf("mattress 的类型为 %T，期望 map[string]any", payload["mattress"])
		return
	}
	fields, ok := regions[title].(map[string]any)
	if !ok {
		t.Errorf("区域 %q 缺失或类型为 %T", title, regions[title])
		return
	}
	for i, key := range [8]string{"flag", "hour", "min", "sec", "set_hour", "set_min", "set_temp", "temp"} {
		wantInt(t, fields, key, want[i])
	}
}

// wantRecentTime 断言 payload[key] 是调用期间生成的 Unix 时间戳。
func wantRecentTime(t *testing.T, payload map[string]any, key string, before, after int64) {
	t.Helper()
	got, ok := payload[key].(int64)
	if !ok {
		t.Errorf("%s 的类型为 %T，期望 int64", key, payload[key])
		return
	}
	if got < before || got > after {
		t.Errorf("%s = %d，期望位于 [%d, %d]", key, got, before, after)
	}
}

// TestIsDeviceFrame 覆盖设备帧识别的长度下限与前导字节逐字节比对。
func TestIsDeviceFrame(t *testing.T) {
	// deviceFrame 返回以 Header 开头、再追加 n 个零字节的报文。
	deviceFrame := func(n int) []byte {
		data := make([]byte, len(Header)+n)
		copy(data, Header[:])
		return data
	}

	corruptFirst := deviceFrame(6)
	corruptFirst[0] = 0x3B
	corruptFifth := deviceFrame(6)
	corruptFifth[4] = 0x01

	cases := []struct {
		name string
		data []byte
		want bool
	}{
		{"nil", nil, false},
		{"空切片", []byte{}, false},
		{"恰好 10 字节", deviceFrame(5), false},
		{"11 字节且前缀完整", deviceFrame(6), true},
		{"首字节不符", corruptFirst, false},
		{"第 5 字节不符", corruptFifth, false},
		{"非设备帧的 11 字节", make([]byte, 11), false},
		{"真实登录帧", []byte{0x3A, 0xA3, 0x00, 0x00, 0x00, 0x06, 0x08, 0x62, 0x81, 0x30, 0x83}, true},
	}
	for _, c := range cases {
		if got := IsDeviceFrame(c.data); got != c.want {
			t.Errorf("%s: IsDeviceFrame = %v，期望 %v", c.name, got, c.want)
		}
	}
}

// TestAddrLength 覆盖地址类型字节到地址长度的全部映射分支。
func TestAddrLength(t *testing.T) {
	cases := []struct {
		b    byte
		want int
	}{
		{0x00, 2}, {0x02, 2}, {0x09, 2}, {0x08, 2},
		{0x01, 8}, {0x04, 8}, {0x05, 8}, {0x06, 8}, {0x07, 8},
		{0x90, 8}, {0xFF, 8},
		{0x03, 4},
		{0xFE, 5},
	}
	for _, c := range cases {
		if got := AddrLength(c.b); got != c.want {
			t.Errorf("AddrLength(%#02x) = %d，期望 %d", c.b, got, c.want)
		}
	}
	// 两个测试常量必须与真实分支一致，否则后续偏移断言会整体偏位。
	if AddrLength(longAddrType) != longAddrLen || len(longAddr) != longAddrLen {
		t.Fatalf("长地址测试常量与 AddrLength 不一致")
	}
	if AddrLength(shortAddrType) != shortAddrLen || len(shortAddr) != shortAddrLen {
		t.Fatalf("短地址测试常量与 AddrLength 不一致")
	}
}

// TestNewMacNo 验证短地址取数值、长地址取保留前导零的大写十六进制两种形态。
func TestNewMacNo(t *testing.T) {
	cases := []struct {
		name        string
		addrs       []byte
		wantRaw     string
		wantNumeric bool
		wantValue   uint64
		wantJSON    any
	}{
		{"空地址", nil, "0", true, 0, uint64(0)},
		{"2 字节短地址", []byte{0x30, 0x39}, "12345", true, 12345, uint64(12345)},
		{"2 字节全零", []byte{0x00, 0x00}, "0", true, 0, uint64(0)},
		{"4 字节短地址", []byte{0x00, 0x01, 0x00, 0x02}, "65538", true, 65538, uint64(65538)},
		{"4 字节全 0xFF", []byte{0xFF, 0xFF, 0xFF, 0xFF}, "4294967295", true, 4294967295, uint64(4294967295)},
		// 5 字节起转为十六进制，且必须保留前导零，否则 Redis key 与设备表无法对应。
		{"5 字节保留前导零", []byte{0x00, 0x11, 0x22, 0x33, 0x44}, "0011223344", false, 0, "0011223344"},
		{"8 字节真实机号", longAddr, "0862813083763345", false, 0, "0862813083763345"},
		{"8 字节小写输入转大写", []byte{0xAB, 0xCD, 0xEF, 0x01, 0x23, 0x45, 0x67, 0x89}, "ABCDEF0123456789", false, 0, "ABCDEF0123456789"},
		{"8 字节全 0xFF", []byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}, "FFFFFFFFFFFFFFFF", false, 0, "FFFFFFFFFFFFFFFF"},
	}
	for _, c := range cases {
		got := NewMacNo(c.addrs)
		if got.Raw != c.wantRaw {
			t.Errorf("%s: Raw = %q，期望 %q", c.name, got.Raw, c.wantRaw)
		}
		if got.Numeric != c.wantNumeric {
			t.Errorf("%s: Numeric = %v，期望 %v", c.name, got.Numeric, c.wantNumeric)
		}
		if got.NumValue != c.wantValue {
			t.Errorf("%s: NumValue = %d，期望 %d", c.name, got.NumValue, c.wantValue)
		}
		if got.String() != c.wantRaw {
			t.Errorf("%s: String() = %q，期望 %q", c.name, got.String(), c.wantRaw)
		}
		if got.JSONValue() != c.wantJSON {
			t.Errorf("%s: JSONValue() = %#v，期望 %#v", c.name, got.JSONValue(), c.wantJSON)
		}
	}
}

// TestParseFrameHeader 覆盖正常帧、CRC 错误、长度不符与截断头部四类结果。
func TestParseFrameHeader(t *testing.T) {
	t.Run("正常帧", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 1).autoDeclared().cmd(0x09, 0x01).frame()
		if got, want := hex.EncodeToString(data), "3aa30000000608628130837633450003090100cf93"; got != want {
			t.Fatalf("测试帧 = %s，期望 %s", got, want)
		}

		h := mustHeader(t, data)
		if h.AddrLen != longAddrLen {
			t.Errorf("AddrLen = %d，期望 %d", h.AddrLen, longAddrLen)
		}
		if h.MacNo.Raw != "0862813083763345" {
			t.Errorf("MacNo = %q，期望 %q", h.MacNo.Raw, "0862813083763345")
		}
		if got := hex.EncodeToString(h.PreCmd); got != "3aa3000000060862813083763345" {
			t.Errorf("PreCmd = %s，期望前 14 字节原文", got)
		}
		if h.DeclaredLen != 3 {
			t.Errorf("DeclaredLen = %d，期望 3", h.DeclaredLen)
		}
		if h.CmdHigh != 0x09 || h.CmdLow != 0x01 {
			t.Errorf("指令 = %02X%02X，期望 0901", h.CmdHigh, h.CmdLow)
		}
		if h.CmdHex != "0901" {
			t.Errorf("CmdHex = %q，期望 %q", h.CmdHex, "0901")
		}
		if !h.CRCMatch {
			t.Error("CRCMatch = false，期望 true")
		}
		if !h.LenMatch {
			t.Error("LenMatch = false，期望 true")
		}
	})

	t.Run("CRC 错误仅记录不拦截", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 1).autoDeclared().cmd(0x09, 0x01).frame()
		data[len(data)-1] ^= 0xFF
		h := mustHeader(t, data)
		if h.CRCMatch {
			t.Error("CRCMatch = true，期望 false")
		}
		if !h.LenMatch {
			t.Error("LenMatch = false，期望长度未变时仍为 true")
		}
		if h.CmdHex != "0901" {
			t.Errorf("CmdHex = %q，期望 %q", h.CmdHex, "0901")
		}
	})

	t.Run("数据位翻转后 CRC 不匹配", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 1).autoDeclared().cmd(0x09, 0x01).frame()
		data[addrFieldStart] ^= 0x01
		h := mustHeader(t, data)
		if h.CRCMatch {
			t.Error("CRCMatch = true，期望 false")
		}
	})

	t.Run("长度不符仅记录不拦截", func(t *testing.T) {
		// 声明长度比实际多 1 字节，实际报文长度未变。
		data := newFrame(longAddrType, longAddr, 1).declared(4).cmd(0x09, 0x01).frame()
		h := mustHeader(t, data)
		if h.LenMatch {
			t.Error("LenMatch = true，期望 false")
		}
		if !h.CRCMatch {
			t.Error("CRCMatch = false，期望 CRC 仍与整帧一致")
		}
		if h.DeclaredLen != 4 {
			t.Errorf("DeclaredLen = %d，期望 4", h.DeclaredLen)
		}
	})

	t.Run("截断头部返回错误", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 1).autoDeclared().cmd(0x09, 0x01).frame()
		// 8 字节地址时帧头固定需要 18 字节，之前一律返回错误。
		for n := 0; n < longAddrLen+addrFieldStart+headerTrailerLen; n++ {
			if _, err := ParseFrameHeader(data[:n]); err == nil {
				t.Errorf("长度 %d: 期望返回错误", n)
			}
		}
		if _, err := ParseFrameHeader(data[:18]); err != nil {
			t.Errorf("长度 18: 期望解析成功，实际 %v", err)
		}
	})

	t.Run("短地址帧偏移", func(t *testing.T) {
		data := newFrame(shortAddrType, shortAddr, 0).autoDeclared().cmd(0x09, 0xC6).frame()
		h := mustHeader(t, data)
		if h.AddrLen != shortAddrLen {
			t.Errorf("AddrLen = %d，期望 %d", h.AddrLen, shortAddrLen)
		}
		if h.MacNo.Raw != "12345" || !h.MacNo.Numeric {
			t.Errorf("MacNo = %q(Numeric=%v)，期望数值形态 12345", h.MacNo.Raw, h.MacNo.Numeric)
		}
		if h.DeclaredLen != 2 {
			t.Errorf("DeclaredLen = %d，期望 2", h.DeclaredLen)
		}
		if h.CmdHex != "09C6" {
			t.Errorf("CmdHex = %q，期望 %q", h.CmdHex, "09C6")
		}
		if !h.CRCMatch || !h.LenMatch {
			t.Errorf("CRCMatch=%v LenMatch=%v，期望均为 true", h.CRCMatch, h.LenMatch)
		}
	})

	t.Run("PreCmd 与收包缓冲解耦", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 1).autoDeclared().cmd(0x09, 0x01).frame()
		h := mustHeader(t, data)
		for i := range data {
			data[i] = 0xFF
		}
		if got := hex.EncodeToString(h.PreCmd); got != "3aa3000000060862813083763345" {
			t.Errorf("PreCmd = %s，期望不受原始缓冲改写影响", got)
		}
	})
}

// TestFormatTimeBytes 验证固定北京时间下的 7 字节时间编码。
func TestFormatTimeBytes(t *testing.T) {
	cases := []struct {
		name string
		in   time.Time
		want [7]byte
	}{
		{"UTC 输入按东八区换算", time.Date(2024, 5, 6, 7, 8, 9, 0, time.UTC), [7]byte{0x07, 0xE8, 5, 6, 15, 8, 9}},
		{"已是东八区的输入不再二次偏移", time.Date(2024, 5, 6, 15, 8, 9, 0, shanghai), [7]byte{0x07, 0xE8, 5, 6, 15, 8, 9}},
		{"跨年边界", time.Date(1999, 12, 31, 16, 0, 0, 0, time.UTC), [7]byte{0x07, 0xD0, 1, 1, 0, 0, 0}},
		{"年末最后一秒", time.Date(2024, 12, 31, 15, 59, 59, 0, time.UTC), [7]byte{0x07, 0xE8, 12, 31, 23, 59, 59}},
	}
	for _, c := range cases {
		if got := FormatTimeBytes(c.in); got != c.want {
			t.Errorf("%s: FormatTimeBytes = %X，期望 %X", c.name, got, c.want)
		}
	}
}

// TestHeartbeatStatusWeekdayByte 验证高 4 位状态与低 4 位星期（周一 1 至周日 7）的组合。
func TestHeartbeatStatusWeekdayByte(t *testing.T) {
	monday := time.Date(2024, 5, 6, 10, 0, 0, 0, shanghai)
	sunday := time.Date(2024, 5, 5, 10, 0, 0, 0, shanghai)
	saturday := time.Date(2024, 5, 11, 10, 0, 0, 0, shanghai)

	cases := []struct {
		name   string
		status string
		at     time.Time
		want   byte
	}{
		{"enable 周一", "enable", monday, 0x01},
		{"空串按启用处理", "", monday, 0x01},
		{"未知取值按启用兜底", "unknown", monday, 0x01},
		{"disable 周一", "disable", monday, 0x11},
		{"hidden 周一", "hidden", monday, 0x21},
		{"enable 周六", "enable", saturday, 0x06},
		{"周日为 7", "enable", sunday, 0x07},
		{"disable 周日", "disable", sunday, 0x17},
		{"hidden 周日", "hidden", sunday, 0x27},
		// UTC 周日 20 点已是北京时间周一凌晨，星期须按东八区重算。
		{"跨日按北京时间取星期", "enable", time.Date(2024, 5, 5, 20, 0, 0, 0, time.UTC), 0x01},
	}
	for _, c := range cases {
		if got := HeartbeatStatusWeekdayByte(c.status, c.at); got != c.want {
			t.Errorf("%s: 状态字节 = %#02x，期望 %#02x", c.name, got, c.want)
		}
	}
}

// TestBuildLogonReply 验证登录应答的定长字节序列与 CRC16。
func TestBuildLogonReply(t *testing.T) {
	preCmd := append(append([]byte{}, Header[:]...), longAddrType)
	preCmd = append(preCmd, longAddr...)

	frame := BuildLogonReply(preCmd)
	want := "3aa30000000608628130837633450003090100cf93"
	if got := hex.EncodeToString(frame); got != want {
		t.Fatalf("BuildLogonReply = %s，期望 %s", got, want)
	}
	wantCRCTail(t, frame)

	h := mustHeader(t, frame)
	if !h.CRCMatch || !h.LenMatch {
		t.Errorf("CRCMatch=%v LenMatch=%v，期望应答帧自检通过", h.CRCMatch, h.LenMatch)
	}
	if h.CmdHex != "0901" || h.DeclaredLen != 3 {
		t.Errorf("CmdHex=%q DeclaredLen=%d，期望 0901/3", h.CmdHex, h.DeclaredLen)
	}
}

// TestBuildHeartbeatReply 验证心跳应答的时间域、状态字节与 CRC16。
func TestBuildHeartbeatReply(t *testing.T) {
	preCmd := append(append([]byte{}, Header[:]...), longAddrType)
	preCmd = append(preCmd, longAddr...)
	now := time.Date(2024, 5, 6, 15, 8, 9, 0, shanghai)

	frame := BuildHeartbeatReply(preCmd, "enable", now)
	// 头 5 字节声明长度 000B、指令 0902、子命令 01，随后是 7 字节时间与状态星期字节。
	wantPrefix := "3aa3000000060862813083763345" + "000b090201" + "07e805060f0809" + "01"
	if got := hex.EncodeToString(frame[:len(frame)-crcLen]); got != wantPrefix {
		t.Fatalf("BuildHeartbeatReply 主体 = %s，期望 %s", got, wantPrefix)
	}
	if got, want := len(frame), len(preCmd)+5+7+1+crcLen; got != want {
		t.Errorf("长度 = %d，期望 %d", got, want)
	}
	wantCRCTail(t, frame)
	if h := mustHeader(t, frame); !h.CRCMatch || !h.LenMatch {
		t.Errorf("CRCMatch=%v LenMatch=%v，期望应答帧自检通过", h.CRCMatch, h.LenMatch)
	}

	// 状态字节紧贴 CRC 之前，取值随状态变化。
	for status, want := range map[string]byte{"enable": 0x01, "disable": 0x11, "hidden": 0x21, "": 0x01} {
		got := BuildHeartbeatReply(preCmd, status, now)
		if b := got[len(got)-crcLen-1]; b != want {
			t.Errorf("状态 %q: 状态字节 = %#02x，期望 %#02x", status, b, want)
		}
	}
}

// TestBuildOnlineReplyNewAck 验证联机交易开始应答的系统流水与固定尾字节。
func TestBuildOnlineReplyNewAck(t *testing.T) {
	preCmd := append(append([]byte{}, Header[:]...), longAddrType)
	preCmd = append(preCmd, longAddr...)

	frame := BuildOnlineReplyNewAck(preCmd, 0x01020304)
	wantPrefix := "3aa3000000060862813083763345" + "000809c101" + "01020304" + "a3"
	if got := hex.EncodeToString(frame[:len(frame)-crcLen]); got != wantPrefix {
		t.Fatalf("BuildOnlineReplyNewAck 主体 = %s，期望 %s", got, wantPrefix)
	}
	if got, want := len(frame), len(preCmd)+6+4+crcLen; got != want {
		t.Errorf("长度 = %d，期望 %d", got, want)
	}
	wantCRCTail(t, frame)
	h := mustHeader(t, frame)
	if !h.CRCMatch || !h.LenMatch {
		t.Errorf("CRCMatch=%v LenMatch=%v，期望应答帧自检通过", h.CRCMatch, h.LenMatch)
	}
	if h.CmdHex != "09C1" {
		t.Errorf("CmdHex = %q，期望 09C1", h.CmdHex)
	}

	if got := hex.EncodeToString(frame[len(preCmd)+5 : len(preCmd)+9]); got != "01020304" {
		t.Errorf("系统流水编码 = %s，期望 01020304", got)
	}
	if got := hex.EncodeToString(BuildOnlineReplyNewAck(preCmd, 0)[len(preCmd)+5 : len(preCmd)+9]); got != "00000000" {
		t.Errorf("系统流水 0 的编码 = %s，期望 00000000", got)
	}
}

// TestSplitFrames 验证实机合包拆分、数据域伪帧头和校验失败时的整包回退。
func TestSplitFrames(t *testing.T) {
	mode, err := hex.DecodeString("3aa3000000060868377077813684000509c604010041000046d0")
	if err != nil {
		t.Fatal(err)
	}
	beat, err := hex.DecodeString("3aa30000000608683770778136840043090208683770778136840900360201004000000000020100000000000000000000000000000000000000000000000000000000000000000000000000000000001200904e7f")
	if err != nil {
		t.Fatal(err)
	}
	withMagic := newFrame(longAddrType, longAddr, 26).
		autoDeclared().cmd(0x09, 0xC6).atBytes(21, Header[:]...).frame()
	badBeat := bytes.Clone(beat)
	badBeat[len(badBeat)-1] ^= 1
	overLimit := bytes.Repeat(mode, 17)

	for _, tc := range []struct {
		name   string
		data   []byte
		frames [][]byte
	}{
		{"单帧声明长度不符", mode, [][]byte{mode}},
		{"模式后接心跳", bytes.Join([][]byte{mode, beat}, nil), [][]byte{mode, beat}},
		{"心跳后接模式", bytes.Join([][]byte{beat, mode}, nil), [][]byte{beat, mode}},
		{"三帧与数据域伪帧头", bytes.Join([][]byte{withMagic, beat, mode}, nil), [][]byte{withMagic, beat, mode}},
		{"尾帧 CRC 错误", bytes.Join([][]byte{mode, badBeat}, nil), nil},
		{"超过帧数上限", overLimit, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := tc.frames
			if want == nil {
				want = [][]byte{tc.data}
			}
			got := SplitFrames(tc.data)
			if len(got) != len(want) {
				t.Fatalf("帧数 = %d，期望 %d", len(got), len(want))
			}
			offset := 0
			for i, frame := range got {
				if !bytes.Equal(frame, want[i]) || &frame[0] != &tc.data[offset] {
					t.Fatalf("第 %d 帧内容或底层切片不匹配: %x", i+1, frame)
				}
				offset += len(frame)
			}
		})
	}
}

// TestParseLogon 验证登录报文的字段偏移、小写十六进制与 ccid 的零截断。
func TestParseLogon(t *testing.T) {
	f := newFrame(longAddrType, longAddr, 60).
		autoDeclared().cmd(0x09, 0x01).
		atBytes(20, 0x00, 0x0C).
		atBytes(22, 0x00, 0x00, 0x00, 0x03).
		atBytes(26, 0x00, 0x00, 0x00, 0x09).
		atBytes(30, 0x01, 0xA2, 0x03, 0xB4, 0x05, 0xC6, 0x07, 0xD8).
		atBytes(44, []byte("8986001234567890")...)
	data := f.frame()

	payload, mtype, short := ParseLogon(data, mustHeader(t, data))
	if short {
		t.Errorf("shortPacket = true，期望完整报文为 false")
	}
	if mtype != "000c" {
		t.Errorf("mtype = %q，期望 %q", mtype, "000c")
	}
	wantString(t, payload, "mtype", "000c")
	wantString(t, payload, "macno", "0862813083763345")
	wantUint(t, payload, "rtype", 3)
	wantUint(t, payload, "addr", 9)
	wantString(t, payload, "imei", "01a203b405c607d8")
	// ccid 共 20 字节，ASCII 之后全为 0，按首个 0x00 截断。
	wantString(t, payload, "ccid", "8986001234567890")

	t.Run("46 字节无 CCID 登录", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 26).autoDeclared().cmd(0x09, 0x01).
			atBytes(20, 0x80, 0x03).
			atBytes(30, 0x01, 0xA2, 0x03, 0xB4, 0x05, 0xC6, 0x07, 0xD8).frame()
		badCRC := bytes.Clone(data)
		badCRC[len(badCRC)-1] ^= 1
		for _, frame := range [][]byte{data, badCRC} {
			p, mtype, short := ParseLogon(frame, mustHeader(t, frame))
			if short || mtype != "8003" {
				t.Errorf("shortPacket = %v，mtype = %q，期望 false 和 8003", short, mtype)
			}
			wantString(t, p, "imei", "01a203b405c607d8")
			wantString(t, p, "ccid", "")
		}
	})

	t.Run("CRC16 不补足截断的 IMEI", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 19).autoDeclared().cmd(0x09, 0x01).frame()
		if _, _, short := ParseLogon(data, mustHeader(t, data)); !short {
			t.Error("IMEI 少 1 字节时应标记短包")
		}
	})

	t.Run("短包仍返回零值兜底", func(t *testing.T) {
		shortData := newFrame(longAddrType, longAddr, 10).autoDeclared().cmd(0x09, 0x01).frame()
		p, _, isShort := ParseLogon(shortData, mustHeader(t, shortData))
		if !isShort {
			t.Error("shortPacket = false，期望 true")
		}
		wantString(t, p, "ccid", "")
		wantString(t, p, "imei", "")
		wantUint(t, p, "rtype", 0)
	})
}

// TestParseBeatDefault 验证普通心跳的状态位、时间、经纬度与版本字段。
func TestParseBeatDefault(t *testing.T) {
	f := newFrame(longAddrType, longAddr, 70).
		autoDeclared().cmd(0x09, 0x02).
		at(longAddrLen+18, extendedMark).
		at(heartbeatDataStart, 1).
		at(heartbeatDataStart+1, 2).
		at(heartbeatDataStart+2, 3).
		at(heartbeatDataStart+3, 0xA0).
		atBytes(heartbeatDataStart+4, 0x00, 0x00, 0x01, 0x02).
		at(heartbeatDataStart+9, 1).
		at(heartbeatDataStart+10, 2).
		at(heartbeatDataStart+11, 3).
		atBytes(heartbeatDataStart+12, []byte("31.123456")...).
		atBytes(heartbeatDataStart+26, []byte("121.654321")...).
		atBytes(heartbeatDataStart+50, 0x01, 0x02).
		atBytes(heartbeatDataStart+52, 0x00, 0x0C)
	data := f.frame()
	h := mustHeader(t, data)

	payload, ok, short := ParseBeatDefault(data, h)
	if !ok {
		t.Fatalf("ParseBeatDefault ok = false，期望 true")
	}
	if short {
		t.Errorf("shortPacket = true，期望 false")
	}
	wantInt(t, payload, "status", 1)
	wantInt(t, payload, "model", 2)
	wantInt(t, payload, "speed", 3)
	// 0xA0 的 bit7 为 1、bit6 为 0、bit5 为 1，且未做 array_reverse。
	wantString(t, payload, "light", "1")
	wantString(t, payload, "sound", "0")
	wantString(t, payload, "gravity", "1")
	wantUint(t, payload, "sysnum", 258)
	wantInt(t, payload, "times", 3723)
	wantString(t, payload, "lat", "31.123456")
	wantString(t, payload, "lng", "121.654321")
	wantString(t, payload, "version", "0102")
	wantString(t, payload, "dev_type", "000c")
	wantString(t, payload, "macno", "0862813083763345")
	wantString(t, payload, "mactype", "jump")

	t.Run("非扩展心跳返回 nil", func(t *testing.T) {
		plain := newFrame(longAddrType, longAddr, 70).
			autoDeclared().cmd(0x09, 0x02).
			at(longAddrLen+18, 0x00).frame()
		if p, ok, short := ParseBeatDefault(plain, mustHeader(t, plain)); p != nil || ok || short {
			t.Errorf("返回 (%v, %v, %v)，期望 (nil, false, false)", p, ok, short)
		}
	})

	t.Run("短包标记", func(t *testing.T) {
		shortData := newFrame(longAddrType, longAddr, 30).
			autoDeclared().cmd(0x09, 0x02).
			at(longAddrLen+18, extendedMark).frame()
		_, ok, short := ParseBeatDefault(shortData, mustHeader(t, shortData))
		if !ok || !short {
			t.Errorf("返回 ok=%v short=%v，期望 true/true", ok, short)
		}
	})
}

// TestParseBeatMatt 验证床垫心跳的位标志数组与四个加热区域，含 000c 与非 000c 两类设备。
func TestParseBeatMatt(t *testing.T) {
	build := func(devType [2]byte) []byte {
		f := newFrame(longAddrType, longAddr, 112).
			autoDeclared().cmd(0x09, 0x02).
			at(longAddrLen+18, extendedMark).
			at(heartbeatDataStart, 0x6C).
			at(heartbeatDataStart+1, 2).
			at(heartbeatDataStart+2, 3).
			at(heartbeatDataStart+3, 4).
			atBytes(heartbeatDataStart+4, 0x10, 0x20, 0x30, 0x40).
			atBytes(heartbeatDataStart+12, []byte("31.5")...).
			atBytes(heartbeatDataStart+26, []byte("121.5")...).
			atBytes(heartbeatDataStart+50, 0x03, 0x04).
			atBytes(heartbeatDataStart+52, devType[0], devType[1])
		fillRegions(f, heartbeatDataStart+54)
		// 四个区域各跨 10 字节，结束后紧跟 48 小时定时的时分秒。
		next := heartbeatDataStart + 54 + len(mattressTitles)*mattRegionSpan
		return f.at(next, 7).at(next+1, 8).at(next+2, 9).frame()
	}

	t.Run("000c 解析加热区域", func(t *testing.T) {
		data := build([2]byte{0x00, 0x0C})
		payload, ok, short := ParseBeatMatt(data, mustHeader(t, data))
		if !ok || short {
			t.Fatalf("返回 ok=%v short=%v，期望 true/false", ok, short)
		}
		// 0x6C = 0110 1100，下标 0 为最低位。
		wantFlags(t, payload, "mattress_flag", []string{"0", "0", "1", "1", "0", "1", "1", "0"})
		wantInt(t, payload, "status", 2)
		wantInt(t, payload, "s_min", 3)
		wantInt(t, payload, "s_sec", 4)
		wantUint(t, payload, "sysnum", 0x10203040)
		wantString(t, payload, "lat", "31.5")
		wantString(t, payload, "lng", "121.5")
		wantString(t, payload, "version", "0304")
		wantString(t, payload, "dev_type", "000c")
		wantString(t, payload, "macno", "0862813083763345")
		wantString(t, payload, "mactype", "jump")
		wantRegions(t, payload)
		wantInt(t, payload, "sj_hour", 7)
		wantInt(t, payload, "sj_min", 8)
		wantInt(t, payload, "sj_sec", 9)
	})

	t.Run("800c 同样解析加热区域", func(t *testing.T) {
		data := build([2]byte{0x80, 0x0C})
		payload, ok, _ := ParseBeatMatt(data, mustHeader(t, data))
		if !ok {
			t.Fatal("ok = false，期望 true")
		}
		wantString(t, payload, "dev_type", "800c")
		wantRegions(t, payload)
		wantInt(t, payload, "sj_hour", 7)
	})

	t.Run("非 000c 设备不带区域字段", func(t *testing.T) {
		data := build([2]byte{0x00, 0x0D})
		payload, ok, _ := ParseBeatMatt(data, mustHeader(t, data))
		if !ok {
			t.Fatal("ok = false，期望 true")
		}
		wantString(t, payload, "dev_type", "000d")
		wantMissing(t, payload, "mattress")
		wantMissing(t, payload, "sj_hour")
	})

	t.Run("非扩展心跳返回 nil", func(t *testing.T) {
		plain := newFrame(longAddrType, longAddr, 112).
			autoDeclared().cmd(0x09, 0x02).
			at(longAddrLen+18, 0x00).frame()
		if p, ok, short := ParseBeatMatt(plain, mustHeader(t, plain)); p != nil || ok || short {
			t.Errorf("返回 (%v, %v, %v)，期望 (nil, false, false)", p, ok, short)
		}
	})

	t.Run("短包标记", func(t *testing.T) {
		shortData := newFrame(longAddrType, longAddr, 30).
			autoDeclared().cmd(0x09, 0x02).
			at(longAddrLen+18, extendedMark).frame()
		if _, ok, short := ParseBeatMatt(shortData, mustHeader(t, shortData)); !ok || !short {
			t.Errorf("返回 ok=%v short=%v，期望 true/true", ok, short)
		}
	})
}

// TestParseBeatBed 验证床心跳的全部字段，并锁定 leg_heat_flag 与 back_heat_flag 取同一位的行为。
func TestParseBeatBed(t *testing.T) {
	build := func(flag byte) []byte {
		return newFrame(longAddrType, longAddr, 96).
			autoDeclared().cmd(0x09, 0x02).
			at(longAddrLen+18, extendedMark).
			at(heartbeatDataStart, flag).
			atBytes(heartbeatDataStart+4, 0x00, 0x00, 0x00, 0x07).
			atBytes(heartbeatDataStart+12, []byte("31.5")...).
			atBytes(heartbeatDataStart+26, []byte("121.5")...).
			atBytes(heartbeatDataStart+40, []byte("180")...).
			atBytes(heartbeatDataStart+50, 0x01, 0x00).
			atBytes(heartbeatDataStart+52, 0x00, 0x0C).
			// mode 与 pwmlevel 各 1 字节，按小写十六进制上报。
			at(heartbeatDataStart+54, 0x0A).
			at(heartbeatDataStart+55, 0x64).
			at(heartbeatDataStart+56, 10).
			at(heartbeatDataStart+57, 11).
			at(heartbeatDataStart+58, 12).
			at(heartbeatDataStart+59, 0x01).
			atBytes(heartbeatDataStart+60, 13, 14, 15, 16, 17, 18, 19).
			at(heartbeatDataStart+69, 0x00).
			atBytes(heartbeatDataStart+70, 20, 21, 22, 23, 24, 25, 26).
			frame()
	}

	data := build(0x01)
	payload, ok, short := ParseBeatBed(data, mustHeader(t, data))
	if !ok || short {
		t.Fatalf("返回 ok=%v short=%v，期望 true/false", ok, short)
	}
	wantUint(t, payload, "sysnum", 7)
	wantString(t, payload, "lat", "31.5")
	wantString(t, payload, "lng", "121.5")
	wantString(t, payload, "height", "180")
	wantString(t, payload, "version", "0100")
	wantString(t, payload, "dev_type", "000c")
	wantString(t, payload, "mode", "0a")
	wantString(t, payload, "pwmlevel", "64")
	wantInt(t, payload, "hour", 10)
	wantInt(t, payload, "min", 11)
	wantInt(t, payload, "sec", 12)
	wantString(t, payload, "back_flag", "1")
	wantInt(t, payload, "back_hour", 13)
	wantInt(t, payload, "back_min", 14)
	wantInt(t, payload, "back_sec", 15)
	wantInt(t, payload, "back_hour_set", 16)
	wantInt(t, payload, "back_min_set", 17)
	wantInt(t, payload, "back_temp_set", 18)
	wantInt(t, payload, "back_temp", 19)
	wantString(t, payload, "leg_flag", "0")
	wantInt(t, payload, "leg_hour", 20)
	wantInt(t, payload, "leg_min", 21)
	wantInt(t, payload, "leg_sec", 22)
	wantInt(t, payload, "leg_hour_set", 23)
	wantInt(t, payload, "leg_min_set", 24)
	wantInt(t, payload, "leg_temp_set", 25)
	wantInt(t, payload, "leg_temp", 26)
	wantString(t, payload, "macno", "0862813083763345")
	wantString(t, payload, "mactype", "jump")

	// 两个加热标志都取自首字节的 bit0：仅 bit1 置位时二者仍为 "0"。
	cases := []struct {
		name string
		flag byte
		want string
	}{
		{"仅 bit0 置位", 0x01, "1"},
		{"仅 bit1 置位", 0x02, "0"},
		{"仅 bit7 置位", 0x80, "0"},
		{"全 1", 0xFF, "1"},
		{"全 0", 0x00, "0"},
	}
	for _, c := range cases {
		body := build(c.flag)
		p, ok, _ := ParseBeatBed(body, mustHeader(t, body))
		if !ok {
			t.Fatalf("%s: ok = false", c.name)
		}
		wantString(t, p, "back_heat_flag", c.want)
		wantString(t, p, "leg_heat_flag", c.want)
	}

	t.Run("非扩展心跳返回 nil", func(t *testing.T) {
		plain := newFrame(longAddrType, longAddr, 96).
			autoDeclared().cmd(0x09, 0x02).
			at(longAddrLen+18, 0x00).frame()
		if p, ok, short := ParseBeatBed(plain, mustHeader(t, plain)); p != nil || ok || short {
			t.Errorf("返回 (%v, %v, %v)，期望 (nil, false, false)", p, ok, short)
		}
	})

	t.Run("短包标记", func(t *testing.T) {
		shortData := newFrame(longAddrType, longAddr, 30).
			autoDeclared().cmd(0x09, 0x02).
			at(longAddrLen+18, extendedMark).frame()
		if _, ok, short := ParseBeatBed(shortData, mustHeader(t, shortData)); !ok || !short {
			t.Errorf("返回 ok=%v short=%v，期望 true/true", ok, short)
		}
	})
}

// TestParseModeDefault 验证普通设备模式应答的状态位、档位与低 5 位小时数。
func TestParseModeDefault(t *testing.T) {
	f := newFrame(longAddrType, longAddr, 12).
		autoDeclared().cmd(0x09, 0xC6).
		// 0x05 的 bit0、bit2 为 1；0xAE 的 bit7、bit5 为 1，低 5 位为 14。
		at(18, 0x05).
		at(19, 3).
		at(20, 4).
		at(21, 0xAE).
		at(22, 30).
		at(23, 45)
	data := f.frame()

	payload, short := ParseModeDefault(data, mustHeader(t, data))
	if short {
		t.Errorf("shortPacket = true，期望 false")
	}
	wantString(t, payload, "status", "1")
	wantString(t, payload, "remote_start", "0")
	wantString(t, payload, "remote_close", "1")
	wantInt(t, payload, "mode", 3)
	wantInt(t, payload, "rate", 4)
	wantString(t, payload, "light", "1")
	wantString(t, payload, "sound", "0")
	wantString(t, payload, "gravity", "1")
	wantInt(t, payload, "times", 52245)
	wantString(t, payload, "macno", "0862813083763345")

	t.Run("短包标记", func(t *testing.T) {
		shortData := newFrame(longAddrType, longAddr, 2).autoDeclared().cmd(0x09, 0xC6).frame()
		if _, isShort := ParseModeDefault(shortData, mustHeader(t, shortData)); !isShort {
			t.Error("shortPacket = false，期望 true")
		}
	})
}

// TestParseModeMatt 验证床垫模式应答的加热区域，并锁定 status 被第 3 字节整字节覆盖的行为。
func TestParseModeMatt(t *testing.T) {
	f := newFrame(longAddrType, longAddr, 60).
		autoDeclared().cmd(0x09, 0xC6).
		// 第 1 字节 bit0~bit2 全置位，随后 status 应被第 3 字节覆盖为 9。
		at(18, 0x07).
		at(19, 0x01).
		at(20, 9).
		at(21, 2).
		at(22, 3)
	fillRegions(f, 18+5)
	next := 18 + 5 + len(mattressTitles)*mattRegionSpan
	data := f.at(next, 4).at(next+1, 5).at(next+2, 6).frame()

	payload, short := ParseModeMatt(data, mustHeader(t, data))
	if short {
		t.Errorf("shortPacket = true，期望 false")
	}
	wantString(t, payload, "remote_start", "1")
	wantString(t, payload, "remote_close", "1")
	wantFlags(t, payload, "mattress_flag", []string{"1", "0", "0", "0", "0", "0", "0", "0"})
	// 若沿用第 1 字节的 bit0，此处应为 "1"；实际为整数值 9。
	wantInt(t, payload, "status", 9)
	wantInt(t, payload, "s_min", 2)
	wantInt(t, payload, "s_sec", 3)
	wantRegions(t, payload)
	wantInt(t, payload, "sj_hour", 4)
	wantInt(t, payload, "sj_min", 5)
	wantInt(t, payload, "sj_sec", 6)
	wantString(t, payload, "macno", "0862813083763345")

	t.Run("短包标记", func(t *testing.T) {
		shortData := newFrame(longAddrType, longAddr, 20).autoDeclared().cmd(0x09, 0xC6).frame()
		if _, isShort := ParseModeMatt(shortData, mustHeader(t, shortData)); !isShort {
			t.Error("shortPacket = false，期望 true")
		}
	})
}

// TestParseModeBed 验证床模式应答的全部字段，并锁定 leg_heat_flag 与 back_heat_flag 取同一位的行为。
func TestParseModeBed(t *testing.T) {
	f := newFrame(longAddrType, longAddr, 40).
		autoDeclared().cmd(0x09, 0xC6).
		at(18, 0x07).
		at(19, 0x02).
		at(23, 0x0B).
		at(24, 0x0C).
		at(25, 1).
		at(26, 2).
		at(27, 3).
		at(28, 0x01).
		atBytes(29, 4, 5, 6, 7, 8, 9, 10).
		at(38, 0x00).
		atBytes(39, 11, 12, 13, 14, 15, 16, 17)
	data := f.frame()

	payload, short := ParseModeBed(data, mustHeader(t, data))
	if short {
		t.Errorf("shortPacket = true，期望 false")
	}
	wantString(t, payload, "status", "1")
	wantString(t, payload, "remote_start", "1")
	wantString(t, payload, "remote_close", "1")
	// 首字节 0x02 只有 bit1 置位，两个加热标志都取 bit0，故均为 "0"。
	wantString(t, payload, "back_heat_flag", "0")
	wantString(t, payload, "leg_heat_flag", "0")
	wantString(t, payload, "mode", "0b")
	wantString(t, payload, "pwmlevel", "0c")
	wantInt(t, payload, "hour", 1)
	wantInt(t, payload, "min", 2)
	wantInt(t, payload, "sec", 3)
	wantString(t, payload, "back_flag", "1")
	wantInt(t, payload, "back_hour", 4)
	wantInt(t, payload, "back_min", 5)
	wantInt(t, payload, "back_sec", 6)
	wantInt(t, payload, "back_hour_set", 7)
	wantInt(t, payload, "back_min_set", 8)
	wantInt(t, payload, "back_temp_set", 9)
	wantInt(t, payload, "back_temp", 10)
	wantString(t, payload, "leg_flag", "0")
	wantInt(t, payload, "leg_hour", 11)
	wantInt(t, payload, "leg_min", 12)
	wantInt(t, payload, "leg_sec", 13)
	wantInt(t, payload, "leg_hour_set", 14)
	wantInt(t, payload, "leg_min_set", 15)
	wantInt(t, payload, "leg_temp_set", 16)
	wantInt(t, payload, "leg_temp", 17)
	wantString(t, payload, "macno", "0862813083763345")

	t.Run("短包标记", func(t *testing.T) {
		shortData := newFrame(longAddrType, longAddr, 20).autoDeclared().cmd(0x09, 0xC6).frame()
		if _, isShort := ParseModeBed(shortData, mustHeader(t, shortData)); !isShort {
			t.Error("shortPacket = false，期望 true")
		}
	})
}

// TestParseOnlineReply 验证联机交易应答的子类型分支与各字段偏移。
func TestParseOnlineReply(t *testing.T) {
	t.Run("子类型 1 交易开始", func(t *testing.T) {
		f := newFrame(longAddrType, longAddr, 20).
			autoDeclared().cmd(0x09, 0xC0).
			at(18, 1).
			at(20, 5).
			atBytes(21, 0x00, 0x00, 0x01, 0x00).
			atBytes(25, 0x00, 0x00, 0x02, 0x00)
		data := f.frame()

		before := time.Now().Unix()
		subType, payload, sysnum, short := ParseOnlineReply(data, mustHeader(t, data))
		after := time.Now().Unix()

		if subType != 1 {
			t.Errorf("子类型 = %d，期望 1", subType)
		}
		if sysnum != 256 {
			t.Errorf("sysnum = %d，期望 256", sysnum)
		}
		if short {
			t.Errorf("shortPacket = true，期望 false")
		}
		wantString(t, payload, "macno", "0862813083763345")
		wantUint(t, payload, "sysnum", 256)
		wantUint(t, payload, "macnum", 512)
		wantInt(t, payload, "status", 5)
		wantRecentTime(t, payload, "ctime", before, after)
		wantMissing(t, payload, "money")
	})

	t.Run("子类型 1 短包", func(t *testing.T) {
		f := newFrame(longAddrType, longAddr, 4).
			autoDeclared().cmd(0x09, 0xC0).
			at(18, 1).
			at(20, 7)
		data := f.frame()
		subType, payload, _, short := ParseOnlineReply(data, mustHeader(t, data))
		if subType != 1 || !short {
			t.Errorf("子类型 = %d short = %v，期望 1/true", subType, short)
		}
		wantInt(t, payload, "status", 7)
	})

	t.Run("子类型 2 交易完成", func(t *testing.T) {
		f := newFrame(longAddrType, longAddr, 24).
			autoDeclared().cmd(0x09, 0xC0).
			at(18, 2).
			at(20, 3).
			atBytes(21, 0x00, 0x00, 0x01, 0x02).
			atBytes(25, 0x00, 0x00, 0x03, 0x04).
			at(29, 4).
			atBytes(30, 0x00, 0x00, 0x03, 0xE8).
			atBytes(34, 0x00, 0x00, 0x00, 0x64)
		data := f.frame()

		subType, payload, sysnum, short := ParseOnlineReply(data, mustHeader(t, data))
		if subType != 2 {
			t.Errorf("子类型 = %d，期望 2", subType)
		}
		if sysnum != 258 {
			t.Errorf("sysnum = %d，期望 258", sysnum)
		}
		if short {
			t.Errorf("shortPacket = true，期望 false")
		}
		wantInt(t, payload, "status", 3)
		wantUint(t, payload, "macnum", 772)
		wantInt(t, payload, "type", 4)
		wantUint(t, payload, "money", 1000)
		wantUint(t, payload, "time", 100)
	})

	t.Run("子类型 2 短包", func(t *testing.T) {
		f := newFrame(longAddrType, longAddr, 12).
			autoDeclared().cmd(0x09, 0xC0).
			at(18, 2)
		data := f.frame()
		if _, _, _, short := ParseOnlineReply(data, mustHeader(t, data)); !short {
			t.Error("shortPacket = false，期望 true")
		}
	})

	t.Run("其他子类型不解析字段", func(t *testing.T) {
		f := newFrame(longAddrType, longAddr, 20).
			autoDeclared().cmd(0x09, 0xC0).
			at(18, 3)
		data := f.frame()
		subType, payload, sysnum, short := ParseOnlineReply(data, mustHeader(t, data))
		if subType != 3 || payload != nil || sysnum != 0 || short {
			t.Errorf("返回 (%d, %v, %d, %v)，期望 (3, nil, 0, false)", subType, payload, sysnum, short)
		}
	})

	t.Run("数据域缺失", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 12).autoDeclared().cmd(0x09, 0xC0).frame()
		// 长度未超过 addrLen+10 时直接按短包兜底。
		if subType, payload, sysnum, short := ParseOnlineReply(data[:16], mustHeader(t, data)); subType != 0 || payload != nil || sysnum != 0 || !short {
			t.Errorf("返回 (%d, %v, %d, %v)，期望 (0, nil, 0, true)", subType, payload, sysnum, short)
		}
	})
}

// TestParseOnlineReplyNew 验证新版联机交易应答的子类型 1 分支与系统流水位置。
func TestParseOnlineReplyNew(t *testing.T) {
	t.Run("子类型 1 交易开始", func(t *testing.T) {
		f := newFrame(longAddrType, longAddr, 12).
			autoDeclared().cmd(0x09, 0xC1).
			at(18, 1).
			atBytes(19, 0x00, 0x00, 0x01, 0x02).
			at(23, 0xA3)
		data := f.frame()

		subType, payload, sysnum, short := ParseOnlineReplyNew(data, mustHeader(t, data))
		if subType != 1 || sysnum != 258 {
			t.Errorf("子类型 = %d sysnum = %d，期望 1/258", subType, sysnum)
		}
		if short {
			t.Errorf("shortPacket = true，期望 false")
		}
		wantString(t, payload, "macno", "0862813083763345")
		wantUint32(t, payload, "sysnum", 258)
		// stop_type 按大写十六进制上报。
		wantString(t, payload, "stop_type", "A3")
		wantString(t, payload, "mactype", "stop")
	})

	t.Run("子类型 1 短包", func(t *testing.T) {
		f := newFrame(longAddrType, longAddr, 1).
			autoDeclared().cmd(0x09, 0xC1).
			at(18, 1)
		data := f.frame()
		if _, _, _, short := ParseOnlineReplyNew(data, mustHeader(t, data)); !short {
			t.Error("shortPacket = false，期望 true")
		}
	})

	t.Run("其他子类型不解析字段", func(t *testing.T) {
		f := newFrame(longAddrType, longAddr, 12).
			autoDeclared().cmd(0x09, 0xC1).
			at(18, 2)
		data := f.frame()
		subType, payload, sysnum, short := ParseOnlineReplyNew(data, mustHeader(t, data))
		if subType != 2 || payload != nil || sysnum != 0 || short {
			t.Errorf("返回 (%d, %v, %d, %v)，期望 (2, nil, 0, false)", subType, payload, sysnum, short)
		}
	})

	t.Run("数据域缺失", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 12).autoDeclared().cmd(0x09, 0xC1).frame()
		// 长度等于 addrLen+10 时仍按短包兜底。
		if subType, payload, sysnum, short := ParseOnlineReplyNew(data[:18], mustHeader(t, data)); subType != 0 || payload != nil || sysnum != 0 || !short {
			t.Errorf("返回 (%d, %v, %d, %v)，期望 (0, nil, 0, true)", subType, payload, sysnum, short)
		}
	})
}

// TestParseCheckUpdate 验证升级查询应答仅在数据域首字节为 2 时附带状态与时间戳。
func TestParseCheckUpdate(t *testing.T) {
	t.Run("询问是否可以升级", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 16).
			autoDeclared().cmd(0x09, 0xC2).
			at(18, 2).
			at(27, 5).frame()

		before := time.Now().Unix()
		payload, short := ParseCheckUpdate(data, mustHeader(t, data))
		after := time.Now().Unix()

		if short {
			t.Errorf("shortPacket = true，期望 false")
		}
		wantString(t, payload, "macno", "0862813083763345")
		wantInt(t, payload, "status", 5)
		wantRecentTime(t, payload, "ctime", before, after)
	})

	t.Run("首字节不是 2", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 16).
			autoDeclared().cmd(0x09, 0xC2).
			at(18, 1).frame()
		payload, short := ParseCheckUpdate(data, mustHeader(t, data))
		if short {
			t.Errorf("shortPacket = true，期望 false")
		}
		wantString(t, payload, "macno", "0862813083763345")
		wantMissing(t, payload, "status")
		wantMissing(t, payload, "ctime")
	})

	t.Run("数据域缺失", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 0).autoDeclared().cmd(0x09, 0xC2).frame()
		payload, short := ParseCheckUpdate(data, mustHeader(t, data))
		if short {
			t.Errorf("shortPacket = true，期望 false")
		}
		wantString(t, payload, "macno", "0862813083763345")
		wantMissing(t, payload, "status")
	})

	t.Run("短包标记", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 5).
			autoDeclared().cmd(0x09, 0xC2).
			at(18, 2).frame()
		payload, short := ParseCheckUpdate(data, mustHeader(t, data))
		if !short {
			t.Error("shortPacket = false，期望 true")
		}
		// 状态字节越过报文末尾，按零值兜底。
		wantInt(t, payload, "status", 0)
	})
}

// TestParseUpdate 验证升级应答的标志位与状态字节。
func TestParseUpdate(t *testing.T) {
	data := newFrame(longAddrType, longAddr, 8).
		autoDeclared().cmd(0x09, 0xC3).
		at(18, 1).
		at(19, 2).frame()

	before := time.Now().Unix()
	payload, short := ParseUpdate(data, mustHeader(t, data))
	after := time.Now().Unix()

	if short {
		t.Errorf("shortPacket = true，期望 false")
	}
	wantString(t, payload, "macno", "0862813083763345")
	wantInt(t, payload, "flag", 1)
	wantInt(t, payload, "status", 2)
	wantRecentTime(t, payload, "ctime", before, after)

	// 阈值恰为含 CRC 的最短帧长，只有真被截断的报文才会置短包标记。
	p, isShort := ParseUpdate(data[:19], mustHeader(t, data))
	if !isShort {
		t.Error("shortPacket = false，期望 true")
	}
	wantInt(t, p, "flag", 1)
	wantInt(t, p, "status", 0)
}

// TestParseAmap 验证高德定位上报的状态与经纬度文本。
func TestParseAmap(t *testing.T) {
	data := newFrame(longAddrType, longAddr, 40).
		autoDeclared().cmd(0x09, 0xC8).
		at(18, 1).
		atBytes(19, []byte("31.1234")...).
		atBytes(33, []byte("121.5678")...).
		frame()

	payload, short := ParseAmap(data, mustHeader(t, data))
	if short {
		t.Errorf("shortPacket = true，期望 false")
	}
	wantString(t, payload, "macno", "0862813083763345")
	wantInt(t, payload, "status", 1)
	wantString(t, payload, "lat", "31.1234")
	wantString(t, payload, "lng", "121.5678")

	shortData := newFrame(longAddrType, longAddr, 10).autoDeclared().cmd(0x09, 0xC8).frame()
	if _, isShort := ParseAmap(shortData, mustHeader(t, shortData)); !isShort {
		t.Error("shortPacket = false，期望 true")
	}
}

// TestParsePrescriptionReply 验证处方频率表应答的结果与 1 字节处方编号。
func TestParsePrescriptionReply(t *testing.T) {
	data := newFrame(longAddrType, longAddr, 8).
		autoDeclared().cmd(0x09, 0xCB).
		at(18, 1).
		at(19, 42).frame()

	payload, short := ParsePrescriptionReply(data, mustHeader(t, data))
	if short {
		t.Errorf("shortPacket = true，期望 false")
	}
	wantString(t, payload, "macno", "0862813083763345")
	wantInt(t, payload, "result", 1)
	wantInt(t, payload, "prescription_no", 42)

	// 与 ParseUpdate 相同，阈值等于含 CRC 的最短帧长，只能由截断触发。
	p, isShort := ParsePrescriptionReply(data[:19], mustHeader(t, data))
	if !isShort {
		t.Error("shortPacket = false，期望 true")
	}
	wantInt(t, p, "result", 1)
	wantInt(t, p, "prescription_no", 0)
}

// TestParseDeviceResponse 验证非 09 指令应答的 088A、0084/0004 与默认三个分支。
func TestParseDeviceResponse(t *testing.T) {
	const now int64 = 1700000000

	t.Run("088A 电源上报", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 12).
			autoDeclared().cmd(0x08, 0x8A).
			at(18, 5).
			atBytes(19, 0x01, 0x02).frame()

		save, serverAddr, short := ParseDeviceResponse(data, mustHeader(t, data), now)
		if serverAddr || short {
			t.Errorf("返回 serverAddr=%v short=%v，期望 false/false", serverAddr, short)
		}
		wantString(t, save, "macno", "0862813083763345")
		wantInt64(t, save, "ctime", now)
		wantInt(t, save, "sysnum", 5)
		wantInt(t, save, "times", 258)
	})

	t.Run("088A 短包只保留机号", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 0).
			autoDeclared().cmd(0x08, 0x8A).frame()

		save, serverAddr, short := ParseDeviceResponse(data, mustHeader(t, data), now)
		if serverAddr || !short {
			t.Errorf("返回 serverAddr=%v short=%v，期望 false/true", serverAddr, short)
		}
		wantString(t, save, "macno", "0862813083763345")
		wantInt64(t, save, "ctime", now)
		wantMissing(t, save, "sysnum")
		wantMissing(t, save, "times")
	})

	// 0084 与 0004 共用地址端口上报分支：声明长度减 4 为跨度，前 span-1 字节是地址原文，
	// 跳过 1 字节后取端口；地址不做零截断，尾部 0x00 原样留在字符串里。
	for _, cmd := range [][2]byte{{0x00, 0x84}, {0x00, 0x04}} {
		t.Run("地址端口上报 "+hex.EncodeToString(cmd[:]), func(t *testing.T) {
			data := newFrame(longAddrType, longAddr, 24).
				// 声明长度 19 → 跨度 15，地址占前 14 字节，端口位于 start+15。
				declared(19).cmd(cmd[0], cmd[1]).
				atBytes(18, []byte("10.0.0.99")...).
				atBytes(33, 0x1F, 0x90).frame()

			save, serverAddr, short := ParseDeviceResponse(data, mustHeader(t, data), now)
			if !serverAddr || short {
				t.Errorf("返回 serverAddr=%v short=%v，期望 true/false", serverAddr, short)
			}
			wantString(t, save, "macno", "0862813083763345")
			wantInt64(t, save, "ctime", now)
			wantString(t, save, "server", "10.0.0.99\x00\x00\x00\x00\x00")
			wantInt(t, save, "port", 8080)
		})
	}

	t.Run("地址端口跨度非法", func(t *testing.T) {
		// 声明长度 3 减 4 得负跨度，PHP 同样按短包处理。
		data := newFrame(longAddrType, longAddr, 24).
			declared(3).cmd(0x00, 0x84).frame()
		save, serverAddr, short := ParseDeviceResponse(data, mustHeader(t, data), now)
		if serverAddr || !short {
			t.Errorf("返回 serverAddr=%v short=%v，期望 false/true", serverAddr, short)
		}
		wantMissing(t, save, "server")
		wantMissing(t, save, "port")
	})

	t.Run("地址端口跨度超出报文", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 24).
			declared(200).cmd(0x00, 0x84).frame()
		if _, _, short := ParseDeviceResponse(data, mustHeader(t, data), now); !short {
			t.Error("shortPacket = false，期望 true")
		}
	})

	t.Run("其他指令只写机号与时间", func(t *testing.T) {
		data := newFrame(longAddrType, longAddr, 12).
			autoDeclared().cmd(0x09, 0x10).frame()
		save, serverAddr, short := ParseDeviceResponse(data, mustHeader(t, data), now)
		if serverAddr || short {
			t.Errorf("返回 serverAddr=%v short=%v，期望 false/false", serverAddr, short)
		}
		wantString(t, save, "macno", "0862813083763345")
		wantInt64(t, save, "ctime", now)
		wantMissing(t, save, "sysnum")
		wantMissing(t, save, "server")
	})
}

// TestParsersNeverPanicOnTruncatedData 对每个解析函数喂入 0 至全长度的所有前缀，
// 帧头始终取自完整报文，从而覆盖地址长度与数据长度不一致的最坏情况。
func TestParsersNeverPanicOnTruncatedData(t *testing.T) {
	heartbeat := newFrame(longAddrType, longAddr, 112).
		autoDeclared().cmd(0x09, 0x02).
		at(longAddrLen+18, extendedMark).
		at(heartbeatDataStart, 0x6C).
		atBytes(heartbeatDataStart+52, 0x00, 0x0C)
	fillRegions(heartbeat, heartbeatDataStart+54)

	frames := []struct {
		name string
		data []byte
	}{
		{"登录 09 01", newFrame(longAddrType, longAddr, 60).autoDeclared().cmd(0x09, 0x01).frame()},
		{"短地址登录", newFrame(shortAddrType, shortAddr, 60).autoDeclared().cmd(0x09, 0x01).frame()},
		{"普通心跳 09 02", heartbeat.frame()},
		{"模式应答 09 C6", newFrame(longAddrType, longAddr, 60).autoDeclared().cmd(0x09, 0xC6).frame()},
		{"联机应答 09 C0", newFrame(longAddrType, longAddr, 30).autoDeclared().cmd(0x09, 0xC0).at(18, 2).frame()},
		{"新联机应答 09 C1", newFrame(longAddrType, longAddr, 30).autoDeclared().cmd(0x09, 0xC1).at(18, 1).frame()},
		{"升级查询 09 C2", newFrame(longAddrType, longAddr, 20).autoDeclared().cmd(0x09, 0xC2).at(18, 2).frame()},
		{"升级应答 09 C3", newFrame(longAddrType, longAddr, 20).autoDeclared().cmd(0x09, 0xC3).frame()},
		{"高德定位 09 C8", newFrame(longAddrType, longAddr, 40).autoDeclared().cmd(0x09, 0xC8).frame()},
		{"处方应答 09 CB", newFrame(longAddrType, longAddr, 20).autoDeclared().cmd(0x09, 0xCB).frame()},
		{"电源上报 08 8A", newFrame(longAddrType, longAddr, 20).autoDeclared().cmd(0x08, 0x8A).frame()},
		{"地址端口 00 84", newFrame(longAddrType, longAddr, 40).declared(19).cmd(0x00, 0x84).frame()},
	}

	parsers := []struct {
		name string
		call func([]byte, FrameHeader)
	}{
		{"ParseFrameHeader", func(d []byte, _ FrameHeader) { _, _ = ParseFrameHeader(d) }},
		{"ParseLogon", func(d []byte, h FrameHeader) { ParseLogon(d, h) }},
		{"ParseBeatDefault", func(d []byte, h FrameHeader) { ParseBeatDefault(d, h) }},
		{"ParseBeatMatt", func(d []byte, h FrameHeader) { ParseBeatMatt(d, h) }},
		{"ParseBeatBed", func(d []byte, h FrameHeader) { ParseBeatBed(d, h) }},
		{"ParseModeDefault", func(d []byte, h FrameHeader) { ParseModeDefault(d, h) }},
		{"ParseModeMatt", func(d []byte, h FrameHeader) { ParseModeMatt(d, h) }},
		{"ParseModeBed", func(d []byte, h FrameHeader) { ParseModeBed(d, h) }},
		{"ParseOnlineReply", func(d []byte, h FrameHeader) { ParseOnlineReply(d, h) }},
		{"ParseOnlineReplyNew", func(d []byte, h FrameHeader) { ParseOnlineReplyNew(d, h) }},
		{"ParseCheckUpdate", func(d []byte, h FrameHeader) { ParseCheckUpdate(d, h) }},
		{"ParseUpdate", func(d []byte, h FrameHeader) { ParseUpdate(d, h) }},
		{"ParseAmap", func(d []byte, h FrameHeader) { ParseAmap(d, h) }},
		{"ParsePrescriptionReply", func(d []byte, h FrameHeader) { ParsePrescriptionReply(d, h) }},
		{"ParseDeviceResponse", func(d []byte, h FrameHeader) { ParseDeviceResponse(d, h, 1700000000) }},
	}

	for _, frame := range frames {
		h := mustHeader(t, frame.data)
		for n := 0; n <= len(frame.data); n++ {
			for _, p := range parsers {
				prefix := frame.data[:n]
				// 每个前缀单独捕获 panic，报告出错的函数与长度。
				func() {
					defer func() {
						if r := recover(); r != nil {
							t.Errorf("%s 解析 %s 的前 %d 字节时 panic: %v", p.name, frame.name, n, r)
						}
					}()
					p.call(prefix, h)
				}()
			}
		}
	}
}
