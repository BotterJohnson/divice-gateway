// 本文件定义设备帧头、机号表示与帧头解析，并构造服务端应答帧。
package protocol

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Header 是设备上报帧的固定前导字节 3A A3 00 00 00。
var Header = [5]byte{0x3A, 0xA3, 0x00, 0x00, 0x00}

// 帧布局（字节数）：前导 5 + 地址类型 1 + 机号 AddrLen + 声明长度 2 + 指令 2 + 数据域 + CRC16 2。
// 声明长度从指令开始计数，包含数据域。parser.go 的通用数据域起点为 AddrLen+10。
const (
	// addrTypeIndex 是地址类型字节的下标，PHP 中即 ord($data[5]) 的入参位置。
	addrTypeIndex = 5
	// addrFieldStart 是机号字段的起始下标，前 6 字节为前导加地址类型。
	addrFieldStart = 6
	// headerTrailerLen 是地址字段之后固定要读的字节数：声明长度 2 + 指令 2。
	headerTrailerLen = 4
	// crcLen 是帧尾 CRC16 的字节数。
	crcLen = 2
	// declaredLenSize 是声明长度字段自身的字节数。
	declaredLenSize = 2
)

// IsDeviceFrame 判断报文是否为设备帧：长度大于 10 且前 5 字节等于 Header。
// 阈值 10 = 前导 5 字节 + 地址类型 1 字节 + 最短 2 字节机号 + 声明长度 2 字节，至少需要 1 字节指令（对齐 PHP redisreal.php:16）。
func IsDeviceFrame(data []byte) bool {
	if len(data) <= 10 {
		return false
	}
	for i, want := range Header {
		if data[i] != want {
			return false
		}
	}
	return true
}

// AddrLength 依据帧头第 6 字节（地址类型，data[5]）返回机号字段的字节长度。
// 映射表直接对齐原 PHP gfun::getaddrlength（gfun.php:194-202）；原协议未为各类型值提供枚举名，
// 按固件地址长度约定分为四档：
func AddrLength(b byte) int {
	switch b {
	case 0x01, 0x04, 0x05, 0x06, 0x07, 0x90, 0xFF: // 十进制 1,4,5,6,7,144,255：8 字节长机号（如 0x06 为常见 4G/IoT 设备，16 位十六进制串，保留前导零）
		return 8
	case 0x03: // 4 字节短机号（按无符号大端整数转十进制）
		return 4
	case 0xFE: // 十进制 254：5 字节长机号（10 位大写十六进制串，保留前导零）
		return 5
	default: // 其余地址类型：兼容老式 2 字节短机号（按无符号大端整数转十进制）
		return 2
	}
}

// MacNo 是设备机号，保留 PHP 端"短地址取十进制、长地址取十六进制"的两种文本形态。
// 十进制形态用于数值比较，十六进制形态必须保留前导零，否则 Redis key 与设备表无法对应。
type MacNo struct {
	// Raw 是文本形态：地址不足 5 字节时为无符号十进制（如 "12345"），
	// 否则为保留前导零的大写十六进制（如 "0862813083763345"）。
	Raw string
	// Numeric 表示 Raw 是十进制数值形态，对应 PHP 的 hexdec 结果。
	Numeric bool
	// NumValue 是 Numeric 为真时的数值。
	NumValue uint64
}

// NewMacNo 按地址字段的字节长度解释机号：不足 5 字节转为十进制数值，否则保留大写十六进制文本。
func NewMacNo(addrs []byte) MacNo {
	if len(addrs) == 0 {
		return MacNo{Raw: "0", Numeric: true}
	}
	if len(addrs) < 5 {
		var value uint64
		for _, b := range addrs {
			value = value<<8 | uint64(b)
		}
		return MacNo{Raw: strconv.FormatUint(value, 10), Numeric: true, NumValue: value}
	}
	// 长地址不能转数值：PHP 保留原始十六进制串，前导零参与 key 拼接与设备匹配。
	return MacNo{Raw: strings.ToUpper(hex.EncodeToString(addrs))}
}

// JSONValue 返回写 Redis 与表单编码时使用的值：数值形态给 uint64，文本形态给 string，
// 保证 JSON 序列化结果与 PHP json_encode 完全一致。
func (m MacNo) JSONValue() any {
	if m.Numeric {
		return m.NumValue
	}
	return m.Raw
}

// String 返回日志与 Redis key 拼接使用的文本形态。
func (m MacNo) String() string {
	return m.Raw
}

// FrameHeader 描述一帧设备报文的头部字段，并附带 CRC 与长度自检结果。
type FrameHeader struct {
	// AddrLen 是机号字段字节数，由地址类型字节决定。
	AddrLen int
	// MacNo 是解析出的机号。
	MacNo MacNo
	// PreCmd 是前导与地址字段原文，共 AddrLen+6 字节，应答帧原样回填。
	PreCmd []byte
	// DeclaredLen 是地址后 2 字节的大端声明长度，覆盖指令与数据域。
	DeclaredLen uint16
	// CmdHigh 是指令高字节，对应 PHP 的 data[addrLen+8]。
	CmdHigh byte
	// CmdLow 是指令低字节，对应 PHP 的 data[addrLen+9]。
	CmdLow byte
	// CmdHex 是指令的 4 位大写十六进制文本，如 "09C1"。
	CmdHex string
	// CRCMatch 表示帧尾 CRC16 正确，原业务仅记录异常，定位持久化及心跳合并要求通过。
	CRCMatch bool
	// LenMatch 表示帧长与声明值一致，定位持久化及心跳合并要求通过。
	LenMatch bool
}

// ParseFrameHeader 解析帧头。只有缺少地址类型字节或头部被截断时才返回错误；
// 声明长度不符、CRC 不符只记录在返回值里，不阻断后续解析。
func ParseFrameHeader(data []byte) (FrameHeader, error) {
	var h FrameHeader
	if len(data) <= addrTypeIndex {
		return h, fmt.Errorf("protocol: 报文长度 %d 不足，无法读取地址类型字节", len(data))
	}
	h.AddrLen = AddrLength(data[addrTypeIndex]) // 根据地址类型拿到头帧的位数
	// 读取帧头只要求指令字节完整，帧尾完整性由后续的长度与 CRC 检查记录。
	need := h.AddrLen + addrFieldStart + headerTrailerLen
	if len(data) < need {
		return h, fmt.Errorf("protocol: 报文长度 %d 不足，帧头需要 %d 字节", len(data), need)
	}

	h.MacNo = NewMacNo(data[addrFieldStart : addrFieldStart+h.AddrLen])
	// PreCmd 必须是副本：上层会长期持有帧头，而收包缓冲会被复用。
	h.PreCmd = append([]byte(nil), data[:h.AddrLen+addrFieldStart]...)
	h.DeclaredLen = binary.BigEndian.Uint16(data[h.AddrLen+addrFieldStart:])
	h.CmdHigh = data[h.AddrLen+addrFieldStart+2]
	h.CmdLow = data[h.AddrLen+addrFieldStart+3]
	h.CmdHex = fmt.Sprintf("%02X%02X", h.CmdHigh, h.CmdLow)

	h.CRCMatch = frameCRCMatch(data)
	// 整帧 = 前导与地址 + 声明长度字段 + 声明长度（含指令 2 字节）+ CRC。
	h.LenMatch = len(data) == h.AddrLen+addrFieldStart+declaredLenSize+int(h.DeclaredLen)+crcLen
	return h, nil
}

// frameCRCMatch 检查帧尾的两字节大端 CRC16，无需构造帧头。
func frameCRCMatch(data []byte) bool {
	return len(data) >= crcLen &&
		CRC16(data[:len(data)-crcLen]) == binary.BigEndian.Uint16(data[len(data)-crcLen:])
}

// SplitFrames 按帧头和 CRC16 拆分合包，返回顺序与数据报一致，并复用原报文字节。
// 整包校验通过或无法完整拆分时，返回原报文供调用方按单帧处理。
func SplitFrames(data []byte) [][]byte {
	const minFrameLen = addrFieldStart + 2 + headerTrailerLen + crcLen
	const maxFrames = 16
	const maxSplitPacketLen = 2048
	if len(data) < 2*minFrameLen || len(data) > maxSplitPacketLen || !IsDeviceFrame(data) || frameCRCMatch(data) {
		return [][]byte{data}
	}

	// 限制拆包报文上限与回溯累计校验字节数，防止恶意密集伪帧头放大收包协程 CPU 开销。
	remainingCRCBytes := 4 * int64(len(data))
	valid := func(frame []byte) bool {
		if int64(len(frame)) > remainingCRCBytes {
			remainingCRCBytes = 0
			return false
		}
		remainingCRCBytes -= int64(len(frame))
		if len(frame) < addrFieldStart+AddrLength(frame[addrTypeIndex])+headerTrailerLen+crcLen {
			return false
		}
		h, err := ParseFrameHeader(frame)
		return err == nil && h.CRCMatch
	}

	// 09C6 固件的声明长度可能偏短。遇到数据域中的伪帧头时，继续尝试后续边界。
	var frames [maxFrames][]byte
	var split func(rest []byte, index int) int
	split = func(rest []byte, index int) int {
		if index+1 < maxFrames {
			for start := minFrameLen; start <= len(rest)-minFrameLen && remainingCRCBytes > 0; {
				next := bytes.Index(rest[start:], Header[:])
				if next < 0 || start+next > len(rest)-minFrameLen {
					break
				}
				end := start + next
				part := rest[:end:end]
				if valid(part) {
					if count := split(rest[end:], index+1); count > 0 {
						frames[index] = part
						return count
					}
				}
				start = end + 1
			}
		}
		if index > 0 && valid(rest) {
			frames[index] = rest[:len(rest):len(rest)]
			return index + 1
		}
		return 0
	}
	if count := split(data, 0); count > 0 {
		return frames[:count:count]
	}
	return [][]byte{data}
}

// DelZero 截断到首个 0x00 字节之前并转为文本，对应 Monitor::delzero。
func DelZero(b []byte) string {
	if i := bytes.IndexByte(b, 0); i >= 0 {
		return string(b[:i])
	}
	return string(b)
}

// shanghai 固定使用 Asia/Shanghai：设备时间域按北京时间解析，不能依赖宿主机时区。
var shanghai = func() *time.Location {
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		// 极简镜像可能缺少 tzdata，退化为固定东八区，避免时间域整体偏移。
		return time.FixedZone("CST", 8*60*60)
	}
	return loc
}()

// FormatTimeBytes 把时间格式化为设备使用的时间域：年份 2 字节大端，随后月、日、时、分、秒各 1 字节，
// 与 gfun::gettime 输出的 7 字节一致。
func FormatTimeBytes(t time.Time) [7]byte {
	lt := t.In(shanghai)
	year := lt.Year()
	return [7]byte{
		byte(year >> 8), byte(year),
		byte(int(lt.Month())), byte(lt.Day()),
		byte(lt.Hour()), byte(lt.Minute()), byte(lt.Second()),
	}
}

// HeartbeatStatusWeekdayByte 组合心跳应答的状态字节：高 4 位为设备状态（enable 或空为 0、
// disable 为 1、hidden 为 2），低 4 位为星期（周一 1 至周日 7），对应 Monitor::jump 的处理。
func HeartbeatStatusWeekdayByte(status string, t time.Time) byte {
	var high byte
	switch status {
	case "disable":
		high = 1
	case "hidden":
		high = 2
	default:
		// enable、空值以及无法识别的取值都按启用处理，与 PHP 的 if/elseif 兜底一致。
		high = 0
	}
	weekday := t.In(shanghai).Weekday()
	if weekday == time.Sunday {
		weekday = 7
	}
	return high<<4 | byte(weekday)
}

// BuildLogonReply 构造登录应答：前导与地址 + 00 03 09 01 00 + CRC16。
func BuildLogonReply(preCmd []byte) []byte {
	frame := make([]byte, 0, len(preCmd)+5+crcLen)
	frame = append(frame, preCmd...)
	frame = append(frame,
		0x00, 0x03, // 声明长度：3 字节（指令 2B + 应答状态 1B）
		0x09, 0x01, // 指令：0901 登录应答
		0x00, // 状态：0x00 登录成功（对齐 redisreal.php:158）
	)
	return AppendCRC16(frame)
}

// BuildHeartbeatReply 构造心跳应答：前导与地址 + 00 0B 09 02 01 + 时间 7 字节 + 状态星期 1 字节 + CRC16。
func BuildHeartbeatReply(preCmd []byte, status string, now time.Time) []byte {
	stamp := FormatTimeBytes(now)
	frame := make([]byte, 0, len(preCmd)+5+len(stamp)+1+crcLen)
	frame = append(frame, preCmd...)
	frame = append(frame,
		0x00, 0x0B, // 声明长度：11 字节（指令 2B + 子类型 1B + 时间 7B + 状态星期 1B）
		0x09, 0x02, // 指令：0902 心跳应答
		0x01, // 固定应答子标识（对齐 redisreal.php:255）
	)
	frame = append(frame, stamp[:]...)
	frame = append(frame, HeartbeatStatusWeekdayByte(status, now))
	return AppendCRC16(frame)
}

// BuildOnlineReplyNewAck 确认 09C1 停止通知中的系统流水。原 PHP 将子类型 1 注为“交易开始应答”。
// 前导与地址 + 00 08 09 C1 01 + 系统流水 4 字节大端 + A3 + CRC16。
func BuildOnlineReplyNewAck(preCmd []byte, sysnum uint32) []byte {
	frame := make([]byte, 0, len(preCmd)+6+4+crcLen)
	frame = append(frame, preCmd...)
	frame = append(frame,
		0x00, 0x08, // 声明长度：8 字节（指令 2B + 子类型 1B + 系统流水 4B + 确认码 1B）
		0x09, 0xC1, // 指令：09C1 新版联机交易应答
		0x01, // 子类型 1
	)
	frame = binary.BigEndian.AppendUint32(frame, sysnum)
	frame = append(frame, 0xA3) // 固定确认字节 0xA3（对齐 redisreal.php:310）
	return AppendCRC16(frame)
}
