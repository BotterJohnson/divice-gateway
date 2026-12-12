// 本文件按 redisreal.php 中 Monitor 的各处理方法逐字节解析设备报文，
// 结果统一为可写 Redis、可做表单编码的 map；任意短包都按零值兜底，不会 panic。
package protocol

import (
	"encoding/hex"
	"strings"
	"time"
)

const (
	// payloadBase 是数据域起点相对地址长度的增量：addrLen+10 之后为报文数据域。
	payloadBase = 10
	// extendedMark 是心跳扩展域的识别字节，位于 addrLen+18 处。
	extendedMark = 9
	// heartbeatDataStart 是心跳数据域的固定起点：长地址设备 addrLen 为 8，故 29 = 8+21。
	// PHP 全程用绝对偏移，这里保留同样的取值以贴合原始报文布局。
	heartbeatDataStart = 29
	// beatMinLen 是普通与床垫心跳在 PHP 中的长度告警阈值。
	beatMinLen = 83
	// bedMinLen 是床心跳在 PHP 中的长度告警阈值。
	bedMinLen = 106
	// ExtendedHeartbeatMinLen 是扩展心跳可安全合并的最小报文长度（覆盖普通/床垫 83B 与床 106B）。
	ExtendedHeartbeatMinLen = bedMinLen
	// mattRegionSpan 是单个加热区域的字节跨度：读到温度后用 3 字节补齐。
	mattRegionSpan = 10
	// mattressFlagCount 是位标志数组的长度。
	mattressFlagCount = 8
)

// mattressTitles 是床垫四个加热区域在回调表单中的键名，顺序与设备上报顺序一致。
var mattressTitles = [4]string{"top_left", "lower_left", "top_right", "lower_right"}

// reader 是报文的只读安全视图：越界读取一律返回零值，等价于 PHP 对 substr 结果做零值转换。
type reader struct {
	data []byte
}

// byteAt 返回下标 i 处的字节，越界返回 0。
func (r reader) byteAt(i int) byte {
	if i < 0 || i >= len(r.data) {
		return 0
	}
	return r.data[i]
}

// bytesAt 返回从 i 开始最多 n 字节，越界部分自动截断，与 PHP substr 的容错行为一致。
func (r reader) bytesAt(i, n int) []byte {
	if i < 0 || i >= len(r.data) || n <= 0 {
		return nil
	}
	end := i + n
	if end > len(r.data) || end < i {
		end = len(r.data)
	}
	return r.data[i:end]
}

// hexAt 返回小写十六进制，对应 PHP bin2hex（bin2hex 不转大写）。
func (r reader) hexAt(i, n int) string {
	return hex.EncodeToString(r.bytesAt(i, n))
}

// hexUpperAt 返回大写十六进制，对应 PHP strtoupper(bin2hex(...)) 与 gfun::strtohex。
func (r reader) hexUpperAt(i, n int) string {
	return strings.ToUpper(hex.EncodeToString(r.bytesAt(i, n)))
}

// uintAt 返回从 i 开始最多 n 字节的大端无符号值，对应 PHP hexdec(bin2hex(substr(...)))：
// 短包时按实际可用字节计算，不做补齐移位。
func (r reader) uintAt(i, n int) uint64 {
	var value uint64
	for _, b := range r.bytesAt(i, n) {
		value = value<<8 | uint64(b)
	}
	return value
}

// bitMSB 返回 b 第 n 位（0 为最高位）的 "0"/"1" 文本，对应 PHP 未做 array_reverse 的位拆分。
func bitMSB(b byte, n int) string {
	if n < 0 || n > 7 {
		return "0"
	}
	if b&(1<<(7-n)) != 0 {
		return "1"
	}
	return "0"
}

// bitLSB 返回 b 从低位起第 n 位的 "0"/"1" 文本，对应 PHP array_reverse(str_split(...)) 之后的 index n。
func bitLSB(b byte, n int) string {
	if n < 0 || n > 7 {
		return "0"
	}
	if b&(1<<n) != 0 {
		return "1"
	}
	return "0"
}

// bitsLSB 返回下标 0 为最低位的 8 个位标志，供 PHP 以数组形式上报的字段使用（如 mattress_flag）。
func bitsLSB(b byte) []string {
	flags := make([]string, mattressFlagCount)
	for i := range flags {
		flags[i] = bitLSB(b, i)
	}
	return flags
}

// low5 返回低 5 位数值，对应 PHP bindec(substr($str, -5)) 取得的小时数。
func low5(b byte) int {
	return int(b & 0x1F)
}

// HasExtendedHeartbeat 判断心跳是否带扩展数据域：长度超过 addrLen+18 且该位置为 09。
// 标记随地址长度定位，后续解析仍沿用 PHP 的固定正文偏移 29，对应 8 字节地址布局。
func HasExtendedHeartbeat(data []byte, h FrameHeader) bool {
	index := h.AddrLen + 18
	return len(data) > index && data[index] == extendedMark
}

func hasExtendedHeartbeat(data []byte, h FrameHeader) bool {
	return HasExtendedHeartbeat(data, h)
}

// parseMattressRegions 从 start 起顺序解析四个加热区域，返回区域 map 与解析结束后的偏移，
// 每个区域的字段顺序与 PHP 的 $matt 数组一致（单区 10 字节，对齐 redisreal.php:588-607, 900-919）。
func parseMattressRegions(r reader, start int) (map[string]any, int) {
	regions := make(map[string]any, len(mattressTitles))
	for _, title := range mattressTitles {
		regions[title] = map[string]any{
			"flag":     int(r.byteAt(start)),     // +0: 组合标志（bit0=1 表示开启加热）
			"hour":     int(r.byteAt(start + 1)), // +1: 定时运行剩余小时
			"min":      int(r.byteAt(start + 2)), // +2: 定时运行剩余分钟
			"sec":      int(r.byteAt(start + 3)), // +3: 定时运行剩余秒
			"set_hour": int(r.byteAt(start + 4)), // +4: 设定运行小时
			"set_min":  int(r.byteAt(start + 5)), // +5: 设定运行分钟
			"set_temp": int(r.byteAt(start + 6)), // +6: 设定目标温度
			"temp":     int(r.byteAt(start + 7)), // +7: 实测当前温度（+8..+9 为 2 字节保留）
		}
		// 温度在 start+7，PHP 读完后直接 start += 3（未单独 +1），故整体跨度为 10 字节。
		start += mattRegionSpan
	}
	return regions, start
}

// ParseLogon 解析登录报文（09 01），返回 payload、设备类型 mtype 与是否短包。
// 字段布局（相对数据域起点 start = addrLen+10，总长 46 字节，对齐 redisreal.php:170-185）：
//
//	+0..+3(4B): 设备类型（取后 2 字节小写 hex 为 mtype）
//	+4..+7(4B): 软件版本 rtype | +8..+11(4B): 设备地址 addr | +12..+19(8B): IMEI
//	+20..+25(6B): 保留跳过     | +26..+45(20B): CCID（截断至首个 0x00）
func ParseLogon(data []byte, h FrameHeader) (map[string]any, string, bool) {
	start := h.AddrLen + payloadBase
	// COMPAT: redisreal.php:170-185 按含 CCID 的布局告警并直接取帧尾。
	// 8003 等固件省略 CCID，需先排除 CRC16，并以 IMEI 是否完整判定短包。
	if len(data) >= crcLen && (h.CRCMatch || len(data) == start+26+crcLen) {
		data = data[:len(data)-crcLen]
	}
	r := reader{data: data}
	shortPacket := len(data) < start+20

	mtypeHex := r.hexAt(start, 4) // +0..+3: 4 字节设备类型，取末尾 4 位 hex（后 2 字节）
	mtype := mtypeHex
	if len(mtype) > 4 {
		mtype = mtype[len(mtype)-4:]
	}
	ccid := ""
	// 仅在正文完整覆盖 20 字节 CCID 字段时读取，避免 46B 无 CCID 帧或坏尾回落帧把 CRC/下一帧头误读为 CCID。
	if len(data) >= start+46 {
		ccid = DelZero(r.bytesAt(start+26, 20))
	}
	payload := map[string]any{
		"macno": h.MacNo.JSONValue(),
		"mtype": mtype,
		"rtype": r.uintAt(start+4, 4), // +4..+7: 软件版本号（4B 大端）
		"addr":  r.uintAt(start+8, 4), // +8..+11: 设备地址（4B 大端）
		"imei":  r.hexAt(start+12, 8), // +12..+19: 模块 IMEI（8B 小写 hex）；+20..+25 跳过 6B 保留
		"ccid":  ccid,                 // +26..+45: SIM 卡 CCID（20B ASCII，遇 0x00 截断）
	}
	return payload, mtype, shortPacket
}

// ParseBeatDefault 解析普通设备心跳（09 02），字段对齐 Monitor::updatebeat（redisreal.php:650-715）。
// 数据域偏移 8 处（addrLen+18）不是 0x09 时视为非扩展心跳，返回 nil（PHP 同样不写缓存）。
func ParseBeatDefault(data []byte, h FrameHeader) (map[string]any, bool, bool) {
	if !hasExtendedHeartbeat(data, h) {
		return nil, false, false
	}
	r := reader{data: data}
	start := heartbeatDataStart // 固定偏移 29（对齐 PHP）
	shortPacket := len(data) < beatMinLen

	// +3: 设备外设开关字节（未做 array_reverse：bit7=灯光, bit6=声音, bit5=重力）
	deviceStatus := r.byteAt(start + 3)
	// +8 跳过 1B 备用；+9..+11 为剩余运行时间（时/分/秒）
	hour := int(r.byteAt(start + 9))
	minute := int(r.byteAt(start + 10))
	second := int(r.byteAt(start + 11))

	payload := map[string]any{
		// +0: 控制状态（0可扫码停止中/1付费运行中/2店长模式/3试用模式/4个人模式/5故障）
		"status": int(r.byteAt(start)),
		// +1: 运行模式（0关机/1待机/2睡眠/3瘦身/4健身/5手动）
		"model":    int(r.byteAt(start + 1)),
		"speed":    int(r.byteAt(start + 2)),         // +2: 速度档位（0-255）
		"light":    bitMSB(deviceStatus, 0),          // +3 bit7: 灯光开关
		"sound":    bitMSB(deviceStatus, 1),          // +3 bit6: 声音开关
		"gravity":  bitMSB(deviceStatus, 2),          // +3 bit5: 重力开关
		"sysnum":   r.uintAt(start+4, 4),             // +4..+7: 当前系统交易流水（4B 大端）
		"times":    hour*3600 + minute*60 + second,   // +9..+11 换算为总秒数
		"lat":      DelZero(r.bytesAt(start+12, 14)), // +12..+25: 纬度（14B ASCII，遇 0x00 截断）
		"lng":      DelZero(r.bytesAt(start+26, 14)), // +26..+39: 经度（14B ASCII）；+40..+49 跳过 10B 保留
		"version":  r.hexAt(start+50, 2),             // +50..+51: 固件版本号（2B 小写 hex）
		"dev_type": r.hexAt(start+52, 2),             // +52..+53: 设备类型码（2B 小写 hex）
		"macno":    h.MacNo.JSONValue(),
		"mactype":  "jump",
	}
	return payload, true, shortPacket
}

// ParseBeatMatt 解析床垫心跳（09 02），字段对齐 Monitor::updatebeat_matt（redisreal.php:552-618）。
// 仅当设备类型为 000c/800c 时才继续解析四个加热区域（+54..+93）与 48 小时定时字段（+94..+96）。
func ParseBeatMatt(data []byte, h FrameHeader) (map[string]any, bool, bool) {
	if !hasExtendedHeartbeat(data, h) {
		return nil, false, false
	}
	r := reader{data: data}
	start := heartbeatDataStart // 固定偏移 29（对齐 PHP）
	// 沿用 PHP 的告警阈值，只覆盖基础字段至 dev_type。四区及定时缺字节时由 reader 返回零值。
	shortPacket := len(data) < beatMinLen
	devType := r.hexAt(start+52, 2) // +52..+53: 设备类型码（2B 小写 hex）

	payload := map[string]any{
		"mattress_flag": bitsLSB(r.byteAt(start)),         // +0: 床垫标志位数组（LSB 在前，index 0 为 bit0）
		"status":        int(r.byteAt(start + 1)),         // +1: 组合标志（bit0=1 表示杀菌/除螨/祛湿/消毒运行中）
		"s_min":         int(r.byteAt(start + 2)),         // +2: 杀菌除螨运行分钟（0-9）
		"s_sec":         int(r.byteAt(start + 3)),         // +3: 杀菌除螨运行秒（0-59）
		"sysnum":        r.uintAt(start+4, 4),             // +4..+7: 系统流水（4B 大端）；+8..+11 跳过 4B 备用设备流水
		"lat":           DelZero(r.bytesAt(start+12, 14)), // +12..+25: 纬度（14B）
		"lng":           DelZero(r.bytesAt(start+26, 14)), // +26..+39: 经度（14B）；+40..+49 跳过 10B 保留
		"version":       r.hexAt(start+50, 2),             // +50..+51: 固件版本号（2B 小写 hex）
		"dev_type":      devType,                          // +52..+53: 设备类型码
		"macno":         h.MacNo.JSONValue(),
		"mactype":       "jump",
	}
	if devType == "000c" || devType == "800c" {
		regions, next := parseMattressRegions(r, start+54) // +54..+93: 4 个加热区 × 10B
		payload["mattress"] = regions
		payload["sj_hour"] = int(r.byteAt(next))    // +94: 48 小时定时运行小时
		payload["sj_min"] = int(r.byteAt(next + 1)) // +95: 48 小时定时运行分钟
		payload["sj_sec"] = int(r.byteAt(next + 2)) // +96: 48 小时定时运行秒
	}
	return payload, true, shortPacket
}

// ParseBeatBed 解析智能床心跳（09 02），字段对齐 Monitor::updatebeat_bed（redisreal.php:442-521）。
// 保留 PHP 原样行为：back_heat_flag 与 leg_heat_flag 都取同一字节（+0）的 bit0。
func ParseBeatBed(data []byte, h FrameHeader) (map[string]any, bool, bool) {
	if !hasExtendedHeartbeat(data, h) {
		return nil, false, false
	}
	r := reader{data: data}
	start := heartbeatDataStart // 固定偏移 29（对齐 PHP）
	shortPacket := len(data) < bedMinLen

	flag := r.byteAt(start)          // +0: 加热总标志字节（+1..+3 跳过 3B 保留）
	backFlag := r.byteAt(start + 59) // +59: 背部加热标志（bit0=1 开启加热）
	legFlag := r.byteAt(start + 69)  // +69: 腿部加热标志（+67..+68 跳过 2B 保留）

	payload := map[string]any{
		"back_heat_flag": bitLSB(flag, 0), // +0 bit0: 背部加热总开关
		// TODO: 待与设备固件核实，leg_heat_flag 很可能应取 bit1，此处先保留 PHP 现有行为。
		"leg_heat_flag": bitLSB(flag, 0),                  // +0 bit0: 腿部加热总开关（沿用 PHP）
		"sysnum":        r.uintAt(start+4, 4),             // +4..+7: 系统流水（4B）；+8..+11 跳过 4B 备用
		"lat":           DelZero(r.bytesAt(start+12, 14)), // +12..+25: 纬度（14B）
		"lng":           DelZero(r.bytesAt(start+26, 14)), // +26..+39: 经度（14B）
		"height":        DelZero(r.bytesAt(start+40, 10)), // +40..+49: 高度（10B）
		"version":       r.hexAt(start+50, 2),             // +50..+51: 固件版本号（2B 小写 hex）
		"dev_type":      r.hexAt(start+52, 2),             // +52..+53: 设备类型码（2B 小写 hex）
		"mode":          r.hexAt(start+54, 1),             // +54: 运行模式（00关机/01待机/02睡眠/05手动）
		"pwmlevel":      r.hexAt(start+55, 1),             // +55: 运行档位（00-ff）
		"hour":          int(r.byteAt(start + 56)),        // +56: 主定时小时
		"min":           int(r.byteAt(start + 57)),        // +57: 主定时分钟
		"sec":           int(r.byteAt(start + 58)),        // +58: 主定时秒
		"back_flag":     bitLSB(backFlag, 0),              // +59 bit0: 背部加热运行开关
		"back_hour":     int(r.byteAt(start + 60)),        // +60: 背部定时运行小时
		"back_min":      int(r.byteAt(start + 61)),        // +61: 背部定时运行分钟
		"back_sec":      int(r.byteAt(start + 62)),        // +62: 背部定时运行秒
		"back_hour_set": int(r.byteAt(start + 63)),        // +63: 背部设定小时
		"back_min_set":  int(r.byteAt(start + 64)),        // +64: 背部设定分钟
		"back_temp_set": int(r.byteAt(start + 65)),        // +65: 背部设定温度
		"back_temp":     int(r.byteAt(start + 66)),        // +66: 背部实测温度（+67..+68 跳过 2B 保留）
		"leg_flag":      bitLSB(legFlag, 0),               // +69 bit0: 腿部加热运行开关
		"leg_hour":      int(r.byteAt(start + 70)),        // +70: 腿部定时运行小时
		"leg_min":       int(r.byteAt(start + 71)),        // +71: 腿部定时运行分钟
		"leg_sec":       int(r.byteAt(start + 72)),        // +72: 腿部定时运行秒
		"leg_hour_set":  int(r.byteAt(start + 73)),        // +73: 腿部设定小时
		"leg_min_set":   int(r.byteAt(start + 74)),        // +74: 腿部设定分钟
		"leg_temp_set":  int(r.byteAt(start + 75)),        // +75: 腿部设定温度
		"leg_temp":      int(r.byteAt(start + 76)),        // +76: 腿部实测温度（+77..+78 跳过 2B 保留）
		"macno":         h.MacNo.JSONValue(),
		"mactype":       "jump",
	}
	return payload, true, shortPacket
}

// ParseModeDefault 解析普通设备模式应答（09 C6），字段对齐 Monitor::mode（redisreal.php:815-852）。
func ParseModeDefault(data []byte, h FrameHeader) (map[string]any, bool) {
	r := reader{data: data}
	start := h.AddrLen + payloadBase
	shortPacket := len(data) < start+6 // 最少 6 字节数据域（+0..+5）

	status := r.byteAt(start) // +0: 状态位字节（LSB 在前：bit0=status, bit1=remote_start, bit2=remote_close）
	// +3: 高 3 位（bit7..bit5）为灯光/声音/重力开关，低 5 位（bit4..bit0）为剩余小时数
	flags := r.byteAt(start + 3)
	hour := low5(flags)
	minute := int(r.byteAt(start + 4)) // +4: 剩余分钟
	second := int(r.byteAt(start + 5)) // +5: 剩余秒

	payload := map[string]any{
		"macno":        h.MacNo.JSONValue(),
		"status":       bitLSB(status, 0),              // +0 bit0: 设备运行状态
		"remote_start": bitLSB(status, 1),              // +0 bit1: 远程启动标志
		"remote_close": bitLSB(status, 2),              // +0 bit2: 远程关闭标志
		"mode":         int(r.byteAt(start + 1)),       // +1: 运行模式
		"rate":         int(r.byteAt(start + 2)),       // +2: 频率/档位
		"times":        hour*3600 + minute*60 + second, // +3低5位/+4/+5 换算总秒数
		"light":        bitMSB(flags, 0),               // +3 bit7: 灯光开关
		"sound":        bitMSB(flags, 1),               // +3 bit6: 声音开关
		"gravity":      bitMSB(flags, 2),               // +3 bit5: 重力开关
	}
	return payload, shortPacket
}

// ParseModeMatt 解析床垫模式应答（09 C6），字段对齐 Monitor::mode_matt（redisreal.php:873-929）。
// 保留 PHP 原样行为：status 先取第 1 字节 bit0，随后又被第 3 字节（+2）的整字节数值覆盖。
func ParseModeMatt(data []byte, h FrameHeader) (map[string]any, bool) {
	r := reader{data: data}
	start := h.AddrLen + payloadBase
	shortPacket := len(data) < start+48 // 头部 5B + 4 区 × 10B + 48h 定时 3B = 48B

	status := r.byteAt(start)                         // +0: 远程启停标志字节
	regions, next := parseMattressRegions(r, start+5) // +5..+44: 4 个加热区 × 10B

	payload := map[string]any{
		"macno":         h.MacNo.JSONValue(),
		"remote_start":  bitLSB(status, 1),            // +0 bit1: 远程启动标志
		"remote_close":  bitLSB(status, 2),            // +0 bit2: 远程关闭标志
		"mattress_flag": bitsLSB(r.byteAt(start + 1)), // +1: 床垫标志位数组（LSB 在前）
		// TODO: 待核实原 PHP 意图：这里用第 3 字节（+2）的整字节数值覆盖了上面 status 的 bit0 结果。
		"status":   int(r.byteAt(start + 2)), // +2: 杀菌/除螨/祛湿/消毒运行标志
		"s_min":    int(r.byteAt(start + 3)), // +3: 杀菌除螨分钟
		"s_sec":    int(r.byteAt(start + 4)), // +4: 杀菌除螨秒
		"mattress": regions,                  // +5..+44: 四区加热数据
		"sj_hour":  int(r.byteAt(next)),      // +45: 48 小时定时运行小时
		"sj_min":   int(r.byteAt(next + 1)),  // +46: 48 小时定时运行分钟
		"sj_sec":   int(r.byteAt(next + 2)),  // +47: 48 小时定时运行秒
	}
	return payload, shortPacket
}

// ParseModeBed 解析智能床模式应答（09 C6），字段对齐 Monitor::mode_bed（redisreal.php:950-1020）。
// 保留 PHP 原样行为：leg_heat_flag 取的是 bit0（与 back_heat_flag 同一个位）。
func ParseModeBed(data []byte, h FrameHeader) (map[string]any, bool) {
	r := reader{data: data}
	start := h.AddrLen + payloadBase
	// 沿用 PHP 的整段长度阈值 32B。实际读取的最后一个字段是偏移 27 处的腿部温度（+28..+31 为保留）。
	shortPacket := len(data) < start+32

	status := r.byteAt(start)        // +0: 运行与远程启停状态字节
	flag := r.byteAt(start + 1)      // +1: 加热总标志字节（+2..+4 跳过 3B 保留）
	backFlag := r.byteAt(start + 10) // +10: 背部加热运行标志
	legFlag := r.byteAt(start + 20)  // +20: 腿部加热运行标志（+18..+19 跳过 2B 保留）

	payload := map[string]any{
		"macno":          h.MacNo.JSONValue(),
		"status":         bitLSB(status, 0), // +0 bit0: 设备运行状态
		"remote_start":   bitLSB(status, 1), // +0 bit1: 远程启动标志
		"remote_close":   bitLSB(status, 2), // +0 bit2: 远程关闭标志
		"back_heat_flag": bitLSB(flag, 0),   // +1 bit0: 背部加热总开关
		// TODO: 待与设备固件核实，leg_heat_flag 很可能应取 bit1，此处先保留 PHP 现有行为。
		"leg_heat_flag": bitLSB(flag, 0),           // +1 bit0: 腿部加热总开关（沿用 PHP）
		"mode":          r.hexAt(start+5, 1),       // +5: 运行模式（00关机/01待机/02睡眠/05手动）
		"pwmlevel":      r.hexAt(start+6, 1),       // +6: 运行档位（00-ff）
		"hour":          int(r.byteAt(start + 7)),  // +7: 主定时小时
		"min":           int(r.byteAt(start + 8)),  // +8: 主定时分钟
		"sec":           int(r.byteAt(start + 9)),  // +9: 主定时秒
		"back_flag":     bitLSB(backFlag, 0),       // +10 bit0: 背部加热运行开关
		"back_hour":     int(r.byteAt(start + 11)), // +11: 背部定时运行小时
		"back_min":      int(r.byteAt(start + 12)), // +12: 背部定时运行分钟
		"back_sec":      int(r.byteAt(start + 13)), // +13: 背部定时运行秒
		"back_hour_set": int(r.byteAt(start + 14)), // +14: 背部设定小时
		"back_min_set":  int(r.byteAt(start + 15)), // +15: 背部设定分钟
		"back_temp_set": int(r.byteAt(start + 16)), // +16: 背部设定温度
		"back_temp":     int(r.byteAt(start + 17)), // +17: 背部实测温度（+18..+19 跳过 2B 保留）
		"leg_flag":      bitLSB(legFlag, 0),        // +20 bit0: 腿部加热运行开关
		"leg_hour":      int(r.byteAt(start + 21)), // +21: 腿部定时运行小时
		"leg_min":       int(r.byteAt(start + 22)), // +22: 腿部定时运行分钟
		"leg_sec":       int(r.byteAt(start + 23)), // +23: 腿部定时运行秒
		"leg_hour_set":  int(r.byteAt(start + 24)), // +24: 腿部设定小时
		"leg_min_set":   int(r.byteAt(start + 25)), // +25: 腿部设定分钟
		"leg_temp_set":  int(r.byteAt(start + 26)), // +26: 腿部设定温度
		"leg_temp":      int(r.byteAt(start + 27)), // +27: 腿部实测温度（+28..+29 跳过 2B 保留）
	}
	return payload, shortPacket
}

// ParseOnlineReply 解析联机交易应答（09 C0），返回子类型、payload、系统流水与是否短包（对齐 redisreal.php:326-439）。
// 子类型 1 为交易开始（最短 addrLen+21 字节），2 为交易完成（最短 addrLen+30 字节）；其他子类型返回 nil。
func ParseOnlineReply(data []byte, h FrameHeader) (byte, map[string]any, uint64, bool) {
	if len(data) <= h.AddrLen+payloadBase {
		return 0, nil, 0, true
	}
	r := reader{data: data}
	subType := data[h.AddrLen+payloadBase] // addrLen+10: 子类型（1=交易开始, 2=交易完成）
	// addrLen+11 跳过 1B 保留，addrLen+12 为状态字节，addrLen+13 起为系统与设备流水。
	sysnum := r.uintAt(h.AddrLen+13, 4) // addrLen+13..+16: 系统交易流水（4B 大端）

	payload := map[string]any{
		"macno":  h.MacNo.JSONValue(),
		"sysnum": sysnum,
		"macnum": r.uintAt(h.AddrLen+17, 4),     // addrLen+17..+20: 设备交易流水（4B 大端）
		"status": int(r.byteAt(h.AddrLen + 12)), // addrLen+12: 交易执行状态字节
		"ctime":  time.Now().Unix(),
	}
	switch subType {
	case 1: // 交易开始应答（含 sysnum + macnum，共至 addrLen+21）
		return subType, payload, sysnum, len(data) < h.AddrLen+21
	case 2: // 交易完成应答（追加 type 1B + money 4B + time 4B，共至 addrLen+30）
		payload["type"] = int(r.byteAt(h.AddrLen + 21)) // addrLen+21: 交易类型
		payload["money"] = r.uintAt(h.AddrLen+22, 4)    // addrLen+22..+25: 交易金额（4B 大端）
		payload["time"] = r.uintAt(h.AddrLen+26, 4)     // addrLen+26..+29: 运行时长（4B 大端）
		return subType, payload, sysnum, len(data) < h.AddrLen+30
	}
	return subType, nil, 0, false
}

// ParseOnlineReplyNew 解析新版联机交易应答（09 C1），返回子类型、payload、系统流水与是否短包（对齐 redisreal.php:268-324）。
// 只有子类型 1 产生应答。PHP 源码称其为“交易开始应答”，实际按停止通知处理，mactype 固定为 "stop"。
func ParseOnlineReplyNew(data []byte, h FrameHeader) (byte, map[string]any, uint32, bool) {
	if len(data) <= h.AddrLen+payloadBase {
		return 0, nil, 0, true
	}
	r := reader{data: data}
	subType := data[h.AddrLen+payloadBase] // addrLen+10: 子类型（仅处理 1）
	if subType != 1 {
		return subType, nil, 0, false
	}

	sysnum := uint32(r.uintAt(h.AddrLen+11, 4)) // addrLen+11..+14: 系统交易流水（4B 大端）
	payload := map[string]any{
		"macno":     h.MacNo.JSONValue(),
		"sysnum":    sysnum,
		"stop_type": r.hexUpperAt(h.AddrLen+15, 1), // addrLen+15: 停止类型码（1B 大写 hex）
		"mactype":   "stop",
	}
	return subType, payload, sysnum, len(data) < h.AddrLen+16 // 共至 addrLen+16
}

// ParseCheckUpdate 解析升级查询应答（09 C2），字段对齐 Monitor::check_update（redisreal.php:746-782）。
// 仅当数据域首字节为 2（询问是否可以升级）时才带状态（偏移 +9）与时间戳；其余情况仍返回仅含 macno 的记录。
func ParseCheckUpdate(data []byte, h FrameHeader) (map[string]any, bool) {
	r := reader{data: data}
	start := h.AddrLen + payloadBase
	payload := map[string]any{"macno": h.MacNo.JSONValue()}
	if len(data) <= start || data[start] != 2 { // +0 == 2 表示设备询问是否可升级
		return payload, false
	}
	payload["status"] = int(r.byteAt(start + 9)) // +9: 升级准备状态（+1..+8 跳过 8B）
	payload["ctime"] = time.Now().Unix()
	return payload, len(data) < start+10
}

// ParseUpdate 解析升级应答（09 C3），字段对齐 Monitor::update（redisreal.php:784-813）。
func ParseUpdate(data []byte, h FrameHeader) (map[string]any, bool) {
	r := reader{data: data}
	start := h.AddrLen + payloadBase
	payload := map[string]any{
		"macno":  h.MacNo.JSONValue(),
		"flag":   int(r.byteAt(start)),     // +0: 升级阶段标识
		"status": int(r.byteAt(start + 1)), // +1: 升级结果状态
		"ctime":  time.Now().Unix(),
	}
	return payload, len(data) < start+2
}

// ParseAmap 解析高德定位上报（09 C8），字段对齐 Monitor::amap（redisreal.php:1042-1073）。
func ParseAmap(data []byte, h FrameHeader) (map[string]any, bool) {
	r := reader{data: data}
	start := h.AddrLen + payloadBase
	payload := map[string]any{
		"macno":  h.MacNo.JSONValue(),
		"status": int(r.byteAt(start)),             // +0: 定位状态字节
		"lat":    DelZero(r.bytesAt(start+1, 14)),  // +1..+14: 纬度（14B ASCII，遇 0x00 截断）
		"lng":    DelZero(r.bytesAt(start+15, 14)), // +15..+28: 经度（14B ASCII，遇 0x00 截断）
	}
	return payload, len(data) < start+29 // 1B status + 14B lat + 14B lng = 29B
}

// ParsePrescriptionReply 解析处方频率表应答（09 CB），字段对齐 Monitor::prescription_reply（redisreal.php:1171-1201）。
// 处方编号为 1 字节：实测设备与请求表一致，文档中的 2 字节是笔误。
func ParsePrescriptionReply(data []byte, h FrameHeader) (map[string]any, bool) {
	r := reader{data: data}
	start := h.AddrLen + payloadBase
	payload := map[string]any{
		"macno": h.MacNo.JSONValue(),
		// +0: 命令标识（0x01成功/0x02CRC错误/0x03段数非法/0x04长度不符/0x05版本不支持/0x06频率超范围）
		"result":          int(r.byteAt(start)),
		"prescription_no": int(r.byteAt(start + 1)), // +1: 处方编号（1B）
	}
	return payload, len(data) < start+2
}

// ParseDeviceResponse 解析设备对服务端下发的应答（非 09 指令），字段对齐 Monitor::index（redisreal.php:92-137）。
// 返回 save、是否为服务端地址端口上报（0084/0004）以及是否短包；短包时 save 只保留机号与时间戳。
func ParseDeviceResponse(data []byte, h FrameHeader, now int64) (map[string]any, bool, bool) {
	r := reader{data: data}
	save := map[string]any{
		"macno": h.MacNo.JSONValue(),
		"ctime": now,
	}

	switch com := r.hexUpperAt(h.AddrLen+8, 2); com { // addrLen+8..+9: 2 字节应答指令码
	case "088A": // 电源/时长上报应答（最短 addrLen+13 字节）
		if len(data) < h.AddrLen+13 {
			return save, false, true
		}
		save["sysnum"] = int(r.byteAt(h.AddrLen + 10)) // addrLen+10: 1B 系统流水
		save["times"] = int(r.uintAt(h.AddrLen+11, 2)) // addrLen+11..+12: 2B 大端时长
	case "0084", "0004": // 设备上报当前配置的服务器地址与端口
		start := h.AddrLen + payloadBase
		// 该分支沿用 PHP 的算式：声明长度（addrLen+6..+7）减 4（指令 2B + 端口 2B）作为地址区跨度，
		// 减 1 去掉结尾分隔/零字节后作为 server，紧随地址区后的 2 字节为端口。
		span := int(r.uintAt(h.AddrLen+6, 2)) - 4
		if span < 1 || len(data) < start+span+crcLen {
			return save, false, true
		}
		save["server"] = string(r.bytesAt(start, span-1)) // 服务器地址原文（保留原始字节）
		save["port"] = int(r.uintAt(start+span, 2))       // 2B 大端端口号
		return save, true, false
	}
	return save, false, false
}
