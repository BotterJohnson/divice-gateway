# RedisYun 协议指令与字段映射手册

见[设备定位 2.0 协议](设备定位2.0协议.md)，含下发、回调及四组 09CC 校验向量。

本文档是 `internal/redisyun` 设备 UDP 协议的速查手册：帧结构、字段偏移、指令分派、Redis 键与回调目标，全部以 Go 源码为准。

行为差异与 PHP 兼容性取舍见 [RedisYun PHP 兼容性差异](redisyun-php-compat.md)，部署与配置见 [RedisYun 配置与维护手册](redisyun-configuration.md)。

---

## 一、通用帧结构与帧头字段

### 1.1 整帧字节布局

帧头解析入口为 [ParseFrameHeader](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/frame.go#L128-L154)，常量定义见 [frame.go:19-30](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/frame.go#L19-L30)。

| 帧内偏移（0 起） | 长度 | 内容 | 说明 |
|---|---|---|---|
| `0..4` | 5 | 前导 `3A A3 00 00 00` | 常量 `Header`，5 字节全等才认作设备帧 |
| `5` | 1 | 地址类型 `AddrLength` 入参 | 即 PHP 的 `ord($data[5])`，决定机号字节数 |
| `6 .. 6+AddrLen-1` | `AddrLen` | 机号 `macno` | 2 / 4 / 5 / 8 字节，见 1.2 |
| `6+AddrLen .. 7+AddrLen` | 2 | 声明长度（大端 uint16） | 从指令码起算，等于 `2 + 数据域长度` |
| `8+AddrLen .. 9+AddrLen` | 2 | 指令码（高字节 + 低字节） | 如 `09 01`、`09 C1`、`08 8A` |
| `10+AddrLen ..` | `DeclaredLen-2` | 数据域 | 各指令自定义，见第四章 |
| 末 2 字节 | 2 | CRC16（大端） | 覆盖除末 2 字节外的全部字节 |

三条可用于排障的等价关系：

- 数据域起点（帧内偏移）= `AddrLen + 10`（代码常量 `payloadBase = 10`）。
- 整帧长度 = `AddrLen + 6 + 2 + DeclaredLen + 2`（`LenMatch` 的判定式）。
- 命令字位置 = `AddrLen + 8 / +9`，与"数据域起点减 2"一致。

设备帧识别条件为"长度 > 10 且前 5 字节等于前导"（[IsDeviceFrame](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/frame.go#L34-L44)）。长度阈值 10 = 前导 5 + 地址类型 1 + 最短机号 2 + 声明长度 2。

### 1.2 地址类型字节 → 机号长度（4 档）

映射表对齐原 PHP `gfun::getaddrlength`，见 [AddrLength](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/frame.go#L49-L60)。

| 地址类型 `data[5]` | `AddrLen` | 机号文本形态 | 典型设备 |
|---|---|---|---|
| `0x01`、`0x04`、`0x05`、`0x06`、`0x07`、`0x90`、`0xFF` | 8 | 16 位大写十六进制，**保留前导零** | 线上 4G/IoT 主力（`0x06` 最常见） |
| `0x03` | 4 | 无符号大端整数转十进制 | 早期短地址机型 |
| `0xFE`（十进制 254） | 5 | 10 位大写十六进制，保留前导零 | 5 字节长地址机型 |
| 其他（默认） | 2 | 无符号大端整数转十进制 | 老式 2 字节短地址机型 |

### 1.3 机号 `macno` 的短/长格式规则

[MacNo](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/frame.go#L62-L102) 保留 PHP 的两种文本形态，判据是机号字节数是否小于 5：

| 机号字节数 | 文本形态 `Raw` | 写 Redis / 表单时的类型 `JSONValue` | 示例 |
|---|---|---|---|
| 2、4 字节 | 十进制字符串（不做补零） | `uint64` | `AddrLen=4`、字节 `00 00 30 39` → `12345` |
| 5、8 字节 | 大写十六进制字符串，**前导零必须保留** | `string` | `08 66 66 30 67 14 06 22` → `"0866663067140622"` |

前导零一旦丢失，`<macno>:COM`、`<macno>:jump`、`<macno>_mtype` 等键都会与设备表对不上，排障时先确认机号文本长度是否为 16 位。

### 1.4 声明长度、指令码、数据域、CRC16

- **声明长度**：`DeclaredLen` 从指令码开始数，包含指令 2 字节，不含声明长度自身与 CRC。短包设备常把 `00 1C`（28 = 指令 2 + 数据 26）写全，但实际数据域被截断，此时 `LenMatch=false`。
- **指令码**：`CmdHigh`/`CmdLow` 组合成 4 位大写十六进制文本 `CmdHex`（如 `09C1`）。`CmdHigh == 0x09` 表示设备主动上报，其余为设备对平台下发指令的应答（[handler.go:132-136](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L132-L136)）。
- **CRC16**：初值 `0xA1EC`、多项式 `0x1021`、MSB-first、输入输出均不反转、无最终异或，结果以大端 2 字节附在帧尾（[crc.go:6-55](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/crc.go#L6-L55)）。与常见 CRC-16/CCITT-FALSE 的唯一差别是初值（`0xA1EC` 而非 `0xFFFF`），直接用现成 CCITT-FALSE 实现校验会全部不符。
- **旧协议校验通常不阻断**（`09CC` 必须通过长度和 CRC16 校验）。旧包长度或 CRC 不符时，[处理器](../internal/redisyun/handler/handler.go)照常处理，并计入 `LenMismatches` / `CRCMismatches` 指标与限流日志；经过校验的 `09CC` 帧由 `handler.go` 直接分派，不写 `:COM`、不回 ACK。

### 1.5 服务端应答帧结构

只有三条指令回包，构造代码在 [frame.go:206-246](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/frame.go#L206-L246)。

| 应答指令 | 帧内容（`PreCmd` 之后） | 声明长度 | 整帧长度 |
|---|---|---|---|
| `0901` 登录应答 | `00 03` + `09 01` + `00`（登录成功） + CRC | `0x0003` | `AddrLen+13`（8 字节地址 = 19B） |
| `0902` 心跳应答 | `00 0B` + `09 02` + `01`（固定子标识） + 时间 7B + 状态星期 1B + CRC | `0x000B` | `AddrLen+21`（8 字节地址 = 29B） |
| `09C1` 停止确认 | `00 08` + `09 C1` + `01`（子类型 1） + 系统流水 4B 大端 + `A3` + CRC | `0x0008` | `AddrLen+18`（8 字节地址 = 26B） |

- `PreCmd` 是报文 `0 .. AddrLen+5` 的副本（前导 + 地址类型 + 机号），应答原样回填。
- 心跳应答的时间域为 `年份高字节、年份低字节、月、日、时、分、秒` 共 7 字节，固定按 `Asia/Shanghai` 解析（无 tzdata 时退化为固定 UTC+8），见 [FormatTimeBytes](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/frame.go#L176-L184)。
- 心跳应答最后一个字节是"状态 + 星期"组合字节，高 4 位状态、低 4 位星期：

| 高 4 位来源（DB 12 状态值） | 取值 | 低 4 位（星期） | 组合示例 |
|---|---|---|---|
| `enable`、空值、无法识别的值 | `0` | 周一 `1` … 周六 `6`，周日 `7` | 启用 + 周三 → `0x03` |
| `disable` | `1` | 同上 | 停用 + 周一 → `0x11` |
| `hidden` | `2` | 同上 | 隐藏 + 周日 → `0x27` |

---

## 二、核心公共字段与常见取值速查表

### 2.1 字段总表

JSON 列表示写入 Redis 与回调表单时的形态；"协议位置"中的 `+N` 均为**数据域偏移**（数据域起点 = `AddrLen+10`，8 字节地址时帧内偏移 18）。

| 字段 | Go 类型 | JSON 类型 | 出现指令 / 协议位置 | 业务含义 | 线上常见取值 |
|---|---|---|---|---|---|
| `macno` | `MacNo.JSONValue()` → `string` 或 `uint64` | 字符串或数字 | 全部指令，帧头 `6 .. 6+AddrLen-1` | 设备唯一机号（模组 IMEI 或设备串号），也是全部 Redis 键的前缀 | `"0866663067140622"`、`"0868377079803600"` |
| `mtype` | `string` | 字符串 | 仅 `0901`，`+0..+3` 的末 2 字节 | 设备型号（登录时缓存到 `<macno>_mtype`，后续心跳与模式据此选解析器） | `"8003"`、`"808c"`、`"000c"`、`"0030"` |
| `rtype` | `uint64`（4B 大端） | 数字 | 仅 `0901`，`+4..+7` | 软件（固件）版本号，**不是机型** | `10`–`31`；`8003` 旧固件短包为 `13`；`8014` 出现 `2147483669` |
| `addr` | `uint64`（4B 大端） | 数字 | 仅 `0901`，`+8..+11` | 设备内地址 / 编号，多数短包填 `0` | `0` |
| `imei` | `string`（8B 小写 hex） | 字符串 | 仅 `0901`，`+12..+19` | 通信模组 IMEI，固定 16 位十六进制文本 | `"0866663067140622"`（短包中常与 `macno` 相同） |
| `ccid` | `string`（20B ASCII，遇 `0x00` 截断） | 字符串 | 仅 `0901`，`+26..+45` | SIM 卡 ICCID | `"898604E6192391461728"`；`8003` 旧固件短包为空字符串 |
| `sysnum` | `uint64`（4B）/ `uint32`（`09C1`）/ `int`（`088A` 1B） | 数字 | `0902` 心跳 `+4..+7`；`09C0` `+3..+6`；`09C1` `+1..+4`；`088A` `+0`（1B） | 平台下发的系统交易流水号，用于对账与超时监控 | `0`（空闲）、递增流水 |
| `macnum` | `uint64`（4B 大端） | 数字 | 仅 `09C0`，`+7..+10` | 设备侧生成的交易流水，与 `sysnum` 配对 | 递增流水 |
| `dev_type` | `string`（2B 小写 hex） | 字符串 | `0902` 三种心跳，`+52..+53` | 心跳携带的设备类型码，决定床垫是否解析四区加热 | `"000c"`、`"800c"`、`"001c"`、`"8003"` |
| `version` | `string`（2B 小写 hex） | 字符串 | `0902` 三种心跳，`+50..+51` | 固件版本号（心跳内短格式），与 `0901` 的 `rtype` 不同源 | 4 位小写 hex，格式示例 `"000d"` |
| `times` | `int`（由时分秒换算的总秒数） | 数字 | `0902` 心跳 `+9..+11`；`09C6`（`+3` 低 5 位 + `+4` + `+5`）；`088A`（2B 大端原始秒数） | 已运行 / 剩余时长 | `0`–`86399`（心跳与模式）；`088A` 为设备直接给出的秒数 |
| `lat` | `string`（14B ASCII） | 字符串 | `0902` 三种心跳 `+12..+25`；`09C8` `+1..+14` | 纬度，十进制字符串，非二进制定点 | 格式示例 `"30.1234567890"`；未定位时为空 |
| `lng` | `string`（14B ASCII） | 字符串 | `0902` 三种心跳 `+26..+39`；`09C8` `+15..+28` | 经度，十进制字符串 | 格式示例 `"120.123456789"`；未定位时为空 |

三个只在表单/Redis 中出现、**线上不存在对应字节**的附加字段：

| 字段 | 取值 | 作用 |
|---|---|---|
| `mactype` | 心跳固定 `"jump"`；`09C0` 子类型 1 为 `"start"`、子类型 2 为 `"stop"`；`09C1` 固定 `"stop"` | 下游区分同名字段来源 |
| `ctime` | 服务端 `time.Now().Unix()` | `09C0`/`09C2`/`09C3`/`09C8`/`09CB`/非 09 应答的接收时间戳 |
| `sign` | 取自 DB 0 的 `<macno>:start` / `<macno>:stop` | 仅 `09C0` 动态回调透传 |

### 2.2 常见 `mtype` 设备机型分类表

分支判定只发生在 `0901` 之后的心跳（`0902`）与模式（`09C6`）解析，判定逻辑见 [isMattMType / isBedMType](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L497-L512)。

| 分支 | `mtype` | 命中心跳解析器 | 命中模式解析器 | 关键差异 |
|---|---|---|---|---|
| 床垫（带四区加热） | `000c`、`800c` | `ParseBeatMatt` | `ParseModeMatt` | 心跳额外解析 4 个加热区（`mattress`）与 48h 定时；**四区只在心跳 `dev_type`（`+52..+53`）为 `000c`/`800c` 时才解析** |
| 床垫（基础款） | `001c`、`801c` | `ParseBeatMatt` | `ParseModeMatt` | 扩展心跳不含四区字段；`09C6` 仍按床垫布局解析四区 |
| 智能床 | `0030`、`8030` | `ParseBeatBed` | `ParseModeBed` | 独立的背部 / 腿部加热与温度字段组；心跳只回调 CBD |
| 普通设备（默认分支） | 其余全部机型 | `ParseBeatDefault` | `ParseModeDefault` | 单一 `status` / `model` / `speed` / 灯光声音重力 |

床垫型号的 `mtype` 与心跳内 `dev_type` 是两处独立信息：`mtype` 决定走哪个解析器，`dev_type` 决定床垫心跳是否继续读取 `+54` 之后的四区数据。两者不一致时（例如 `mtype=001c` 而 `dev_type=000c`），只会得到基础字段。

### 2.3 2026-12-10 线上日志高频机型（均走普通设备分支）

以下机型来自真实线上登录日志（[prod_log_test.go:145-165](file:///D:/go-project/gateway-szld/internal/redisyun/test/prod_log_test.go#L145-L165)），全部不命中床垫/智能床分支。

| `mtype` | 观测 `rtype` | 备注 |
|---|---|---|
| `808c` | 15 | — |
| `0011` | 30 | — |
| `0084` | 12 | 与下文非 09 指令码 `0084`（服务器地址上报）同名但语义无关，排障时勿混用 |
| `8069` | 11 | — |
| `808e` | 15 | — |
| `0090` | 16 | CCID 常见全零段（`...192600000000`） |
| `008c` | 13 | — |
| `8003` | 21（完整登录包）/ 13（46B 短登录包） | 旧固件存在无 CCID 短包，见下 |
| `8011` | 31 | — |
| `0003` | 20 | — |
| `8064` | 10 | — |
| `008a` | 10 | — |
| `0040` | 10 | — |
| `8014` | 2147483669 | `0x80000015`，最高位为 1 的无符号 32 位值 |

三个线上常见现象及其成因：

- **`rtype` 出现 `2147483669`**：`rtype` 是 4 字节大端无符号数，`0x80000015` 的最高位为 1。Go 侧 `reader.uintAt` 返回 `uint64`，落库与回调均为 `2147483669`；若下游按有符号 `int32` 解析会变成 `-2147483627`，对账时一律按无符号处理。
- **`8003` 的 46 字节短登录包**：旧固件只上报到 `+25`，缺 `+26..+45` 的 20 字节 CCID，末尾 2 字节为 CRC16。`ParseLogon` 先排除帧尾 CRC16 且仅在正文覆盖 `+26..+45` 时读取 `ccid`，因此 46 字节合法登录帧 `shortPacket=false`、`ccid=""`（不再误读 CRC 字节也不再刷 `packet.logon_short` 告警）。
- **多帧合包 UDP 拆分（`SplitFrames`）**：部分设备会将多条 `3A A3` 指令（如 `26B 09C6 + 85B 0902` 或反序）合并在单个 UDP 数据报中发送，且 `09C6` 声明长度可能偏短（如 `0x0005` 实长 26B）。当整包长度 `<= 2048B` 且整包 CRC 不匹配时，`SplitFrames` 按帧头魔数 `3A A3` 与逐帧 CRC16 校验拆分（最多 16 帧、回溯 CRC 预算 `4×len`），拆出的子帧独立分配 `trace_id`、按同设备 FIFO 顺序入队且不参与心跳合并；无法完整拆分时按单帧回落。
- **`mtype` 只取末 2 字节**：`+0..+3` 是 4 字节设备类型，代码取其后 4 位 hex。因此原始 `00 00 80 03` 落库为 `"8003"`，而非 `"00008003"`。

---

## 三、全部指令总览映射表

普通旧协议帧解析成功且 `remote != nil` 时，[处理器](../internal/redisyun/handler/handler.go)在分派前刷新 DB 0 的 `<macno>:COM`（`{"ip","port","lastbeat"}`）。无论定位 2.0 开关是否开启，经过校验的 `09CC` 帧都由 `handler.go` 直接分派，不刷新 `:COM`，也不回 ACK。下表省略旧协议帧的公共写入。DB 12 只读。

| 指令码 | 名称 / 含义 | UDP 应答 | Redis 读写（DB） | 异步 HTTP 回调（通道） | Go 处理函数 |
|---|---|---|---|---|---|
| `0901` | 登录上报 | 有：`0901` 登录应答（`00 03 09 01 00` + CRC） | 写 `<macno>_is_first_login`=`1`（DB 0）、`<macno>_mtype`=`mtype`（DB 0） | `POST http://cbd.cbdjj.com/api/device/notify/type/logon`（`LaneCritical`） | [handleLogon](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L173-L200) |
| `0902`（普通设备） | 心跳 | 有：`0902` 心跳应答 | 读 `<macno>_mtype`（DB 0）、`<gdnjzncdxt_><macno>` 状态（DB 12）；写 `<macno>:jump`（DB 0） | `.../type/beat` → CBD + GZH（`LaneHeartbeat`） | [handleHeartbeat](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L205-L275) |
| `0902`（床垫 `000c`/`800c`/`001c`/`801c`） | 心跳（床垫） | 有：`0902` 心跳应答 | 同上；写 `<macno>:jump`（DB 0） | `.../type/beat_matt` → CBD + GZH（`LaneHeartbeat`） | 同上（`ParseBeatMatt` 分支） |
| `0902`（智能床 `0030`/`8030`） | 心跳（智能床） | 有：`0902` 心跳应答 | 同上；写 `<macno>:jump`（DB 0） | `.../type/beat_bed` → **仅 CBD**（`LaneHeartbeat`） | 同上（`ParseBeatBed` 分支） |
| `09C0` 子类型 1 | 联机交易开始应答 | 无 | 删 `<macno>:response_<sysnum>`（DB 0）；读 `<macno>:start`（DB 0） | `POST <macno>:start 中的 url`（`LaneCritical`，动态目标 `IsDynamic`） | [handleOnlineReply](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L279-L334) |
| `09C0` 子类型 2 | 联机交易完成应答 | 无 | 读 `<macno>:stop`（DB 0） | `POST <macno>:stop 中的 url`（`LaneCritical`，动态目标） | 同上 |
| `09C1` 子类型 1 | 停止通知（PHP 注释称"交易开始应答"） | 有：`09C1` 确认（`00 08 09 C1 01` + sysnum + `A3` + CRC） | 无 | `.../type/stop` → CBD + GZH（`LaneCritical`） | [handleOnlineReplyNew](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L338-L359) |
| `09C2` | 升级查询应答 | 无 | 写 `<macno>:check_update`（DB 0） | `.../type/check_update` → CBD + GZH（`LaneCritical`） | [handleCheckUpdate](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L363-L377) |
| `09C3` | 升级结果应答 | 无 | 写 `<macno>:update`（DB 0） | 无 | [handleUpdate](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L381-L392) |
| `09C6`（普通设备） | 模式 / 运行状态上报 | 无 | 读 `<macno>_mtype`（DB 0）；写 `<macno>:09C6`（DB 0，`{"ctime","data"}`） | `.../type/mode`（`LaneCritical`） | [handleMode](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L396-L433) |
| `09C6`（床垫） | 模式上报（床垫布局） | 无 | 同上 | `.../type/mode_matt`（`LaneCritical`） | 同上 |
| `09C6`（智能床） | 模式上报（智能床布局） | 无 | 同上 | `.../type/mode_bed`（`LaneCritical`） | 同上 |
| `09C8` | 高德定位应答 | 无 | 写 `<macno>:09C8`（DB 0，`{"ctime","data"}`） | 启用后与 `0902` 共用[有效位置回调](设备定位.md) | [handleAmap](../internal/redisyun/handler/handler.go) |
| `09CB` | 处方频率表应答 | 无 | 写 `<macno>:09CB`（DB 0，`{"ctime","data"}`），成功后向 `szld:prescription:ack:<db>` 发布大写机号（50ms 超时，失败不熔断，保留轮询兜底） | 无 | [handlePrescriptionReply](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L576-L594) |
| `09CC` | [设备定位 2.0 采集应答](设备定位2.0协议.md) | 无 | 不刷新 `<macno>:COM` | 仅在定位 2.0 启用、报文通过严格校验且机号、来源端点和收包窗口均与下发任务匹配时，进入专用回调队列（`POST /api/device_location/collect`） | [handleGeo2](../internal/redisyun/handler/geo2.go) |
| `088A` | 电源 / 时长上报应答 | 无 | 写 `<macno>:088A`（DB 0，`{"ctime","data"}`） | 无 | [handleDeviceResponse](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L470-L495) |
| `0084` / `0004` | 设备上报当前服务器地址与端口 | 无 | 写 `<macno>:0084` 或 `<macno>:0004`（DB 0） | 无（仅 `device.server_info` INFO 日志） | 同上 |
| 其他非 `09` 指令 | 设备对下发指令的通用应答 | 无 | 写 `<macno>:<CmdHex>`（DB 0） | 无 | 同上 |
| 其他 `09` 低位（除 `0901`/`0902`/`09C0`/`09C1`/`09C2`/`09C3`/`09C6`/`09C8`/`09CB`/`09CC`） | 未定义的主动上报 | 无 | 不写业务键 | 无 | [handleActiveCmd 默认分支](../internal/redisyun/handler/handler.go#L218-L220) |
| 非设备帧 | 前导不匹配或长度 ≤ 10 | 默认无；`REDISYUN_ECHO_UNKNOWN=true` 时回 `Received:<原文>` | 无 | 无 | [HandlePacket 首段](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L66-L79) |

固定回调地址常量集中在 [handler.go:19-33](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L19-L33)，主机只有 `cbd.cbdjj.com` 与 `gzh.cbdjj.com` 两个。通道选择见 [dispatcher.go:47-55](file:///D:/go-project/gateway-szld/internal/redisyun/callback/dispatcher.go#L47-L55)：`LaneCritical` 走固定高优队列（动态目标另走 `dynamicCh`），`LaneHeartbeat` 走按 Host 隔离的心跳队列。

DB 12 的设备状态键为 `REDISYUN_DEVICE_PREFIX`（默认 `gdnjzncdxt_`）+ `macno`，取值约定为 `enable` / `disable` / `hidden`，表内简写为 `<gdnjzncdxt_><macno>`。

---

## 四、各指令数据域字段明细与常见枚举值

数据域起点统一为 `AddrLen+10`；"绝对偏移"列给出 `AddrLen=8`（地址类型 `0x06`）时的帧内偏移，便于直接对照原始 hex。

### 4.1 `0901` 登录（[ParseLogon](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L147-L167)）

| 数据域偏移 | 绝对偏移 | 长度 | 字段 | 类型 | 业务含义 |
|---|---|---|---|---|---|
| `+0..+3` | `18..21` | 4 | 设备类型原文 | — | 仅取末 2 字节作为 `mtype` |
| `+0..+3` 末 2B | `20..21` | 2 | `mtype` | `string` 小写 hex | 设备型号，如 `8003` |
| `+4..+7` | `22..25` | 4 | `rtype` | `uint64` 大端 | 软件版本号 |
| `+8..+11` | `26..29` | 4 | `addr` | `uint64` 大端 | 设备地址 |
| `+12..+19` | `30..37` | 8 | `imei` | `string` 小写 hex | 模组 IMEI，16 位十六进制文本 |
| `+20..+25` | `38..43` | 6 | 保留 | — | 不解码、不输出 |
| `+26..+45` | `44..63` | 20 | `ccid` | `string` ASCII | SIM ICCID，遇 `0x00` 截断 |

- 短包判据：排除帧尾 CRC16 后 `len(data) < AddrLen+30`（即 IMEI 字段 `+12..+19` 不完整，8 字节地址为正文 < 38B）。完整登录帧为 66B，`8003` 无 CCID 合法登录帧为 46B（`ccid=""`，不再触发 `packet.logon_short`）。
- 回调表单为字段平铺，无外层包装。

### 4.2 `0902` 心跳（三种机型共用 `09 02` 指令码）

启用[设备定位](设备定位.md)后，三类完整扩展心跳都从原解析结果取经纬度。原心跳回调照常发送，只有首次或变化的有效位置进入独立队列。`0902` 中的运行状态与定位是否成功无关。

共同前提：`data[AddrLen+18] == 0x09` 才认为是扩展心跳，否则不写 `:jump`、不发回调，但**仍然回 `0902` 应答**（[hasExtendedHeartbeat](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L113-L118)）。心跳字段的基址是固定绝对值 `29`（隐含 `AddrLen=8`，即数据域 `+11`），下表"偏移"即相对该基址。

#### 4.2.1 普通设备（[ParseBeatDefault](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L169-L205)）

| 偏移 | 绝对偏移 | 长度 | 字段 | 类型 | 说明 |
|---|---|---|---|---|---|
| `+0` | `29` | 1 | `status` | `int` | 见下方状态枚举 |
| `+1` | `30` | 1 | `model` | `int` | 见下方模式枚举 |
| `+2` | `31` | 1 | `speed` | `int` | 速度 / 档位，0–255 |
| `+3` | `32` | 1 | 外设开关字节 | — | bit7 灯光、bit6 声音、bit5 重力 → `light`/`sound`/`gravity`（`"0"`/`"1"`） |
| `+4..+7` | `33..36` | 4 | `sysnum` | `uint64` 大端 | 当前系统交易流水 |
| `+8` | `37` | 1 | 保留 | — | 跳过 |
| `+9..+11` | `38..40` | 3 | 时 / 分 / 秒 | `int` | 换算为 `times`（总秒数） |
| `+12..+25` | `41..54` | 14 | `lat` | `string` | 纬度 ASCII |
| `+26..+39` | `55..68` | 14 | `lng` | `string` | 经度 ASCII |
| `+40..+49` | `69..78` | 10 | 保留 | — | 跳过 |
| `+50..+51` | `79..80` | 2 | `version` | `string` 小写 hex | 固件版本 |
| `+52..+53` | `81..82` | 2 | `dev_type` | `string` 小写 hex | 设备类型码 |

| `status` | 含义 | `model` | 含义 |
|---|---|---|---|
| `0` | 可扫码停止中 | `0` | 关机 |
| `1` | 付费运行中 | `1` | 待机 |
| `2` | 店长模式 | `2` | 睡眠 |
| `3` | 试用模式 | `3` | 瘦身 |
| `4` | 个人模式 | `4` | 健身 |
| `5` | 故障 | `5` | 手动 |

`light` / `sound` / `gravity` 取的是同一字节的 bit7 / bit6 / bit5（MSB 起算，未做位反转）。

#### 4.2.2 床垫（[ParseBeatMatt](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L207-L240)）

| 偏移 | 绝对偏移 | 长度 | 字段 | 类型 | 说明 |
|---|---|---|---|---|---|
| `+0` | `29` | 1 | `mattress_flag` | `[]string`（8 项） | 位标志数组，index 0 为 bit0（LSB 在前） |
| `+1` | `30` | 1 | `status` | `int` | 组合标志整字节，bit0=1 表示杀菌 / 除螨 / 祛湿 / 消毒运行中 |
| `+2` | `31` | 1 | `s_min` | `int` | 杀菌除螨运行分钟（0–9） |
| `+3` | `32` | 1 | `s_sec` | `int` | 杀菌除螨运行秒（0–59） |
| `+4..+7` | `33..36` | 4 | `sysnum` | `uint64` 大端 | 系统流水 |
| `+8..+11` | `37..40` | 4 | 备用设备流水 | — | 跳过 |
| `+12..+25` | `41..54` | 14 | `lat` | `string` | 纬度 |
| `+26..+39` | `55..68` | 14 | `lng` | `string` | 经度 |
| `+40..+49` | `69..78` | 10 | 保留 | — | 跳过 |
| `+50..+51` | `79..80` | 2 | `version` | `string` 小写 hex | 固件版本 |
| `+52..+53` | `81..82` | 2 | `dev_type` | `string` 小写 hex | 决定是否继续解析四区 |
| `+54..+93` | `83..122` | 40 | `mattress` | `map[string]any` | 4 区 × 10B，仅 `dev_type` 为 `000c`/`800c` 时输出 |
| `+94..+96` | `123..125` | 3 | `sj_hour` / `sj_min` / `sj_sec` | `int` | 48 小时定时剩余时间，条件同上 |

单个加热区（每区 10 字节，键名顺序 `top_left` → `lower_left` → `top_right` → `lower_right`）：

| 区内偏移 | 字段 | 类型 | 说明 |
|---|---|---|---|
| `+0` | `flag` | `int` | 组合标志，bit0=1 表示开启加热 |
| `+1` | `hour` | `int` | 定时运行剩余小时 |
| `+2` | `min` | `int` | 定时运行剩余分钟 |
| `+3` | `sec` | `int` | 定时运行剩余秒 |
| `+4` | `set_hour` | `int` | 设定运行小时 |
| `+5` | `set_min` | `int` | 设定运行分钟 |
| `+6` | `set_temp` | `int` | 设定目标温度 |
| `+7` | `temp` | `int` | 实测当前温度 |
| `+8..+9` | 保留 | — | 2 字节，使单区跨度为 10 |

四区起点分别为 `+54`、`+64`、`+74`、`+84`；`top_left` 对应 `+54`，`lower_right` 对应 `+84`。

#### 4.2.3 智能床（[ParseBeatBed](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L244-L291)）

| 偏移 | 绝对偏移 | 长度 | 字段 | 类型 | 说明 |
|---|---|---|---|---|---|
| `+0` | `29` | 1 | 加热总标志字节 | — | bit0 → `back_heat_flag`，**同一 bit0 也作为 `leg_heat_flag`**（兼容点，见 4.12） |
| `+1..+3` | `30..32` | 3 | 保留 | — | 跳过 |
| `+4..+7` | `33..36` | 4 | `sysnum` | `uint64` 大端 | 系统流水 |
| `+8..+11` | `37..40` | 4 | 备用流水 | — | 跳过 |
| `+12..+25` | `41..54` | 14 | `lat` | `string` | 纬度 |
| `+26..+39` | `55..68` | 14 | `lng` | `string` | 经度 |
| `+40..+49` | `69..78` | 10 | `height` | `string` | 床体高度（ASCII） |
| `+50..+51` | `79..80` | 2 | `version` | `string` 小写 hex | 固件版本 |
| `+52..+53` | `81..82` | 2 | `dev_type` | `string` 小写 hex | 设备类型码 |
| `+54` | `83` | 1 | `mode` | `string` 小写 hex | `00` 关机 / `01` 待机 / `02` 睡眠 / `05` 手动 |
| `+55` | `84` | 1 | `pwmlevel` | `string` 小写 hex | 运行档位 `00`–`ff` |
| `+56..+58` | `85..87` | 3 | `hour` / `min` / `sec` | `int` | 主定时 |
| `+59` | `88` | 1 | 背部加热标志 | — | bit0 → `back_flag`（运行开关） |
| `+60..+66` | `89..95` | 7 | `back_hour`/`back_min`/`back_sec`/`back_hour_set`/`back_min_set`/`back_temp_set`/`back_temp` | `int` | 背部定时与温度 |
| `+67..+68` | `96..97` | 2 | 保留 | — | 跳过 |
| `+69` | `98` | 1 | 腿部加热标志 | — | bit0 → `leg_flag` |
| `+70..+76` | `99..105` | 7 | `leg_hour`/`leg_min`/`leg_sec`/`leg_hour_set`/`leg_min_set`/`leg_temp_set`/`leg_temp` | `int` | 腿部定时与温度 |
| `+77..+78` | `106..107` | 2 | 保留 | — | 跳过 |

床心跳的短包阈值在 PHP 中为 106 字节（`bedMinLen`），仅告警，缺字节按零值兜底。

### 4.3 `09C0` 联机交易应答（[ParseOnlineReply](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L396-L422)）

| 数据域偏移 | 绝对偏移 | 长度 | 字段 | 类型 | 子类型 |
|---|---|---|---|---|---|
| `+0` | `18` | 1 | 子类型 | `byte` | `1` = 交易开始，`2` = 交易完成（其他值整帧忽略） |
| `+1` | `19` | 1 | 保留 | — | 跳过 |
| `+2` | `20` | 1 | `status` | `int` | 交易执行状态字节 |
| `+3..+6` | `21..24` | 4 | `sysnum` | `uint64` 大端 | 系统交易流水 |
| `+7..+10` | `25..28` | 4 | `macnum` | `uint64` 大端 | 设备交易流水 |
| `+11` | `29` | 1 | `type` | `int` | 仅子类型 2：交易类型 |
| `+12..+15` | `30..33` | 4 | `money` | `uint64` 大端 | 仅子类型 2：交易金额 |
| `+16..+19` | `34..37` | 4 | `time` | `uint64` 大端 | 仅子类型 2：运行时长 |

- 短包阈值：子类型 1 为 `AddrLen+21`，子类型 2 为 `AddrLen+30`（8 字节地址即整帧需 ≥ 29B / 38B）。
- 回调体带外层包装 `{"code":1,"msg":"设备执行成功","data":{...}}`，`data` 内追加 `sign` 与 `mactype`（`start` / `stop`）。
- 目标 URL 来自 DB 0 的 `<macno>:start` / `<macno>:stop`；键缺失或 `url` 为空时静默丢弃回调（子类型 1 仍会删除 `:response_<sysnum>`）。

### 4.4 `09C1` 停止通知（[ParseOnlineReplyNew](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L426-L444)）

| 数据域偏移 | 绝对偏移 | 长度 | 字段 | 类型 | 说明 |
|---|---|---|---|---|---|
| `+0` | `18` | 1 | 子类型 | `byte` | 只处理 `1`，其他值不回包、不回调 |
| `+1..+4` | `19..22` | 4 | `sysnum` | `uint32` 大端 | 系统交易流水，同时回填应答帧 |
| `+5` | `23` | 1 | `stop_type` | `string` 大写 hex | 停止类型码，线上常见 `A0` |

- 短包阈值：`AddrLen+16`（8 字节地址即 24B）。
- 回调体为 `{"code":1,"msg":"设备停止运行","data":{macno,sysnum,stop_type,mactype:"stop"}}`，发往 CBD + GZH 的 `/type/stop`。
- 应答中的系统流水取自本帧 `sysnum`；应答在回调投递后立即返回，不等待 HTTP 结果。

### 4.5 `09C2` 升级查询应答（[ParseCheckUpdate](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L448-L458)）

| 数据域偏移 | 绝对偏移 | 长度 | 字段 | 类型 | 说明 |
|---|---|---|---|---|---|
| `+0` | `18` | 1 | 询问标志 | `byte` | 等于 `2` 表示"询问是否可以升级"，才继续解析 |
| `+1..+8` | `19..26` | 8 | 保留 | — | 跳过 |
| `+9` | `27` | 1 | `status` | `int` | 升级准备状态 |

- 询问标志非 `2` 时仍写 `<macno>:check_update`，但记录只有 `macno` 一个字段，并照常发两个平台回调。
- 短包阈值：`AddrLen+20`（8 字节地址即 28B）。

### 4.6 `09C3` 升级结果应答（[ParseUpdate](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L461-L471)）

| 数据域偏移 | 绝对偏移 | 长度 | 字段 | 类型 | 说明 |
|---|---|---|---|---|---|
| `+0` | `18` | 1 | `flag` | `int` | 升级阶段标识 |
| `+1` | `19` | 1 | `status` | `int` | 升级结果状态 |

短包阈值 `AddrLen+12`（8 字节地址即 20B）。本指令无回调、无应答，只写 `<macno>:update`。

### 4.7 `09C6` 模式上报（三种机型共用 `09 06` 指令码）

写入 Redis 时统一包成 `{"ctime":<服务端时间>,"data":{...}}`，回调时只发 `data` 内的业务字段（平铺）。

#### 4.7.1 普通设备（[ParseModeDefault](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L294-L319)）

| 数据域偏移 | 绝对偏移 | 长度 | 字段 | 类型 | 说明 |
|---|---|---|---|---|---|
| `+0` | `18` | 1 | 状态字节 | — | bit0 → `status`，bit1 → `remote_start`，bit2 → `remote_close`（LSB 起算） |
| `+1` | `19` | 1 | `mode` | `int` | 运行模式 |
| `+2` | `20` | 1 | `rate` | `int` | 频率 / 档位 |
| `+3` | `21` | 1 | 组合字节 | — | 高 3 位：bit7 灯光、bit6 声音、bit5 重力；低 5 位：剩余小时 |
| `+4` | `22` | 1 | 剩余分钟 | `int` | → `times` |
| `+5` | `23` | 1 | 剩余秒 | `int` | → `times` |

短包阈值 `AddrLen+16`（8 字节地址即 24B）。

#### 4.7.2 床垫（[ParseModeMatt](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L323-L346)）

| 数据域偏移 | 绝对偏移 | 长度 | 字段 | 类型 | 说明 |
|---|---|---|---|---|---|
| `+0` | `18` | 1 | 状态字节 | — | bit1 → `remote_start`，bit2 → `remote_close` |
| `+1` | `19` | 1 | `mattress_flag` | `[]string`（8 项） | LSB 在前的位标志数组 |
| `+2` | `20` | 1 | `status` | `int` | 杀菌/除螨/祛湿/消毒运行标志（整字节，兼容点见 4.12） |
| `+3` | `21` | 1 | `s_min` | `int` | 杀菌除螨分钟 |
| `+4` | `22` | 1 | `s_sec` | `int` | 杀菌除螨秒 |
| `+5..+44` | `23..62` | 40 | `mattress` | `map[string]any` | 四区 × 10B，区内布局同 4.2.2 |
| `+45..+47` | `63..65` | 3 | `sj_hour` / `sj_min` / `sj_sec` | `int` | 48 小时定时剩余时间 |

短包阈值 `AddrLen+58`（8 字节地址即 66B）。

#### 4.7.3 智能床（[ParseModeBed](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L350-L392)）

| 数据域偏移 | 绝对偏移 | 长度 | 字段 | 类型 | 说明 |
|---|---|---|---|---|---|
| `+0` | `18` | 1 | 状态字节 | — | bit0 `status`、bit1 `remote_start`、bit2 `remote_close` |
| `+1` | `19` | 1 | 加热总标志 | — | bit0 → `back_heat_flag`，同一 bit0 也作 `leg_heat_flag` |
| `+2..+4` | `20..22` | 3 | 保留 | — | 跳过 |
| `+5` | `23` | 1 | `mode` | `string` 小写 hex | `00` 关机 / `01` 待机 / `02` 睡眠 / `05` 手动 |
| `+6` | `24` | 1 | `pwmlevel` | `string` 小写 hex | 运行档位 |
| `+7..+9` | `25..27` | 3 | `hour` / `min` / `sec` | `int` | 主定时 |
| `+10` | `28` | 1 | 背部标志 | — | bit0 → `back_flag` |
| `+11..+17` | `29..35` | 7 | `back_*` 系列 | `int` | 与 4.2.3 同名同序 |
| `+18..+19` | `36..37` | 2 | 保留 | — | 跳过 |
| `+20` | `38` | 1 | 腿部标志 | — | bit0 → `leg_flag` |
| `+21..+27` | `39..45` | 7 | `leg_*` 系列 | `int` | 与 4.2.3 同名同序 |
| `+28..+29` | `46..47` | 2 | 保留 | — | 跳过 |

短包阈值在 PHP 中为 `AddrLen+42`（8 字节地址即 52B），实际读取的最末字段位于 `+27`。

### 4.8 `09C8` 高德定位应答（[ParseAmap](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L474-L484)）

| 数据域偏移 | 绝对偏移 | 长度 | 字段 | 类型 | 说明 |
|---|---|---|---|---|---|
| `+0` | `18` | 1 | `status` | `int` | 定位状态字节 |
| `+1..+14` | `19..32` | 14 | `lat` | `string` | 纬度 ASCII，遇 `0x00` 截断 |
| `+15..+28` | `33..46` | 14 | `lng` | `string` | 经度 ASCII，遇 `0x00` 截断 |

原应答缓存的短包告警阈值为 `AddrLen+39`（8 字节地址即 47B）。新增定位保存还要求末尾两个 CRC 字节完整，最少 `AddrLen+41`（长地址 49B），声明长度正确、CRC 通过且 `status=0`。双零或缺任意一项沿用上次有效点。

### 4.9 `09CB` 处方频率表应答（[ParsePrescriptionReply](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L488-L498)）

| 数据域偏移 | 绝对偏移 | 长度 | 字段 | 类型 | 说明 |
|---|---|---|---|---|---|
| `+0` | `18` | 1 | `result` | `int` | 命令标识，枚举见下 |
| `+1` | `19` | 1 | `prescription_no` | `int` | 处方编号，**单字节无符号**（0–255） |

| `result` | 含义 |
|---|---|
| `0x01` | 成功 |
| `0x02` | CRC 错误 |
| `0x03` | 段数非法 |
| `0x04` | 长度不符 |
| `0x05` | 版本不支持 |
| `0x06` | 频率超范围 |

`prescription_no` 为单字节而非 2 字节，线上实测值包括 `65`、`137`、`170`、`246`、`250`；超过 `127` 时按无符号字节解读，不要用有符号 `int8` 转换。写入 `<macno>:09CB` 成功后，`redisyun` 会以 50ms 超时向频道 `szld:prescription:ack:<db>` 发布大写机号作为唤醒通知；通知失败不计入主库熔断，由 `swooleyun` 保留轮询兜底。

### 4.10 `088A` 电源 / 时长上报应答（[ParseDeviceResponse](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L502-L529)）

| 帧内偏移 | 数据域偏移 | 长度 | 字段 | 类型 | 说明 |
|---|---|---|---|---|---|
| `AddrLen+8..+9` | — | 2 | 指令码 | — | 判定为 `088A` 才走本分支 |
| `AddrLen+10` | `+0` | 1 | `sysnum` | `int` | 1 字节系统流水 |
| `AddrLen+11..+12` | `+1..+2` | 2 | `times` | `int` 大端 | 时长（秒） |

短包阈值 `AddrLen+13`（8 字节地址即 21B），短包时只保留 `macno` 与 `ctime`。

### 4.11 `0084` / `0004` 服务器地址上报

沿用 PHP 的算式，见 [parser.go:516-527](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L516-L527)：

| 步骤 | 计算方式 | 说明 |
|---|---|---|
| 地址区跨度 `span` | `声明长度 - 4` | 减去指令 2B 与端口 2B |
| `server` | `数据域起点` 起 `span-1` 字节原文 | 去掉结尾分隔/零字节，保留原始字节，不转字符串编码 |
| `port` | `数据域起点 + span` 起 2 字节大端 | 端口号 |
| 有效性 | `span >= 1` 且 `len(data) >= 数据域起点+span+2` | 否则按短包处理，只留 `macno` 与 `ctime` |

本分支无回调，成功时输出 `device.server_info` INFO 日志，并把结果写入 `<macno>:0084` 或 `<macno>:0004`。

### 4.12 沿用原 PHP 的兼容点

| # | 位置 | 现象 | 影响与处理 |
|---|---|---|---|
| A | [ParseBeatBed](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L257-L259)、[ParseModeBed](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L366-L368) | `back_heat_flag` 与 `leg_heat_flag` 都取同一字节的 bit0 | 源码标 `TODO`，疑为 bit1；当前输出两个字段恒等，下游不可据此区分背部/腿部总开关 |
| B | [ParseModeMatt](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L328-L337) | `status` 先取第 1 字节 bit0，随即被第 3 字节（`+2`）整字节数值覆盖 | 源码标 `TODO`；最终 `status` 是 `0..255` 的整字节，不是 `"0"/"1"` |

另有一处非 bug 但需知晓的历史约定：三种心跳的字段基址是硬编码绝对值 `29`（隐含 `AddrLen=8`），只有"是否为扩展心跳"的判断按 `AddrLen+18` 动态定位。若出现非 8 字节地址的心跳，扩展性判断正确但字段会整体错位。

---

## 五、真实线上原始报文逐字节拆解示例

样本取自 2026-12-10 13:18:30 线上日志（[prod_log_test.go:31-38](file:///D:/go-project/gateway-szld/internal/redisyun/test/prod_log_test.go#L31-L38)），长度 46 字节，机型 `8003` 旧固件、无 CCID 的短登录包：

```text
3aa3000000060866663067140622001c0901000080030000000d0000000008666630671406220000000000004bac
```

### 5.1 分段标注

```text
3a a3 00 00 00            前导 Header，5B
06                        地址类型 0x06 → AddrLen=8（长机号）
08 66 66 30 67 14 06 22   macno="0866663067140622"，8B
00 1c                     声明长度 28 = 指令 2B + 数据域 26B
09 01                     指令 0901 登录
00 00 80 03               +0..+3 设备类型原文 → mtype="8003"
00 00 00 0d               +4..+7 rtype=13
00 00 00 00               +8..+11 addr=0
08 66 66 30 67 14 06 22   +12..+19 imei="0866663067140622"
00 00 00 00 00 00         +20..+25 保留 6B（完整包此处之后还有 20B CCID）
4b ac                     帧尾 CRC16 = 0x4BAC
```

### 5.2 帧头区

| 帧内偏移 | 取值 | 字段 | 解读 |
|---|---|---|---|
| `0..4` | `3a a3 00 00 00` | 前导 | 命中 `Header`，`IsDeviceFrame` 通过（长度 46 > 10） |
| `5` | `06` | 地址类型 | 落在 8 字节档 |
| `6..13` | `08 66 66 30 67 14 06 22` | `macno` | `"0866663067140622"`，8 字节 → 大写 hex 并保留前导零 |
| `14..15` | `00 1c` | 声明长度 | 28 |
| `16..17` | `09 01` | 指令码 | `CmdHigh=0x09`、`CmdLow=0x01`、`CmdHex="0901"` |

### 5.3 数据域（起点 = 帧内 18）

| 帧内偏移 | 数据域偏移 | 取值 | 字段 | 解析结果 |
|---|---|---|---|---|
| `18..21` | `+0..+3` | `00 00 80 03` | 设备类型原文 | 末 2 字节 → `mtype="8003"` |
| `22..25` | `+4..+7` | `00 00 00 0d` | `rtype` | `uint64` 大端 = `13` |
| `26..29` | `+8..+11` | `00 00 00 00` | `addr` | `0` |
| `30..37` | `+12..+19` | `08 66 66 30 67 14 06 22` | `imei` | 8B 小写 hex → `"0866663067140622"`（本帧与 `macno` 相同） |
| `38..43` | `+20..+25` | `00 00 00 00 00 00` | 保留 | 不解码 |
| — | `+26..+45` | 缺失 | `ccid` | 短包，`reader.bytesAt` 返回空 → `""` |
| `44..45` | 帧尾 | `4b ac` | CRC16 | 计算值 `0x4BAC`，`CRCMatch=true` |

### 5.4 自检结果与该帧的服务端行为

| 检查项 | 结果 | 依据 |
|---|---|---|
| `IsDeviceFrame` | `true` | 长度 46 > 10，前 5 字节匹配 |
| `LenMatch` | `true` | `46 == 8+6+2+28+2` |
| `CRCMatch` | `true` | 前 44 字节 CRC16 = `0x4BAC` |
| `shortPacket` | `false` | 剥离 2B CRC 后正文 44B ≥ `18+20 = 38`，IMEI 完整，不记 `packet.logon_short` |
| UDP 应答（19B） | `3aa30000000608666630671406220003090100e2ea` | `PreCmd(14B)` + `00 03 09 01 00` + CRC `0xE2EA` |

随之产生的三处 Redis 写入（均在 DB 0）与一次回调：

| 动作 | 键 / 目标 | 值 |
|---|---|---|
| 写 | `0866663067140622:COM` | `{"ip":"<源地址>","port":<源端口>,"lastbeat":<Unix 秒>}` |
| 写 | `0866663067140622_is_first_login` | `1` |
| 写 | `0866663067140622_mtype` | `8003` |
| 回调 | `POST http://cbd.cbdjj.com/api/device/notify/type/logon` | `addr=0&ccid=&imei=0866663067140622&macno=0866663067140622&mtype=8003&rtype=13` |

同一批日志中的姊妹帧仅机号、IMEI 与 CRC 不同（`3aa3000000060868777056420510001c...cbd6`，CRC `0xCBD6`），拆解方式完全一致。

### 5.5 排障要点

- 长度对照：完整登录包 66B，无 CCID 短包 46B；心跳类报文短于 83B、床心跳短于 106B 时只有告警，字段按零值兜底。
- `mtype` 决定后续解析分支：登录丢帧或 `<macno>_mtype` 过期，心跳与模式会退回普通设备布局，出现字段"错位"或大量零值。
- `rtype` / `prescription_no` 等按无符号解读，`2147483669`（`0x80000015`）与 `246`、`250` 都属正常取值，不是溢出错误。
- CRC16 或声明长度不符时，旧协议业务通常仍会处理，定位数据保存和 `09CC` 入队则必须通过校验。排查 `09CC` 时核对内外长度、CRC16 和下发任务匹配情况，不能用 `:COM` 判断是否收到回包。
