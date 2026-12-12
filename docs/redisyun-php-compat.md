# redisyun Go 重写与原 PHP 版本兼容性差异及位置对照

部署时可参考 [RedisYun 配置与维护手册](redisyun-configuration.md)。

本文档记录 `gateway-szld` 中 `redisyun`（Go）与原 Swoole PHP 实现（`D:\Botter\WorkProject\szld\swooleyun\redisyun\`）之间**未完全一致的行为、有意修改、未迁移方法以及暂按原样保留的 PHP 历史特殊行为**，并精确标注双方代码位置，便于后续维护与灰度排障。

---

## 一、行为差异与有意修改（未 100% 等价）

| # | 模块 / 方法 | 差异与修改说明 | Go 代码位置 | PHP 原代码位置 |
|---|---|---|---|---|
| 1 | 进程模型与并发调度 | PHP 使用 Swoole 多进程（`worker_num=8`、`task_worker_num=20`、`max_request=60`、`task_max_request=100`、`SWOOLE_DAEMONIZE`、进程名 `udp_10085`、文件日志 `nohup.out`/`redisyun.log`、Xdebug 调试连接）。Go 改为单进程按 `macno` FNV-1a 哈希固定分片协程池（默认 `32` 分片 × `256` 队列），不支持 `SWOOLE_DAEMONIZE` / `SZLD_XDEBUG_WORKERS` / 按请求数重启；分片队列满时直接丢弃并计 `PacketsDroppedFull`；日志统一走结构化 `slog` 输出到 `stderr`；新增 `Shutdown` 优雅排空。 | [udp/server.go:1-345](file:///D:/go-project/gateway-szld/internal/redisyun/udp/server.go#L1-L345)<br>[gateway/gateway.go:17-78](file:///D:/go-project/gateway-szld/internal/redisyun/gateway/gateway.go#L17-L78)<br>[cmd/redisyun/main.go:23-82](file:///D:/go-project/gateway-szld/cmd/redisyun/main.go#L23-L82) | [redisyun.php:12-34](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisyun.php#L12-L34)<br>[redisyun.php:73-105](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisyun.php#L73-L105)<br>[redisyun.php:140-211](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisyun.php#L140-L211) |
| 2 | 非设备帧 `Received:` 回显 | PHP 收到非设备帧时**无条件**回显 `"Received:" . $data`。Go 为防止公网 UDP 放大攻击，默认仅在 `REDISYUN_LOG_LEVEL=debug` 或 `SZLD_ENV=development` 时开启，生产（`INFO`）默认静默丢弃；可通过环境变量 `REDISYUN_ECHO_UNKNOWN=true` 显式恢复 PHP 行为。 | [gateway/config.go:156-167](file:///D:/go-project/gateway-szld/internal/redisyun/gateway/config.go#L156-L167)<br>[handler/handler.go:67-79](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L67-L79) | [redisreal.php:139-147](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L139-L147)<br>[redisyun.php:189-203](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisyun.php#L189-L203) |
| 3 | 上行帧 CRC16 与声明长度观测 | PHP 未对上行报文做 CRC16 与声明长度校验。Go 在 `ParseFrameHeader` 中增加 `CRCMatch` 与 `LenMatch` 检查并记录指标/限流日志，但**不阻断**后续业务处理。 | [protocol/frame.go:145-150](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/frame.go#L145-L150)<br>[handler/handler.go:91-109](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L91-L109) | [redisreal.php:16-39](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L16-L39) |
| 4 | 异步回调通道隔离、总超时与队列满策略 | 1. PHP `Request::post2` 仅设 `CURLOPT_CONNECTTIMEOUT=5`，无总请求超时；Go 增加总超时 `CallbackRequestTimeout=8s`。<br>2. PHP 共用 20 个 Swoole Task Worker；Go 拆分为固定高优（`criticalCh`）、动态 09C0（`dynamicCh` + 按 Host 配额 `DynamicMaxQueued`）、心跳按 Host 隔离（`cbdBeatCh` / `gzhBeatCh` / `miscBeatCh`），队列满时直接丢弃并计数告警。<br>3. PHP `post2` 在 `$post_data==''` 时不设 `CURLOPT_POST`（退化为 GET）；Go 始终发送 `POST`。<br>4. Go 在 `Transport.Proxy` 对本机回环域名（端口 80）显式绕过 `HTTP_PROXY`/`HTTPS_PROXY`。<br>5. PHP 仅判断 `curl_exec === false`；Go 额外对 `HTTP >= 400` 计入 `CallbackFailed` 并告警。 | [callback/dispatcher.go:1-328](file:///D:/go-project/gateway-szld/internal/redisyun/callback/dispatcher.go#L1-L328) | [redisyun.php:107-134](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisyun.php#L107-L134)<br>[request.php:5-52](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/request.php#L5-L52) |
| 5 | `createtask` 扩展参数 | PHP `Monitor::createtask($url, $data, $type = 1, $anotherdata = [])` 声明了 `$type` 与 `$anotherdata` 参数（实际 `onTask` 仅处理 `type == 1`）。Go 仅支持 HTTP POST 回调，未保留未使用的 `$type` / `$anotherdata`。 | [callback/dispatcher.go:54-61](file:///D:/go-project/gateway-szld/internal/redisyun/callback/dispatcher.go#L54-L61)<br>[callback/dispatcher.go:180-247](file:///D:/go-project/gateway-szld/internal/redisyun/callback/dispatcher.go#L180-L247) | [redisreal.php:1076-1110](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L1076-L1110)<br>[redisyun.php:115-130](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisyun.php#L115-L130) |
| 6 | Relay 7519 端口类型与保留 IP 段 | 1. PHP `json_decode` 弱类型允许 `"port": "7518"`（字符串数字）；Go `relayPacket.Port` 为 `int`，仅接受 JSON 整数。<br>2. 未配置白名单时，PHP 用 `FILTER_FLAG_NO_PRIV_RANGE \| FILTER_FLAG_NO_RES_RANGE` 排除公网 IP；Go 显式放行 `Loopback / Private / LinkLocal / Unspecified`，极少数 IANA 保留段（如 CGNAT `100.64.0.0/10`）未放行。 | [udp/relay.go:17-23](file:///D:/go-project/gateway-szld/internal/redisyun/udp/relay.go#L17-L23)<br>[udp/relay.go:84-97](file:///D:/go-project/gateway-szld/internal/redisyun/udp/relay.go#L84-L97) | [redisyun.php:41-69](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisyun.php#L41-L69) |
| 7 | Redis 连接方式与环境变量加载 | 1. PHP `gfun` 每次操作新建 `Redis` 实例 `pconnect`，`gfun1::get_device_keys` 每次 `connect`+`close`；Go 使用 `go-redis/v9` 双库长连接池（DB 0 / DB 12），单次读写带 2s 超时。<br>2. Go 额外支持从 `.env` 文件读取配置及历史拼写 `REDIS_PROT` / `REDIS_PASSWD`（环境变量优先）。 | [store/store.go:1-184](file:///D:/go-project/gateway-szld/internal/redisyun/store/store.go#L1-L184)<br>[gateway/config.go:72-119](file:///D:/go-project/gateway-szld/internal/redisyun/gateway/config.go#L72-L119)<br>[cmd/redisyun/main.go:52-78](file:///D:/go-project/gateway-szld/cmd/redisyun/main.go#L52-L78) | [gfun.php:3-45](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/gfun.php#L3-L45)<br>[gfun1.php:3-15](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/gfun1.php#L3-L15) |
| 8 | 动态回调 `sign` 字段解码 | PHP 保留 `<macno>:start` / `<macno>:stop` 中的原始类型并交给 `http_build_query`，数组按键展开。当前 Go 兼容字符串、数字和布尔值（`true` 为 `1`，`false` 为 `0`，`null` 或缺值为空字符串）；数组和对象仍会以 JSON 文本作为单个表单字段发送。 | [store/store.go:129-171](file:///D:/go-project/gateway-szld/internal/redisyun/store/store.go#L129-L171) | [redisreal.php:362-387](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L362-L387)<br>[redisreal.php:409-434](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L409-L434) |
| 9 | 心跳时间域与星期时区 | PHP `gfun::gettime` 依赖宿主机/PHP 默认时区（且第 240 行存在变量名笔误 `$itme`）。Go 固定使用 `Asia/Shanghai`（无 tzdata 时退化为固定东八区 `UTC+8`），防止容器 UTC 时区导致设备时间偏移 8 小时。 | [protocol/frame.go:161-201](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/frame.go#L161-L201) | [gfun.php:239-250](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/gfun.php#L239-L250)<br>[redisreal.php:245-256](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L245-L256) |
| 10 | 表单编码与 JSON 键序 | PHP `http_build_query` 与 `json_encode` 按关联数组插入顺序输出；Go `EncodePHPForm` 与 `json.Marshal` 按键字典序输出（HTTP 表单与 JSON 语义完全等价，仅原始字符串键序不同）。 | [protocol/form.go:11-19](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/form.go#L11-L19)<br>[protocol/form.go:91-99](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/form.go#L91-L99) | [redisreal.php:198](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L198)<br>[redisreal.php:526](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L526) |
| 11 | `0084`/`0004` 日志与心跳无用变量 | 1. PHP 在 `0084`/`0004` 应答分支用 `echo` 打印包装后的 JSON（不发回调），且第 136 行有未赋值的 `$command` 死代码；Go 改为结构化 `slog.Info("device.server_info", ...)`。<br>2. PHP `updatebeat*` 中构造了 `$row['sign'] = md5("123456")` 但从未发送；Go 省略该无用变量。 | [handler/handler.go:471-496](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L471-L496)<br>[handler/handler.go:196-263](file:///D:/go-project/gateway-szld/internal/redisyun/handler/handler.go#L196-L263) | [redisreal.php:119-137](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L119-L137)<br>[redisreal.php:531-534](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L531-L534)<br>[redisreal.php:628-631](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L628-L631)<br>[redisreal.php:725-728](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L725-L728) |

---

## 二、未迁移的 PHP 方法（当前 `redisyun` 服务内未调用）

以下方法存在于原 PHP 目录中，但在 `redisyun.php` / `redisreal.php` 的实际请求链路中未被调用，Go 版本未做迁移。如外部脚本存在隐式依赖，需单独评估：

| # | PHP 类与方法 | 原用途说明 | PHP 原代码位置 |
|---|---|---|---|
| 1 | `Monitor::send10085` | 绑定 `0.0.0.0:10085` 主动发送 UDP 指令的静态方法（服务内零调用） | [redisreal.php:1112-1137](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L1112-L1137) |
| 2 | `Request::post` / `post3` / `sockpost` / `get` / `get2` | 其他历史 HTTP/Socket 请求封装（服务内仅调用 `Request::post2`） | [request.php:53-101](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/request.php#L53-L101) |
| 3 | `gfun::get_device_keys` / `get_keys` / `push_redis` / `pop_redis` / `range_redis` | 未使用的 Redis `KEYS`/List 封装（DB 12 设备状态实际走 `gfun1::get_device_keys`） | [gfun.php:20-30](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/gfun.php#L20-L30)<br>[gfun.php:46-60](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/gfun.php#L46-L60) |
| 4 | `gfun::get_total_millisecond` / `microtime_float` / `get_single` / `getrecordsql` / `getrecords` / `getrecord` / `getchildchar` / `hextostr` / `toasciistr` / `getweather` / `safeEncoding` / `getrecordchar` | 历史 520 考勤/消费/门禁记录解析、浮点转换、天气查询、编码转换等遗留工具函数 | [gfun.php:61-178](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/gfun.php#L61-L178)<br>[gfun.php:190-193](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/gfun.php#L190-L193)<br>[gfun.php:208-211](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/gfun.php#L208-L211)<br>[gfun.php:251-600](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/gfun.php#L251-L600) |

---

## 三、暂按 PHP 原样保留的疑似 Bug / 特殊约定

以下行为在原 PHP 中疑似存在缺陷或硬编码假设，Go 版本为保证线上无缝切换**当前已按 PHP 原样保留并在代码中标注 `TODO`**，待与设备固件及业务后端确认后再决定是否修复：

| # | 位置 / 现象 | 说明 | Go 代码位置 | PHP 原代码位置 |
|---|---|---|---|---|
| 1 | `ParseBeatBed` / `ParseModeBed` 的 `leg_heat_flag` | `back_heat_flag` 与 `leg_heat_flag` 均读取首字节 `bit0`（疑似 `leg_heat_flag` 应为 `bit1`）。 | [protocol/parser.go:253-257](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L253-L257)<br>[protocol/parser.go:365-368](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L365-L368) | [redisreal.php:457-458](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L457-L458)<br>[redisreal.php:969-970](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L969-L970) |
| 2 | `ParseModeMatt` 的 `status` 字段覆盖 | 第 1 字节 `bit0` 先赋给 `status`，随即被第 3 字节整字节数值覆盖，最终对外输出的是第 3 字节整数。 | [protocol/parser.go:329-337](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L329-L337) | [redisreal.php:887-893](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L887-L893) |
| 3 | 心跳扩展域固定起始偏移 `29` | `ParseBeatDefault` / `ParseBeatMatt` / `ParseBeatBed` 沿用 PHP 硬编码 `$start = 29`（隐含 `addrLen == 8`）。 | [protocol/parser.go:16-18](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L16-L18)<br>[protocol/parser.go:173](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L173)<br>[protocol/parser.go:209](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L209)<br>[protocol/parser.go:245](file:///D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go#L245) | [redisreal.php:451](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L451)<br>[redisreal.php:561](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L561)<br>[redisreal.php:659](file:///D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php#L659) |

---

## 四、目录分层结构（参考 `internal/message/`）

`internal/redisyun/` 按职责拆分为独立子包，避免所有业务堆叠在单一目录：

```text
internal/redisyun/
├── gateway/     # 配置加载与顶层服务编排（对齐 internal/message/gateway）
│   ├── config.go
│   └── gateway.go
├── udp/         # UDP 7518 分片监听与 7519 可选本地中转（对齐 internal/message/udp）
│   ├── server.go
│   ├── relay.go
│   └── relay_test.go
├── handler/     # 设备报文业务分派与各指令处理（对齐 PHP Monitor）
│   └── handler.go
├── protocol/    # 二进制帧头/解析/应答构造/CRC16/PHP 表单编码及单元测试
│   ├── crc.go
│   ├── form.go
│   ├── frame.go
│   ├── parser.go
│   ├── crc_form_test.go
│   └── parser_test.go
├── store/       # Redis DB 0 / DB 12 双库读写封装（对齐 internal/message/binding）
│   └── store.go
├── callback/    # 异步 HTTP 回调多通道分发器与本机回环直连
│   └── dispatcher.go
├── metrics/     # 轻量原子运行指标（被各层共享）
│   └── metrics.go
└── test/        # 端到端集成测试（对齐 internal/message/test）
    └── redisyun_test.go
```

## 五、交易回调可靠投递与 PHP 去重约定

09C0 开机成功、09C0 停机完成和 09C1 停机通知改由 DB0 待投队列补投，普通回调路径不变。Go 侧在请求头附加 `X-Gateway-Event-Id`，PHP 侧应按该值（或订单号加事件类型）做幂等处理，不能假设一次业务事件只到达一次。

| 项 | 约定 |
| --- | --- |
| 请求头 | `X-Gateway-Event-Id`，值形如 `start-{macno}-{sysnum}-{macnum}-{status}-{host}`、`stop-...`、`09C1_stop-{macno}-{sysnum}-{stop_type}-{host}`。 |
| 重试 | 网络错误或 HTTP ≥ 400 按退避重试，每次重试事件 ID 不变；超过最大次数后进入死信，不再自动投递。 |
| 补投 | 进程重启后继续投递 DB0 中未完成的记录，可能产生早于或晚于下发侧 15 秒超时通知的迟到回调。 |
| 去重 | 成功投递的业务事件在去重窗口内不会再投递，但跨进程、跨去重窗口的重复仍可能到达，消费端必须幂等。 |
| 目标 | 同一笔 09C1 通知发往 CBD 与 GZH 时事件 ID 不同（含改写前的原始主机），两个平台各自独立去重。 |

表单字段与原有 PHP 回调保持一致，新增信息只放在请求头，未改动任何表单键。
