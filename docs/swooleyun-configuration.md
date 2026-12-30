# SwooleYun HTTP 控制面网关配置与维护手册

> 返回总纲：[AGENTS.md](../AGENTS.md)

[SwooleYun 配置样例](../internal/swooleyun/.env.example) 列出当前程序读取的全部配置项与默认值。程序默认读取 `internal/swooleyun/.env`，也可通过环境变量 `SWOOLEYUN_ENV_FILE` 指定自定义路径；优先级固定为 **进程环境变量 > `.env` 文件 > 程序默认值**。

## 启动命令

```powershell
Copy-Item -LiteralPath internal/swooleyun/.env.example -Destination internal/swooleyun/.env
go run ./cmd/swooleyun
```

```bash
cp -n internal/swooleyun/.env.example internal/swooleyun/.env
go run ./cmd/swooleyun
```

## 核心配置项

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `SWOOLEYUN_HTTP_ADDR` | `0.0.0.0:8082` | HTTP 监听地址，与线上 PHP EasySwoole 端口保持一致。 |
| `REDIS_HOST` / `REDIS_PORT` / `REDIS_PASSWORD` | `127.0.0.1` / `6379` / 空 | Redis 连接配置（兼容 `REDIS_PROT` / `REDIS_PASSWD`）。 |
| `SWOOLEYUN_REDIS_DB` | `0` | 主业务库，与 `redisyun`、`message` 共用设备与终端在线状态。 |
| `SWOOLEYUN_REDIS_POOL_SIZE` | `64` | Redis 连接池大小。 |
| `DEVICE_RELAY_HOST` / `DEVICE_RELAY_PORT` / `DEVICE_RELAY_SECRET` | `127.0.0.1` / `7519` / 空 | 默认使用同机中转。端口和可选密钥须与 `redisyun` 一致。显式留空主机名时切换到直连。 |
| `SWOOLEYUN_UDP_BIND_ADDR` | `0.0.0.0:7518` | 仅在 `DEVICE_RELAY_HOST` 为空时生效。直连时 Go `swooleyun` 启动即绑定，并持续占用此 UDP 源端口。 |
| `MESSAGE_HOST` / `MESSAGE_PORT` / `SWOOLEYUN_MESSAGE_ADDR` | `127.0.0.1` / `19999` | `sendMessage` 转发至 `message` 网关的 UDP 地址。 |
| `SWOOLEYUN_STOP_WAIT_SECONDS` | `5` | `stop` 接口同步等待 `<macno>:09C002<sysnum>` 的秒数；设为 `0` 可发包即返回（跳过 5 秒空等）。 |
| `SWOOLEYUN_OTA_WORKERS` / `SWOOLEYUN_OTA_MAX_MB` | `8` / `16` | OTA 升级并发设备数上限与单固件最大体积（MiB）。 |
| `SWOOLEYUN_LOCAL_LOOPBACK_HOSTS` | `cbd.cbdjj.com,gzh.cbdjj.com,cbd.rdhkj.com,47.107.102.243` | 本机公网域名回环消除名单（80 端口直连 `127.0.0.1:80` 并保留原 `Host` 头）。 |
| `SWOOLEYUN_LOG_LEVEL` / `SWOOLEYUN_LOG_DIR` / `SWOOLEYUN_LOG_RETENTION_DAYS` | `INFO` / `internal/swooleyun/log` / `15` | 日志等级、按天滚动日志目录与保留天数。 |

## 生产 UDP 端口

`COMPAT` 原 PHP 生产配置默认直连。三个 Go 服务独立运行时，两端默认启用本机中转。升级旧环境时检查进程环境变量和两份 `.env`，将已有的 `DEVICE_RELAY_HOST=` 改为 `DEVICE_RELAY_HOST=127.0.0.1`。显式空值会覆盖程序默认值。

`FIXME` 当前 UDP 中转协议没有转发确认。发送端写入成功只说明本机接受了数据报。若接收端未启动或密钥不匹配，设备仍可能收不到指令。部署时先确认 `redisyun` 已监听 `127.0.0.1:7519`，再用测试设备核对应答。

生产对外仍只开放 UDP `7518`、TCP `8082`、TCP `9999` 和 UDP `19999`。PHP 的 HTTP 网关监听 `8082`，直连下发时每次创建 UDP 客户端，短暂绑定本地 `7518` 作为源端口，发送后关闭。Go 直连模式改为在启动时创建并复用长期绑定 `7518` 的 socket。Go `redisyun` 也用 `net.ListenUDP` 绑定 `7518` 收设备回包，因此两者在同一网络命名空间使用相同地址时会争用该端口。 [PHP ShouhuojiCtl::send](/D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/App/Controller/Api/ShouhuojiCtl.php:416) · [Go 直连绑定](../internal/swooleyun/udp/sender.go#L91) · [Go redisyun 设备监听](../internal/redisyun/.../server.go#L147)

同机部署独立的 Go 进程时，在 `redisyun` 和 `swooleyun` 两端都配置 `DEVICE_RELAY_HOST=127.0.0.1`、`DEVICE_RELAY_PORT=7519`，并在 `redisyun` 配置 `DEVICE_RELAY_BIND=127.0.0.1`。启动 `redisyun` 后再启动 `swooleyun`。下行从 `swooleyun` 进入本机 `127.0.0.1:7519`，由 `redisyun` 用原来的 `7518` socket 发往设备，设备回包仍由该 socket 接收。防火墙维持原来的四个对外端口。独立部署且直连源地址可供设备通信时，可留空 `DEVICE_RELAY_HOST`，由 `swooleyun` 直接绑定其部署环境中的 `7518`。 [Go redisyun 转发](../internal/redisyun/.../relay.go#L51)

## 定位 2.0 下发（默认开启）

只接受 `POST /api/shouhuojictl/amap2`。PHP 在 `X-Location-Command-Token` 中发送独立令牌，使用 `application/json`，不传查询参数。请求体上限 4 KiB。三个字段均为字符串，示例见[设备定位 2.0 协议](设备定位2.0协议.md)。旧 `amap` 和 `09C8` 的处理不变。

| 配置项 | 默认值 | 要求 |
| --- | --- | --- |
| `SWOOLEYUN_GEO2_ENABLE` | `1` | 未设置或留空时开启。设为 `0` 可关闭，其他非空非 `1` 的值也会关闭 |
| `SZLD_GEO2_TOKEN_DIR` | 空 | 与 PHP 共用的私有口令目录。保留原环境口令，启用步骤见[内部通讯口令](设备定位2.0协议.md#内部通讯口令)。 |
| `SZLD_GEO2_COMMAND_TOKEN` | 空 | 与 PHP 下发端一致，和回调令牌分开保管。留空时 `amap2` 返回 503，旧控制接口仍可用 |

网关忽略旧机号和硬件版本名单。机号仍须为 16 位大写十六进制，保留前导零。下发只使用[收包服务](redisyun-configuration.md#定位-20-收包和回调)记录的有效心跳，要求地址类型为 `0x06`、收包不足 60 秒、目标为合法 IPv4 和 UDP 端口。旧 `:COM` 记录不能代替心跳。不支持 `09CC` 的老设备若未应答，按正常超时处理。

下发前检查设备升级状态和 OTA 管理器的占用标记。设备忙时返回 409。

下发依赖 UDP 中继，默认走 `127.0.0.1:7519`。专用日志按北京时间写入 `SWOOLEYUN_LOG_DIR/geo2/`，沿用 `SWOOLEYUN_LOG_RETENTION_DAYS`，限制目录及文件访问权限。中继未启用或专用日志初始化失败时，仅关闭新下发功能。

HTTP 200 且 `code=1` 时，`data.request_id` 对应原请求。`accepted` 表示中继发送成功，`duplicate` 只表示同机同号已有登记。请求过期、端点和升级占用检查在请求去重之前执行。

请求号按机号登记 24 小时，登记时设置同机 60 秒冷却。发送失败或发送前超时会尝试撤销登记。跨机复用请求号返回 409。

收包上限取 `expires_us` 和登记后 15 秒的较早者。待投数据进入收包进程的内存队列，重试截止时间按实际收包时间加 120 秒计算。详见[收包与回调](redisyun-configuration.md#定位-20-收包和回调)。

| HTTP | 失败原因（`code=0`，详见 `msg`） |
| --- | --- |
| 403 / 405 | 鉴权失败 / 方法错误 |
| 404 / 410 | 设备离线 / 请求已过期 |
| 409 | 同机忙或请求号跨机复用 |
| 413 / 415 / 422 | 请求体过大 / 内容类型错误 / 参数、地址类型或端点不符合要求 |
| 503 | 未启用、缺少下发令牌、存储不可用或中继发送失败 |

配置变更需由运维更新生效环境并重启 `swooleyun`。暂停时将开关设回 `0`，保留收包和回调处理在途请求。此功能复用原 Redis 和 UDP 中继，不新增进程。

## 已迁移业务接口

均同时支持 `GET`/`POST`、大小写不敏感路径以及 `.html` / `/index.html` 等 EasySwoole 历史后缀：

- `/api/ShouhuojiCtl/start`（0x09C001 开启 + 15 秒无应答原子超时回调）
- `/api/ShouhuojiCtl/stop`（0x09C101 停止，兼容 `:jump` 覆盖流水号）
- `/api/ShouhuojiCtl/mode`、`/api/ShouhuojiCtl/modeSet`（0x09C6 模式设置，同设备串行防串包）
- `/api/ShouhuojiCtl/prescription`（0x09CA 处方频率表 -> 0x09CB 应答，见下方[处方下发](#处方下发09ca09cb)）
- `/api/ShouhuojiCtl/amap`（0x09C8 高德定位查询）
- `/api/ShouhuojiCtl/check_upgrade`（0x09C2 升级查询，最长 20 秒）
- `/api/ShouhuojiCtl/upgrade`（0x09C3 异步分块 OTA 升级，512B 分块 + 0xFF 补齐 + 块内与整帧 CRC16）
- `/api/ShouhuojiCtl/sendMessage` / `sendmessage`（校验终端 60 秒在线后经 UDP 19999 转发至 `message` 网关，透传 `trace_id`）
- 健康检查：`/`、`/api/`、`/healthz`

## 处方下发（09CA/09CB）

`POST /api/ShouhuojiCtl/prescription` 下发 `0x09CA` 后，按以下策略等待 `0x09CB` 应答：

- **共享订阅即时唤醒**：`redisyun` 写完 `<macno>:09CB` 后向 `szld:prescription:ack:<db>` 发布大写机号（50ms 超时，发布失败不计入主库熔断）；`swooleyun` 进程级复用一条订阅连接即时唤醒等待请求。通知丢失、订阅被拒、连接断开或对端仍为旧版 `redisyun` 时，自动降级为原有轮询（默认 100ms），到期前再补读一次。
- **处方编号精确匹配**：从实际下发帧的数据域首字节（`frame[18]`，单字节无符号 `0..255`）提取期望 `prescription_no`，要求应答 `ctime >= sendTime` 且 `data.prescription_no` 与之完全一致，防止迟到包或旧包误确认。不能使用 HTTP 入参 `prescription_no`（兼容历史数据中载荷首字节与库表编号不一致的处方）。
- **错相短重试**：默认按 `[280ms, 370ms, 600ms, 1000ms, 750ms]` 最多发送 5 次（发包时刻 `0 / 0.28s / 0.65s / 1.25s / 2.25s`，总计 3.0s，第 2/3/4/5 发相位相对首包偏移 `+280ms/+650ms/+250ms/+250ms`），避开设备 1 秒状态上报窗口。重试之间不删 `:09CB`、不更新 `sendTime`，并刷新设备 `:COM` 地址以适应 NAT 端口变更。若 `SyncWaitTimeout < 3s` 则按上限截断。
- **发版与回滚顺序**：设备协议、HTTP JSON 响应、Redis 键与端口均不变，无新增配置或依赖。发布时先更新并重启 `redisyun`，再更新并重启 `swooleyun`；回滚时先恢复 `swooleyun`，再恢复 `redisyun`。

## 固件升级

`upgrade` 在检查文件前预留设备席位。同机重复升级直接拒绝，不发失败回调。`check_upgrade` 在查询入口和发包前检查席位，发现占用就返回 `code=0`、`设备升级中`，不取消已发出的查询。

固件下载后，swooleyun 在首帧发送前为本次升级订阅一次 Redis 频道，所有块复用同一订阅。默认最多 8 台设备并发，需预留 8 条订阅连接。redisyun 成功写入原键 `<机号>:update` 后，向 `szld:ota:ack:<db>:<大写机号>` 发布 `1`，其中 `<db>` 是双方共用的 Redis 业务库编号。通知只唤醒读键，判断结果仍以键值为准。

要加速应答，Redis 必须允许 redisyun 发布、swooleyun 订阅对应频道。通知丢失、权限不足、订阅断开或对端仍是旧版时，仍可每 300 毫秒轮询原键，到期再读一次。混用期间，重传策略取决于 swooleyun 的版本。旧版会忽略通知。新版订阅失败时记录 `ota.poll_fallback`，可查 `ota.chunk_ack` 的 `source` 区分通知（`event`）、轮询（`poll`）和到期读取（`deadline`）。

每块从首次发送开始按以下时长等待应答。超时后按原偏移重发原帧，进入下一档。最后一档仍超时则终止升级。

- 中间块前三次各等 500 毫秒，之后依次等 3、5、8、15 秒。连续超时最多重传 6 次，共发 7 次。
- 首块首次等 15 秒，末块首次等 30 秒。只有一块时按末块算。超时重传后依次等 5、8、15 秒，连续超时最多重传 3 次，共发 4 次。
- 收到 `status=1/2` 立即重传，默认最多重传 5 次，沿用当前等待档位。两类重传混合时，每块含首次最多发 7 次。未知整数状态或到期读取 Redis 失败时终止升级。
- 只有 `status=0` 才推进进度。`<机号>:upgrade_speed` 按已确认块数占总块数的百分比向下取整，任务结束时清理。重传成功后若还有下一块，先静默 300 毫秒，再按发送流程清旧应答。上行 `09C3` 不带偏移量，静默窗无法排除更晚到达的重复应答。

按机号、版本和偏移量对照 `ota.chunk_sent`、`relay.ota_chunk_written`、`ota.chunk_ack` 和 `ota.chunk_timeout`。中转写入成功仅表示本机 UDP 写入成功。`ota.task_finished` 汇总重传和耗时。任务结束后释放席位，若提供回调地址则发一次表单，含 `macno`、`code`（成功 1、失败 0）、`msg`、`time` 和可选的 `task_id`。用 `ota.callback_sent` 或 `ota.callback_failed` 核对发送结果，另查业务端是否更新状态。

验收时让一个中间块持续无应答，核对同一偏移的 7 条 `ota.chunk_sent` 日志中 `timeout` 是否依次符合上述档位。首块、末块和单块固件分别模拟连续超时，均应只发 4 次。混合重传时检查 `reason=wrong_ack` 的等待时间与上一次相同，且每块总发送次数不超过 7 次。

本机 Windows 单设备模拟（miniredis、环回 UDP、上行直接调用 HandlePacket，无额外延迟），同一份 28,644 字节固件每组跑 1 次。新版发送端配旧收包端（41c20cb，临时 overlay）从提交到成功回调用时 17.2633067 秒，配新版收包端用时 121.8692 毫秒。两组均确认 56 包、零重传，分别全部通过轮询和通知读到应答。该结果不代表真机耗时。

重传策略对照在 Windows 本机使用 1 台模拟设备和 28,387 字节合成固件（56 块）。下行走环回 UDP，上行直接调用实际解析器并使用 miniredis。模拟设备延迟 200 毫秒应答，第 19、28、31、38、42、50 块各漏答 1 次，第 54 块漏答 2 次。旧版（`ade8638`）跑 1 次耗时 39.628 秒，新版独立跑 2 次分别耗时 17.505 秒和 17.536 秒。三轮均下发 64 次、超时 8 次、成功回调 1 次。另有一轮与其他测试并行时，第 47 块额外重传 1 次，原因未确认。以上均为模拟结果，不能据此推算真机耗时。

本地执行 `go test -count=1 ./internal/swooleyun/... ./internal/redisyun/...`。设备协议、回调、Redis 键和端口不变，无新增服务、依赖或配置项。等在途升级结束后，先更新并重启 redisyun，再更新并重启 swooleyun。回滚时先恢复并重启旧版 swooleyun，再恢复并重启旧版 redisyun。真机仍需逐机型验证同偏移重传、整块和非整块末包，重启后核对实际版本。

## 开机超时与 PHP 差异

- `COMPAT` Go 发包前预留监控名额，并一次写入 `<macno>:start` 与 `<macno>:response_<sysnum>`。名额用尽时返回 `code=0`、`服务繁忙`，Redis 写入报错时返回 `code=0`、`发送失败`。两种情况均在发包前返回。PHP 在成功发包后才写超时记录。
- `COMPAT` Go 用单次定时器在默认 15 秒时原子比较并删除记录。Redis 记录携带本次受理的唯一标识，旧定时器遇到同流水的新记录时直接退出。唯一标识只用于存储，回调字段沿用 PHP。UDP 发送失败时按快照清理本次监控键，设备级 `:start` 回调地址沿用 PHP 的保留行为。
- `FIXME` 设备 ACK 只携带业务流水号。重复下发同一流水时，收包端仍会按原协议删除该流水的监控键，无法区分 ACK 属于哪一次下发。已投递的成功回调与恰好到期的超时回调仍可能竞态，平台按订单状态处理。 [设备 ACK 处理](../internal/redisyun/handler/handler.go#L301)
