# RedisYun 配置与维护手册

[RedisYun 专用配置样例](../internal/redisyun/.env.example)可作为新环境的起点。它列出当前程序读取的配置、样例值及用途。需要保留已有线上设置时，先把对应值迁入新文件，再切换启动配置。连接密码和中转密钥填写在部署环境中，样例中的空密码用于本地无认证的 Redis。

## 选择配置文件

程序默认从当前工作目录读取 `internal/redisyun/.env`，也可通过进程环境变量 `REDISYUN_ENV_FILE` 指定自定义配置文件路径。以下命令从仓库根目录启动，分别适用于 Windows PowerShell 和 Linux：

```powershell
$config = 'internal/redisyun/.env'
if (-not (Test-Path -LiteralPath $config)) {
    Copy-Item -LiteralPath internal/redisyun/.env.example -Destination $config
}
# 按目标环境修改 $config 后直接启动（默认即读取 internal/redisyun/.env）。
go run ./cmd/redisyun
```

```bash
cp -n internal/redisyun/.env.example internal/redisyun/.env
# 按目标环境修改 internal/redisyun/.env 后直接启动。
go run ./cmd/redisyun
```

读取优先级为进程环境、配置文件、程序默认值，同一来源中标准键优先于旧别名。进程环境的空值也属于显式配置，例如 `REDIS_PASSWORD=` 会清除文件里的密码。文件缺失时使用进程环境和默认值。文件存在但读取或解析失败会阻止启动。`REDISYUN_ENV_FILE` 只在进程环境中设置，配置随进程启动加载。

消息网关与 RedisYun 已各自独立维护配置文件：消息网关使用 `internal/message/.env`（样例见 `internal/message/.env.example`），RedisYun 使用 `internal/redisyun/.env`（样例见 `internal/redisyun/.env.example`）。

## 配置项

### Redis

| 配置项 | 程序默认值 | 用途 |
| --- | --- | --- |
| `REDIS_HOST` | `127.0.0.1` | 单节点 Redis 主机名或 IP，两个客户端共用。 |
| `REDIS_PORT` | `6379` | Redis TCP 端口，范围 `1–65535`。旧别名 `REDIS_PROT`。 |
| `REDIS_PASSWORD` | 代码保留旧版默认密码 | Redis 认证密码。旧别名 `REDIS_PASSWD`。样例显式设为空，用于无密码的本地 Redis。 |
| `REDISYUN_MAIN_DB` | `0` | 主业务库，保存设备 UDP 地址、机型、交易回调配置和上报结果。 |
| `REDISYUN_DEVICE_DB` | `12` | 设备状态库，影响心跳回包的 `enable`、`disable` 和 `hidden` 状态。 |
| `REDISYUN_DEVICE_PREFIX` | `gdnjzncdxt_` | 状态键前缀，后接机号，例如 `gdnjzncdxt_0011223344556677`。 |
| `REDISYUN_REDIS_POOL_SIZE` | `128` | 每个 go-redis 客户端的基础连接池大小，须为正整数。主业务库和设备状态库分别创建连接池。 |

`REDISYUN_REDIS_POOL_SIZE=128` 会为两个池分别设置 `PoolSize=128`。每池的 `MinIdleConns` 是 `min(16, PoolSize)`，默认各为 16；若改为 `8`，每池最小空闲目标随之改为 8。代码未设置 go-redis 的 `MaxActiveConns`，因此基础池大小不能用来推导 Redis 的硬连接数上限。连接、读、写超时各为 1 秒，存储层另给每次 Redis 操作设置 500 毫秒上下文期限，并为主库（DB 0）和设备状态库（DB 12）分别配备独立熔断器与本地影子缓存（连续实例级故障 5 次打开熔断、3 秒冷却半开探测）。

启动时程序探测两个逻辑库。两库探活成功会记录 `Redis 双库连接成功`。遇到连接或认证故障，程序记录警告并继续启动 UDP 监听；熔断或短暂故障时，`mtype` 与设备状态优先回退到本地影子缓存（30 分钟有效、确认删键即失效），未命中时心跳采用默认状态应答。设备状态键缺失与 Redis 请求出错分别计数。

### UDP、回显和中转

| 配置项 | 程序默认值 | 用途 |
| --- | --- | --- |
| `REDISYUN_UDP_ADDR` | `0.0.0.0:7518` | IPv4 主监听。设备上报、回包和中转下行共用它。 |
| `REDISYUN_WORKERS` | `64` | 共享业务 worker 数；未设置时兼容回落到旧配置 `REDISYUN_SHARDS`。每台设备维护独立串行队列，跨设备并发执行。 |
| `REDISYUN_MAX_PENDING_BYTES` | `134217728`（128 MiB） | 所有设备等待队列的全局估算内存上限（含任务开销）。达到 60% 触发软水位告警，达到上限时对收包施加背压等待而非直接丢包。 |
| `REDISYUN_COALESCE_HEARTBEAT` | `true` | 仅合并同设备队尾相邻、同类、同来源地址且 CRC 和长度正常的 `0902` 心跳。启用旧坐标采集后，完整扩展心跳还须两段坐标原文相同。 |
| `REDISYUN_LOG_LEVEL` | `INFO` | 日志阈值，兼容旧键 `LOG_LEVEL`。常用值为 `DEBUG`、`INFO`、`WARN`、`ERROR`。 |
| `REDISYUN_LOG_DIR` | `internal/redisyun/log` | 按天滚动的日志文件目录，留空则仅输出到标准错误。 |
| `REDISYUN_LOG_RETENTION_DAYS` | `15` | 日志文件最多保留天数，`0` 表示不自动清理。 |
| `REDISYUN_ECHO_UNKNOWN` | 根据日志级别和环境推导 | 显式 `true` 时，非设备包收到 `Received:` 回显。显式 `false` 关闭。省略或留空时，`DEBUG` 或 `SZLD_ENV=development` 会开启。 |
| `DEVICE_RELAY_HOST` | `127.0.0.1` | 默认开启同机中转，显式留空关闭。值为 `127.0.0.1` 或 `localhost` 时默认只绑定环回地址，其他非空值默认绑定 `0.0.0.0`。 |
| `DEVICE_RELAY_BIND` | 根据 `DEVICE_RELAY_HOST` 推导 | 显式指定中转监听的本地 IPv4 地址。单独填写此项不会开启中转。 |
| `DEVICE_RELAY_PORT` | `7519` | 留空也使用默认端口，范围 `1–65535`。 |
| `DEVICE_RELAY_ALLOW_IPS` | 空 | 逗号分隔的来源 IP 字面值，支持多项。未配置时按代码允许环回、私网和链路本地等地址。配置了名单但所有项无效时，中转拒绝请求，并在启动时记录 `relay.invalid_allow_ip`。 |
| `DEVICE_RELAY_SECRET` | 空 | 非空时校验发送端 JSON 的 `secret`。两端按原始字节匹配，进程环境变量中的首尾空格也参与校验。 |

### HTTP 回调

| 配置项 | 程序默认值 | 用途 |
| --- | --- | --- |
| `DEVICE_CALLBACK_URL` | 空 | 可选回调基地址，留空时使用业务原地址。有值时选中的固定域名会使用新基地址和原始转义路径。 |
| `REDISYUN_LOCATION_URL` | 空 | 为空关闭旧坐标采集和补投。启用时填本站的完整 `/api/device_location/report` 地址，独立于固定回调改写。 |
| `SZLD_GEO_TOKEN` | 空 | 旧 report 令牌，与 PHP 一致，至少 32 字节，建议从环境注入。 |
| `REDISYUN_LEGACY_GEO_CAPTURE` | `1` | 设为 `0` 只停止从 `0902`、`09C8` 新增旧坐标。保留旧地址和令牌即可继续补投。 |
| `DEVICE_CALLBACK_HOST` | `cbd.cbdjj.com` | 改写时选用的原域名，可以选 `cbd.cbdjj.com` 或 `gzh.cbdjj.com`。另一个固定域名会被跳过。第三方动态目标维持原地址。 |
| `REDISYUN_CRITICAL_QUEUE_SIZE` | `2048` | 固定高优通道的等待队列容量。动态 `09C0` 通道队列容量为 `max(64, 此值 / 4)`。 |
| `REDISYUN_CRITICAL_WORKERS` | `16` | 固定高优通道的 worker 数。动态 `09C0` 通道共享 `max(2, 此值 / 2)` 个 worker。 |
| `REDISYUN_HEARTBEAT_QUEUE_SIZE` | `4096` | CBD 和 GZH 各自的心跳队列容量。其他目标共享 `max(128, 此值 / 4)` 容量。 |
| `REDISYUN_HEARTBEAT_WORKERS` | `16` | CBD 和 GZH 各自的心跳 worker 数。其他目标共享 `max(2, 此值 / 4)` 个 worker。 |

回调按改写后的最终域名分配通道。比如将 CBD 回调指向本机测试接收地址时，该心跳流量会走其他目标共享通道。动态 `09C0` 的同目标配额统计排队中和执行中的任务，配额大小等于动态通道总队列容量。动态回调与固定高优回调隔离，各动态目标之间仍共享 worker。

默认回调连接超时为 5 秒、总请求超时为 8 秒，由代码设置。队列满时拒绝本次入队并写限流日志。分发器发送失败会记录结果，业务层未配置自动重试。正常停机先停止收包，随后排空 UDP 分片，再排空 HTTP 回调。两个阶段共用 10 秒期限，超时后会取消对应工作并等待 worker 退出。

旧定位回调使用独立的 `redisyun:geo:` 队列和两个投递协程，按同设备接收顺序处理。与交易队列共用超时、轮询、容量、租约和退避参数，各自单独计数限流。停采保留原手动命令、心跳应答、在线判定、OTA 和 `:COM`、`:jump`、`:09C8`。队列和业务确认规则见[设备定位](设备定位.md)。

### 定位 2.0 收包和回调

| 配置项 | 程序默认值 | 用途 |
| --- | --- | --- |
| `REDISYUN_GEO2_URL` | 空 | 留空关闭快照、心跳时间扩展和 09CC 回调。填写本站完整 `/api/device_location/collect` 地址后启用。仅允许 HTTPS 或本机回环 HTTP，禁止附加查询参数、片段和用户信息。 |
| `SZLD_GEO2_TOKEN_DIR` | 空 | 与 PHP 共用的私有口令目录。保留原环境口令，启用步骤见[内部通讯口令](设备定位2.0协议.md#内部通讯口令)。 |
| `SZLD_GEO2_CALLBACK_TOKEN` | 空 | 启用时必填，至少 32 字节，不得有控制字符或首尾空白。与 PHP collect 一致，独立于旧令牌和下发令牌。 |
| `REDISYUN_GEO2_PAYLOAD_KEY` | 空 | 仅兼容读取旧配置，当前内存队列不使用此密钥。旧 `.env.example` 中的必填提示已过时。 |
| `SZLD_GEO2_LOG_DIR` | `REDISYUN_LOG_DIR/geo2` | 北京时间按天写入私有业务目录，沿用 `REDISYUN_LOG_RETENTION_DAYS`。普通日志目录为空时须显式指定专用目录。 |

接收端和[下发端](swooleyun-configuration.md)应使用同一个主 Redis 库。下发开关默认开启，无需配置机号和硬件版本名单。收包端仍需配置回调地址、令牌和可写的私有日志目录，才能记录定位心跳。

收到类型为 `0x06`、校验通过且正文完整的扩展心跳后，网关先按收包时间保存最多 60 秒的端点快照，再向 CBD 的 `beat`、`beat_matt`、`beat_bed` 表单附加 `usage_received_us`。GZH 和旧心跳缓存保持原样。无有效收包时间或快照写入失败时保留旧回调。

`09CC` 不回显、不发 ACK、不更新 `:COM`。校验和认领规则见[设备定位 2.0 协议](设备定位2.0协议.md)。Redis 保存心跳和等待状态。回调正文进入进程内队列（2048 个缓冲位、4 个投递协程），满队列时已认领的回包可能丢失。重启不会恢复待投正文。停用时先停下发，确认在途任务结清后再清空 `REDISYUN_GEO2_URL` 并重启收包服务。

专用日志含网络标识与校验通过的报文，请限制目录访问权限。凭证和含鉴权参数的原文会被排除。普通 DEBUG 日志不打印 09CC 原包。启用时若配置校验或日志初始化失败，收包服务会拒绝启动，须修正配置或清空新地址后再启动。

### 交易回调可靠补投

09C0 开机成功、09C0 停机完成和 09C1 停机通知不再直接进入内存队列：先由 Lua 在 DB0 原子写入待投记录，开机成功场景在同一脚本内删除 `{macno}:response_{sysnum}`，因此监控键只会在记录落库后消失。登录、心跳、模式、升级查询等普通回调仍走原有内存队列，行为不变。

| 配置项 | 程序默认值 | 用途 |
| --- | --- | --- |
| `REDISYUN_OUTBOX_WORKERS` | `max(2, REDISYUN_CRITICAL_WORKERS / 4)` | 投递协程数，限制同一下游并发。 |
| `REDISYUN_OUTBOX_POLL_MS` | `500` | 认领到期记录的轮询间隔；新记录另有即时唤醒。 |
| `REDISYUN_OUTBOX_LEASE_SECONDS` | `30` | 单条记录的处理租约，短于两倍回调总超时会被自动抬高。 |
| `REDISYUN_OUTBOX_RETRY_BASE_MS` | `1000` | 首次失败后的重试间隔。 |
| `REDISYUN_OUTBOX_RETRY_MAX_SECONDS` | `300` | 重试间隔上限。 |
| `REDISYUN_OUTBOX_MAX_ATTEMPTS` | `20` | 单条记录最大投递次数，`0` 表示不限。 |
| `REDISYUN_OUTBOX_MAX_PENDING` | `100000` | 待投队列数量上限。 |
| `REDISYUN_OUTBOX_RETENTION_HOURS` | `168` | 待投与死信记录的保留时长。 |
| `REDISYUN_OUTBOX_DEDUPE_HOURS` | `24` | 成功投递后去重标记的保留时长。 |
| `REDISYUN_OUTBOX_WAKE_QUEUE` | `256` | 本地唤醒通道容量，满时由轮询兜底。 |

DB0 键结构：`redisyun:cb:pending`（ZSET，成员为事件 ID、分值为下次可投递毫秒时间）、`redisyun:cb:job:{eventID}`（记录 JSON）、`redisyun:cb:lease:{eventID}`（处理租约）、`redisyun:cb:done:{eventID}`（去重标记）、`redisyun:cb:dead`（死信 ZSET）。可直接用 `ZCARD redisyun:cb:pending` 观测积压，用 `ZRANGE redisyun:cb:dead 0 -1` 查看死信。

投递请求附加 `X-Gateway-Event-Id`，由事件名、机号、系统流水、设备流水、状态和原始目标主机（含端口）等组成。新下发的指令在回调目标中保存 `_attempt`，并将其追加到事件 ID，便于同一订单续开。09C1 使用最近一次开机标识，两个平台分别去重。旧缓存无标识时仍使用原格式。重试和重启补投沿用首次入队的事件 ID 与 `X-Gateway-Created-Ms`。设备本身不回传下发标识，同流水续开后才收到的上一轮设备包仍有歧义。

记录落库失败或队列满时，服务不会删除开机监控键，由下发侧 15 秒超时回调失败结果兜底；09C0 停机完成和 09C1 停机没有监控键，会退回内存回调队列做尽力投递，事件 ID 保持不变。正常停机在 10 秒期限内排空待投记录，超时则取消在途请求并释放租约，未完成记录留待重启补投。

## 常见排查入口

| 表现或日志 | 首先核对 |
| --- | --- |
| Redis 探活失败，服务仍显示已启动 | 确认实际配置文件位置、环境覆写、认证密码、逻辑库编号以及数据库是否可达。 |
| 心跳正常，但状态与下游配置不同 | 检查设备状态库和键前缀。对照 Redis 中实际的机号键及 `enable`、`disable`、`hidden`。 |
| `udp.queue_soft_watermark` / `udp.backpressure_wait` | 积压接近或触及 `REDISYUN_MAX_PENDING_BYTES`，优先排查 Redis 耗时（看是否触发 `redis.circuit_open`）与 `REDISYUN_WORKERS`。 |
| `callback.*_queue_full` | 按事件和最终目标域名确认队列，核对回调 URL 改写后的归属，再检查下游响应时延。 |
| `callback.post_failed` 或 `callback.http_status` | 前者查看 URL、连接和请求超时，后者查看下游 HTTP 错误码。 |
| `callback.outbox_retry` / `callback.outbox_dead_letter` | 交易回调正在补投或已转死信。核对 `record.event_id`、`status` 和 `error`，用 `ZRANGE redisyun:cb:dead 0 -1` 查死信成员并用 `GET redisyun:cb:job:{eventID}` 查内容。 |
| `callback.outbox_publish_failed` | DB0 写入失败或队列满，开机监控键会保留。先确认 DB0 可用与 `REDISYUN_OUTBOX_MAX_PENDING`，再检查下发侧超时通知是否已触发。 |
| `callback.outbox_claim_failed` | 轮询认领失败，通常伴随 `redis.circuit_open`。检查 DB0 连接和熔断状态。 |
| `redisyun.stopped` 中 `replies_sent` 高于客户端回包数 | 该计数表示数据已写给本地 UDP socket。结合客户端超时和网络数据定位差值。 |

读取配置和默认值从 [gateway/config.go](../internal/redisyun/gateway/config.go) 开始。收包与关停见 [udp/server.go](../internal/redisyun/udp/server.go)，按指令读写 Redis 和生成应答见 [handler/handler.go](../internal/redisyun/handler/handler.go)，回调路由和队列见 [callback/dispatcher.go](../internal/redisyun/callback/dispatcher.go)。实测部署与兼容性结论见 [PHP 与 Go 部署对照及实测报告](redisyun-deployment-parity.md)。

交易回调的投递与重试见 [callback/outbox.go](../internal/redisyun/callback/outbox.go)，DB0 待投队列的 Lua 脚本见 [store/outbox.go](../internal/redisyun/store/outbox.go)，与 PHP 的事件 ID 去重约定见 [PHP 兼容性差异](redisyun-php-compat.md#五交易回调可靠投递与-php-去重约定)。
