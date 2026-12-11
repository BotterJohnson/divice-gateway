# API 与原始方法维护文档

> 返回总纲：[AGENTS.md](../AGENTS.md)

本文件作为 `gateway-szld` 全仓库对外接口、内部核心导出方法及历史兼容项的**统一维护台账**。
任何 API、配置项或导出方法发生**新增、签名变更、过期弃用或删除**时，必须同步更新本文档与源码注释。

---

## 1. 生命周期与维护规则

| 状态 | 含义 | 代码要求 | 文档要求 |
| --- | --- | --- | --- |
| `Active` | 当前推荐使用的正式接口/方法 | 保持清晰中文注释与单测覆盖 | 列入对应模块台账 |
| `Deprecated` | 已有替代方案或进入淘汰期的兼容接口 | 必须在 Go 注释末尾另起一段标注标准 `// Deprecated: 请改用 XXX，...`（便于 IDE/gopls 高亮提示） | 在本文档第 5 节登记替代方案与移除条件，并在台账中标注 `Deprecated` |
| `Removed` | 已确认全仓库及外部调用方均无引用后彻底删除 | 删除源码、旧单测及无关配置解析；同步检查 `go build ./...` 与 `go test ./...` | 从活跃台账移出，在本文档第 5 节“已删除/未迁移记录”留档说明去向 |

### 弃用与删除标准流程

1. **先查引用**：准备弃用或删除任何方法/字段/配置前，先在全仓库检索引用（含 `cmd/`、`internal/`、`docs/`、`.env.example`）：
   ```powershell
   Get-ChildItem -Recurse -Include *.go,*.md,*.env* | Select-String -Pattern "<方法名或配置名>"
   ```
2. **外部仍可能依赖（如旧 `.env`、旧 PHP 协议、下游回调）**：
   - 先标为 `Deprecated`，在代码中加 `// Deprecated: ...` 注释，保留兼容回落，并记录到本文档第 5 节。
3. **确认全仓库与外部均不再使用**：
   - 直接删除死代码（避免“僵尸方法”误导后续维护），将移除记录写入本文档第 5 节。
4. **文档同步顺序**：若涉及全仓库规范级变更，先更新根目录 [AGENTS.md](../AGENTS.md)，再同步更新本文档与相关专题文档。

---

## 2. 公共基础包方法台账

### 2.1 `internal/logutil`（统一日志与追踪）

| 方法 / 类型 | 所在文件 | 状态 | 职责说明 |
| --- | --- | --- | --- |
| `SetupLogger(dir, prefix, level, retentionDays)` | `daily_file.go` | `Active` | 各服务唯一合法日志初始化入口，内置异步批量写入与按天滚动 |
| `NewAsyncWriter(dst, queueSize, bufSize, flushInterval)` / `Write` / `Dropped` / `Close` | `async_writer.go` | `Active` | 非阻塞异步日志队列 + 64 KiB `bufio.Writer` 批量刷盘 |
| `NewDailyFileWriter` / `Write` / `Close` / `CurrentFilePath` / `CleanupDailyLogs` | `daily_file.go` | `Active` | 按天切分日志文件与 15 天留存清理 |
| `NewAlignedHandler(w, level)` | `aligned.go` | `Active` | 固定列宽对齐的 `slog.Handler`，自动输出相对源码路径与 `trace_id` |
| `NewTraceID` / `WithTraceID` / `TraceIDFromContext` / `WithTraceStart` / `TraceStartFromContext` | `trace.go` | `Active` | 16 位十六进制 `trace_id` 生成与上下文透传 |
| `NewTraceTracker` / `WithTraceTracker` / `TraceTrackerFromContext` / `AddCallback` / `CancelCallback` / `RecordCallbackDropped` / `FinishCallback` / `FinishUDP` | `trace.go` | `Active` | 跨协程同步+异步链路引用计数，归零时输出 `trace.done` |
| `NewTraceHandler` / `ShortSourceReplaceAttr` | `trace.go` | `Active` | 兼容自定义 `slog.Handler` 的 `trace_id` 与短源码路径辅助 |
| `NewLimiter` / `Limited` / `LimitedContext` | `limiter.go` | `Active` | 按事件名 1 秒 1 次的告警限流器 |
| `FromCaller(ctx, logger, level, msg, attrs...)` | `caller.go` | `Active` | 转发第三方库（`go-redis`/`gnet`）日志并还原真实调用行号 |

### 2.2 `internal/redisclient`（Redis 连接封装）

| 方法 / 类型 | 所在文件 | 状态 | 职责说明 |
| --- | --- | --- | --- |
| `LoadRedisConfig(envFile)` | `config.go` | `Active` | 加载单库 Redis 配置（`message` 服务使用） |
| `NewRedisUtil(ctx, cfg)` | `client.go` | `Active` | 创建 Redis 客户端并启动探活（强依赖 Redis 场景） |
| `NewRedisUtilNoPing(cfg)` | `client.go` | `Active` | 创建连接池但不阻断启动（`redisyun` 降级启动使用） |
| `Ping` / `Get` / `Set` / `Del` / `Close` | `client.go` | `Active` | 基础 Redis 操作封装与连接池关闭 |

---

## 3. `redisyun` 服务 API 与核心方法台账

### 3.1 外部网络与协议接口

| 接口 | 协议 / 地址 | 状态 | 说明 |
| --- | --- | --- | --- |
| 设备主通道 | UDP4 `0.0.0.0:7518`（`REDISYUN_UDP_ADDR`） | `Active` | 接收 `3A A3` 设备上报并回写 ACK，指令集见 [redisyun-protocol-reference.md](redisyun-protocol-reference.md) |
| 本地指令中转 | UDP4 `127.0.0.1:7519`（`DEVICE_RELAY_PORT`） | `Active` | 可选启用（`DEVICE_RELAY_HOST` 非空），供旧 PHP 服务借由 7518 下行发包，支持来源 IP 白名单与 `secret` 校验 |
| 下游业务 HTTP 回调 | HTTP POST（`application/x-www-form-urlencoded`） | `Active` | 固定高优（`logon`/`stop`/`mode`/`check_update`/`upgrade`/`amap`）、动态 `09C0`（`start`/`stop`）、按 Host 隔离心跳（`beat`/`beat_matt`/`beat_bed`），请求头透传 `X-Trace-Id` |

### 3.2 内部核心导出方法

| 包 | 方法 / 接口 | 状态 | 说明 |
| --- | --- | --- | --- |
| `gateway` | `LoadConfig(envFile)` / `Run(ctx, cfg, st, logger)` / `StartServer(...)` | `Active` | 配置加载与服务生命周期组装 |
| `udp` | `StartServer(...)` / `Addr()` / `RelayAddr()` / `Metrics()` / `Shutdown(ctx)` | `Active` | UDP 监听、每设备串行队列调度器（`deviceScheduler`）与优雅关停 |
| `udp` | `PacketHandler` / `ParsedPacketHandler` / `HeaderErrorHandler` | `Active` | 收包处理接口；热路径优先走 `ParsedPacketHandler` 与 `HeaderErrorHandler` 免二次解析 |
| `handler` | `NewHandler(...)` / `HandleParsedPacket(...)` / `HandleHeaderError(...)` | `Active` | 业务分派主入口（复用收包侧解析结果） |
| `handler` | `HandlePacket(ctx, data, remote)` | `Active`（回退路径） | 通用 `PacketHandler` 入口，供非设备帧及外部/测试直接调用 |
| `protocol` | `IsDeviceFrame` / `ParseFrameHeader` / `HasExtendedHeartbeat` / `ExtendedHeartbeatMinLen` | `Active` | 帧识别、帧头解析与扩展心跳安全合并阈值（106B） |
| `protocol` | `ParseLogon` / `ParseBeatDefault` / `ParseBeatMatt` / `ParseBeatBed` / `ParseOnlineReply` / `ParseOnlineReplyNew` / `ParseCheckUpdate` / `ParseUpdate` / `ParseMode` / `ParseAmap` / `ParsePrescriptionReply` | `Active` | 全量 09 系列设备报文解析器 |
| `protocol` | `BuildLogonReply` / `BuildHeartbeatReply` / `BuildOnlineReplyNewAck` | `Active` | 设备下行协议 ACK 构造函数 |
| `protocol` | `CRC16` / `CRC16Bytes` / `CRC16Hex` / `AppendCRC16` / `EncodePHPForm` / `DelZero` | `Active` | CRC16 校验与 PHP `http_build_query` 兼容表单编码 |
| `store` | `NewStore` / `SetMetrics` / `SetCOM` / `SetFirstLogin` / `SetMType` / `GetMType` / `SetJSON` / `DelResponse` / `GetCallbackTarget` / `GetDeviceStatus` | `Active` | DB 0 / DB 12 双库读写，内置独立实例熔断器（`ErrCircuitOpen`）与本地有界影子缓存 |
| `callback` | `NewDispatcher` / `Enqueue` / `Close(ctx) error` | `Active` | 五队列异步 HTTP 分发器，支持本机回环直连与限时排空返回错误 |
| `metrics` | `Metrics.Snapshot()` | `Active` | 原子指标快照（收包、合并、背压、回包、回调、双库熔断） |

---

## 4. `message` 服务 API 与核心方法台账

| 接口 / 包 | 入口或导出方法 | 状态 | 说明 |
| --- | --- | --- | --- |
| WebSocket 服务 | TCP4 `0.0.0.0:9999` | `Active` | 终端长连接、心跳与 `udid` 绑定，详见 [消息网关.md](消息网关.md) |
| UDP 推送入口 | UDP4 `0.0.0.0:19999` | `Active` | 接收上游推送 JSON 封套并按 `udid` 转发，支持继承顶层 `trace_id` |
| `gateway` | `LoadConfig(envFile)` / `Run(ctx, wsAddr, udpAddr, cfg, redis, logger)` | `Active` | 消息网关配置加载与双协议启动 |
| `binding` | `NewStore` / `Reply` / `Close` | `Active` | 连接与设备标识绑定存储及协议回复 |

---

## 5. 已弃用（Deprecated）与已移除（Removed）台账

每次弃用或删除方法、配置项、字段时，必须在此表登记：

| 名称 | 位置 / 类型 | 状态 | 替代方案 | 备注 / 清理条件 |
| --- | --- | --- | --- | --- |
| `REDISYUN_SHARDS` / `Config.Shards` | 环境变量 / `gateway.Config` / `udp.Config` | `Deprecated` | `REDISYUN_WORKERS` / `Config.Workers` | 仅当 `REDISYUN_WORKERS` 在环境与 `.env` 均未设置时回落生效；旧部署全量迁移后可删除 |
| `REDISYUN_SHARD_QUEUE_SIZE` / `Config.ShardQueueSize` | 环境变量 / `gateway.Config` / `udp.Config` | `Deprecated` | `REDISYUN_MAX_PENDING_BYTES` / `Config.MaxPendingBytes` | 已不再触发 256 满即丢，仅做无害解析兼容；下个大版本可删除 |
| `REDIS_PROT` / `REDIS_PASSWD` | 环境变量历史拼写别名 | `Deprecated` | `REDIS_PORT` / `REDIS_PASSWORD` | 兼容老旧 PHP 宿主机环境变量，同来源内优先级低于标准名 |
| `LOG_LEVEL` | 全局日志级别旧别名 | `Deprecated` | `REDISYUN_LOG_LEVEL` / `MESSAGE_LOG_LEVEL` | 按服务前缀隔离配置，老别名仅作回落 |
| `metrics.Metrics.PacketsDroppedFull` | `internal/redisyun/metrics/metrics.go` | `Deprecated`（语义变更） | `BackpressureWaits` / `SoftWatermarkHits` | 不再表示 256 分片满丢包，仅保留统计关停超时强制拒绝的已读包 |
| 根级 `internal/.env` 与 `internal/.env.example` | 旧共享配置文件 | `Removed` | `internal/redisyun/.env*` 与 `internal/message/.env*` | 已删除，双服务配置彻底解耦 |
| 原 PHP `gfun.php` 历史未用工具函数 & `Monitor::createtask` 未用参数 | 原 PHP 代码（未迁入 Go） | `Removed`（未迁移） | 仅迁移 `redisyun` 实际调用的读写与 POST 回调 | 差异明细见 [redisyun-php-compat.md](redisyun-php-compat.md) |
