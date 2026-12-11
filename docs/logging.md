# 日志规范

> 返回总纲：[AGENTS.md](../AGENTS.md)

本文件定义 gateway-szld 全仓库统一的日志规范，供所有开发者与 Agent 在新增或修改服务时遵循。
规范由 `internal/logutil` 落地，任何绕过该包的日志写法都视为不符合约定。

## 统一初始化

所有独立服务（现有 `cmd/gateway`、`cmd/redisyun`，以及未来新增的 `cmd/<service>`）必须在进程启动处调用一次 `logutil.SetupLogger`：

```go
// SetupLogger 返回列对齐日志器与按天滚动的文件写入器。
// dir 为空时仅输出到标准错误；retentionDays <= 0 时关闭自动清理。
logger, dailyLog := logutil.SetupLogger(cfg.LogDir, "message", cfg.LogLevel, cfg.LogRetentionDays)
if dailyLog != nil {
    defer dailyLog.Close()
}
slog.SetDefault(logger)
```

- 签名固定为 `logutil.SetupLogger(dir, prefix string, level slog.Level, retentionDays int) (*slog.Logger, *DailyFileWriter)`。
- 输出通过 `logutil.AsyncWriter`（16384 条无阻塞内存队列 + 64 KiB `bufio.Writer` 批量刷盘）异步写入 `stderr` 与 `<dir>/<prefix>-YYYY-MM-DD.log`，避免磁盘与控制台 IO 阻塞业务协程；`prefix` 用服务短名（如 `redisyun`、`message`），与清理脚本的匹配前缀一致。
- 初始化后立刻 `slog.SetDefault(logger)`，让第三方库经默认 logger 的日志也落到同一出口。
- 必须在退出前 `defer dailyLog.Close()`，该函数会先排空异步队列并刷盘，再关闭当天日志文件，防止尾部日志丢失。
- 依赖库日志不得直接 `slog` 打点，应通过 `logutil.FromCaller(ctx, logger, level, msg, attrs...)` 转发，由该函数还原依赖中真实的打印位置（`go-redis`、`gnet` 等已这样处理）。
- 日志配置项按服务前缀命名并从该服务的 `.env` 读取：`REDISYUN_LOG_LEVEL` / `REDISYUN_LOG_DIR` / `REDISYUN_LOG_RETENTION_DAYS`，`MESSAGE_LOG_LEVEL` / `MESSAGE_LOG_DIR` / `MESSAGE_LOG_RETENTION_DAYS`。新服务同样遵循 `<SERVICE>_LOG_*` 前缀。

## 列对齐与可点击源码路径

日志由 `logutil.NewAlignedHandler(w io.Writer, level slog.Leveler)` 渲染（`SetupLogger` 已内置），固定列顺序：

```text
时间 | 级别 | trace_id | 仓库相对路径:行号 | 事件名 | k=v 字段
2026-12-10 14:53:38.099 | INFO  | 441bad9d00000001 | internal/message/udp/forward.go:45 | udp.packet_received | packet_bytes=128 queue_wait=12µs
```

- 列宽由包内常量固定：级别 5、trace_id 16、源码 44、事件名 24；`trace_id` 缺失显示 `-`。时间格式 `2006-01-02 15:04:05.000`。
- 源码列由记录自带的 `PC` 经 `runtime.CallersFrames` 还原，再由 `trimSourcePath` 截取 `internal/` / `cmd/` / `pkg/` 之后的相对路径：**严禁打印本机绝对路径或盘符**，保留 `internal/...`、`cmd/...` 形式以支持 IDE 点击跳转到行号。
- 需要自定义输出目标（如内存缓冲、测试断言）时才直接使用 `logutil.NewAlignedHandler`；需要在 `slog.HandlerOptions` 中改写 `source` 时使用 `logutil.ShortSourceReplaceAttr`。
- 需要 handler 层自动前置 `trace_id` 时，用 `logutil.NewTraceHandler(base slog.Handler) slog.Handler` 包装底层 handler。
- 禁止手写 `logger.With("source", "<绝对路径>")`，也禁止用 `fmt.Sprintf` 拼接整行日志绕过列对齐。

## 全链路 `trace_id` 与端到端耗时 `trace.done`

### 入口注入

每个请求入口（UDP 收包、HTTP 请求、WebSocket 连接建立）生成一次 `trace_id` 并写入上下文：

```go
// 收包时刻作为链路起点，供后续阶段累计端到端耗时。
start := time.Now()
traceCtx := logutil.WithTraceStart(logutil.WithTraceID(ctx, logutil.NewTraceID()), start)
```

- `logutil.NewTraceID() string` 返回 16 位十六进制 ID（进程随机前缀 + 原子递增序号，无锁无系统调用）。
- `logutil.WithTraceID(ctx, id)` 注入、`logutil.TraceIDFromContext(ctx)` 读取；`logutil.WithTraceStart(ctx, start)` 记录链路起点、`logutil.TraceStartFromContext(ctx)` 读取。
- 下游一律传递 `traceCtx`，Redis 读写、异步队列、HTTP 回调的日志即自动带上同一列 `trace_id`。

### 异步环节计数与 `trace.done`

一条请求跨协程或被异步回调拆分时，用 `logutil.NewTraceTracker(logger, ctx, start)` 管理生命周期：初始引用计数 1 代表同步阶段，每个异步环节先 `AddCallback` 再 `FinishCallback`，最后一个环节结束时自动输出一条 `trace.done`。

| 方法 | 用途 |
| --- | --- |
| `AddCallback()` | 投递异步回调前增加引用计数 |
| `CancelCallback()` | 已 `AddCallback` 但入队失败时回滚计数并记为丢弃 |
| `RecordCallbackDropped()` | 未进入异步执行就直接丢弃的回调（不增计数） |
| `FinishCallback(succeeded bool)` | 标记一条异步回调结束（成功/失败分别计数） |
| `FinishUDP(replies int, udpCost time.Duration)` | 标记同步 UDP 收包处理与回包结束 |

- 上下文挂接与取出：`logutil.WithTraceTracker(ctx, tracker)` / `logutil.TraceTrackerFromContext(ctx)`。
- `trace.done` 由 tracker 在计数归零时输出，**首个字段必须是 `total_cost`**，随后是 `udp_cost`、`replies`、`cb_ok`、`cb_fail`、`cb_drop`。
- 同步链路没有异步拆分时，可以在处理函数 `defer` 中直接输出 `trace.done`（`forward.go` 即此写法），同样把 `total_cost` 放在第一个字段。

### 跨模块 / 跨服务联动

同一业务链路可能横跨多个进程，约定两条透传通道：

- `redisyun` → 业务方：异步 HTTP 回调统一在请求头写入 `X-Trace-Id`（`internal/redisyun/callback/dispatcher.go`），下游网关与 PHP 服务读取该头复用同一个 `trace_id`。
- `message` ← 上游：UDP 封套若在顶层携带 `"trace_id"` 字段，`internal/message/udp/forward.go` 会优先继承该值而不是新生成，从而把 redisyun 的收包与 message 的转发串成一条链路。
- 新增跨服务调用时，优先复用上述两种载体，不要自造新的关联字段。

## 日志分级与性能纪律

- **生产默认 `INFO`**：只记录启停、关键业务事件（登录、停止、模式切换、升级等）与限流告警。
- **`DEBUG` 记录全链路明细**：原始报文 hex、解析结果、每一次 Redis 读写及其耗时、回调请求体与响应耗时。
- **重格式化必须先守卫**：任何涉及 `hex.EncodeToString`、`fmt.Sprintf`、`json.Marshal`、大字符串拼接的字段，都要先用 `if logger.Enabled(ctx, slog.LevelDebug) { ... }` 包住后再构造，保证 `INFO` 级别下零额外分配、零字符串拼接。

```go
// INFO 级别下 hex 编码与整行拼接都不会执行。
if logger.Enabled(traceCtx, slog.LevelDebug) {
    logger.DebugContext(traceCtx, "udp.raw_packet",
        "src", addr.String(),
        "hex", hex.EncodeToString(packet),
    )
}
```

- **高频错误必须限流**：队列满、连接断开、Redis 超时等同类错误统一通过 `logutil.NewLimiter(logger)` 创建的 `*logutil.Limiter` 输出，调用 `LimitedContext(ctx, level, event, attrs...)`（无 ctx 时用 `Limited(...)`）。限流按事件名生效，同一事件 1 秒内只输出一次，避免日志风暴。`Limiter` 内嵌 `*slog.Logger`，可直接复用同一个实例。
- 事件名用小写点分隔的稳定标识（`device.logon`、`udp.backpressure_wait`、`trace.done`），同一含义全仓库只用一个名字，便于 grep 与告警规则匹配。

## 按天落盘与 15 天留存

- `logutil.NewDailyFileWriter(dir, prefix string, retentionDays int)` 自动 `MkdirAll` 目录、按 `YYYY-MM-DD` 打开当天文件、跨零点自动切分；文件被外部移走时也会重建。
- 启动与每次跨天切换时调用 `logutil.CleanupDailyLogs(dir, prefix string, retentionDays int, now time.Time) (int, error)`，默认保留 15 天（含今天，即今天 + 过去 14 天），仅按文件名日期删除 `<prefix>-YYYY-MM-DD.log`，不会误删同目录的脚本。
- 各服务 `log/` 目录下同时提供运维兜底脚本，用于进程长期不重启、或日志由外部轮转的场景：
  - `internal/redisyun/log/cleanup_logs.sh` / `cleanup_logs.ps1`：匹配 `redisyun-YYYY-MM-DD.log`，读取 `REDISYUN_LOG_RETENTION_DAYS`（默认 `15`）与 `REDISYUN_LOG_DIR`。
  - `internal/message/log/cleanup_logs.sh` / `cleanup_logs.ps1`：匹配 `message-YYYY-MM-DD.log`，读取 `MESSAGE_LOG_RETENTION_DAYS`（默认 `15`）与 `MESSAGE_LOG_DIR`。
  - 新服务新建 `log/` 目录时，必须同时补齐这两个同名脚本，并把 crontab 示例写在 `.sh` 头部注释里。
- `.gitignore` 已忽略 `*.log`，日志文件不入库；`log/` 目录里的脚本必须提交。

## 新增服务自检

```bash
# 确认没有绕过 logutil 的记录器构造与绝对路径拼接
grep -rn "slog.New(" --include=*.go . | grep -v internal/logutil
grep -rn "CallerFile\|os.Getwd()" --include=*.go .
```

- 只有 `internal/logutil` 内部可以调用 `slog.New`，业务代码一律从 `SetupLogger` 取 logger。
- 只有 `hex.EncodeToString`、`json.Marshal` 等慢格式化被 `logger.Enabled(ctx, slog.LevelDebug)` 守卫时才允许出现在热路径。
