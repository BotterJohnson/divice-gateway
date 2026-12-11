# 测试规范

> 返回总纲：[AGENTS.md](../AGENTS.md)

本文件定义 gateway-szld 的测试分层、提交前必检命令、并发稳定性验证与压测隔离要求。

## 1. 提交前必跑检查

任何代码改动在交付或提交前，至少通过以下命令：

```powershell
gofmt -l internal cmd
go vet ./...
go build ./...
go test -count=1 ./...
```

- `gofmt -l` 输出必须为空。
- 涉及并发调度、状态机、熔断器或异步队列的包，额外执行多轮重复测试确认无偶发竞态或时序抖动：

```powershell
go test -count=5 ./internal/redisyun/udp/... ./internal/redisyun/store/... ./internal/logutil/...
```

- 在支持 CGO / `gcc` 的环境（如 Linux CI）优先运行 `go test -race -count=1 ./...`；本地 Windows 缺少 `gcc` 时以 `-count=5` 多轮复测补强。

## 2. 测试分层与编写原则

| 层级 | 位置 | 要求 |
| --- | --- | --- |
| 单元测试 | 与源码同包 `*_test.go`（如 `protocol`、`udp/scheduler_test.go`、`store/circuit_test.go`、`logutil`） | 纯内存、零外部依赖；涉及冷却期、TTL、定时器的逻辑必须注入假时钟（`nowFn`），禁止用真实 `time.Sleep` 拖慢测试。 |
| 集成测试 | `internal/<service>/test/*_test.go` | 使用 `miniredis`、`httptest.NewServer` 与临时端口 `127.0.0.1:0` 跑通完整链路；子测试 `t.Run` 必须自包含、支持在 IDE 中单独运行单个子用例。 |
| 手动联调 / 压测 | 如 `internal/redisyun/test/live_debug_test.go` | 连接真实本机/外部服务的用例在常规 `go test ./...` 下必须默认 `t.Skip`，仅在显式指定用例名或设置目标环境变量时运行。 |

## 3. 必测边界场景

新增或修改核心模块时，优先补齐以下边界用例：

- **协议解析**：正常帧、短包/截断帧、CRC 不符、声明长度不符、大数值/无符号边界、回包 CRC 校验。
- **调度与并发**：同设备严格 FIFO 无重叠、跨设备并发互不阻塞、硬上限背压与唤醒、心跳安全合并边界、取消上下文与优雅关停排空。
- **存储与熔断**：阈值打开、冷却期拒绝、半开单探测、迟到旧请求令牌屏蔽、单键错误/取消释放探测、删键（`redis.Nil`）失效影子缓存。
- **日志与追踪**：异步写入排空刷盘、慢 IO 非阻塞与溢出告警、`trace_id` 跨链路透传、按天切分与过期清理。

## 4. 压测与外部依赖隔离

- 涉及真实 PHP、MySQL、Redis 或 Docker 容器的对照压测，必须使用**独立隔离容器与测试库**，严禁污染正在运行的开发或生产数据库，测试结束后及时清理临时容器与临时文件。
- 压测脚本应复用连接、循环外预构造报文、循环内不打印逐包日志，避免测试端 IO 掩盖服务端真实性能。
- 压测结论与对照数据统一记录在 `docs/` 下对应文档中，注明测试环境、并发参数、样本量与限制条件。
