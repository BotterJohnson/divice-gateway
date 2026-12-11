# Git Commit 书写规范

> 返回总纲：[AGENTS.md](../AGENTS.md)

本文件定义 gateway-szld 仓库的 Git 提交信息格式、分类约定、正文写法及操作纪律，确保提交历史清晰可回溯、可直接用于变更排查与发布说明。

## 1. 标准格式

采用 Conventional Commits 变体（英文 `type`/`scope` + 中文描述）：

```text
<type>(<scope>): <简明中文摘要>

1. <模块/主题一>
   - <具体改动、原因或边界>
2. <模块/主题二>
   - <具体改动、配置或测试补充>
```

- **标题行（Subject）**：不超过 50 个汉字，动宾结构，末尾不加句号；单文件微小改动可省略正文。
- **空行**：标题与正文之间必须空一行。
- **正文（Body）**：多文件或架构/逻辑改动必须附带分组正文，说明**改了什么、为什么改、影响范围（配置/兼容/测试）**，不要只贴文件名列表。

## 2. Type 类型约定

| Type | 用途 | 示例 |
| --- | --- | --- |
| `feat` | 新增功能或能力 | `feat(redisyun): 实现每设备弹性队列调度与 Redis 双库熔断` |
| `fix` | 修复 Bug 或并发/边界缺陷 | `fix(redisyun): 修复关停超时与半开探测迟到令牌串改` |
| `perf` | 性能优化（不改变外部行为） | `perf(logutil): 日志写入改为异步批量缓冲刷盘` |
| `refactor` | 代码重构（无新功能、无 Bug 修复） | `refactor(message): 拆分 UDP 转发与连接绑定子包` |
| `docs` | 仅文档、规范或注释变更 | `docs(agents): 精炼 AGENTS.md 总纲并拆分开发测试日志规范` |
| `test` | 仅补充或调整测试代码 | `test(redisyun): 补充 Redis 熔断与影子缓存端到端测试` |
| `chore` | 构建、脚本、忽略规则、依赖等杂项 | `chore(git): 新增 .gitattributes 统一换行符` |

## 3. Scope 作用域建议

优先使用仓库模块短名，跨多模块可省略 `(<scope>)`：

- `redisyun`：设备 UDP 网关（`cmd/redisyun`、`internal/redisyun/...`）
- `message`：消息网关（`cmd/gateway`、`internal/message/...`）
- `logutil`：全仓库统一日志与追踪（`internal/logutil/...`）
- `redisclient`：公共 Redis 客户端封装（`internal/redisclient/...`）
- `docs` / `agents` / `git`：文档、规范与仓库配置

## 4. 提交纪律与 Windows 编码注意

- **原子提交**：一次提交聚焦一个明确主题，不把无关的临时调试改动混入业务提交。
- **严禁入库**：提交前检查 `git status`，确认未暂存 `.env`、`*.log` 或本地临时文件。
- **不擅自改写远程历史**：已经 `git push` 到远程分支的提交，禁止未经确认执行 `reset` / `rebase` / `push --force`。
- **Windows 中文防乱码**：在 PowerShell 5.1 下撰写多行中文提交信息时，优先写入 UTF-8（无 BOM）临时文件后执行 `git commit -F <file>`，避免管道或命令行参数触发 GBK 乱码。

## 5. 正文范例

```text
perf(logutil): 日志输出改为异步批量缓冲写入

1. 新增 AsyncWriter（internal/logutil/async_writer.go）
   - 业务协程 Write 仅拷贝日志行并无阻塞投入 16384 条缓冲队列，避免磁盘与控制台 IO 阻塞 UDP/HTTP worker。
   - 后台单协程经 64 KiB bufio.Writer 批量刷盘，低流量队列空时立即 Flush，并设 200ms 定时刷盘兜底。

2. 无缝接入 SetupLogger 与优雅关停
   - DailyFileWriter.Close() 先无锁排空并刷盘异步队列，再关闭当天日志文件，redisyun 与 message 同步生效。
   - 补充并发排空、慢 IO 非阻塞与 SetupLogger 刷盘单测。
```
