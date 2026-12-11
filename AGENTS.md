# gateway-szld 规范

**维护**：先改本文件，再同步详档。

- **开发**：`cmd/`+`internal/` 隔离，`.env`/`*.log` 不入库，控并发熔断 → [开发](docs/development.md)
- **测试**：过 `gofmt`/`vet`/`build`/`test -count=1` → [测试](docs/testing.md)
- **日志**：`logutil` 异步对齐、`trace_id`、限流 → [日志](docs/logging.md)
- **提交**：`<type>(<scope>): <摘要>`，附详述 → [提交](docs/commit.md)
- **接口**：过期/无用标 `Deprecated` 或删除 → [API](docs/api-maintenance.md)
- **详档**：[配置](docs/redisyun-configuration.md)·[协议](docs/redisyun-protocol-reference.md)·[兼容](docs/redisyun-php-compat.md)·[部署对照](docs/redisyun-deployment-parity.md)·[消息](docs/消息网关.md)
