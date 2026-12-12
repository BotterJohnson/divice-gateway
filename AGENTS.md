# gateway-szld 规范

**维护**：先改本文件，再同步详档。

- **开发**：`cmd/`+`internal/` 隔离，`.env`/`*.log` 不入库，控并发熔断 → [开发](docs/development.md)
- **同机部署**：三个服务独立运行，`swooleyun` 默认经环回 UDP `127.0.0.1:7519` 下发，`redisyun` 独占设备端口 `7518` → [中转配置](docs/swooleyun-configuration.md#生产-udp-端口)
- **真机联调**：先预检，切换与恢复按[一键部署及回退](docs/production-switch.md)执行，保留原 PHP 文件和交易记录。
- **业务核对**：[三服务上线验收表](docs/gateway-php-business-audit.md#上线验收表) · [与 PHP 的业务对照](docs/gateway-php-business-audit.md)
- **测试**：过 `gofmt`/`vet`/`build`/`test -count=1` → [测试](docs/testing.md)
- **日志**：`logutil` 异步对齐、`trace_id`、限流 → [日志](docs/logging.md)
- **提交**：`<type>(<scope>): <摘要>`，附详述 → [提交](docs/commit.md)
- **接口**：过期/无用标 `Deprecated` 或删除 → [API](docs/api-maintenance.md)
- **详档**：[配置](docs/redisyun-configuration.md)·[协议](docs/redisyun-protocol-reference.md)·[兼容](docs/redisyun-php-compat.md)·[部署对照](docs/redisyun-deployment-parity.md)·[消息](docs/消息网关.md)·[SwooleYun](docs/swooleyun-configuration.md)
