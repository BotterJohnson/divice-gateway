# gateway-szld 规范

**维护**：先改本文件，再同步详档。

- **开发**：`cmd/`+`internal/` 隔离，`.env`/`*.log` 不入库，控并发熔断 → [开发](docs/development.md)
- **维护范围**：按受影响的服务定位代码和测试，发布前确认重启范围。见[维护与消息容量](docs/service-capacity.md)。
- **同机部署**：三个服务独立运行，`swooleyun` 默认经环回 UDP `127.0.0.1:7519` 下发，`redisyun` 独占设备端口 `7518` → [中转配置](docs/swooleyun-configuration.md#生产-udp-端口)
- **真机联调**：只发布 Go 服务，不改 PHP 网站。默认只上传预检，加 `-Deploy` 才切换，`rollback.ps1` 恢复原服务并保留交易记录。见[一键部署及回退](docs/production-switch.md)与[编译和进程管理](docs/production-switch.md#编译和进程管理)。
- **业务核对**：[三服务上线验收表](docs/gateway-php-business-audit.md#上线验收表) · [与 PHP 的业务对照](docs/gateway-php-business-audit.md)
- **测试**：过 `gofmt`/`vet`/`build`/`test -count=1` → [测试](docs/testing.md)
- **日志**：`logutil` 异步对齐、`trace_id`、限流，按设备、终端和事件核对业务结果 → [业务异常排查](docs/logging.md#业务异常排查)
- **提交**：`<type>(<scope>): <摘要>`，附详述 → [提交](docs/commit.md)
- **接口**：过期/无用标 `Deprecated` 或删除 → [API](docs/api-maintenance.md)
- **固件升级**：[分块重传、日志与验收](docs/swooleyun-configuration.md#固件升级)
- **设备定位**：仅在有效坐标变化时可靠投递，保留心跳与手动应答 → [定位契约与配置](docs/设备定位.md)
- **详档**：[配置](docs/redisyun-configuration.md)·[协议](docs/redisyun-protocol-reference.md)·[兼容](docs/redisyun-php-compat.md)·[部署对照](docs/redisyun-deployment-parity.md)·[消息](docs/消息网关.md)·[SwooleYun](docs/swooleyun-configuration.md)
