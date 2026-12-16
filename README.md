# gateway-szld

设备通信和消息推送网关，由三个独立的 Go 进程组成。现有生产切换流程由 systemd 管理这三个进程，PHP 网站继续独立运行。

| 服务 | Go 入口 | 监听端口 | 职责 |
| --- | --- | --- | --- |
| `redisyun` | `./cmd/redisyun` | UDP `7518`、UDP `127.0.0.1:7519` | 收发设备报文、处理业务回调，并将本机收到的下行指令发给设备 |
| `gateway` | `./cmd/gateway` | TCP `9999`、UDP `19999` | 维护终端 WebSocket 连接，将 UDP 消息推送到已绑定的终端 |
| `swooleyun` | `./cmd/swooleyun` | HTTP `8082` | 提供设备控制 API，默认通过本机 UDP `127.0.0.1:7519` 下发指令 |

## 本地开发

使用 Go 1.27 或更新的兼容版本。按需将各服务目录中的 `.env.example` 复制为同目录的 `.env`，填写 Redis、回调以及对应服务所需的配置。进程环境变量优先于 `.env`。在仓库根目录按需运行以下命令，每个服务使用独立终端。

```bash
go run ./cmd/redisyun
go run ./cmd/gateway
go run ./cmd/swooleyun
```

提交前按[测试规范](docs/testing.md)执行 `gofmt`、`go vet ./...`、`go build ./...` 和 `go test -count=1 ./...`。

## 生产部署

生产使用 Go 二进制和 systemd。以下步骤适用于当前从原 Swoole 服务切换到 Go 的 Linux amd64 主机，也适用于已按此流程部署的 Go 版本升级。Go 工具链装在构建机即可。

### 1. 编译并上传

在构建机的仓库根目录用 Bash 执行。把 `your-production-host` 替换为实际主机名，使用具有生产发布权限的 SSH 账号，以下命令采用仓库发布脚本使用的 `root` 账号。

```bash
set -e
target=root@your-production-host
version="$(date -u +%Y%m%dT%H%M%SZ)-$(git rev-parse --short HEAD)"
stage="$(mktemp -d)"
remote="/opt/szld-go/releases/$version"

GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o "$stage/redisyun" ./cmd/redisyun
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o "$stage/gateway" ./cmd/gateway
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o "$stage/swooleyun" ./cmd/swooleyun
sed 's/\r$//' deploy/switch.sh > "$stage/switch.sh"
sed 's/\r$//' deploy/szld-go@.service > "$stage/szld-go@.service"

ssh "$target" "umask 077 && mkdir -p /opt/szld-go/releases && mkdir '$remote'"
scp "$stage/redisyun" "$stage/gateway" "$stage/swooleyun" \
  "$stage/switch.sh" "$stage/szld-go@.service" "$target:$remote/"
printf '发布目录：%s\n' "$remote"
```

### 2. 配置并预检

生产主机需要 Bash、systemd、`ss`、`flock`、`curl` 和可执行的原服务控制器 `/opt/szld-swoole/control`。在主机上准备 `/opt/szld-go/runtime.env`，文件由 `root` 持有，权限为 `0600`。已有生产配置时沿用该文件。

`runtime.env` 是 systemd 的环境文件，按 `KEY=value` 填写三个服务实际使用的 Redis、回调、设备中转和心跳配置。配置项见[消息网关样例](internal/message/.env.example)、[redisyun 样例](internal/redisyun/.env.example)和 [swooleyun 样例](internal/swooleyun/.env.example)。保持设备监听 UDP `7518`、中转监听 `127.0.0.1:7519` 和 HTTP `8082`，切换脚本按这些端口验收。生产凭据只保存在主机的环境文件中。

回到构建机，在上一步的 Bash 会话中运行预检。预检成功时输出 `Preflight passed`。

```bash
ssh "$target" "bash '$remote/switch.sh' check"
```

### 3. 切换和验收

选择空闲窗口，确认没有进行中的设备升级和待投交易回调。切换会断开已有 WebSocket 连接，终端重连后应重新发送绑定消息。

```bash
ssh "$target" "bash '$remote/switch.sh' deploy"
```

脚本把发布目录设为 `/opt/szld-go/active`，依次启动 `redisyun`、`gateway` 和 `swooleyun`，并核对端口所属进程和 `/healthz`。发布成功后，在生产主机执行以下命令检查版本和服务状态。

```bash
readlink -f /opt/szld-go/active
systemctl status szld-go@redisyun.service szld-go@gateway.service szld-go@swooleyun.service
curl -fsS http://127.0.0.1:8082/healthz
journalctl -u 'szld-go@*.service' -n 50 --no-pager
```

再按[三服务上线验收表](docs/gateway-php-business-audit.md#上线验收表)核对设备通信、业务回调和终端推送。

### 4. 回退

切换失败时，脚本尝试恢复上一版 Go 服务。首次切换失败时，脚本尝试恢复原 Swoole 服务。如需主动恢复原 Swoole 服务，在生产主机上以 `root` 执行以下命令。回退后核对未完成交易，原服务不会消费 Go 的待投队列。

```bash
bash /opt/szld-go/active/switch.sh rollback
```

Windows 构建机可使用仓库的 PowerShell 发布脚本，底层同样执行 `go build`。`-BuildOnly` 仅打包，默认上传并预检，显式传入 `-Deploy` 才执行切换。完整参数和回退入口见[生产发布与回退](docs/production-switch.md)。

## 相关文档

- [redisyun 配置](docs/redisyun-configuration.md)
- [swooleyun 配置](docs/swooleyun-configuration.md)
- [消息网关](docs/消息网关.md)
- [维护范围和服务容量](docs/service-capacity.md)
