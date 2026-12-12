# 三服务真机联调与一键回退

在项目根目录的 PowerShell 中执行。默认目标为 `root@47.107.102.243`，要求 SSH 免密登录。

| 命令 | 作用 |
| --- | --- |
| `.\deploy\deploy.ps1 -BuildOnly` | 只在本地打包 |
| `.\deploy\deploy.ps1` | 上传、校验 SHA256 并预检，保持现有进程运行 |
| `.\deploy\deploy.ps1 -Deploy -DebugLogs` | 发布三服务，启用 DEBUG，关闭未知 UDP 回显 |
| `.\deploy\rollback.ps1` | 停止 Go，调用原控制器恢复并验证 Swoole 服务 |

切换会中断现有 WebSocket 连接。请选择空闲窗口，先确认无升级任务和待投交易回调。脚本不再调用 PHP 检查数据库或排空任务。回退后原服务不会消费 Go 的待投队列，需核对未完成交易。

## 编译和进程管理

脚本使用 Linux amd64、CGO_ENABLED=0 和 go build -trimpath 编译三个入口。发布包仅含 gateway、redisyun、swooleyun、switch.sh、szld-go@.service 和可选的 debug-logs 标记。发布和回退都不改网站 PHP、数据库结构或 PHP-FPM。旧版本目录中的网站备份保留，已安装的网站补丁独立维护。

服务器须预先具备原控制器 `/opt/szld-swoole/control` 和 root 所有、权限 0600 的 `/opt/szld-go/runtime.env`，包含 Redis、设备中转和心跳配置。不要将密钥放入发布包。

每次上传到 `/opt/szld-go/releases/<版本号>/`。升级时先停 Go 服务，再切换 `/opt/szld-go/active` 软链接。systemd 依次启动 redisyun（UDP 7518 和本机 7519）、gateway（TCP 9999 和 UDP 19999）、swooleyun（HTTP 8082）。脚本按进程核对端口，并检查 /healthz。升级失败时尝试恢复前一版 Go，首次切换失败时尝试恢复 Swoole。手动回退始终恢复 Swoole。

在服务器上查看当前版本、日志或直接回退。

```bash
readlink -f /opt/szld-go/active
tail -F /opt/szld-go/active/internal/*/log/*.log
# 仅在需要恢复原服务时执行
bash /opt/szld-go/active/switch.sh rollback
```
