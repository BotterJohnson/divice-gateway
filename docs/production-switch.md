# 三服务真机联调与一键回退

目标为 `root@47.107.102.243`，在 Go 项目根目录用 Windows PowerShell 执行。用本机 Go、tar、ssh、scp 和两个工作区打包。PHP 默认取自 `D:\Botter\WorkProject\szld`，可用 `-PhpRoot` 指定。只带 Device、Index、DeviceOrder 和 GatewayDelivery 四个 PHP 文件。不会上传本地 .env。

## 1. 预检

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\deploy\deploy.ps1
```

只在本地构建可加 `-BuildOnly`。默认上传到独立的 `/opt/szld-go/releases/<版本>`，校验包、原服务、PHP 基线哈希、语法、数据库、Redis 和端口。不切服务，不建表。基线不同先核对线上改动，禁止跳过校验覆盖线上文件。

## 2. 切换

选择维护窗口，暂停新支付、开机和升级，等在途交易与 OTA 结束。切换会断开 WebSocket。服务器 root 的定时任务每天 00:01 执行旧服务 restart，本脚本保留该计划。请避开这个时间并在当次联调结束后回退。联调期间避免重启主机，脚本不改开机自启。

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\deploy\deploy.ps1 -Deploy
```

脚本再次预检，在应用库创建带原表前缀的 gateway_delivery 表，保存原文件，生成仅 root 可读的环境文件，用原控制器停服，替换 PHP 调用方并重载 PHP-FPM。依次启动 redisyun、gateway（message）、swooleyun，校验端口归属和 HTTP 健康检查。失败自动尝试恢复，若 SSH 中断先执行回退确认状态。已切换时禁止再次覆盖备份。

在服务器用 `journalctl -u 'szld-go@*' -n 100` 查看启动日志，业务日志在 `/opt/szld-go/active/internal/{redisyun,message,swooleyun}/log`。仅对外保留 UDP 7518、19999 和 TCP 8082、9999。7519 仅监听回环，双端共享随机密钥。联调默认关闭心跳合并。

按[验收表](gateway-php-business-audit.md#上线验收表)用测试订单验证开停机、重复回调、OTA、H5 重连及源端口。单独部署的 /data/gzh 不在本次 PHP 补丁范围，共享网关的其他回调接收方也需验证重复投递。外部支付退款仍须人工核实。未确认的请求不能直接退余额。

## 3. 恢复原服务

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\deploy\rollback.ps1
```

若本机不可用，在服务器以 root 执行 `bash /opt/szld-go/active/switch.sh rollback`。恢复脚本停止 Go、还原备份、重载 PHP-FPM，调用 `/opt/szld-swoole/control start` 和 `verify`。重复运行 PowerShell 回退脚本会复核原服务。

回退前尽量排空请求。脚本提示 OTA 或 pending 非零时仍会执行紧急回退。回退不撤销资金流水、数据库表、Redis 任务或已下发的设备指令。旧服务不会消费 Redis DB0 的 `redisyun:cb:pending`，重新切换前核对该队列、`redisyun:cb:dead`、表内 `ota:%` 和设备实际状态，防止积压回调误改订单。保留备份及去重记录。
