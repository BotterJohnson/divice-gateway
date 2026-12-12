# SwooleYun HTTP 控制面网关配置与维护手册

> 返回总纲：[AGENTS.md](../AGENTS.md)

[SwooleYun 配置样例](../internal/swooleyun/.env.example) 列出当前程序读取的全部配置项与默认值。程序默认读取 `internal/swooleyun/.env`，也可通过环境变量 `SWOOLEYUN_ENV_FILE` 指定自定义路径；优先级固定为 **进程环境变量 > `.env` 文件 > 程序默认值**。

## 启动命令

```powershell
Copy-Item -LiteralPath internal/swooleyun/.env.example -Destination internal/swooleyun/.env
go run ./cmd/swooleyun
```

```bash
cp -n internal/swooleyun/.env.example internal/swooleyun/.env
go run ./cmd/swooleyun
```

## 核心配置项

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `SWOOLEYUN_HTTP_ADDR` | `0.0.0.0:8082` | HTTP 监听地址，与线上 PHP EasySwoole 端口保持一致。 |
| `REDIS_HOST` / `REDIS_PORT` / `REDIS_PASSWORD` | `127.0.0.1` / `6379` / 空 | Redis 连接配置（兼容 `REDIS_PROT` / `REDIS_PASSWD`）。 |
| `SWOOLEYUN_REDIS_DB` | `0` | 主业务库，与 `redisyun`、`message` 共用设备与终端在线状态。 |
| `SWOOLEYUN_REDIS_POOL_SIZE` | `64` | Redis 连接池大小。 |
| `DEVICE_RELAY_HOST` / `DEVICE_RELAY_PORT` / `DEVICE_RELAY_SECRET` | `127.0.0.1` / `7519` / 空 | 默认使用同机中转。端口和可选密钥须与 `redisyun` 一致。显式留空主机名时切换到直连。 |
| `SWOOLEYUN_UDP_BIND_ADDR` | `0.0.0.0:7518` | 仅在 `DEVICE_RELAY_HOST` 为空时生效。直连时 Go `swooleyun` 启动即绑定，并持续占用此 UDP 源端口。 |
| `MESSAGE_HOST` / `MESSAGE_PORT` / `SWOOLEYUN_MESSAGE_ADDR` | `127.0.0.1` / `19999` | `sendMessage` 转发至 `message` 网关的 UDP 地址。 |
| `SWOOLEYUN_STOP_WAIT_SECONDS` | `5` | `stop` 接口同步等待 `<macno>:09C002<sysnum>` 的秒数；设为 `0` 可发包即返回（跳过 5 秒空等）。 |
| `SWOOLEYUN_OTA_WORKERS` / `SWOOLEYUN_OTA_MAX_MB` | `8` / `16` | OTA 升级并发设备数上限与单固件最大体积（MiB）。 |
| `SWOOLEYUN_LOCAL_LOOPBACK_HOSTS` | `cbd.cbdjj.com,gzh.cbdjj.com,cbd.rdhkj.com,47.107.102.243` | 本机公网域名回环消除名单（80 端口直连 `127.0.0.1:80` 并保留原 `Host` 头）。 |
| `SWOOLEYUN_LOG_LEVEL` / `SWOOLEYUN_LOG_DIR` / `SWOOLEYUN_LOG_RETENTION_DAYS` | `INFO` / `internal/swooleyun/log` / `15` | 日志等级、按天滚动日志目录与保留天数。 |

## 生产 UDP 端口

`COMPAT` 原 PHP 生产配置默认直连。三个 Go 服务独立运行时，两端默认启用本机中转。升级旧环境时检查进程环境变量和两份 `.env`，将已有的 `DEVICE_RELAY_HOST=` 改为 `DEVICE_RELAY_HOST=127.0.0.1`。显式空值会覆盖程序默认值。

`FIXME` 当前 UDP 中转协议没有转发确认。发送端写入成功只说明本机接受了数据报。若接收端未启动或密钥不匹配，设备仍可能收不到指令。部署时先确认 `redisyun` 已监听 `127.0.0.1:7519`，再用测试设备核对应答。

生产对外仍只开放 UDP `7518`、TCP `8082`、TCP `9999` 和 UDP `19999`。PHP 的 HTTP 网关监听 `8082`，直连下发时每次创建 UDP 客户端，短暂绑定本地 `7518` 作为源端口，发送后关闭。Go 直连模式改为在启动时创建并复用长期绑定 `7518` 的 socket。Go `redisyun` 也用 `net.ListenUDP` 绑定 `7518` 收设备回包，因此两者在同一网络命名空间使用相同地址时会争用该端口。 [PHP ShouhuojiCtl::send](/D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/App/Controller/Api/ShouhuojiCtl.php:416) · [Go 直连绑定](../internal/swooleyun/udp/sender.go#L91) · [Go redisyun 设备监听](../internal/redisyun/udp/server.go#L147)

同机部署独立的 Go 进程时，在 `redisyun` 和 `swooleyun` 两端都配置 `DEVICE_RELAY_HOST=127.0.0.1`、`DEVICE_RELAY_PORT=7519`，并在 `redisyun` 配置 `DEVICE_RELAY_BIND=127.0.0.1`。启动 `redisyun` 后再启动 `swooleyun`。下行从 `swooleyun` 进入本机 `127.0.0.1:7519`，由 `redisyun` 用原来的 `7518` socket 发往设备，设备回包仍由该 socket 接收。防火墙维持原来的四个对外端口。独立部署且直连源地址可供设备通信时，可留空 `DEVICE_RELAY_HOST`，由 `swooleyun` 直接绑定其部署环境中的 `7518`。 [Go redisyun 转发](../internal/redisyun/udp/relay.go#L51)

## 已迁移业务接口

均同时支持 `GET`/`POST`、大小写不敏感路径以及 `.html` / `/index.html` 等 EasySwoole 历史后缀：

- `/api/ShouhuojiCtl/start`（0x09C001 开启 + 15 秒无应答原子超时回调）
- `/api/ShouhuojiCtl/stop`（0x09C101 停止，兼容 `:jump` 覆盖流水号）
- `/api/ShouhuojiCtl/mode`、`/api/ShouhuojiCtl/modeSet`（0x09C6 模式设置，同设备串行防串包）
- `/api/ShouhuojiCtl/prescription`（0x09CA 处方频率表 -> 0x09CB 应答）
- `/api/ShouhuojiCtl/amap`（0x09C8 高德定位查询）
- `/api/ShouhuojiCtl/check_upgrade`（0x09C2 升级查询，最长 20 秒）
- `/api/ShouhuojiCtl/upgrade`（0x09C3 异步分块 OTA 升级，512B 分块 + 0xFF 补齐 + 块内与整帧 CRC16）
- `/api/ShouhuojiCtl/sendMessage` / `sendmessage`（校验终端 60 秒在线后经 UDP 19999 转发至 `message` 网关，透传 `trace_id`）
- 健康检查：`/`、`/api/`、`/healthz`

## 开机超时与 PHP 差异

- `COMPAT` Go 发包前预留监控名额，并一次写入 `<macno>:start` 与 `<macno>:response_<sysnum>`。名额用尽时返回 `code=0`、`服务繁忙`，Redis 写入报错时返回 `code=0`、`发送失败`。两种情况均在发包前返回。PHP 在成功发包后才写超时记录。
- `COMPAT` Go 用单次定时器在默认 15 秒时原子比较并删除记录。Redis 记录携带本次受理的唯一标识，旧定时器遇到同流水的新记录时直接退出。唯一标识只用于存储，回调字段沿用 PHP。UDP 发送失败时按快照清理本次监控键，设备级 `:start` 回调地址沿用 PHP 的保留行为。
- `FIXME` 设备 ACK 只携带业务流水号。重复下发同一流水时，收包端仍会按原协议删除该流水的监控键，无法区分 ACK 属于哪一次下发。已投递的成功回调与恰好到期的超时回调仍可能竞态，平台按订单状态处理。 [设备 ACK 处理](../internal/redisyun/handler/handler.go#L301)
