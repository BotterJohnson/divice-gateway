# RedisYun 登录回调积压排查

2026-12-11 的本地日志显示，接入 `127.0.0.1:8080` 上的真实 `szld` 接口后，回调执行时间进入秒级，Go 的 `critical` 队列随后积压并溢出。该批次设备仍收到 UDP ACK。本次结论基于本机真实业务代码和日志，线上部署的吞吐与瓶颈需要另行验证。

## 隔离复测方法

使用本机开发 Apache/PHP 7.2 镜像，保留原 Windows 源码挂载。两个 Apache 实例使用同一隔离 MySQL 5.7 实例，其中 `device` 表保留本分支所需字段和 `macno` 唯一索引，预置测试行。每个 Apache 实例独立使用临时 `runtime`。两组都关闭 Xdebug，只切换 OPcache，以免 IDE 调试影响结果。容器使用独立内部网络，未映射端口。实际安装的 `szld` 服务及其数据库没有参与请求。

HTTP 直接调用原 `POST /api/device/notify/type/logon`。仅给容器临时挂载 `Api.php` 和 `Device.php` 的计时副本，记录 Apache/PHP 请求起点到公共 API 初始化入口、初始化到执行更新前、ThinkPHP `update()` 调用三段。更新调用包含驱动及可能的首次建连开销。HTTP 样本必须同时返回 `200` 和更新一行。先串行预热一次，再并发预热 16 次。切换 OPcache 以后比较同机号串行 32 次、同机号 16 并发 160 次、32 个机号分摊的 16 并发 160 次。分段百分位分别计算，不能逐列相加还原整请求百分位。

## HTTP 对照实测

按 OFF → ON → OFF → ON 顺序跑了两轮，每种配置 704 条有效计时请求，另有每轮的预热。下表给出两轮各自计算所得数值的范围，耗时单位为毫秒。

| 负载 | OPcache | HTTP P50 | HTTP P95 | API 初始化入口前 P50 | `update()` P50 | 完成数/秒 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 单机号串行 | 关 | 757–889 | 1,188–2,705 | 624–726 | 63–75 | 0.90–1.26 |
| 单机号串行 | 开 | 156–168 | 556–702 | 96–103 | 27–28 | 4.80–4.95 |
| 单机号 16 并发 | 关 | 1,079–1,189 | 2,154–2,474 | 916–969 | 73–75 | 11.54–12.47 |
| 单机号 16 并发 | 开 | 145–204 | 284–326 | 94–133 | 18–23 | 53.08–54.96 |
| 多机号 16 并发 | 关 | 1,017–1,089 | 1,489–1,981 | 844–900 | 72–73 | 12.34–14.10 |
| 多机号 16 并发 | 开 | 201–257 | 408–508 | 134–167 | 24–30 | 55.75–64.31 |

关 OPcache 时，最大一段在 `Api::_initialize()` 入口之前。开启后，单机号 16 并发吞吐约提升到原来的 4–5 倍。单机号和多机号的 `update()` 中位数接近，且改为多机号也能复现秒级响应。隔离库上的结果指向 PHP 请求启动和框架加载，现网 MySQL 行锁仍需按现网数据单独判断。同机号 16 并发开启 OPcache 后，HTTP P99 仍有约 `2.8–2.9 s` 的尾部延迟，附加耗时来源未分离。

## UDP 到真实 HTTP 回调的复测

用当前工作区构建 Linux `cmd/redisyun`，在隔离网络内接同一个 Redis 实例和上述两个 PHP 接收端。各发送 200 条同机号 `0901` 完整登录帧，固定 50 条/秒，使用同一 UDP socket 并逐帧校验 ACK 字节。两组固定使用 16 个回调 worker，**测试队列容量设为 64**，用短时间压测复现积压。工作区的容量配置仍为 2,048。队列等待是同一 `trace_id` 下 `callback.enqueued` 到 `callback.sending` 的时间差，按实际发送的回调计算。

| OPcache | 有效 UDP ACK | HTTP 成功 | 回调丢弃 | 回调排队 P50 / P95 | HTTP P50 / P95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 关 | 200/200 | 116 | 84 | 3.048 / 4.558 秒 | 1.067 / 2.141 秒 |
| 开 | 200/200 | 200 | 0 | 8 / 122 毫秒 | 288 / 412 毫秒 |

这组复测证实 PHP 响应能力会直接影响 Go 回调积压。UDP ACK 在两组均全部返回，业务回调的成功数须另行核对。开启 OPcache 的结果只覆盖本地这档负载；若业务要求每条回调都送达，当前队列满时拒收的行为仍需单独解决。

## 同一条链路的时间

`b448f93c0000055c` 的结果如下。时间以日志记录为准，排队时间由毫秒时间戳相减。

| 阶段 | 日志时间或耗时 |
| --- | --- |
| 投进 `critical` 队列 | `14:28:21.152` |
| 开始 HTTP POST | `14:30:12.144` |
| 回调入队到发送 | `110.992 s` |
| HTTP 发送到读完响应 | `1.1017134 s`，HTTP `200` |
| UDP 收包到 ACK 写入 socket | `3.7985 ms` |
| 收包到 UDP 与 HTTP 都结束 | `112.0991172 s` |

按进程 trace 前缀 `b448f93c` 汇总本地日志，共有 2,637 条 `trace.done`，其中 2,197 条记录 HTTP 回调成功，440 条记录回调丢弃。该批日志中只有 3 条 `callback.critical_queue_full` 告警，因为告警按事件限流。2,197 条 HTTP 成功记录的 `http_cost` 为 P50 `1.160 s`、P95 `2.038 s`、P99 `3.119 s`，最大 `5.768 s`。这些是日志实际覆盖的样本数。HTTP `200` 能确认 HTTP 请求返回，SQL 的实际影响行数仍需在 PHP 或数据库侧核实。

此前同机日志记录了 `127.0.0.1:80` 拒绝连接，典型样本在约 `0.5–1.1 ms` 结束，回调 worker 很快就能取下一条。历史 [部署对照](redisyun-deployment-parity.md) 使用模拟 HTTP 接收器，同样无法衡量真实 `Device::notify()` 的处理能力。[本地运行日志](../internal/redisyun/log/redisyun-2026-12-11.log:122642)

## Go 和旧版 Swoole 的回调方式

Go 的 UDP worker 用非阻塞发送把登录回调放进 `criticalCh`，随后返回 ACK。回调 worker 从队列取任务，在自己的 goroutine 内等待这次 HTTP 请求结束，再取下一条。当前本地 `.env` 配置 16 个固定回调 worker、2,048 个等待位置。登录与固定目标的停止通知、模式等事件共用这个池。队列满时当前实现拒绝新回调，计入 `cb_drop`。UDP ACK 仅确认 UDP 处理阶段完成。[dispatcher.go](../internal/redisyun/callback/dispatcher.go:225) · [配置默认值](../internal/redisyun/gateway/config.go:198)

旧版 Swoole 同样把 HTTP 放到独立的 task worker，由 `server->task()` 投递，常规配置下有 20 个 task worker，调试模式为 1。每个 task worker 的 `onTask()` 同步调用 `Request::post2()`；该函数内部等待 `curl_exec()` 返回。真实接口变慢时，两套实现的回调 worker 都会被占用。要对比两者的处理能力，需用同一个真实接收端、同样的发包节奏和并发度，并比较收到的 UDP ACK、HTTP 完成与回调丢弃数。[旧版 task worker](<D:/Botter/WorkProject/szld/swooleyun/redisyun/redisyun.php:22>) · [旧版回调执行](<D:/Botter/WorkProject/szld/swooleyun/redisyun/redisyun.php:107>)

## 本机接收端与待确认的瓶颈

- Docker 已确认宿主机 `127.0.0.1:8080` 映射到 `szld-dev-app-application-1:80`，容器挂载原 `szld` 源码。运行的是 Apache `mpm_prefork` 和 PHP 7 模块，配置 `MaxRequestWorkers=150`。开发镜像的 INI 明确设置了 `opcache.enable=0`，Xdebug 配为按触发器启动。现有 Apache access log 能看到 `POST .../logon` 返回 `200`，日志格式没有请求耗时和 `X-Trace-Id`，因此不能从 access log 拆出 PHP 与数据库耗时。
- `Device::notify('logon')` 按 `macno` 更新 `device.iccid`、`heart_status`、`last_time`。这条分支没有同步调用其他 HTTP。请求仍经过框架初始化、公共控制器初始化与应用结束钩子。`UserLog` 仅在 `fastadmin.auto_record_log` 打开时写日志，仓库默认关闭。[Device.php](<D:/Botter/WorkProject/szld/application/api/controller/Device.php:323>) · [Api.php](<D:/Botter/WorkProject/szld/application/common/controller/Api.php:93>) · [日志开关](<D:/Botter/WorkProject/szld/application/config.php:310>)
- 部署仓库的初始化 SQL 给 `fa_device.macno` 建了唯一索引。该证据适用于建表脚本，当前运行库的索引和锁等待还没有实测。压测中请求大多使用同一个 `macno`，若匹配同一行，仍可能有并发写竞争。[初始化 SQL](<D:/Botter/Project/szld/docker/production/mysql/init/01-business.sql:754>)
- DeepSeek 在一次性隔离容器内对同一 Windows 挂载做了只读微基准，读取并分词 146 个 ThinkPHP 文件耗时约 `1.023 s`。生产部署模板启用 OPcache，开发配置关闭 OPcache 且将 Windows 源码挂载到容器。这与本地回调约 1 秒的延迟量级一致，把 PHP 加载开销列为首要验证项。微基准没有经过真实 HTTP、框架请求处理和 SQL，无法量化它在单次回调中的占比。[开发挂载](<D:/Botter/Project/szld/docker/production/compose.development.yml:14>) · [开发 OPcache 配置](<D:/Botter/Project/szld/docker/production/xdebug.ini:11>) · [生产 OPcache 配置](<D:/Botter/Project/szld/docker/production/php.ini:14>)

要验证 PHP 加载开销，应在隔离环境只切换 OPcache，以相同挂载、发包节奏和回调并发对照冷启动与热身后的 `http_cost`、排队时间和 `cb_drop`。若差距仍在，再用同一个 `X-Trace-Id` 对齐 Apache `%D` 与 PHP `update()` 前后的单调时钟耗时，并核对实际运行库索引和 MySQL 锁等待。若登录持续挤占业务回调容量，需要单独设计回调隔离与可靠投递，同时明确任务的保序和重试语义。
