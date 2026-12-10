# RedisYun PHP 与 Go 部署对照及实测报告

2026-12-10，使用同一批二进制报文，对照 Windows 本机 Docker 中的原 PHP RedisYun 和 `192.168.11.163` Linux 测试机上的 Go RedisYun。业务前提是两端用同样的设备数据、Redis 初值、回调路由和北京时间设置执行对应逻辑。PHP 与 Go 为独立实现，各自的源码和制品版本见下表。本轮没有修改业务实现。

**验收结果为 13 个业务用例一致、1 个用例存在差异。** Redis `sign` 为 JSON 布尔值 `true` 时，PHP 回调字段 `data[sign]` 实际为 `1`，Go 为 `true`。两端仍会发送 POST，差异发生在参数值。主轮压测每端发送 5,200 帧，本机 PHP 全部收到有效回包，测试机 Go 收到 5,198 个有效回包，2 次等候超时。Go 运行日志记录本轮所有应答均已写入 UDP socket，分片队列未丢包。同机 32 并发复测 3,000 帧，全部通过。

- [原始结果 JSON](redisyun-deployment-parity-results.json)包含每个输入包的十六进制、两端原始应答、实际 Redis 变化、HTTP 路径和原始请求体、各档统计。
- [可执行 Go 测试](../internal/redisyun/test/deployment_parity_test.go)提供 `TestDeploymentFixture`、`TestDeploymentParity` 和 `TestDeploymentLoadControl`。

## 部署和运行配置

| 项目 | 本机 PHP | 测试机 Go |
| --- | --- | --- |
| 宿主环境 | Windows 上 Docker Desktop Linux x86_64，Docker VM 报告 16 CPU、7,897,952,256 B RAM | Ubuntu 24.04.5 LTS x86_64，内核 `6.8.0-149-generic`，4 vCPU、7,894 MiB RAM |
| 运行制品 | `szld-production:php72-swoole22`，镜像 SHA256 `6843a2988541597ee8e123a36e34cb59571b2a92512f82e2b4d13fdaf47266b3`，PHP `7.2.34`、Swoole `2.2.0`、phpredis `3.1.6` | Go `1.27.4`，`linux/amd64`、`CGO_ENABLED=0`、`-trimpath`，二进制 SHA256 `ccb7f2946b77f82e6eeb28bf8f096821d03bda15e0d0214147ec83017ed04ad6` |
| 源码基线 | `szld/swooleyun` HEAD `c39f73801d1fe564df5083f909aa93e1e7256a77`，从本机读取并只读挂载 5 个 PHP 文件，哈希见下文 | `gateway-szld` HEAD `5aa9f5b4d7ebc90f976c5d929a0dfb5239ebff35` 的实际工作区构建，包含迁移中的未提交源码，`go version -m` 标记 `vcs.modified=true` |
| 服务容器和监听 | `redisyun-parity-php`，`127.0.0.1:27518/udp` 映射容器 `7518/udp` | `redisyun-parity-go`，`192.168.11.163:27518/udp` 映射容器 `7518/udp` |
| 并发配置 | Swoole 8 个网络 worker、20 个 task worker，保留 PHP 的进程轮换配置 | 32 个 UDP 分片，每分片队列 256。回调保持仓库默认 worker 和队列配置 |
| 时区和回显 | `TZ=Asia/Shanghai` 和 PHP `date.timezone=Asia/Shanghai`，保留原版 `Received:` 回显 | 协议时间固定北京时间，显式配置 `REDISYUN_ECHO_UNKNOWN=true` 以对齐该用例 |
| Redis | 独立 Redis 7.4.12，DB 0 和 DB 12 | 独立 Redis 7.4.12，DB 0 和 DB 12，启动日志确认双库连接成功 |
| HTTP 回调 | `DEVICE_CALLBACK_URL=http://fixture-http:28581`，`DEVICE_CALLBACK_HOST=cbd.cbdjj.com` | 同左，回调打到各自 Docker 网络内的同版测试接收器 |
| 接收器取证接口 | Windows `127.0.0.1:28581` | 测试机 `127.0.0.1:28581`，Windows 经 SSH 转发到本地 `127.0.0.1:28582` |

两端 Redis 镜像 SHA256 均为 `7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe`。主轮测试的接收器二进制在两端的 SHA256 均为 `3b237d3226228cada81e47208a3504a500ad6f193e495a36fd72c638b9ab1059`。Go 源码指纹为 `bb447ff6bb2c01f548556efa351d7e0924d4c21a277452a6b7e8f6bc5f176812`，计算输入为 `go.mod`、`go.sum`、`cmd/redisyun`、`internal/redisyun`、`internal/redisclient`、`internal/logutil` 中 Git 已跟踪和未忽略的当前文件，排除 `*_test.go`，按路径排序，每行 `SHA256小写`、两个空格、相对路径、LF。

| PHP 运行文件 | SHA256 |
| --- | --- |
| `redisyun.php` | `f1c135e965d43aebd0549f92ad9b4b7c64f4ed325fb318fd9f42b473ce3ae168` |
| `redisreal.php` | `8ebcbd5eee3e355e3db1d2d44b840933011f76d9c9651d639c71f5bff352326f` |
| `gfun.php` | `3ebfe8ae1e3f972aaf4bce07aac95bb5a50af99f1e92afa2df4db03c03d65afe` |
| `gfun1.php` | `b6f87f6faa24e2ee478b03a6cadcc1c12656db3463fc06979194e26ce62a0858` |
| `request.php` | `b99646451f772f96c64f0ae51cddcaaf9160896aca86470ccaac213a9f5546aa` |

功能对照和主轮压测由同一台 Windows 客户端发流，SSH 通道只传测试接收器的控制和取证请求，UDP 直接发往表中两个端口。两端分别使用测试 Redis、模拟设备和自己的回调接收器，回调接收器记录请求后返回 HTTP `200`，响应体 `ok`。两边现有的 RedisYun 和测试机原有 UDP `7518` 服务在结束时仍运行。本轮的两个服务和四个依赖容器已停止并保留，测试端口已释放。

## 业务测试用例和实测输出

主轮开始于 `2026-12-10 10:12:26 +08:00`。使用机号 `0011223344556677`。先给两端的 DB 12 写入状态 `disable`，给 DB 0 写入 `:response_12345` 和动态 `:start`、`:stop` 回调配置。每个用例的两端 UDP 输入逐字节相同。除最后一个用例外，动态回调预置数字 `sign=987654`。最后一个用例只把动态开始记录里的 `sign` 改成 JSON 布尔值 `true`。

- UDP 固定应答逐字节比对。心跳校验原样帧头、应答指令、北京时间、星期、设备状态、CRC16 和其余固定字节，时钟容差为 5 秒。表中“静默”表示 450 ms 内没有 UDP 回复，测试仍继续检查 Redis 和回调。
- Redis 全键集合和 JSON 字段按解码语义比较。原始记录保留客户端 IP、端口及时间。比对时只归一化有效的 `:COM.ip`、`:COM.port` 和生成的 `ctime`、`lastbeat`，保留缺失字段、其余数据类型和字段值。动态回调预置键由测试管理，排除在业务输出比较之外。
- HTTP 比较方法、路径、数量和解码后的表单字段。请求体键序和近期服务器生成的 `ctime` 允许变化。对预期异步回调或 Redis 变化额外轮询约 2 秒。

| 用例 | 相同输入 | PHP 实际输出 | Go 实际输出 | 结论 |
| --- | --- | --- | --- | --- |
| 非设备报文回显 | 11 B，ASCII `parity-ping` | `Received:parity-ping`，无回调 | 同 PHP | 一致 |
| `0901` 床垫登录 | 66 B，设备型号 `000c`、固件 `102`、IMEI `1122334455667788` | 返回登录 ACK；写 `:COM`、`_is_first_login=1`、`_mtype=000c`；POST `/api/device/notify/type/logon` | ACK 字节、Redis 和表单语义同 PHP | 一致 |
| `0902` 基础心跳 | 31 B，基础心跳，DB 12 为 `disable` | 返回 29 B，状态星期字节 `0x14`，无回调 | 相同应答，时间、星期、状态和 CRC 校验通过 | 一致 |
| `0902` 四区床垫扩展心跳 | 140 B，流水 `9999`、左上温度 `38`、坐标 `22.5431` / `114.0579` | 29 B 心跳 ACK；`:jump` 含四区状态；POST `/api/device/notify/type/beat_matt` | ACK、四区 JSON 和表单字段同 PHP | 一致 |
| `09C0` 开始交易 | 32 B，流水 `12345`，设备流水 `67890`，状态 `1` | 静默；删除 `:response_12345`；POST `/dynamic/start`，`data[sign]=987654` | 同 PHP | 一致 |
| `09C0` 结束交易 | 40 B，流水 `12345`，类型 `3`、金额 `456`、时长 `789` | 静默；POST `/dynamic/stop`，`type=3`、`money=456`、`time=789`、`sign=987654` | 同 PHP | 一致 |
| `09C1` 新版交易应答 | 26 B，流水 `7788`、停止类型 `0A` | 返回 26 B ACK；POST `/api/device/notify/type/stop`，`sysnum=7788`、`stop_type=0A` | 同 PHP | 一致 |
| `09C2` 升级查询 | 30 B，子类型 `2`、状态 `7` | 静默；写 `:check_update`；POST `/api/device/notify/type/check_update`，`status=7` | 同 PHP | 一致 |
| `09C3` 升级应答 | 22 B，`flag=3`、`status=7` | 静默；写 `:update`；无回调 | 同 PHP | 一致 |
| `09C6` 床垫模式 | 68 B，完整 48 B 数据域，第三个数据字节为 `9`，左上温度 `38` | 静默；写 `:09C6`，`status=9`；POST `/api/device/notify/type/mode_matt` | 同 PHP | 一致 |
| `09C8` 高德定位 | 49 B，状态 `1`、纬度 `22.5431`、经度 `114.0579` | 静默；`:09C8` 写入状态与经纬度；无回调 | 同 PHP | 一致 |
| `09CB` 处方回执 | 22 B，结果 `1`、处方编号 `7` | 静默；`:09CB` 写入 `result=1`、`prescription_no=7`；无回调 | 同 PHP | 一致 |
| `088A` 电源上报 | 23 B，流水 `5`、时长 `0x0102` | 静默；`:088A` 写入 `sysnum=5`、`times=258`；无回调 | 同 PHP | 一致 |
| `09C0` 布尔 `sign` | 32 B，与开始交易使用同一帧，Redis `sign=true` | 静默；POST `/dynamic/start`，`data[sign]=1` | 静默；POST `/dynamic/start`，`data[sign]=true` | **回调字段值不一致** |

本轮两端抓到的登录 ACK 为 `3aa300000006001122334455667700030901007a22`，新版交易 ACK 为 `3aa3000000060011223344556677000809c10100001e6ca325ac`。两条心跳在本轮恰好同秒返回 `3aa3000000060011223344556677000b09020107ea0c0a0a0c1a14ac1e`。其中时间为 `2026-12-10 10:12:26`，`0x14` 表示禁用及周四，`ac1e` 为 CRC16。完整请求、应答和 Redis JSON 见原始结果。

### 布尔 `sign` 差异的代码位置

PHP 在 `Monitor::onlinereply` 把 Redis 解码所得值直接放入 `$post['sign']`，交由 `http_build_query` 编码。本轮布尔值 `true` 因此变成 `1`。结束交易分支走同样的编码过程，本次只对布尔开始交易发包。Go 在 `GetCallbackTarget` 中把该字段送入 `decodeFlexString`。布尔值无法反序列化成 Go 字符串，随后保留原始文本 `true`，表单按字符串发送。双方数字型 `sign` 的表单实测一致。

- PHP `Monitor::onlinereply` 开始分支 [redisreal.php:374](/D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php:374)，表单编码 [redisreal.php:381](/D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php:381)，结束分支 [redisreal.php:421](/D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php:421)。
- 当前 Go 对应入口为回调参数组装 [handler.go:294](/D:/go-project/gateway-szld/internal/redisyun/handler/handler.go:294)、类型转换 [store.go:156](/D:/go-project/gateway-szld/internal/redisyun/store/store.go:156) 和字符串字段编码 [form.go:54](/D:/go-project/gateway-szld/internal/redisyun/protocol/form.go:54)。当前源码已将布尔值映射为 `1` 或 `0`，上文记录的是本轮测试制品的行为。

## 实际压测

每档固定请求数，每个并发 worker 使用一个 UDP socket，同一 worker 同时只有一帧在途，单请求读超时 450 ms，无重试。每次请求使用唯一设备机号，校验回复携带本机号以及正确状态、时间、星期和 CRC，避免把迟到的旧回复记为成功。基础心跳走 Redis `:COM` 写入、型号读取、状态读取和 UDP 回复，预期零回调。普通设备扩展心跳还写入 `:jump` 并异步调用 `beat`，每帧预期一个回调。扩展档结束后最多等待约 3 秒统计接收量。

下表吞吐为有效回包数除以本档发流墙钟时间。P50、P95、P99 和最大值均为有效应答的客户端往返时延，单位毫秒；完整发送速率和错误样本也保存在 JSON。

| 压测 | 服务 | 并发 | 发送/有效 | 超时 | 其他错误/无效 | 回调实际/预期 | 耗时 s | 有效包/s | P50 | P95 | P99 | 最大 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 基础 | PHP | 1 | 200/200 | 0 | 0/0 | 0/0 | 0.737 | 271.29 | 3.27 | 4.40 | 16.51 | 17.38 |
| 基础 | Go | 1 | 200/200 | 0 | 0/0 | 0/0 | 2.295 | 87.14 | 9.88 | 28.59 | 37.50 | 54.21 |
| 基础 | PHP | 8 | 1000/1000 | 0 | 0/0 | 0/0 | 2.441 | 409.65 | 17.11 | 30.76 | 34.05 | 38.02 |
| 基础 | Go | 8 | 1000/998 | 2 | 0/0 | 0/0 | 1.496 | 666.99 | 6.13 | 31.35 | 43.79 | 79.35 |
| 基础 | PHP | 32 | 3000/3000 | 0 | 0/0 | 0/0 | 8.310 | 361.03 | 83.09 | 123.31 | 148.90 | 172.90 |
| 基础 | Go | 32 | 3000/3000 | 0 | 0/0 | 0/0 | 1.250 | 2400.27 | 11.09 | 25.16 | 45.31 | 54.79 |
| 扩展 | PHP | 16 | 1000/1000 | 0 | 0/0 | 1000/1000 | 3.220 | 310.52 | 49.14 | 65.92 | 75.03 | 78.01 |
| 扩展 | Go | 16 | 1000/1000 | 0 | 0/0 | 1000/1000 | 0.744 | 1344.09 | 9.76 | 19.50 | 59.17 | 66.96 |
| 同机对照·基础 | Go | 32 | 3000/3000 | 0 | 0/0 | 0/0 | 0.703 | 4264.78 | 6.30 | 14.71 | 23.73 | 47.93 |

### 两端结果和超时定位

主轮单并发 PHP 的客户端 RTT 较低，8 和 32 并发基础心跳以及 16 并发扩展心跳的有效吞吐则是 Go 较高。这组数字包含各自宿主机、Docker 转发和客户端网络路径的开销，只能代表这次拓扑下的实测。Go 的同机对照在 Linux 测试机上发流，仍通过测试机的 `27518/udp` 发布地址，移除了跨主机链路。闭环固定请求量的测试无法给出稳态容量上限，也没有对两端做同主机、同 CPU 配额的性能对比。

主轮客户端在 8 并发档漏收 2 帧，Go 在该轮合计接收 `5214` 帧（14 条功能测试和 5200 条压测），写出 `5205` 帧（5 条功能应答和 5200 条压测应答）。应用层 `WriteToUDP` 成功只表示已写到 UDP socket，本轮无包级抓取，无法确定两个报文在其后哪一段未到达客户端或是否超过时限。初轮曾在 32 并发档观察到 7 次超时，Go 停机汇总记录接收 `4213`、发出 `4205`、分片丢弃 `0`。最终 32 并发档及 Go 同机复测均无超时。

以下为 Go 两次正式停机汇总，字段取自 `redisyun.stopped` 日志。

```text
2026-12-10T10:13:32.007+08:00  主轮      packets_received=5214 packets_dropped_full=0 replies_sent=5205 callback_succeeded=1008 callback_failed=0
2026-12-10T10:14:04.632+08:00  同机对照  packets_received=3000 packets_dropped_full=0 replies_sent=3000 callback_succeeded=0 callback_failed=0
```

## 复跑命令

本次构建用的 Go 命令如下。Windows 本机构建后，将 Linux 产物复制到测试机 `/tmp/redisyun-parity.a2TN94HB/`，给文件添加执行权限。现有容器的挂载和发布配置已保留。重新创建环境时，把相同 PHP 源码、Go 二进制和测试接收器挂到各自容器，在各自的独立 Docker 网络上给 Redis 和接收器添加 `fixture-redis`、`fixture-http` 别名；用同一个测试密码配置每边 Redis 和依赖它的进程。接收器需设置 `PARITY_FIXTURE_LISTEN=:28581`、`PARITY_REDIS=fixture-redis:6379` 和 `PARITY_REDIS_PASSWORD`，以 `-test.run=^TestDeploymentFixture$` 执行 Linux 测试二进制。Go 用 `REDISYUN_ENV_FILE=/parity/no-env` 避免读取现有 `.env`，PHP 用 `SWOOLE_DAEMONIZE=0` 和 `-d date.timezone=Asia/Shanghai` 前台运行。

```powershell
$env:GOOS = 'linux'
$env:GOARCH = 'amd64'
$env:CGO_ENABLED = '0'
go build -trimpath -o <输出目录>/redisyun ./cmd/redisyun
go test -c -trimpath -o <输出目录>/parity.test ./internal/redisyun/test
```

本次保留的容器可以按服务依赖顺序启动。分别检查本地和远端的接收器 `/__fixture/count` 返回 HTTP 200，再从一个 Windows 终端建立 SSH 转发并保持该终端运行。环境变量命令使用新终端，避免沿用交叉编译的 `GOOS=linux`。

```powershell
docker start redisyun-parity-php-redis redisyun-parity-php-fixture redisyun-parity-php
ssh root@192.168.11.163 'docker start redisyun-parity-go-redis redisyun-parity-go-fixture redisyun-parity-go'
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:28582:127.0.0.1:28581 root@192.168.11.163
```

将目标配置保存为 UTF-8 JSON。`Admin` 为本地测试进程访问的取证地址，`CallbackURL` 为服务容器访问的回调接收地址。复跑应使用新的结果文件路径，以保留本报告的原始证据。

```json
[
  {"Name":"PHP-local","UDP":"127.0.0.1:27518","Admin":"http://127.0.0.1:28581","CallbackURL":"http://fixture-http:28581"},
  {"Name":"Go-linux","UDP":"192.168.11.163:27518","Admin":"http://127.0.0.1:28582","CallbackURL":"http://fixture-http:28581"}
]
```

```powershell
$env:PARITY_TARGETS = 'D:\path\to\targets.json'
$env:PARITY_RESULTS = Join-Path (Get-Location) 'docs/redisyun-deployment-parity-rerun.json'
$env:PARITY_LOAD = '1'
go test -v -count=1 -timeout 5m ./internal/redisyun/test -run '^TestDeploymentParity$'
```

原版本的布尔 `sign` 会令严格对照测试以非零退出，后续压测和 JSON 取证仍会执行。未提供 `PARITY_TARGETS` 的常规 `go test ./...` 会跳过部署对照用例。实际常规测试和 `go vet ./...` 均已通过。

同机对照在 Linux 测试机 SSH 会话内运行。本次控制使用同一测试源码后来构建的 `parity-control.test`，并在复测前重启 Go 实例以单独取得停机汇总。

```bash
PARITY_CONTROL_UDP=192.168.11.163:27518 \
PARITY_CONTROL_ADMIN=http://127.0.0.1:28581 \
/tmp/redisyun-parity.a2TN94HB/parity-control.test -test.v -test.run='^TestDeploymentLoadControl$'
```

## 验收范围

本轮验证模拟设备到 RedisYun 的 UDP、Redis 和回调合同。固定回调只走 CBD 测试路由。Relay 7519、GZH 路由、真实业务回调下游、其他机型、设备固件真机、Redis 故障及业务交易专项压力均未覆盖。若实际 Redis 中可能出现布尔 `sign`，现有两端输出存在可复现差异，迁移验收需以修复后同一套对照重跑的结果为准。
