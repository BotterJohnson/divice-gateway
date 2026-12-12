# SwooleYun Go 迁移架构评审

建议首期新增独立的 `cmd/swooleyun` 和 `internal/swooleyun`，沿用 HTTP 8082、Redis 应答键和 `redisyun` 的 7519 中转。先用现有 PHP 调用方和设备报文确定兼容边界。最需要拍板的是 `stop` 的同步结果、`start` 的回调交付承诺，以及 OTA 末块行为。

## 1. 服务边界与迁移范围

| 方案 | 取舍 |
| --- | --- |
| **独立服务，推荐** | HTTP 长等待、固件下载和 OTA 可以独立限流、重启和回滚。代价是多一个部署单元，下行和应答依赖 7519 与 Redis。 |
| 合并进 `redisyun` | 可以直接复用 7518 socket，并在进程内关联应答。HTTP/OTA 和设备接入将共享部署周期与故障范围，且需要调整现有 `redisyun` 的入口和生命周期。只在 UDP 中转或 Redis 等待经实测成为瓶颈时重新评估。 |

- 首期保留 `start`、`stop`、`mode`、`modeSet`、`prescription`、`amap`、`check_upgrade`、`upgrade` 和 `sendMessage`。业务代码实际以小写 `sendmessage` 调用。该接口继续走 `gateway` 的 UDP 19999，用 `MESSAGE_HOST` 指向实际服务，核对 UDID 绑定的 60 秒判断及 `gateway` 要求的 `data.data` 封套。其 UDP 写入成功与终端送达是两种结果。 [PHP 业务调用方](D:/Botter/WorkProject/szld/application/api/controller/Device.php:408) · [Go 消息转发](D:/go-project/gateway-szld/internal/message/udp/forward.go:58)
- 建议裁撤 `App/Controller/Machine/*` 的监听入口及 `Auth`、`Rest`、示例 `Index`、`test`、`router` 等模板路由。仓库里的 PHP 配置只启用了 HTTP 8082，UDP 设为 `0`，TCP 端口未配置。部署前核对实际监听、健康探针和代理访问记录，尤其确认旧 `Machine` 监听是否在别处承担 `stop` 应答写入。进程关停交给部署系统。 [PHP 配置](D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/Conf/Config.php:40) · [监听注册](D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/Conf/Event.php:46) · [仓库开发规范](development.md)

## 2. HTTP 技术栈与兼容合同

- 采用标准库 `net/http` 和显式路由表。第三方框架能提供更多中间件，但本服务的开销主要在 Redis、设备等待和外部 HTTP，旧参数语义仍需自行适配。业务路径提供 GET、POST，保留 `/api/ShouhuojiCtl/<action>`、已知大小写别名，以及 `<action>/index.html` 和 `<action>.html` 形式，建议在固定路由表上做 ASCII 大小写匹配。旧路由会去掉末段扩展名，末段文件名为 `index` 时还会去掉该段；Linux 冷加载控制器依赖文件名，因此大小写别名应视为显式兼容决策。避免重定向 POST 和复刻动态方法分发。 [PHP 路由解析](D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/Core/Http/UrlParser.php:14) · [自动加载](D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/Core/AutoLoader.php:69)
- 业务接口均使用无参 `getRequestParam()`。PHP 先放表单，再用 query 覆盖同名字段；单键取参顺序相反。Go 应分别解析 `PostForm` 和 query 再合并。用旧调用样本锁定重复键、空值和 `data[...]` 等数组表单行为，并限制请求体。 [PHP 参数解析](D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/Core/Http/Request.php:42) · [Go 表单解析](https://pkg.go.dev/net/http#Request.ParseForm)
- 保留 JSON `code`、`data`、`msg` 的值和类型，特别是普通 `code` 为数字、`upgrade` 接单成功为字符串 `"1"`、空 `data` 常为 `""`。建议合法业务请求统一使用 HTTP 200，路由、方法和服务异常使用标准状态码。PHP 确实把业务码传给 Swoole `status()`，公网代理后实际出现的状态码须用旧服务样本确认。`check_upgrade` 离线分支调用未定义的 `_return`，缺少 `macno` 时又写错了结果变量，建议修成稳定业务响应，默认沿用同类接口的 `code: 0`，在调用方明确依赖 `-4` 时再保留该值。 [PHP 响应封装](D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/Core/Http/Response.php:66) · [Swoole 最终写出](D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/Core/Swoole/Server.php:109) · [升级接口](D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/App/Controller/Api/ShouhuojiCtl.php:448)

## 3. UDP 下行与端口归属

- 默认配置 `DEVICE_RELAY_HOST`，使用长生命周期 UDP socket 向 7519 发送现有 `ip`、整数 `port`、Base64 `command`、可选 `secret` 结构。`redisyun` 通过设备主 socket 7518 发出，设备仍向同一个接入端回复。同网络命名空间用环回地址，跨容器用私网服务地址、明确监听地址和来源白名单，并配置密钥。UDP 本地写入成功只表示数据已提交给内核，设备应答才代表设备结果。 [Go 中转实现](D:/go-project/gateway-szld/internal/redisyun/udp/relay.go:17) · [中转配置](redisyun-configuration.md)
- 直连只保留为明确启用的部署模式。进程启动时绑定一次 IPv4 源地址和 7518，用同一个 `UDPConn` 向不同目标写，绑定失败直接报错。和监听 `0.0.0.0:7518` 的 `redisyun` 同网络命名空间时，应保持 `redisyun` 为唯一端口所有者。独立地址或命名空间还需验证 NAT 后的源地址、端口与应答归属。UDP 写失败不自动切换发送模式，避免重复执行设备操作。 [PHP 两条发送路径](D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/App/Controller/Api/ShouhuojiCtl.php:416) · [Go socket 生命周期](D:/go-project/gateway-szld/internal/redisyun/udp/server.go:147)

## 4. 应答等待与异步任务

### Redis 应答等待

首期维持轮询。Pub/Sub、Streams 或进程内事件能减少轮询，但需要更改应答生产端，且仍需解决丢失、重放或流水关联。沿用旧等待上限，设全局在途配额与设备维度串行，尤其是共用 `09C6` 的 `mode` 和 `modeSet`。占到配额后清理该请求的残留应答再发送，消费时按已验证的流水、时间或标志匹配，并原子地取走匹配值，防止删除后来写入的应答。无流水的键只能降低串包概率，秒级 `ctime` 无法区分同秒或迟到应答。若上线多副本，按设备路由到单一消费者或引入跨进程租约，且仍需协议关联号才能严格区分迟到应答。

| 接口 | 旧等待上限 | 应答及主要风险 |
| --- | --- | --- |
| `stop` | 5 秒，每 100 毫秒 | 发送 `09C1`，等待 `<macno>:09C002<sysnum>`，`<macno>:jump` 可覆盖流水。完整的旧键写入点在 `Machine/Shouhuoji.php`。当前 Go `redisyun` 的 `09C1` 路径发平台回调和设备 ACK，未写该键。建议先核对调用方是否读取同步 `data`。APK 的本地调用样本只读取 `code`。如果其他调用方同样依赖平台回调，可明确采用发出即返回；如果依赖 `data`，需单独确认真机报文与应答生产端改造。 [APK 停止调用](D:/Botter/WorkProject/szld/application/apk/controller/Index.php:337) |
| `mode` / `modeSet`、`prescription`、`amap` | 5 秒，每 100 毫秒 | 分别读 `:09C6`、`:09CB`、`:09C8`。`prescription` 发送 `09CA`，接收 `09CB`。 |
| `check_upgrade` | 20 秒，每 200 毫秒 | 读取 `:check_update`。Go `redisyun` 对某些 `09C2` 子类型只写机号，匹配时应要求有效 `status` 和 `ctime`。 |

已发出但等不到设备应答时，旧接口一般返回 `code: 1`、`data: ""`。建议保留并区分监控中的发送失败、依赖故障与设备超时。绑定 Redis 单次超时和 HTTP 请求上下文，已发出后保留必要的设备冷却或流水占用。入口和代理的响应预算须覆盖 `check_upgrade` 的 20 秒等待。 [PHP `stop`](D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/App/Controller/Api/ShouhuojiCtl.php:60) · [旧 UDP 写键](D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/App/Controller/Machine/Shouhuoji.php:770) · [Go 停止处理](D:/go-project/gateway-szld/internal/redisyun/handler/handler.go:349) · [Go 升级应答解析](D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go:452)

### `start` 超时回调

- 接单前分配监控和回调容量。先写既有 `<macno>:start` 与 `<macno>:response_<sysnum>`，再发 UDP，失败时按本次任务归属撤销。这样可以避免 PHP 先发包、收到快应答后才写监控键的竞态。由于 `:start` 回调目标按设备存储，同设备的重叠 `start` 仍可能覆盖目标，首期应限制并发并保持流水唯一。
- 在服务生命周期内运行有上限的 goroutine，用定时器到 15 秒后原子检查并领取仍属于本次流水的监控记录。Go `redisyun` 收到开始应答会删除该键并投递成功侧回调。超时先领取、应答随后到达时，两条回调仍可能出现。若业务要求成功与超时互斥、进程崩溃后可重投，需要两端共享终态和持久化投递，并由回调方按流水幂等处理。保留 `application/x-www-form-urlencoded` 与 `data[...]`，核对超时包里 `notify_url`、`sign` 的实际兼容需求，旧 PHP 在复制进结果后才尝试去掉它们。 [PHP 开始流程](D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/App/Controller/Api/ShouhuojiCtl.php:111) · [Go 开始应答](D:/go-project/gateway-szld/internal/redisyun/handler/handler.go:290)

### OTA 工作者

- 将 OTA 与 `start` 回调、普通设备指令分配到独立的有界执行队列。对同设备升级互斥，覆盖排队、下载、发包、进度写入和清理。上线前明确升级期间普通控制命令的准入策略。容量不足时在承诺接单前返回明确结果。沿用 `:upgrade`、`:upgrade_speed` 等业务约定，回调 URL 从该次任务读取，避免旧 `upgrade_<macno>` 被下一任务误用。
- 固件以有总超时、字节上限和磁盘配额的单次 GET 下载到受限临时文件，校验完成后发块，避免 PHP 的 HEAD/GET 内容不一致和全文件十六进制数组占用。按真机验证 `09C3` 的 512 字节数据块、`0xFF` 填充、偏移、末块标志、块 CRC 和整帧 CRC。整 512 字节倍数时，旧 `feof` 循环可能读出额外空块，应以设备兼容样本决定。保持逐块等 ACK，旧逻辑每块最多等约 15 秒，并对状态 `1/2` 作全任务累计重试。当前应答只含 `flag`、`status`、秒级 `ctime` 和机号，缺少块偏移，迟到的相同标志 ACK 是实质风险。 [PHP OTA 循环与组帧](D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/App/Controller/Api/ShouhuojiCtl.php:536) · [Go `09C3` 应答结构](D:/go-project/gateway-szld/internal/redisyun/protocol/parser.go:466)
- 停机时先停止接单并排空 HTTP，然后按总期限独立排空已接单的监控、OTA 和回调，最后释放 Redis 与 socket。长 OTA 超期取消后清理本次状态并按约定报告失败。若业务要求重启跨进程续传，需要另设持久任务和设备确认协议。 [Go HTTP 关停](https://pkg.go.dev/net/http#Server.Shutdown)

## 5. 包拆分与共享模块

- 建议 `gateway` 负责配置和生命周期，`httpapi` 管路由与兼容，`handler` 编排一般设备命令，`udp` 管中转及直连，`store` 管 Redis 合同，`protocol` 管下行指令，`callback` 和 `ota` 分管回调与升级。入口保持轻量，复用 `internal/logutil` 和 `internal/redisclient`。设备业务键与 `redisyun` 使用同一主库，消息绑定库以 `gateway` 配置为准。将机号大小写、前导零和长短地址语义固定在协议与存储边界，区分 Redis 缺键和依赖故障。 [开发规范](development.md) · [Go Redis 应答写入](D:/go-project/gateway-szld/internal/redisyun/store/store.go:251) · [Go 机号规则](D:/go-project/gateway-szld/internal/redisyun/protocol/frame.go:62)
- PHP API 和 Go `redisyun` 的 CRC 参数一致。建议在迁移实现阶段用 PHP 实际报文比对后，将 CRC16 及其大端写入提到 `internal/deviceproto`，让两端共享一份纯字节实现。由各自协议包负责组帧和应答解析，等确认帧头、长度和地址规则可共用时再抽取。 [PHP CRC](D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/Core/Vendor/Common/CommonFun.php:70) · [Go CRC](D:/go-project/gateway-szld/internal/redisyun/protocol/crc.go:8)
- 固件下载和回调使用独立、可复用的 `http.Client`，分别配置允许的来源和目标、重定向规则、总超时与按主机并发。对确认为本机站点的 `host:port`，通过 `Transport.DialContext` 改拨本地入口并绕过代理，保留原 URL、HTTP Host 和 HTTPS SNI。容器内以 Nginx 实际可达地址为准。固件及回调都要限制 URL 方案、主机和端口，默认关闭跳转或逐跳复验，按实际连接地址校验网络范围，仅对明确配置的站点允许环回。PHP 把部分 HTTPS 回调直接作为明文发送到本机 80，此类目标须单独确认其内部交付方式。 [PHP 回调](D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/Core/Vendor/Common/RequestTool.php:12) · [既有 Go 回环拨号](D:/go-project/gateway-szld/internal/redisyun/callback/dispatcher.go:100) · [Go HTTP Transport](https://pkg.go.dev/net/http#Transport)

## 待用户拍板

1. **服务与范围**。是否采用独立服务，并在核对线上监听和探针后裁撤 Machine 与模板路由？上游是否还有名单外调用方？
2. **HTTP 合同**。是否接受 `HTTP 200 + 业务 code`、`upgrade.code` 保留字符串、`check_upgrade` 离线或缺参归为 `0`？需保留哪些历史 URL 别名及重复参数语义？
3. **UDP 部署**。生产是否统一走 7519？是否存在必须直连 7518 的独立部署，以及确认过的回包路径？
4. **停止结果与回调交付**。`stop` 的同步 `data` 是否为业务依赖？`start` 的成功与超时是否允许由上游按流水去重，还是要求改造两端实现互斥终态和持久化投递？
5. **OTA 运行约束**。确认固件与回调白名单、固件大小上限、升级期间其他命令的准入规则、停机中断策略，以及整 512 字节倍数时的真机末块行为。

本次结论来自本地源码与仓库文档。旧 HTTP 线上状态码、实际部署配置及 OTA 真机行为仍待联调验证。
