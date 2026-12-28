# 三服务 PHP 与 Go 业务一致性审查

2026-12-12 核对本地 PHP `D:/Botter/WorkProject/szld` 的 `master`（`c39f738`）与 Go `dev-sloowyun`（`2ab8b06` 加工作区实现）。PHP 检出版本落后本地记录的 `origin/master` 两个提交，两者在 `swooleyun/` 下没有代码差异。本报告以用户放入工作区的版本为准。范围包括三个网关的业务入口、共享 Redis、ThinkPHP 调用方和回调消费方。未对外部站点、硬件固件内部逻辑或线上进程做运行时核验。

## 上线验收表

以下为修复前的风险与验收标准。当前工作区前三项已进入联调阶段，复选框只在真机验收后勾选。见[一键部署及回退](production-switch.md)。

**暂缓三个服务全量替换现网。** 原复核版本为 Go `876fbba` 与 PHP `c39f738`。当前工作区已完成前三项代码修复、隔离测试及服务器预检，尚未切换生产。其余五项先联调，未通过时再调整对应实现或配置。

| 完成 | 处理方式 | 负责模块 | 要改或要核对的地方 | 通过标准 |
| --- | --- | --- | --- | --- |
| ☐ | 必改 | PHP 订单端、swooleyun | 支付后必须处理 start 明确拒单，按订单执行一次失败处理和余额补偿。网络超时等未知结果先核实设备状态 | 模拟离线、监控池满、Redis 写失败。未开机订单不会被到期任务记为完成，重复通知不会重复退款 |
| ☐ | 必改 | redisyun、PHP 回调端 | 设备开机成功后先删监控，再投递回调，入队失败或 HTTP 失败会丢失结果。先可靠记录交易结果，失败可补投，消费端按订单和事件去重 | 模拟队列满、HTTP 500、重启、重复和迟到回调，开停机结果都能恢复，订单与设备一致且只结算一次 |
| ☐ | 必改 | swooleyun OTA、PHP 设备端 | 先确认任务归属再发失败回调。应用发起前原子占用设备，拒单或结束只更新对应任务，避免请求返回后无条件写 1 | 文件不存在、池满和早到回调均能恢复可升级状态；重复请求与旧回调不会清除正在运行的任务 |
| ☐ | 真机验证 | swooleyun、redisyun、APK | APK 不传流水，心跳缺 macnum 时停机可能发 0。检查停机回报及同设备连续控制时延 | 正确订单记录停止原因，设备状态同步，连续 stop、mode 不触发上游 8 秒超时。失败时修流水来源或调整等待策略 |
| ☐ | 真机验证 | swooleyun OTA | 核对 512 字节整数倍、非整数倍固件的末块、flag 及重发 | 各投产机型能完成升级，重启后版本正确，失败可重试 |
| ☐ | 故障验证 | redisyun | 比较心跳合并开关及 Redis 故障时设备状态字节 | 设备不异常重传，禁用和隐藏状态符合业务预期。要求逐包 ACK 时关闭心跳合并 |
| ☐ | 客户端验证 | message、H5 | 检查绑定失败回执、同一终端重连、空对象和 60 秒在线判断 | 旧连接断开后新连接仍能收到推送，客户端能处理 error 和实际 JSON 类型 |
| ☐ | 部署验证 | 三服务 | 先启动 redisyun，确认本机 7519、两端密钥、共享 Redis 库和回调目标，再启用 8082 下发 | 从 HTTP 下发到测试设备并收到业务回调，设备看到源端口 7518。验证 19999 到 9999 的推送，7519 仅环回监听 |

**订单补充证据。** 如果定时任务运行，存在用户 ID 且已到期的状态 1 订单会被直接置为 2。此前所述的“停在使用中”还可能演变为“设备未开启，订单却已完成”。该任务没有核对是否实际开机。[到期任务](/D:/Botter/WorkProject/szld/application/api/controller/Task.php:41) · [订单退款逻辑](/D:/Botter/WorkProject/szld/application/common/model/DeviceOrder.php:67)

## 结论与优先级

三服务的主要业务入口都有对应实现。正常响应、失败处理、时序和最终落库之间仍有差异，不能判定完全一致。

| 服务 | 已核对的业务 | 影响切换的差异 |
| --- | --- | --- |
| message | WebSocket 注册、回执、重连、断开、空闲检查、UDP 推送 | 绑定失败回执改变，改绑清理更严格，空对象等 JSON 边界有差异 |
| redisyun | 9 类主动指令、三种机型、普通应答、Redis、回调、设备 ACK | 心跳合并会减少 ACK，Redis 故障可沿用旧状态，回调满载可能丢失 |
| swooleyun | 9 个 HTTP 业务接口、7 类下行帧、OTA、超时回调 | 开机拒单可能留下已扣款订单，升级回调可能早于状态写入，末块处理有差异 |

### 优先处理的跨服务问题

1. **开机拒单后订单可能停在使用中。** 支付逻辑先保存 `order_status=1`，符合条件时扣余额，再调用开机且忽略同步返回。Go 新增监控池满和监控写入失败两条发包前拒单路径，返回 0 后没有设备应答或超时任务。回调接收端依赖失败结果把订单改为 3。PHP 原有离线拒单也有这个缺口。应先验证拒单时订单和余额如何补偿，不能只看 HTTP 响应。 [支付与下发](/D:/Botter/WorkProject/szld/application/common/model/DeviceOrder.php:31) · [Go 拒单](../internal/swooleyun/api/handler.go#L208) · [订单回调](/D:/Botter/WorkProject/szld/application/api/controller/Device.php:150)
2. **成功应答与平台成功存在间隔。** 两版收包端都会先删 `:response_<sysnum>` 再投递成功回调。Go 在动态回调配额耗尽、队列满或 HTTP 超时时可能失去这次通知，监控键已经消失。反向时序下，超时先将订单改成 3，迟到的成功回调只能查状态 1 的订单。Go 的唯一标识能阻止旧定时器删新任务，设备协议仍只有流水号。 [PHP 收包](/D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php:355) · [Go 收包](../internal/redisyun/handler/handler.go#L302) · [回调配额](../internal/redisyun/callback/dispatcher.go#L200) · [超时领取](../internal/swooleyun/api/handler.go#L287)
3. **升级状态存在写入顺序问题。** 应用在 HTTP 调用返回后无条件写 `is_update=1`，回调按机号写 0。Go 文件不存在或池满时异步回调失败，若回调先到，随后写 1 会覆盖终态。Go 已在文件检查前预留设备席位，同机占用时拒单且不发失败回调。需要按任务归属验证重复、拒单和早到回调。 [应用状态写入](/D:/Botter/WorkProject/szld/application/api/controller/Device.php:231) · [接单顺序](../internal/swooleyun/api/handler.go#L711) · [同机互斥](../internal/swooleyun/ota/manager.go#L117)
4. **停止指令的流水和同步结果有原有缺口。** APK 只传机号和回调地址。两版都要求 `:jump` 同时含 `sysnum` 和 `macnum` 才覆盖流水；本次核对的三种心跳没有写入 `macnum`。仅依赖这些心跳时，停止帧流水为 0。两版的活跃收包端均未给 `:09C002*` 写同步结果，默认会等约 5 秒。设备上报的停止流水能否匹配订单，需要真机核对。旧 `09C0/02` 还缺少接收方读取的 `stop_type`。 [APK](/D:/Botter/WorkProject/szld/application/apk/controller/Index.php:333) · [PHP 停止](/D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/App/Controller/Api/ShouhuojiCtl.php:75) · [心跳解析](../internal/redisyun/protocol/parser.go#L177) · [Go 停止](../internal/swooleyun/api/handler.go#L366) · [停止落库](/D:/Botter/WorkProject/szld/application/api/controller/Device.php:178)

## message

入口为 [PHP redisweb.php](/D:/Botter/WorkProject/szld/swooleyun/message/redisweb.php:3) 与 [Go gateway](../cmd/gateway/main.go#L66)。WebSocket 9999 和 UDP 19999 的职责相同。

| 业务 | 对照结果 |
| --- | --- |
| 普通消息与绑定 | 都识别 `connectinfo` 后跳过一个分隔字节，写入 `<udid>={fd,time,udid}` 和 `message_<fd>`，正常回执保留 `succees` 拼写。PHP 先回成功再写库，Go 在绑定成功后回复。空编号、保留反向键名或 Redis 写失败时 Go 回 `error`。 [回执](../internal/message/binding/protocol.go#L15) |
| 重连与改绑 | PHP 关闭时按反向索引直接删除正向键，旧连接晚关闭可能删掉新绑定。Go 用 Lua 校验归属，同时清理反向键和改绑前的旧记录。 [PHP 断开](/D:/Botter/WorkProject/szld/swooleyun/message/redisweb.php:25) · [Go 绑定脚本](../internal/message/binding/store.go#L37) |
| 活跃时间 | 两版每 40 秒检查、空闲阈值 60 秒。HTTP 发送前另查绑定时间，普通消息不刷新 Redis 的绑定时间。长连接仍存在时也可能返回终端不在线。Go 对无效 UTF-8 文本、超过 2 MiB 的消息和终端队列满有明确关闭行为。 [连接计时](../internal/message/websocket/server.go#L19) · [帧处理](../internal/message/websocket/frame.go#L16) |
| UDP 到终端 | 查 `udid` 对应的 fd，推送内层 `data.data`。PHP 关联数组解码后重新编码，Go 压缩原始 JSON。PHP 可能把空对象改成数组，Go 保留对象。Go 缺字段时丢弃并记录。 [PHP 推送](/D:/Botter/WorkProject/szld/swooleyun/message/redisweb.php:54) · [Go 推送](../internal/message/udp/forward.go#L68) |

实际 H5 路径由普通模式、床垫或床模式触发。HTTP 表单只有一个 `data` 字段，其 JSON 内容形如 `{"udid":"cbd_…","data":{"code":1,"msg":"…","data":{"item":{"v":1}}}}`。终端收到最内层对象文本。隔离运行 PHP 7.1 原推送分支，以假 Redis 和 push 捕获输出，普通对象得到 `{"item":{"v":1}}`，空对象得到 `[]`，字符串保留 JSON 引号。普通对象没有二次字符串化。 [实际封装](/D:/Botter/WorkProject/szld/application/api/controller/Device.php:408) · [消息回放与重连测试](../internal/message/test/gateway_test.go#L32)

## redisyun

PHP 的 7518 入口加载 `redisreal.php`，由 `Monitor::index` 分派。Go 对可解析设备包刷新 `:COM` 的 IP、端口和 `lastbeat`，CRC 和声明长度异常有计数，不能据此推断全部异常包会被丢弃。 [PHP 入口](/D:/Botter/WorkProject/szld/swooleyun/redisyun/redisyun.php:166) · [PHP 分派](/D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php:31) · [Go 分派](../internal/redisyun/handler/handler.go#L89)

| 指令 | PHP 与 Go 的常规业务对应关系 |
| --- | --- |
| 0901 | 登录写 `_is_first_login`、`_mtype`，通知 CBD 的 logon，生成登录应答。 [登录](../internal/redisyun/handler/handler.go#L186) |
| 0902 | 基础心跳回 ACK，扩展心跳写 `:jump`。普通与床垫通知 CBD、GZH，床只通知 CBD。床垫为 000c、800c、001c、801c，床为 0030、8030。 [心跳](../internal/redisyun/handler/handler.go#L218) |
| 09C0 | 子类 1 删除开机监控，读 `:start`；子类 2 读 `:stop`。使用动态 URL 回调。[交易](../internal/redisyun/handler/handler.go#L292) |
| 09C1 | 子类 1 提取流水和停止原因，回调 CBD、GZH，向设备回带流水和 A3 的 ACK。 [停止](../internal/redisyun/handler/handler.go#L351) |
| 09C2、09C3 | 查询写 `:check_update` 并通知两站，子类 2 才附状态和时间。块应答将 flag、status、ctime 写入 `:update`，成功后发布通知唤醒 OTA 读键，保留轮询兜底。 [升级应答](../internal/redisyun/handler/handler.go#L376) |
| 09C6 | 按三种机型解析，写 `:09C6` 的 `ctime/data`，向 CBD 投递 mode、mode_matt 或 mode_bed。 [模式](../internal/redisyun/handler/handler.go#L409) |
| 09C8、09CB | 定位和处方应答分别写 `:09C8`、`:09CB` 的 `ctime/data`，供 HTTP 侧同步读取。 [定位与处方](../internal/redisyun/handler/handler.go#L450) |
| 其他指令 | 未识别的 09 子命令静默。非 09 应答含 088A、0084、0004 和通用分支，按命令键保存。非设备报文 PHP 回显，Go 生产默认关闭回显。 [普通应答](../internal/redisyun/handler/handler.go#L483) · [回显](../internal/redisyun/handler/handler.go#L138) |

**运行条件会改变业务结果。**

- 同设备按接收顺序串行。待处理队尾同来源、同类且长度和 CRC 正常的心跳默认可合并，拥塞时 ACK 和回调次数会减少。若验收要求逐包回应，比较时须关闭 `REDISYUN_COALESCE_HEARTBEAT`。 [合并条件](../internal/redisyun/udp/scheduler.go#L27)
- PHP 读设备状态异常时保留 00。Go 在 Redis 超时或熔断时可沿用上次状态，曾被禁用或隐藏的设备可能继续收到 01 或 02；机型缓存也会影响解析分支。 [PHP 状态](/D:/Botter/WorkProject/szld/swooleyun/redisyun/redisreal.php:226) · [Go 状态](../internal/redisyun/store/store.go#L369)
- Go 按业务类型分队列，默认总超时 8 秒，HTTP 400 及以上计失败。两侧均没有可靠补投保障。设备处理顺序不能保证不同平台或不同队列 HTTP 回调的完成顺序。 [PHP 任务](/D:/Botter/WorkProject/szld/swooleyun/redisyun/request.php:12) · [Go 调度](../internal/redisyun/callback/dispatcher.go#L183)
- 已确认的部署差异为本机 7519 中转，设备仍看到 7518。两个独立服务启动时必须使用一致的端口和密钥。UDP 本地写成功无法确认中转进程已转发。 [双服务测试](../internal/redisyun/test/swooleyun_relay_sender_test.go#L85)

## swooleyun

在 `application/**/*.php` 中检索到 24 处 `/api/ShouhuojiCtl/` 路径引用，分布于 9 个业务接口。数量包括默认 URL 和不同条件分支，不能推算线上流量。表中 PHP 行号对应 [ShouhuojiCtl.php](/D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/App/Controller/Api/ShouhuojiCtl.php:60)，Go 入口见 [Gin 路由](../internal/swooleyun/api/router.go#L41)。

| 接口（引用数） | PHP 行号 | 正常路径及可观察差异 |
| --- | --- | --- |
| start（6） | 111、154 | 09C001，60 秒在线判断，默认约 15 秒无应答回调。PHP 先写回调地址，发包后才挂监控，Go 在线校验及预留成功后一次写入两个键。Go 校验十六进制 type、对单字符补零。 [开机](../internal/swooleyun/api/handler.go#L168) |
| stop（1） | 60 | 09C101、流水、A2，均不做 60 秒在线判断。缺省流水与显式 0 的应答键有区分。同步等待时长与流水缺口见前文。 [停止](../internal/swooleyun/api/handler.go#L337) |
| mode（2） | 181 | 09C6 的八个字段顺序一致。清旧键、按发送时间过滤、默认等 5 秒。无应答仍可能返回成功和空数据，APK 随后读 `data.data`。 [调用方](/D:/Botter/WorkProject/szld/application/apk/controller/Index.php:285) |
| modeSet（4） | 300 | 同一 09C6 数据区，双方均不校验应答时间。Go 额外清旧键，设备无新应答时可能从立即返回旧值变成等待超时。 [模式](../internal/swooleyun/api/handler.go#L457) |
| prescription（2） | 248 | 偶数位十六进制数据下发 09CA，清理并按时间读取 09CB，两层应答由 APK 消费。 [处方](../internal/swooleyun/api/handler.go#L482) · [调用方](/D:/Botter/WorkProject/szld/application/apk/controller/Index.php:233) |
| amap（1） | 358 | 09C8 定位，Go 发包前清旧键，PHP 可读到此前的定位。 [定位](../internal/swooleyun/api/handler.go#L559) |
| check_upgrade（6） | 448、637 | 09C2 查询，最多等 20 秒，Go 清旧键，入口和发送前若发现同机 OTA 占用则返回“设备升级中”。缺参或离线时 Go 返回错误 JSON，PHP 存在变量写错和未定义方法。上游 Task 只判断响应体是否非空，收到错误 JSON 也会显示请求成功。 [查询](../internal/swooleyun/api/handler.go#L622) · [任务判断](/D:/Botter/WorkProject/szld/application/api/controller/Task.php:58) |
| upgrade（1） | 486、536、605 | 受理成功保留字符串码 `"1"`，按块下发 09C3，终态回调含机号、结果码、消息和时间。并发、拒单和尾块有差异。 [接单](../internal/swooleyun/api/handler.go#L634) |
| sendMessage（1） | 654、707 | 常规 notifyH5 路径可达。直接传顶层 udid 时，PHP 保留 data 字符串，Go 会将合法 JSON 作为值写入 UDP 封套。缺省 data 时 PHP 默认 0，Go 为空字符串。Go 追加 trace_id。 [发送](../internal/swooleyun/api/handler.go#L702) |

### 并发、取参与历史入口

- Go 的 stop、mode、modeSet、prescription、amap 共用 256 个分片锁，持锁期间包含设备等待。两次连续 5 秒等待可能超过上游 8 秒总时限，哈希碰撞还会影响其他机号。check_upgrade 已独立，但其自身 20 秒等待仍超过上游时限。 [分片锁](../internal/swooleyun/api/handler.go#L138) · [上游 HTTP](/D:/Botter/WorkProject/szld/extend/fast/Http.php:67)
- 常规表单和 multipart 请求按 Query 覆盖表单同名键。Go 另支持 JSON，统一 HTTP 200 加业务码。原框架把业务码交给 HTTP 状态设置，实际代理输出尚未抓包。PHP 的 HTTPS 回调特殊分支转本地明文，Go 默认按 HTTPS 拨号。 [取参](/D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/Core/Http/Request.php:71) · [PHP 响应](/D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/Core/Http/Response.php:66) · [PHP 回调](/D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/Core/Vendor/Common/RequestTool.php:12) · [Go 拨号](../internal/swooleyun/httpclient/client.go#L74)
- 七类下行帧按 16 位十六进制机号核对。Go 统一补零、截断并检查十六进制；PHP 多数接口直接拼机号，stop 也只预加七个零。短机号、超长机号、带前导零的流水和非法数值应单独对照。 [组帧](../internal/swooleyun/protocol/command.go#L27) · [帧测试](../internal/swooleyun/protocol/command_test.go#L94)
- 上游 orderMode 的头脚控制分支向 start 发送 parts/runtime，缺少 sysnum 和 notify_url，两版均会拒绝。另有 Staff 指向其他公网主机的 `UdpCtl/workStart`，两个本地网关均未找到该控制器，是否仍在使用待核实。 [头脚控制](/D:/Botter/WorkProject/szld/application/api/controller/Index.php:340) · [外部调用](/D:/Botter/WorkProject/szld/application/admin/controller/staff/api/Staff.php:101)
- PHP 配置未启用 Machine 附加监听。Go 保留欢迎页和 API 索引，新增 healthz，未迁移 Auth 示例、Rest 示例及测试和关停入口。 [监听配置](/D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/Conf/Config.php:71) · [示例登录](/D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/App/Controller/Api/Auth.php:39)

### OTA 边界复核

- PHP HEAD 超时 1 秒，Go 默认 2 秒。Go 默认最多 8 个并发、单文件 16 MiB，下载空文件判失败，按设备互斥。工作区实际枚举到 222 个 .bin，最大 786,380 字节，3 个空文件，非空文件中没有长度为 512 整数倍的样本。文件存在不代表当前升级任务引用它。[固件下载](../internal/swooleyun/httpclient/client.go#L145)
- 块内及整帧均有 CRC，常规块 512 字节，末块补 FF。PHP 累计错误超过 5 次失败。Go 按块计数，状态 1、2 最多重传 5 次，超时最多重传 3 次，每块含首次最多发送 6 次。详见[固件升级](swooleyun-configuration.md#固件升级)。真机 `09C3` 上行应答 `flag` 固定为 `2`（不回显下行 `0`/`1`），Go 校验应答时间和整数状态，不按 `flag` 过滤。 [PHP 应答](/D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/App/Controller/Api/ShouhuojiCtl.php:620) · [Go 应答](../internal/swooleyun/ota/manager.go#L544)
- PHP 7.1 隔离容器内以本机 HTTP 文件复现原读取循环，512 字节样本读取长度为 `[512,0]`，1024 字节为 `[512,512,0]`。PHP 会把额外空读填成全 FF 末块。Go 直接标记最后一个真实块。HTTP 流何时报告 EOF 与传输分段有关，不能仅按文件大小推断所有线上分块。 [PHP 循环](/D:/Botter/WorkProject/szld/swooleyun/swooleyun/src/App/Controller/Api/ShouhuojiCtl.php:556) · [Go 循环](../internal/swooleyun/ota/manager.go#L393)

## 验证范围

本轮执行 `go test -count=1 -json ./...`，统计顶层测试 97 个通过、0 个失败、4 个按条件跳过。跳过项为 TestDeploymentFixture、TestDeploymentParity、TestDeploymentLoadControl、TestSendToLiveRedisyun。Go 测试含脱敏报文回放、隔离 Redis、UDP、HTTP、WebSocket 和双服务中转。PHP 7.1 容器只用于消息载荷和文件读取边界复现。当前证据没有覆盖三服务与真实支付数据库、双站回调和硬件的完整联调。

上线判定仍需要核验四个最终结果：拒单或回调丢失后订单和余额可恢复，重复 OTA 与快速失败后升级状态正确，真实停机回报能关联订单，以及各机型能接受末块和心跳 ACK 的行为。 [设备回放](../internal/redisyun/test/prod_log_test.go#L141) · [控制集成测试](../internal/swooleyun/test/swooleyun_test.go#L1056) · [可选部署对照](../internal/redisyun/test/deployment_parity_test.go#L544)
