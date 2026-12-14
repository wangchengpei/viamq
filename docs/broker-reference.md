# ViaMQ 协议与配置参考

文中的运行命令均从仓库根目录执行。

## MQTT 5 互通实验

在 `VIAMQ_CONFIG` 指向的 TOML 顶层设置 `experimental_mqtt5 = true` 可开启 MQTT 5 互通实验。所有监听器均可同时接受 3.1.1 和 5.0 客户端。5.0 客户端可以省略客户端 ID 的内容。连接成功时，broker 在 CONNACK 的 `Assigned Client Identifier` 属性中返回分配的 ID。客户端保存并在重连时使用该 ID，可以按会话过期设置恢复订阅。5.0 客户端可配置 QoS 0/1/2 的遗嘱并使用 Retain。Will Delay Interval 默认为零。设为正数时，broker 在延迟到期或原会话结束时发布遗嘱，以先发生者为准。在此之前恢复原会话可取消待发遗嘱。配置 `storage_db` 后，持久会话的遗嘱在成功响应 CONNECT 前写入 SQLite。正常断线按已记录的截止时间处理；进程意外退出时仍在线的会话，从首次恢复时开始计算遗嘱延迟，恢复同一会话可取消尚未到期的遗嘱。恢复时重新检查账号的发布权限。CONNECT 支持 Clean Start 和 Session Expiry Interval，客户端可以在正常 DISCONNECT 时缩短或延长已有的非零过期间隔。默认间隔为零，断开即清理；设置为正数可恢复订阅和离线 QoS 1/2 消息，设置为 4294967295 可一直保留。配置 storage_db 后可跨 broker 重启恢复。当前支持普通订阅、共享订阅、退订、QoS 0/1/2 发布和保活。默认关闭。

MQTT 5 支持双向 QoS 2。首次接收 PUBLISH 后路由，重复 PUBLISH 只重发 PUBREC。启用 `storage_db` 时，持久会话可以在 broker 重启后继续未完成的握手。出站消息收到成功 PUBREC 后进入 PUBREL 阶段，收到 PUBCOMP 后释放接收窗口名额；拒绝消息的 PUBREC 也会释放名额。

MQTT 5 客户端可在 CONNECT 中同时携带 `Topic Alias Maximum`、`Request Problem Information`、`Request Response Information` 和会话过期间隔。响应报文省略可选的诊断文本和响应主题信息。客户端声明非零别名上限时，ViaMQ 可为超过 3 字节的下行主题分配别名，每条连接最多 16 个且遵守客户端上限。首次绑定携带完整主题名，后续复用编号。如果绑定会超过客户端报文大小限制，则优先尝试仅发送完整主题名。重连后重新分配。

可在 TOML 中设置 `mqtt5_max_keep_alive_secs = 60`。MQTT 5 客户端请求关闭心跳（0）或请求间隔超过上限时，ViaMQ 在 CONNACK 中返回 Server Keep Alive。以上限 60 秒为例，连续 90 秒未收到客户端控制报文时，broker 发送 DISCONNECT `0x8D` 并关闭连接。较短的客户端间隔继续生效。默认值 0 表示禁用上限，MQTT 3.1.1 始终使用客户端指定的间隔。

ViaMQ 在 MQTT 5 CONNACK 中声明入站 `Topic Alias Maximum = 16`。客户端可在 PUBLISH 中用完整主题名绑定或替换编号 1 至 16，后续在同一连接上使用空主题名和该编号。权限检查、保留消息和桥接都使用解析后的主题名。重连后即使恢复原会话，也需重新绑定。使用编号 0 或超过上限会收到 DISCONNECT `0x94`，引用尚未绑定的编号会收到 `0x82`。展开后的消息超过本地 `max_remaining_length` 时返回 `0x97`。

MQTT 5 的 CONNECT、SUBSCRIBE 和 UNSUBSCRIBE 接受可重复的 UTF-8 键值对（`User Property`）。ViaMQ 校验这些请求元数据，订阅匹配仍按主题过滤器执行。MQTT 5 客户端可以给 SUBSCRIBE 指定一个订阅标识符。多个普通订阅匹配同一条实时消息时，ViaMQ 合并投递并携带所有匹配的标识符；共享订阅投递携带被选中成员的标识符。保留消息快照携带触发快照的订阅标识符。重新订阅同一过滤器会替换其标识符，已排队和待重传的消息保留原值。批量退订按请求顺序返回结果：成功移除为 `0x00`，订阅已不存在为 `0x11`。

MQTT 5 客户端可在 CONNECT 设置 `Receive Maximum`（1 至 65535，默认 65535）。实时 QoS 1/2 消息、订阅时回放的保留消息和恢复会话时重发的消息共享该连接的未确认投递名额。窗口满后，后续 QoS 1/2 消息在已有会话配额内排队，直到确认释放名额。QoS 0 和心跳可继续传输。每次重连使用本次 CONNECT 声明的上限。

客户端也可在 CONNECT 中声明 `Maximum Packet Size`，按整包字节数限制本连接的下行报文。超过该值的 PUBLISH 会跳过对该客户端的投递，并释放对应的 QoS 1 名额，包括离线队列在重连时的投递。能放入上限的后续消息继续发送。使用自带 Client ID 且无需覆盖心跳时，成功 CONNACK 为 13 字节；分配 Client ID 或协商 Server Keep Alive 时会增加相应属性。如果上限容不下成功 CONNACK，broker 关闭新连接并保留原会话。

MQTT 5 的 PUBLISH 和 CONNECT 中的遗嘱均支持重复的 `User Property`。同名键可以有多个值，转发、保留回放和离线重发均保持键值对的原始顺序。启用 SQLite 后，延迟遗嘱在重启后发布时也会携带这些属性。属性的编码字节计入保留和积压配额，以及 MQTT 5 下行报文大小。MQTT 3.1.1 订阅者和上游桥接继续接收原始载荷。

MQTT 5 的 PUBLISH 和遗嘱支持 `Response Topic` 与 `Correlation Data`。请求方先订阅回复主题，再发布带回复主题和关联数据的请求。响应方按自身 ACL 向回复主题发布，并携带原关联数据，供请求方匹配并发响应。两个属性均可单独使用，在保留回放、离线重发和延迟遗嘱恢复时保留。MQTT 3.1.1 客户端和当前上游桥接只接收载荷。旧版本只识别持久化属性中的 User Property，有回退需要时请在升级前备份 SQLite 数据库。

MQTT 5 发布和遗嘱也可携带一个 UTF-8 字符串 `Content Type`（如 `application/json`）。ViaMQ 将该值转发给 MQTT 5 订阅者，并在保留消息、离线队列和延迟遗嘱跨重启恢复时保留原值。载荷按原始字节投递。

MQTT 5 发布和遗嘱可携带 `Payload Format Indicator`。值 0 表示未指定格式，值 1 表示发布者声明载荷为 UTF-8。ViaMQ 原样转发载荷和该声明，不校验载荷编码。保留消息、离线队列和延迟遗嘱跨重启保留该属性。MQTT 3.1.1 订阅者和上游桥接仅接收原始载荷。

实验性 MQTT 5 入口支持 QoS 0/1/2 PUBLISH 的 `Message Expiry Interval`（秒）。正数有效期从接收报文起算。尚未开始投递的离线消息和保留快照到期后释放配额；使用 SQLite 时，停机时间也计入有效期。发给 MQTT 5 订阅者时携带剩余秒数，本地 MQTT 3.1.1 订阅者接收普通 PUBLISH。已开始的 QoS 1 投递可在原会话重传并等待 PUBACK。

有效期为零时，消息通过权限检查后立即过期，带 RETAIN 的发布会清除同主题旧快照。省略该属性时消息没有到期时间。当前 MQTT 3.1.1 上游桥接无法传递有效期：带正数有效期的发布若匹配上行路由，ViaMQ 会在本地投递前断开发布端，QoS 1 不返回 PUBACK。遗嘱也支持 `Message Expiry Interval`，可与 `Will Delay Interval` 同时设置。遗嘱在实际发布时才开始计算有效期；等待延迟和等待 broker 重启的时间不计入。零秒遗嘱跳过实时投递，带 RETAIN 时清除旧快照。带有效期的遗嘱只在本地处理。

MQTT 5 客户端的 DISCONNECT 可同时携带会话过期间隔、一个 Reason String 和多个 User Property。正常断开会取消遗嘱，客户端以其他有效原因码断开时，broker 按已配置的遗嘱延迟处理。无效的断开请求不会修改原会话的过期间隔。

MQTT 5 订阅者可以在 QoS 1 的 PUBACK 中附上原因码、Reason String 和 User Property。拒收也会结束对应消息的投递，后续消息仍可正常接收。

MQTT 5 客户端可给每个订阅过滤器设置 Retain Handling。值 0 在每次订阅时回放匹配的保留消息；值 1 仅在当前会话新建该过滤器时回放；值 2 跳过回放。三种模式都继续接收后续实时发布。

Retain As Published（RAP）控制实时转发的 RETAIN 标志，默认清零，开启时沿用发布者的值。订阅时回放的保留快照始终带 RETAIN。同一客户端的多个过滤器命中时，ViaMQ 合并为一次投递，取最高授予 QoS，只要其中一个过滤器启用 RAP 就沿用原始 RETAIN。持久会话可跨重启恢复 RAP；已有 RAP 或 No Local 订阅的会话需用 MQTT 5 恢复。

No Local 可按过滤器开启，使同一 Client ID 发布的消息跳过该过滤器。若同时命中允许本地投递的过滤器，仍按该过滤器投递。保留快照也按发布者 ID 筛选。升级前写入的保留值缺少发布者 ID，普通订阅可继续回放，开启 No Local 的过滤器会跳过这些旧值，直到有新的保留发布覆盖它们。

## 本地运行

在仓库根目录编辑 [broker.toml](../broker.toml)，然后构建并启动可执行文件。

```sh
cargo build --release --locked
./target/release/viamq --config ./broker.toml
```

该配置默认监听 `127.0.0.1:1883`，将持久会话写入当前目录的 `broker.sqlite`。启用车端桥接时，取消文件中 `[bridge]` 段及所需字段的注释，填写真实云端地址、凭据和主题，然后重启进程。相对路径均相对于启动时的工作目录。

使用 Rust 工具链运行 `cargo run --locked`，默认监听 `127.0.0.1:1883`。可用 `cargo run --locked -- 127.0.0.1:1884` 指定其他回环端口。

使用 `cargo run --locked -- --config ./broker.toml` 可显式加载 TOML 文件，命令行文件优先于 `VIAMQ_CONFIG`。同时给出监听地址时，仅覆盖配置中的主监听地址。例如 `cargo run --locked -- --config ./broker.toml 127.0.0.1:1884`。

在另一终端运行 `python3 tests/qos0.py`（需要 Linux、GNU stdbuf 和 mosquitto-clients）。测试先等待 SUBACK，再用独立客户端发布二进制消息并核对 topic 和 payload。用 `--host`、`--port` 可以切换目标 broker。

M1 支持 MQTT 3.1.1 匿名 clean session、QoS 0 发布、精确及通配符订阅、退订和保活。Keep Alive 为零时关闭空闲超时；非零时按其 1.5 倍判断入站空闲。保活超时时，MQTT 5 监听器在关闭连接前尝试向 MQTT 5 客户端发送 DISCONNECT `0x8D`，MQTT 3.1.1 客户端直接断开。单个报文的 Remaining Length 默认上限为 64 KiB，每个客户端的出站队列最多 32 条，队满时移除该客户端的路由。明文 TCP 仅允许回环监听。

运行 `cargo test --locked` 检查 topic 过滤器。启动 broker 后，运行 `python3 tests/m1.py`（需要 paho-mqtt 2.x）验证通配符、退订、空闲断开和慢订阅者隔离。两个黑盒脚本均支持 `--port` 切换到参考 broker；对照环境为 Mosquitto 2.0.11、本地匿名监听、默认配置。

基础版可在仓库根目录运行 `cargo build --locked && python3 tests/local_baseline.py` 验收。脚本在随机回环端口启动临时实例，检查配置优先级、端口冲突提示和上述 MQTT 3.1.1 收发场景，依赖 mosquitto-clients、GNU stdbuf 和 paho-mqtt 2.x。

## 消息投递与会话

支持 QoS 0、1、2 发布与订阅。默认模式下发布方的 PUBACK 表示 broker 已在内存中接受消息。出站 QoS 取发布等级与匹配订阅最高授权等级的较低值。QoS 1 是至少一次投递，业务应能处理重复消息。

使用固定 Client ID 和 Clean Session=false 时，客户端断线后保留订阅与待确认消息。重连恢复会话后，已发送且未确认的消息以原报文标识和 DUP 标志重发，离线期间排队的新消息按原顺序交付。相同 ID 的新连接接管旧连接。旧连接使用 MQTT 5 时会收到 DISCONNECT（0x8E，Session taken over），使用 MQTT 3.1.1 时直接关闭。恢复原会话会取消旧连接的延迟遗嘱；新建会话或遗嘱延迟为零时，旧遗嘱立即发布。Clean Session=true 清除旧会话。默认会话状态驻留内存。配置 storage_db 后，持久会话可跨 broker 重启恢复。

每个会话默认最多积压 32 条待确认或待发送的 QoS 1/2 出站消息。达到上限时，新匹配且需要可靠投递的发布在路由前被拒绝，MQTT 5 发布者按 QoS 1 或 2 收到 PUBACK 或 PUBREC，原因码为 `0x97`（配额不足），连接继续可用。若业务仍需投递，配额释放后可重新发布。MQTT 3.1.1 发布者会断开且收不到确认。

可运行 `python3 tests/qos1.py --port 1883` 对照测试断线重投、离线投递、确认清理与会话接管。QoS 2 使用四步握手。接收端首次收到 PUBLISH 即路由，记录入站标识直到 PUBREL，每会话默认最多保留 32 个入站标识。恢复出站握手时，等待 PUBREC 的消息重发带 DUP 的 PUBLISH；等待 PUBCOMP 的消息重发 PUBREL。该保证限于同一 MQTT 会话，与业务执行回执分开。

运行 `python3 tests/qos2.py --port 1883` 检查重复报文、两个握手阶段的重连和标识复用。

### 共享订阅

两个消费者订阅 `$share/workers/jobs/+` 时，每条匹配的发布只选择其中一个成员。MQTT 3.1.1 和实验性 MQTT 5 客户端可以加入同一组。网关优先选择能接收本条消息的在线成员，同优先级随机分发。在线成员的待确认队列已满或全员离线时，仍有容量的离线持久会话可接收 QoS 1/2，重连后投递。已分配的可靠消息随接收方会话恢复。普通订阅和其他共享订阅各自获得独立副本。

ACL 按内部过滤器（例中为 `jobs/+`）授权。加入组时跳过历史保留消息；退订使用完整的共享订阅路径。MQTT 5 共享订阅禁止 No Local。升级时，原先使用 `$share/` 前缀的持久订阅按共享语法恢复并重新检查权限。构建后运行 `python3 tests/shared_subscriptions.py` 验证跨版本互通、成员退出与重启恢复。

### 单上游实时桥接

在 broker TOML 中加入以下配置，所有本地服务可共用一个 MQTT 3.1.1 上游连接。每台设备使用独立的 `client_id`，避免相互接管。服务在本地仍按原有账号和 ACL 收发。

```toml
[bridge]
remote_address = "mqtt.example.com:8883"
ca_cert_file = "/opt/certs/root_cert.crt"
cert_file = "/opt/certs/device_cert.crt"
key_file = "/opt/certs/device_key.pem"
client_id = "vehicle-001"
username = "vehicle-001"
password = "replace-with-cloud-password"

[[bridge.remote_to_local]]
remote_topic = "fleet/001/navigation/update"
local_topic = "map/update"

[[bridge.remote_to_local]]
remote_topic = "fleet/001/cache/query"
local_topic = "/ota/001/mapservice/get_cache_size"

[[bridge.local_to_remote]]
local_topic = "/ota/001/vehicle/cache_size"
remote_topic = "fleet/001/cache/reply"

[[bridge.local_to_remote]]
local_topic = "navigation/status"
remote_topic = "fleet/001/navigation/status"
```

- `remote_address` 接受域名、IPv4 或方括号内的 IPv6 地址，均须指定端口。桥接每次重连时重新调用系统解析器。TLS 默认按配置的域名或 IP 校验证书，也可用 `server_name` 显式指定证书名称。只有直接填写回环 IP 才可省略 TLS。上游允许匿名时可同时省略 `username` 和 `password`。填写真实密码后，请限制配置文件的读取权限，避免提交到版本库。
- 云端要求双向 TLS 时，在 `[bridge]` 中同时设置 `cert_file`（PEM 设备证书链，叶证书在前）和 `key_file`（对应的 PEM 私钥），并保留用于校验云端的 `ca_cert_file`。限制设备私钥的读取权限。证书在网关启动时加载，轮换后需重启。
- 每个 `[[bridge.remote_to_local]]` 把一个云端主题转发到一个本地主题；每个 `[[bridge.local_to_remote]]` 反向转发。可按需重复添加，只用一个方向时省略另一个。两个字段都填完整的本地和云端主题，保留开头的斜杠。在首条路由之前填写桥接级选项，例如 `local_to_remote_queue_max_messages` 和 `downlink_qos`。
- 路由在各自的车端、云端命名空间中应互不重叠。可靠上行有积压时，更改这些消息的目标主题会被拒绝；用原配置排空后再切换。
- 也可填写 MQTT 通配符过滤器。两端从第一个通配符开始的后缀须相同，例如 `telemetry/+` 对应 `vehicles/001/telemetry/+`。本地订阅仍受订阅 ACL 约束。
- 默认两个方向都传递实时 QoS 0 事件。上行清除 RETAIN，下行跳过订阅时收到的保留快照。首次启动立即连接，断开后随机等待 1.5 至 3 秒重试。连续握手失败时，等待窗口依次增长至 3–6、6–12、12–24、24–48 秒，最终保持在 30–60 秒。MQTT 握手与配置的订阅全部成功后，重置等待窗口。离线期间的上行事件及在线队列（32 条）溢出时的旧事件会丢失。本地 PUBACK/PUBREC 只确认本地 broker 接收。
- 运行 `cargo build --locked && python3 tests/bridge.py` 可用两个独立进程验证 TLS 上游身份校验、单连接双向收发、断线隔离与恢复。

#### 控制重试间隔

在 `[bridge]` 中可设置 `retry_max_secs`（整数 3–60，默认 60）。它限制连续失败后的单次随机等待，首次等待仍为 1.5–3 秒。设置为 3 时，每次重试前都在 1.5–3 秒内随机等待。DNS、TCP、TLS 和 MQTT 握手耗时另计。

上限越低，短时断网恢复后越快发起下一次连接，但长时间离线或凭据失效时也会更频繁地访问上游。批量部署前应评估上游连接容量。该设置不改变本地持久化、上行并发窗口或 QoS 1 的重复投递语义。

#### 按车辆映射主题

在桥接级设置后添加两条路由：

```toml
[[bridge.local_to_remote]]
local_topic = "telemetry/+"
remote_topic = "vehicles/001/telemetry/+"

[[bridge.remote_to_local]]
remote_topic = "vehicles/001/commands/#"
local_topic = "commands/#"
```

本地发布 `telemetry/speed` 时，上游收到 `vehicles/001/telemetry/speed`。云端发布 `vehicles/001/commands/ota` 时，本地收到 `commands/ota`。两端 ACL 按各自的实际主题配置。

#### 持久 QoS 1 上行

在 TOML **顶层**设置 `storage_db = "./broker.sqlite"`，在已有的 **`[bridge]`** 中添加 `local_to_remote_queue_max_messages = 256`。数值是包含在途消息的最大条数，默认为 0，沿用实时模式。匹配上行 topic 的本地 QoS 1/2 消息会与本地持久投递在同一 SQLite 事务中提交，然后 ViaMQ 才向发布者发送 PUBACK 或 PUBREC。QoS 0 继续按实时模式转发。

每条新入队消息保存最终云端主题。重启时如果路由修改会改变积压消息的目的地，启动会报错，可恢复原路由完成投递。旧版数据库的同名路由和精确映射可自动迁移；旧版有改名通配符路由积压时，须先用旧程序和原配置完成投递，再升级。

上游离线时继续入队。队满时，新的匹配 QoS 1/2 普通发布会被拒绝，MQTT 5 QoS 1 返回 PUBACK `0x97`，MQTT 3.1.1 发布连接断开。已有队列保留；上行遗嘱遇到满队列会记录并跳过该次上行。其他 topic 的本地通信继续工作。每条消息仍受 `max_remaining_length` 限制。

连接上游后按入队顺序发送 QoS 1 消息。`[bridge]` 的 `uplink_max_inflight` 控制同时等待 PUBACK 的最大条数，范围 1–16，默认 1。每收到匹配的确认就持久删除对应记录。连接中断或进程重启后，队列中保留的消息按原顺序重投。默认新建 clean session。同时启用可靠下行且上游恢复原会话时，先前已发送的消息使用原报文标识和 DUP 标志重投。上游可能收到重复事件，业务去重应使用载荷内的事件 ID。使用同一数据库时，如有积压，改变上游地址、身份、TLS 模式，移除积压 topic 或收紧配额至积压以下会导致启动失败。应先排空队列再迁移。

多个租户或车辆共用相同的上游地址和 MQTT 登录参数时，可在 `[bridge]` 设置 `uplink_queue_identity = "fleet-a/vehicle-001"`。这个标识由部署方指定，仅用于本地持久队列。轮换同一业务身份的证书时保持标识不变，切换车辆或租户时同步更换标识。有积压时新增、更换或移除标识都会阻止启动；恢复原配置即可继续补发。已有部署可在排空积压后启用。

可在 `[bridge]` 同时设置 `uplink_queue_bytes = 8388608`，将持久上行积压限制为 8 MiB。按本地主题的 UTF-8 字节数与载荷字节数之和计费，包含等待上游确认的消息。恰好用完预算的消息可以入队，任一预算不足则按队满处理。默认值 0 仅限制条数。重启时先清理当前队列身份下已过期的待发消息，再按剩余条数和字节数校验配额。如果剩余积压仍超过新限额，队列恢复事务会回滚，原队列完整保留。SQLite 页面、索引和日志另占磁盘空间。

对于超过一定时间就失去价值的遥测，可在 `[bridge]` 设置 `uplink_queue_ttl_secs = 300`。默认值 0 表示无限期保留。正数默认作用于该桥接的所有新入队消息。每条消息在入队时按系统时间记录截止时刻，重启或修改配置后沿用原截止时刻。旧版本留下的消息默认无限期保留。网关在启动恢复、持久消息入队前及选择下一条补发消息前清理到期记录。启动清理计入本次进程的 `bridge_uplink_expired`。运行期间，网关也会在下一条待发消息到期时唤醒状态线程清理队列。上游离线且没有新发布时同样生效，无需开启统计上报；重启后按数据库中的截止时间恢复计时。存在待处理的截止时间时，空闲状态线程最多等待 60 秒就重新读取系统时间。车机休眠唤醒或系统向前校时后，已到期消息会在重新检查时清理；向后校时则按原截止时间继续等待。一旦选中消息准备首次发送，网关会保留它直至收到上游 PUBACK。

同一条上游连接承载遥测和业务回执时，可同时设置 `uplink_queue_ttl_topics = ["telemetry/#"]`。只有本地主题匹配列表中任一过滤器的新消息使用排队期限。例如，`telemetry/speed` 到期可清理，`ota/reply` 会一直保留到确认。过滤器匹配映射前的本地主题，支持 MQTT 的 `+` 和 `#`。

持久上行的每条 QoS 1 消息写出后单独等待 PUBACK，超时时间为 30 秒。即使上游仍回复心跳，确认超时也会触发重连。桥接每 15 秒发送心跳，上一条心跳到下一次检查仍无 PINGRESP 时也会重连。日志分别报告 `upstream PUBACK timeout` 和 `upstream PINGRESP timeout`。未确认消息留在队列中，重连后按序补发。如果上游已处理消息但确认丢失，可能重复投递。

构建后运行 `python3 tests/bridge_timeout.py`，可在本机保持 TCP 连接并分别模拟上游只回心跳和停止回应，核对本地投递、连接超时、重连补发与积压清零。

运行 `cargo build --locked && python3 tests/bridge_outbox.py` 可验证队满回滚、QoS 2 重复报文、断网入队、强制重启和确认丢失后的补发。

#### 离线车辆的 QoS 1 下行

在顶层配置 `storage_db`，在 `[bridge]` 中设置 `downlink_qos = 1`，并通过 `remote_to_local` 指定云端与本地主题。默认值为 0。两个方向可独立启用，也可共用一条可靠连接。

1. 车端首次上线并成功订阅后，上游为固定的桥接 `client_id` 保留 MQTT 3.1.1 持久会话。云端发布者使用 QoS 1 或 2，上游按订阅 QoS 1 投递。车辆离线期间的积压由上游保存，其配额、会话有效期及重启持久化策略决定可恢复范围。
2. 车内业务客户端使用固定 Client ID、持久会话及 QoS 1 订阅，并在接收命令前完成首次订阅。车端收到命令后，把匹配的持久订阅投递写入 SQLite，再向上游发送 PUBACK。本地队满或事务失败时，桥接断线并等待重投。没有匹配订阅时按 MQTT 路由语义完成接收，后建的订阅不会收到旧命令。
3. PUBACK 表示车端 broker 已处理该次投递。云端需要判断业务是否完成时，应使用命令 ID 和业务回执。确认丢失可能造成重复投递。来自上游的保留快照会被确认并跳过，避免重连时执行旧指令。
4. 更新 topic 后，车端只分发当前配置允许的主题。缩减订阅时，可在同一 `[bridge]` 中设置 `unsubscribe_remote_topics = ["car/cmd/#"]`，填入要退订的完整云端过滤器（含旧前缀）。例如将本地 `cmd/#` 缩到 `cmd/current` 时，桥接会在恢复原会话后先订阅新过滤器，再退订指定的旧过滤器，收到 UNSUBACK 后才报告就绪。已在上游排队的消息仍按当前路由筛选；新建云端会话会跳过退订。该选项要求 `downlink_qos = 1`，留在配置中可安全重复执行。

运行 `cargo build --locked && python3 tests/bridge_downlink.py` 可验证车辆离线期间的命令排队、上下游进程重启、本地队满时保留云端消息，以及业务恢复后的顺序投递。

Linux 上安装 NanoMQ 和 bubblewrap 后，可运行 `cargo build --locked && python3 tests/bridge_nanomq.py`。测试使用临时回环端口和独立的 NanoMQ 控制文件。本机 NanoMQ v0.19.5-2 已验证仅上行模式下的 QoS 1 离线补发。启用下行订阅时，该构建对 QoS 1 请求返回 QoS 2，ViaMQ 会记录 SUBACK 差异、保留队列并重试。该版本在 SUBACK 阶段终止握手，未进入退订迁移阶段。需要下行命令的部署应单独验证上游版本。

使用 Mosquitto 2.x 做上游时，可运行 `cargo build --locked && python3 tests/bridge_mosquitto.py`，或用 `--mosquitto /path/to/mosquitto` 指定可执行文件。测试在回环端口启动独立实例。本机 Mosquitto 2.0.11 已验证 MQTT 3.1.1 双向桥接：车端服务收到本车的 QoS 1 命令，ViaMQ 停机期间的两条命令在会话恢复后按序送达，随后上行遥测抵达云端订阅者并清空上行队列。测试启用 Mosquitto 持久化，在两条离线命令均获 PUBACK 后正常停止上游，再从同一数据库启动。另已验证将 `cars/1/command/#` 收窄到 `cars/1/command/current`：网关离线后分别向旧主题和有效主题发布，用桥接 Client ID 直接恢复 Mosquitto 会话，只收到有效主题的命令。云端订阅者使用原会话接收遥测，整个恢复过程无需手动重新订阅。

同一用例还验证了上游进程崩溃时的恢复边界。测试关闭周期自动保存（`autosave_interval 0`），用 `SIGUSR1` 触发一次快照。快照前后发布的两条命令都获得 PUBACK；强制终止 Mosquitto 并重启后，车端收到快照中的命令，随后收到恢复后新发的命令。快照之后、终止之前确认的命令丢失。对要求确认车辆执行的业务，应以车端业务回执判断完成。

### 保留消息与遗嘱

每个 topic 在内存保留最后一条带 RETAIN 的消息。空载荷的保留发布清除该值。已有订阅收到实时消息时 RETAIN 为零，新订阅或重复订阅收到快照时 RETAIN 为一。默认最多保留 1024 个 topic；达到上限时仍可更新、清除已有值。需要可靠投递的快照超出会话剩余窗口时，该过滤器的 SUBACK 返回失败。

客户端通过 CONNECT 设置遗嘱。异常掉线、保活超时或 Client ID 被接管时，broker 按遗嘱的 QoS 和 Retain 选项发布。正常 DISCONNECT 取消遗嘱。MQTT 5 客户端也可用 DISCONNECT 原因码 0x04 主动触发遗嘱。订阅者可靠队列已满时，跳过该订阅者并记录日志；保留表已满时，新 topic 的遗嘱仅实时分发。默认模式下进程退出后保留表清空。

运行 `python3 tests/retain_will.py --port 1883` 验证保留消息更新、清除，以及正常断开与异常掉线。

### 服务认证与 topic 授权

[broker.toml](../broker.toml) 的 `[auth]` 段控制本地客户端登录。`enabled = false`（示例默认）或省略整个认证段时允许匿名连接。改为 `enabled = true` 并重启，即按各个 `[[auth.accounts]]` 中的用户名、密码和 topic ACL 校验登录与收发权限。启用时至少配置一个有效账号。桥接使用的云端凭据仍在 `[bridge]` 中。如果 SQLite 中已有另一种鉴权模式的持久会话，启动会拒绝恢复；切换模式前请先在原模式下完成消息交付并清理这些会话。

Linux 上可原子替换同一路径的 broker.toml，再给进程发送 SIGHUP，更新已启用的账号和 ACL。配置错误或 SQLite 清理失败时保留原策略。鉴权开关、监听和桥接设置在重启时生效。旧部署请将账号迁入主配置并取消 `VIAMQ_AUTH_FILE` 后启动。

每个服务填写一段 `[[auth.accounts]]`，客户端使用其中的 `username` 和 `password` 登录。用户名必须唯一。启用前替换示例密码，限制部署配置的读取权限，避免将实际密码提交到版本库。

```sh
./target/release/viamq --config ./broker.toml
```

每条请求的订阅过滤器必须完整包含在一条 subscribe 授权中，未授权的过滤器返回 SUBACK 失败且不读取保留快照。publish 权限覆盖实时消息、保留值写入与清除、CONNECT 中的遗嘱。MQTT 5 越权发布时，QoS 0 收到 DISCONNECT `0x87`（未授权）后断开，QoS 1 和 QoS 2 分别收到 PUBACK 和 PUBREC `0x87`，连接可继续使用。MQTT 3.1.1 越权发布会直接断开连接。MQTT 5 的 SUBACK 按过滤器区分未授权（`0x87`）与配额不足（`0x97`）。省略 `publish` 或 `subscribe` 时，该方向默认为 `["#"]`，覆盖所有普通业务主题。显式设置 `[]` 可禁止该方向；读取 `$SYS/broker/stats` 仍须显式授权。在线连接和保留会话的 Client ID 只能由同一账号接管。

**轮换密码。** 更新客户端密码和 broker.toml 中该账号的 `password`。触发认证策略重载后，凭据或 ACL 发生变化的账号会断开并重新认证；其他账号继续使用现有连接。旧密码在 MQTT 3.1.1 下收到 CONNACK 0x05。使用 `storage_db` 时，客户端用新密码、原账号、原 Client ID 和 Clean Session=false 可恢复原持久会话。

**收紧权限或删除账号。** broker 启动或重载认证策略时按新 ACL 复核持久订阅和待投递消息。旧过滤器若超出新授权范围，会被整条移除；需要更窄的过滤器时，客户端应重新订阅。积压消息逐条按实际 topic 检查，仍获授权的消息可继续投递。若发现原账号已从认证文件删除，会清理其持久会话；以后添加同名账号也会从新会话开始。重载时也会取消已失去发布权限的遗嘱。运行 `python3 tests/auth_reload.py` 验证在线重载与回滚，`python3 tests/session_db.py` 验证重启恢复。

构建后运行 `python3 tests/acl.py`，脚本会生成临时服务令牌并启动独立的回环测试实例。

### 连接与会话配额

当前默认最多 64 个在线 MQTT 客户端、128 个持久会话。持久会话从首次连接时占用名额，离线时保留，同 ID 恢复时复用。使用同一身份以 Clean Session=true 成功连接可清除旧持久会话并释放名额。在线已满时允许同身份、同 ID 的在线接管。

在线连接或持久会话名额已满时，MQTT 5 客户端收到 CONNACK `0x97`（配额不足），MQTT 3.1.1 客户端收到 CONNACK `0x03`。日志区分两种上限。包括正在握手及退出的连接在内，TCP 处理任务最多 80 个；达到该上限直接关闭新 socket。TCP 处理任务上限随在线配额调整，始终额外预留 16 个名额。构建后运行 `python3 tests/quotas.py`，脚本启动独立实例验证边界。

可在启动时用 `VIAMQ_CONFIG=/path/to/broker.toml` 指定 broker 配置。省略文件或任一字段时采用相应默认值。认证策略支持 SIGHUP 重载，其余配置在启动时加载。未知字段会导致启动失败。

```toml
max_remaining_length = 65536
max_online = 64
max_persistent = 128
max_session_pending_messages = 32
max_incoming_qos2 = 32
max_session_pending_bytes = 1048576
max_total_pending_bytes = 33554432
max_retained_topics = 1024
max_retained_bytes = 67108864
# max_session_subscriptions = 256
```

`max_remaining_length` 限制每个入站 MQTT 报文的 Remaining Length（可变报头与载荷的总字节数），取值 1 至 268435455。MQTT 5 成功握手时，CONNACK 的 `Maximum Packet Size` 公告可接收的完整 MQTT 报文字节数，包含固定报头。例如默认配置 65536 对应整包 65540 字节。已连接客户端发送超限报文时，broker 从长度字段即可判断，并尝试发送 DISCONNECT `0x95` 后关闭连接。CONNECT 也受此限制；过小的值会使客户端无法连接。调低时，若 SQLite 中已有保留消息或待投递消息编码为 PUBLISH 后超过上限，启动失败；调回原值可恢复。

`max_online` 为正整数；`max_persistent` 为非负整数，设为 0 时仅接纳 Clean Session=true 的客户端。账号和 topic ACL 在同一文件的 `[auth]` 中配置。

`max_session_pending_messages` 限制每会话排队和已发送但未完成确认的 QoS 1/2 下行消息总数。`max_incoming_qos2` 限制每会话等待 PUBREL 的入站标识数。两项取值均为 0 至 65535，默认 32，设为 0 会拒绝相应的新投递。若已有持久状态超过调低后的条数上限，启动失败，调回原值后可继续恢复。网络发送缓冲仍为 32 条。

QoS 1/2 下行消息从入队到 PUBACK 或 PUBCOMP 都占用配额。每份投递按 topic 的 UTF-8 字节数加 payload 长度计费，另加 User Property 的编码长度，每个随消息保存的 MQTT 5 订阅标识符另计 4 字节。发给三个会话就计三份。默认每个会话 1 MiB，全 broker 合计 32 MiB，每会话消息条数限制同时生效。QoS 0、保留消息表及网络缓冲不计入该预算。任一字节上限设为 0 会禁止新的可靠下行投递。

普通发布只要有一个目标超限，就会在投递前拒绝整条发布，保留值维持原样。MQTT 5 QoS 1 返回 PUBACK `0x97`，MQTT 3.1.1 发布连接断开。订阅触发保留消息回放时，预算不足的过滤器在 MQTT 3.1.1 下返回 SUBACK 0x80，在 MQTT 5 下返回 0x97。遗嘱按可用预算尽力投递。若调低配额后 SQLite 中已有待投递消息超限，broker 会拒绝启动并保留数据，可调回原配额后启动并消费积压。构建后运行 `python3 tests/pending_bytes.py` 验证这些配额的主要边界。

`max_retained_topics` 限制同时保存的不同保留主题数，默认 1024。达到上限时仍可更新或清除已有主题，设为 0 时仅允许清除。调低后若数据库超过上限，启动失败并保留原数据。周期日志中的 `retained_topics` 是当前占用数，`retained_topic_rejections` 统计因主题数超限而拒绝的保留写入。

`max_retained_bytes` 单独限制保留表内所有 topic 的 UTF-8 字节数、载荷长度和 User Property 编码长度之和，默认 64 MiB，与原有 1024 个 topic、每报文 64 KiB 的上限兼容。替换时扣除旧值，清除时释放额度。设为 0 时仍可发送非保留消息及空载荷清除请求。普通保留发布超限时，MQTT 5 QoS 1 和 2 分别返回 PUBACK 和 PUBREC，原因码为 `0x97`，其余发布模式会断开发布方，遗嘱超限仍尝试实时投递，两者都保留原快照。调低限额导致磁盘保留值超限时，启动报错；调回足够额度即可恢复。统计中的 `retained_bytes` 表示当前占用，`retained_byte_rejections` 统计触发字节限制的保留写入次数。

`max_session_subscriptions` 限制每个会话持有的不同订阅过滤器数量，同时适用于临时和持久会话。省略时沿用原行为，设为 0 时禁止新订阅。批量 SUBSCRIBE 按请求顺序处理，超额项在 MQTT 3.1.1 下返回 SUBACK 0x80，在 MQTT 5 下返回 0x97；已有过滤器可更新 QoS，成功退订会释放名额。`subscription_limit_rejections` 按超额过滤器计数。启用 SQLite 后，若某会话恢复时仍获授权的过滤器数超过新配置，启动失败；调回足够的额度即可恢复。

### 查看运行统计

在 broker TOML 中设置 `stats_interval_secs = 30`，重启后每隔约 30 秒向标准错误输出一行快照。默认值 0 关闭周期输出。

需要远程查看时，同时设置 `publish_stats = true`。监控客户端订阅 `$SYS/broker/stats` 后，从下一个周期开始收到与日志相同的 UTF-8 文本快照，包含 `online`、`pending_messages`、`pending_bytes` 和 `tcp_rejections` 等字段。投递使用 QoS 0，不保留历史值；配置的 `max_remaining_length` 需容纳整个快照。默认仅输出日志。

开启账号认证时，在监控账号的 `subscribe` 列表中显式加入 `"$SYS/broker/stats"`；根通配符 `#` 不匹配系统主题。启用后，该主题由本地 broker 专用，客户端写入或设置同名遗嘱会被拒绝，桥接下行也不会向它注入消息。升级前若曾将此路径作为业务主题，请先迁移：开启此选项后，历史同名保留值不回放，恢复时会清理同名的待投递消息和延迟遗嘱。

```text
stats online=3 persistent=2 pending_messages=5 pending_bytes=2048 session_byte_rejections=1 total_byte_rejections=0 online_rejections=0 persistent_rejections=0 backlog_rejections=0 incoming_window_rejections=0 publish_acl_rejections=0 subscribe_acl_rejections=0 will_acl_rejections=0 retained_bytes=0 retained_byte_rejections=0 subscription_limit_rejections=0 queued_messages=2 awaiting_puback_or_pubrec=2 awaiting_pubcomp=1 incoming_qos2=0 retained_topics=0 retained_topic_rejections=0 tcp_rejections=0
```

启用 `[bridge]` 后，周期日志增加 `bridge_ready`。值 1 表示上游 MQTT 握手和配置要求的订阅、退订均已成功；连接中、等待重连或检测到断开时为 0。

`bridge_tcp_connections_total` 在每次成功建立上游 TCP 连接时加一，包括随后 TLS 或 MQTT 握手失败的连接。`bridge_ready_connections_total` 在每条连接首次具备转发条件时加一。两个累计值均在进程重启时归零。即使一次重连完全发生在两次采样之间，也能从后续快照看到计数增长。

同一行的 `bridge_last_recovery_ms` 表示最近一次已完成的桥接恢复耗时，单位为毫秒。从已就绪连接检测到断开起计，到下一次握手和所需订阅成功为止，计入期间的失败尝试和退避等待。使用单调时钟；进程启动后首次完成恢复前为 -1，再次断线时保留上一次完成值。

桥接每次尝试连接时重新解析上游地址。解析和 TCP 建连共用 10 秒，按解析顺序尝试，每个候选地址可使用剩余时间除以尚待尝试的地址数。连接立即失败会直接尝试下一个地址；首地址一直无响应时也会为备用地址留出时间。

上游 MQTT 握手共用 10 秒期限，包含建连确认、订阅以及恢复旧会话时配置的退订。超过期限会断线重试，日志标明当时的阶段 `CONNECT/CONNACK`、`SUBSCRIBE/SUBACK` 或 `UNSUBSCRIBE/UNSUBACK`。可运行 `python3 tests/bridge_handshake_timeout.py` 复测各阶段超时及恢复后的上行补发。

握手阶段，`bridge_connect_refusals` 统计上游通过 CONNACK 明确拒绝 CONNECT 的次数，日志记录 MQTT 返回原因。`bridge_suback_failures` 统计 SUBACK 拒绝订阅或授予的 QoS 与配置不符的握手次数，日志给出首个不匹配的云端主题过滤器。两个计数均在进程重启时归零。

可按两个累计计数排查上游超时。网关因上行 QoS 1 消息未按时收到确认而断开时，`bridge_puback_timeouts` 加一；因未按时收到心跳回应而断开时，`bridge_pingresp_timeouts` 加一。每次断开只记录实际触发的超时原因，计数在重连后保留，进程重启归零。

实时上行另有两个进程内累计计数，重启归零。

- `bridge_realtime_offline_drops` 统计匹配上行规则、因桥接未就绪而跳过的实时消息条数。
- `bridge_realtime_lagged_drops` 统计桥接读取实时队列时发现已被覆盖的消息条数。连接结束时尚未读取的消息及网络传输中的丢失不在此项统计范围内。

启用持久上行后，同一行还包含以下字段：

| 字段 | 如何解读 |
| --- | --- |
| `bridge_uplink_pending` | SQLite 中待确认的上行条数，包含正在等待 PUBACK 的一条。重启后反映恢复的积压。 |
| `bridge_uplink_limit` | 配置的队列条数上限。积压达到此值时队列已满。 |
| `bridge_uplink_pending_bytes` | 队列中本地主题和载荷的总字节数。 |
| `bridge_uplink_oldest_age_secs` | 队首消息自首次入队以来的秒数，包含等待确认、重试与停机时间。空队列为 0；升级前未记录入队时间的队首为 -1。依赖系统时钟，回拨导致的负时长按 0 显示。 |
| `bridge_uplink_limit_bytes` | 配置的字节上限，0 表示仅限制条数。 |
| `bridge_uplink_expired` | 本次进程因排队到期已清理的持久上行消息数。重启归零。 |
| `bridge_uplink_acknowledged` | 本次进程收到上游 PUBACK 并成功从持久队列删除的消息条数。重启归零。 |
| `bridge_uplink_full_rejections` | 本次进程因上行队满被拒绝的发布次数，包含跳过的上行遗嘱。重启归零。 |

`online` 是已建立 MQTT 会话的在线连接数，`persistent` 包含在线和离线的持久会话。两者可以重叠。`pending_messages` 和 `pending_bytes` 统计所有会话等待发送或确认的 QoS 1/2 下行消息。启用 `storage_db` 后，这两个值包含从磁盘恢复的积压。

下行积压按握手阶段分为三项，三项之和等于 `pending_messages`。

| 快照字段 | 当前会话状态 |
| --- | --- |
| `queued_messages` | 已入队，等待首次发送 PUBLISH |
| `awaiting_puback_or_pubrec` | 已进入 PUBLISH 发送阶段，等待 QoS 1 的 PUBACK 或 QoS 2 的 PUBREC |
| `awaiting_pubcomp` | 已处理 PUBREC，等待 QoS 2 的 PUBCOMP |

`incoming_qos2` 单独统计入站 QoS 2 等待 PUBREL 的标识数。启用持久化时，这四项均反映已恢复的会话状态，可用于区分离线积压和未完成的握手。

所有拒绝计数在进程启动时归零。队列配额触发时，普通发布按被拒的发布计一次，保留消息回放按被拒的订阅过滤器计，遗嘱按跳过的目标会话计。条数或发送队列已满时优先按原有逻辑处理，两个字节计数均不增加。同一次检查同时触及两种字节上限时，只增加 `session_byte_rejections`。快照只输出汇总数字。

| 拒绝计数 | 增加一次的条件 |
| --- | --- |
| `tcp_rejections` | TCP 处理名额已满，新 socket 被关闭 |
| `online_rejections` / `persistent_rejections` | CONNECT 命中在线连接或持久会话上限，MQTT 5 返回 `0x97`，MQTT 3.1.1 返回 `0x03` |
| `backlog_rejections` | 可靠下行入队或保留回放超过条数上限，或临时会话发送队列已满导致可靠投递被拒 |
| `incoming_window_rejections` | 入站 QoS 2 窗口已满，又收到一个新包标识 |
| `publish_acl_rejections` / `will_acl_rejections` | 普通发布或 CONNECT 中的遗嘱被 topic 发布策略拒绝 |
| `subscribe_acl_rejections` | 一个语法有效的订阅过滤器被策略拒绝，同一 SUBSCRIBE 可累计多次 |

账号认证失败和持久会话归属冲突不计入 topic ACL 统计。

### WebSocket 接入

已有 TCP 客户端可以继续连接原端口。为 WebSocket 客户端增加一个监听器：

```toml
[[additional_listeners]]
listen = "127.0.0.1:8083"
websocket = true
```

客户端连接 `ws://127.0.0.1:8083/mqtt` 并请求 `mqtt` 子协议。需要 WSS 时在该入口配置 `[additional_listeners.tls]` 的 `cert_file` 和 `key_file`。非回环地址要求 TLS。主监听器也可通过顶层 `websocket = true` 启用。每个入口使用一种传输方式，所有入口共享已有的账号、ACL、会话和路由。

WebSocket 使用二进制消息，可以拆分 MQTT 报文或合并多个报文。单个 WebSocket 消息上限为 `max_remaining_length + 5` 字节，解出的每个 MQTT 报文仍单独检查长度。Linux 本机可用 `cargo build --locked && python3 tests/websocket_transport.py` 验证 WS/WSS 和 TCP 双向收发（需要 Python websockets 15 和 OpenSSL）。

Linux 上可运行 `python3 tests/browser_wss.py` 复验 Chrome 原生 WebSocket。测试使用独立的临时浏览器配置，先检查未信任的 WSS 连接失败，再将测试 CA 导入临时 NSS 数据库，检查 `mqtt` 子协议和与 TCP 客户端的双向收发。需要 Google Chrome（本机验证版本 158）、OpenSSL 和 `certutil`。

### 配置 TLS 监听

主监听地址默认是明文 `127.0.0.1:1883`；命令行地址优先于 TOML 的 `listen`，两者均支持 IPv4 和带方括号的 IPv6。非回环地址要求配置 TLS。以下为 broker 配置示例，将示例地址改为服务器网卡上的 IP：

```toml
listen = "192.0.2.10:8883"

[tls]
cert_file = "./credentials/server-chain.pem"
key_file = "./credentials/server-key.pem"
```

若车内服务需要回环 TCP，远端客户端需要 TLS，可在同一份 TOML 中配置多个入口：

```toml
listen = "127.0.0.1:1883"

[[additional_listeners]]
listen = "192.0.2.10:8883"

[additional_listeners.tls]
cert_file = "./credentials/server-chain.pem"
key_file = "./credentials/server-key.pem"
```

每个额外入口独立配置地址和证书，非回环地址必须启用 TLS。命令行地址只覆盖主入口。所有入口共享账号、ACL、Client ID、订阅、消息和连接配额。任一入口无法绑定或加载证书时，整个进程启动失败。

证书链使用 PEM，服务端证书在前，随后是所需的中间证书。私钥使用与证书匹配的未加密 PEM，仅授予运行账号所需的读权限。客户端应信任签发 CA，并用证书 SAN 中的域名或 IP 连接。证书和密钥在启动时加载，轮换后重启服务。

```sh
VIAMQ_CONFIG=./broker.toml cargo run --locked
```

该监听器使用 TLS 1.2 或 1.3，支持服务端证书认证。MQTT 用户名和令牌在 TLS 内校验，沿用同一套发布和订阅 ACL。每次 TLS 握手占用一个 TCP 连接名额，握手超时为 10 秒。在需要双向 TLS 的入口下设置 `client_ca_file = "./credentials/client-ca.pem"`（位于 `[tls]` 或 `[additional_listeners.tls]`）。该文件可包含多个受信任的 PEM CA 证书。启用后，每个客户端必须在 TLS 握手中提供由受信 CA 签发的有效客户端证书。证书校验控制入口准入；启用 `auth.enabled` 时，MQTT 账号和令牌继续决定会话归属及 topic 权限。省略该字段可沿用单向 TLS。

构建后运行 `python3 tests/tls.py`，或用 `--ip` 指定本机非回环地址。双阶段部署探针连接 mTLS 入口时，两阶段均传入 `--client-cert device-chain.pem --client-key device.key`。测试使用临时证书和账号，覆盖 Paho QoS 1 收发、CA 和主机名校验、错误口令、越权订阅及明文拒绝。

### 保留消息跨重启恢复

在 broker 的 TOML 配置中增加下列字段即可启用 SQLite 存储。父目录须已存在并允许服务账号写入。建议使用私有数据目录和绝对路径。每个数据库由一个运行中的 ViaMQ 实例独占。

```toml
retained_db = "/var/lib/viamq/retained.sqlite"
```

服务在开始监听前加载已有保留值，数据库打不开、被占用或记录无效时启动失败。每次更新或清除保留值都先提交事务，再分发并返回 PUBACK 或 PUBREC。写入失败时发布连接断开，订阅者继续看到上一次提交的值。保留遗嘱写盘失败时记录错误，并向在线匹配者尝试实时分发。仅配置 retained_db 时，会话、离线队列和 QoS 握手状态仍在内存中。

磁盘提交由独立工作线程执行。网络事件循环可在事务提交期间处理其他空闲连接的 PING。构建后运行 `python3 tests/retained_db.py`，验证事务失败、独占访问，以及强制终止后的保留值恢复和清除。

### 持久会话跨重启恢复

需要同时保存保留值和持久会话时，在 broker 配置中使用：

```toml
storage_db = "./broker.sqlite"
```

`storage_db` 和 `retained_db` 二选一。可以将已有保留值数据库的配置键改成 `storage_db` 并沿用原路径。首次启动会新增会话表并保留原有数据。已升级的数据库需要继续使用 `storage_db`。

固定 Client ID 且 Clean Session=false 的客户端可恢复订阅、离线 QoS 1/2 消息、未确认的出站报文及入站 QoS 2 标识。发布涉及的保留值、持久订阅者队列和入站去重标识一起提交，再向客户端确认。Clean Session=true 成功接管后会删除旧会话。普通临时会话、在线连接及在线时登记的遗嘱仅驻留内存。MQTT 5 持久会话断开并进入延迟窗口后，待发遗嘱随会话过期信息落盘。

启动时按当前账号策略恢复。删除账号会清除其会话，收窄订阅权限会移除失效过滤器和越权的待投递消息。账号认证模式与已有会话不符，或持久会话数量超过新配额时，启动失败。会话修改、路由和 SQLite 事务在同一个工作线程串行执行。网络任务通过容量为 32 的队列提交请求；队列满时等待。慢盘仍会增加等待会话操作的客户端延迟。

构建后运行 `python3 tests/session_db.py`，覆盖强制终止后的两种 QoS 恢复、事务回滚、权限收窄和会话清除。

### SQLite WAL

从 v0.2.0 起，在 TOML 顶层显式启用 WAL。只接受小写 `"wal"`，且必须同时提供 `storage_db`。仅使用 `retained_db` 的配置不支持该选项。

```toml
storage_db = "./broker.sqlite"
storage_journal_mode = "wal"
stats_interval_secs = 30
```

缺省时沿用数据库现有日志模式。SQLite 会记住 WAL，移除配置不会切回回滚日志。启用时 ViaMQ 在建表前确认实际模式，遇到锁冲突或模式切换失败会中止启动。保留独占锁、`synchronous=EXTRA` 及事务提交后确认的行为。

在周期统计中查看 `storage_journal_mode=wal` 或 `storage_journal_mode=delete`。内存模式省略该字段。启动日志中的 `open SQLite storage` 表示打开或初始化数据库失败，`enable SQLite WAL` 表示切换日志模式失败。检查是否有其他进程占用库、目录能否创建日志文件及剩余空间。不要直接删除 `-wal` 文件。

### SQLite 写满与慢写验证

在 Linux/glibc 上，执行 `cargo build --locked` 后运行 `python3 tests/storage_pressure.py`（需要 C 编译器）。脚本在临时目录启动 debug broker，仅对其 SQLite 回滚日志的写调用注入故障。加上 `--wal` 后由 broker 配置启用 WAL，并对临时库的 WAL 文件注入故障。

- **空间不足**。日志写入返回 ENOSPC 后，SQLite 报告数据库或磁盘已满。QoS 1 保留发布没有收到 PUBACK，旧保留值仍可读取。强制结束并重启进程后，旧值和离线订阅均可恢复，队列中没有失败发布。第二次故障解除后在同一进程重试成功，离线订阅者收到一条消息。
- **慢写**。测试为一次 SQLite 日志写入注入至少 200 ms 延迟，并在收到独立连接的 PINGRESP、确认发布方尚无 PUBACK 后放行写入。提交成功后发布方才收到 PUBACK。2026-11-30 本机 debug 构建的空闲 PING 中位数为 0.19 ms，慢写期间五次往返分别为 0.21、0.52、0.13、0.12、0.40 ms。此前同步写盘与网络共用线程时，同类探测为 209–220 ms。这个测试验证独立连接的保活响应，持续负载下的发布与订阅延迟需另测。


### Linux 上的 QoS 1 持续负载基线

构建 release 产物后运行：

```sh
cargo build --release --locked
python3 tests/sustained_load.py --seconds 60 --rate 20 --pairs 1
python3 tests/sustained_load.py --seconds 60 --rate 20 --pairs 4
```

比较同步和错峰发布时，可指定固定的发送时隙：

```sh
python3 tests/sustained_load.py --seconds 20 --rate 20 --pairs 4 --arrival aligned
python3 tests/sustained_load.py --seconds 20 --rate 20 --pairs 4 --arrival staggered
```

添加 `--trace-storage` 可测量发布路由和订阅端确认两个步骤。在线首次投递在路由事务内记录下行发送状态，脚本也会检查此路径上单独标记已发送的调用次数为零。脚本为本次 broker 设置 `VIAMQ_TRACE_STORAGE=1`，汇总每一步的状态线程等待时间和 SQLite 写入时间，并检查每类样本数与投递数一致。等待时间包含提交给有界队列到工作线程开始执行的整段时间。计时默认关闭，开启后每次操作会向 stderr 写入阶段名和耗时（纳秒），适合短时诊断。

这两条命令均发送 400 条消息，每组 100 条。同步模式下四组每 200 ms 同时计划发布，错峰模式下相邻组的计划发送时间相差 50 ms。若上一条消息的收发跨过下一时隙，该组等到自己的下一个可用时隙再发，运行时间可能延长。`skipped_slots` 统计因此跳过的时隙，`max_send_late_ms` 表示实际发送相对所用时隙的最大延迟。固定时隙模式要求总消息数（秒数 × 总速率）可以被组数整除。

脚本在临时目录创建独立 SQLite 数据库，在随机回环端口启动 broker。每组使用独立 topic、一个发布者和一个在线持久订阅者。`--pairs` 默认为 1，最多 32 组（64 个在线连接）。各组并发运行，每组核对 64 字节消息的 topic、QoS、序号和完整载荷，并等待发布端的 PUBACK。结束时检查每组至少完成一次投递，并核对 SQLite 中待确认消息数为零。

`--rate` 表示所有组共用的目标发送上限，各组均分速率。例如指定 20 条/秒、4 组时，每组最多按 5 条/秒的节奏发送。输出包含实际总速率、投递数最少的一组完成的消息数，以及全部投递的延迟分位数。比较不同组数时依次运行两次测试，保持总目标速率和存储位置一致。

P50 和 P99 从客户端开始发送计时，到订阅端完整读到消息为止。峰值 RSS 取 broker 进程的 Linux `VmHWM`，写入量取负载期间该进程的 `/proc/<pid>/io` 中 `write_bytes` 增量。该值会受文件系统影响；复测目标盘时，可将 `TMPDIR` 指向该盘上的可写目录。每条消息的平均写入量为进程写入量增量除以通过校验的投递数。该测试使用明文回环，每组同时最多有一条发布等待确认。
