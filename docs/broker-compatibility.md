# 通用 MQTT broker 兼容矩阵

2026-12-07 在本机对三个独立 broker 执行相同的黑盒客户端用例，每组使用临时端口、空目录和新进程。ViaMQ 使用 release 构建并开启 experimental_mqtt5，两个参考版本分别为 Mosquitto 2.0.11 和 NanoMQ v0.19.5-2。表中“通过”表示该脚本的全部断言通过。脚本提前结束时，后续断言的结果未知。

## MQTT 3.1.1

| 协议范围与条款 | 实际检查及脚本 | ViaMQ | Mosquitto | NanoMQ |
|---|---|---|---|---|
| PUBLISH §3.3、QoS 0 §4.3.1 | qos0.py，独立连接、精确主题、二进制载荷 | 通过 | 通过 | 通过 |
| SUBSCRIBE / UNSUBSCRIBE §§3.8–3.11、主题 §4.7、保活 §3.1.2.10 | m1.py，通配符、退订、空闲超时、慢读者隔离 | 通过 | 通过 | 在 SUBACK 授予等级断言处停止 |
| CONNECT / CONNACK §§3.1–3.2、会话 §4.1、QoS 1 §§3.3–3.4、4.3.2、4.4 | qos1.py，降级投递、离线队列、重投、接管与清理 | 通过 | 通过 | 在 SUBACK 授予等级断言处停止 |
| QoS 2 §§3.5–3.7、4.3.3、4.4 | qos2.py，去重、恢复 PUBLISH / PUBREL、报文标识复用 | 通过 | 通过 | 恢复会话后等待重复 PUBLISH 超时 |
| RETAIN §3.3.1.3、Will §3.1.2、DISCONNECT §3.14 | retain_will.py，替换、清除、晚订阅回放、正常退出和异常关闭 | 通过 | 通过 | 首次订阅的授予等级未满足断言，遗嘱单项结果见下表 |

ViaMQ 另有固定报头方向和标志、Remaining Length、CONNECT 标志、批量 SUBSCRIBE 的 UTF-8 与 QoS 字段检查。这些属于本地解析器回归。离线订阅者队满时也存在明确策略差异：在各自队列上限设为一条的已记录场景，ViaMQ 在第二次发布时关闭发布方连接，Mosquitto 确认四条，订阅者恢复后只收到第一条。完整条款编号、配置和操作见[本机验收记录](m2-validation.md)与[MQTT 3.1.1 规范](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html)。

## MQTT 5.0

| 范围 | ViaMQ | Mosquitto 2.0.11 | NanoMQ v0.19.5-2 |
|---|---|---|---|
| 跨版本双向 QoS 0/1/2、订阅属性、Retain Handling（mixed_versions.py） | 通过 | 通过 | MQTT 5 客户端以重复 User Property 订阅时，在收到 SUBACK 前断开，后续投递待测 |
| 会话过期、延迟遗嘱、SQLite 重启恢复、消息有效期 | 有独立 mqtt5_sessions.py 回归 | 本轮未对照 | 本轮未对照 |
| Receive Maximum、报文大小、主题别名、订阅标识、请求与响应 | 有独立 mqtt5_sessions.py 和 mqtt5_request_response.py 用例 | 本轮未对照 | 本轮未对照 |
| 增强认证 AUTH §3.15 | 实验模式拒绝不支持的认证方法 | 本轮未对照 | 本轮未对照 |

本地监听默认使用 3.1.1，MQTT 5 需要显式开启。上游桥接采用 3.1.1，可靠上行使用 QoS 1，接入端使用 QoS 2 时，跨桥仍按 QoS 1 处理。共享订阅、WebSocket、TLS 和 ACL 有 ViaMQ 专项用例，三端并列验收仍待进行。协议属性与选项定义见 [MQTT 5.0 规范](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)。

## 上游选择与复测

车端需要双向桥接时，应优先复测下行订阅。已有 bridge_mosquitto.py 用例覆盖 Mosquitto 双向转发和持久会话。bridge_nanomq.py 记录此 NanoMQ 构建在请求 QoS 1 时返回 QoS 2，ViaMQ 拒绝进入就绪状态并保留积压，仅上行配置可恢复补发。本轮 NanoMQ 使用仅设置本地监听地址的配置，启动日志还提示 SQLite 配置读取失败。此记录对应上述二进制和配置，其他版本需单独运行。

在仓库根目录，安装 Python paho-mqtt 2.x，准备对应版本的可执行文件。NanoMQ 测试还需 Linux bubblewrap，并允许创建挂载命名空间。

```sh
cargo build --release --locked
python3 tests/broker_comparison.py viamq
python3 tests/broker_comparison.py mosquitto --binary /path/to/mosquitto
python3 tests/broker_comparison.py nanomq
```

每个命令运行六个套件并逐项输出，任何套件失败时最终返回非零。此次结果为 ViaMQ 6/6、Mosquitto 6/6、NanoMQ 1/6。这些计数只代表所选脚本。独立用例的结果另列如下。

## MQTT 3.1.1 独立分项实测

每项使用独立实例。遗嘱、离线与重投观察者均请求 QoS 2 订阅，发布方使用 QoS 1，避免请求 QoS 0/1 时的 SUBACK 差异阻断后续检查。测试使用普通 MQTT 客户端行为，分别读取发布方的 PUBACK 和订阅者实际收到的报文。

| 场景 | ViaMQ release | Mosquitto 2.0.11 | NanoMQ v0.19.5-2 |
|---|---|---|---|
| 同一过滤器依次请求 QoS 0、1、2 | 授予 0、1、2 | 授予 0、1、2 | 三次均授予 2 |
| 正常断开与异常断开的遗嘱 | 仅收到异常断开的遗嘱 | 同 ViaMQ | 同 ViaMQ |
| 持久订阅离线后发送一条 QoS 1 | 发布方获确认，恢复原会话后收到原载荷 | 同 ViaMQ | 发布方获确认，重连 Session Present=1，4 秒内未收到载荷 |
| 在线收到一条但暂缓 PUBACK，离线后再发布一条 | 恢复时先收到带 DUP 的原报文，标识相同，再收到离线消息 | 同 ViaMQ | 重连 Session Present=1，4 秒内未收到第一条重投 |
| 离线订阅者队列压力 | 发布方收到编号 1 的 PUBACK，发送 2 时断连，订阅者恢复后收到 1 | 发布方收到 1 至 4 的 PUBACK，订阅者恢复后仅收到 1 | 发布方收到四条 PUBACK，恢复阶段连接异常中止，无法确认完整投递结果。常规回归跳过该不稳定场景 |
| 同一端口重启后恢复在途与离线消息 | 会话恢复，原标识和 DUP 正确，再收到离线消息 | 同 ViaMQ | 重启后成功连接，Session Present=0，未恢复旧会话 |

**队列配置。** ViaMQ 设置 `max_session_pending_messages=1`，Mosquitto 设置 `max_queued_messages 1` 和 `max_inflight_messages 1`。断连后停止继续发布。恢复订阅后对读到的消息逐条确认，以 1 秒无新消息为观察窗口。NanoMQ 的队列参数与前两者计数口径不同，因此仅报告客户端观察结果。[NanoMQ 队列参数说明](https://nanomq.io/docs/en/latest/config-description/mqtt.html)

**重启条件。** 使用原 Client ID、Clean Session=false 和同一状态目录。ViaMQ 启用 SQLite，Mosquitto 启用持久化、关闭定时保存并通过正常进程退出保存。NanoMQ 在重启前后绑定同一可写目录，本机构建仍记录 SQLite 配置读取错误，因此其结果只代表该构建及配置。此次覆盖进程重启，整机掉电需在目标盘另测。

在仓库根目录复跑独立用例：

```sh
cargo build --release --locked
python3 tests/broker_comparison.py viamq --focused
python3 tests/broker_comparison.py mosquitto --binary /path/to/mosquitto --focused
python3 tests/broker_comparison.py nanomq --focused
```

ViaMQ 和 Mosquitto 均通过六个分项（含各自已记录的队满策略）。NanoMQ 最终常规复跑为一项通过、四项未满足断言、一项跳过；退出码为 1。原六个组合套件仍可用不带 `--focused` 的命令运行。
