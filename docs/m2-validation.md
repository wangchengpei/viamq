# M2 本机验收记录

2026-11-27 在 x86_64 开发机运行。系统为 Linux 6.8.0-149-generic，Rust 为 1.96.0，目标为 `x86_64-unknown-linux-gnu`。使用 Python 3.12.11、Paho MQTT 2.1.0、mosquitto_pub/sub 和 libmosquitto 2.0.22。

## 协议对照

ViaMQ 使用 `cargo build --locked --release` 构建，关闭账号认证。Mosquitto 2.0.11 使用默认配置及本地匿名监听。两个实例均从空状态启动，分别在两个回环端口运行同一组 MQTT 3.1.1 脚本。

| 用例 | 客户端可观察行为 | ViaMQ | Mosquitto |
|---|---|---|---|
| qos0.py | 独立客户端按精确 topic 收发二进制载荷 | 通过 | 通过 |
| m1.py | 通配符路由、退订、保活超时、慢读者存在时其他客户端仍可通信 | 通过 | 通过 |
| qos1.py | QoS 1 发布向 QoS 0 订阅降级、离线排队、断线重投、同 ID 接管与清理 | 通过 | 通过 |
| qos2.py | 同一会话重复 PUBLISH 只交付一次、恢复 PUBLISH/PUBREL、标识复用 | 通过 | 通过 |
| retain_will.py | 保留消息替换与清除、通配符重复订阅时按新 QoS 回放、正常断开、异常断开和同 ID 接管的遗嘱行为 | 通过 | 通过 |

这些断言在两端得到一致结果。复跑时，在两个终端分别启动 `target/release/viamq 127.0.0.1:18883` 和 `mosquitto -p 18884`，在仓库根目录执行：

```sh
set -e
for port in 18883 18884; do
    for suite in qos0 m1 qos1 qos2 retain_will; do
        python3 "tests/$suite.py" --port "$port"
    done
done
```

2026-11-30 在本机重新构建 ViaMQ release，与 Mosquitto 2.0.11 分别从空状态重跑上表五组脚本，全部通过。扩展用例覆盖两个交互行为：

- 同一客户端对同一通配符过滤器按 QoS 1 → 0 → 1 重复订阅。每次替换后收到一条带 RETAIN 的快照，后续实时发布按新 QoS 投递，RETAIN 为零。
- 新连接使用相同 Client ID 接管设置了保留遗嘱的旧连接。旁路订阅者先收到旧连接遗嘱，再收到新连接的普通发布；新订阅者仍能读到带 RETAIN 的遗嘱快照。

## ViaMQ 策略与资源

`cargo test --locked` 的 6 项单测通过。构建 debug 二进制后，`python3 tests/acl.py` 和 `python3 tests/quotas.py` 均通过。这两个脚本各自启动 ViaMQ，验证项目自定义的账号策略和资源上限。Mosquitto 的默认策略未参加这两项对照。

另用独立的 release 进程运行一次 `tests/quotas.py` 中的 `check(address)`。从该进程的 `/proc/<pid>/status` 读取，启动后 VmRSS 为 **2416 KiB**，测试结束时 VmHWM 为 **3184 KiB**。测试先占满 64 个在线连接和 16 个未完成的握手，再依次建立并保留 128 个持久会话。消息积压和保留表均未填满，因此该数字仅用于复测这一场景。

## 目标机验收待办

仓库尚未指定目标车机型号、Linux ABI 或内存预算。目标机上需记录系统和工具链版本，构建 release、复跑协议与策略用例，并在实际载荷、订阅数和离线积压下测量峰值内存。车机结果与本机数据分开记录。

## 离线订阅者队满时的 QoS 1 行为

本机回环、单个持久订阅者完成订阅后正常离线，发布者在一个连接上依次发送编号 1 至 4 的 QoS 1 消息，每次等待确认再发下一条。对照结果如下。

| Broker 与配置 | 发布方观察 | 订阅者恢复会话后收到 |
|---|---|---|
| Mosquitto 2.0.11，`max_queued_messages=1`、`max_inflight_messages=1` | 4 条均收到 PUBACK | 编号 1 |
| ViaMQ，`max_session_pending_messages=1` | 编号 1 收到 PUBACK，编号 2 时连接关闭，后两条未发送 | 编号 1 |

ViaMQ 的条数限制合计排队和已发送待确认的消息。两端的配置口径不同，此用例比较离线队满后的确认和投递结果。本次仅覆盖单个离线订阅者。运行 `python3 tests/quotas.py` 可复测 ViaMQ 的入站窗口、下行积压、保留消息回放及调低配额后的恢复。

## MQTT 3.1.1 规范条款回归

| 范围 | 条款 | 验证方法 |
| --- | --- | --- |
| 客户端入站控制报文方向及固定报头标志 | §2.2 表 2.1、表 2.2，MQTT-2.2.2-1/2 | Rust 单测枚举首字节全部 256 种取值；同一输入缓冲中的后续报文独立校验 |
| PUBLISH 的 QoS 与 DUP 组合 | §3.3.1，MQTT-3.3.1-2/4 | 同一枚举覆盖 QoS 0/1/2、保留位和合法重投组合 |
| 入站 PUBACK、PUBREC、PUBREL、PUBCOMP 的 Remaining Length | §3.4.1 至 §3.7.1 | 逐类验证长度为 2 的确认报文可解码；头部分段到达时，长度错误在读取报文体之前返回 |
| 入站 PINGREQ、DISCONNECT 的 Remaining Length | §3.12.1、§3.14.1 | 验证零长度报文可解码，额外长度在会话处理前被拒绝 |
| CONNECT 标志与载荷边界 | §3.1.2、§3.1.3 | 校验保留位、口令与用户名标志的依赖、用户名中的 NUL 和尾随字节；显式空凭据保留其存在状态 |
| SUBSCRIBE 批量过滤器和请求 QoS | §3.8.3、§4.7 | 在同一报文第二项枚举全部 256 个 QoS 字节；检查多字节主题、空过滤器、NUL 和通配符层级。任一项语法错误均在会话处理前拒绝整包。合法过滤器的 ACL 和配额拒绝继续逐项返回 SUBACK 失败码 |
| CONNECT 协议版本拒绝 | MQTT-3.1.2-2 | `tests/quotas.py` 使用与在线持久会话相同的 Client ID，发送协议级别 5 和 6 的首次 CONNECT，验证返回 CONNACK 0x01、Session Present 为 0 且连接关闭；原连接仍能 PING，随后可恢复原会话 |

可变长度报文的内容和协议状态转换继续逐项验收。[OASIS MQTT 3.1.1 规范](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html)


## MQTT 3.1.1 与 5.0 双向收发基线

在本机启动独立 broker 后运行 `python3 tests/mixed_versions.py --port <端口>`。脚本通过 Paho 建立两个指定版本的连接，每个方向先等待订阅确认，再分别发布 QoS 0 和 QoS 1 消息，核对接收端的 topic、二进制载荷和实际 QoS。

| 目标 | 本机结果 |
| --- | --- |
| Mosquitto 2.0.11 | 两个方向的四次投递全部通过 |
| ViaMQ | 开启 `experimental_mqtt5` 后，两个方向的四次投递全部通过 |

## MQTT 5 会话恢复与过期

运行 `python3 tests/mqtt5_sessions.py` 会启动启用 SQLite 的独立实例。脚本让 5.0 订阅者离线，由 3.1.1 客户端发布 QoS 1 消息，再重启 broker，检查 Session Present 和实际重放的载荷。另覆盖 DISCONNECT 修改过期间隔、停机期间到期、在线运行期间回收持久会话配额、Clean Start 替换及恢复后将间隔改为零。

已记录断开时间的会话按绝对截止时间恢复，依赖系统时钟。进程在连接在线时突然退出，SQLite 没有断开时间，此时从首次重启恢复时开始计算过期间隔。运行期间到期会话由状态线程定时回收。

## MQTT 5 即时遗嘱

在开启 `experimental_mqtt5` 的实例上运行 `python3 tests/retain_will.py --mqtt5 --port <端口>`。MQTT 5 客户端设置遗嘱，MQTT 3.1.1 客户端观察实时消息及晚订阅时的保留值。覆盖正常退出取消、异常断线触发、同 ID 接管，以及 DISCONNECT 原因码 0x04 主动触发。省略 `--mqtt5` 可回归 3.1.1。

运行 `python3 tests/mqtt5_sessions.py` 检查延迟遗嘱。覆盖空闲时到期投递、会话提前过期、恢复原会话取消通知和 Clean Start 提前发布旧遗嘱。

启用 `storage_db` 时，同一脚本还验证重启后继续计时、恢复会话取消已落盘的遗嘱、停机期间到期的遗嘱恢复为保留消息，以及清除保留值后再次重启不会重复发布。此处测试使用本机进程重启。

## MQTT 5 请求与响应的客户端互通

构建调试版后，运行 `python3 tests/mqtt5_request_response.py`。脚本需要 Paho MQTT 2.x 和 `mosquitto_rr`，在本机临时端口启动启用 MQTT 5 的 ViaMQ。

本机使用 mosquitto_rr 2.0.22 和 Paho MQTT 2.1.0 验证通过。两个 mosquitto_rr 进程分别在自己的回复主题等待，两笔 QoS 1 请求同时处于待回复状态。Paho 收到请求后检查回复主题、关联数据、内容类型和载荷，再按接收顺序的倒序回复。两个调用方均收到了各自的 JSON 响应和对应的关联数据。

## 多个本地服务共用上游连接及断网补发

运行 `cargo build --locked` 后执行 `python3 tests/bridge.py`。本机测试使用两个 ViaMQ 实例，通过 TLS 桥接模拟云端和车端。两个模拟服务保持各自的本地连接，云端观察客户端接入前，云端的在线连接数在首次连接和恢复后均为 1。

停止云端实例后，本地服务仍能互发消息。两个服务交替上报三条 QoS 1 遥测，车端均返回 PUBACK，持久上行队列积压为 3。重启云端后，持久订阅者依次收到这三条遥测和一条新遥测，车端积压归零；云端下行命令也恢复投递。此场景覆盖上游进程停止和重启，实车网络切换与整机掉电需单独验收。
