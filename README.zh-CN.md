<h1 align="center">ViaMQ</h1>

<p align="center"><strong>面向车端和边缘设备的轻量级 Rust MQTT Broker</strong></p>

<p align="center"><a href="README.md">English</a> · <strong>简体中文</strong></p>

<p align="center">
  <a href="https://github.com/wangchengpei/viamq/actions/workflows/prerelease.yml"><img alt="Linux CI" src="https://github.com/wangchengpei/viamq/actions/workflows/prerelease.yml/badge.svg?branch=main"></a>
  <a href="Cargo.toml"><img alt="Rust 2021" src="https://img.shields.io/badge/Rust-2021-334155?logo=rust&logoColor=white"></a>
  <a href="docs/broker-compatibility.md"><img alt="MQTT 3.1.1" src="https://img.shields.io/badge/MQTT-3.1.1-674EA7?logo=mqtt&logoColor=white"></a>
  <a href="docs/broker-reference.md#持久会话跨重启恢复"><img alt="SQLite 持久化" src="https://img.shields.io/badge/Storage-SQLite-087E96?logo=sqlite&logoColor=white"></a>
  <a href="LICENSE"><img alt="Apache License 2.0" src="https://img.shields.io/badge/License-Apache--2.0-147D64"></a>
</p>

<p align="center">
  <a href="#快速开始">快速开始</a> ·
  <a href="#连接云端">连接云端</a> ·
  <a href="docs/linux-deployment.md">部署指南</a> ·
  <a href="docs/broker-reference.md">配置参考</a> ·
  <a href="CHANGELOG.md">版本记录</a>
</p>

ViaMQ 让同一台设备上的多个服务通过 MQTT 交换消息，并共用一条上游连接。即使云端断开，本地服务仍可互相通信。启用持久上行队列后，ViaMQ 会在重连时补发积压的消息。

```mermaid
flowchart LR
    A["车端服务"] <--> V("ViaMQ")
    B["设备监控"] <--> V
    V <-->|单条 MQTT 连接| C["云端 Broker"]
    V <-->|会话与上行队列| D[("SQLite")]
    style V fill:#0f766e,stroke:#115e59,color:#fff
```

## 快速开始

准备好 Mosquitto 命令行客户端。以下示例使用三个终端，演示如何订阅所有车辆的状态并发布一条上线消息。

**1. 启动 ViaMQ**　在 Linux 上运行 `uname -m` 确认架构。从 [v0.2.0 预发布页面](https://github.com/wangchengpei/viamq/releases/tag/v0.2.0) 下载对应的 `x86_64` 或 `aarch64` 压缩包及 `SHA256SUMS` 到同一目录，执行以下命令并保持进程在线。

```sh
name="viamq-v0.2.0-linux-$(uname -m)"
awk -v file="$name.tar.gz" '$2 == file' SHA256SUMS | sha256sum -c - &&
tar -xzf "$name.tar.gz" &&
cd "$name" &&
./viamq --config ./broker.toml
```

也可以安装 Rust 工具链后，从仓库根目录编译运行。

```sh
cargo run --release --locked -- --config ./broker.toml
```

[示例配置](broker.toml) 允许匿名连接，仅监听本机 `127.0.0.1:1883`，并在当前目录创建 `broker.sqlite`。

如果 1883 已被占用，在启动命令末尾加上 `127.0.0.1:1884`，并在下面两条客户端命令末尾都加上 `-p 1884`。

**2. 订阅状态**　在第二个终端运行。`+` 匹配一个主题层级，这里代表车辆 ID。

```sh
mosquitto_sub -h 127.0.0.1 -t 'vehicle/+/status' -q 1 -v
```

**3. 发布消息**　在第三个终端发送车辆 `demo` 的状态。

```sh
mosquitto_pub -h 127.0.0.1 -t vehicle/demo/status -q 1 -m online
```

订阅端应显示以下内容。

```text
vehicle/demo/status online
```

## 连接云端

在 [broker.toml](broker.toml) 中启用 `[bridge]`，填写上游地址、设备专属的 `client_id` 和连接凭据。下例将本地服务的 `navigation/status` 转发到云端的 `fleet/001/navigation/status`。

```toml
[[bridge.local_to_remote]]
local_topic = "navigation/status"
remote_topic = "fleet/001/navigation/status"
```

需要断网补发时，保留顶层的 `storage_db`，并在 `[bridge]` 下、第一条路由之前设置 `local_to_remote_queue_max_messages = 256`。这个上限包含在途消息，默认值 `0` 表示实时转发。相对路径以进程启动时的工作目录为准。

> [!NOTE]
> 可靠上行使用 QoS 1。重连时可能重复投递，消费端可按业务消息 ID 去重。详见[持久上行配置](docs/broker-reference.md#持久-qos-1-上行)。

## 启用 SQLite WAL

需要持续写入离线消息或桥接队列时，可先在目标磁盘上对照测试。已有数据库请先[停机冷备](docs/linux-deployment.md#停机升级与回退)，再取消 `broker.toml` 顶层这一行的注释。

```toml
storage_journal_mode = "wal"
```

启动后从周期统计确认 `storage_journal_mode=wal`。不配置时沿用数据库当前模式。已有 WAL 库在移除该配置后仍使用 WAL。详见[配置说明](docs/broker-reference.md#sqlite-wal)和[设备复测记录](docs/v0.2.0.md)。

在 NVMe 测试设备上，配置 WAL 并在 `[bridge]` 下设置 `retry_max_secs = 3` 后，三轮均在 180 秒内发出 7,200 条消息，发布端 PUBACK P99 为 9.192–9.485 ms。默认重试上限仍为 60 秒。缩短等待会增加离线期间的连接尝试，部署前请评估上游容量。

## 功能与文档

| 使用场景 | 支持范围 | 参考 |
| --- | --- | --- |
| 接入客户端 | MQTT 3.1.1、QoS 0/1/2、通配符、共享订阅、保留消息和遗嘱。实验性 MQTT 5 默认关闭。 | [协议兼容矩阵](docs/broker-compatibility.md) |
| 恢复会话 | 固定 Client ID 配合持久会话，使用 SQLite 跨重启恢复订阅、离线消息和未完成的握手。 | [会话恢复](docs/broker-reference.md#持久会话跨重启恢复) |
| 控制访问 | 本机 TCP、TLS、WebSocket、账号认证及按主题授权。 | [协议与配置](docs/broker-reference.md) |
| 部署与维护 | Linux 构建、配置、升级、冷备回退和重启验收。 | [部署指南](docs/linux-deployment.md) |
| 评估断网恢复 | 对照持续发布时的积压、重连耗时和磁盘写入量。 | [压测记录](docs/bridge-load-baseline.md) |

[方案设计](docs/design.md) · [开发计划](docs/development-plan.md) · [M2 验收记录](docs/m2-validation.md)

## 许可证

ViaMQ 采用 [Apache License 2.0](LICENSE)。
