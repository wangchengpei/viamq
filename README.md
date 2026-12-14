<h1 align="center">ViaMQ</h1>

<p align="center"><strong>A lightweight MQTT broker in Rust for vehicles and edge devices</strong></p>

<p align="center"><strong>English</strong> · <a href="README.zh-CN.md">简体中文</a></p>

<p align="center">
  <a href="https://github.com/wangchengpei/viamq/actions/workflows/prerelease.yml"><img alt="Linux CI" src="https://github.com/wangchengpei/viamq/actions/workflows/prerelease.yml/badge.svg?branch=main"></a>
  <a href="Cargo.toml"><img alt="Rust 2021" src="https://img.shields.io/badge/Rust-2021-334155?logo=rust&logoColor=white"></a>
  <a href="docs/broker-compatibility.md"><img alt="MQTT 3.1.1" src="https://img.shields.io/badge/MQTT-3.1.1-674EA7?logo=mqtt&logoColor=white"></a>
  <a href="docs/broker-reference.md#持久会话跨重启恢复"><img alt="SQLite persistence" src="https://img.shields.io/badge/Storage-SQLite-087E96?logo=sqlite&logoColor=white"></a>
  <a href="LICENSE"><img alt="Apache License 2.0" src="https://img.shields.io/badge/License-Apache--2.0-147D64"></a>
</p>

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="#bridge-to-the-cloud">Cloud bridge</a> ·
  <a href="#enable-sqlite-wal">SQLite WAL</a> ·
  <a href="#features-and-documentation">Documentation</a> ·
  <a href="CHANGELOG.md">Changelog</a>
</p>

ViaMQ lets services on the same device exchange MQTT messages and share a single connection to an upstream broker. Local messaging continues when the cloud connection drops. With the persistent uplink queue enabled, ViaMQ forwards queued messages when the connection returns.

```mermaid
flowchart LR
    A["Vehicle service"] <--> V("ViaMQ")
    B["Device monitor"] <--> V
    V <-->|One MQTT connection| C["Cloud broker"]
    V <-->|Sessions and uplink queue| D[("SQLite")]
    style V fill:#0f766e,stroke:#115e59,color:#fff
```

## Quick start

Install the Mosquitto command-line clients, then open three terminals. You'll start the broker, subscribe to status updates from any vehicle, and publish a message from a vehicle named `demo`.

### 1. Start ViaMQ

On Linux, run `uname -m` to check your architecture. Download the matching `x86_64` or `aarch64` archive and `SHA256SUMS` from the [v0.2.0 prerelease](https://github.com/wangchengpei/viamq/releases/tag/v0.2.0) into the same directory. Run these commands there and leave the broker running.

```sh
name="viamq-v0.2.0-linux-$(uname -m)"
awk -v file="$name.tar.gz" '$2 == file' SHA256SUMS | sha256sum -c - &&
tar -xzf "$name.tar.gz" &&
cd "$name" &&
./viamq --config ./broker.toml
```

To build from source instead, install the Rust toolchain and run this command from the repository root.

```sh
cargo run --release --locked -- --config ./broker.toml
```

The [sample configuration](broker.toml) allows anonymous connections, listens only on `127.0.0.1:1883`, and creates `broker.sqlite` in the working directory.

If port 1883 is busy, append `127.0.0.1:1884` to the broker command and `-p 1884` to both client commands below.

### 2. Subscribe to status updates

In the second terminal, subscribe to all vehicle IDs. The `+` wildcard matches one topic level.

```sh
mosquitto_sub -h 127.0.0.1 -t 'vehicle/+/status' -q 1 -v
```

### 3. Publish a message

In the third terminal, announce that `demo` is online.

```sh
mosquitto_pub -h 127.0.0.1 -t vehicle/demo/status -q 1 -m online
```

The subscriber should print the topic and payload.

```text
vehicle/demo/status online
```

## Bridge to the cloud

Enable `[bridge]` in [broker.toml](broker.toml). Set the upstream address, a unique `client_id` for this device, and the connection credentials. This route forwards local messages from `navigation/status` to `fleet/001/navigation/status` on the cloud broker.

```toml
[[bridge.local_to_remote]]
local_topic = "navigation/status"
remote_topic = "fleet/001/navigation/status"
```

To queue messages during outages, keep the top-level `storage_db` setting and add `local_to_remote_queue_max_messages = 256` under `[bridge]`, before the first route. This limit includes messages in flight. The default value of `0` enables live forwarding only. Relative paths resolve from the broker's working directory.

> [!NOTE]
> The persistent uplink uses QoS 1. A reconnect can cause duplicate deliveries. Consumers can deduplicate messages using an application-level message ID. See the [persistent uplink guide](docs/broker-reference.md#持久-qos-1-上行).

## Enable SQLite WAL

If your workload frequently writes offline messages or queues upstream traffic, benchmark SQLite write-ahead logging (WAL) on your target disk. For an existing database, [stop the broker and make a cold backup](docs/linux-deployment.md#停机升级与回退) before uncommenting this top-level setting in `broker.toml`.

```toml
storage_journal_mode = "wal"
```

After startup, look for `storage_journal_mode=wal` in the periodic statistics. Omitting the setting preserves the database's current journal mode. Removing it from the configuration leaves WAL enabled on a database that already uses it. See the [configuration reference](docs/broker-reference.md#sqlite-wal) and [benchmark results](docs/v0.2.0.md).

In three runs on our NVMe test device, ViaMQ sent all 7,200 messages within 180 seconds per run with WAL enabled and `retry_max_secs = 3` under `[bridge]`. Publisher-side p99 PUBACK latency ranged from 9.192 to 9.485 ms. The default retry cap is 60 seconds. A shorter cap increases connection attempts during outages, so check upstream capacity before deploying it across a fleet.

## Features and documentation

The linked guides and changelog are currently in Simplified Chinese.

| Use case | Capabilities | Guide |
| --- | --- | --- |
| Connect clients | MQTT 3.1.1, QoS 0/1/2, wildcards, shared subscriptions, retained messages, and Last Will. Experimental MQTT 5 support is off by default. | [Compatibility matrix](docs/broker-compatibility.md) |
| Restore sessions | With a stable client ID and a persistent session, SQLite preserves subscriptions, offline messages, and in-flight delivery state across restarts. | [Session recovery](docs/broker-reference.md#持久会话跨重启恢复) |
| Control access | Local TCP, TLS, WebSocket, account authentication, and topic-level authorization. | [Protocol and configuration](docs/broker-reference.md) |
| Deploy and maintain | Linux builds, configuration, upgrades, rollback from cold backups, and restart checks. | [Deployment guide](docs/linux-deployment.md) |
| Evaluate outage recovery | Measure backlog, reconnection time, and disk writes while clients continue publishing. | [Load tests](docs/bridge-load-baseline.md) |

[Design](docs/design.md) · [Roadmap](docs/development-plan.md) · [M2 validation](docs/m2-validation.md)

## License

ViaMQ is licensed under the [Apache License 2.0](LICENSE).
