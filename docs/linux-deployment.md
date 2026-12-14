# ViaMQ 在 Linux 上的部署与升级

以下流程在 Linux 上直接运行可执行文件。首次安装在目标机上原生构建，也可以在与目标机 CPU 架构、系统库版本兼容的构建机上生成二进制再复制过去。

## 构建与验收

构建机需要 Rust、Cargo、C 编译器和链接器。仓库已锁定 Rust 依赖，SQLite 随依赖一起编译。首次下载依赖需要访问 Cargo registry 或已配置的镜像。在源码根目录运行：

```sh
rustc -vV
cargo test --locked
cargo build --release --locked
file target/release/viamq
sha256sum target/release/viamq
```

保存源码版本、目标架构、工具链版本和二进制摘要，复制后在目标机核对摘要。下面的升级演练接受两个二进制路径，使用临时数据库、匿名回环监听与随机端口，要求 Python 3。两个二进制都需要支持 `storage_db`。

```sh
python3 tests/upgrade.py /path/to/installed/viamq target/release/viamq
python3 tests/upgrade.py /path/to/installed/viamq target/release/viamq --configured-wal
```

第二条命令要求候选程序支持 v0.2.0 的 WAL 配置。脚本分别验证升级后的保留值、离线 QoS 1、原配置重启和冷备恢复，还会核对数据库完整性。`--upgrade-to-wal` 可单独用于对照停机后由脚本预先切换 WAL 的路径。

## 启用 WAL

1. 按[停机升级与回退](#停机升级与回退)备份整个数据库目录、原配置与原程序。使用本地磁盘，预留日志空间。
2. 在新配置的 `storage_db` 旁加入 `storage_journal_mode = "wal"`，保留原数据库路径。设置 `stats_interval_secs = 30` 并从原工作目录启动。
3. 检查首个周期统计中的 `storage_journal_mode=wal`，复测持久订阅和离线投递。切换失败时先停机排查锁冲突和目录权限。
4. 移除配置只会停止显式请求 WAL。需要恢复升级前模式和数据时，按冷备流程恢复整套文件。不要把包含新配置项的文件传给 v0.1.0。

## 启动可执行文件

在仓库根目录编辑 [broker.toml](../broker.toml)，运行以下命令。

```sh
./target/release/viamq --config ./broker.toml
```

在目标机上也可以将可执行文件和配置复制到同一目录，在该目录执行 `./viamq --config ./broker.toml`。从固定工作目录启动，确保运行账号可以写入 SQLite 文件并读取证书。迁移已有实例时，将 `storage_db` 指向原数据库，保留原有认证策略。需要本地认证时，在同一份 `broker.toml` 中设置 `[auth]` 的 `enabled = true` 并配置账号和 ACL，然后执行 `./viamq --config ./broker.toml`。

日志输出到终端。按 Ctrl+C 停止前台实例；修改桥接配置后重新运行启动命令。后续探针中的 `edge_pid` 为本次运行的 ViaMQ 进程 PID。

## 单车试点的云端连接数

在 Compass、OTA 切换前后，在发起上游连接的 Linux 网络命名空间内运行以下探针。将示例地址和端口替换为实际云端 MQTT 入口。如果域名解析到多个 IP，请列出所有实际目的地址，以便统计落到不同地址的连接。多个网络命名空间需分别采样并汇总。

```sh
# 业务正常收发时记录直连基线
python3 tests/upstream_connections.py 8883 192.0.2.10 192.0.2.11 >> before.jsonl
# 两个服务均已切到本地 ViaMQ，并确认桥接握手和业务收发后
python3 tests/upstream_connections.py 8883 192.0.2.10 192.0.2.11 --expect 1 >> after.jsonl
```

每次采样输出一行 JSON，含 UTC 时间、目的地址、端口和 TCP ESTABLISHED 条数；数量与预期不符时退出码为 1。统计包含该命名空间中访问相同端点的其他进程。若有其他业务共用端点，先核对其连接数再设预期。采样期间在云端按该车身份核对 MQTT 会话，并通过 Compass 心跳和 OTA 的测试请求确认实际收发。断网时 TCP 可能暂时保持 ESTABLISHED，记录恢复后统计行的 `bridge_last_recovery_ms`，再记录 Compass 首次心跳或 OTA 首次业务回执的时间。前者从桥接检测到断开起算，物理断网到检测之间的时间和应用恢复收发的时间需另外核对。

若要确认连接由哪个进程持有，可加 `--pid`。下例在车机回环部署中检查三个条件：ViaMQ 持有一条云端连接，Compass 和 OTA 的 MQTT 客户端进程各自持有本地连接，两者到云端的直连数均为零。将业务 PID 设为实际持有 MQTT 连接的进程，按部署填写本地连接数；服务有多个工作进程时逐个采样。

```sh
edge_pid=12345  # 替换为实际 ViaMQ PID
python3 tests/upstream_connections.py 8883 192.0.2.10 192.0.2.11 --pid "$edge_pid" --expect 1 || exit 1
for client_pid in "$compass_pid" "$ota_pid"; do
    python3 tests/upstream_connections.py 1883 127.0.0.1 --pid "$client_pid" --expect 1 || exit 1
    python3 tests/upstream_connections.py 8883 192.0.2.10 192.0.2.11 --pid "$client_pid" --expect 0 || exit 1
done
```

探针读取目标 PID 的网络命名空间和文件描述符，需要有权读取该进程的 `/proc` 信息。PID 模式的 JSON 记录包含 `pid`。短暂重连可能跨过采样时刻，待业务恢复后再次采样；若服务已经重启，先更新 PID。

断网演练前可启动连续采样。以下命令立即记录第一条样本，之后每秒采一次，共记录 120 条。每条记录立即写入文件，`elapsed_ms` 使用单调时钟，便于对照断网与恢复期间观测到的连接数变化。

```sh
python3 tests/upstream_connections.py 8883 192.0.2.10 192.0.2.11 \
    --pid "$edge_pid" --samples 120 --interval 1 >> recovery.jsonl
```

将演练起止时 ViaMQ 统计里的 `bridge_tcp_connections_total` 和 `bridge_ready_connections_total` 一并保存。例如，同一进程中前者增加 3、后者增加 1，说明期间有 3 次 TCP 建连成功、1 次桥接就绪。结合握手拒绝计数和日志确认其余连接的状态。

检查 Compass 或 OTA 在整个演练期间是否曾直连云端时，换用相应业务 PID 并加 `--expect 0`。只要一次采样不符，探针会在采满后返回 1，即使最后一次已恢复正常。采样间隔内建立又关闭的连接可能漏记。

## 目标机重启验收

在使用示例回环监听和 `storage_db` 的独立测试机上执行。测试客户端依赖 Python 3 和 paho-mqtt 2.x。为测试账号 `probe` 授予 `viamq-check/+` 的发布和订阅权限，将其令牌存放在仅操作账号可读的文件。每次演练使用独立的 Client ID 和 topic。

在仓库根目录执行以下命令。将记录目录保存在重启后仍可访问的位置。

```sh
set -eu
record=$(mktemp -d "$HOME/viamq-check.XXXXXXXX")
echo "$record"
cat /proc/sys/kernel/random/boot_id > "$record/boot"
cat /proc/sys/kernel/random/uuid > "$record/run"
python3 tests/deployment_probe.py seed "$(cat "$record/run")" --username probe --token-file /path/to/probe.token
```

看到 seed 通过后，按测试机的维护流程重启主机。重启后在原工作目录用同一份配置启动 ViaMQ，再运行 verify。

```sh
set -eu
record=/path/to/viamq-check.XXXXXXXX
test "$(cat /proc/sys/kernel/random/boot_id)" != "$(cat "$record/boot")"
python3 tests/deployment_probe.py verify "$(cat "$record/run")" --username probe --token-file /path/to/probe.token
```

seed 在持久订阅断开后发布一条 QoS 1 消息并等待 PUBACK。verify 校验 CONNACK 会话恢复标志、topic、载荷和 QoS，成功后以 Clean Session=true 连接同一 Client ID 清理测试会话。两步之间若仅重启 broker，可以验证应用恢复；完整的开机验收还需要上面的 boot ID 变化检查。

### 两台主机通过 TLS 验收

在 broker 主机上启用 `storage_db`，将 `listen` 配为客户端能访问的网卡地址与端口，并按 [TLS 监听配置](broker-reference.md#配置-tls-监听) 指定证书和私钥。在客户端主机上准备测试账号的令牌、签发 broker 证书的 CA，以及与证书 SAN 匹配的主机名或 IP。两阶段都在同一客户端主机运行，boot ID、进程状态和日志始终在 broker 主机上检查。

以下命令在客户端的同一个 shell 中运行，将示例地址和文件路径替换为实际值：

```sh
set -eu
run_id=$(cat /proc/sys/kernel/random/uuid)
probe() {
    python3 tests/deployment_probe.py "$1" "$run_id" \
        --host broker.example.org --port 8883 --ca-file /path/to/broker-ca.pem \
        --username probe --token-file /path/to/probe.token
}
probe seed
```

seed 成功后，按上节步骤重启 broker 主机并确认服务自动启动。回到客户端执行 `probe verify`。两次调用使用相同的 run ID，用于匹配原会话及其唯一载荷。指定 `--host` 会启用 TLS 并校验证书链和主机名，端口默认为 8883。若 CA 已在客户端系统信任库中，可省略 `--ca-file`。省略 host 和 CA 时仍使用原有的本机回环 TCP 验收方式。

### 掉电恢复验收

在独立测试车机上使用实际待验收的存储盘和部署配置。使用另一台持续供电的客户端主机保存观测记录。沿用上述 TLS 命令，在 `probe` 函数的 Python 参数中增加 `--inflight-record "$record/inflight.txt"`。在客户端的同一个 shell 中执行：

```sh
record=$(mktemp -d)
run_id=$(cat /proc/sys/kernel/random/uuid)
echo "$run_id" > "$record/run"
probe seed
```

seed 会等待发布端收到两次 PUBACK。第一条消息在线投递，订阅端收到后保留 PUBACK，脚本在客户端文件里记录其报文 ID。第二条在订阅端断开后发布。看到 seed 通过后，按测试台维护流程对 broker 主机断电再上电。记录断电方式及时间，按上节检查 boot ID 变化，再启动原配置的 ViaMQ，然后在原客户端执行 `probe verify`。verify 要求会话恢复，第一条以原报文 ID 和 DUP 标志重投，第二条以另一报文 ID 首次投递，再核对载荷、确认消息并清理会话。一次验收使用一份新记录。

多会话验收可在同一个 `probe` 函数中同时指定 `--members 4 --inflight-record "$record/inflight.txt"`，seed 和 verify 使用相同参数。每次使用新的 run ID 和记录文件。四个持久订阅者加上一个发布者需要五个空闲连接名额、四个持久会话名额，以及每会话至少两条待确认消息的容量。各会话使用同一个已授权的测试 topic。

seed 让四个订阅者收到同一条在线消息。编号 1、3 的订阅者发送 PUBACK，随后在各自连接上等待 SUBACK，确认 broker 已处理此前的 PUBACK。编号 0、2 保留在途消息。所有订阅者断开后，发布端再写入一条离线消息。恢复供电后执行 verify，四个会话都应恢复。编号 1、3 只收到离线消息，编号 0、2 先按原 ID 带 DUP 重投，再首次收到离线消息。全部通过后清理这四个会话。该探针验证客户端可观察的恢复行为，实际 SQLite 批次由当时的队列顺序决定。

要在同一目标盘上单独取得负载基线，可在车机运行以下命令，把 `TMPDIR` 指向该盘的可写测试目录。脚本会启动临时 broker 并创建独立数据库。示例运行 10 分钟，建议保留实际投递数、P99、峰值 RSS、进程写入量和结束时积压，连同挂载信息与二进制摘要一起比较。

```sh
target_dir=/path/on/target-disk
findmnt -T "$target_dir" -o TARGET,SOURCE,FSTYPE,MAJ:MIN
TMPDIR="$target_dir" python3 tests/sustained_load.py \
    --binary ./target/release/viamq --pairs 4 --rate 20 --seconds 600 --arrival aligned
```

保存首行的 `storage_dir`、`device`、`binary`、`sha256` 和末尾的负载统计。用 `device` 对照 `findmnt` 的 `MAJ:MIN`，并确认挂载来源确实是待测盘。显式指定的目录必须存在且可写，创建临时数据库目录失败会中止测试。

## 停机升级与回退

在备用实例先用现网版本和候选版本执行上述升级演练。正式切换时协调客户端暂停发布，等待业务确认。回退会恢复备份时刻的数据，备份之后已确认的消息和订阅变化需要由业务侧对账。

1. 记录当前二进制摘要、工作目录、启动参数及 broker.toml 路径，停止旧进程并确认其已退出。
2. 将原可执行文件、配置、凭据及 SQLite 数据库和同目录的日志文件复制到独立备份目录。备份应限制为部署账号可读。
3. 替换可执行文件，用原配置及工作目录启动。核对监听地址、登录、发布订阅和持久会话恢复，再恢复业务流量。
4. 如需回退，先停止新进程并单独保存升级后的数据，再用同一次备份恢复原二进制、配置和完整数据库，从原目录启动并复测。

### 车端业务主题的本机预检

构建 `cargo build --locked` 后，在 Linux 上使用安装了 paho-mqtt 2.x 的 Python 运行 `python3 tests/vehicle_routes.py`。测试启动两个临时 ViaMQ 进程，使用虚构 VIN 和 broker ID，核对两个本地服务连接共用一个上游桥接。Compass Web 心跳及回显按大端 `>IBH` 核对二进制载荷；OTA 地图缓存查询及 QoS 1 响应保留 `/ota/` 开头的主题和 JSON 原文。上述主题已包含各自的寻址信息，每条路由的本地和云端主题相同。实际部署还需使用业务进程验证首次接入、应用握手、重连时的地址选择和云端 ACL。

测试还会在 OTA 收到查询后停止模拟云端。原有两个车端连接继续工作，本地测试订阅者能立即收到 OTA 回执，此时网关记录一条待补发回执和一条离线丢弃的 QoS 0 心跳。模拟云端在原端口重启后，持久订阅者应收到相同的回执，网关积压归零。最后通过新的心跳序号和一次 OTA 查询验证原客户端的双向通信已经恢复。

如果本机同时有 OTA 仓库，可从 ViaMQ 根目录运行 `python3 -B tests/ota_client_reconnect.py /path/to/ota_backend_vehicle`。测试直接加载该 checkout 的 MQTTClientBase 与 Paho 重连逻辑，用虚构配置、MAC 和测试业务回调运行客户端线程。模拟云端保持在线，本地网关在首轮 QoS 1 回执出队后重启；同一 OTA 线程须恢复订阅并完成第二轮请求与响应。测试使用专属云端主题前缀，绕过网关直连云端无法完成往返。

当前核对的 OTA 客户端基类在初次连接和重连前都读取 `mqtt.server`，试点时应将该配置源指向车端监听地址。Compass Web 初始化从 `server.cloud` 取地址，并单独读取 `mqtt.broker_id` 组织业务主题。两者的本地接入地址和 TLS 设置需与实际 ViaMQ 监听器匹配。这项回环测试未加载 OTA 任务执行器、设备证书或真实配置服务。

Compass 可用 `python3 -B tests/compass_client_reconnect.py /path/to/compass_backend_vehicle` 单独复测。该用例运行 Compass 仓库的 MQTTClientBase 线程，启用应用握手和自定义心跳。网关重启后，模拟云端必须收到新的握手请求，按其 req_id 返回握手结果，再回显新的心跳序号，客户端才算恢复。测试使用的 `edge/` 前缀仅用于证明消息经网关转发。

现场应按 Compass Web 的 `enable_handshake` 和 `mqtt.enable_custom_heartbeat` 实际配置选择路由。启用握手时，上行需要 `{broker_id}/{vin}/handshake`，下行需要 `{broker_id}/{vin}/handshakeEcho`；启用 Web 心跳时，还需要上行 `{broker_id}/web/heartbeat/{vin}` 和下行 `{broker_id}/web/heartbeat_echo/{vin}`。请在云端 ACL 中核对这两组方向和大小写。

没有部署业务服务时，可执行 `cargo build --locked && python3 -u tests/vehicle_process_trial.py`。该用例需要 Linux、Python 3 和 paho-mqtt 2.x。脚本分别启动 Compass、OTA 模拟进程，按 PID 检查直连和桥接两种拓扑，验证二进制心跳回显及缓存查询响应。桥接阶段保持两个业务进程运行，先停止转发链路，再切到同一模拟云端的第二个 IPv4 回环入口，最后单独重启云端。每次恢复均核对 QoS 1 回执原文和新业务往返。输出的恢复毫秒数取自 `bridge_last_recovery_ms`，表示网关检测断开到重新就绪的时间。

若要验证网关自身从 IPv4 上游切换到 IPv6，上游测试名必须同时解析到 `127.0.0.1` 和 `::1`。部分 Linux 环境只为 `localhost` 返回 IPv4。安装 bubblewrap 和 OpenSSL 后，可在仓库根目录运行以下命令，临时 hosts 映射仅在本次测试的挂载命名空间内可见。

```sh
trial_hosts=$(mktemp)
cat /etc/hosts > "$trial_hosts"
printf '\n127.0.0.1 bridge.test\n::1 bridge.test\n' >> "$trial_hosts"
bwrap --ro-bind / / --dev /dev --proc /proc --tmpfs /tmp \
    --ro-bind "$trial_hosts" /etc/hosts --die-with-parent \
    python3 -Bu tests/vehicle_process_trial.py --dual-stack-host bridge.test
```

双栈模式使用临时证书校验上游测试名。主入口只监听 IPv4，备用入口只监听 IPv6；脚本按 ViaMQ PID 核对当前上游连接的实际地址族，再断言 OTA 离线回执补发、Compass 心跳回显及云端重启后的收发恢复。

在相同的双栈 hosts 环境中运行 `python3 -Bu tests/bridge_address_fallback.py bridge.test`，还可单独验证第一个地址的 TCP 握手挂起时，网关能经第二个地址完成 TLS、MQTT 和订阅握手。
