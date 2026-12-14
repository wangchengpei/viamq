"""Two local services share one TLS uplink across an upstream restart."""
from contextlib import contextmanager
import ipaddress
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import tempfile

from client_identity import issue_client_identity
from broker_stats import expect_stats
from upstream_connections import count_connections
from qos2 import connect, field, frame, read_frame

MID = b"\0\1"


@contextmanager
def instance(config, *, binary="target/debug/viamq", trace_storage=None):
    env = dict(os.environ)
    env.pop("VIAMQ_AUTH_FILE", None)
    if trace_storage is not None:
        env["VIAMQ_TRACE_STORAGE"] = "1" if trace_storage else "0"
    with subprocess.Popen([binary, "--config", str(config)],
                          env=env, stderr=subprocess.PIPE, text=True) as proc:
        try:
            line = proc.stderr.readline()
            assert line.startswith("ViaMQ listening on "), line
            yield proc, int(line.rsplit(":", 1)[1])
        finally:
            proc.terminate()


@contextmanager
def observer_client(port, password, present=False):
    with socket.create_connection(("127.0.0.1", port), timeout=4) as sock:
        sock.sendall(frame(0x10, field(b"MQTT") + bytes([4, 0xc0, 0, 0]) + field(b"test")
                           + field(b"gateway") + field(password.encode())))
        assert read_frame(sock) == (0x20, bytes([present, 0]))
        yield sock


def ready(proc):
    for line in proc.stderr:
        if line.startswith("bridge ready on"):
            return
        if "disconnected:" in line:
            continue
    raise AssertionError("bridge exited")


def sub(sock, topic):
    sock.sendall(frame(0x82, MID + field(topic) + b"\0"))
    reply = read_frame(sock)
    assert reply == (0x90, MID + b"\0"), reply


def publish(sock, topic, payload):
    sock.sendall(frame(0x32, field(topic) + MID + payload))
    assert read_frame(sock) == (0x40, MID)


def check(directory):
    cert, key = directory / "cert", directory / "key"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                    "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
                    "-addext", "basicConstraints=critical,CA:FALSE",
                    "-keyout", key, "-out", cert], check=True, capture_output=True)
    password = secrets.token_hex(32)
    upstream = directory / "upstream.toml"
    client_ca, client_cert, client_key = issue_client_identity(directory)
    def configure(port, require_client=False):
        client_auth = f'client_ca_file="{client_ca}"\n' if require_client else ""
        upstream.write_text(f'listen="127.0.0.1:{port}"\nstats_interval_secs=1\n'
                            f'storage_db="{directory / "cloud.db"}"\n[tls]\n'
                            f'cert_file="{cert}"\nkey_file="{key}"\n{client_auth}'
                            '[[additional_listeners]]\nlisten="127.0.0.1:0"\n')
        with upstream.open("a") as out:
            out.write(f'[auth]\nenabled=true\n[[auth.accounts]]\nusername="gateway"\npassword="{password}"\n'
                      'subscribe=["#"]\npublish=["#"]\n')
    configure(0)
    with instance(upstream) as (cloud, port):
        observer = int(cloud.stderr.readline().rsplit(":", 1)[1])
        local = directory / "local.toml"
        local.write_text(f'listen="127.0.0.1:0"\nstats_interval_secs=1\n'
                         f'storage_db="{directory / "edge.db"}"\n[bridge]\nlocal_to_remote_queue_max_messages=4\nremote_address="localhost:{port}"\n'
                         'client_id="vehicle-bridge"\nlocal_to_remote=[{local_topic="telemetry/+", remote_topic="vehicles/001/telemetry/+"}]\n'
                         'remote_to_local=[{local_topic="command/#", remote_topic="vehicles/001/command/#"}]\n'
                         f'ca_cert_file="{cert}"\nusername="gateway"\npassword="{password}"\n')
        wrong = directory / "wrong-name.toml"
        wrong.write_text(local.read_text() + 'server_name="other.test"\n')
        with instance(wrong) as (bad, _):
            failure = bad.stderr.readline()
            assert "disconnected:" in failure and "ertificate" in failure, failure
        without_identity = directory / "one-way.toml"
        without_identity.write_text(local.read_text().replace("edge.db", "one-way.db"))
        with instance(without_identity) as (one_way, _):
            ready(one_way)
        with local.open("a") as config:
            config.write(f'cert_file="{client_cert}"\nkey_file="{client_key}"\n')
        with instance(local) as (edge, local_port):
            ready(edge)
            address = ("127.0.0.1", local_port)
            with connect(address, b"compass", False) as a, connect(address, b"ota", False) as b:
                endpoints = [ipaddress.ip_address("127.0.0.1")]
                assert count_connections(endpoints, local_port) == 2
                assert count_connections(endpoints, port) == 1
                expect_stats(cloud, online=1)
                with observer_client(observer, password) as monitor:
                    sub(monitor, b"#")
                    sub(a, b"command")
                    sub(b, b"command")
                    publish(a, b"local/only", b"private")
                    for peer, payload in ((a, b"compass"), (b, b"ota")):
                        publish(peer, b"telemetry/" + payload, payload)
                        assert read_frame(monitor) == (0x30, field(b"vehicles/001/telemetry/" + payload) + payload)
                    monitor.sendall(frame(0x30, field(b"vehicles/001/command") + b"now"))
                    for peer in (a, b):
                        assert read_frame(peer) == (0x30, field(b"command") + b"now")
                    assert read_frame(monitor) == (0x30, field(b"vehicles/001/command") + b"now")
                    monitor.sendall(frame(0xa2, MID + field(b"#")))
                    assert read_frame(monitor) == (0xb0, MID)
                    # Persist the cloud subscription before the outage so it sees the first replay.
                    monitor.sendall(frame(0x82, MID + field(b"vehicles/001/telemetry/+") + b"\x01"))
                    assert read_frame(monitor) == (0x90, MID + b"\x01")
                expect_stats(edge, bridge_ready=1, bridge_uplink_pending=0)
                cloud.terminate()
                cloud.wait(timeout=5)
                sub(b, b"local/only")
                publish(a, b"local/only", b"offline")
                assert read_frame(b) == (0x30, field(b"local/only") + b"offline")
                backlog = [(b"telemetry/compass", b"one"), (b"telemetry/ota", b"two"),
                           (b"telemetry/compass", b"three")]
                for peer, (topic, payload) in zip((a, b, a), backlog):
                    publish(peer, topic, payload)
                expect_stats(edge, bridge_ready=0, bridge_uplink_pending=len(backlog))
                for payload in (b"sample-a", b"sample-b"):
                    a.sendall(frame(0x30, field(b"telemetry/compass") + payload))
                expect_stats(edge, bridge_realtime_offline_drops=2, bridge_realtime_lagged_drops=0,
                             bridge_uplink_pending=len(backlog))
                assert count_connections(endpoints, port) == 0
                configure(port, require_client=True)
                with instance(upstream) as (restarted, _):
                    port2 = int(restarted.stderr.readline().rsplit(":", 1)[1])
                    with instance(without_identity) as (missing_cert, _):
                        for line in missing_cert.stderr:
                            assert "bridge ready" not in line, line
                            if "disconnected:" in line:
                                break
                        else:
                            raise AssertionError("missing TLS failure")
                    ready(edge)
                    expect_stats(restarted, online=1)
                    assert count_connections(endpoints, port) == 1
                    with observer_client(port2, password, present=True) as monitor:
                        publish(b, b"telemetry/ota", b"live")
                        for topic, payload in backlog + [(b"telemetry/ota", b"live")]:
                            kind, body = read_frame(monitor)
                            prefix = field(b"vehicles/001/" + topic)
                            assert kind == 0x32 and body.startswith(prefix) and body[len(prefix)+2:] == payload
                            monitor.sendall(frame(0x40, body[len(prefix):len(prefix)+2]))
                        expect_stats(edge, bridge_ready=1, bridge_uplink_pending=0)
                        publish(monitor, b"vehicles/002/command", b"other vehicle")
                        publish(monitor, b"vehicles/001/command", b"again")
                        assert read_frame(a) == (0x30, field(b"command") + b"again")


if __name__ == "__main__":
    signal.alarm(35)
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(tmp))
    print("PASS: shared TLS uplink, topic isolation, local delivery during outage and resubscription")
