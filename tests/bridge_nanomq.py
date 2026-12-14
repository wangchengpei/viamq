"""Exercise ViaMQ's bridge against an isolated Linux NanoMQ 0.19 upstream."""
from contextlib import contextmanager
from pathlib import Path
import socket
import subprocess
import tempfile
import time

from bridge import MID, instance, publish, sub
from bridge_downlink import verify_upstream_unsubscribe
from broker_stats import expect_stats
from qos2 import connect, field, frame, read_frame


@contextmanager
def nanomq(address, directory, extra_config="", state_dir=None):
    host, port = address
    conf = directory / "nano.conf"
    conf.write_text(f'listeners.tcp.bind = "{host}:{port}"\n' + extra_config)
    mounts = ["--bind", str(state_dir), "/tmp/state"] if state_dir is not None else []
    # This NanoMQ release uses fixed PID and control socket paths under /tmp.
    namespace = ["--unshare-pid"] if state_dir is not None else []
    with subprocess.Popen(["bwrap", *namespace, "--ro-bind", "/", "/", "--dev", "/dev",
                           "--tmpfs", "/tmp", "--chdir", "/tmp", "--die-with-parent",
                           *mounts, "--ro-bind", str(conf), "/tmp/nano.conf", "nanomq", "start", "--conf", "/tmp/nano.conf"]) as proc:
        try:
            deadline = time.monotonic() + 5
            while proc.poll() is None:
                try:
                    with socket.create_connection(address, timeout=0.5):
                        break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.05)
            else:
                raise RuntimeError(f"NanoMQ exited with {proc.returncode}")
            yield
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()


def verify_replay(cloud, edge):
    topic = field(b"cars/1/telemetry/test")
    header, body = read_frame(cloud)
    assert header == 0x32 and body.startswith(topic) and body[len(topic)+2:] == b"offline"
    cloud.sendall(frame(0x40, body[len(topic):len(topic)+2]))
    expect_stats(edge, bridge_uplink_pending=0, bridge_ready=1)


def check(directory):
    host = "127.0.0.1"
    config = directory / "edge.toml"
    # Reserve the upstream port without listening while the edge is offline.
    with socket.socket() as reservation:
        reservation.bind((host, 0))
        address = reservation.getsockname()
        config.write_text(f'listen="{host}:0"\nstats_interval_secs=1\n'
                          f'storage_db="{directory / "edge.db"}"\n[bridge]\n'
                          f'remote_address="{host}:{address[1]}"\nclient_id="edge"\n'
                          'local_to_remote=[{local_topic="telemetry/+", remote_topic="cars/1/telemetry/+"}]\n'
                          'remote_to_local=[{local_topic="command/#", remote_topic="cars/1/command/#"}]\ndownlink_qos=1\nlocal_to_remote_queue_max_messages=4\n')
        with instance(config) as (edge, local):
            with connect((host, local), b"sender", False) as sender, connect(
                    (host, local), b"sink", False) as sink:
                sub(sink, b"telemetry/+")
                publish(sender, b"telemetry/test", b"offline")
                assert read_frame(sink) == (0x30, field(b"telemetry/test") + b"offline")
                expect_stats(edge, bridge_uplink_pending=1)
    with nanomq(address, directory), connect(address, b"cloud", False) as cloud:
        cloud.sendall(frame(0x82, MID + field(b"cars/1/telemetry/+") + b"\x02"))
        assert read_frame(cloud) == (0x90, MID + b"\x02")
        with instance(config) as (edge, local):
            line = edge.stderr.readline()
            if line.startswith("bridge ready on"):
                verify_replay(cloud, edge)
                with connect((host, local), b"controller", False) as controller:
                    sub(controller, b"command/#")
                    publish(cloud, b"cars/2/command/run", b"other")
                    publish(cloud, b"cars/1/command/run", b"ours")
                    assert read_frame(controller) == (0x30, field(b"command/run") + b"ours")
            else:
                assert "SUBACK requested QoS 1, received Success(ExactlyOnce)" in line, line
                expect_stats(edge, bridge_ready=0, bridge_uplink_pending=1, bridge_suback_failures=1)
        if line.startswith("bridge ready on"):
            verify_upstream_unsubscribe(config, address, cloud, b"edge")
            return "scoped downlink delivered and retired subscription removed upstream"
        config.write_text(config.read_text().replace('remote_to_local=[{local_topic="command/#", remote_topic="cars/1/command/#"}]',
                                                     'remote_to_local=[]').replace('downlink_qos=1', 'downlink_qos=0'))
        with instance(config) as (edge, _):
            verify_replay(cloud, edge)
    return "incompatible QoS 2 grant detected, queue preserved"


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        result = check(Path(tmp))
    print("PASS: NanoMQ upstream, local offline delivery, durable uplink replay and " + result)
