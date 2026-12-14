"""Exercise retained transactions and restart recovery on an isolated broker."""
import os
import socket
import sqlite3
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path

from broker_stats import expect_stats
from qos2 import connect, field, frame, read_exact, read_frame

TOPIC = field(b"storage/state")
MID = b"\x00\x01"


@contextmanager
def broker(env):
    with subprocess.Popen(["target/debug/viamq", "127.0.0.1:0"], env=env,
                          stderr=subprocess.PIPE, text=True) as proc:
        try:
            line = proc.stderr.readline()
            assert line.startswith("ViaMQ listening on "), line
            yield proc, ("127.0.0.1", int(line.rsplit(":", 1)[1]))
        finally:
            proc.terminate()


@contextmanager
def client(address):
    with socket.create_connection(address, timeout=3) as sock:
        sock.sendall(frame(0x10, field(b"MQTT") + b"\x04\x02\x00\x00" + field(b"")))
        assert read_frame(sock) == (0x20, b"\x00\x00")
        yield sock


def publish(address, payload, accepted=True, topic=TOPIC):
    with client(address) as sock:
        sock.sendall(frame(0x33, topic + MID + payload))
        if accepted:
            assert read_frame(sock) == (0x40, MID)
        else:
            assert sock.recv(1) == b""


def snapshot(address, expected):
    with client(address) as sock:
        sock.sendall(frame(0x82, MID + TOPIC + b"\x01"))
        assert read_frame(sock) == (0x90, MID + b"\x01")
        sock.sendall(frame(0xc0, b""))
        if expected is not None:
            header, body = read_frame(sock)
            assert header == 0x33 and body.startswith(TOPIC)
            assert body[len(TOPIC) + 2:] == expected
        assert read_frame(sock) == (0xd0, b"")


def check(directory):
    db = directory / "retained.sqlite"
    config = directory / "broker.toml"
    config.write_text(f'retained_db = "{db}"\n')
    env = {**os.environ, "VIAMQ_CONFIG": str(config)}
    env.pop("VIAMQ_AUTH_FILE", None)
    with broker(env) as (proc, address):
        second = subprocess.run(["target/debug/viamq", "127.0.0.1:0"], env=env,
                                capture_output=True, timeout=3)
        assert second.returncode and b"locked" in second.stderr
        publish(address, b"old")
        # Stop before PUBREL: the retained value is already durable at PUBREC.
        with client(address) as sock:
            sock.sendall(frame(0x35, TOPIC + MID + b"new\x00\xff"))
            assert read_frame(sock) == (0x50, MID)
        proc.kill()
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TRIGGER fail BEFORE DELETE ON retained "
                     "BEGIN SELECT RAISE(ABORT,'injected storage failure'); END")
    with broker(env) as (_, address):
        snapshot(address, b"new\x00\xff")
        publish(address, b"", accepted=False)
        snapshot(address, b"new\x00\xff")
    with sqlite3.connect(db) as conn:
        conn.execute("DROP TRIGGER fail")
    with broker(env) as (proc, address):
        snapshot(address, b"new\x00\xff")
        publish(address, b"")
        proc.kill()
    with broker(env) as (_, address):
        snapshot(address, None)


def check_budget(directory):
    config = directory / "limits.toml"
    env = {**os.environ, "VIAMQ_CONFIG": str(config)}
    env.pop("VIAMQ_AUTH_FILE", None)

    def limit(n):
        config.write_text(f'storage_db = "{directory / "budget.sqlite"}"\n'
                          f'max_retained_bytes = {n}\nstats_interval_secs = 1\n')

    limit(18)
    with broker(env) as (proc, address):
        publish(address, b"old")  # 13 topic bytes + 3 payload bytes
        publish(address, b"x", topic=field(b"b"))
        publish(address, b"new")
        publish(address, b"long", accepted=False)
        snapshot(address, b"new")
        with client(address) as live:
            live.sendall(frame(0x82, MID + TOPIC + b"\x00"))
            assert read_frame(live) == (0x90, MID + b"\x00")
            assert read_frame(live) == (0x31, TOPIC + b"new")
            with socket.create_connection(address, timeout=3) as source:
                source.sendall(frame(0x10, field(b"MQTT") + b"\x04\x26\x00\x00" +
                                     field(b"") + TOPIC + field(b"will")))
                assert read_frame(source) == (0x20, b"\x00\x00")
            assert read_frame(live) == (0x30, TOPIC + b"will")
        snapshot(address, b"new")
        expect_stats(proc, retained_bytes=18, retained_byte_rejections=2)
    limit(17)
    result = subprocess.run(["target/debug/viamq", "127.0.0.1:0"], env=env,
                            capture_output=True, timeout=3)
    assert result.returncode and b"stored messages exceed retained byte limit" in result.stderr
    limit(18)
    with broker(env) as (proc, address):
        snapshot(address, b"new")
        expect_stats(proc, retained_bytes=18, retained_byte_rejections=0)
        publish(address, b"", topic=field(b"b"))
        publish(address, b"12345")
        snapshot(address, b"12345")
        publish(address, b"")
        expect_stats(proc, retained_bytes=0)


def check_topic_limit(directory, mode):
    config = directory / "topics.toml"
    env = {**os.environ, "VIAMQ_CONFIG": str(config)}
    env.pop("VIAMQ_AUTH_FILE", None)

    def limit(n):
        config.write_text(f'{mode} = "{directory / (mode + ".sqlite")}"\n'
                          f'max_retained_topics = {n}\nstats_interval_secs = 1\n')

    other = field(b"other")
    limit(1)
    with broker(env) as (proc, address):
        publish(address, b"old")
        publish(address, b"replacement")
        publish(address, b"overflow", accepted=False, topic=other)
        with client(address) as live:
            live.sendall(frame(0x82, MID + other + bytes([0])))
            assert read_frame(live) == (0x90, MID + bytes([0]))
            with socket.create_connection(address, timeout=3) as source:
                source.sendall(frame(0x10, field(b"MQTT") + bytes([4, 0x26, 0, 0]) +
                                     field(b"") + other + field(b"will")))
                assert read_frame(source) == (0x20, bytes([0, 0]))
            assert read_frame(live) == (0x30, other + b"will")
        expect_stats(proc, retained_topics=1, retained_topic_rejections=2)

    limit(0)
    result = subprocess.run(["target/debug/viamq", "127.0.0.1:0"], env=env,
                            capture_output=True, timeout=3)
    assert result.returncode and b"stored messages exceed retained topic limit" in result.stderr
    limit(1)
    with broker(env) as (_, address):
        snapshot(address, b"replacement")
        publish(address, b"")
        publish(address, b"next", topic=other)
        publish(address, b"", topic=other)
    limit(0)
    with broker(env) as (proc, address):
        publish(address, b"blocked", accepted=False)
        publish(address, b"")
        expect_stats(proc, retained_topics=0, retained_topic_rejections=1)


def check_packet_limit(directory):
    config = directory / "packet.toml"
    env = {**os.environ, "VIAMQ_CONFIG": str(config)}
    env.pop("VIAMQ_AUTH_FILE", None)

    def limit(n):
        config.write_text(f'storage_db = "{directory / "packet.sqlite"}"\nmax_remaining_length = {n}\n')

    def refuses_start(reason):
        result = subprocess.run(["target/debug/viamq", "127.0.0.1:0"], env=env,
                                capture_output=True, timeout=3)
        assert result.returncode and reason in result.stderr, result.stderr

    for invalid in (0, 268435456):
        limit(invalid)
        refuses_start(b"max_remaining_length outside supported range")

    length = 65537
    prefix = bytes([0x81, 0x80, 0x04])  # MQTT Remaining Length 65537
    body = TOPIC + MID + b"x" * (length - len(TOPIC) - len(MID))
    limit(length)
    with broker(env) as (_, address):
        with connect(address, b"queue", False) as sub:
            sub.sendall(frame(0x82, MID + TOPIC + bytes([1])))
            assert read_frame(sub) == (0x90, MID + bytes([1]))
            sub.sendall(frame(0xe0, b""))
            assert sub.recv(1) == b""
        with client(address) as pub:
            pub.sendall(bytes([0x33]) + prefix + body)
            assert read_frame(pub) == (0x40, MID)
            pub.sendall(bytes([0x33, 0x82, 0x80, 0x04]))
            assert pub.recv(1) == b""
        with socket.create_connection(address, timeout=3) as sock:
            sock.sendall(bytes([0x10, 0x82, 0x80, 0x04]))
            assert sock.recv(1) == b""

    limit(length - 1)
    refuses_start(b"stored retained publish exceeds max_remaining_length")
    limit(length)
    with broker(env) as (_, address), client(address) as sub:
        sub.sendall(frame(0x82, MID + TOPIC + bytes([1])))
        assert read_frame(sub) == (0x90, MID + bytes([1]))
        assert read_exact(sub, length + 4) == bytes([0x33]) + prefix + body
        # Clear with QoS 0 so the offline subscriber has only the large message.
        sub.sendall(frame(0x31, TOPIC))
        assert read_frame(sub) == (0x30, TOPIC)

    limit(length - 1)
    refuses_start(b"PayloadSizeLimitExceeded")
    limit(length)
    with broker(env) as (_, address), connect(address, b"queue", True) as sub:
        assert read_exact(sub, length + 4) == bytes([0x32]) + prefix + body
        sub.sendall(frame(0x40, MID))
        sub.sendall(frame(0xc0, b""))
        assert read_frame(sub) == (0xd0, b"")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory))
        check_budget(Path(directory))
        check_packet_limit(Path(directory))
        for mode in ("retained_db", "storage_db"):
            check_topic_limit(Path(directory), mode)
    print("PASS: retained transactions, restart, byte limits and live-only oversized will")
