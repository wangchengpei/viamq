"""ViaMQ connection and persistent session limits on a private instance."""
import os
import socket
import subprocess
import tempfile
from contextlib import ExitStack
from pathlib import Path

from broker_stats import expect_stats
from qos2 import connect, exchange, field, frame, read_frame
from retained_db import MID, broker, client


def check(address, online=64, persistent=128):
    with ExitStack() as sockets:
        def connect(name, clean=True, code=0, present=False):
            sock = sockets.enter_context(socket.create_connection(address, timeout=3))
            flags = 2 if clean else 0
            body = field(b"MQTT") + bytes([4, flags, 0, 0]) + field(name.encode())
            sock.sendall(frame(0x10, body))
            assert read_frame(sock) == (0x20, bytes([present, code]))
            return sock

        def disconnect(sock):
            sock.sendall(frame(0xe0, b""))
            assert sock.recv(1) == b""
            sock.close()

        peers = [connect(str(i)) for i in range(online)]
        connect("extra", code=3).close()
        handshakes = [sockets.enter_context(socket.create_connection(address, timeout=3))
                      for _ in range(16)]
        with socket.create_connection(address, timeout=3) as overflow:
            assert overflow.recv(1) == b""
        for sock in handshakes:
            sock.shutdown(socket.SHUT_WR)
            assert sock.recv(1) == b""
            sock.close()
        replacement = connect("0")
        assert peers[0].recv(1) == b""
        topic = field(b"quota")
        replacement.sendall(frame(0x82, b"\x00\x01" + topic + b"\x00"))
        assert read_frame(replacement) == (0x90, b"\x00\x01\x00")
        peers[1].sendall(frame(0x30, topic + b"ok"))
        assert read_frame(replacement) == (0x30, topic + b"ok")
        disconnect(replacement)
        disconnect(connect("extra"))
        for peer in peers[1:]:
            disconnect(peer)

        for i in range(persistent):
            disconnect(connect(str(i), clean=False))
        connect("new", clean=False, code=3).close()
        disconnect(connect("0", clean=False, present=True))
        disconnect(connect("0"))
        disconnect(connect("new", clean=False))


def protocol_version(address):
    name = b"version-check"
    with connect(address, name, False) as owner:
        for level in (5, 6):
            with socket.create_connection(address, timeout=3) as sock:
                properties = bytes([0]) if level == 5 else b""
                body = field(b"MQTT") + bytes([level, 2, 0, 0]) + properties + field(name)
                sock.sendall(frame(0x10, body))
                assert read_frame(sock) == (0x20, bytes([0, 1]))
                assert sock.recv(1) == b""
            exchange(owner, 0xc0, b"", 0xd0)
    with connect(address, name, True) as resumed:
        exchange(resumed, 0xc0, b"", 0xd0)
    with socket.create_connection(address, timeout=3) as clean:
        clean.sendall(frame(0x10, field(b"MQTT") + bytes([4, 2, 0, 0]) + field(name)))
        assert read_frame(clean) == (0x20, bytes([0, 0]))
        clean.sendall(frame(0xe0, b""))
        assert clean.recv(1) == b""


def run(env, online, persistent, stats=False):
    with subprocess.Popen(["target/debug/viamq", "127.0.0.1:0"], env=env,
                          stderr=subprocess.PIPE, text=True) as broker:
        try:
            startup = broker.stderr.readline()
            assert startup.startswith("ViaMQ listening on "), startup
            address = ("127.0.0.1", int(startup.rsplit(":", 1)[1]))
            if not stats:
                protocol_version(address)
            check(address, online, persistent)
            if stats:
                topic = field(b"queue")
                with client(address) as sub, client(address) as pub:
                    sub.sendall(frame(0x82, MID + topic + bytes([1])))
                    assert read_frame(sub) == (0x90, MID + bytes([1]))
                    for _ in range(32):
                        pub.sendall(frame(0x32, topic + MID + b"x"))
                        assert read_frame(pub) == (0x40, MID)
                    pub.sendall(frame(0x32, topic + MID + b"x"))
                    assert pub.recv(1) == b""
                with client(address) as pub:
                    for i in range(1, 33):
                        mid = i.to_bytes(2, "big")
                        pub.sendall(frame(0x34, field(b"other") + mid))
                        assert read_frame(pub) == (0x50, mid)
                    pub.sendall(frame(0x34, field(b"other") + bytes([0, 33])))
                    assert pub.recv(1) == b""
                expect_stats(broker, tcp_rejections=1, online_rejections=1, persistent_rejections=1,
                             incoming_window_rejections=1, backlog_rejections=1)
        finally:
            broker.terminate()
        logs = broker.communicate()[1]
        if stats:
            return  # expect_stats already consumed the preceding connection logs.
        assert "online connection limit" in logs and "persistent session limit" in logs
        assert "TCP connection limit" in logs


def subscription_limits(directory, env):
    config = directory / "limits.toml"
    env = {**env, "VIAMQ_CONFIG": str(config)}

    def limit(n):
        config.write_text(f'storage_db = "{directory / "subs.sqlite"}"\n'
                          f'max_session_subscriptions = {n}\nstats_interval_secs = 1\n')

    def subscribe(sub, filters, codes):
        body = b"".join(field(topic) + bytes([qos]) for topic, qos in filters)
        sub.sendall(frame(0x82, MID + body))
        assert read_frame(sub) == (0x90, MID + bytes(codes))

    limit(2)
    with broker(env) as (proc, addr), connect(addr, b"sink", False) as sub, client(addr) as pub:
        pub.sendall(frame(0x33, field(b"c") + MID + b"saved"))
        assert read_frame(pub) == (0x40, MID)
        subscribe(sub, [(b"a", 1), (b"a", 0), (b"b", 1), (b"c", 1)], [1, 0, 1, 128])
        pub.sendall(frame(0x32, field(b"a") + MID + b"live"))
        assert read_frame(pub) == (0x40, MID)
        assert read_frame(sub) == (0x30, field(b"a") + b"live")
        expect_stats(proc, subscription_limit_rejections=1)
    limit(1)
    result = subprocess.run(["target/debug/viamq", "127.0.0.1:0"], env=env,
                            capture_output=True, timeout=3)
    assert result.returncode and b"stored session exceeds subscription limit" in result.stderr
    limit(2)
    with broker(env) as (_, addr), connect(addr, b"sink", True) as sub:
        subscribe(sub, [(b"c", 0), (b"b", 0)], [128, 0])
        sub.sendall(frame(0xa2, MID + field(b"a")))
        assert read_frame(sub) == (0xb0, MID)
        subscribe(sub, [(b"c", 0)], [0])
        assert read_frame(sub) == (0x31, field(b"c") + b"saved")
        exchange(sub, 0xc0, b"", 0xd0)
        with client(addr) as other:
            subscribe(other, [(b"x", 1), (b"y", 1), (b"z", 1)], [1, 1, 128])

    config.write_text("max_session_subscriptions = 0\n")
    with broker(env) as (_, addr), client(addr) as sub:
        subscribe(sub, [(b"x", 0)], [128])
        exchange(sub, 0xc0, b"", 0xd0)


def message_limits(directory, env):
    config = directory / "messages.toml"
    env = {**env, "VIAMQ_CONFIG": str(config)}
    topic = field(b"queue")
    body = field(b"incoming") + MID
    second = bytes([0, 2])

    def limits(pending, incoming):
        config.write_text(f'storage_db = "{directory / "messages.sqlite"}"\n'
                          f'max_session_pending_messages = {pending}\nmax_incoming_qos2 = {incoming}\n')

    limits(1, 1)
    with broker(env) as (_, addr):
        with connect(addr, b"sink", False) as sub:
            sub.sendall(frame(0x82, MID + topic + bytes([1])))
            assert read_frame(sub) == (0x90, MID + bytes([1]))
        with client(addr) as pub:
            pub.sendall(frame(0x33, topic + MID + b"first"))
            assert read_frame(pub) == (0x40, MID)
            pub.sendall(frame(0x33, topic + MID + b"overflow"))
            assert pub.recv(1) == b""
        with connect(addr, b"source", False) as pub:
            pub.sendall(frame(0x34, body))
            assert read_frame(pub) == (0x50, MID)
            pub.sendall(frame(0x34, field(b"incoming") + second))
            assert pub.recv(1) == b""

    for pending, incoming, error in [(0, 1, b"pending count limit"), (1, 0, b"incoming QoS 2 limit")]:
        limits(pending, incoming)
        result = subprocess.run(["target/debug/viamq", "127.0.0.1:0"], env=env,
                                capture_output=True, timeout=3)
        assert result.returncode and error in result.stderr

    limits(1, 1)
    with broker(env) as (_, addr), connect(addr, b"sink", True) as sub:
        assert read_frame(sub) == (0x32, topic + MID + b"first")
        sub.sendall(frame(0x82, MID + topic + bytes([1])))
        assert read_frame(sub) == (0x90, MID + bytes([128]))
        sub.sendall(frame(0x40, MID))
        sub.sendall(frame(0x82, MID + topic + bytes([1])))
        assert read_frame(sub) == (0x90, MID + bytes([1]))
        header, delivery = read_frame(sub)
        assert header == 0x33 and delivery.startswith(topic) and delivery[len(topic) + 2:] == b"first"
        with connect(addr, b"source", True) as pub:
            pub.sendall(frame(0x3c, body))
            assert read_frame(pub) == (0x50, MID)
            exchange(pub, 0x62, MID, 0x70)
            pub.sendall(frame(0x34, field(b"incoming") + second))
            assert read_frame(pub) == (0x50, second)


if __name__ == "__main__":
    env = os.environ.copy()
    env.pop("VIAMQ_AUTH_FILE", None)
    env.pop("VIAMQ_CONFIG", None)
    run(env, 64, 128)
    with tempfile.NamedTemporaryFile(mode="w") as config:
        config.write("max_online = 3\nmax_persistent = 4\nstats_interval_secs = 1\n")
        config.flush()
        run({**env, "VIAMQ_CONFIG": config.name}, 3, 4, stats=True)
    with tempfile.TemporaryDirectory() as directory:
        subscription_limits(Path(directory), env)
        message_limits(Path(directory), env)
    print("PASS: admission, takeover, subscription and message limits, slot reuse and restart")
