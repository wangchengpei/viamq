"""Check reliable delivery byte budgets across fan-out, retained replay and restart."""
import os
import subprocess
import tempfile
from pathlib import Path

from broker_stats import expect_stats
from mqtt5_sessions import session
from qos2 import connect, exchange, field, frame, read_frame
from retained_db import MID, broker, client


def subscribe(sock, result):
    sock.sendall(frame(0x82, MID + field(b"a") + bytes([1])))
    assert read_frame(sock) == (0x90, MID + bytes([result]))


def publish(address, payload, accepted):
    with client(address) as pub:
        pub.sendall(frame(0x33, field(b"a") + MID + payload))
        if accepted:
            assert read_frame(pub) == (0x40, MID)
        else:
            assert pub.recv(1) == b""


def check(directory):
    config = directory / "broker.toml"
    env = {**os.environ, "VIAMQ_CONFIG": str(config)}
    env.pop("VIAMQ_AUTH_FILE", None)

    def limits(per_session, total):
        config.write_text('experimental_mqtt5 = true\nmax_retained_bytes = 4\nstats_interval_secs = 1\n'
                          f'storage_db = "{directory / "state.db"}"\n'
                          f'max_session_pending_bytes = {per_session}\n'
                          f'max_total_pending_bytes = {total}\n')

    limits(4, 8)
    with broker(env) as (proc, address):
        for name in [b"one", b"two"]:
            with connect(address, name, False) as sub:
                subscribe(sub, 1)
        publish(address, b"1234", False)
        with session(address, True, 0, False, name=b"publisher") as pub:
            # Two offline subscribers must receive only the accepted retry.
            pub.sendall(frame(0x33, field(b"a") + MID + b"\x00" + b"1234"))
            assert read_frame(pub) == (0x40, MID + b"\x97")
            pub.sendall(frame(0x33, field(b"a") + MID + b"\x00" + b"123"))
            assert read_frame(pub) == (0x40, MID)
            # Only retained space is exhausted for this unrelated topic.
            pub.sendall(frame(0x33, field(b"b") + MID + b"\x00value"))
            assert read_frame(pub) == (0x40, MID + b"\x97")
            pub.sendall(frame(0x32, field(b"b") + MID + b"\x00value"))
            assert read_frame(pub) == (0x40, MID)
        with client(address) as sub:
            subscribe(sub, 0x80)
        expect_stats(proc, pending_messages=2, pending_bytes=8, session_byte_rejections=2, total_byte_rejections=1, retained_byte_rejections=1)
        proc.kill()

    for session_limit, total_limit in [(3, 8), (4, 7)]:
        limits(session_limit, total_limit)
        result = subprocess.run(["target/debug/viamq", "127.0.0.1:0"], env=env,
                                capture_output=True, timeout=5)
        assert result.returncode and b"stored messages exceed pending byte limit" in result.stderr

    limits(4, 8)
    with broker(env) as (proc, address):
        expect_stats(proc, pending_messages=2, pending_bytes=8, session_byte_rejections=0, total_byte_rejections=0)
        for name in [b"one", b"two"]:
            with connect(address, name, True) as sub:
                header, body = read_frame(sub)
                assert header == 0x32 and body == field(b"a") + MID + b"123"
                sub.sendall(frame(0x40, MID))
                exchange(sub, 0xc0, b"", 0xd0)
        expect_stats(proc, pending_messages=0, pending_bytes=0, session_byte_rejections=0, total_byte_rejections=0)
        with client(address) as sub:
            subscribe(sub, 1)
            assert read_frame(sub) == (0x33, field(b"a") + MID + b"123")
            sub.sendall(frame(0x40, MID))
            exchange(sub, 0xc0, b"", 0xd0)
            publish(address, b"123", False)  # Three deliveries need 12 bytes.
            sub.sendall(frame(0xe0, b""))
            assert sub.recv(1) == b""
        publish(address, b"123", True)  # Both persistent queues still have room.
        expect_stats(proc, pending_messages=2, pending_bytes=8, session_byte_rejections=0, total_byte_rejections=1)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory))
    print("PASS: pending byte limits, atomic fan-out, retained replay and durable recovery")
