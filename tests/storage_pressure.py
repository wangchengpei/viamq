"""Inject journal ENOSPC and a delayed write in a private Linux/glibc broker."""
import argparse
from contextlib import closing
import os
from pathlib import Path
import select
import socket
import sqlite3
import statistics
import subprocess
import tempfile
import time

from qos2 import connect, exchange, field, frame, read_frame
from mqtt5_sessions import session
from retained_db import MID, TOPIC, broker, client, publish, snapshot


def ping_ms(peer):
    start = time.perf_counter()
    exchange(peer, 0xc0, b"", 0xd0)
    return (time.perf_counter() - start) * 1000


def check(directory, wal=False):
    db = directory / "broker.sqlite"
    if wal:
        with closing(sqlite3.connect(db)) as conn:
            mode = conn.execute("PRAGMA journal_mode=WAL").fetchone()
            assert mode == ("wal",), mode
    config = directory / "broker.toml"
    config.write_text(f'storage_db = "{db}"\n')
    full = directory / "full"
    slow = directory / "slow"
    started = directory / "started"
    shim = directory / "fault.so"
    subprocess.run(["cc", "-Wall", "-Werror", "-shared", "-fPIC",
                    Path(__file__).with_name("storage_fault.c"), "-o", shim, "-ldl"], check=True)
    env = {**os.environ, "LD_PRELOAD": str(shim), "VIAMQ_CONFIG": str(config),
           "TEST_SQLITE_JOURNAL": str(db) + ("-wal" if wal else "-journal"), "TEST_DISK_FULL": str(full),
           "TEST_SLOW_WRITE": str(slow), "TEST_WRITE_STARTED": str(started)}
    env.pop("VIAMQ_AUTH_FILE", None)

    with broker(env) as (proc, address):
        publish(address, b"old")
        with connect(address, b"sink", False) as sub:
            sub.sendall(frame(0x82, MID + TOPIC + b"\x01"))
            assert read_frame(sub) == (0x90, MID + b"\x01")
            header, body = read_frame(sub)
            assert header == 0x33 and body.endswith(b"old")
            sub.sendall(frame(0x40, body[len(TOPIC):len(TOPIC)+2]))
            exchange(sub, 0xc0, b"", 0xd0)
        full.touch()
        publish(address, b"failed", accepted=False)
        snapshot(address, b"old")
        proc.kill()
        _, log = proc.communicate(timeout=3)
        assert "database or disk is full" in log, log

    full.unlink()
    with broker(env) as (_, address), client(address) as probe:
        snapshot(address, b"old")
        with connect(address, b"sink", True) as sub:
            exchange(sub, 0xc0, b"", 0xd0)
        full.touch()
        publish(address, b"retry", accepted=False)
        full.unlink()
        publish(address, b"retry")
        snapshot(address, b"retry")
        with connect(address, b"sink", True) as sub:
            header, body = read_frame(sub)
            assert header == 0x32 and body[len(TOPIC)+2:] == b"retry"
            sub.sendall(frame(0x40, body[len(TOPIC):len(TOPIC)+2]))
            exchange(sub, 0xc0, b"", 0xd0)

        baseline = [ping_ms(probe) for _ in range(10)]
        slow_samples = []
        with client(address) as writer:
            for i in range(5):
                slow.touch()
                writer.sendall(frame(0x33, TOPIC + MID + bytes([i])))
                deadline = time.monotonic() + 2
                while not started.exists():
                    if time.monotonic() >= deadline:
                        raise TimeoutError("SQLite journal write not intercepted")
                    time.sleep(0.001)
                try:
                    slow_samples.append(ping_ms(probe))
                    assert not select.select([writer], [], [], 0)[0], "PUBACK before journal write"
                finally:
                    started.unlink()
                assert read_frame(writer) == (0x40, MID)
        print("PING RTT (ms), baseline median %.2f, 200 ms journal delay samples %s" %
              (statistics.median(baseline), [round(t, 2) for t in slow_samples]))

    crash = directory / "crash"
    env["TEST_CRASH_BEFORE_SEND"] = str(crash)
    with broker(env) as (proc, address), connect(address, b"boundary", False) as sub, client(address) as writer:
        topic = field(b"commit/test")
        sub.sendall(frame(0x82, MID + topic + b"\x01"))
        assert read_frame(sub) == (0x90, MID + b"\x01")
        crash.touch()
        writer.sendall(frame(0x32, topic + MID + b"commit-boundary"))
        assert proc.wait(timeout=3) == 86
        assert sub.recv(1) == b""
    crash.unlink()
    with closing(sqlite3.connect(db)) as conn:
        [(mid, stage)] = conn.execute(
            "SELECT mid, stage FROM pending WHERE id='boundary'").fetchall()
        assert stage == 1
    with broker(env) as (_, address), connect(address, b"boundary", True) as sub:
        outgoing = mid.to_bytes(2, "big")
        assert read_frame(sub) == (0x3a, topic + outgoing + b"commit-boundary")
        sub.sendall(frame(0x40, outgoing))
        exchange(sub, 0xc0, b"", 0xd0)
    with closing(sqlite3.connect(db)) as conn:
        assert conn.execute("SELECT count(*) FROM pending WHERE id='boundary'").fetchone() == (0,)

    check_ack_rollback(db, env, slow, started)
    check_takeover_rollback(env, full)
    config.write_text(f'experimental_mqtt5 = true\nstorage_db = "{db}"\n')
    check_pubrel_rollback(db, env, full)


def check_pubrel_rollback(db, env, full):
    topic = field(b"qos2/rollback")
    name = b"qos2-source"
    with broker(env) as (_, addr):
        with connect(addr, b"qos2-observer", False) as sub:
            sub.sendall(frame(0x82, MID + topic + b"\1"))
            assert read_frame(sub) == (0x90, MID + b"\1")
            sub.sendall(frame(0xe0, b""))
            assert sub.recv(1) == b""
        with socket.create_connection(addr, timeout=3) as pub:
            props = b"\x05\x11\xff\xff\xff\xff"
            pub.sendall(frame(0x10, field(b"MQTT") + bytes([5, 2, 0, 0]) + props + field(name)))
            kind, ack = read_frame(pub)
            assert kind == 0x20 and ack[:2] == bytes(2)
            pub.sendall(frame(0x34, topic + MID + b"\0first"))
            assert read_frame(pub) == (0x50, MID)
            full.touch()
            pub.sendall(frame(0x62, MID))
            assert pub.recv(1) == b""  # No PUBCOMP before durable removal.
    full.unlink()
    with closing(sqlite3.connect(db)) as conn:
        assert conn.execute("SELECT mid FROM received WHERE id='qos2-source'").fetchall() == [(int.from_bytes(MID, "big"),)]
    with broker(env) as (_, addr), session(addr, False, 60, True, name=name) as pub:
        pub.sendall(frame(0x3c, topic + MID + b"\0first"))
        assert read_frame(pub) == (0x50, MID)
        exchange(pub, 0x62, MID, 0x70)
        pub.sendall(frame(0x62, MID))
        assert read_frame(pub) == (0x70, MID + b"\x92")
        pub.sendall(frame(0x34, topic + MID + b"\0second"))
        assert read_frame(pub) == (0x50, MID)
        exchange(pub, 0x62, MID, 0x70)
        with connect(addr, b"qos2-observer", True) as sub:
            for payload in (b"first", b"second"):
                kind, body = read_frame(sub)
                assert kind == 0x32 and body.startswith(topic) and body[len(topic)+2:] == payload
                sub.sendall(frame(0x40, body[len(topic):len(topic)+2]))
            exchange(sub, 0xc0, b"", 0xd0)


def check_takeover_rollback(env, full):
    key = field(b"live-owner")
    topic = field(b"takeover/status")
    clean = frame(0x10, field(b"MQTT") + b"\x04\x02\0\0" + key)
    with broker(env) as (_, addr), client(addr) as monitor, socket.create_connection(addr, timeout=3) as owner:
        monitor.sendall(frame(0x82, MID + topic + b"\0"))
        assert read_frame(monitor) == (0x90, MID + b"\0")
        owner.sendall(frame(0x10, field(b"MQTT") + b"\x04\x04\0\0" + key + topic + field(b"offline")))
        assert read_frame(owner) == (0x20, b"\0\0")
        full.touch()
        with socket.create_connection(addr, timeout=3) as replacement:
            replacement.sendall(clean)
            assert replacement.recv(1) == b""
        exchange(owner, 0xc0, b"", 0xd0)
        exchange(monitor, 0xc0, b"", 0xd0)  # No premature Will.
        full.unlink()
        with socket.create_connection(addr, timeout=3) as replacement:
            replacement.sendall(clean)
            assert read_frame(replacement) == (0x20, b"\0\0")
            assert owner.recv(1) == b""
            assert read_frame(monitor) == (0x30, topic + b"offline")
            exchange(monitor, 0xc0, b"", 0xd0)


def check_ack_rollback(db, env, slow, started):
    topic = field(b"batch/failure")
    ids = (b"batch-a", b"batch-b")
    # A deferred foreign key lets both DELETEs succeed and fails only at COMMIT.
    with closing(sqlite3.connect(db)) as conn:
        conn.executescript("""
            CREATE TABLE ack_fault(id TEXT REFERENCES sessions(id) DEFERRABLE INITIALLY DEFERRED);
            CREATE TRIGGER fail_ack AFTER DELETE ON pending WHEN OLD.id='batch-b'
            BEGIN INSERT INTO ack_fault VALUES ('missing-session'); END;
        """)
    mids = []
    with broker({**env, "VIAMQ_TRACE_STORAGE": "1"}) as (proc, address), client(address) as writer:
        with connect(address, ids[0], False) as a, connect(address, ids[1], False) as b:
            for peer in (a, b):
                peer.sendall(frame(0x82, MID + topic + b"\x01"))
                assert read_frame(peer) == (0x90, MID + b"\x01")
            writer.sendall(frame(0x32, topic + MID + b"batch"))
            assert read_frame(writer) == (0x40, MID)
            for peer in (a, b):
                header, body = read_frame(peer)
                assert header == 0x32 and body[len(topic)+2:] == b"batch"
                mids.append(body[len(topic):len(topic)+2])

            slow.touch()
            writer.sendall(frame(0x33, field(b"batch/gate") + MID + b"gate"))
            try:
                deadline = time.monotonic() + 2
                while not started.exists():
                    assert time.monotonic() < deadline, "worker did not reach journal write"
                    time.sleep(.001)
                for peer, mid in zip((a, b), mids):
                    peer.sendall(frame(0x40, mid) + frame(0xc0, b""))
            finally:
                started.unlink(missing_ok=True)
            assert read_frame(writer) == (0x40, MID)
            for peer in (a, b):
                assert peer.recv(1) == b""
        for key, mid in zip(ids, mids):
            with connect(address, key, True) as peer:
                assert read_frame(peer) == (0x3a, topic + mid + b"batch")
        proc.kill()
        _, log = proc.communicate(timeout=3)
        assert any(line.startswith("storage_timing sql_puback_batch ") and line.endswith(" 2")
                   for line in log.splitlines()), log
    with closing(sqlite3.connect(db)) as conn:
        assert conn.execute("SELECT count(*) FROM pending WHERE id IN ('batch-a','batch-b')").fetchone() == (2,)
        conn.execute("DROP TRIGGER fail_ack")
        conn.commit()
    with broker(env) as (_, address):
        for key, mid in zip(ids, mids):
            with connect(address, key, True) as peer:
                assert read_frame(peer) == (0x3a, topic + mid + b"batch")
                peer.sendall(frame(0x40, mid))
                exchange(peer, 0xc0, b"", 0xd0)
    with closing(sqlite3.connect(db)) as conn:
        assert conn.execute("SELECT count(*) FROM pending WHERE id IN ('batch-a','batch-b')").fetchone() == (0,)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wal", action="store_true", help="inject failures into the SQLite WAL file")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory), args.wal)
    print("PASS: journal ENOSPC rollback, restart, live retry, delayed-write probe and recovery before socket write")
