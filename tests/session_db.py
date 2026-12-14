"""Crash/restart coverage for durable MQTT session transitions."""
import os
import secrets
import socket
import sqlite3
import tempfile
from pathlib import Path
from contextlib import contextmanager

from broker_stats import expect_stats
from qos2 import connect, exchange, field, frame, read_frame
from retained_db import broker, snapshot, MID, TOPIC


def check(directory):
    db = directory / "broker.sqlite"
    config = directory / "broker.toml"
    config.write_text(f'storage_db = "{db}"\nstats_interval_secs = 1\n')
    env = {**os.environ, "VIAMQ_CONFIG": str(config)}
    env.pop("VIAMQ_AUTH_FILE", None)
    with broker(env) as (proc, address):
        with connect(address, b"sink", False) as sub:
            sub.sendall(frame(0x82, MID + TOPIC + b"\x02"))
            assert read_frame(sub) == (0x90, MID + b"\x02")
        with connect(address, b"source", False) as pub:
            pub.sendall(frame(0x34, TOPIC + MID + b"first"))
            assert read_frame(pub) == (0x50, MID)
            proc.kill()
    with broker(env) as (proc, address):
        expect_stats(proc, pending_messages=1, queued_messages=1, awaiting_puback_or_pubrec=0,
                     awaiting_pubcomp=0, incoming_qos2=1)
        with connect(address, b"source", True) as pub:
            pub.sendall(frame(0x3c, TOPIC + MID + b"first"))
            assert read_frame(pub) == (0x50, MID)
            exchange(pub, 0x62, MID, 0x70)
        with connect(address, b"sink", True) as sub:
            header, delivery = read_frame(sub)
            assert header == 0x34 and delivery.startswith(TOPIC)
            outgoing = delivery[len(TOPIC):len(TOPIC) + 2]
            assert delivery == TOPIC + outgoing + b"first"
            proc.kill()
    with broker(env) as (proc, address), connect(address, b"sink", True) as sub:
        assert read_frame(sub) == (0x3c, delivery)
        expect_stats(proc, pending_messages=1, queued_messages=0, awaiting_puback_or_pubrec=1,
                     awaiting_pubcomp=0, incoming_qos2=0)
        exchange(sub, 0x50, outgoing, 0x62)
        proc.kill()
    with broker(env) as (proc, address), connect(address, b"sink", True) as sub:
        assert read_frame(sub) == (0x62, outgoing)
        expect_stats(proc, pending_messages=1, queued_messages=0, awaiting_puback_or_pubrec=0,
                     awaiting_pubcomp=1, incoming_qos2=0)
        sub.sendall(frame(0x70, outgoing))
        exchange(sub, 0xc0, b"", 0xd0)
        expect_stats(proc, pending_messages=0, queued_messages=0, awaiting_puback_or_pubrec=0,
                     awaiting_pubcomp=0, incoming_qos2=0)
        proc.kill()

    # A failure saving the offline destination also rolls back the retained value.
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TRIGGER fail BEFORE INSERT ON pending BEGIN "
                     "SELECT RAISE(ABORT,'injected queue failure'); END")
    with broker(env) as (_, address), connect(address, b"source", True) as pub:
        pub.sendall(frame(0x35, TOPIC + MID + b"second"))
        assert pub.recv(1) == b""
        snapshot(address, None)
    with sqlite3.connect(db) as conn:
        conn.execute("DROP TRIGGER fail")
    with broker(env) as (proc, address), connect(address, b"source", True) as pub:
        snapshot(address, None)
        pub.sendall(frame(0x3d, TOPIC + MID + b"second"))
        assert read_frame(pub) == (0x50, MID)
        with connect(address, b"sink", True) as sub:
            header, delivery = read_frame(sub)
            assert header == 0x34 and delivery == TOPIC + delivery[len(TOPIC):len(TOPIC)+2] + b"second"
        with socket.create_connection(address, timeout=3) as clean:
            clean.sendall(frame(0x10, field(b"MQTT") + b"\x04\x02\x00\x00" + field(b"sink")))
            assert read_frame(clean) == (0x20, b"\x00\x00")
            proc.kill()
    with broker(env) as (_, address), connect(address, b"sink", False) as sub:
        exchange(sub, 0xc0, b"", 0xd0)


def check_acl(directory):
    config = directory / "secure.toml"
    base = f'storage_db = "{directory / "secure.sqlite"}"\n[auth]\nenabled=true\n'
    old, new, writer = (secrets.token_hex(32) for _ in range(3))
    env = {**os.environ, "VIAMQ_CONFIG": str(config)}

    def policy(token, subscribe):
        text = f'[[auth.accounts]]\nusername="writer"\npassword="{writer}"\npublish = ["#"]\n'
        if token:
            text += f'[[auth.accounts]]\nusername="reader"\npassword="{token}"\nsubscribe = ["{subscribe}"]\n'
        config.write_text(base + text)

    @contextmanager
    def peer(address, token, resumed=False, code=0, name=b"reader", key=b"stable"):
        with socket.create_connection(address, timeout=3) as sock:
            login = field(key) + field(name) + field(token.encode())
            sock.sendall(frame(0x10, field(b"MQTT") + b"\x04\xc0\x00\x00" + login))
            assert read_frame(sock) == (0x20, bytes([resumed, code]))
            yield sock

    def publish(pub, topic, body):
        pub.sendall(frame(0x32, topic + MID + body))
        assert read_frame(pub) == (0x40, MID)

    def subscribe(sub, topic, code):
        sub.sendall(frame(0x82, MID + topic + bytes([1])))
        assert read_frame(sub) == (0x90, MID + bytes([code]))

    keep = field(b"keep")
    policy(old, "#")
    with broker(env) as (proc, address), peer(address, writer, name=b"writer", key=b"pub") as pub:
        with peer(address, old) as sub:
            subscribe(sub, field(b"#"), 1)
            subscribe(sub, keep, 1)
            policy(new, "keep")
            with peer(address, new, code=5):
                pass
            with peer(address, old, key=b"probe"):
                pass
            for topic in [keep, TOPIC]:
                publish(pub, topic, b"inflight")
                header, body = read_frame(sub)
                assert header == 0x32 and body.startswith(topic) and body.endswith(b"inflight")
                if topic == keep:
                    inflight = body
            sub.sendall(frame(0xe0, b""))
            assert sub.recv(1) == b""
        for topic in [keep, TOPIC]:
            publish(pub, topic, b"offline")
        proc.kill()

    with broker(env) as (proc, address), peer(address, old, code=5):
        with peer(address, new, resumed=True) as sub:
            assert read_frame(sub) == (0x3a, inflight)
            sub.sendall(frame(0x40, inflight[len(keep):len(keep)+2]))
            header, queued = read_frame(sub)
            assert header == 0x32 and queued.startswith(keep) and queued[len(keep)+2:] == b"offline"
            sub.sendall(frame(0x40, queued[len(keep):len(keep)+2]))
            subscribe(sub, field(b"#"), 0x80)
            with peer(address, writer, resumed=True, name=b"writer", key=b"pub") as pub:
                publish(pub, TOPIC, b"denied")
                publish(pub, keep, b"allowed")
                header, body = read_frame(sub)
                assert header == 0x32 and body.startswith(keep) and body[len(keep)+2:] == b"allowed"
            exchange(sub, 0xc0, b"", 0xd0)
            proc.kill()

    policy(None, "")
    with broker(env) as (_, address), peer(address, new, code=5):
        pass
    policy(new, "#")
    with broker(env) as (_, address), peer(address, new) as fresh:
        exchange(fresh, 0xc0, b"", 0xd0)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory))
        check_acl(Path(directory))
    print("PASS: session restart, offline delivery, QoS 2 stages, atomic rollback, clean reset, token rotation and ACL revocation")
