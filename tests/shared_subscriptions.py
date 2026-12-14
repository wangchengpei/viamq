"""Cross-version shared groups, disconnect handoff and SQLite recovery."""
from pathlib import Path
import tempfile

from bridge import MID, instance, publish, sub
from mqtt5_sessions import session
from qos2 import connect, field, frame, read_frame


def drain(sock, v5=False):
    messages = []
    while True:
        header, body = read_frame(sock)
        if (header, body) == (0x30, field(b"barrier") + (b"\0" if v5 else b"")):
            return messages
        prefix = field(b"jobs/a") + (b"\0" if v5 else b"")
        assert header == 0x30 and body.startswith(prefix), (header, body)
        messages.append(body[len(prefix):])


def check(directory):
    config = directory / "broker.toml"
    config.write_text(f'listen="127.0.0.1:0"\nexperimental_mqtt5=true\nstorage_db="{directory / "db"}"\n')
    group = b"$share/workers/jobs/+"
    with instance(config) as (_, port):
        address = ("127.0.0.1", port)
        with connect(address, b"a", False) as a, connect(address, b"pub", False) as pub:
            pub.sendall(frame(0x33, field(b"jobs/a") + MID + b"snapshot"))
            assert read_frame(pub) == (0x40, MID)
            sub(a, b"barrier")
            sub(a, group)
            with session(address, True, 0, False, b"b") as b:
                b.sendall(frame(0x82, MID + b"\0" + field(group) + b"\0" + field(b"barrier") + b"\0"))
                assert read_frame(b) == (0x90, MID + b"\0\0\0")
                batch = [bytes([i]) for i in range(16)]
                for payload in batch:
                    publish(pub, b"jobs/a", payload)
                publish(pub, b"barrier", b"")
                assert sorted(drain(a) + drain(b, v5=True)) == batch
            sub(a, b"$share/other/jobs/+")
            publish(pub, b"jobs/a", b"alone")
            publish(pub, b"barrier", b"")
            assert drain(a) == [b"alone", b"alone"]
            a.sendall(frame(0xa2, MID + field(group)))
            assert read_frame(a) == (0xb0, MID)
            a.sendall(frame(0x82, MID + field(b"$share/other/jobs/+") + b"\x01"))
            assert read_frame(a) == (0x90, MID + b"\x01")
    with instance(config) as (_, port):
        address = ("127.0.0.1", port)
        with connect(address, b"pub", True) as pub:
            publish(pub, b"jobs/a", b"offline")
        with connect(address, b"a", True) as a:
            header, body = read_frame(a)
            prefix = field(b"jobs/a")
            assert header == 0x32 and body.startswith(prefix) and body[len(prefix)+2:] == b"offline"
            a.sendall(frame(0x40, body[len(prefix):len(prefix)+2]))
            with connect(address, b"marker", False) as pub:
                publish(pub, b"barrier", b"")
            assert drain(a) == []


def full_member(directory):
    config = directory / "pressure.toml"
    config.write_text('listen="127.0.0.1:0"\nmax_session_pending_messages=1\nexperimental_mqtt5=true\n'
                      'max_session_pending_bytes=24\nmax_total_pending_bytes=80\n')
    topic = field(b"jobs/a")
    group = field(b"$share/workers/jobs/+")
    with instance(config) as (_, port):
        address = ("127.0.0.1", port)
        with connect(address, b"busy", False) as busy, connect(address, b"pub", False) as pub:
            busy.sendall(frame(0x82, MID + group + b"\x01"))
            assert read_frame(busy) == (0x90, MID + b"\x01")
            publish(pub, b"jobs/a", b"first")
            header, body = read_frame(busy)
            assert header == 0x32 and body[len(topic)+2:] == b"first"
            first_id = body[len(topic):len(topic)+2]
            with connect(address, b"backup", False) as backup:
                backup.sendall(frame(0x82, MID + group + b"\x01"))
                assert read_frame(backup) == (0x90, MID + b"\x01")
                backup.sendall(frame(0xe0, b""))
                assert backup.recv(1) == b""
            publish(pub, b"jobs/a", b"second")
            with connect(address, b"backup", True) as backup:
                header, body = read_frame(backup)
                assert header == 0x32 and body.startswith(topic) and body[len(topic)+2:] == b"second"
                backup.sendall(frame(0x40, body[len(topic):len(topic)+2]))
                backup.sendall(frame(0xe0, b""))
                assert backup.recv(1) == b""
            # Only busy belongs to the second group. Its single slot must go there.
            busy.sendall(frame(0x40, first_id))
            busy.sendall(frame(0x82, MID + field(b"$share/solo/jobs/+") + b"\x01"))
            assert read_frame(busy) == (0x90, MID + b"\x01")
            publish(pub, b"jobs/a", b"third")
            with connect(address, b"backup", True) as backup:
                for peer in (busy, backup):
                    header, body = read_frame(peer)
                    assert header == 0x32 and body.startswith(topic) and body[len(topic)+2:] == b"third"
                    peer.sendall(frame(0x40, body[len(topic):len(topic)+2]))
                backup.sendall(frame(0xe0, b""))
                assert backup.recv(1) == b""

            # The larger group's alternatives have full queues. Choosing busy for
            # the smaller group first must be reversible before either copy is sent.
            for name in (b"blocked-a", b"blocked-b"):
                with connect(address, name, False) as blocked:
                    filters = field(b"$share/solo/jobs/+") + b"\x01" + field(b"seed") + b"\x01"
                    blocked.sendall(frame(0x82, MID + filters))
                    assert read_frame(blocked) == (0x90, MID + b"\x01\x01")
                    blocked.sendall(frame(0xe0, b""))
                    assert blocked.recv(1) == b""
            publish(pub, b"seed", b"fill both queues")
            publish(pub, b"jobs/a", b"fourth")
            with connect(address, b"backup", True) as backup:
                for peer in (busy, backup):
                    header, body = read_frame(peer)
                    assert header == 0x32 and body.startswith(topic) and body[len(topic)+2:] == b"fourth"
                    peer.sendall(frame(0x40, body[len(topic):len(topic)+2]))

        # Both blocked queues still hold 20 bytes. The two copies share the
        # remaining 40 bytes; the subscription identifier costs four of them.
        with session(address, False, 60, True, name=b"busy") as busy, session(
            address, True, 0, False, name=b"sender"
        ) as pub:
            busy.sendall(frame(0x82, MID + b"\x02\x0b\x07" + field(b"$share/solo/jobs/+") + b"\x01"))
            assert read_frame(busy) == (0x90, MID + b"\0\x01")
            for size, ack in ((13, MID + b"\x97"), (12, MID)):
                payload = b"x" * size
                pub.sendall(frame(0x32, topic + MID + b"\0" + payload))
                assert read_frame(pub) == (0x40, ack)
            with connect(address, b"backup", True) as backup:
                for peer, props in ((busy, b"\x02\x0b\x07"), (backup, b"")):
                    header, body = read_frame(peer)
                    assert header == 0x32 and body.startswith(topic) and body[len(topic)+2:] == props + payload
                    peer.sendall(frame(0x40, body[len(topic):len(topic)+2]))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(tmp))
        full_member(Path(tmp))
    print("PASS: shared delivery across MQTT versions, group isolation, handoff and offline recovery")
