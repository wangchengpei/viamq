"""Exercise MQTT 5 session expiry and offline delivery across a broker restart."""
import os
import select
import socket
import sqlite3
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from retained_db import MID, broker, client, field, frame, read_frame


@contextmanager
def session(address, clean, seconds, present, name=b"subscriber", disconnect_seconds=None, receive_maximum=None, packet_limit=None, alias_limit=None):
    props = b"" if seconds is None else b"\x11" + seconds.to_bytes(4, "big")
    if receive_maximum is not None:
        props += b"\x21" + receive_maximum.to_bytes(2, "big")
    if alias_limit is not None:
        props += b"\x22" + alias_limit.to_bytes(2, "big")
    if packet_limit is not None:
        props += b"\x27" + packet_limit.to_bytes(4, "big")
    props = bytes([len(props)]) + props
    with socket.create_connection(address, timeout=3) as sock:
        sock.sendall(frame(0x10, field(b"MQTT") + bytes([5, 2 * clean, 0, 0]) + props + field(name)))
        kind, ack = read_frame(sock)
        assert kind == 0x20 and ack[:2] == bytes([present, 0]), ack
        yield sock
        body = b"" if disconnect_seconds is None else b"\0\x05\x11" + disconnect_seconds.to_bytes(4, "big")
        sock.sendall(frame(0xe0, body))
        assert sock.recv(1) == b""


def unsupported_auth_method(env):
    method = b"\x15" + field(b"SCRAM-SHA-256")
    data = b"\x16" + field(b"\xff\0")
    with broker(env) as (_, addr), session(addr, True, 60, False) as owner:
        for props, refused in [
            (method, True),
            (data + method + b"\x27\0\0\0\x05", True),
            (method + data + b"\x27\0\0\0\x04", False),
            (data, False),
            (method * 2, False),
            (method + data * 2, False),
        ]:
            with socket.create_connection(addr, timeout=3) as peer:
                peer.sendall(frame(0x10, field(b"MQTT") + bytes([5, 2, 0, 0, len(props)])
                                   + props + field(b"subscriber")))
                if refused:
                    assert read_frame(peer) == (0x20, b"\0\x8c\0")
                assert peer.recv(1) == b""
        owner.sendall(frame(0xc0, b""))
        assert read_frame(owner) == (0xd0, b"")


def password_without_username(env):
    will = b"\0" + field(b"status") + field(b"\xff")
    with broker(env) as (_, addr), session(addr, True, 0, False) as owner:
        for will_fields, password, limit, expect_ack in [
            (b"", field(b""), 5, True),
            (will, field(b"\xff\0"), 5, True),
            (b"", field(b"token"), 4, False),
            (will, b"\0\x02x", 5, False),
            (b"", field(b"token") + b"x", 5, False),
        ]:
            with socket.create_connection(addr, timeout=3) as peer:
                flags = 0x46 if will_fields else 0x42
                props = b"\x05\x27" + limit.to_bytes(4, "big")
                peer.sendall(frame(0x10, field(b"MQTT") + bytes([5, flags, 0, 0]) + props
                                   + field(b"subscriber") + will_fields + password))
                if expect_ack:
                    assert read_frame(peer) == (0x20, b"\0\x87\0")
                assert peer.recv(1) == b""
        owner.sendall(frame(0xc0, b""))
        assert read_frame(owner) == (0xd0, b"")


def second_connect(env):
    with broker(env) as (_, addr), session(addr, True, 0, False, name=b"owner") as owner:
        with socket.create_connection(addr, timeout=3) as peer:
            first = field(b"MQTT") + bytes([5, 2, 0, 0, 5, 0x11, 0, 0, 0, 60]) + field(b"first")
            second = field(b"MQTT") + bytes([5, 2, 0, 0, 0]) + field(b"owner")
            peer.sendall(frame(0x10, first) + frame(0x10, second))
            kind, ack = read_frame(peer)
            assert kind == 0x20 and ack[:2] == bytes(2)
            assert read_frame(peer) == (0xe0, b"\x82")
            assert peer.recv(1) == b""
        owner.sendall(frame(0xc0, b""))
        assert read_frame(owner) == (0xd0, b"")
        with session(addr, False, 0, True, name=b"first"):
            pass


def assigned_identifiers(env):
    def connect(sock, clean, expiry):
        props = b"\x05\x11" + expiry.to_bytes(4, "big")
        sock.sendall(frame(0x10, field(b"MQTT") + bytes([5, 2 * clean, 0, 0]) + props + field(b"")))
        kind, ack = read_frame(sock)
        assert kind == 0x20
        return ack

    def assigned(ack):
        assert ack[:2] == bytes(2) and ack[2] == len(ack) - 3
        assert ack[3:12] == bytes([0x22, 0, 16, 0x27, 0, 1, 0, 4, 0x12])
        name = ack[14:]
        assert name and ack[12:] == field(name)
        return name

    with broker(env) as (_, address), socket.create_connection(address, timeout=3) as first:
        name = assigned(connect(first, False, 60))
        with socket.create_connection(address, timeout=3) as second:
            assert assigned(connect(second, True, 0)) != name
        with socket.create_connection(address, timeout=3) as excess:
            assert connect(excess, True, 60) == bytes([0, 0x97, 0])
            assert excess.recv(1) == b""
        first.sendall(frame(0xe0, b""))
        assert first.recv(1) == b""
    with broker(env) as (_, address), session(address, False, 0, True, name=name):
        pass


def disconnect_properties(env):
    topic = field(b"will/disconnect")
    diagnostics = b"\x1f" + field(b"done") + (b"\x26" + field(b"k") + field(b"v")) * 2
    expire_now = b"\x11" + bytes(4)
    with broker(env) as (_, addr), session(addr, True, 0, False, name=b"monitor") as sub:
        sub.sendall(frame(0x82, MID + b"\0" + topic + b"\0"))
        assert read_frame(sub) == (0x90, MID + b"\0\0")
        for reason, props, error in [
            (0, diagnostics + expire_now, None),
            (4, expire_now + diagnostics, None),
            (0x97, diagnostics + expire_now, None),
            (0, expire_now * 2, 0x82),
            (0, expire_now + diagnostics + diagnostics, 0x82),
            (0, expire_now + b"\x1f\0\x01", 0x81),
            (0x8e, b"", 0x82),
        ]:
            with socket.create_connection(addr, timeout=3) as sock:
                connect_props = b"\x05\x11\0\0\0\x3c"
                sock.sendall(frame(0x10, field(b"MQTT") + bytes([5, 6, 0, 0]) + connect_props
                                   + field(b"will-client") + b"\0" + topic + field(b"offline")))
                assert read_frame(sock)[0] == 0x20
                sock.sendall(frame(0xe0, bytes([reason, len(props)]) + props))
                if error is not None:
                    assert read_frame(sock) == (0xe0, bytes([error]))
                assert sock.recv(1) == b""
            if reason or error:
                assert read_frame(sub) == (0x30, topic + b"\0offline")
            with session(addr, False, 0, error is not None, name=b"will-client"):
                pass
            sub.sendall(frame(0xc0, b""))
            assert read_frame(sub) == (0xd0, b"")


def online_takeover(env):
    status, commands = field(b"status/takeover"), field(b"commands/takeover")
    name = field(b"device")
    with broker(env) as (_, addr), session(addr, True, 0, False, name=b"monitor") as monitor:
        monitor.sendall(frame(0x82, MID + b"\0" + status + b"\0"))
        assert read_frame(monitor) == (0x90, MID + b"\0\0")
        for clean, delay in [(False, 60), (False, 0), (True, 60)]:
            with socket.create_connection(addr, timeout=3) as old:
                body = field(b"MQTT") + bytes([5, 6, 0, 0, 5, 0x11, 0, 0, 0, 60]) + name
                will = bytes([5, 0x18, 0, 0, 0, delay]) + status + field(b"old")
                old.sendall(frame(0x10, body + will))
                assert read_frame(old)[0] == 0x20
                old.sendall(frame(0x82, MID + b"\0" + commands + b"\0"))
                assert read_frame(old) == (0x90, MID + b"\0\0")
                with session(addr, clean, 0, not clean, name=b"device") as new:
                    assert read_frame(old) == (0xe0, b"\x8e")
                    assert old.recv(1) == b""
                    new.sendall(frame(0x30, commands + b"\0run") + frame(0x30, status + b"\0ready"))
                    if clean or delay == 0:
                        assert read_frame(monitor) == (0x30, status + b"\0old")
                    assert read_frame(monitor) == (0x30, status + b"\0ready")
                    if not clean:
                        assert read_frame(new) == (0x30, commands + b"\0run")
                    new.sendall(frame(0xc0, b""))
                    assert read_frame(new) == (0xd0, b"")


def keep_alive_timeout(env):
    topic = field(b"status/timeout")
    with broker(env) as (_, address), session(address, True, 0, False) as monitor:
        monitor.sendall(frame(0x82, MID + b"\0" + topic + b"\0"))
        assert read_frame(monitor) == (0x90, MID + b"\0\0")
        for level in (4, 5):
            props = b"\0" if level == 5 else b""
            name = f"idle-{level}".encode()
            with socket.create_connection(address, timeout=4) as idle:
                body = field(b"MQTT") + bytes([level, 6, 0, 1]) + props + field(name)
                idle.sendall(frame(0x10, body + props + topic + field(name)))
                kind, ack = read_frame(idle)
                assert kind == 0x20 and ack[:2] == bytes(2)
                if level == 5:
                    assert read_frame(idle) == (0xe0, b"\x8d")
                assert idle.recv(1) == b""
                assert read_frame(monitor) == (0x30, topic + b"\0" + name)


def server_keep_alive(config, env):
    config.write_text("experimental_mqtt5 = true\nmqtt5_max_keep_alive_secs = 2\n")
    with broker(env) as (_, address):
        for level, requested, overridden in [(5, 0, True), (5, 90, True), (5, 1, False), (5, 2, False), (4, 0, False)]:
            with socket.create_connection(address, timeout=5) as sock:
                props = b"\0" if level == 5 else b""
                body = field(b"MQTT") + bytes([level, 2]) + requested.to_bytes(2, "big")
                sock.sendall(frame(0x10, body + props + field(b"keepalive")))
                kind, ack = read_frame(sock)
                assert kind == 0x20 and ack[:2] == bytes(2)
                if level == 5:
                    assert ack[2] == len(ack) - 3
                    assert ack.endswith(b"\x13\0\x02") == overridden
                else:
                    assert ack == bytes(2)
                if requested == 90:
                    assert read_frame(sock) == (0xe0, b"\x8d")
                    assert sock.recv(1) == b""
                else:
                    sock.sendall(frame(0xe0, b""))


def receive_window(env):
    topic = field(b"window")

    def delivery(sock, header, payload):
        kind, body = read_frame(sock)
        assert kind == header and body.startswith(topic) and body[len(topic)+2:] == b"\0" + payload
        return body[len(topic):len(topic)+2]

    with broker(env) as (_, addr), client(addr) as pub:
        pub.sendall(frame(0x33, topic + MID + b"snapshot"))
        assert read_frame(pub) == (0x40, MID)
        with session(addr, True, 60, False, receive_maximum=2) as sub:
            sub.sendall(frame(0x82, MID + b"\0" + topic + b"\1"))
            assert read_frame(sub) == (0x90, MID + b"\0\1")
            snapshot = delivery(sub, 0x33, b"snapshot")
            for payload in (b"first", b"waiting"):
                pub.sendall(frame(0x32, topic + MID + payload))
                assert read_frame(pub) == (0x40, MID)
            first = delivery(sub, 0x32, b"first")
            pub.sendall(frame(0x30, topic + b"qos0"))
            assert read_frame(sub) == (0x30, topic + b"\0qos0")
            assert not select.select([sub], [], [], 0.1)[0]
    with broker(env) as (_, addr), session(addr, False, 0, True, receive_maximum=1) as sub:
        assert delivery(sub, 0x3b, b"snapshot") == snapshot
        sub.sendall(frame(0x40, first))  # Still outside this connection's window.
        sub.sendall(frame(0xc0, b""))
        assert read_frame(sub) == (0xd0, b"")
        assert not select.select([sub], [], [], 0.1)[0]
        sub.sendall(frame(0x40, snapshot + b"\x97"))
        assert delivery(sub, 0x3a, b"first") == first
        assert not select.select([sub], [], [], 0.1)[0]
        sub.sendall(frame(0x40, first))
        waiting = delivery(sub, 0x32, b"waiting")
        with session(addr, True, 0, False, name=b"source") as pub:
            pub.sendall(frame(0x32, topic + MID + b"\x05\x02\0\0\0\1expires"))
            assert read_frame(pub) == (0x40, MID)
            pub.sendall(frame(0x32, topic + MID + b"\0fresh"))
            assert read_frame(pub) == (0x40, MID)
        time.sleep(1.1)
        sub.sendall(frame(0x40, waiting))
        fresh = delivery(sub, 0x32, b"fresh")
        sub.sendall(frame(0x40, fresh))


def subscriber_puback(env):
    topic = field(b"puback")
    with broker(env) as (_, address), session(address, True, 60, False) as sub, client(address) as pub:
        sub.sendall(frame(0x82, MID + b"\0" + topic + b"\1"))
        assert read_frame(sub) == (0x90, MID + b"\0\1")
        for reason, payload in [(0x97, b"rejected"), (0, b"accepted")]:
            pub.sendall(frame(0x32, topic + MID + payload))
            assert read_frame(pub) == (0x40, MID)
            header, body = read_frame(sub)
            assert header == 0x32 and body.startswith(topic) and body[len(topic)+2:] == b"\0" + payload
            props = b"\x1f" + field(payload) + b"\x26" + field(b"source") + field(b"app")
            sub.sendall(frame(0x40, body[len(topic):len(topic)+2] + bytes([reason, len(props)]) + props))
        sub.sendall(frame(0xc0, b""))
        assert read_frame(sub) == (0xd0, b"")
    with broker(env) as (_, address), session(address, False, 0, True) as sub:
        sub.sendall(frame(0xc0, b""))
        assert read_frame(sub) == (0xd0, b"")


def drop_with_will(address, name, expiry, delay, retain=False, lifetime=None, qos=0, crash=None):
    with socket.create_connection(address, timeout=3) as sock:
        props = b"\x05\x11" + expiry.to_bytes(4, "big")
        properties = b"\x18" + delay.to_bytes(4, "big")
        if lifetime is not None:
            properties += b"\x02" + lifetime.to_bytes(4, "big")
        will_props = bytes([len(properties)]) + properties
        body = field(b"MQTT") + bytes([5, 6 | (qos << 3) | (32 * retain), 0, 0]) + props + field(name)
        sock.sendall(frame(0x10, body + will_props + field(b"status") + field(name)))
        kind, ack = read_frame(sock)
        assert kind == 0x20 and ack[:2] == bytes(2)
        if crash is not None:
            crash.kill()
            crash.wait(timeout=5)
            return
        sock.shutdown(socket.SHUT_WR)
        assert sock.recv(1) == b""


def expiring_wills(env):
    topic = field(b"status")
    def subscribe(sock):
        sock.sendall(frame(0x82, MID + b"\0" + topic + b"\0"))
        assert read_frame(sock) == (0x90, MID + b"\0\0")

    with broker(env) as (_, address):
        drop_with_will(address, b"timed", 60, 2, retain=True, lifetime=1)
    time.sleep(2.1)
    with broker(env) as (_, address), session(address, True, 0, False, name=b"monitor") as monitor:
        subscribe(monitor)
        header, body = read_frame(monitor)
        assert header in (0x30, 0x31) and body == topic + bytes([5, 2, 0, 0, 0, 1]) + b"timed"
        time.sleep(1.1)
        subscribe(monitor)
        monitor.sendall(frame(0xc0, b""))
        assert read_frame(monitor) == (0xd0, b"")
        with session(address, False, 0, True, name=b"timed"):
            pass
        with client(address) as pub:
            pub.sendall(frame(0x33, topic + MID + b"old"))
            assert read_frame(pub) == (0x40, MID)
        assert read_frame(monitor) == (0x30, topic + b"\0old")
        drop_with_will(address, b"zero", 0, 0, retain=True, lifetime=0)
        subscribe(monitor)
        monitor.sendall(frame(0xc0, b""))
        assert read_frame(monitor) == (0xd0, b"")


def delayed_wills(address):
    topic = field(b"status")
    with client(address) as observer:
        observer.sendall(frame(0x82, MID + topic + b"\0"))
        assert read_frame(observer) == (0x90, MID + b"\0")
        for name, expiry, delay in [(b"delay", 1, 1), (b"expiry", 1, 60)]:
            drop_with_will(address, name, expiry, delay)
            assert not select.select([observer], [], [], 0.3)[0]
            assert read_frame(observer) == (0x30, topic + name)
        drop_with_will(address, b"resume", 60, 1)
        with session(address, False, 0, True, name=b"resume"):
            assert not select.select([observer], [], [], 1.2)[0]
        drop_with_will(address, b"fresh", 60, 60)
        with session(address, True, 0, False, name=b"fresh"):
            assert read_frame(observer) == (0x30, topic + b"fresh")
        drop_with_will(address, b"short", 60, 1)
        assert read_frame(observer) == (0x30, topic + b"short")
        with session(address, False, 0, True, name=b"short"):
            pass


def restart_wills(env):
    topic = field(b"status")
    with broker(env) as (proc, address):
        drop_with_will(address, b"online", 60, 0, retain=True, crash=proc)
    with broker(env) as (_, address), client(address) as observer:
        observer.sendall(frame(0x82, MID + topic + b"\0"))
        assert read_frame(observer) == (0x90, MID + b"\0")
        assert read_frame(observer) == (0x31, topic + b"online")
        observer.sendall(frame(0x31, topic))
        assert read_frame(observer) == (0x30, topic)
        with session(address, False, 0, True, name=b"online"):
            pass
    with broker(env) as (_, address):
        drop_with_will(address, b"timer", 60, 2, qos=2)
    with broker(env) as (_, address), client(address) as observer:
        observer.sendall(frame(0x82, MID + topic + b"\0"))
        assert read_frame(observer) == (0x90, MID + b"\0")
        assert read_frame(observer) == (0x30, topic + b"timer")
        with session(address, False, 0, True, name=b"timer"):
            pass
    with broker(env) as (proc, address):
        drop_with_will(address, b"resume", 60, 2, retain=True)
        proc.kill()
    with broker(env) as (_, address):
        with session(address, False, 60, True, name=b"resume"):
            pass
    time.sleep(2.1)
    with broker(env) as (_, address):
        with client(address) as observer:
            observer.sendall(frame(0x82, MID + topic + b"\0"))
            assert read_frame(observer) == (0x90, MID + b"\0")
            observer.sendall(frame(0xc0, b""))
            assert read_frame(observer) == (0xd0, b"")
        with session(address, False, 0, True, name=b"resume"):
            pass
        drop_with_will(address, b"due", 1, 60, retain=True)
    time.sleep(1.1)
    with broker(env) as (_, address), client(address) as observer:
        observer.sendall(frame(0x82, MID + topic + b"\0"))
        assert read_frame(observer) == (0x90, MID + b"\0")
        assert read_frame(observer) == (0x31, topic + b"due")
        observer.sendall(frame(0x31, topic))
        assert read_frame(observer) == (0x30, topic)
        observer.sendall(frame(0xc0, b""))
        assert read_frame(observer) == (0xd0, b"")
    with broker(env) as (_, address), client(address) as observer:
        observer.sendall(frame(0x82, MID + topic + b"\0"))
        assert read_frame(observer) == (0x90, MID + b"\0")
        observer.sendall(frame(0xc0, b""))
        assert read_frame(observer) == (0xd0, b"")


def retain_as_published(env):
    topic = field(b"rap/status")

    def subscribe(sub, options):
        sub.sendall(frame(0x82, MID + b"\0" + topic + bytes([options])))
        assert read_frame(sub) == (0x90, MID + b"\0\1")

    def publish(pub, payload, retain):
        pub.sendall(frame(0x32 | retain, topic + MID + payload))
        assert read_frame(pub) == (0x40, MID)

    def delivery(sub, payload, retain):
        header, body = read_frame(sub)
        assert header == 0x32 | retain and body.startswith(topic)
        assert body[len(topic) + 2:] == b"\0" + payload
        sub.sendall(frame(0x40, body[len(topic):len(topic) + 2]))

    with broker(env) as (_, address), session(address, True, 60, False) as sub:
        subscribe(sub, 0x29)  # QoS 1, preserve RETAIN, skip retained snapshot.
    with broker(env) as (_, address), client(address) as pub:
        publish(pub, b"offline", True)
    with broker(env) as (_, address), client(address) as pub:
        with session(address, False, 60, True) as sub:
            delivery(sub, b"offline", True)
            publish(pub, b"live", False)
            delivery(sub, b"live", False)
            publish(pub, b"", True)
            delivery(sub, b"", True)
            subscribe(sub, 0x21)  # Replace the same subscription with RAP disabled.
    with broker(env) as (_, address), client(address) as pub:
        with session(address, False, 0, True) as sub:
            publish(pub, b"updated", True)
            delivery(sub, b"updated", False)
            subscribe(sub, 1)
            delivery(sub, b"updated", True)


def no_local(env):
    topic = field(b"no-local")
    def subscribe(sub, options):
        sub.sendall(frame(0x82, MID + b"\0" + topic + bytes([options])))
        assert read_frame(sub) == (0x90, MID + b"\0\0")

    def expect_quiet(sub):
        sub.sendall(frame(0xc0, b""))
        assert read_frame(sub) == (0xd0, b"")

    with broker(env) as (_, address), session(address, True, 60, False) as sub:
        subscribe(sub, 4)
        expect_quiet(sub)
        subscribe(sub, 0)
        assert read_frame(sub) == (0x31, topic + b"\0legacy")
        subscribe(sub, 4)
        sub.sendall(frame(0x33, topic + MID + b"\0own"))
        assert read_frame(sub) == (0x40, MID)
        expect_quiet(sub)
    with broker(env) as (_, address), session(address, False, 60, True) as sub:
        sub.sendall(frame(0x30, topic + b"\0own-live"))
        expect_quiet(sub)
        subscribe(sub, 4)
        expect_quiet(sub)
        with client(address) as other:
            other.sendall(frame(0x33, topic + MID + b"other"))
            assert read_frame(other) == (0x40, MID)
        assert read_frame(sub) == (0x30, topic + b"\0other")
    with broker(env) as (_, address), session(address, False, 0, True) as sub:
        subscribe(sub, 4)
        assert read_frame(sub) == (0x31, topic + b"\0other")
        subscribe(sub, 0x20)
        sub.sendall(frame(0x31, topic + b"\0"))
        assert read_frame(sub) == (0x30, topic + b"\0")


def immediate_expiry(env):
    topic = field(b"expiring")
    expired = bytes([5, 2, 0, 0, 0, 0])
    with broker(env) as (_, address):
        with session(address, True, 60, False) as sub:
            sub.sendall(frame(0x82, MID + b"\0" + topic + b"\1"))
            assert read_frame(sub) == (0x90, MID + b"\0\1")
        with session(address, True, 0, False, name=b"pub") as pub, client(address) as online:
            pub.sendall(frame(0x31, topic + b"\0old"))
            pub.sendall(frame(0xc0, b""))
            assert read_frame(pub) == (0xd0, b"")
            online.sendall(frame(0x82, MID + topic + b"\0"))
            assert read_frame(online) == (0x90, MID + b"\0")
            assert read_frame(online) == (0x31, topic + b"old")
            pub.sendall(frame(0x33, topic + MID + expired + b"stale"))
            assert read_frame(pub) == (0x40, MID)
            pub.sendall(frame(0x30, topic + expired + b"also stale"))
            pub.sendall(frame(0x32, topic + MID + b"\0marker"))
            assert read_frame(pub) == (0x40, MID)
            assert read_frame(online) == (0x30, topic + b"marker")
    with broker(env) as (_, address), session(address, False, 0, True) as sub:
        header, body = read_frame(sub)
        assert header == 0x32 and body.startswith(topic) and body[len(topic)+2:] == b"\0marker"
        sub.sendall(frame(0x40, body[len(topic):len(topic)+2]))
        sub.sendall(frame(0x82, MID + b"\0" + topic + b"\0"))
        assert read_frame(sub) == (0x90, MID + b"\0\0")
        sub.sendall(frame(0xc0, b""))
        assert read_frame(sub) == (0xd0, b"")


def positive_expiry(env):
    base = field(b"ttl/+")
    def subscribe(sock):
        sock.sendall(frame(0x82, MID + b"\0" + base + b"\1"))
        assert read_frame(sock) == (0x90, MID + b"\0\1")

    def delivery(sock, header):
        kind, body = read_frame(sock)
        topic = field(b"ttl/long")
        assert kind == header and body.startswith(topic)
        mid, props = body[len(topic):len(topic)+2], body[len(topic)+2:]
        assert props[:2] == bytes([5, 2]) and props[6:] == b"value"
        assert 0 < int.from_bytes(props[2:6], "big") < 30
        sock.sendall(frame(0x40, mid))

    with broker(env) as (_, address):
        with session(address, True, 60, False) as sub:
            subscribe(sub)
        with session(address, True, 0, False, name=b"pub") as pub:
            for name, ttl in [(b"short", 1), (b"long", 30)]:
                pub.sendall(frame(0x33, field(b"ttl/" + name) + MID + bytes([5, 2]) +
                                  ttl.to_bytes(4, "big") + b"value"))
                assert read_frame(pub) == (0x40, MID)
    time.sleep(1.1)
    with broker(env) as (_, address), session(address, False, 0, True) as sub:
        delivery(sub, 0x32)
        subscribe(sub)
        delivery(sub, 0x33)
        sub.sendall(frame(0xc0, b""))
        assert read_frame(sub) == (0xd0, b"")


def packet_size_limit(config, env):
    for limit, encoded, over in [(127, b"\x7f", b"\x80\x01"), (128, b"\x80\x01", b"\x81\x01")]:
        config.write_text(f"experimental_mqtt5 = true\nmax_remaining_length = {limit}\n")
        with broker(env) as (_, addr), socket.create_connection(addr, timeout=3) as sock:
            sock.sendall(frame(0x10, field(b"MQTT") + bytes([5, 2, 0, 0, 0]) + field(b"limit")))
            kind, ack = read_frame(sock)
            maximum = 1 + len(encoded) + limit
            assert kind == 0x20 and ack[:2] == bytes(2)
            assert ack.endswith(b"\x27" + maximum.to_bytes(4, "big"))
            body = field(b"t") + MID + b"\0"
            sock.sendall(b"\x32" + encoded + body.ljust(limit, b"x"))
            assert read_frame(sock) == (0x40, MID)
            sock.sendall(b"\x32" + over)
            assert read_frame(sock) == (0xe0, b"\x95")
            assert sock.recv(1) == b""
        with broker(env) as (_, addr), socket.create_connection(addr, timeout=3) as sock:
            sock.sendall(frame(0x10, field(b"MQTT") + bytes([5, 2, 0, 0, 0]) + field(b"alias-limit")))
            assert read_frame(sock)[0] == 0x20
            name = b"t" * 32
            alias = bytes([3, 0x23, 0, 1])
            sock.sendall(frame(0x32, field(name) + MID + alias))
            assert read_frame(sock) == (0x40, MID)
            exact = b"x" * (limit - len(field(name)) - len(MID))
            sock.sendall(frame(0x32, field(b"") + MID + alias + exact))
            assert read_frame(sock) == (0x40, MID)
            sock.sendall(frame(0x32, field(b"") + MID + alias + exact + b"x"))
            assert read_frame(sock) == (0xe0, b"\x97")



def shared_no_local(env):
    known, new = field(b"existing"), field(b"new")
    shared = field(b"$share/workers/jobs/+")
    with broker(env) as (_, addr), socket.create_connection(addr, timeout=3) as sub:
        connect = field(b"MQTT") + bytes([5, 2, 0, 0, 5, 0x11, 0, 0, 0, 60]) + field(b"subscriber")
        sub.sendall(frame(0x10, connect))
        kind, ack = read_frame(sub)
        assert kind == 0x20 and ack[:2] == bytes(2)
        sub.sendall(frame(0x82, MID + b"\0" + known + b"\x05"))
        assert read_frame(sub) == (0x90, MID + b"\0\1")
        sub.sendall(frame(0x82, MID + b"\0" + new + b"\1" + shared + b"\x05"))
        assert read_frame(sub) == (0xe0, b"\x82")
        assert sub.recv(1) == b""
    with broker(env) as (_, addr), session(addr, False, 0, True) as sub:
        sub.sendall(frame(0xa2, MID + b"\0" + known + new + shared))
        assert read_frame(sub) == (0xb0, MID + b"\0\0\x11\x11")


def subscription_ack_limit(env):
    known, new = field(b"known"), field(b"new")
    with broker(env) as (_, addr):
        with session(addr, True, 60, False, packet_limit=13) as sub:
            sub.sendall(frame(0x82, MID + b"\0" + (known + b"\1") * 8))
            assert read_frame(sub) == (0x90, MID + b"\0" + b"\1" * 8)
        for header, item in [(0x82, new + b"\1"), (0xa2, known)]:
            with socket.create_connection(addr, timeout=3) as sub:
                props = b"\x0a\x11\0\0\0\x3c\x27\0\0\0\x0d"
                sub.sendall(frame(0x10, field(b"MQTT") + bytes([5, 0, 0, 0]) + props + field(b"subscriber")))
                kind, ack = read_frame(sub)
                assert kind == 0x20 and ack[:2] == b"\1\0"
                sub.sendall(frame(header, MID + b"\0" + item * 9))
                assert sub.recv(1) == b""
    with broker(env) as (_, addr), session(addr, False, 0, True, packet_limit=13) as sub:
        sub.sendall(frame(0xa2, MID + b"\0" + known + new * 7))
        assert read_frame(sub) == (0xb0, MID + b"\0\0" + b"\x11" * 7)


def outbound_packet_limit(env):
    # A named client needs 13 bytes for the default success CONNACK.
    with broker(env) as (_, addr), session(addr, True, 0, False, packet_limit=13) as owner:
        with socket.create_connection(addr, timeout=3) as tiny:
            props = b"\x05\x27\0\0\0\x0c"
            tiny.sendall(frame(0x10, field(b"MQTT") + bytes([5, 2, 0, 0]) + props + field(b"subscriber")))
            assert tiny.recv(1) == b""
        owner.sendall(frame(0xc0, b""))
        assert read_frame(owner) == (0xd0, b"")
    topic = field(b"size")
    small = b"s" * 13  # fixed header 2 + topic 6 + packet ID 2 + properties length 1
    large = small + b"L"
    with broker(env) as (_, addr), client(addr) as pub:
        pub.sendall(frame(0x33, topic + MID + large))
        assert read_frame(pub) == (0x40, MID)
        with socket.create_connection(addr, timeout=3) as control:
            props = b"\x05\x27\0\0\0\x18"
            control.sendall(frame(0x10, field(b"MQTT") + bytes([5, 2, 0, 0]) + props + field(b"control")))
            kind, ack = read_frame(control)
            assert kind == 0x20 and ack[:2] == bytes(2)
            control.sendall(frame(0x82, MID + b"\0" + (field(b"x") + b"\0") * 20))
            assert control.recv(1) == b""  # The 25-byte SUBACK cannot fit.
        with session(addr, True, 60, False, packet_limit=24, receive_maximum=1) as sub:
            sub.sendall(frame(0x82, MID + b"\0" + topic + b"\1"))
            assert read_frame(sub) == (0x90, MID + b"\0\1")
            with socket.create_connection(addr, timeout=3) as tiny:
                props = b"\x05\x27\0\0\0\1"
                tiny.sendall(frame(0x10, field(b"MQTT") + bytes([5, 2, 0, 0]) + props + field(b"subscriber")))
                assert tiny.recv(1) == b""
            pub.sendall(frame(0x30, topic + b"x" * 16))  # 25 bytes at QoS 0.
            for payload in (large, small):
                pub.sendall(frame(0x32, topic + MID + payload))
                assert read_frame(pub) == (0x40, MID)
            kind, body = read_frame(sub)
            assert kind == 0x32 and body[len(topic)+2:] == b"\0" + small
            sub.sendall(frame(0x40, body[len(topic):len(topic)+2]))
        for payload in (large, small):
            pub.sendall(frame(0x32, topic + MID + payload))
            assert read_frame(pub) == (0x40, MID)
    with broker(env) as (_, addr), session(addr, False, 60, True, packet_limit=24) as sub:
        kind, body = read_frame(sub)
        assert kind == 0x32 and body[len(topic)+2:] == b"\0" + small
        sub.sendall(frame(0x40, body[len(topic):len(topic)+2]))
    with broker(env) as (_, addr), session(addr, False, 0, True) as sub:
        sub.sendall(frame(0xc0, b""))
        assert read_frame(sub) == (0xd0, b"")
        sub.sendall(frame(0x82, MID + b"\0" + topic + b"\1"))
        assert read_frame(sub) == (0x90, MID + b"\0\1")
        kind, body = read_frame(sub)
        assert kind == 0x33 and body[len(topic)+2:] == b"\0" + large
        sub.sendall(frame(0x40, body[len(topic):len(topic)+2]))


def subscription_user_properties(env):
    topic = field(b"metadata/test")
    prop = b"\x26" + field(b"tag") + field("车辆".encode())
    props = bytes([2 * len(prop)]) + prop + prop
    with broker(env) as (_, addr), session(addr, True, 60, False) as sub, client(addr) as pub:
        sub.sendall(frame(0x82, MID + props + topic + b"\0"))
        assert read_frame(sub) == (0x90, MID + b"\0\0")
        pub.sendall(frame(0x30, topic + b"ok"))
        assert read_frame(sub) == (0x30, topic + b"\0ok")
        sub.sendall(frame(0xa2, MID + props + topic + topic))
        assert read_frame(sub) == (0xb0, MID + b"\0\0\x11")
    with broker(env) as (_, addr), session(addr, False, 0, True) as sub:
        sub.sendall(frame(0xa2, MID + props + topic))
        assert read_frame(sub) == (0xb0, MID + b"\0\x11")


def resubscribe_at_capacity(env):
    first, second = field(b"replace/a"), field(b"replace/b")
    with broker(env) as (_, addr), client(addr) as pub, session(addr, True, 60, False) as sub:
        for topic in (first, second):
            pub.sendall(frame(0x33, topic + MID + b"snapshot"))
            assert read_frame(pub) == (0x40, MID)
        # One snapshot fills the quota. Replace the first filter and retry the second without replay.
        filters = first + b"\1" + second + b"\1" + first + b"\x18" + second + b"\x20"
        sub.sendall(frame(0x82, MID + b"\0" + filters))
        assert read_frame(sub) == (0x90, MID + b"\0\1\x97\0\0")
        header, body = read_frame(sub)
        assert header == 0x33 and body.startswith(first) and body[len(first)+2:] == b"\0snapshot"
        snapshot = body
    with broker(env) as (_, addr), client(addr) as pub, session(addr, False, 0, True) as sub:
        assert read_frame(sub) == (0x3b, snapshot)
        sub.sendall(frame(0x40, snapshot[len(first):len(first)+2]))
        for topic, header in [(first, 0x31), (second, 0x30)]:
            pub.sendall(frame(0x33, topic + MID + b"live"))
            assert read_frame(pub) == (0x40, MID)
            assert read_frame(sub) == (header, topic + b"\0live")


def subscription_identifiers(env):
    topic = field(b"ids/a")
    first, second = b"\x0b\x80\x01", b"\x0b\x07"
    def subscribe(sock, path, prop):
        sock.sendall(frame(0x82, MID + bytes([len(prop)]) + prop + field(path) + b"\x01"))
        assert read_frame(sock) == (0x90, MID + b"\0\x01")

    def delivery(sock, kind, payload, properties):
        header, body = read_frame(sock)
        assert header == kind and body.startswith(topic)
        mid = body[len(topic):len(topic)+2]
        assert body[len(topic)+2:] in [bytes([len(p)]) + p + payload for p in properties], body
        return mid

    with broker(env) as (_, addr), client(addr) as pub:
        pub.sendall(frame(0x33, topic + MID + b"retained"))
        assert read_frame(pub) == (0x40, MID)
        with session(addr, True, 60, False) as sub:
            subscribe(sub, b"ids/#", first)
            mid = delivery(sub, 0x33, b"retained", [first])
            sub.sendall(frame(0x40, mid))
            subscribe(sub, b"ids/+", second)
            mid = delivery(sub, 0x33, b"retained", [second])
            sub.sendall(frame(0x40, mid))
        pub.sendall(frame(0x32, topic + MID + b"offline"))
        assert read_frame(pub) == (0x40, MID)
    with broker(env) as (_, addr), session(addr, False, 60, True) as sub:
        mid = delivery(sub, 0x32, b"offline", [first + second, second + first])
        subscribe(sub, b"ids/+", b"")
        retained = delivery(sub, 0x33, b"retained", [b""])
        sub.sendall(frame(0x40, retained))
    with broker(env) as (_, addr), session(addr, False, 0, True) as sub, client(addr) as pub:
        assert delivery(sub, 0x3a, b"offline", [first + second, second + first]) == mid
        sub.sendall(frame(0x40, mid))
        pub.sendall(frame(0x32, topic + MID + b"live"))
        assert read_frame(pub) == (0x40, MID)
        sub.sendall(frame(0x40, delivery(sub, 0x32, b"live", [first])))

        shared = b"\x0b\xff\xff\xff\x7f"
        subscribe(sub, b"ids/+", first)
        sub.sendall(frame(0x40, delivery(sub, 0x33, b"retained", [first])))
        subscribe(sub, b"$share/workers/ids/+", shared)
        pub.sendall(frame(0x32, topic + MID + b"combined"))
        assert read_frame(pub) == (0x40, MID)
        # Ordinary subscriptions share one delivery. The group has its own copy.
        sub.sendall(frame(0x40, delivery(sub, 0x32, b"combined", [first * 2])))
        sub.sendall(frame(0x40, delivery(sub, 0x32, b"combined", [shared])))


def request_response(env):
    command, inbox = field(b"commands/map"), field(b"reply/client")
    with broker(env) as (_, addr), session(addr, True, 0, False, name=b"caller") as caller, \
            session(addr, True, 0, False, name=b"handler") as handler:
        for sock, topic in ((handler, command), (caller, inbox)):
            sock.sendall(frame(0x82, MID + b"\0" + topic + b"\0"))
            assert read_frame(sock) == (0x90, MID + b"\0\0")

        requests = [(field(b"\0\xff"), b"first"), (field(b""), b"second")]
        for token, payload in requests:
            props = b"\x08" + inbox + b"\x09" + token
            caller.sendall(frame(0x30, command + bytes([len(props)]) + props + payload))

        replies = []
        for token, payload in requests:
            props = b"\x08" + inbox + b"\x09" + token
            assert read_frame(handler) == (0x30, command + bytes([len(props)]) + props + payload)
            response = inbox + bytes([1 + len(token)]) + b"\x09" + token + payload
            replies.append(response)
        for response in reversed(replies):
            handler.sendall(frame(0x30, response))
        for response in reversed(replies):
            assert read_frame(caller) == (0x30, response)


def payload_formats(env):
    topic = field(b"format/state")
    binary, utf8 = b"\x02\x01\0", b"\x02\x01\x01"
    text = "已连接".encode()
    key = field(b"tag")
    pairs = b"\x26" + key + field("车辆".encode()) + b"\x26" + key + field(b"")
    metadata = b"\x08" + field(b"reply/state") + b"\x09" + field(b"\xff\0") + pairs
    metadata += b"\x03" + field("text/车辆".encode())
    props = bytes([2 + len(metadata)]) + utf8[1:] + metadata

    def subscribe(sock):
        sock.sendall(frame(0x82, MID + b"\0" + topic + b"\x01"))
        assert read_frame(sock) == (0x90, MID + b"\0\x01")

    with broker(env) as (_, addr), session(addr, True, 0, False, name=b"format-pub") as pub:
        with session(addr, True, 60, False) as sub:
            subscribe(sub)
            pub.sendall(frame(0x30, topic + bytes([len(metadata)]) + metadata + text))
            assert read_frame(sub) == (0x30, topic + bytes([len(metadata)]) + metadata + text)
            pub.sendall(frame(0x30, topic + binary + b"\xff\0"))
            assert read_frame(sub) == (0x30, topic + binary + b"\xff\0")
        pub.sendall(frame(0x33, topic + MID + props + text))
        assert read_frame(pub) == (0x40, MID)
        with socket.create_connection(addr, timeout=3) as sock:
            connect_props = b"\x05\x11\0\0\0\x3c"
            will = bytes([7 + len(metadata)]) + metadata + b"\x18\0\0\0\x3c\x01\x01"
            sock.sendall(frame(0x10, field(b"MQTT") + bytes([5, 6, 0, 0]) + connect_props
                               + field(b"format-will") + will + topic + field(b"offline")))
            assert read_frame(sock)[0] == 0x20
            sock.shutdown(socket.SHUT_WR)
            assert sock.recv(1) == b""

    with broker(env) as (_, addr), session(addr, False, 0, True) as sub:
        for header in (0x32, 0x33):
            if header == 0x33:
                subscribe(sub)
            kind, body = read_frame(sub)
            assert kind == header and body.startswith(topic) and body[len(topic)+2:] == props + text
            sub.sendall(frame(0x40, body[len(topic):len(topic)+2]))
        with client(addr) as legacy:
            legacy.sendall(frame(0x82, MID + topic + b"\0"))
            assert read_frame(legacy) == (0x90, MID + b"\0")
            assert read_frame(legacy) == (0x31, topic + text)
        with session(addr, True, 0, False, name=b"format-will"):
            assert read_frame(sub) == (0x30, topic + props + b"offline")


def user_property_limits(config, env):
    name, payload = b"meta/limit", b"ok"
    topic = field(name)
    pair = b"\x26" + field(b"k") + field(b"v")
    budget = len(name) + len(payload) + len(pair)
    config.write_text(f"experimental_mqtt5 = true\nmax_session_pending_bytes = {budget}\n"
                      f"max_retained_bytes = {budget}\n")
    body = topic + MID + bytes([len(pair)]) + pair + payload
    packet_size = 2 + len(body)
    with broker(env) as (_, addr), session(addr, True, 0, False, name=b"source") as pub:
        for limit in (packet_size, packet_size - 1):
            with session(addr, True, 0, False, packet_limit=limit) as sub:
                sub.sendall(frame(0x82, MID + b"\0" + topic + b"\x21"))  # Skip retained replay.
                assert read_frame(sub) == (0x90, MID + b"\0\x01")
                for header in (0x32, 0x33):
                    pub.sendall(frame(header, body + b"!"))
                    assert read_frame(pub) == (0x40, MID + b"\x97")
                pub.sendall(frame(0x33, body))
                assert read_frame(pub) == (0x40, MID)
                if limit == packet_size:
                    assert read_frame(sub) == (0x32, body)
                    sub.sendall(frame(0x40, MID))
                sub.sendall(frame(0xc0, b""))
                assert read_frame(sub) == (0xd0, b"")


def outbound_aliases(env):
    name = field(b"down/one")
    binding = bytes([3, 0x23, 0, 1])
    with broker(env) as (_, addr), session(addr, True, 0, False, name=b"source") as pub:
        for fresh in (True, False):
            with session(addr, fresh, 60, not fresh, name=b"alias-sink", packet_limit=32, alias_limit=1) as sub:
                if fresh:
                    sub.sendall(frame(0x82, MID + b"\0" + field(b"down/#") + b"\0"))
                    assert read_frame(sub) == (0x90, MID + b"\0\0")
                for topic, payload, prefix in (
                    (name, b"x" * 19, name + b"\0"),  # Full topic fits only without the binding.
                    (name, b"bind", name + binding),
                    (name, b"x" * 24, field(b"") + binding),  # Fits only with the alias.
                    (field(b"down/two"), b"full", field(b"down/two") + b"\0"),
                ):
                    pub.sendall(frame(0x30, topic + b"\0" + payload))
                    assert read_frame(sub) == (0x30, prefix + payload)


def topic_aliases(env):
    first, second = field(b"alias/one"), field(b"alias/two")
    alias = bytes([3, 0x23, 0, 16])
    empty = field(b"")
    with broker(env) as (_, addr), client(addr) as sub:
        sub.sendall(frame(0x82, MID + field(b"alias/#") + b"\0"))
        assert read_frame(sub) == (0x90, MID + b"\0")
        with session(addr, True, 60, False, name=b"alias-source") as pub:
            for sent, resolved, props, header in [
                (first, first, alias, 0x32),
                (empty, first, alias, 0x32),
                (second, second, alias, 0x32),
                (empty, second, bytes([8, 2, 0, 0, 0, 60, 0x23, 0, 16]), 0x33),
            ]:
                pub.sendall(frame(header, sent + MID + props + b"value"))
                assert read_frame(pub) == (0x40, MID)
                assert read_frame(sub) == (0x30, resolved + b"value")
        with client(addr) as replay:
            replay.sendall(frame(0x82, MID + second + b"\0"))
            assert read_frame(replay) == (0x90, MID + b"\0")
            assert read_frame(replay) == (0x31, second + b"value")
        for number, reason in [(16, 0x82), (0, 0x94), (17, 0x94)]:
            with socket.create_connection(addr, timeout=3) as pub:
                pub.sendall(frame(0x10, field(b"MQTT") + bytes([5, 0, 0, 0, 5, 0x11, 0, 0, 0, 60]) + field(b"alias-source")))
                kind, ack = read_frame(pub)
                assert kind == 0x20 and ack[:2] == bytes([1, 0])
                pub.sendall(frame(0x30, empty + bytes([3, 0x23, 0, number]) + b"bad"))
                assert read_frame(pub) == (0xe0, bytes([reason]))
                assert pub.recv(1) == b""


def pubrel_replay_order(env):
    topic = field(b"release/order")
    ids = []
    with broker(env) as (_, addr), session(addr, True, 60, False) as sub:
        sub.sendall(frame(0x82, MID + b"\0" + topic + b"\2"))
        assert read_frame(sub) == (0x90, MID + b"\0\2")
        with session(addr, True, 0, False, name=b"order-source") as pub:
            for payload in (b"A", b"B", b"C"):
                pub.sendall(frame(0x34, topic + MID + b"\0" + payload))
                assert read_frame(pub) == (0x50, MID)
                pub.sendall(frame(0x62, MID))
                assert read_frame(pub) == (0x70, MID)
                kind, msg = read_frame(sub)
                assert kind == 0x34 and msg[len(topic)+2:] == b"\0" + payload
                ids.append(msg[len(topic):len(topic)+2])
        for mid in (ids[1], ids[0], ids[1]):
            sub.sendall(frame(0x50, mid))
            assert read_frame(sub) == (0x62, mid)
    with broker(env) as (_, addr), session(addr, False, 0, True, receive_maximum=1) as sub:
        for mid in (ids[1], ids[0]):
            assert read_frame(sub) == (0x62, mid)
            sub.sendall(frame(0x70, mid))
        assert read_frame(sub) == (0x3c, topic + ids[2] + b"\0C")
        sub.sendall(frame(0x50, ids[2]))
        assert read_frame(sub) == (0x62, ids[2])
        sub.sendall(frame(0x70, ids[2]))


def qos2_restart(env, db):
    topic = field(b"exactly/once")
    body = topic + MID + b"\0first"
    with broker(env) as (_, addr), session(addr, True, 60, False, name=b"sink", receive_maximum=1) as sub:
        sub.sendall(frame(0x82, MID + b"\0" + topic + b"\2"))
        assert read_frame(sub) == (0x90, MID + b"\0\2")
        with session(addr, True, 60, False, name=b"source") as pub:
            pub.sendall(frame(0x34, body))
            assert read_frame(pub) == (0x50, MID)
            kind, delivery = read_frame(sub)
            assert kind == 0x34 and delivery.startswith(topic) and delivery[len(topic)+2:] == b"\0first"
            outgoing = delivery[len(topic):len(topic)+2]
    with sqlite3.connect(db) as sql:
        sql.execute("""CREATE TRIGGER reject_redundant_stage BEFORE UPDATE OF stage ON pending
                       WHEN NEW.stage = OLD.stage
                       BEGIN SELECT RAISE(ABORT, 'redundant stage update'); END""")
    with broker(env) as (_, addr), session(addr, False, 60, True, name=b"sink", receive_maximum=1) as sub:
        assert read_frame(sub) == (0x3c, delivery)
        with session(addr, False, 60, True, name=b"source") as pub:
            filters = topic + field(b"unused")
            pub.sendall(frame(0x32, topic + MID + b"\0conflict"))
            assert read_frame(pub) == (0x40, MID + b"\x91")
            pub.sendall(frame(0x82, MID + b"\0" + topic + b"\0" + field(b"unused") + b"\0"))
            assert read_frame(pub) == (0x90, MID + b"\0\x91\x91")
            pub.sendall(frame(0xa2, MID + b"\0" + filters))
            assert read_frame(pub) == (0xb0, MID + b"\0\x91\x91")
            pub.sendall(frame(0x3c, body))
            assert read_frame(pub) == (0x50, MID)
            pub.sendall(frame(0x62, MID))
            assert read_frame(pub) == (0x70, MID)
            pub.sendall(frame(0x62, MID))
            assert read_frame(pub) == (0x70, MID + b"\x92")
            pub.sendall(frame(0x34, topic + MID + b"\0second"))
            assert read_frame(pub) == (0x50, MID)
            pub.sendall(frame(0x62, MID))
            assert read_frame(pub) == (0x70, MID)
        sub.sendall(frame(0x50, outgoing))
        assert read_frame(sub) == (0x62, outgoing)
        sub.sendall(frame(0x50, outgoing))
        assert read_frame(sub) == (0x62, outgoing)
        sub.sendall(frame(0xc0, b""))
        assert read_frame(sub) == (0xd0, b"")
    with broker(env) as (_, addr), session(addr, False, 0, True, name=b"sink", receive_maximum=1) as sub:
        assert read_frame(sub) == (0x62, outgoing)
        # Replaying PUBREL uses none of the new connection's PUBLISH quota.
        kind, second = read_frame(sub)
        assert kind == 0x34 and second[len(topic)+2:] == b"\0second"
        sub.sendall(frame(0x70, outgoing))
        sub.sendall(frame(0x50, outgoing))
        assert read_frame(sub) == (0x62, outgoing + b"\x92")
        second_id = second[len(topic):len(topic)+2]
        sub.sendall(frame(0x50, second_id + b"\x80"))
        sub.sendall(frame(0x50, second_id))
        assert read_frame(sub) == (0x62, second_id + b"\x92")
        sub.sendall(frame(0xc0, b""))
        assert read_frame(sub) == (0xd0, b"")


def check(directory):
    config = directory / "broker.toml"
    env = {**os.environ, "VIAMQ_CONFIG": str(config)}
    env.pop("VIAMQ_AUTH_FILE", None)
    server_keep_alive(config, env)
    user_property_limits(config, env)
    packet_size_limit(config, env)
    config.write_text(f'experimental_mqtt5 = true\nmax_session_pending_messages = 1\nstorage_db = "{directory / "resubscribe-db"}"\n')
    resubscribe_at_capacity(env)
    config.write_text("experimental_mqtt5 = true\nmax_online = 1\n")
    with broker(env) as (_, address):
        with session(address, True, 0, False) as owner, socket.create_connection(address, timeout=3) as excess:
            excess.sendall(frame(0x10, field(b"MQTT") + bytes([5, 2, 0, 0, 0]) + field(b"extra")))
            assert read_frame(excess) == (0x20, bytes([0, 0x97, 0]))
            assert excess.recv(1) == b""
            owner.sendall(frame(0xc0, b""))
            assert read_frame(owner) == (0xd0, b"")
        with session(address, True, 0, False, name=b"extra"):
            pass
    config.write_text(f'experimental_mqtt5 = true\nstorage_db = "{directory / "db"}"\nmax_persistent = 1\n')
    with sqlite3.connect(directory / "db") as legacy:
        legacy.execute("CREATE TABLE retained(topic TEXT PRIMARY KEY NOT NULL, qos INTEGER NOT NULL, payload BLOB NOT NULL)")
        legacy.execute("INSERT INTO retained VALUES (?, ?, ?)", ("no-local", 0, b"legacy"))
    config.write_text(f'experimental_mqtt5 = true\nstorage_db = "{directory / "qos2-db"}"\n')
    request_response(env)
    unsupported_auth_method(env)
    password_without_username(env)
    second_connect(env)
    payload_formats(env)
    disconnect_properties(env)
    online_takeover(env)
    outbound_aliases(env)
    topic_aliases(env)
    qos2_restart(env, directory / "qos2-db")
    pubrel_replay_order(env)
    config.write_text(f'experimental_mqtt5 = true\nstorage_db = "{directory / "db"}"\nmax_persistent = 1\n')
    assigned_identifiers(env)
    subscription_user_properties(env)
    subscription_identifiers(env)
    outbound_packet_limit(env)
    subscription_ack_limit(env)
    shared_no_local(env)
    receive_window(env)
    keep_alive_timeout(env)
    subscriber_puback(env)
    expiring_wills(env)
    positive_expiry(env)
    immediate_expiry(env)
    no_local(env)
    retain_as_published(env)
    restart_wills(env)
    topic = field(b"offline")
    with broker(env) as (_, address):
        delayed_wills(address)
        with session(address, True, 60, False) as sub:
            sub.sendall(frame(0x82, MID + b"\0" + topic + b"\1"))
            assert read_frame(sub) == (0x90, MID + b"\0\1")
        with client(address) as pub:
            pub.sendall(frame(0x32, topic + MID + b"queued"))
            assert read_frame(pub) == (0x40, MID)
    with broker(env) as (_, address):
        with session(address, False, 60, True, disconnect_seconds=1) as sub:
            kind, body = read_frame(sub)
            assert kind == 0x32 and body.startswith(topic) and body[len(topic)+2:] == b"\0queued"
            sub.sendall(frame(0x40, body[len(topic):len(topic)+2]))
    time.sleep(1.1)
    with broker(env) as (_, address):
        with session(address, False, 1, False):
            pass
        time.sleep(1.1)
        with session(address, True, 0xffffffff, False, name=b"other"):
            pass
        with session(address, True, 60, False, name=b"other"):
            pass
        with session(address, False, None, True, name=b"other"):
            pass
        with session(address, False, None, False, name=b"other"):
            pass


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as path:
        check(Path(path))
    print("PASS: MQTT 5 session recovery, offline QoS 1, expiry and quota reuse")
