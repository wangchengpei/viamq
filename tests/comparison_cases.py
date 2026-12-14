"""Independent MQTT 3.1.1 black-box probes for broker_comparison.py --focused."""
import socket
import tempfile
import time
import traceback
from contextlib import contextmanager
from pathlib import Path

from bridge import MID, publish
from qos2 import field, frame, read_frame

TOPIC = b"compare/event"


@contextmanager
def peer(port, name, will=None):
    with socket.create_connection(("127.0.0.1", port), timeout=4) as sock:
        flags = 0 if will is None else 0x0e  # persistent session, optional QoS 1 Will
        payload = field(name)
        if will is not None:
            payload += field(TOPIC) + field(will)
        sock.sendall(frame(0x10, field(b"MQTT") + bytes([4, flags, 0, 0]) + payload))
        header, ack = read_frame(sock)
        assert header == 0x20 and ack in (b"\0\0", b"\1\0"), (header, ack)
        yield sock, bool(ack[0])


def subscribe(sock, qos):
    sock.sendall(frame(0x82, MID + field(TOPIC) + bytes([qos])))
    header, body = read_frame(sock)
    assert header == 0x90 and len(body) == 3 and body[:2] == MID, (header, body)
    return body[2]


def disconnect(sock):
    sock.sendall(frame(0xe0, b""))
    assert sock.recv(1) == b""


def delivery(sock, *, ack=True):
    header, body = read_frame(sock)
    assert header in (0x32, 0x3a) and body.startswith(field(TOPIC)), (header, body)
    offset = len(field(TOPIC))
    mid = body[offset:offset + 2]
    assert len(mid) == 2 and mid != b"\0\0"
    if ack:
        sock.sendall(frame(0x40, mid))
    return body[offset + 2:], mid, bool(header & 8)


def grants(port):
    with peer(port, b"subscriber") as (sub, _):
        actual = [subscribe(sub, qos) for qos in range(3)]
        assert actual == [0, 1, 2], f"requested [0, 1, 2], granted {actual}"


def wills(port):
    # Request QoS 2 so a QoS 0/1 SUBACK difference cannot mask Will delivery.
    with peer(port, b"observer") as (sub, _):
        assert subscribe(sub, 2) in (1, 2)
        with peer(port, b"graceful", b"normal") as (client, _):
            disconnect(client)
        with peer(port, b"dropped", b"lost"):
            pass
        payload, _, _ = delivery(sub)
        assert payload == b"lost", payload
        with peer(port, b"marker") as (pub, _):
            publish(pub, TOPIC, b"barrier")
        assert delivery(sub)[0] == b"barrier"


def seed(port, *, inflight):
    with peer(port, b"sink") as (sub, present):
        assert not present and subscribe(sub, 2) in (1, 2)
        mid = None
        if inflight:
            with peer(port, b"live") as (pub, _):
                publish(pub, TOPIC, b"live")
            payload, mid, dup = delivery(sub, ack=False)
            assert (payload, dup) == (b"live", False)
        disconnect(sub)
    return mid


def replay(port, mid):
    with peer(port, b"sink") as (sub, present):
        assert present, "Session Present=0"
        if mid is not None:
            payload, replay_mid, dup = delivery(sub)
            assert (payload, replay_mid, dup) == (b"live", mid, True), (payload, replay_mid, dup)
        payload, _, _ = delivery(sub)
        assert payload == b"offline", payload


def queue_test(port):
    seed(port, inflight=False)
    confirmed = []
    with peer(port, b"source") as (pub, _):
        for number in range(1, 5):
            try:
                publish(pub, TOPIC, bytes([number]))
            except (EOFError, ConnectionResetError, BrokenPipeError):
                break
            confirmed.append(number)
    print(f"queue publisher PUBACK={confirmed}", flush=True)
    with peer(port, b"sink") as (sub, present):
        assert present, f"confirmed={confirmed}, Session Present=0"
        got = []
        sub.settimeout(1)
        while len(got) < 5:
            try:
                payload, _, _ = delivery(sub)
            except TimeoutError:
                break
            assert len(payload) == 1
            got.append(payload[0])
    return confirmed, got


def run(target, binary, broker):
    failures = []
    for case in ("subscribe", "will", "offline", "session", "queue", "restart"):
        if case == "queue" and target == "nanomq":
            print("nanomq queue: SKIP (instability recorded in compatibility matrix)", flush=True)
            continue
        try:
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                with broker(target, root, binary, pressure=case == "queue", persist=case == "restart") as port:
                    if case == "subscribe":
                        grants(port)
                    elif case == "will":
                        wills(port)
                    elif case == "queue":
                        confirmed, got = queue_test(port)
                        print(f"{target} queue: PUBACK={confirmed}, replay={got}", flush=True)
                        assert confirmed and got and all(n in range(1, 5) for n in got)
                        if target == "viamq":
                            assert (confirmed, got) == ([1], [1])
                        elif target == "mosquitto":
                            assert (confirmed, got) == ([1, 2, 3, 4], [1])
                    else:
                        mid = seed(port, inflight=case != "offline")
                        with peer(port, b"offline") as (pub, _):
                            publish(pub, TOPIC, b"offline")
                        if case != "restart":
                            replay(port, mid)
                if case == "restart":
                    # A wrapper may exit just before its child releases the listener.
                    deadline = time.monotonic() + 5
                    while True:
                        with socket.socket() as probe:
                            if probe.connect_ex(("127.0.0.1", port)) != 0:
                                break
                        if time.monotonic() >= deadline:
                            raise TimeoutError("old broker listener still active")
                        time.sleep(.05)
                    with broker(target, root, binary, persist=True, port=port) as port:
                        replay(port, mid)
        except (AssertionError, OSError, EOFError, RuntimeError) as err:
            print(f"{target} {case}: FAIL {type(err).__name__} {err}", flush=True)
            traceback.print_exc()
            failures.append(case)
        else:
            print(f"{target} {case}: PASS", flush=True)
    return bool(failures)
