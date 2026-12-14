"""MQTT 3.1.1 QoS 2 handshake boundaries; runs against either broker."""
import argparse
import socket
import struct
import uuid
from contextlib import contextmanager


def field(value):
    return struct.pack("!H", len(value)) + value


def frame(header, body):
    # All test packets use a one-byte Remaining Length.
    assert len(body) < 128
    return bytes([header, len(body)]) + body


def read_exact(sock, count):
    data = bytearray()
    while len(data) < count:
        part = sock.recv(count - len(data))
        if not part:
            raise EOFError("connection closed")
        data.extend(part)
    return bytes(data)


def read_frame(sock):
    header, = read_exact(sock, 1)
    length = 0
    for shift in range(0, 28, 7):
        digit, = read_exact(sock, 1)
        length |= (digit & 127) << shift
        if digit < 128:
            return header, read_exact(sock, length)
    raise ValueError("invalid MQTT Remaining Length")


@contextmanager
def connect(address, name, resumed):
    with socket.create_connection(address, timeout=4) as sock:
        sock.sendall(frame(0x10, field(b"MQTT") + b"\x04\x00\x00\x00" + field(name)))
        assert read_frame(sock) == (0x20, bytes([resumed, 0]))
        yield sock


def exchange(sock, header, identifier, response):
    sock.sendall(frame(header, identifier))
    assert read_frame(sock) == (response, identifier)


def check(address):
    key = uuid.uuid4().hex[:12].encode()
    topic = b"q2/" + key
    source = b"pub" + key
    sink = b"sub" + key
    mid = b"\x00\x07"
    prefix = field(topic)
    body = prefix + mid + b"first"
    with connect(address, sink, False) as sub:
        sub.sendall(frame(0x82, mid + prefix + b"\x02"))
        assert read_frame(sub) == (0x90, mid + b"\x02")
        with connect(address, source, False) as pub:
            pub.sendall(frame(0x34, body))
            assert read_frame(pub) == (0x50, mid)
        with connect(address, source, True) as pub:
            pub.sendall(frame(0x3c, body))
            assert read_frame(pub) == (0x50, mid)
            exchange(pub, 0x62, mid, 0x70)
            exchange(pub, 0x62, mid, 0x70)
        header, delivery = read_frame(sub)
        assert header == 0x34 and delivery.startswith(prefix)
        outgoing = delivery[len(prefix):len(prefix) + 2]
        assert outgoing != b"\x00\x00" and delivery == prefix + outgoing + b"first"

    with connect(address, sink, True) as sub:
        assert read_frame(sub) == (0x3c, delivery)
        exchange(sub, 0x50, outgoing, 0x62)
    with connect(address, sink, True) as sub:
        assert read_frame(sub) == (0x62, outgoing)
        sub.sendall(frame(0x70, outgoing))
        sub.sendall(frame(0xc0, b""))
        assert read_frame(sub) == (0xd0, b"")
    with connect(address, sink, True) as sub, connect(address, source, True) as pub:
        # A completed identifier can carry a new publication.
        pub.sendall(frame(0x34, prefix + mid + b"second"))
        assert read_frame(pub) == (0x50, mid)
        exchange(pub, 0x62, mid, 0x70)
        header, delivery = read_frame(sub)
        assert header == 0x34 and delivery.startswith(prefix)
        outgoing = delivery[len(prefix):len(prefix) + 2]
        assert delivery == prefix + outgoing + b"second"
        exchange(sub, 0x50, outgoing, 0x62)
        sub.sendall(frame(0x70, outgoing))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=1883)
    args = parser.parse_args()
    check((args.host, args.port))
    print("PASS: QoS 2 duplicate suppression, PUBLISH/PUBREL replay and ID reuse")
