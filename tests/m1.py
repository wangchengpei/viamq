"""MQTT 3.1.1 interoperability checks; requires paho-mqtt 2.x."""
import argparse
import socket
import time
import uuid
from contextlib import contextmanager

import paho.mqtt.client as mqtt


def until(client, ready):
    deadline = time.monotonic() + 5
    while not ready():
        if time.monotonic() >= deadline:
            raise TimeoutError("timed out waiting for MQTT event")
        assert client.loop(timeout=0.1) == mqtt.MQTT_ERR_SUCCESS


@contextmanager
def connected(host, port, keepalive=0, *, client_id="", clean_session=True):
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv311,
                         client_id=client_id, clean_session=clean_session)
    results = []
    client.on_connect = lambda _, __, flags, rc, props: results.append(rc)
    client.connect(host, port, keepalive)
    try:
        until(client, lambda: results)
        assert results == [0]
        yield client
    finally:
        client.disconnect()


def subscribe(client, *filters, qos=0):
    grants = []
    client.on_subscribe = lambda _, __, mid, qos, props: grants.extend(qos)
    client.subscribe([(name, qos) for name in filters])
    until(client, lambda: grants)
    assert grants == [qos] * len(filters)


def routing(host, port, base):
    with connected(host, port) as peer:
        received = []
        peer.on_message = lambda _, __, msg: received.append((msg.topic, msg.payload))
        subscribe(peer, base + "/+/status", base + "/events/#", base + "/barrier")
        done = []
        peer.on_unsubscribe = lambda _, __, mid, reasons, props: done.append(mid)
        for topic in ["/car/status", "/car/extra/status", "/events", "/events/a/b"]:
            peer.publish(base + topic, b"before")
        peer.unsubscribe([base + "/+/status", base + "/events/#"])
        until(peer, lambda: done)
        for topic in ["/car/status", "/events", "/barrier"]:
            peer.publish(base + topic, b"after")
        until(peer, lambda: (base + "/barrier", b"after") in received)
        assert received == [(base + t, b"before") for t in
                            ["/car/status", "/events", "/events/a/b"]] + [(base + "/barrier", b"after")]


def idle_disconnect(host, port):
    with connected(host, port, keepalive=2) as peer:
        # Suppress Paho's automatic PINGREQ by leaving its event loop idle.
        sock = peer.socket()
        sock.settimeout(10)
        assert sock.recv(1) == b""


def slow_reader(host, port, base):
    with connected(host, port) as slow, connected(host, port) as active:
        slow.socket().setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        subscribe(slow, base + "/bulk")
        subscribe(active, base + "/probe")
        probes = []
        active.on_message = lambda _, __, msg: probes.append(msg.payload)
        payload = bytes(32000)
        for batch in range(4):
            for _ in range(64):
                info = active.publish(base + "/bulk", payload)
                until(active, info.is_published)
            marker = str(batch).encode()
            active.publish(base + "/probe", marker)
            until(active, lambda: marker in probes)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=1883)
    args = parser.parse_args()
    base = "m1/" + uuid.uuid4().hex
    routing(args.host, args.port, base)
    idle_disconnect(args.host, args.port)
    slow_reader(args.host, args.port, base)
    print("PASS: wildcards, unsubscribe, idle disconnect and slow-reader isolation")
