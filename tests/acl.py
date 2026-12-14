"""Exercise policy mode with ephemeral credentials and a private loopback broker."""
import os
import secrets
import socket
import subprocess
import tempfile
from pathlib import Path

import paho.mqtt.client as mqtt

from broker_stats import expect_stats
from m1 import until
from qos2 import field, frame, read_frame


def connect(port, name, token, *, client_id="", persist=False, will=None, accepted=True):
    peer = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id,
                       clean_session=not persist, protocol=mqtt.MQTTv311)
    if name:
        peer.username_pw_set(name, token)
    if will:
        peer.will_set(will, b"offline", qos=1, retain=True)
    replies = []
    peer.on_connect = lambda _, __, flags, code, props: replies.append(code.is_failure)
    peer.connect("127.0.0.1", port)
    for _ in range(20):
        peer.loop(timeout=0.1)
        if replies:
            break
    assert replies == [not accepted], (name, replies)
    return peer


def check(port, tokens):
    connect(port, None, None, accepted=False)
    connect(port, "writer", "invalid", accepted=False)
    connect(port, "reader", tokens["reader"], will="demo/state", accepted=False)
    writer = connect(port, "writer", tokens["writer"], will="demo/status")
    for topic in ["demo/state", "private/state"]:
        ack = writer.publish(topic, topic.encode(), qos=1, retain=True)
        until(writer, ack.is_published)
    reader = connect(port, "reader", tokens["reader"], client_id="stable", persist=True)
    grants, messages = [], []
    reader.on_subscribe = lambda _, __, mid, codes, props: grants.extend(codes)
    reader.on_message = lambda _, __, msg: messages.append((msg.topic, msg.retain))
    reader.subscribe([("#", 1), ("private/+", 1), ("demo/+", 1)])
    until(reader, lambda: grants and messages)
    assert [g.value for g in grants] == [128, 128, 1]
    assert messages == [("demo/state", True)]
    connect(port, "writer", tokens["writer"], client_id="stable", accepted=False)
    ack = writer.publish("demo/status", b"online", qos=1)
    until(writer, ack.is_published)
    until(reader, lambda: len(messages) >= 2)
    assert messages == [("demo/state", True), ("demo/status", False)]
    # Unauthorized writes close the connection before acknowledgement or retention.
    reader.publish("demo/state", b"unauthorized", qos=1, retain=True)
    for _ in range(20):
        if reader.loop(timeout=0.1) != mqtt.MQTT_ERR_SUCCESS:
            break
    assert not reader.is_connected()
    connect(port, "writer", tokens["writer"], client_id="stable", persist=True, accepted=False)
    fresh = connect(port, "reader", tokens["reader"])
    values = []
    fresh.on_message = lambda _, __, msg: values.append(msg.payload)
    fresh.subscribe("demo/state")
    until(fresh, lambda: values)
    assert values == [b"demo/state"]
    fresh.disconnect()
    writer.disconnect()


def check_mqtt5(port, token):
    mid = b"\x12\x34"
    topic = field(b"demo/state")
    with socket.create_connection(("127.0.0.1", port), timeout=3) as peer:
        login = field(b"mqtt5-reader") + field(b"reader") + field(token.encode())
        peer.sendall(frame(0x10, field(b"MQTT") + b"\x05\xc2\0\0\0" + login))
        kind, body = read_frame(peer)
        assert kind == 0x20 and body[:2] == bytes(2)

        # The denied filter consumes no slot. The next filter fills the only slot.
        filters = field(b"private/#") + b"\0" + topic + b"\x20" + field(b"demo/other") + b"\0"
        peer.sendall(frame(0x82, mid + b"\0" + filters))
        assert read_frame(peer) == (0x90, mid + bytes([0, 0x87, 0, 0x97]))

        # Even a zero-expiry retained clear must pass ACL before changing the snapshot.
        peer.sendall(frame(0x32, topic + mid + bytes([3, 0x23, 0, 1])))
        assert read_frame(peer) == (0x40, mid + b"\x87")
        peer.sendall(frame(0x33, field(b"") + mid + bytes([8, 0x23, 0, 1, 2, 0, 0, 0, 0])))
        assert read_frame(peer) == (0x40, mid + b"\x87")
        peer.sendall(frame(0x34, topic + mid + b"\0blocked"))
        assert read_frame(peer) == (0x50, mid + b"\x87")
        peer.sendall(frame(0x32, field(b"receipt") + mid + b"\0ok"))
        assert read_frame(peer) == (0x40, mid)
        peer.sendall(frame(0x82, mid + b"\0" + topic + b"\0"))
        assert read_frame(peer) == (0x90, mid + b"\0\0")
        assert read_frame(peer) == (0x31, topic + b"\0demo/state")
        peer.sendall(frame(0x30, topic + b"\0blocked"))
        assert read_frame(peer) == (0xe0, b"\x87")
        assert peer.recv(1) == b""


if __name__ == "__main__":
    tokens = {name: secrets.token_hex(32) for name in ("writer", "reader")}
    with tempfile.TemporaryDirectory() as directory:
        settings = Path(directory) / "broker.toml"
        settings.write_text("stats_interval_secs = 1\nexperimental_mqtt5 = true\nmax_session_subscriptions = 1\n"
                            "[auth]\nenabled=true\n" + "".join(
            f'[[auth.accounts]]\nusername="{name}"\npassword="{token}"\n'
            + ('publish = ["demo/#", "private/#"]\n' if name == "writer" else 'publish = ["receipt"]\nsubscribe = ["demo/#"]\n')
            for name, token in tokens.items()))
        with subprocess.Popen(["target/debug/viamq", "127.0.0.1:0"],
                              env={**os.environ, "VIAMQ_CONFIG": str(settings)},
                              stderr=subprocess.PIPE, text=True) as broker:
            try:
                startup = broker.stderr.readline()
                assert startup.startswith("ViaMQ listening on "), startup
                check(int(startup.rsplit(":", 1)[1]), tokens)
                check_mqtt5(int(startup.rsplit(":", 1)[1]), tokens["reader"])
                expect_stats(broker, publish_acl_rejections=5, subscribe_acl_rejections=3,
                             will_acl_rejections=1, subscription_limit_rejections=1)
            finally:
                broker.terminate()
    print("PASS: authentication, publish/subscribe ACL, retained replay, will and session ownership")
