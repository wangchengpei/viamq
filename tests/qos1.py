"""Persistent QoS 1 interoperability check. Requires paho-mqtt 2.x."""
import argparse
import socket
import uuid

import paho.mqtt.client as mqtt

from m1 import connected, subscribe, until


def subscriber(host, port, name, present, clean=False):
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=name,
                         clean_session=clean, protocol=mqtt.MQTTv311, manual_ack=True)
    session_flags = []
    messages = []

    def connack(_, __, flags, reason, props):
        assert reason == 0
        session_flags.append(flags.session_present)

    client.on_connect = connack
    client.on_message = lambda _, __, message: messages.append(message)
    client.connect(host, port)
    until(client, lambda: session_flags)
    assert session_flags == [present]
    return client, messages


def publish(client, topic, payload):
    receipt = client.publish(topic, payload, qos=1)
    until(client, receipt.is_published)


def check(host, port):
    name = "q1-" + uuid.uuid4().hex[:16]
    topic = "test/" + name
    with connected(host, port) as peer:
        delivered = []
        peer.on_message = lambda _, __, msg: delivered.append((msg.payload, msg.qos))
        subscribe(peer, topic)
        publish(peer, topic, b"downgrade")
        until(peer, lambda: delivered)
        assert delivered == [(b"downgrade", 0)]
    peer, messages = subscriber(host, port, name, False)
    grants = []
    peer.on_subscribe = lambda _, __, mid, qos, props: grants.extend(qos)
    peer.subscribe(topic, qos=1)
    until(peer, lambda: grants)
    assert grants == [1]
    with connected(host, port) as publisher:
        publish(publisher, topic, b"first")
        until(peer, lambda: messages)
        first = messages[0]
        assert (first.qos, first.dup, first.payload) == (1, False, b"first")
        peer.socket().shutdown(socket.SHUT_RDWR)
        peer.loop()
        publish(publisher, topic, b"second")
        peer, messages = subscriber(host, port, name, True)
        until(peer, lambda: len(messages) >= 2)
        assert [(m.payload, m.qos) for m in messages] == [(b"first", 1), (b"second", 1)]
        assert messages[0].mid == first.mid and messages[0].dup
        assert messages[1].mid != first.mid
        for msg in messages:
            assert peer.ack(msg.mid, msg.qos) == mqtt.MQTT_ERR_SUCCESS
        # Same connection's PUBACK for this publish is a barrier after both acknowledgements.
        publish(peer, topic + "/barrier", b"ok")
        peer.disconnect()
        peer, messages = subscriber(host, port, name, True)
        publish(publisher, topic, b"third")
        until(peer, lambda: messages)
        assert [m.payload for m in messages] == [b"third"]
        replacement, _ = subscriber(host, port, name, False, clean=True)
        assert peer.loop(timeout=2) == mqtt.MQTT_ERR_CONN_LOST
        replacement.disconnect()
        fresh, _ = subscriber(host, port, name, False)
        fresh.disconnect()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=1883)
    args = parser.parse_args()
    check(args.host, args.port)
    print("PASS: PUBACK, session recovery, replay, takeover and clean reset")
