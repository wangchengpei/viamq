"""Retained publications and wills with an MQTT 3.1.1 observer."""
import argparse
import socket
import uuid

import paho.mqtt.client as mqtt
from m1 import connected, until


def subscribe(client, topic, qos=1):
    grants = []
    client.on_subscribe = lambda _, __, mid, qos, props: grants.extend(qos)
    client.subscribe(topic, qos=qos)
    until(client, lambda: grants)
    assert grants == [qos]


def capture(client):
    events = []
    client.on_message = lambda _, __, msg: events.append((msg.payload, msg.retain, msg.qos))
    return events


def publish(client, topic, payload, retain=True):
    info = client.publish(topic, payload, qos=1, retain=retain)
    until(client, info.is_published)


def check(host, port, version=mqtt.MQTTv311):
    topic = "retain/" + uuid.uuid4().hex
    with connected(host, port) as pub, connected(host, port) as live:
        events = capture(live)
        subscribe(live, topic)
        publish(pub, topic, b"old")
        publish(pub, topic, b"new")
        until(live, lambda: len(events) == 2)
        assert events == [(b"old", False, 1), (b"new", False, 1)]
        with connected(host, port) as late:
            snapshot = capture(late)
            subscribe(late, topic + "/#")
            until(late, lambda: snapshot)
            assert snapshot == [(b"new", True, 1)]
            for qos in (0, 1):
                snapshot.clear()
                subscribe(late, topic + "/#", qos=qos)
                publish(pub, topic, b"live", retain=False)
                until(late, lambda: any(data == b"live" for data, _, _ in snapshot))
                assert snapshot == [(b"new", True, qos), (b"live", False, qos)]
        publish(pub, topic, b"")
        until(live, lambda: any(data == b"" for data, _, _ in events))
        assert events[2:] == [(b"live", False, 1)] * 2 + [(b"", False, 1)]
        events.clear()

        for graceful in [True, False]:
            vehicle = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=uuid.uuid4().hex[:20], protocol=version)
            vehicle.will_set(topic, b"graceful" if graceful else b"lost", qos=1, retain=True)
            vehicle.connect(host, port)
            until(vehicle, vehicle.is_connected)
            if graceful:
                vehicle.disconnect()
            else:
                vehicle.socket().shutdown(socket.SHUT_RDWR)
                vehicle.loop()
        until(live, lambda: any(data == b"lost" for data, _, _ in events))
        assert events == [(b"lost", False, 1)]
        with connected(host, port) as late:
            snapshot = capture(late)
            subscribe(late, topic)
            until(late, lambda: snapshot)
            assert snapshot == [(b"lost", True, 1)]
        publish(pub, topic, b"")
        with connected(host, port) as late:
            snapshot = capture(late)
            subscribe(late, topic)
            publish(pub, topic, b"barrier", retain=False)
            until(late, lambda: snapshot)
            assert snapshot == [(b"barrier", False, 1)]

        until(live, lambda: events[-1] == (b"barrier", False, 1))
        events.clear()
        if version == mqtt.MQTTv5:
            vehicle = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=uuid.uuid4().hex[:20], protocol=version)
            vehicle.will_set(topic, b"requested", qos=1)
            vehicle.connect(host, port)
            until(vehicle, vehicle.is_connected)
            vehicle.disconnect(mqtt.ReasonCode(mqtt.PacketTypes.DISCONNECT, identifier=4))
            until(live, lambda: events)
            assert events == [(b"requested", False, 1)]
            events.clear()
        name = "will-" + uuid.uuid4().hex[:16]
        old = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=name, protocol=version)
        old.will_set(topic, b"replaced", qos=1, retain=True)
        old.connect(host, port)
        until(old, old.is_connected)
        replacement = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=name, protocol=version)
        replacement.connect(host, port)
        try:
            until(replacement, replacement.is_connected)
            assert old.loop(timeout=2) == mqtt.MQTT_ERR_CONN_LOST
            publish(replacement, topic, b"new-owner", retain=False)
            until(live, lambda: any(data == b"new-owner" for data, _, _ in events))
            assert events == [(b"replaced", False, 1), (b"new-owner", False, 1)]
            with connected(host, port) as late:
                snapshot = capture(late)
                subscribe(late, topic)
                until(late, lambda: snapshot)
                assert snapshot == [(b"replaced", True, 1)]
        finally:
            replacement.disconnect()
            old.disconnect()
            publish(pub, topic, b"")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=1883)
    parser.add_argument("--mqtt5", action="store_true", help="use MQTT 5 will publishers")
    args = parser.parse_args()
    check(args.host, args.port, mqtt.MQTTv5 if args.mqtt5 else mqtt.MQTTv311)
    print("PASS: retained replacement, wildcard replay, deletion and will on ungraceful close")
