"""MQTT 3.1.1 / 5.0 bidirectional publish and subscribe interoperability."""
import argparse
from contextlib import ExitStack, contextmanager
from uuid import uuid4

import paho.mqtt.client as mqtt

from m1 import until


@contextmanager
def connected(host, port, version, client_id):
    peer = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id, protocol=version)
    replies = []
    peer.on_connect = lambda _, __, flags, reason, props: replies.append(reason)
    props = None
    if version == mqtt.MQTTv5:
        props = mqtt.Properties(mqtt.PacketTypes.CONNECT)
        props.UserProperty = ("tag", "x" * 128)
        props.UserProperty = ("tag", "车辆")
    peer.connect(host, port, properties=props)
    try:
        try:
            until(peer, lambda: replies)
        except (AssertionError, TimeoutError) as error:
            raise AssertionError(f"{version.name} CONNECT did not complete") from error
        assert replies[0].value == 0, f"{version.name} CONNECT: {replies[0]}"
        yield peer
    finally:
        peer.disconnect()


def check(host, port):
    base = "versions/" + uuid4().hex
    with ExitStack() as stack:
        clients = [stack.enter_context(connected(host, port, version, f"v{i}-{base[-16:]}"))
                   for i, version in enumerate((mqtt.MQTTv311, mqtt.MQTTv5))]
        for publisher, subscriber, suffix in [(clients[0], clients[1], "to5"),
                                              (clients[1], clients[0], "to311")]:
            topic = f"{base}/{suffix}"
            grants, messages = [], []
            subscriber.on_subscribe = lambda _, __, mid, reasons, props: grants.extend(reasons)
            subscriber.on_message = lambda _, __, msg: messages.append((msg.topic, msg.payload, msg.qos))
            sub_props = None
            unsub_props = None
            if subscriber is clients[1]:
                sub_props = mqtt.Properties(mqtt.PacketTypes.SUBSCRIBE)
                unsub_props = mqtt.Properties(mqtt.PacketTypes.UNSUBSCRIBE)
                for props in (sub_props, unsub_props):
                    props.UserProperty = ("tag", "x" * 128)
                    props.UserProperty = ("tag", "车辆")
            subscriber.subscribe(topic, qos=2, properties=sub_props)
            until(subscriber, lambda: grants)
            assert [reason.value for reason in grants] == [2]
            for qos in (0, 1, 2):
                payload = bytes([0, qos, 255]) + suffix.encode()
                sent = publisher.publish(topic, payload, qos=qos)
                until(publisher, sent.is_published)
                until(subscriber, lambda: messages)
                assert messages.pop(0) == (topic, payload, qos)
            removed = []
            subscriber.on_unsubscribe = lambda _, __, mid, reasons, props: removed.append(reasons)
            subscriber.unsubscribe(topic, properties=unsub_props)
            until(subscriber, lambda: removed)
            if subscriber is clients[1]:
                assert [reason.value for reason in removed[0]] == [0]


        publisher, subscriber = clients
        topic = f"{base}/retained"
        seed = publisher.publish(topic, b"snapshot", qos=1, retain=True)
        until(publisher, seed.is_published)
        try:
            for rule, path, replay in [(2, topic, False), (1, topic, False),
                                       (1, base + "/+", True), (0, topic, True)]:
                grants, messages = [], []
                subscriber.on_subscribe = lambda _, __, mid, reasons, props: grants.extend(reasons)
                subscriber.on_message = lambda _, __, msg: messages.append((msg.payload, msg.retain))
                subscriber.subscribe(path, options=mqtt.SubscribeOptions(qos=0, retainHandling=rule))
                until(subscriber, lambda: grants)
                assert [reason.value for reason in grants] == [0]
                # Live delivery provides a barrier after any retained replay.
                sent = publisher.publish(topic, b"live", qos=1)
                until(publisher, sent.is_published)
                until(subscriber, lambda: (b"live", False) in messages)
                assert messages[:messages.index((b"live", False))] == ([(b"snapshot", True)] if replay else [])
                # Keep only one matching subscription before the next iteration.
                if path != topic:
                    removed = []
                    subscriber.on_unsubscribe = lambda *_: removed.append(True)
                    subscriber.unsubscribe(path)
                    until(subscriber, lambda: removed)
        finally:
            clear = publisher.publish(topic, b"", qos=1, retain=True)
            until(publisher, clear.is_published)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=1883)
    args = parser.parse_args()
    check(args.host, args.port)
    print("PASS: MQTT 3.1.1 and 5.0 bidirectional QoS 0/1/2 delivery and MQTT 5 Retain Handling")
