"""Seed or verify one authenticated persistent session on a local or TLS deployment."""
import argparse
import ssl
from contextlib import ExitStack, contextmanager
from pathlib import Path
from uuid import UUID

import paho.mqtt.client as mqtt

from m1 import until


def probe(phase, run_id, port, username, token, *, host=None, ca_file=None,
          client_cert=None, client_key=None, inflight_record=None, members=1):
    tls = ssl.create_default_context(cafile=ca_file) if host is not None or ca_file or client_cert else None
    if client_cert:
        tls.load_cert_chain(client_cert, client_key)
    topic = f"viamq-check/{run_id.hex}"
    keys = [f"probe-{run_id.hex}" + (f"-{i}" if i else "") for i in range(members)]
    payload = run_id.bytes

    @contextmanager
    def connection(client_id, clean, resumed=False):
        peer = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id,
                           clean_session=clean, protocol=mqtt.MQTTv311,
                           manual_ack=inflight_record is not None)
        if tls is not None:
            peer.tls_set_context(tls)
        peer.username_pw_set(username, token)
        replies, messages = [], []
        peer.on_connect = lambda _, __, flags, code, props: replies.append((code.value, flags.session_present))
        peer.on_message = lambda _, __, msg: messages.append(msg)
        peer.connect(host or "127.0.0.1", port)
        try:
            until(peer, lambda: replies)
            assert replies == [(0, resumed)], replies
            yield peer, messages
        finally:
            peer.disconnect()

    def publish(data):
        with connection("", True) as (pub, _):
            sent = pub.publish(topic, data, qos=1)
            until(pub, sent.is_published)

    def subscribe(sub):
        grants = []
        sub.on_subscribe = lambda _, __, mid, codes, props: grants.extend(codes)
        sub.subscribe(topic, qos=1)
        until(sub, lambda: grants)
        assert [code.value for code in grants] == [1]

    if phase == "seed":
        mids = []
        with ExitStack() as sockets:
            peers = [sockets.enter_context(connection(key, False)) for key in keys]
            for sub, _ in peers:
                subscribe(sub)
            if inflight_record is not None:
                publish(b"inflight" + payload)
                for i, (sub, messages) in enumerate(peers):
                    until(sub, lambda: messages)
                    first, = messages
                    assert (first.topic, first.payload, first.qos, first.dup) == (topic, b"inflight" + payload, 1, False)
                    mids.append(first.mid)
                    if i % 2:
                        assert sub.ack(first.mid, 1) == mqtt.MQTT_ERR_SUCCESS
                for sub, _ in peers[1::2]:
                    subscribe(sub)  # SUBACK confirms the preceding PUBACK was processed.
        publish(payload)
        if inflight_record is not None:
            with inflight_record.open("x") as record:
                print(run_id.hex, *mids, file=record)
        return

    if inflight_record is not None:
        saved_run, *saved = inflight_record.read_text().split()
        mids = list(map(int, saved))
        assert saved_run == run_id.hex and len(mids) == members and all(1 <= mid <= 65535 for mid in mids)
    for i, key in enumerate(keys):
        with connection(key, False, resumed=True) as (sub, messages):
            replay = inflight_record is not None and i % 2 == 0
            until(sub, lambda: len(messages) >= (2 if replay else 1))
            if replay:
                first, offline = messages
                assert (first.topic, first.payload, first.qos, first.mid, first.dup) == (
                    topic, b"inflight" + payload, 1, mids[i], True)
                assert offline.mid != first.mid
            else:
                offline, = messages
            assert (offline.topic, offline.payload, offline.qos, offline.dup) == (topic, payload, 1, False)
            if inflight_record is not None:
                for message in messages:
                    assert sub.ack(message.mid, message.qos) == mqtt.MQTT_ERR_SUCCESS
                subscribe(sub)
                assert len(messages) == (2 if replay else 1)
    for key in keys:
        with connection(key, True):
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("seed", "verify"))
    parser.add_argument("run_id", type=UUID)
    parser.add_argument("--host", help="TLS broker name or IP listed in its certificate")
    parser.add_argument("--ca-file", type=Path, help="trusted PEM CA bundle for TLS")
    parser.add_argument("--client-cert", type=Path, help="PEM client certificate chain for mutual TLS")
    parser.add_argument("--client-key", type=Path, help="PEM private key for the client certificate")
    parser.add_argument("--port", type=int, help="default: 8883 for TLS, 1883 for local TCP")
    parser.add_argument("--username", required=True)
    parser.add_argument("--token-file", required=True, type=Path)
    parser.add_argument("--inflight-record", type=Path,
                        help="also verify an unacknowledged online delivery using this client-side record")
    parser.add_argument("--members", type=int, default=1,
                        help="persistent probe sessions; odd-indexed members confirm the online delivery before restart")
    args = parser.parse_args()
    if args.members < 1 or (args.members > 1 and args.inflight_record is None):
        parser.error("--members must be positive; multiple members require --inflight-record")
    if bool(args.client_cert) != bool(args.client_key):
        parser.error("--client-cert and --client-key must be supplied together")
    if args.phase == "seed" and args.inflight_record and args.inflight_record.exists():
        parser.error("--inflight-record must be a new file for seed")
    port = args.port if args.port is not None else (8883 if args.host or args.ca_file or args.client_cert else 1883)
    probe(args.phase, args.run_id, port, args.username, args.token_file.read_text().strip(),
          host=args.host, ca_file=args.ca_file, client_cert=args.client_cert, client_key=args.client_key,
          inflight_record=args.inflight_record, members=args.members)
    print(f"PASS: {args.phase} {args.run_id}")
