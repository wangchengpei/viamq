"""Exact topic translations over one bridge, including durable restart and resubscription."""
import signal
import tempfile
from pathlib import Path

from bridge import MID, instance, publish, ready, sub
from bridge_downlink import consume, stop
from broker_stats import expect_stats
from qos2 import connect, field, frame, read_frame


def check(root):
    cloud = root / "cloud.toml"
    cloud.write_text(f'listen="127.0.0.1:0"\nstats_interval_secs=1\nstorage_db="{root / "cloud.db"}"')
    edge = root / "edge.toml"
    with instance(cloud) as (upstream, port):
        addr = ("127.0.0.1", port)
        edge.write_text(f'listen="127.0.0.1:0"\nstorage_db="{root / "edge.db"}"\nstats_interval_secs=1\n'
                        f'[bridge]\nremote_address="127.0.0.1:{port}"\nclient_id="bridge"\n'
                        'local_to_remote_queue_max_messages=8\ndownlink_qos=1\n')
        for i in range(2):
            with edge.open("a") as config:
                config.write(f'[[bridge.local_to_remote]]\nlocal_topic="reply/{i}"\nremote_topic="fleet/r{i}"\n'
                             f'[[bridge.remote_to_local]]\nremote_topic="fleet/c{i}"\nlocal_topic="command/{i}"\n')
        with connect(addr, b"observer", False) as observer:
            observer.sendall(frame(0x82, MID + field(b"fleet/r0") + b"\x01" + field(b"fleet/r1") + b"\x01"))
            assert read_frame(observer) == (0x90, MID + b"\x01\x01")
        with instance(edge) as (gateway, local):
            ready(gateway)
            with connect(("127.0.0.1", local), b"service", False) as service, connect(addr, b"observer", True) as observer:
                sub(service, b"command/+")
                for i in (b"0", b"1"):
                    service.sendall(frame(0x30, field(b"reply/" + i) + i))
                    assert read_frame(observer) == (0x30, field(b"fleet/r" + i) + i)
                    publish(observer, b"fleet/c" + i, i)
                    assert read_frame(service) == (0x30, field(b"command/" + i) + i)
                stop(upstream)
                publish(service, b"reply/1", b"offline")
                expect_stats(gateway, bridge_ready=0, bridge_uplink_pending=1)
    cloud.write_text(cloud.read_text().replace('127.0.0.1:0', f'127.0.0.1:{port}'))
    with instance(cloud), instance(edge) as (gateway, local):
        ready(gateway)
        with connect(addr, b"observer", True) as observer:
            consume(observer, b"offline", b"fleet/r1")
            expect_stats(gateway, bridge_uplink_pending=0)
            with connect(("127.0.0.1", local), b"service", True) as service:
                publish(observer, b"fleet/c0", b"restored")
                assert read_frame(service) == (0x30, field(b"command/0") + b"restored")


if __name__ == "__main__":
    signal.alarm(35)
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory))
    print("PASS: exact uplink and downlink translation, durable replay and resubscription")
