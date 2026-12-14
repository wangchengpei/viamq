"""Recover cloud-to-vehicle commands across two broker restarts and a full local queue."""
import signal
import tempfile
from pathlib import Path

from bridge import instance, publish, ready, MID
from broker_stats import expect_stats
from qos2 import connect, field, frame, read_frame


def stop(proc):
    proc.kill()
    proc.wait(timeout=4)


def consume(subscriber, payload, topic=b"command"):
    header, body = read_frame(subscriber)
    topic = field(topic)
    assert header in (0x32, 0x3a) and body.startswith(topic) and body[len(topic)+2:] == payload, (header, body, payload)
    mid = body[len(topic):len(topic)+2]
    subscriber.sendall(frame(0x40, mid))


def verify_upstream_unsubscribe(config, address, cloud, bridge_id):
    # The edge has stopped with an established cars/1/command/# subscription.
    config.write_text(config.read_text().replace('remote_to_local=[{local_topic="command/#", remote_topic="cars/1/command/#"}]',
                                                 'remote_to_local=[{local_topic="command/current", remote_topic="cars/1/command/current"}]')
                      + 'unsubscribe_remote_topics=["cars/1/command/#"]\n')
    with instance(config) as (edge, _):
        ready(edge)
    publish(cloud, b"cars/1/command/old", b"retired")
    publish(cloud, b"cars/1/command/current", b"active")
    # Inspect the upstream session directly so edge-side filtering cannot hide a stale subscription.
    with connect(address, bridge_id, True) as resumed:
        consume(resumed, b"active", b"cars/1/command/current")
        resumed.sendall(frame(0xc0, b""))
        assert read_frame(resumed) == (0xd0, b"")


def check(directory):
    cloud_config = directory / "cloud.toml"
    def cloud_at(port):
        cloud_config.write_text(f'listen="127.0.0.1:{port}"\nstats_interval_secs=1\n'
                                f'storage_db="{directory / "cloud.sqlite"}"\n')
    cloud_at(0)
    with instance(cloud_config) as (cloud, port):
        edge_config = directory / "edge.toml"
        edge_config.write_text(f'listen="127.0.0.1:0"\nstorage_db="{directory / "edge.sqlite"}"\n'
                               'max_session_pending_messages=1\n[bridge]\n'
                               f'remote_address="127.0.0.1:{port}"\nclient_id="vehicle"\n'
                               'local_to_remote=[]\nremote_to_local=[{local_topic="command", remote_topic="command"}]\ndownlink_qos=1\n')
        with instance(edge_config) as (edge, local):
            ready(edge)
            with connect(("127.0.0.1", local), b"service", False) as service:
                service.sendall(frame(0x82, MID + field(b"command") + b"\x01"))
                assert read_frame(service) == (0x90, MID + b"\x01")
            stop(edge)
        expect_stats(cloud, online=0)
        with connect(("127.0.0.1", port), b"controller", False) as controller:
            publish(controller, b"command", b"first")
            publish(controller, b"command", b"second")
        expect_stats(cloud, pending_messages=2)
        stop(cloud)
    cloud_at(port)
    with instance(cloud_config) as (cloud, _):
        with instance(edge_config) as (edge, _):
            # Only the first delivery fits in the edge database. The other must
            # stay unacknowledged at the upstream until capacity returns.
            expect_stats(cloud, pending_messages=1)
            stop(edge)
        with instance(edge_config) as (_, local):
            with connect(("127.0.0.1", local), b"service", True) as service:
                consume(service, b"first")
                consume(service, b"second")
            expect_stats(cloud, pending_messages=0)


def check_narrower_subscription(directory):
    cloud_config = directory / "migration-cloud.toml"
    cloud_config.write_text(f'listen="127.0.0.1:0"\nstats_interval_secs=1\nstorage_db="{directory / "migration-cloud.db"}"')
    with instance(cloud_config) as (cloud, port):
        config = directory / "migration-edge.toml"
        config.write_text(f'listen="127.0.0.1:0"\nstorage_db="{directory / "migration-edge.db"}"\n'
                          f'[bridge]\nremote_address="127.0.0.1:{port}"\nclient_id="vehicle"\n'
                          'local_to_remote=[]\nremote_to_local=[{local_topic="cmd/#", remote_topic="car/cmd/#"}]\ndownlink_qos=1\n')
        with instance(config) as (edge, local):
            ready(edge)
            with connect(("127.0.0.1", local), b"service", False) as service:
                service.sendall(frame(0x82, MID + field(b"cmd/#") + b"\x01"))
                assert read_frame(service) == (0x90, MID + b"\x01")
        config.write_text(config.read_text().replace('cmd/#', 'cmd/current')
                          + 'unsubscribe_remote_topics=["car/cmd/#"]\n')
        with connect(("127.0.0.1", port), b"controller", False) as controller:
            for payload, expected_pending in [(b"before", 2), (b"after", 1)]:
                publish(controller, b"car/cmd/old", b"retired")
                publish(controller, b"car/cmd/current", payload)
                # Before migration both commands queue upstream; afterwards only the current one does.
                expect_stats(cloud, online=1, pending_messages=expected_pending)
                with instance(config) as (edge, local):
                    ready(edge)
                    with connect(("127.0.0.1", local), b"service", True) as service:
                        header, body = read_frame(service)
                        topic = field(b"cmd/current")
                        assert header == 0x32 and body.startswith(topic) and body[len(topic)+2:] == payload
                        service.sendall(frame(0x40, body[len(topic):len(topic)+2]))
                        service.sendall(frame(0xc0, b""))
                        assert read_frame(service) == (0xd0, b"")
                    expect_stats(cloud, pending_messages=0)


if __name__ == "__main__":
    signal.alarm(40)
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory))
        check_narrower_subscription(Path(directory))
    print("PASS: offline cloud queue, restart recovery, durable local handoff, backpressure and subscription migration")
