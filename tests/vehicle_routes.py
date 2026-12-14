"""Local bridge smoke test using synthetic Compass Web and OTA package messages."""
import ipaddress
import json
import os
import signal
import struct
import tempfile
from pathlib import Path

from bridge import instance, ready
from broker_stats import expect_stats
from m1 import connected, subscribe, until
from upstream_connections import count_connections

VIN = "TESTVIN0000000001"
HEARTBEAT = f"test/web/heartbeat/{VIN}"
ECHO = f"test/web/heartbeat_echo/{VIN}"
QUERY = f"/ota/{VIN}/mapservice/get_cache_size"
REPLY = f"/ota/{VIN}/vehicle/cache_size"


def receipts(client, *topics, qos=0):
    messages = []
    client.on_message = lambda _, __, msg: messages.append((msg.topic, bytes(msg.payload)))
    subscribe(client, *topics, qos=qos)
    return messages


def deliver(sender, receiver, messages, topic, payload, qos=0):
    sent = sender.publish(topic, payload, qos=qos)
    until(sender, sent.is_published)
    until(receiver, lambda: messages)
    assert messages.pop(0) == (topic, payload)


def check(directory):
    cloud_config = directory / "cloud.toml"
    cloud_config.write_text(f'listen="127.0.0.1:0"\nstorage_db="{directory / "cloud.db"}"')
    with instance(cloud_config) as (upstream, cloud_port):
        edge_config = directory / "edge.toml"
        edge_config.write_text(
            f'listen="127.0.0.1:0"\nstats_interval_secs=1\nstorage_db="{directory / "edge.db"}"\n'
            f'[bridge]\nremote_address="127.0.0.1:{cloud_port}"\nclient_id="test-vehicle"\n'
            f'local_to_remote=[{{local_topic="{HEARTBEAT}", remote_topic="{HEARTBEAT}"}}, {{local_topic="{REPLY}", remote_topic="{REPLY}"}}]\n'
            f'remote_to_local=[{{local_topic="{ECHO}", remote_topic="{ECHO}"}}, {{local_topic="{QUERY}", remote_topic="{QUERY}"}}]\nlocal_to_remote_queue_max_messages=4\n'
        )
        host = "127.0.0.1"
        with instance(edge_config) as (edge, port):
            ready(edge)
            endpoints = [ipaddress.ip_address(host)]
            assert count_connections(endpoints, cloud_port) == 1
            with connected(host, port) as compass, connected(host, port) as ota:
                assert count_connections(endpoints, port) == 2
                assert count_connections(endpoints, port, pid=os.getpid()) == 2
                assert count_connections(endpoints, cloud_port, pid=os.getpid()) == 0
                with connected(host, cloud_port, client_id="test-observer", clean_session=False) as cloud:
                    assert count_connections(endpoints, cloud_port) == 2
                    assert count_connections(endpoints, cloud_port, pid=edge.pid) == 1
                    echoes = receipts(compass, ECHO)
                    queries = receipts(ota, QUERY)
                    reports = receipts(cloud, HEARTBEAT, REPLY, qos=1)
                    heartbeat = struct.pack(">IBH", 257, 20, 300)
                    deliver(compass, cloud, reports, HEARTBEAT, heartbeat)
                    deliver(cloud, compass, echoes, ECHO, heartbeat)
                    query = json.dumps({"vin": VIN, "channel": "mapservice/get_cache_size", "params": {}}).encode()
                    deliver(cloud, ota, queries, QUERY, query)
                    reply = json.dumps({"vin": VIN, "timestamp": 1234.5, "channel": "vehicle/cache_size",
                                        "params": {"code": 0, "map_size": 11, "software_size": 22}}).encode()
                    deliver(ota, cloud, reports, REPLY, reply, qos=1)
                    # The query arrives before the outage; its response becomes ready offline.
                    deliver(cloud, ota, queries, QUERY, query)
                    cloud.disconnect()
                    upstream.terminate()
                    upstream.wait(timeout=5)
                    expect_stats(edge, bridge_ready=0)
                    lost_heartbeat = struct.pack(">IBH", 258, 20, 300)
                    sent = compass.publish(HEARTBEAT, lost_heartbeat)
                    until(compass, sent.is_published)
                    subscribe(compass, REPLY)
                    offline_reply = json.loads(reply)
                    offline_reply["timestamp"] += 1
                    offline_reply = json.dumps(offline_reply).encode()
                    sent = ota.publish(REPLY, offline_reply, qos=1)
                    until(ota, sent.is_published)
                    until(compass, lambda: echoes)
                    assert echoes.pop(0) == (REPLY, offline_reply)
                    expect_stats(edge, bridge_ready=0, bridge_uplink_pending=1, bridge_realtime_offline_drops=1)
                    assert count_connections(endpoints, port, pid=os.getpid()) == 2
                    assert count_connections(endpoints, cloud_port, pid=edge.pid) == 0

                    cloud_config.write_text(cloud_config.read_text().replace("127.0.0.1:0", f"127.0.0.1:{cloud_port}"))
                    with instance(cloud_config):
                        cloud.reconnect()
                        expect_stats(edge, bridge_ready=1, bridge_uplink_pending=0)
                        until(cloud, lambda: reports)
                        assert reports.pop(0) == (REPLY, offline_reply)
                        assert count_connections(endpoints, cloud_port, pid=edge.pid) == 1
                        heartbeat = struct.pack(">IBH", 259, 20, 300)
                        deliver(compass, cloud, reports, HEARTBEAT, heartbeat)
                        deliver(cloud, compass, echoes, ECHO, heartbeat)
                        deliver(cloud, ota, queries, QUERY, query)
                        deliver(ota, cloud, reports, REPLY, reply, qos=1)


if __name__ == "__main__":
    signal.alarm(30)
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory))
    print("PASS: shared vehicle bridge resumes heartbeat/echo and replays the offline OTA reply")
