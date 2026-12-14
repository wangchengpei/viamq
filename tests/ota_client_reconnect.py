"""Exercise an OTA checkout's actual MQTT client thread against two loopback ViaMQ brokers."""
import argparse
import sys
import tempfile
from pathlib import Path
from types import ModuleType
from unittest.mock import patch

from bridge import instance, ready
from broker_stats import expect_stats
from client_checkout import load_client
from m1 import connected, subscribe, until


def check(repo, directory):
    host = "127.0.0.1"
    cloud_config = directory / "cloud.toml"
    cloud_config.write_text(f'listen="{host}:0"')
    with instance(cloud_config) as (_, cloud_port), connected(host, cloud_port) as cloud:
        replies = []
        cloud.on_message = lambda _, __, msg: replies.append(bytes(msg.payload))
        subscribe(cloud, "edge/probe/reply")
        edge_config = directory / "edge.toml"
        edge_config.write_text(f'listen="{host}:0"\nstorage_db="{directory / "edge.db"}"\nstats_interval_secs=1\n[bridge]\nremote_address="{host}:{cloud_port}"\n'
                               'client_id="test-edge"\nlocal_to_remote_queue_max_messages=4\nlocal_to_remote=[{local_topic="probe/reply", remote_topic="edge/probe/reply"}]\nremote_to_local=[{local_topic="probe/query", remote_topic="edge/probe/query"}]\n')
        with instance(edge_config) as (edge, port):
            ready(edge)
            settings = {"mqtt.server": f"{host}:{port}", "uvin": "TESTVIN", "mqtt.broker_id": "test",
                        "mqtt.keepalive_interval": 10, "mqtt.retry_interval_min": 1, "mqtt.retry_interval_max": 2}
            base = load_client(repo)
            config = ModuleType("config")
            config.get_config = settings.get

            class Probe(base):
                def on_connect(self, result):
                    self._subscribe("probe/query")
                    self._publish("probe/reply", b"connected", qos=1)

                def on_message(self, msg):
                    self._publish("probe/reply", msg.payload, qos=1)

                def on_disconnect(self, result):
                    pass

            def exchange(payload):
                until(cloud, lambda: replies)
                assert replies.pop(0) == b"connected"
                cloud.publish("edge/probe/query", payload)
                until(cloud, lambda: replies)
                assert replies.pop(0) == payload

            with patch.dict(sys.modules, {"config": config}):
                client = Probe("probe")
                client.start()
                try:
                    exchange(b"first")
                    expect_stats(edge, bridge_uplink_acknowledged=2, bridge_uplink_pending=0)
                    edge.terminate()
                    edge.wait(timeout=5)
                    edge_config.write_text(edge_config.read_text().replace(f'listen="{host}:0"', f'listen="{host}:{port}"'))
                    with instance(edge_config) as (restarted, _):
                        ready(restarted)
                        exchange(b"after restart")
                        client.shutdown()
                finally:
                    if client.is_alive():
                        client.disconnect()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ota_repo", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        check(args.ota_repo, Path(tmp))
    print("PASS: OTA MQTT client thread reconnected to the restarted local gateway and resumed traffic")
