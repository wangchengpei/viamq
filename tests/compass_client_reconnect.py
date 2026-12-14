"""Run a Compass checkout's MQTT handshake and heartbeat across a local gateway restart."""
import argparse
import json
import logging
import struct
import tempfile
from pathlib import Path
from time import monotonic

from bridge import instance, ready
from client_checkout import load_client
from m1 import connected, subscribe


def check(repo, directory):
    class Probe(load_client(repo)):
        def on_connect(self, result):
            self.delay = None

        def on_disconnect(self, result):
            pass

        def on_message(self, msg):
            pass

    handshake = "test/TESTVIN/handshake"
    heartbeat = "test/web/heartbeat/TESTVIN"
    echo = "test/web/heartbeat_echo/TESTVIN"
    host = "127.0.0.1"
    config = directory / "cloud.toml"
    config.write_text(f'listen="{host}:0"')
    with instance(config) as (_, cloud_port), connected(host, cloud_port) as cloud:
        requests = []
        sequences = []

        def respond(_, __, msg):
            if msg.topic == "edge/" + handshake:
                rid = json.loads(msg.payload)["params"]["req_id"]
                requests.append(rid)
                cloud.publish("edge/" + handshake + "Echo",
                              json.dumps({"params": {"req_id": rid, "results": {"probe": True}}}))
            else:
                seq, misses, threshold = struct.unpack(">IBH", msg.payload)
                assert (misses, threshold) == (20, 60)
                sequences.append(seq)
                cloud.publish("edge/" + echo, msg.payload)

        cloud.on_message = respond
        subscribe(cloud, "edge/" + handshake, "edge/" + heartbeat)
        edge_config = directory / "edge.toml"
        edge_config.write_text(f'listen="{host}:0"\n[bridge]\nremote_address="{host}:{cloud_port}"\n'
                               f'client_id="edge"\nlocal_to_remote=[{{local_topic="{handshake}", remote_topic="edge/{handshake}"}}, {{local_topic="{heartbeat}", remote_topic="edge/{heartbeat}"}}]\n'
                               f'remote_to_local=[{{local_topic="{handshake}Echo", remote_topic="edge/{handshake}Echo"}}, {{local_topic="{echo}", remote_topic="edge/{echo}"}}]\n')
        with instance(edge_config) as (edge, port):
            ready(edge)
            client = Probe("compass", "web", logging.getLogger("compass_probe"))
            client.set_broker_address(host, port)
            client.set_vin("TESTVIN")
            client.set_broker_id("test")
            client.enable_custom_heartbeat = True

            def wait_for_echo(previous_request):
                deadline = monotonic() + 18  # Includes a retry of the application's 10-second handshake.
                while monotonic() < deadline:
                    assert cloud.loop(timeout=0.1) == 0
                    data = client.get_handshake_data() if client.is_ready() else None
                    if data and requests and data["params"]["req_id"] == requests[-1] != previous_request and client.delay is not None:
                        return
                raise TimeoutError("Compass did not complete its handshake and heartbeat echo")

            client.start()
            try:
                wait_for_echo(None)
                first_request, first_seq = requests[-1], sequences[-1]
                edge.terminate()
                edge.wait(timeout=5)
                edge_config.write_text(edge_config.read_text().replace(f'listen="{host}:0"', f'listen="{host}:{port}"'))
                with instance(edge_config) as (restarted, _):
                    ready(restarted)
                    wait_for_echo(first_request)
                    assert sequences[-1] > first_seq
            finally:
                client.shutdown()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("compass_repo", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        check(args.compass_repo, Path(tmp))
    print("PASS: Compass resumed its application handshake and heartbeat echo after gateway restart")
