"""Check how the vehicle checkout resends a pending reply across a local MQTT disconnect."""
import argparse
import json
import socket
import sys
from pathlib import Path
from types import ModuleType
from unittest.mock import patch

from client_checkout import load_client
from qos2 import field, frame, read_frame


def check(repo):
    topic = "/ota/TESTVIN/vehicle/cache_size"
    with socket.create_server(("127.0.0.1", 0)) as server:
        server.settimeout(10)
        settings = {"mqtt.server": "127.0.0.1:%d" % server.getsockname()[1], "uvin": "TESTVIN",
                    "mqtt.broker_id": "probe", "mqtt.keepalive_interval": 10, "mqtt.retry_interval_min": 1, "mqtt.retry_interval_max": 1}
        config = ModuleType("config")
        config.get_config = settings.get
        base = load_client(repo)

        class Probe(base):
            issued = False

            def on_connect(self, result):
                if not self.issued:
                    self.issued = True
                    payload = self.pack_standard_payload("vehicle/cache_size", {"code": 0, "map_size": 11, "software_size": 22})
                    self._publish(topic, payload, qos=1)

            def on_message(self, msg):
                pass

            def on_disconnect(self, result):
                pass

        with patch.dict(sys.modules, {"config": config}):
            client = Probe("probe")
            client.start()
            try:
                for attempt in range(2):
                    conn, _ = server.accept()
                    with conn:
                        conn.settimeout(5)
                        header, _ = read_frame(conn)
                        assert header == 0x10
                        conn.sendall(frame(0x20, b"\x00\x00"))
                        header, body = read_frame(conn)
                        prefix = field(topic.encode())
                        assert body.startswith(prefix)
                        payload = body[len(prefix)+2:]
                        mid = body[len(prefix):len(prefix)+2]
                        if attempt == 0:
                            assert header == 0x32 and mid != b"\x00\x00"
                            first = mid
                            first_payload = payload
                            envelope = json.loads(payload)
                            assert isinstance(envelope.pop("timestamp"), (int, float))
                            assert envelope == {"vin": "TESTVIN", "channel": "vehicle/cache_size",
                                                "params": {"code": 0, "map_size": 11, "software_size": 22}}
                            # Close without PUBACK. The application issues no second publish.
                        else:
                            assert header == 0x3a and mid == first and payload == first_payload
                            conn.sendall(frame(0x40, mid))
                            client.shutdown()
            finally:
                if client.is_alive():
                    client.shutdown()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ota_repo", type=Path)
    check(parser.parse_args().ota_repo)
    print("PASS: one OTA publish, same payload and packet ID retransmitted with DUP after reconnect")
