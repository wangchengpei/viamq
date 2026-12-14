"""Loopback OTA cache query simulator. 'query' receives a request; 'reply MAP_SIZE SOFTWARE_SIZE' completes it."""
import json
import sys
import time

from m1 import connected, until
from vehicle_routes import QUERY, REPLY, VIN, receipts


def run(port):
    with connected("127.0.0.1", port, client_id="sim-ota") as client:
        queries = receipts(client, QUERY)
        print("ready", flush=True)
        for command in sys.stdin:
            if command.strip() == "query":
                until(client, lambda: queries)
                topic, body = queries.pop(0)
                request = json.loads(body)
                assert topic == QUERY and request["vin"] == VIN and request["channel"] == "mapservice/get_cache_size"
                print("ok", flush=True)
            elif command.startswith("reply "):
                map_size, software_size = map(int, command.split()[1:])
                response = json.dumps({"vin": VIN, "timestamp": time.time(), "channel": "vehicle/cache_size",
                                       "params": {"code": 0, "map_size": map_size, "software_size": software_size}})
                sent = client.publish(REPLY, response, qos=1)
                until(client, sent.is_published)
                print(response, flush=True)
            else:
                raise ValueError(command)


if __name__ == "__main__":
    run(int(sys.argv[1]))
