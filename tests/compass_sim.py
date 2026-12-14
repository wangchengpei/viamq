"""Loopback Compass simulator. Send a sequence number on stdin, then 'echo' to verify it."""
import struct
import sys

from m1 import connected, until
from vehicle_routes import ECHO, HEARTBEAT, receipts


def run(port):
    with connected("127.0.0.1", port, client_id="sim-compass") as client:
        echoes = receipts(client, ECHO)
        print("ready", flush=True)
        for command in sys.stdin:
            if command.strip() == "echo":
                until(client, lambda: echoes)
                assert echoes.pop(0) == (ECHO, heartbeat)
            else:
                heartbeat = struct.pack(">IBH", int(command), 20, 300)
                sent = client.publish(HEARTBEAT, heartbeat)
                until(client, sent.is_published)
            print("ok", flush=True)


if __name__ == "__main__":
    run(int(sys.argv[1]))
