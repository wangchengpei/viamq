"""Check the Linux connection probe across a disconnect and reconnect on loopback."""
import json
import socket
import subprocess
import sys
from pathlib import Path


def check():
    probe = Path(__file__).with_name("upstream_connections.py")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        address = listener.getsockname()
        command = [sys.executable, str(probe), str(address[1]), address[0], "--expect", "1"]
        with socket.create_connection(address) as first, listener.accept()[0] as peer:
            sample = json.loads(subprocess.check_output(command, timeout=5))
            assert sample["established"] == 1 and "elapsed_ms" not in sample
            with subprocess.Popen(command + ["--samples", "3"], stdout=subprocess.PIPE, text=True) as proc:
                online = json.loads(proc.stdout.readline())
                first.close()
                peer.close()
                offline = json.loads(proc.stdout.readline())
                with socket.create_connection(address), listener.accept()[0]:
                    recovered = json.loads(proc.stdout.readline())
                assert proc.wait(timeout=5) == 1
                assert [s["established"] for s in (online, offline, recovered)] == [1, 0, 1]
                assert online["elapsed_ms"] < offline["elapsed_ms"] < recovered["elapsed_ms"]


if __name__ == "__main__":
    check()
    print("PASS: the connection probe recorded the outage and returned a mismatch after recovery")
