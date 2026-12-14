"""Verify bidirectional MQTT 3.1.1 bridging against a private Mosquitto 2.x process."""
import argparse
from contextlib import contextmanager
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import time

from bridge import MID, instance, publish, sub
from bridge_downlink import consume, stop, verify_upstream_unsubscribe
from broker_stats import expect_stats
from qos2 import connect, field, frame, read_frame


@contextmanager
def upstream(executable, conf):
    with subprocess.Popen([executable, "-c", conf], stderr=subprocess.PIPE, text=True) as broker:
        try:
            for line in broker.stderr:
                if "mosquitto version" in line and " running" in line:
                    break
            else:
                raise RuntimeError(f"Mosquitto failed to start (exit {broker.wait()})")
            yield broker
        finally:
            broker.terminate()
            broker.wait(timeout=5)


def check(directory, executable):
    host = "127.0.0.1"
    with socket.socket() as reservation:
        reservation.bind((host, 0))
        address = reservation.getsockname()
    port = address[1]
    conf = directory / "mosquitto.conf"
    conf.write_text(f"listener {port} {host}\nallow_anonymous true\n"
                    f"persistence true\nautosave_interval 0\npersistence_location {directory}/\n")
    config = directory / "edge.toml"
    config.write_text(f'listen="{host}:0"\nstats_interval_secs=1\n'
                      f'storage_db="{directory / "edge.db"}"\n[bridge]\n'
                      f'remote_address="{host}:{port}"\nclient_id="vehicle"\n'
                      'local_to_remote=[{local_topic="telemetry/+", remote_topic="cars/1/telemetry/+"}]\n'
                      'remote_to_local=[{local_topic="command/#", remote_topic="cars/1/command/#"}]\ndownlink_qos=1\nlocal_to_remote_queue_max_messages=4\n')

    with upstream(executable, conf):
        with connect(address, b"cloud", False) as cloud:
            sub(cloud, b"cars/1/telemetry/+")
            with instance(config) as (edge, local):
                expect_stats(edge, bridge_ready=1)
                with connect((host, local), b"service", False) as service:
                    service.sendall(frame(0x82, MID + field(b"command/#") + b"\x01"))
                    assert read_frame(service) == (0x90, MID + b"\x01")
                    publish(cloud, b"cars/2/command", b"wrong vehicle")
                    publish(cloud, b"cars/1/command", b"online")
                    consume(service, b"online")
                    expect_stats(edge, pending_messages=0)
                stop(edge)
            for payload in (b"first offline", b"second offline"):
                publish(cloud, b"cars/1/command", payload)

    database = directory / "mosquitto.db"
    with upstream(executable, conf) as broker, connect(address, b"cloud", True) as cloud:
        publish(cloud, b"cars/1/command", b"before snapshot")
        previous_inode = database.stat().st_ino
        broker.send_signal(signal.SIGUSR1)
        # Mosquitto replaces the snapshot file after writing the new database.
        deadline = time.monotonic() + 5
        while database.stat().st_ino == previous_inode:
            if time.monotonic() >= deadline:
                raise TimeoutError("Mosquitto did not replace its persistence snapshot")
            time.sleep(0.02)
        publish(cloud, b"cars/1/command", b"after snapshot")
        stop(broker)

    with upstream(executable, conf), connect(address, b"cloud", True) as cloud:
        publish(cloud, b"cars/1/command", b"after recovery")
        with instance(config) as (edge, local):
            expect_stats(edge, bridge_ready=1)
            with connect((host, local), b"service", True) as service:
                consume(service, b"first offline")
                consume(service, b"second offline")
                consume(service, b"before snapshot")
                consume(service, b"after recovery")
                publish(service, b"telemetry/status", b"done")
                assert read_frame(cloud) == (0x30, field(b"cars/1/telemetry/status") + b"done")
                expect_stats(edge, bridge_uplink_pending=0)
        verify_upstream_unsubscribe(config, address, cloud, b"vehicle")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mosquitto", default="mosquitto", help="path to the Mosquitto broker executable")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(tmp), args.mosquitto)
    print("PASS: Mosquitto snapshot recovery, uplink, and upstream removal of the retired command subscription")
