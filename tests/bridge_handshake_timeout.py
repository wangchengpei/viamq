"""Withhold each upstream handshake acknowledgment and then recover the queued publish."""
import socket
import tempfile
from pathlib import Path

from bridge import MID, instance, publish
from bridge_outbox import delivery
from broker_stats import expect_stats
from qos2 import connect, field, frame, read_frame


def check(directory, listener):
    config = directory / "edge.toml"
    config.write_text(f'listen="127.0.0.1:0"\nstats_interval_secs=1\nstorage_db="{directory / "edge.db"}"\n'
                      f'[bridge]\nremote_address="127.0.0.1:{listener.getsockname()[1]}"\nclient_id="edge"\n'
                      'local_to_remote=[{local_topic="telemetry", remote_topic="vehicles/001/telemetry"}]\nlocal_to_remote_queue_max_messages=2\n'
                      'remote_to_local=[{local_topic="cmd", remote_topic="vehicles/001/cmd"}]\ndownlink_qos=1\nunsubscribe_remote_topics=["vehicles/001/old"]\n')
    with instance(config) as (edge, port):
        with connect(("127.0.0.1", port), b"source", False) as source:
            publish(source, b"telemetry", b"queued")
        for stage in ("CONNECT/CONNACK", "SUBSCRIBE/SUBACK", "UNSUBSCRIBE/UNSUBACK", None):
            cloud, _ = listener.accept()
            with cloud:
                cloud.settimeout(15)
                assert read_frame(cloud)[0] == 0x10
                if stage != "CONNECT/CONNACK":
                    cloud.sendall(frame(0x20, b"\x01\x00"))
                    assert read_frame(cloud) == (0x82, MID + field(b"vehicles/001/cmd") + b"\x01")
                    if stage != "SUBSCRIBE/SUBACK":
                        cloud.sendall(frame(0x90, MID + b"\x01"))
                        assert read_frame(cloud) == (0xa2, MID + field(b"vehicles/001/old"))
                if stage is None:
                    cloud.sendall(frame(0xb0, MID))
                    pkid = delivery(cloud, b"queued")
                    cloud.sendall(frame(0x40, pkid))
                    expect_stats(edge, bridge_ready=1, bridge_uplink_pending=0,
                                 bridge_tcp_connections_total=4, bridge_ready_connections_total=1)
                else:
                    assert cloud.recv(1) == b"", f"bridge sent traffic while waiting at {stage}"
                    failure = next(line for line in edge.stderr if "disconnected:" in line)
                    assert f"upstream MQTT handshake timeout during {stage}" in failure, failure
                    expect_stats(edge, bridge_ready=0, bridge_uplink_pending=1)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp, socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(15)
        check(Path(tmp), listener)
    print("PASS: handshake deadlines identify all three stages and preserve the uplink through recovery")
