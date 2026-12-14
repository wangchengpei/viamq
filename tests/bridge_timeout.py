"""Keep TCP open while withholding MQTT acknowledgments, then verify bridge replay."""
import socket
import tempfile
from pathlib import Path
from time import monotonic

from bridge import instance, publish, sub
from bridge_outbox import delivery, upstream
from broker_stats import expect_stats
from qos2 import connect, field, frame, read_frame


def check(directory, listener):
    config = directory / "edge.toml"
    config.write_text(f'listen="127.0.0.1:0"\nstats_interval_secs=1\nstorage_db="{directory / "edge.db"}"\n'
                      f'[bridge]\nremote_address="127.0.0.1:{listener.getsockname()[1]}"\nclient_id="edge"\n'
                      'local_to_remote=[{local_topic="telemetry", remote_topic="vehicles/001/telemetry"}]\n'
                      'remote_to_local=[]\nlocal_to_remote_queue_max_messages=2\n')
    with instance(config) as (edge, port), connect(("127.0.0.1", port), b"local", False) as local, \
            connect(("127.0.0.1", port), b"observer", False) as observer:
        sub(observer, b"status")
        for answer_ping in (True, False):
            with upstream(listener) as stalled:
                stalled.settimeout(22)
                expect_stats(edge, bridge_ready=1)
                if not answer_ping:
                    # Start the silent outage with a PINGREQ already outstanding.
                    assert read_frame(stalled) == (0xc0, b"")
                start = monotonic()
                publish(local, b"telemetry", b"first")
                delivery(stalled, b"first")
                publish(local, b"telemetry", b"second")
                publish(local, b"status", b"local-only")
                assert read_frame(observer) == (0x30, field(b"status") + b"local-only")
                expect_stats(edge, bridge_uplink_pending=2)
                if answer_ping:
                    for _ in range(2):
                        assert read_frame(stalled) == (0xc0, b"")
                        stalled.sendall(frame(0xd0, b""))
                assert stalled.recv(1) == b""
                elapsed = monotonic() - start
                expected = 30 if answer_ping else 15
                assert abs(elapsed - expected) < 5, elapsed

            with upstream(listener) as recovered:
                for payload in (b"first", b"second"):
                    mid = delivery(recovered, payload)
                    recovered.sendall(frame(0x40, mid))
                expect_stats(edge, bridge_ready=1, bridge_uplink_pending=0,
                             bridge_puback_timeouts=1, bridge_pingresp_timeouts=int(not answer_ping))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp, socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(10)
        check(Path(tmp), listener)
    print("PASS: missing PUBACK and missing PINGRESP trigger reconnect and FIFO replay")
