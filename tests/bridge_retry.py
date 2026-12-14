"""Check retry growth after failed SUBACK and reset after a successful subscription."""
import select
import signal
import socket
import tempfile
from pathlib import Path
from time import monotonic

from bridge import MID, instance, ready
from bridge_outbox import upstream
from broker_stats import expect_stats
from qos2 import field, frame, read_frame


def check(directory, listener):
    config = directory / "broker.toml"
    config.write_text(f'listen="127.0.0.1:0"\nstats_interval_secs=1\n[bridge]\nclient_id="edge"\n'
                      f'remote_address="127.0.0.1:{listener.getsockname()[1]}"\n'
                      'local_to_remote=[]\nremote_to_local=[{local_topic="commands", remote_topic="edge/commands"}, {local_topic="updates", remote_topic="edge/updates"}]\n')
    with instance(config) as (edge, _):
        subscription = (0x82, MID + field(b"edge/commands") + b"\0" + field(b"edge/updates") + b"\0")
        for code, grant, upper_ms in [(5, None, 3000), (0, 0x80, 6000), (0, 0, 3000), (0, 1, 6000)]:
            with upstream(listener, code=code) as cloud:
                if code:
                    assert cloud.recv(1) == b""
                    reason = "CONNECT refused: NotAuthorized"
                else:
                    assert read_frame(cloud) == subscription
                    cloud.sendall(frame(0x90, MID + bytes([0, grant])))
                    if grant:
                        assert cloud.recv(1) == b""
                        reason = 'for "edge/updates"'
                    else:
                        ready(edge)
                        expect_stats(edge, bridge_ready=1, bridge_last_recovery_ms=-1,
                                     bridge_tcp_connections_total=3, bridge_ready_connections_total=1,
                                     bridge_connect_refusals=1, bridge_suback_failures=1)
                        outage = monotonic()
                if code or grant:
                    failure = next(line for line in edge.stderr if "disconnected:" in line)
                    assert reason in failure, failure
            start = monotonic()
            for line in edge.stderr:
                if " retry in " in line:
                    delay_ms = int(line.split()[-2])
                    assert upper_ms // 2 <= delay_ms <= upper_ms, line
                    break
            else:
                raise AssertionError("bridge exited before retry")
            # Leave the incoming connection queued for the next handshake.
            assert select.select([listener], [], [], 9)[0]
            assert abs((monotonic() - start) * 1000 - delay_ms) < 1000

        with upstream(listener) as cloud:
            assert read_frame(cloud) == subscription
            expect_stats(edge, bridge_ready=0, bridge_last_recovery_ms=-1,
                         bridge_tcp_connections_total=5, bridge_ready_connections_total=1)
            cloud.sendall(frame(0x90, MID + b"\0\0"))
            expected_ms = (monotonic() - outage) * 1000
            ready(edge)
            snapshot = expect_stats(edge, bridge_ready=1, bridge_connect_refusals=1, bridge_suback_failures=2,
                                    bridge_tcp_connections_total=5, bridge_ready_connections_total=2)
            assert abs(int(snapshot["bridge_last_recovery_ms"]) - expected_ms) < 1000, snapshot


if __name__ == "__main__":
    signal.alarm(30)
    with tempfile.TemporaryDirectory() as tmp, socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(10)
        check(Path(tmp), listener)
    print("PASS: failed SUBACK increases retry delay and recovery duration includes all retries through successful SUBACK")
