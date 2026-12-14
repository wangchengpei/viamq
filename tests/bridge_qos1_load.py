"""Loopback QoS 1 uplink benchmark with live traffic during backlog recovery."""
import math
import tempfile
import threading
import time
from contextlib import ExitStack
from pathlib import Path

from bridge import instance, publish, ready
from m1 import connected, subscribe
from qos2 import connect
from vehicle_process_trial import HOST, link

BINARY = "target/release/viamq"
RATE = 20
TOPIC = "load/events"


def run(root):
    with ExitStack() as stack:
        cfg = root / "upstream.toml"
        cfg.write_text(f'listen="{HOST}:0"')
        _, upstream = stack.enter_context(instance(cfg, binary=BINARY))
        relay = stack.enter_context(ExitStack())
        port, _ = relay.enter_context(link(HOST, 0, HOST, upstream, None))
        cfg = root / "edge.toml"
        cfg.write_text(f'listen="{HOST}:0"\nstorage_db="{root / "edge.db"}"\nstats_interval_secs=1\n'
                       f'[bridge]\nremote_address="{HOST}:{port}"\nclient_id="load-edge"\n'
                       'local_to_remote_queue_max_messages=1024\n'
                       f'local_to_remote=[{{local_topic="{TOPIC}", remote_topic="{TOPIC}"}}]')
        edge, local = stack.enter_context(instance(cfg, binary=BINARY))
        ready(edge)
        stats = []

        def sample():
            for line in edge.stderr:
                if line.startswith("stats "):
                    stats.append((time.monotonic(), dict(p.split("=") for p in line.split()[1:])))

        threading.Thread(target=sample, daemon=True).start()
        sink = stack.enter_context(connected(HOST, upstream))
        received = []
        sink.on_message = lambda _, __, msg: received.append((bytes(msg.payload), time.monotonic()))
        subscribe(sink, TOPIC, qos=1)
        sink.loop_start()
        stack.callback(sink.loop_stop)
        sender = stack.enter_context(connect((HOST, local), b"load-source", False))
        sent = []

        def traffic(count):
            for _ in range(count):
                seq = len(sent)
                start = time.monotonic()
                sent.append(start)
                publish(sender, TOPIC.encode(), seq.to_bytes(8, "big") + bytes(56))
                time.sleep(max(0, start + 1 / RATE - time.monotonic()))

        traffic(100)
        deadline = time.monotonic() + 10
        while len(received) < 100 and time.monotonic() < deadline:
            time.sleep(.05)
        assert len(received) == 100
        relay.close()
        outage_start = time.monotonic()
        traffic(200)
        assert len(received) == 100
        restored = time.monotonic()
        relay.enter_context(link(HOST, port, HOST, upstream, None))
        traffic(400)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if (stats and int(stats[-1][1]["bridge_uplink_acknowledged"]) == len(sent)
                    and int(stats[-1][1]["bridge_uplink_pending"]) == 0 and len(received) >= len(sent)):
                break
            time.sleep(.05)
        else:
            raise TimeoutError("uplink did not drain")
        seen = {}
        for body, stamp in received:
            seq = int.from_bytes(body[:8], "big")
            assert body == seq.to_bytes(8, "big") + bytes(56)
            seen.setdefault(seq, stamp)
        assert list(seen) == list(range(len(sent)))
        live = sorted((seen[i] - sent[i]) * 1000 for i in range(300, len(sent)))
        empty = next(stamp for stamp, row in stats if stamp > restored
                     and int(row["bridge_uplink_acknowledged"]) >= 300
                     and int(row["bridge_uplink_pending"]) == 0)
        peak = max(int(row["bridge_uplink_pending"]) for _, row in stats)
        print(f"unique={len(seen)} duplicates={len(received)-len(seen)} sampled_peak={peak} "
              f"offline_send_s={restored-outage_start:.3f} last_offline_s={seen[299]-restored:.3f} sampled_empty_s={empty-restored:.3f} "
              f"recovery_p99_ms={live[math.ceil(.99*len(live))-1]:.3f} final_pending=0")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        run(Path(tmp))
