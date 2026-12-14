"""Loopback QoS 1 uplink benchmark with live traffic during backlog recovery."""
import argparse
import math
from collections import deque
import tempfile
import threading
import time
from contextlib import ExitStack
from pathlib import Path

from bridge import instance, publish, ready
from m1 import connected, subscribe
from qos2 import connect
from sustained_load import proc_field
from vehicle_process_trial import HOST, link

BINARY = "target/release/viamq"
RATE = 20
TOPIC = "load/events"


def soak(seconds, db, edge, stats, relay, port, upstream, sender, sink):
    # The default bridge window is one, so gaps can be detected without a growing set.
    unique = duplicates = sent = 0
    failures = []

    def receive(_, __, msg):
        nonlocal unique, duplicates
        seq = int.from_bytes(msg.payload[:8], "big")
        if seq > unique or msg.payload != seq.to_bytes(8, "big") + bytes(56):
            failures.append((seq, unique))
        elif seq == unique:
            unique += 1
        else:
            duplicates += 1

    sink.on_message = receive
    start = time.monotonic()
    while time.monotonic() - start < seconds:
        relay.close()
        for online, count in [(False, 50), (True, 250)]:
            if online:
                relay.enter_context(link(HOST, port, HOST, upstream, None, 50))
            for _ in range(count):
                before = time.monotonic()
                publish(sender, TOPIC.encode(), sent.to_bytes(8, "big") + bytes(56))
                sent += 1
                time.sleep(max(0, before + .2 - time.monotonic()))
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            assert not failures, failures[:3]
            if (stats and unique == sent and stats[-1][1]["bridge_uplink_pending"] == "0"
                    and int(stats[-1][1]["bridge_uplink_acknowledged"]) == sent):
                break
            time.sleep(.1)
        else:
            raise TimeoutError(f"sent={sent} unique={unique}")
        peak = max(int(row["bridge_uplink_pending"]) for _, row in list(stats))
        print(f"elapsed_s={time.monotonic()-start:.1f} unique={unique} duplicates={duplicates} "
              f"pending_peak={peak} final_pending=0 rss_kib={proc_field(edge.pid, 'status', 'VmRSS')} "
              f"db_bytes={db.stat().st_size} wal_bytes={Path(str(db)+'-wal').stat().st_size}", flush=True)
        stats.clear()
    print("PASS: repeated outage recovery", flush=True)


def run(root, soak_seconds=0):
    with ExitStack() as stack:
        cfg = root / "upstream.toml"
        cfg.write_text(f'listen="{HOST}:0"')
        _, upstream = stack.enter_context(instance(cfg, binary=BINARY))
        relay = stack.enter_context(ExitStack())
        port, _ = relay.enter_context(link(HOST, 0, HOST, upstream, None))
        journal = 'storage_journal_mode="wal"\n' if soak_seconds else ""
        cfg = root / "edge.toml"
        cfg.write_text(f'listen="{HOST}:0"\nstorage_db="{root / "edge.db"}"\nstats_interval_secs=1\n{journal}'
                       f'[bridge]\nremote_address="{HOST}:{port}"\nclient_id="load-edge"\n'
                       'local_to_remote_queue_max_messages=1024\n'
                       f'local_to_remote=[{{local_topic="{TOPIC}", remote_topic="{TOPIC}"}}]')
        edge, local = stack.enter_context(instance(cfg, binary=BINARY))
        ready(edge)
        stats = deque(maxlen=180)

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
        if soak_seconds:
            return soak(soak_seconds, root / "edge.db", edge, stats, relay, port, upstream, sender, sink)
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
        empty = next(stamp for stamp, row in list(stats) if stamp > restored
                     and int(row["bridge_uplink_acknowledged"]) >= 300
                     and int(row["bridge_uplink_pending"]) == 0)
        peak = max(int(row["bridge_uplink_pending"]) for _, row in list(stats))
        print(f"unique={len(seen)} duplicates={len(received)-len(seen)} sampled_peak={peak} "
              f"offline_send_s={restored-outage_start:.3f} last_offline_s={seen[299]-restored:.3f} sampled_empty_s={empty-restored:.3f} "
              f"recovery_p99_ms={live[math.ceil(.99*len(live))-1]:.3f} final_pending=0")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--soak-seconds", type=int, default=0, help="repeat WAL outage cycles for at least this long")
    args = parser.parse_args()
    if args.soak_seconds < 0:
        parser.error("duration must be nonnegative")
    with tempfile.TemporaryDirectory() as tmp:
        run(Path(tmp), args.soak_seconds)
