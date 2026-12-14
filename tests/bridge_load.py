"""Linux release baseline: paced Compass QoS 0 and OTA QoS 1, outage and live catch-up."""
import argparse
import hashlib
import json
import math
import os
import struct
import sys
import tempfile
import threading
import time
from collections import Counter
from contextlib import ExitStack
from pathlib import Path

from bridge import instance, ready
from m1 import connected, subscribe
from sustained_load import proc_field
from vehicle_process_trial import HOST, link, simulator, step
from vehicle_routes import HEARTBEAT, QUERY, REPLY, VIN


def run(args, root):
    outages = args.outages or [args.seconds]
    binary = args.binary.resolve()
    cfg = root / "cloud.toml"
    cfg.write_text(f'listen="{HOST}:0"')
    with ExitStack() as stack:
        _, cloud_port = stack.enter_context(instance(cfg, binary=str(binary)))
        cloud = stack.enter_context(connected(HOST, cloud_port))
        received = []
        cloud.on_message = lambda _, __, msg: received.append((msg.topic, bytes(msg.payload), time.monotonic()))
        subscribe(cloud, HEARTBEAT, REPLY, qos=1)
        cloud.loop_start()
        stack.callback(cloud.loop_stop)
        primary = stack.enter_context(ExitStack())
        port, _ = primary.enter_context(link(HOST, 0, HOST, cloud_port, None))
        cfg = root / "edge.toml"
        cfg.write_text(f'listen="{HOST}:0"\nstorage_db="{root / "edge.db"}"\nstats_interval_secs=1\n'
                       f'[bridge]\nremote_address="{HOST}:{port}"\nclient_id="load-edge"\n'
                       f'local_to_remote_queue_max_messages={args.rate * (max(outages) + 2 * args.seconds + 10)}\n'
                       f'local_to_remote=[{{local_topic="{HEARTBEAT}", remote_topic="{HEARTBEAT}"}}, {{local_topic="{REPLY}", remote_topic="{REPLY}"}}]\nremote_to_local=[]')
        edge, local = stack.enter_context(instance(cfg, binary=str(binary)))
        ready(edge)
        snapshots = []

        def collect():
            for line in edge.stderr:
                if line.startswith("stats "):
                    snapshots.append((time.monotonic(), dict(pair.split("=") for pair in line.split()[1:])))

        thread = threading.Thread(target=collect, daemon=True)
        thread.start()
        compass = stack.enter_context(simulator("compass", local))
        ota = stack.enter_context(simulator("ota", local))
        driver = stack.enter_context(connected(HOST, local))
        request = json.dumps({"vin": VIN, "channel": "mapservice/get_cache_size", "params": {}})
        issued = {}
        seq = 0
        phase_counts = {}
        phase_seconds = {}

        def traffic(phase, seconds):
            nonlocal seq
            start = time.monotonic()
            count = 0
            while time.monotonic() - start < seconds:
                tick = time.monotonic()
                seq += 1
                issued[(HEARTBEAT, struct.pack(">IBH", seq, 20, 300))] = (phase, tick)
                assert step(compass, seq) == "ok"
                sent = driver.publish(QUERY, request)
                assert sent.is_published()
                assert step(ota, "query") == "ok"
                before = time.monotonic()
                payload = step(ota, "reply").encode()
                assert (REPLY, payload) not in issued
                issued[(REPLY, payload)] = (phase, before)
                count += 1
                time.sleep(max(0, tick + 1 / args.rate - time.monotonic()))
            phase_counts[phase] = count
            phase_seconds[phase] = round(time.monotonic() - start, 3)

        def wait_snapshot(since, timeout=20, **fields):
            end = time.monotonic() + timeout
            while time.monotonic() < end:
                for stamp, values in reversed(snapshots):
                    if stamp < since:
                        break
                    if all(values.get(k) == str(v) for k, v in fields.items()):
                        return stamp, values
                time.sleep(.05)
            raise TimeoutError(f"expected {fields}, last snapshot {snapshots[-1:]}")

        written_before = proc_field(edge.pid, "io", "write_bytes")
        traffic("normal", args.seconds)
        wait_snapshot(time.monotonic(), bridge_uplink_pending=0, bridge_uplink_acknowledged=seq)
        cycles = []
        for index, seconds in enumerate(outages, 1):
            offline = f"offline_{index}" if args.outages else "offline"
            recovery = f"recovery_{index}" if args.outages else "recovery"
            start_writes = proc_field(edge.pid, "io", "write_bytes")
            primary.close()
            wait_snapshot(time.monotonic(), bridge_ready=0)
            traffic(offline, seconds)
            backlog = phase_counts[offline]
            wait_snapshot(time.monotonic(), bridge_ready=0, bridge_uplink_pending=backlog)
            previous = seq
            port, _ = primary.enter_context(link(HOST, port, HOST, cloud_port, None))
            restored = time.monotonic()
            traffic(recovery, args.seconds)
            end_traffic = time.monotonic()
            drained, final = wait_snapshot(end_traffic, timeout=max(20, args.seconds),
                                           bridge_ready=1, bridge_uplink_pending=0,
                                           bridge_uplink_acknowledged=seq)
            samples = [(stamp, int(values["bridge_uplink_pending"])) for stamp, values in snapshots
                       if restored <= stamp <= end_traffic and values["bridge_ready"] == "1"
                       and int(values["bridge_uplink_acknowledged"]) > previous]
            caught_up = next((round(stamp-restored, 3) for stamp, pending in samples if pending == 0), None)
            if not args.outages:
                assert caught_up is not None, "no zero-backlog sample with new publications during recovery"
            cycles.append(dict(offline=offline, recovery=recovery, restored=restored,
                               offline_pending=backlog, observed_zero_backlog_s=caught_up,
                               min_live_pending=min((n for _, n in samples), default=None),
                               verified_empty_after_traffic_s=round(drained-end_traffic, 3),
                               peak_rss_kib=proc_field(edge.pid, "status", "VmHWM"),
                               write_bytes=proc_field(edge.pid, "io", "write_bytes") - start_writes))
            print(f"cycle {index}: backlog {backlog}, live zero sample (s): {caught_up}",
                  file=sys.stderr, flush=True)
        written = proc_field(edge.pid, "io", "write_bytes") - written_before
        rss = proc_field(edge.pid, "status", "VmHWM")
        cloud.loop_stop()
        counts = Counter()
        latency = {}
        last_received = {}
        for topic, payload, stamp in received:
            phase, sent = issued[(topic, payload)]
            counts[(topic, payload)] += 1
            if counts[(topic, payload)] == 1:
                latency.setdefault((phase, topic), []).append((stamp - sent) * 1000)
                if topic == REPLY:
                    last_received[phase] = stamp
        missing = [key for key in issued if not counts[key]]
        assert all(topic == HEARTBEAT for topic, _ in missing)
        dropped = int(final["bridge_realtime_offline_drops"])
        assert len(missing) == dropped
        for cycle in cycles:
            offline = cycle.pop("offline")
            recovery = cycle.pop("recovery")
            assert len(latency[offline, REPLY]) == cycle["offline_pending"]
            assert not latency.get((offline, HEARTBEAT))
            cycle["last_offline_received_s"] = round(last_received[offline] - cycle.pop("restored"), 3)
            new_latencies = sorted(latency[recovery, REPLY])
            cycle["new_reply_p99_ms"] = round(new_latencies[math.ceil(.99 * len(new_latencies)) - 1], 3)
        cycle_report = {"cycles": cycles} if args.outages else {
            key: cycles[0][key] for key in ("offline_pending", "last_offline_received_s", "observed_zero_backlog_s")
        }
        print(json.dumps(dict(binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                              storage_device=f"{os.major(root.stat().st_dev)}:{os.minor(root.stat().st_dev)}",
                              phase_seconds=phase_seconds, pairs_sent=phase_counts,
                              qos0_received=sum(n for (t, _), n in counts.items() if t == HEARTBEAT),
                              qos0_dropped=dropped, qos1_received=sum(n for (t, _), n in counts.items() if t == REPLY),
                              qos1_duplicates=sum(n-1 for (t, _), n in counts.items() if t == REPLY),
                              final_pending=0, **cycle_report,
                              peak_rss_kib=rss, write_bytes=written,
                              p99_ms={f"{phase}_{'q0' if topic == HEARTBEAT else 'q1'}":
                                      round(sorted(ms)[math.ceil(len(ms)*.99)-1], 3)
                                      for (phase, topic), ms in latency.items()}), indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/release/viamq"))
    parser.add_argument("--seconds", type=int, default=30, help="seconds per traffic phase")
    parser.add_argument("--rate", type=int, default=10, help="maximum pairs per second")
    parser.add_argument("--outages", nargs="+", type=int, metavar="SECONDS",
                        help="successive offline durations on the same edge; --seconds sets normal and recovery duration")
    args = parser.parse_args()
    if args.outages and min(args.outages) < 1:
        parser.error("outage durations must be positive")
    if args.seconds < 10 or args.rate < 1:
        parser.error("use at least 10 seconds per phase and a positive rate")
    with tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR") or None) as directory:
        run(args, Path(directory).resolve())
