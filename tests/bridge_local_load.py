"""Compare local durable QoS 1 delivery across a 30-second uplink outage under continuous load."""
import argparse
import math
import os
import select
import sqlite3
from statistics import median
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, ExitStack
from pathlib import Path

from bridge import instance, ready
from bridge_qos1_load import BINARY
from m1 import connected, subscribe
from qos2 import connect, exchange, field, frame, read_frame
from retained_db import MID, client
from sustained_load import deliver, proc_field
from vehicle_process_trial import HOST, link


def paced_pair(sub, pub, topic, slot, target, sent, ack_ms):
    observations = []
    pending = {}
    peak = 0
    while len(observations) < target or pending:
        seq = len(sent)
        due = slot + seq / 5
        can_send = seq < target and len(pending) < 16
        if can_send and time.monotonic() >= due:
            mid = (seq % 65535 + 1).to_bytes(2, "big")
            assert mid not in pending
            pub.sendall(frame(0x32, topic + mid + seq.to_bytes(8, "big") + bytes(56)))
            sent.append(time.monotonic())
            pending[mid] = sent[-1]
            peak = max(peak, len(pending))
            continue
        timeout = max(0, due - time.monotonic()) if can_send else 5
        readable, _, _ = select.select([pub, sub], [], [], timeout)
        if not readable and not can_send:
            raise TimeoutError(f"{topic!r}: waiting for PUBACK or subscriber delivery")
        if pub in readable:
            header, mid = read_frame(pub)
            assert header == 0x40 and mid in pending
            ack_ms.append((time.monotonic() - pending.pop(mid)) * 1000)
        if sub in readable:
            header, body = read_frame(sub)
            received = time.monotonic()
            index = len(observations)
            assert header == 0x32 and body.startswith(topic)
            assert body[len(topic)+2:] == index.to_bytes(8, "big") + bytes(56)
            sub.sendall(frame(0x40, body[len(topic):len(topic)+2]))
            observations.append((received, (received - sent[index]) * 1000))
    exchange(sub, 0xc0, b"", 0xd0)
    return observations, peak, max(t - (slot + i / 5) for i, t in enumerate(sent))


def run(root, online_secs, offline_secs, recovery_secs, trace_storage=False, fixed_count=False, edge_binary=BINARY, inflight=None, one_way_delay_ms=0, paced=False, wal=False, device_io=False, retry_max_secs=None):
    phases = (online_secs, offline_secs, recovery_secs) if offline_secs else (online_secs,)
    duration = sum(phases)
    with ExitStack() as stack:
        cfg = root / "upstream.toml"
        cfg.write_text(f'listen="{HOST}:0"')
        _, upstream = stack.enter_context(instance(cfg, binary=BINARY))
        relay = stack.enter_context(ExitStack())
        port, _ = relay.enter_context(link(HOST, 0, HOST, upstream, None, one_way_delay_ms))
        if one_way_delay_ms:
            rtts = []
            for test_port in (upstream, port):
                with client((HOST, test_port)) as probe:
                    samples = []
                    for _ in range(5):
                        begin = time.monotonic()
                        exchange(probe, 0xc0, b"", 0xd0)
                        samples.append((time.monotonic() - begin) * 1000)
                    rtts.append(median(samples))
            print(f"direct_ping_ms={rtts[0]:.2f} relay_ping_ms={rtts[1]:.2f}", flush=True)
            assert rtts[1] >= 2 * one_way_delay_ms
        db = root / "edge.db"
        journal = 'storage_journal_mode="wal"\n' if wal else ""
        cfg = root / "edge.toml"
        cfg.write_text(f'listen="{HOST}:0"\nstorage_db="{db}"\nstats_interval_secs=1\n{journal}'
                       f'[bridge]\nremote_address="{HOST}:{port}"\nclient_id="load-edge"\n'
                       f'local_to_remote_queue_max_messages={40 * duration}\n'
                       'local_to_remote=[{local_topic="load/q1/#",remote_topic="load/q1/#"}]')
        if retry_max_secs is not None:
            with cfg.open("a") as out:
                out.write(f"\nretry_max_secs={retry_max_secs}\n")
        if inflight is not None:
            with cfg.open("a") as out:
                out.write(f"\nuplink_max_inflight={inflight}\n")
        edge, local = stack.enter_context(instance(cfg, binary=edge_binary, trace_storage=trace_storage))
        ready(edge)
        stats = []
        timings = []
        ready_times = []
        retries = []

        def collect():
            next_report = time.monotonic() + 60
            for line in edge.stderr:
                if line.startswith(("storage_timing bridge_", "storage_timing wait_publish ",
                                    "storage_timing sql_route ")):
                    _, operation, ns = line.split()
                    timings.append((time.monotonic(), operation, int(ns) / 1e6))
                elif line.startswith("bridge ready on "):
                    ready_times.append(time.monotonic())
                elif line.startswith("bridge ") and " retry in " in line:
                    retries.append((time.monotonic(), int(line.split()[-2])))
                elif line.startswith("stats "):
                    row = dict(p.split("=") for p in line.split()[1:])
                    stats.append((time.monotonic(), int(row["bridge_uplink_pending"]),
                                  int(row["bridge_uplink_acknowledged"])))
                    if not offline_secs and stats[-1][0] >= next_report:
                        print(f"live_acknowledged={stats[-1][2]} pending={stats[-1][1]}", flush=True)
                        next_report += 60

        reader = threading.Thread(target=collect, daemon=True)
        reader.start()
        stack.callback(reader.join)
        stack.callback(edge.terminate)
        cloud = stack.enter_context(connected(HOST, upstream))
        received = []
        cloud.on_message = lambda _, __, msg: received.append((msg.topic, bytes(msg.payload)))
        subscribe(cloud, "load/q1/#", qos=1)
        cloud.loop_start()
        stack.callback(cloud.loop_stop)
        peers = []
        for i in range(8):
            addr = (HOST, local)
            sub = stack.enter_context(connect(addr, f"load-sink-{i}".encode(), False))
            pub = stack.enter_context(client(addr))
            topic = field(f"load/q1/{i}".encode())
            sub.sendall(frame(0x82, MID + topic + bytes([1])))
            assert read_frame(sub) == (0x90, MID + bytes([1]))
            peers.append((sub, pub, topic))

        def checkpoint():
            return time.monotonic(), proc_field(edge.pid, "io", "write_bytes"), len(received)

        if device_io:
            dev = db.stat().st_dev
            dev_id = f"{os.major(dev)}:{os.minor(dev)}"
            stat_path = Path("/sys/dev/block") / dev_id / "stat"
            if not stat_path.is_file():
                raise RuntimeError(f"block device counters unavailable for {db} ({dev_id})")
            sectors_before = int(stat_path.read_text().split()[6])
        start = time.monotonic() + .1
        bounds = [(start, *checkpoint()[1:])]
        observations = [[] for _ in peers]
        sends = [[] for _ in peers]
        ack_times = [[] for _ in peers]
        peaks, delays = [], []
        with ThreadPoolExecutor(8) as pool:
            for index, seconds in enumerate(phases):
                if paced and index == 0:
                    jobs = [pool.submit(paced_pair, *pair, start + i / 40, duration * 5, sends[i], ack_times[i])
                            for i, pair in enumerate(peers)]
                elif fixed_count or (index == 0 and not paced):
                    phase_start = start if index == 0 else time.monotonic()
                    target = seconds * 5 if fixed_count else None
                    jobs = [pool.submit(deliver, *pair, start + duration, .2, phase_start + i / 40,
                                        target, len(observations[i])) for i, pair in enumerate(peers)]
                if fixed_count or index == len(phases) - 1:
                    for obs, job in zip(observations, jobs):
                        batch, peak, late = job.result()
                        if paced:
                            peaks.append(peak)
                            delays.append(late)
                        if fixed_count:
                            assert len(batch) == target
                        obs.extend(batch)
                else:
                    time.sleep(max(0, start + (online_secs if index == 0 else online_secs + offline_secs)
                                   - time.monotonic()))
                    for job in jobs:
                        if job.done():
                            job.result()
                            raise AssertionError("publisher exited early")
                if index == len(phases) - 1:
                    break
                bounds.append(checkpoint())
                if index == 1:
                    relay.enter_context(link(HOST, port, HOST, upstream, None, one_way_delay_ms))
                else:
                    relay.close()
                print(f"elapsed={bounds[-1][0]-start:.2f} relay_online={index == 1} latest_stats={stats[-1][1:]}", flush=True)
        bounds.append(checkpoint())
        samples = [item for batch in observations for item in batch]
        sent_times = [t for batch in sends for t in batch]
        if paced:
            ack_ms = sorted(t for batch in ack_times for t in batch)
            assert len(ack_ms) == len(sent_times) and ack_ms
            in_window = sum(start <= t < start + duration for t in sent_times)
            print(f"publisher_sent={len(sent_times)} in_window={in_window} "
                  f"input_rate={in_window / duration:.3f} publisher_pubacks={len(ack_ms)} "
                  f"publisher_puback_p99_ms={ack_ms[math.ceil(.99 * len(ack_ms)) - 1]:.3f} "
                  f"peak_inflight_per_client={max(peaks)} max_send_late_ms={max(delays)*1000:.3f}")
            assert len(sent_times) == len(samples) == 40 * duration
        online_stats = [row for row in stats if start <= row[0] < bounds[1][0]]
        if len(online_stats) >= 2:
            first, last = online_stats[0], online_stats[-1]
            elapsed = last[0] - first[0]
            print(f"online_ack_rate={(last[2]-first[2])/elapsed:.2f} "
                  f"pending_first={first[1]} pending_last={last[1]} "
                  f"pending_growth_per_s={(last[1]-first[1])/elapsed:.2f}")
        for minute in range(1, online_secs // 60 + 1):
            begin = start + (minute - 1) * 60
            end = begin + 60
            rows = [row for row in online_stats if begin <= row[0] < end]
            lat = sorted(ms for stamp, ms in samples if begin <= stamp < end)
            assert len(rows) >= 2 and lat
            first, last = rows[0], rows[-1]
            offered = f"sent={sum(begin <= t < end for t in sent_times)} " if paced else ""
            print(f"minute={minute} {offered}local={len(lat)} ack_rate={(last[2]-first[2])/(last[0]-first[0]):.2f} "
                  f"pending_end={last[1]} pending_peak={max(row[1] for row in rows)} "
                  f"local_p99_ms={lat[math.ceil(.99*len(lat))-1]:.3f}")
        for phase, (begin, before, delivered_before), (end, after, delivered_after) in zip(("online", "offline", "recovery"), bounds, bounds[1:]):
            lat = sorted(ms for when, ms in samples if begin <= when < end)
            pending = [n for stamp, n, _ in stats if begin <= stamp < end]
            print(f"{phase} seconds={end-begin:.2f} messages={len(lat)} rate={len(lat)/(end-begin):.2f} "
                  f"upstream_received_rate={(delivered_after-delivered_before)/(end-begin):.2f} "
                  f"local_p99_ms={lat[math.ceil(.99*len(lat))-1]:.3f} write_bytes={after-before} "
                  f"bytes_per_message={(after-before)/len(lat):.0f} sampled_peak={max(pending)}")
        total = len(samples)
        deadline = time.monotonic() + max(60, 3 * duration)
        next_report = time.monotonic() + 60
        while not (stats[-1][1:] == (0, total) and len(received) >= total):
            if time.monotonic() > deadline:
                raise TimeoutError(f"expected {total}, received={len(received)}, last stats {stats[-1]}")
            if time.monotonic() >= next_report:
                print(f"draining pending={stats[-1][1]} acknowledged={stats[-1][2]}", flush=True)
                next_report += 60
            time.sleep(.1)
        if device_io:
            sectors_after = int(stat_path.read_text().split()[6])
            assert sectors_after >= sectors_before
            written = (sectors_after - sectors_before) * 512
            print(f"device={stat_path.resolve().parent.name} dev_id={dev_id} "
                  f"device_write_bytes={written} device_bytes_per_message={written/total:.0f}")
        print(f"peak_rss_kib={proc_field(edge.pid, 'status', 'VmHWM')}")
        if paced:
            print(f"final_drain_s={stats[-1][0]-max(sent_times):.3f}")
        cloud.loop_stop()
        expected = {(f"load/q1/{i}", seq.to_bytes(8, "big") + bytes(56))
                    for i, obs in enumerate(observations) for seq in range(len(obs))}
        assert set(received) == expected
        if offline_secs:
            restored = bounds[2][0]
            for offset in range(0, recovery_secs - 9, 10):
                window = [n for stamp, n, _ in stats
                          if restored + offset <= stamp < min(restored + offset + 10, bounds[-1][0])]
                if window:
                    print(f"recovery_window_start_s={offset} pending_min={min(window)} pending_max={max(window)}")
            for stamp, delay_ms in retries:
                if stamp >= bounds[1][0]:
                    print(f"retry_relative_to_restore_s={stamp-restored:.2f} delay_ms={delay_ms}")
            for stamp in ready_times:
                if stamp >= restored:
                    print(f"bridge_ready_after_restore_s={stamp-restored:.2f}")
            for previous, current in zip(stats, stats[1:]):
                if previous[0] >= restored and current[1] < previous[1]:
                    print(f"first_pending_drop_after_restore_s={current[0]-restored:.2f} "
                          f"pending={previous[1]}->{current[1]}")
                    break
            empty = next(stamp for stamp, n, _ in stats if stamp > bounds[2][0] and n == 0)
            print(f"drain_after_restore_s={empty-bounds[2][0]:.2f}")
        print(f"unique={total} duplicates={len(received)-total} "
              f"tail_write_bytes={checkpoint()[1]-bounds[-1][1]}")
    if trace_storage:
        waits = ("bridge_lookup_wait", "bridge_delete_wait") if any(
            name == "bridge_lookup_wait" for _, name, _ in timings) else ("bridge_queue_wait",)
        operations = ("wait_publish", "sql_route", *waits, "bridge_lookup", "bridge_mark", "bridge_send",
                      "bridge_puback", "bridge_delete")
        windows = [("online", start, bounds[1][0])]
        if offline_secs:
            windows.append(("drain", bounds[-1][0], float("inf")))
        for phase, begin, end in windows:
            for op in operations:
                values = sorted(ms for stamp, name, ms in timings if name == op and begin <= stamp < end)
                if op in ("bridge_mark", "wait_publish", "sql_route") and not values:
                    print(f"{phase} {op} samples=0")
                    continue
                assert values, (phase, op)
                print(f"{phase} {op} samples={len(values)} mean_ms={sum(values)/len(values):.3f} "
                      f"p99_ms={values[math.ceil(.99*len(values))-1]:.3f}")
        delete_transactions = sum(name == "bridge_delete" for _, name, _ in timings)
        assert 0 < delete_transactions <= total
        if inflight in (None, 1):
            assert delete_transactions == total
        print(f"confirmed_messages={total} delete_transactions={delete_transactions}")
    with closing(sqlite3.connect(db)) as conn:
        if wal:
            assert conn.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        assert conn.execute("SELECT count(*) FROM pending").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM bridge_outbox").fetchone() == (0,)
    print("final_pending=0")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--phase-seconds", type=int, nargs=3, default=(300, 30, 270),
                        metavar=("ONLINE", "OFFLINE", "RECOVERY"))
    parser.add_argument("--trace-storage", action="store_true")
    parser.add_argument("--wal", action="store_true", help="use WAL for the temporary edge database")
    parser.add_argument("--device-io", action="store_true",
                        help="measure all writes to the edge database's Linux block device during the load and drain")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--paced", action="store_true", help="schedule 40 publishes/s with up to 16 outstanding per publisher")
    mode.add_argument("--fixed-count", action="store_true", help="finish exactly 40 messages per nominal second in each phase")
    parser.add_argument("--edge-binary", default=BINARY)
    parser.add_argument("--retry-max-secs", type=int, help="override the bridge retry delay cap")
    parser.add_argument("--inflight", type=int, choices=range(1, 17))
    parser.add_argument("--one-way-delay-ms", type=int, default=0, help="added propagation delay per relay direction")
    args = parser.parse_args()
    if args.one_way_delay_ms < 0:
        parser.error("one-way delay must be nonnegative")
    if args.phase_seconds[0] < 2 or (tuple(args.phase_seconds[1:]) != (0, 0) and min(args.phase_seconds[1:]) < 2):
        parser.error("use at least two seconds per phase, or ONLINE 0 0 for uninterrupted traffic")
    with tempfile.TemporaryDirectory() as tmp:
        run(Path(tmp), *args.phase_seconds, trace_storage=args.trace_storage, fixed_count=args.fixed_count,
            edge_binary=args.edge_binary, inflight=args.inflight, one_way_delay_ms=args.one_way_delay_ms, paced=args.paced, wal=args.wal, device_io=args.device_io,
            retry_max_secs=args.retry_max_secs)
