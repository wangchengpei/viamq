"""Linux loopback QoS 1 load baseline with concurrent publisher/subscriber pairs and SQLite."""
from concurrent.futures import ThreadPoolExecutor
from collections import defaultdict
from contextlib import ExitStack
from itertools import count
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
import threading

from qos2 import connect, exchange, field, frame, read_frame
from retained_db import MID, client


def proc_field(pid, filename, key):
    for line in Path(f"/proc/{pid}/{filename}").read_text().splitlines():
        name, value = line.split(":", 1)
        if name == key:
            return int(value.split()[0])
    raise ValueError(f"{key} missing from /proc/{pid}/{filename}")


def deliver(sub, pub, topic, deadline, interval, slot, target, first_seq=0):
    observations = []
    missed = 0
    max_late = 0
    sequences = count() if slot is None or target is None else range(target)
    for seq in sequences:
        if (slot is None or target is None) and max(slot or 0, time.monotonic()) >= deadline:
            break
        payload = (first_seq + seq).to_bytes(8, "big") + bytes(56)
        packet = frame(0x32, topic + MID + payload)
        if slot is not None:
            time.sleep(max(0, slot - time.monotonic()))
        sent = time.monotonic()
        pub.sendall(packet)
        header, body = read_frame(sub)
        received = time.monotonic()
        assert header == 0x32 and body.startswith(topic) and body[len(topic)+2:] == payload
        sub.sendall(frame(0x40, body[len(topic):len(topic)+2]))
        assert read_frame(pub) == (0x40, MID)
        observations.append((received, (received - sent) * 1000))
        if slot is None:
            time.sleep(max(0, min(sent + interval, deadline) - time.monotonic()))
        else:
            max_late = max(max_late, sent - slot)
            slot += interval
            if target is None or len(observations) < target:
                skipped = max(0, math.ceil((time.monotonic() - slot) / interval))
                missed += skipped
                slot += skipped * interval
    exchange(sub, 0xc0, b"", 0xd0)
    assert observations, "client pair did not deliver any messages"
    return observations, missed, max_late


def collect_storage_timings(stream, timings):
    for line in stream:
        if line.startswith("storage_timing "):
            _, operation, ns, *batch = line.split()
            if operation == "sql_puback_batch":
                size = int(batch[0])
                timings["sql_puback_amortized"].extend([int(ns) / (1e6 * size)] * size)
            timings[operation].append(int(ns) / 1e6)
        else:
            print(line, file=sys.stderr, end="")


def check(directory, binary, seconds, rate, pairs, arrival, trace_storage):
    config = directory / "broker.toml"
    db = directory / "load.sqlite"
    config.write_text(f'storage_db = {json.dumps(str(db), ensure_ascii=False)}\n')
    env = {**os.environ, "VIAMQ_CONFIG": str(config)}
    env.pop("VIAMQ_AUTH_FILE", None)
    env["VIAMQ_TRACE_STORAGE"] = "1" if trace_storage else "0"
    timings = defaultdict(list)

    with subprocess.Popen([binary, "127.0.0.1:0"], env=env, stderr=subprocess.PIPE,
                          text=True) as broker:
        reader = None
        try:
            startup = broker.stderr.readline()
            assert startup.startswith("ViaMQ listening on "), startup
            reader = threading.Thread(target=collect_storage_timings, args=(broker.stderr, timings))
            reader.start()
            address = ("127.0.0.1", int(startup.rsplit(":", 1)[1]))
            with ExitStack() as sockets, ThreadPoolExecutor(max_workers=pairs) as pool:
                clients = []
                for index in range(pairs):
                    sub = sockets.enter_context(connect(address, f"load-sink-{index}".encode(), False))
                    pub = sockets.enter_context(client(address))
                    topic = field(f"load/q1/{index}".encode())
                    sub.sendall(frame(0x82, MID + topic + bytes([1])))
                    assert read_frame(sub) == (0x90, MID + bytes([1]))
                    clients.append((sub, pub, topic))
                before = proc_field(broker.pid, "io", "write_bytes")
                start = time.monotonic() + (0.1 if arrival else 0)
                target = seconds * rate // pairs
                jobs = []
                for index, peers in enumerate(clients):
                    slot = None
                    if arrival:
                        slot = start + (index / rate if arrival == "staggered" else 0)
                    jobs.append(pool.submit(deliver, *peers, start + seconds, pairs / rate, slot, target))
                samples, missed, late = zip(*(job.result() for job in jobs))
                if arrival:
                    assert all(len(sample) == target for sample in samples)
                    time.sleep(max(0, start + seconds - time.monotonic()))
                duration = time.monotonic() - start
                written = proc_field(broker.pid, "io", "write_bytes") - before
                peak = proc_field(broker.pid, "status", "VmHWM")
        finally:
            broker.terminate()
            broker.wait()
            if reader is not None:
                reader.join()

    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT count(*) FROM pending").fetchone() == (0,)
    if seconds >= 60:
        minutes = defaultdict(list)
        for pair in samples:
            for received, ms in pair:
                minutes[int((received - start) // 60)].append(ms)
        for index in range(math.ceil(duration / 60)):
            window = min(60, duration - index * 60)
            values = sorted(minutes[index])
            p99 = values[math.ceil(len(values) * .99) - 1] if values else math.nan
            print(f"minute={index+1} seconds={window:.3f} messages={len(values)} "
                  f"rate={len(values)/window:.2f}/s p99_ms={p99:.3f}")
    delivery_ms = sorted(ms for pair in samples for _, ms in pair)
    count = len(delivery_ms)
    if trace_storage:
        assert not timings["wait_mark_sent"] and not timings["sql_mark_sent"], "extra online write"
        for operation in ("wait_publish", "sql_route",
                          "wait_puback", "sql_puback_amortized"):
            values = sorted(timings[operation])
            assert len(values) == count, (operation, len(values), count)
            print(f"{operation} samples={count} p50_ms={values[math.ceil(count*.5)-1]:.3f} "
                  f"p99_ms={values[math.ceil(count*.99)-1]:.3f}")
    if arrival:
        print(f"arrival={arrival} skipped_slots={sum(missed)} max_send_late_ms={max(late)*1000:.3f}")
    print(f"pairs={pairs} min_pair_messages={min(map(len, samples))} seconds={duration:.2f} "
          f"messages={count} rate={count / duration:.2f}/s "
          f"p50_ms={delivery_ms[math.ceil(count * 0.50)-1]:.3f} "
          f"p99_ms={delivery_ms[math.ceil(count * 0.99)-1]:.3f} "
          f"peak_rss_kib={peak} write_bytes={written} write_bytes_per_message={written / count:.0f} pending=0")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/release/viamq"))
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--rate", type=int, default=20, help="aggregate publish rate limit, divided equally across pairs")
    parser.add_argument("--pairs", type=int, default=1, help="concurrent independent publisher/subscriber pairs")
    parser.add_argument("--arrival", choices=["aligned", "staggered"],
                        help="use fixed-count, phase-aligned or evenly staggered send slots")
    parser.add_argument("--trace-storage", action="store_true", help="measure worker wait and SQLite writes")
    args = parser.parse_args()
    if min(args.seconds, args.rate) < 1:
        parser.error("--seconds and --rate must be positive")
    if not 1 <= args.pairs <= 32:
        parser.error("--pairs must be 1..32 (two online clients per pair)")
    if args.arrival and args.seconds * args.rate % args.pairs:
        parser.error("fixed-count runs require --seconds times --rate divisible by --pairs")
    binary = args.binary.resolve()
    digest = hashlib.sha256()
    with binary.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    # tempfile's default search silently falls back when TMPDIR is unusable.
    with tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR") or None) as directory:
        root = Path(directory).resolve()
        device = root.stat().st_dev
        print(f"storage_dir={root} device={os.major(device)}:{os.minor(device)} "
              f"binary={binary} sha256={digest.hexdigest()}", flush=True)
        check(root, binary, args.seconds, args.rate, args.pairs, args.arrival,
              args.trace_storage)
