"""Measure one QoS 1 publish through all overlapping groups with online SQLite-backed sessions."""
import argparse
from collections import defaultdict
from contextlib import ExitStack
import json
import math
import os
from pathlib import Path
import sqlite3
import tempfile
import time
import threading

from bridge import MID, instance
from mqtt5_sessions import session
from qos2 import field, frame, read_frame
from retained_db import client
from sustained_load import collect_storage_timings


def check(root, binary, groups, samples, trace_storage):
    topic = field(b"jobs")
    db = root / "load.sqlite"
    config = root / "broker.toml"
    config.write_text(f'listen="127.0.0.1:0"\nexperimental_mqtt5=true\n'
                      f'storage_db={json.dumps(str(db), ensure_ascii=False)}\n'
                      f'max_online={groups + 1}\nmax_session_pending_messages=1\n')
    times = {"publish_ack": [], "last_delivery": [], "all_ack_barriers": []}
    timings = defaultdict(list)
    with instance(config, binary=binary, trace_storage=trace_storage) as (proc, port), ExitStack() as sockets:
        if trace_storage:
            reader = threading.Thread(target=collect_storage_timings, args=(proc.stderr, timings))
            reader.start()
            # ExitStack closes sockets, then terminates the writer before joining its reader.
            sockets.callback(reader.join)
            sockets.callback(proc.terminate)
        address = ("127.0.0.1", port)
        pub = sockets.enter_context(client(address))
        members = []
        for index in range(groups):
            peer = sockets.enter_context(session(address, True, 60, False, f"member-{index}".encode()))
            memberships = {(index + offset) % groups + 1 for offset in range(4)}
            for group in sorted(memberships):
                props = bytes([2, 0x0b, group])
                path = field(f"$share/g{group}/jobs".encode())
                peer.sendall(frame(0x82, MID + props + path + b"\x01"))
                assert read_frame(peer) == (0x90, MID + b"\0\x01")
            members.append((peer, memberships))

        for seq in range(samples + 10):
            payload = seq.to_bytes(8, "big") + bytes(56)
            packet = frame(0x32, topic + MID + payload)
            start = time.perf_counter_ns()
            pub.sendall(packet)
            assert read_frame(pub) == (0x40, MID)
            pub_ack = time.perf_counter_ns()
            seen = set()
            end = len(topic)
            for peer, memberships in members:
                header, body = read_frame(peer)
                assert header == 0x32 and body.startswith(topic)
                mid = body[end:end+2]
                assert mid != b"\0\0" and body[end+2:end+4] == b"\x02\x0b"
                group = body[end+4]
                assert group in memberships and group not in seen and body[end+5:] == payload
                seen.add(group)
                delivery = time.perf_counter_ns()
                peer.sendall(frame(0x40, mid) + frame(0xc0, b""))
            for peer, _ in members:
                assert read_frame(peer) == (0xd0, b"")
            finished = time.perf_counter_ns()
            assert len(seen) == groups
            if seq >= 10:
                times["publish_ack"].append((pub_ack - start) / 1e6)
                times["last_delivery"].append((delivery - start) / 1e6)
                times["all_ack_barriers"].append((finished - start) / 1e6)

    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT count(*) FROM subscriptions").fetchone() == (4 * groups,)
        assert conn.execute("SELECT count(*) FROM pending").fetchone() == (0,)
    print(f"groups={groups} samples={samples} verified_deliveries={groups * (samples + 10)} pending=0")
    if trace_storage:
        for name in ("wait_puback", "sql_puback_amortized"):
            values = timings[name]
            assert len(values) == (samples + 10) * groups, (name, len(values))
            times[name] = values[10 * groups:]
        sql = times["sql_puback_amortized"]
        times["round_sql_puback_sum"] = [sum(sql[i:i+groups]) for i in range(0, len(sql), groups)]
    for name, values in times.items():
        values.sort()
        print(f"{name} p50_ms={values[math.ceil(len(values)*.5)-1]:.3f} "
              f"p99_ms={values[math.ceil(len(values)*.99)-1]:.3f}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/release/viamq"))
    parser.add_argument("--groups", type=int, default=16)
    parser.add_argument("--samples", type=int, default=100)
    parser.add_argument("--trace-storage", action="store_true", help="measure worker wait and SQLite time per subscriber PUBACK")
    args = parser.parse_args()
    if not 4 <= args.groups <= 127 or args.samples < 1:
        parser.error("use 4..127 groups (single-byte subscription IDs) and at least one sample")
    with tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR") or None) as directory:
        check(Path(directory).resolve(), args.binary.resolve(), args.groups, args.samples, args.trace_storage)
