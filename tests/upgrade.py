"""Exercise two Linux binaries and a cold backup with an isolated on-disk session."""
import argparse
import os
import shutil
import sqlite3
import subprocess
import tempfile
from contextlib import closing, contextmanager
from pathlib import Path

from qos2 import connect, exchange, frame, read_frame
from retained_db import MID, TOPIC, publish, snapshot


@contextmanager
def instance(binary, config):
    env = {**os.environ, "VIAMQ_CONFIG": str(config)}
    env.pop("VIAMQ_AUTH_FILE", None)
    with subprocess.Popen([binary, "127.0.0.1:0"], env=env, stderr=subprocess.PIPE,
                          text=True) as proc:
        try:
            line = proc.stderr.readline()
            assert line.startswith("ViaMQ listening on "), line
            yield ("127.0.0.1", int(line.rsplit(":", 1)[1]))
        finally:
            proc.terminate()


def check(old, new, root, upgrade_to_wal=False, configured_wal=False):
    state = root / "state"
    state.mkdir()
    config = root / "broker.toml"
    config.write_text(f'storage_db = "{state / "broker.sqlite"}"\n')
    with instance(old, config) as address:
        with connect(address, b"sink", False) as sub:
            sub.sendall(frame(0x82, MID + TOPIC + bytes([1])))
            assert read_frame(sub) == (0x90, MID + bytes([1]))
            sub.sendall(frame(0xe0, b""))
            assert sub.recv(1) == b""
        publish(address, b"before")

    backup = root / "backup"
    shutil.copytree(state, backup)
    db = state / "broker.sqlite"
    with closing(sqlite3.connect(db)) as conn:
        original_mode, = conn.execute("PRAGMA journal_mode").fetchone()
        assert original_mode != "wal", "migration needs a rollback-journal database"
        if upgrade_to_wal:
            assert conn.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
    candidate = root / "candidate.toml"
    candidate.write_text(config.read_text() + ('storage_journal_mode="wal"\n' if configured_wal else ""))
    for upgrading, binary in [(True, new), (False, old)]:
        with instance(binary, candidate if upgrading else config) as address:
            snapshot(address, b"before")
            with connect(address, b"sink", True) as sub:
                header, body = read_frame(sub)
                assert header == 0x32 and body == TOPIC + MID + b"before"
                sub.sendall(frame(0x40, MID))
                exchange(sub, 0xc0, b"", 0xd0)
            publish(address, b"after")
            snapshot(address, b"after")
        if upgrading and configured_wal:
            with instance(binary, config) as address:
                snapshot(address, b"after")
        with closing(sqlite3.connect(db)) as conn:
            expected = "wal" if upgrading and (upgrade_to_wal or configured_wal) else original_mode
            assert conn.execute("PRAGMA journal_mode").fetchone() == (expected,)
            assert conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        if upgrading:
            state.rename(root / "post-upgrade")
            backup.rename(state)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("old", type=Path)
    parser.add_argument("new", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--configured-wal", action="store_true", help="enable WAL via candidate configuration")
    mode.add_argument("--upgrade-to-wal", action="store_true",
                        help="switch the stopped database to WAL after taking the cold backup")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        check(args.old.resolve(), args.new.resolve(), Path(directory), args.upgrade_to_wal, args.configured_wal)
    print("PASS: upgrade and cold rollback restore retained value and offline QoS 1 session")
