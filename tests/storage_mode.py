"""Check the WAL opt-in, startup failures and the effective journal mode."""
from contextlib import closing
from pathlib import Path
import sqlite3
import subprocess
import tempfile

from bridge import instance
from broker_stats import expect_stats


def check(root):
    config = root / "broker.toml"
    db = root / "state.db"
    base = f'storage_db="{db}"\n'
    wal = 'storage_journal_mode="wal"\n'

    def rejected(settings, reason):
        config.write_text('listen="127.0.0.1:0"\n' + settings)
        result = subprocess.run(["target/debug/viamq", "--config", config],
                                text=True, capture_output=True, timeout=5)
        assert result.returncode and reason in result.stderr, result.stderr
        assert "ViaMQ listening" not in result.stderr

    rejected(wal, "requires storage_db")
    rejected(f'retained_db="{db}"\n' + wal, "requires storage_db")
    rejected(base + 'storage_journal_mode="off"\n', "unknown variant")
    assert not db.exists()
    with closing(sqlite3.connect(db)) as conn:
        conn.execute("CREATE TABLE original(value)")
        conn.execute("BEGIN IMMEDIATE")
        rejected(base + wal, "enable SQLite WAL")
        conn.rollback()
        assert conn.execute("PRAGMA journal_mode").fetchone() == ("delete",)

    for settings, mode in [("", "delete"), (wal, "wal"), (wal, "wal"), ("", "wal")]:
        config.write_text('listen="127.0.0.1:0"\nstats_interval_secs=1\n' + base + settings)
        with instance(config) as (proc, _):
            expect_stats(proc, storage_journal_mode=mode)
    with closing(sqlite3.connect(db)) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert conn.execute("SELECT * FROM original").fetchall() == []


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(tmp))
    print("PASS: WAL configuration, lock failure, restart and effective mode")
