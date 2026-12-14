"""Exercise the durable uplink across power loss, queue saturation and a lost PUBACK."""
import argparse
import select
import signal
import socket
import sqlite3
import subprocess
import tempfile
import time
from contextlib import closing, contextmanager
from pathlib import Path

from bridge import instance, publish, MID
from mqtt5_sessions import session
from broker_stats import expect_stats
from qos2 import connect, field, frame, read_frame


@contextmanager
def upstream(listener, flags=0, code=0):
    sock, _ = listener.accept()
    with sock:
        sock.settimeout(5)
        kind, body = read_frame(sock)
        assert kind == 0x10 and body[7] == 2 and body.endswith(field(b"edge"))
        sock.sendall(frame(0x20, bytes([flags, code])))
        yield sock


def delivery(sock, payload, local_topic=b"telemetry"):
    kind, body = read_frame(sock)
    topic = field(b"vehicles/001/" + local_topic)
    assert kind == 0x32 and body.startswith(topic) and body[len(topic)+2:] == payload
    identifier = body[len(topic):len(topic)+2]
    assert identifier != bytes(2)
    return identifier


def check(tmp, listener, journal):
    db = tmp / "state.sqlite"
    config = tmp / "edge.toml"
    config.write_text(f'listen="127.0.0.1:0"\nstorage_db="{db}"\n{journal}stats_interval_secs=1\nexperimental_mqtt5=true\n[bridge]\n'
                      f'remote_address="127.0.0.1:{listener.getsockname()[1]}"\n'
                      'client_id="edge"\nlocal_to_remote=[{local_topic="telemetry/#", remote_topic="vehicles/001/telemetry/#"}, {local_topic="ota/#", remote_topic="vehicles/001/ota/#"}]\nremote_to_local=[]\n'
                      'local_to_remote_queue_max_messages=4\nuplink_queue_bytes=24\nuplink_queue_identity="fleet-a"\nuplink_queue_ttl_secs=3600\nuplink_queue_ttl_topics=["telemetry/#"]\n')
    # The port is reserved but no upstream accepts connections yet.
    with instance(config) as (edge, port):
        with connect(("127.0.0.1", port), b"source", False) as pub:
            publish(pub, b"telemetry", b"one")
            second = field(b"ota/reply") + MID + b"two"
            for header in (0x34, 0x3c):
                pub.sendall(frame(header, second))
                assert read_frame(pub) == (0x50, MID)
            pub.sendall(frame(0x62, MID))
            assert read_frame(pub) == (0x70, MID)
            pub.sendall(frame(0x33, field(b"telemetry") + MID + b"overflow"))
            assert pub.recv(1) == b""
        with session(("127.0.0.1", port), True, 0, False, name=b"unrelated") as pub:
            pub.sendall(frame(0x33, field(b"telemetry") + MID + b"\0overflow"))
            assert read_frame(pub) == (0x40, MID + b"\x97")
            pub.sendall(frame(0x32, field(b"local") + MID + b"\0ok"))
            assert read_frame(pub) == (0x40, MID)
        expect_stats(edge, storage_journal_mode="wal" if journal else "delete", bridge_ready=0, bridge_uplink_pending=2,
                     bridge_uplink_limit=4, bridge_uplink_pending_bytes=24, bridge_uplink_limit_bytes=24, bridge_uplink_full_rejections=2)
        edge.kill()
        edge.wait(timeout=5)
    with closing(sqlite3.connect(db)) as disk, disk:
        assert disk.execute("SELECT count(*) FROM retained").fetchone() == (0,)
        assert disk.execute("SELECT count(*) FROM bridge_outbox").fetchone() == (2,)
        timestamps = disk.execute("SELECT enqueued_at FROM bridge_outbox ORDER BY id").fetchall()
        assert all(0 < stamp <= time.time() for stamp, in timestamps)
        assert disk.execute("SELECT expires_at-enqueued_at FROM bridge_outbox ORDER BY id").fetchall() == [(3600,), (None,)]
        # Simulate a head that has already spent an hour waiting while the broker was offline.
        oldest = int(time.time()) - 3600
        disk.execute("UPDATE bridge_outbox SET enqueued_at=? WHERE id=(SELECT min(id) FROM bridge_outbox)", (oldest,))
        # Model a third record admitted under an earlier, larger quota and expired during shutdown.
        disk.execute("""INSERT INTO bridge_outbox(destination,topic,payload,enqueued_at,expires_at)
                        SELECT destination,topic,X'00',?,unixepoch()-1 FROM bridge_outbox ORDER BY id LIMIT 1""", (oldest,))
    config.write_text(config.read_text().replace("local_to_remote_queue_max_messages=4", "local_to_remote_queue_max_messages=2"))
    wrong = tmp / "wrong.toml"
    for old, new in [('client_id="edge"', 'client_id="other"'), ('vehicles/001/', 'vehicles/002/'), ('uplink_queue_bytes=24', 'uplink_queue_bytes=23'),
                     ('uplink_queue_identity="fleet-a"', 'uplink_queue_identity="fleet-b"'),
                     ('uplink_queue_identity="fleet-a"', '')]:
        wrong.write_text(config.read_text().replace(old, new))
        result = subprocess.run(["target/debug/viamq", "--config", wrong], capture_output=True, timeout=3)
        assert result.returncode and b"pending bridge messages conflict" in result.stderr
        with closing(sqlite3.connect(db)) as disk, disk:
            assert disk.execute("SELECT count(*) FROM bridge_outbox").fetchone() == (3,)

    listener.listen()
    with instance(config) as (edge, _):
        expect_stats(edge, bridge_ready=0, bridge_uplink_pending=2, bridge_uplink_pending_bytes=24,
                     bridge_uplink_expired=1, bridge_uplink_acknowledged=0)
        with upstream(listener, flags=2) as cloud:
            assert cloud.recv(1) == b"", "outbox sent after malformed CONNACK"
        with upstream(listener) as cloud:
            delivery(cloud, b"one")
            snapshot = expect_stats(edge, bridge_ready=1, bridge_uplink_pending=2,
                                    bridge_uplink_pending_bytes=24, bridge_uplink_expired=1,
                                    bridge_uplink_full_rejections=0, bridge_uplink_acknowledged=0)
            assert 3600 <= int(snapshot["bridge_uplink_oldest_age_secs"]) <= int(time.time()) - oldest
            # Upstream processed the event; kill the edge before PUBACK reaches it.
            edge.kill()
            edge.wait(timeout=5)
    with closing(sqlite3.connect(db)) as disk, disk:
        # Dispatch clears the first deadline durably, even across a process kill.
        deadlines = disk.execute("SELECT expires_at FROM bridge_outbox ORDER BY id").fetchall()
        assert deadlines == [(None,), (None,)]
        disk.execute("""CREATE TRIGGER fail_ack AFTER DELETE ON bridge_outbox
                        WHEN OLD.payload = CAST('two' AS BLOB)
                        BEGIN SELECT RAISE(ABORT, 'injected dequeue failure'); END""")
    with instance(config) as (edge, port):
        with upstream(listener) as cloud:
            mid = delivery(cloud, b"one")
            cloud.sendall(frame(0x40, mid))
            delivery(cloud, b"two", b"ota/reply")
            cloud.sendall(frame(0x40, bytes(2)))  # must not clear the pending item
        expect_stats(edge, bridge_ready=0, bridge_uplink_pending=1, bridge_uplink_pending_bytes=12,
                     bridge_uplink_acknowledged=1)
        # A valid PUBACK can arrive while local storage cannot commit the dequeue.
        with upstream(listener) as cloud:
            mid = delivery(cloud, b"two", b"ota/reply")
            cloud.sendall(frame(0x40, mid))
            assert cloud.recv(1) == b"", "bridge kept using the link after failed dequeue"
        expect_stats(edge, bridge_uplink_pending=1, bridge_uplink_pending_bytes=12,
                     bridge_uplink_acknowledged=1)
    with closing(sqlite3.connect(db)) as disk, disk:
        disk.execute("DROP TRIGGER fail_ack")
    with instance(config) as (edge, port):
        with upstream(listener) as cloud:
            mid = delivery(cloud, b"two", b"ota/reply")
            with connect(("127.0.0.1", port), b"again", False) as pub:
                publish(pub, b"telemetry", b"new")
                expect_stats(edge, bridge_ready=1, bridge_uplink_pending=2, bridge_uplink_pending_bytes=24)
                assert not select.select([cloud], [], [], 0)[0], "new publish before backlog PUBACK"
                cloud.sendall(frame(0x40, mid))
                mid = delivery(cloud, b"new")
                # The next successful handshake is a barrier after this PUBACK.
                cloud.sendall(frame(0x40, mid))
        with upstream(listener):
            expect_stats(edge, bridge_ready=1, bridge_uplink_pending=0, bridge_uplink_pending_bytes=0,
                         bridge_uplink_oldest_age_secs=0, bridge_uplink_acknowledged=2)
    with closing(sqlite3.connect(db)) as disk, disk:
        assert disk.execute("SELECT count(*) FROM bridge_outbox").fetchone() == (0,)


def check_idle_expiry(tmp, listener, journal):
    db = tmp / "idle.sqlite"
    config = tmp / "idle.toml"
    config.write_text(f'listen="127.0.0.1:0"\nstorage_db="{db}"\n{journal}[bridge]\n'
                      f'remote_address="127.0.0.1:{listener.getsockname()[1]}"\n'
                      'client_id="idle"\nlocal_to_remote=[{local_topic="#", remote_topic="#"}]\nremote_to_local=[]\n'
                      'local_to_remote_queue_max_messages=3\nuplink_queue_ttl_secs=2\nuplink_queue_ttl_topics=["telemetry"]\n')
    with instance(config) as (_, port):
        with connect(("127.0.0.1", port), b"source", False) as pub:
            publish(pub, b"ota/reply", b"keep")
            publish(pub, b"telemetry", b"expire")
        time.sleep(2.5)
    with closing(sqlite3.connect(db)) as disk, disk:
        assert disk.execute("SELECT topic FROM bridge_outbox").fetchall() == [("ota/reply",)]
        disk.execute("""INSERT INTO bridge_outbox(destination,topic,payload,enqueued_at,expires_at)
                        SELECT destination,'telemetry',X'01',unixepoch(),unixepoch()+3 FROM bridge_outbox""")
    with instance(config):
        time.sleep(3.5)
    with closing(sqlite3.connect(db)) as disk, disk:
        assert disk.execute("SELECT topic FROM bridge_outbox").fetchall() == [("ota/reply",)]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wal", action="store_true")
    journal = 'storage_journal_mode="wal"\n' if parser.parse_args().wal else ""
    signal.alarm(55)
    with tempfile.TemporaryDirectory() as directory, socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.settimeout(10)
        check_idle_expiry(Path(directory), listener, journal)
        check(Path(directory), listener, journal)
    print("PASS: idle expiry, durable offline FIFO, quota rollback, destination binding and PUBACK recovery")
