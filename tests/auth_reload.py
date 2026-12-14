"""Exercise live credential rotation and atomic ACL pruning on a persistent session."""
from contextlib import contextmanager
from pathlib import Path
import secrets
import signal
import socket
import sqlite3
import tempfile

from bridge import instance, MID, publish
from qos2 import field, frame, read_frame


@contextmanager
def login(port, name, token, ack, client_id=None):
    with socket.create_connection(("127.0.0.1", port), timeout=4) as sock:
        sock.sendall(frame(0x10, field(b"MQTT") + bytes([4, 0xc0, 0, 0]) + field((client_id or name).encode())
                           + field(name.encode()) + field(token.encode())))
        assert read_frame(sock) == (0x20, ack)
        yield sock


def subscribe(sock, topic, grant=1):
    sock.sendall(frame(0x82, MID + field(topic) + bytes([1])))
    assert read_frame(sock) == (0x90, MID + bytes([grant]))


def reload(proc, success):
    proc.send_signal(signal.SIGHUP)
    line = next(line for line in proc.stderr if line.startswith("authentication "))
    assert line.startswith("authentication policy reloaded" if success else "authentication reload failed"), line


def check(directory):
    config, db = directory / "broker.toml", directory / "state.db"
    broker_settings = f'listen="127.0.0.1:0"\nstorage_db="{db}"\n[auth]\nenabled=true\n'
    writer, reader, replacement = (secrets.token_hex(32) for _ in range(3))
    def account(name, token, rules):
        return f'[[auth.accounts]]\nusername="{name}"\npassword="{token}"\n{rules}\n'
    base = account("writer", writer, 'publish=["jobs/#"]')
    config.write_text(broker_settings + base + account("reader", reader, 'subscribe=["jobs/#"]'))
    with instance(config):
        pass
    with sqlite3.connect(db) as sql:
        sql.execute("""CREATE TRIGGER fail_reload BEFORE DELETE ON pending
                       WHEN NOT EXISTS (SELECT 1 FROM sessions WHERE id='allow-reload')
                       BEGIN SELECT RAISE(ABORT,'test'); END""")
    with instance(config) as (proc, port), login(port, "writer", writer, bytes(2)) as pub:
        with login(port, "reader", reader, bytes(2)) as sub:
            subscribe(sub, b"jobs/#")
            subscribe(sub, b"jobs/keep")
            config.write_text(broker_settings.replace("enabled=true", "enabled=false") + base)
            reload(proc, False)
            config.write_text(broker_settings + "broken = [")
            reload(proc, False)
            publish(pub, b"jobs/private", b"unacked")
            assert read_frame(sub)[1].endswith(b"unacked")
            config.write_text(broker_settings + base + account("reader", replacement, 'subscribe=["jobs/keep"]'))
            reload(proc, False)
            pub.sendall(frame(0xc0, b""))
            assert read_frame(pub) == (0xd0, b"")
            subscribe(sub, b"jobs/#")
            with login(port, "writer", writer, bytes(2), "allow-reload"):
                pass
            reload(proc, True)
            assert sub.recv(1) == b""
        with login(port, "reader", reader, b"\0\x05"):
            pass
        with login(port, "reader", replacement, b"\x01\0") as sub:
            subscribe(sub, b"jobs/#", 128)
            publish(pub, b"jobs/private", b"forbidden")
            publish(pub, b"jobs/keep", b"allowed")
            header, body = read_frame(sub)
            assert header == 0x32 and body.startswith(field(b"jobs/keep")) and body.endswith(b"allowed")
            config.write_text(broker_settings + base)
            reload(proc, True)
            assert sub.recv(1) == b""
        body = field(b"jobs/private") + MID + b"in flight"
        pub.sendall(frame(0x34, body))
        assert read_frame(pub) == (0x50, MID)
        config.write_text(broker_settings + account("writer", writer, 'publish=["jobs/keep"]'))
        reload(proc, True)
        assert pub.recv(1) == b""
        with login(port, "writer", writer, b"\x01\0") as resumed:
            resumed.sendall(frame(0x3c, body))
            assert read_frame(resumed) == (0x50, MID)
            resumed.sendall(frame(0x62, MID))
            assert read_frame(resumed) == (0x70, MID)
            resumed.sendall(frame(0x34, body))
            assert resumed.recv(1) == b""
    with sqlite3.connect(db) as sql:
        assert not sql.execute("SELECT id FROM sessions WHERE id='reader'").fetchall()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(tmp))
    print("PASS: live ACL reload, invalid-file and SQLite rollback, token rotation and account removal")
