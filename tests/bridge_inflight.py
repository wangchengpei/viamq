"""Bounded durable uplink: partial ACK, connection loss and persistent-session replay."""
import select
import socket
import tempfile
from contextlib import contextmanager
from pathlib import Path

from bridge import instance, publish
from bridge_downlink import stop
from broker_stats import expect_stats
from qos2 import connect, field, frame, read_frame


@contextmanager
def upstream(listener, resumed):
    sock, _ = listener.accept()
    with sock:
        sock.settimeout(5)
        kind, body = read_frame(sock)
        assert kind == 0x10 and body[7] == 0
        sock.sendall(frame(0x20, bytes([resumed, 0])))
        assert read_frame(sock) == (0x82, b"\x00\x01" + field(b"down") + b"\x01")
        sock.sendall(frame(0x90, b"\x00\x01\x01"))
        yield sock


def receive(sock, seq, dup=False):
    header, body = read_frame(sock)
    assert header == (0x3a if dup else 0x32)
    assert body[:4] == field(b"up") and body[6:] == bytes([seq])
    return body[4:6]


def check(root, listener):
    cfg = root / "edge.toml"
    cfg.write_text(f'listen="127.0.0.1:0"\nstorage_db="{root / "edge.db"}"\nstats_interval_secs=1\n'
                   f'[bridge]\nremote_address="127.0.0.1:{listener.getsockname()[1]}"\nclient_id="edge"\n'
                   'local_to_remote_queue_max_messages=8\nuplink_max_inflight=4\ndownlink_qos=1\n'
                   'local_to_remote=[{local_topic="up",remote_topic="up"}]\n'
                   'remote_to_local=[{local_topic="down",remote_topic="down"}]')
    with instance(cfg) as (edge, port):
        with connect(("127.0.0.1", port), b"source", False) as sender:
            for seq in range(6):
                publish(sender, b"up", bytes([seq]))
        with upstream(listener, False) as cloud:
            ids = [receive(cloud, seq) for seq in range(4)]
            assert not select.select([cloud], [], [], .2)[0]
            cloud.sendall(frame(0x40, ids[0]))
            ids.append(receive(cloud, 4))
            assert len(set(ids)) == 5
        with upstream(listener, True) as cloud:
            assert [receive(cloud, seq, True) for seq in range(1, 5)] == ids[1:]
            cloud.sendall(frame(0x40, ids[2]))
            assert cloud.recv(1) == b"", "out-of-order PUBACK advanced the queue"
        with upstream(listener, True) as cloud:
            assert [receive(cloud, seq, True) for seq in range(1, 5)] == ids[1:]
            stop(edge)
    with instance(cfg) as (edge, _), upstream(listener, True) as cloud:
        assert [receive(cloud, seq, True) for seq in range(1, 5)] == ids[1:]
        cloud.sendall(b"".join(frame(0x40, mid) for mid in ids[1:]))
        cloud.sendall(frame(0x40, receive(cloud, 5)))
        expect_stats(edge, bridge_uplink_pending=0, bridge_uplink_acknowledged=5)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp, socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(15)
        check(Path(tmp), listener)
    print("PASS: bounded window, partial acknowledgement and FIFO DUP replay after link and process loss")
