"""Exercise a broad retained subscription followed by overlapping exact filters."""
import os
import statistics
import time

from qos2 import field, frame, read_frame
from retained_db import MID, broker, client


def check():
    topics = [field(f"state/{i}".encode()) for i in range(1024)]
    filters = [field(b"#"), *topics[:100]]
    body = MID + b"".join(path + b"\0" for path in filters)
    assert 128 <= len(body) < 16384
    subscribe = bytes([0x82, 128 | (len(body) % 128), len(body) // 128]) + body
    samples = []
    env = os.environ.copy()
    env.pop("VIAMQ_CONFIG", None)
    with broker(env) as (_, address), client(address) as pub:
        pub.sendall(b"".join(frame(0x31, t + b"x") for t in topics) + frame(0xc0, b""))
        assert read_frame(pub) == (0xd0, b"")
        for _ in range(10):
            with client(address) as sub:
                sub.sendall(subscribe)
                start = time.perf_counter()
                pub.sendall(frame(0x32, field(b"probe") + MID + b"x"))
                assert read_frame(pub) == (0x40, MID)
                samples.append(1000 * (time.perf_counter() - start))
                assert read_frame(sub) == (0x90, MID + bytes(len(filters)))
                expected = {t + b"x" for t in topics}
                for _ in topics:
                    header, delivery = read_frame(sub)
                    assert header == 0x31
                    expected.remove(delivery)
                assert not expected
    print(f"PASS: 1024 snapshots, 101 filters, concurrent PUBACK median {statistics.median(samples):.2f} ms")


if __name__ == "__main__":
    check()
