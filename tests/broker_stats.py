"""Read periodic snapshots from an isolated Linux broker."""
import signal


def expect_stats(proc, **expected):
    def timed_out(signum, frame):
        raise TimeoutError(f"expected {expected}, last snapshot {values}")

    values = {}
    previous = signal.signal(signal.SIGALRM, timed_out)
    signal.alarm(8)
    try:
        for line in proc.stderr:
            if line.startswith("stats "):
                values = dict(pair.split("=") for pair in line.split()[1:])
                if all(values.get(key) == str(value) for key, value in expected.items()):
                    return values
        raise AssertionError("broker exited before the expected snapshot")
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, previous)
