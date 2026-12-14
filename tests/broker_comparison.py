"""Run the same black-box client suites against one isolated, selected broker."""
import argparse
import socket
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

from bridge import instance
from bridge_mosquitto import upstream
from bridge_nanomq import nanomq


@contextmanager
def broker(target, root, binary, *, pressure=False, persist=False, port=0):
    if target == "viamq":
        config = root / "via.toml"
        settings = f'listen="127.0.0.1:{port}"\nexperimental_mqtt5=true\n'
        if pressure:
            settings += "max_session_pending_messages=1\n"
        if persist:
            settings += f'storage_db="{root / "sessions.db"}"\n'
        config.write_text(settings)
        with instance(config, binary=binary) as (_, port):
            yield port
        return
    if port == 0:
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
    address = ("127.0.0.1", port)
    if target == "mosquitto":
        config = root / "mosquitto.conf"
        settings = f"listener {address[1]} 127.0.0.1\nallow_anonymous true\n"
        if pressure:
            settings += "max_queued_messages 1\nmax_inflight_messages 1\n"
        if persist:
            settings += f"persistence true\npersistence_location {root}/\nautosave_interval 0\n"
        config.write_text(settings)
        service = upstream(binary, config)
    else:
        settings = ""
        state = None
        if persist:
            state = root / "nano-state"
            state.mkdir(exist_ok=True)
            settings += ('sqlite {\n mounted_file_path = "/tmp/state/"\n disk_cache_size = 1024\n'
                         ' flush_mem_threshold = 1\n}\n')
        service = nanomq(address, root, settings, state)
    with service:
        yield address[1]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", choices=["viamq", "mosquitto", "nanomq"])
    parser.add_argument("--binary", help="ViaMQ or Mosquitto executable; NanoMQ uses nanomq on PATH")
    parser.add_argument("--focused", action="store_true", help="run independent policy and restart comparisons")
    args = parser.parse_args()
    if args.target == "nanomq" and args.binary:
        parser.error("NanoMQ uses PATH inside the isolated mount namespace")
    binary = args.binary or ("target/release/viamq" if args.target == "viamq" else "mosquitto")
    if args.focused:
        from comparison_cases import run
        sys.exit(run(args.target, binary, broker))
    failures = []
    for suite in ("qos0", "m1", "qos1", "qos2", "retain_will", "mixed_versions"):
        with tempfile.TemporaryDirectory() as tmp, broker(args.target, Path(tmp), binary) as port:
            try:
                subprocess.run([sys.executable, Path(__file__).with_name(suite + ".py"), "--port", str(port)],
                               check=True, timeout=45)
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
                failures.append(suite)
                print(f"{args.target} {suite}: {error}", flush=True)
            else:
                print(f"{args.target} {suite}: PASS", flush=True)
    sys.exit(bool(failures))
