"""Count established TCP connections to selected upstream IPs in this Linux network namespace."""
import argparse
import ipaddress
import json
import os
import struct
import time
from datetime import datetime, timezone
from pathlib import Path


def normalize(address):
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        return address.ipv4_mapped
    return address


def count_connections(addresses, port, pid=None):
    endpoints = {normalize(address) for address in addresses}
    proc = Path("/proc/self" if pid is None else f"/proc/{pid}")
    sockets_owned = None
    if pid is not None:
        sockets_owned = set()
        for fd in (proc / "fd").iterdir():
            try:
                target = os.readlink(fd)
            except FileNotFoundError:
                continue  # The process closed this descriptor during sampling.
            if target.startswith("socket:["):
                sockets_owned.add(target)
    count = 0
    for table in ("tcp", "tcp6"):
        try:
            sockets = (proc / "net" / table).open()
        except FileNotFoundError:
            if table == "tcp6":
                continue
            raise
        with sockets:
            next(sockets)
            for line in sockets:
                fields = line.split()
                remote, state = fields[2:4]
                encoded, remote_port = remote.split(":")
                if state != "01" or int(remote_port, 16) != port:
                    continue
                if sockets_owned is not None and f"socket:[{fields[9]}]" not in sockets_owned:
                    continue
                # procfs prints each 32-bit address word in host byte order.
                words = (encoded[i:i + 8] for i in range(0, len(encoded), 8))
                packed = b"".join(struct.pack("=I", int(word, 16)) for word in words)
                if normalize(ipaddress.ip_address(packed)) in endpoints:
                    count += 1
    return count


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("port", type=int, help="upstream TCP port")
    parser.add_argument("addresses", nargs="+", type=ipaddress.ip_address, help="upstream numeric IPv4 or IPv6 addresses")
    parser.add_argument("--expect", type=int, help="exit with status 1 if the count differs")
    parser.add_argument("--pid", type=int, help="count only sockets owned by this Linux process")
    parser.add_argument("--samples", type=int, default=1, help="number of snapshots (default: 1)")
    parser.add_argument("--interval", type=int, default=1, help="seconds between sample starts (default: 1)")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535 or (args.expect is not None and args.expect < 0):
        parser.error("port must be 1..65535 and expected count must be nonnegative")
    if args.pid is not None and args.pid <= 0:
        parser.error("pid must be positive")
    if args.samples < 1 or args.interval < 1:
        parser.error("samples and interval must be positive")
    mismatch = False
    start = time.monotonic()
    for index in range(args.samples):
        sampled = time.monotonic()
        sample = dict(timestamp=datetime.now(timezone.utc).isoformat(), port=args.port,
                      addresses=list(map(str, args.addresses)))
        try:
            observed = count_connections(args.addresses, args.port, args.pid)
        except OSError as error:
            parser.exit(2, f"cannot inspect TCP connections: {error}\n")
        sample["established"] = observed
        if args.pid is not None:
            sample["pid"] = args.pid
        if args.samples > 1:
            sample["elapsed_ms"] = round((sampled - start) * 1000)
        print(json.dumps(sample), flush=True)
        if args.expect is not None and observed != args.expect:
            mismatch = True
        if index + 1 < args.samples:
            time.sleep(max(0, args.interval - (time.monotonic() - sampled)))
    raise SystemExit(int(mismatch))
