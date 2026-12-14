"""Linux loopback test: the first DNS answer stalls and the second serves MQTT/TLS."""
import argparse
import socket
import subprocess
import tempfile
from pathlib import Path
from time import monotonic

from bridge import instance
from broker_stats import expect_stats
from vehicle_process_trial import connections


def check(directory, name):
    answers = socket.getaddrinfo(name, 0, type=socket.SOCK_STREAM)
    hosts = [addr[4][0] for addr in answers]
    assert len(hosts) == 2 and set(hosts) == {"127.0.0.1", "::1"}, hosts
    first, second = hosts
    cert = directory / "cert.pem"
    key = directory / "key.pem"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                    "-subj", "/CN=vehicle-trial", "-addext", f"subjectAltName=DNS:{name}",
                    "-addext", "basicConstraints=critical,CA:FALSE", "-keyout", key, "-out", cert],
                   check=True, capture_output=True)
    with socket.socket(answers[0][0], socket.SOCK_STREAM) as stalled:
        stalled.bind((first, 0))
        port = stalled.getsockname()[1]
        stalled.listen(0)
        # Linux accepts one queued connection with backlog zero. Leave it unaccepted.
        with socket.create_connection((first, port), timeout=1):
            try:
                with socket.create_connection((first, port), timeout=0.2):
                    raise AssertionError("first address did not stall")
            except TimeoutError:
                pass
            other = f"[{second}]" if ":" in second else second
            cloud = directory / "cloud.toml"
            cloud.write_text(f'listen="{other}:{port}"\n[tls]\ncert_file="{cert}"\nkey_file="{key}"')
            config = directory / "edge.toml"
            config.write_text(f'listen="127.0.0.1:0"\nstats_interval_secs=1\n[bridge]\nremote_address="{name}:{port}"\n'
                              f'client_id="fallback"\nca_cert_file="{cert}"\nlocal_to_remote=[]\nremote_to_local=[{{local_topic="cmd", remote_topic="cmd"}}]')
            with instance(cloud), instance(config) as (edge, _):
                start = monotonic()
                expect_stats(edge, bridge_ready=1, bridge_tcp_connections_total=1, bridge_ready_connections_total=1)
                elapsed = monotonic() - start
                assert 4 <= elapsed < 10, elapsed
                assert connections(edge, port, second) == 1
                print(f"PASS: first address {first} stalled, MQTT/TLS ready via {second} in {elapsed:.2f}s")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host", help="name resolving to both loopback addresses")
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(tmp), parser.parse_args().host)
