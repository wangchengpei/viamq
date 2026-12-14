"""TLS listener interoperability. Optionally pass a local interface IP."""
import argparse
import ipaddress
import os
from pathlib import Path
import secrets
import socket
import ssl
import subprocess
import sys
import tempfile
from uuid import uuid4

import paho.mqtt.client as mqtt

from client_identity import issue_client_identity
from m1 import until
from qos2 import field, frame


def check(directory, ip):
    cert, key = directory / "broker.pem", directory / "key.pem"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                    "-days", "1", "-subj", "/CN=viamq-test", "-addext",
                    f"subjectAltName=IP:{ip}", "-keyout", key, "-out", cert],
                   check=True, capture_output=True)
    ca, client_cert, client_key = issue_client_identity(directory)
    config = directory / "broker.toml"
    host = f"[{ip}]" if ip.version == 6 else str(ip)
    config.write_text(f'storage_db = "{directory / "state.sqlite"}"\n'
                      f'max_online = 5\nlisten = "{host}:0"\n[tls]\ncert_file = "{cert}"\nkey_file = "{key}"\n'
                      '[[additional_listeners]]\nlisten = "127.0.0.1:0"\n'
                      f'[[additional_listeners]]\nlisten = "{host}:0"\n[additional_listeners.tls]\n'
                      f'cert_file = "{cert}"\nkey_file = "{key}"\nclient_ca_file = "{ca}"\n')
    token = secrets.token_hex(32)
    with config.open("a") as out:
        out.write(f'[auth]\nenabled=true\n[[auth.accounts]]\nusername="client"\npassword="{token}"\n'
                   'publish = ["tls/ok", "viamq-check/+"]\nsubscribe = ["tls/ok", "viamq-check/+"]\n')
    env = {**os.environ, "VIAMQ_CONFIG": str(config)}
    token_file = directory / "probe.token"
    token_file.write_text(token)
    run_id = str(uuid4())

    inflight_run = str(uuid4())
    batch_run = str(uuid4())
    batch_args = ("--inflight-record", directory / "batch.txt", "--members", "4")
    record_args = ("--inflight-record", directory / "inflight.txt")

    def run_probe(phase, port, run_id, *options):
        subprocess.run([sys.executable, Path(__file__).with_name("deployment_probe.py"),
                        phase, run_id, *options, "--port", str(port), "--host", str(ip),
                        "--ca-file", cert, "--client-cert", client_cert, "--client-key", client_key, "--username", "client", "--token-file", token_file],
                       check=True, timeout=20)

    with subprocess.Popen(["target/debug/viamq"], env=env, stderr=subprocess.PIPE,
                          text=True) as broker:
        try:
            startup = broker.stderr.readline()
            assert startup.startswith(f"ViaMQ listening on {host}:"), startup
            port = int(startup.rsplit(":", 1)[1])
            address = (str(ip), port)
            plain = broker.stderr.readline()
            assert plain.startswith("ViaMQ listening on 127.0.0.1:"), plain
            local = ("127.0.0.1", int(plain.rsplit(":", 1)[1]))
            mutual = (str(ip), int(broker.stderr.readline().rsplit(":", 1)[1]))
            for identity in (None, (cert, key)):
                context = ssl.create_default_context(cafile=cert)
                if identity:
                    context.load_cert_chain(*identity)
                with socket.create_connection(mutual, timeout=3) as sock:
                    try:
                        with context.wrap_socket(sock, server_hostname=str(ip)) as secured:
                            secured.sendall(frame(0x10, field(b"MQTT") + bytes([4, 2, 0, 0]) + field(b"test")))
                            assert not secured.recv(4), "unexpected MQTT response on mTLS listener"
                    except (ssl.SSLError, ConnectionResetError):
                        pass
            for hostname, trust in [(str(ip), None), ("wrong.invalid", cert)]:
                context = ssl.create_default_context(cafile=trust)
                with socket.create_connection(address, timeout=3) as sock:
                    try:
                        context.wrap_socket(sock, server_hostname=hostname).close()
                    except ssl.SSLCertVerificationError:
                        pass
                    else:
                        raise AssertionError("invalid certificate accepted")
            with socket.create_connection(address, timeout=3) as sock:
                sock.sendall(frame(0x10, field(b"MQTT") + b"\x04\x02\x00\x00" + field(b"plain")))
                try:
                    first = sock.recv(1)
                except ConnectionResetError:
                    first = b""
                assert first in (b"", b"\x15"), first  # TLS alert or closed socket

            def connect(password, code=0, endpoint=None):
                peer = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv311)
                if endpoint == mutual:
                    peer.tls_set(ca_certs=str(cert), certfile=str(client_cert), keyfile=str(client_key))
                elif endpoint is None:
                    peer.tls_set(ca_certs=str(cert))
                peer.username_pw_set("client", password)
                reasons = []
                peer.on_connect = lambda _, __, flags, code, props: reasons.append(code.value)
                peer.connect(*(endpoint or address))
                for _ in range(30):
                    peer.loop(timeout=0.1)
                    if reasons:
                        break
                assert reasons == [code], reasons
                return peer

            connect("incorrect", 135).disconnect()
            connect("incorrect", 135, mutual).disconnect()
            connect("incorrect", 135, local).disconnect()
            subscriber, publisher = connect(token, endpoint=mutual), connect(token, endpoint=local)
            extra = [connect(token, endpoint=local) for _ in range(3)]
            connect(token, 136, local).disconnect()
            for peer in extra:
                peer.disconnect()
            grants, messages = [], []
            subscriber.on_subscribe = lambda _, __, mid, codes, props: grants.extend(codes)
            subscriber.on_message = lambda _, __, msg: messages.append((msg.topic, msg.payload))
            subscriber.subscribe([("tls/ok", 1), ("tls/#", 1)])
            until(subscriber, lambda: grants)
            assert [code.value for code in grants] == [1, 128]
            receipt = publisher.publish("tls/ok", b"verified\x00", qos=1)
            until(publisher, receipt.is_published)
            until(subscriber, lambda: messages)
            assert messages == [("tls/ok", b"verified\x00")]
            subscriber.disconnect()
            publisher.disconnect()
            run_probe("seed", mutual[1], run_id)
            run_probe("seed", mutual[1], inflight_run, *record_args)
            run_probe("seed", mutual[1], batch_run, *batch_args)
            broker.kill()
        finally:
            broker.terminate()
    with subprocess.Popen(["target/debug/viamq"], env=env, stderr=subprocess.PIPE,
                          text=True) as broker:
        try:
            startup = broker.stderr.readline()
            assert startup.startswith(f"ViaMQ listening on {host}:"), startup
            port = int(startup.rsplit(":", 1)[1])
            broker.stderr.readline()  # local TCP listener
            port = int(broker.stderr.readline().rsplit(":", 1)[1])
            run_probe("verify", port, run_id)
            run_probe("verify", port, inflight_run, *record_args)
            run_probe("verify", port, batch_run, *batch_args)
        finally:
            broker.terminate()
    ca.write_text("")
    result = subprocess.run(["target/debug/viamq"], env=env, capture_output=True, timeout=3)
    assert result.returncode and b"ViaMQ listening on" not in result.stderr
    config.write_text('listen = "127.0.0.1:0"\n[[additional_listeners]]\nlisten = "0.0.0.0:0"\n')
    result = subprocess.run(["target/debug/viamq"], env=env, capture_output=True, timeout=3)
    assert result.returncode and b"requires TLS" in result.stderr
    assert b"ViaMQ listening on" not in result.stderr


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ip", type=ipaddress.ip_address, default=ipaddress.ip_address("127.0.0.1"))
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory), parser.parse_args().ip)
    print("PASS: TLS identity, encrypted MQTT delivery, credentials, subscription ACL and plaintext rejection")
