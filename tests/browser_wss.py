"""Verify MQTT over WSS using Linux Chrome's native WebSocket and certificate store."""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
from queue import Queue
import subprocess
import tempfile
from threading import Thread

from bridge import MID, instance, publish, sub
from qos2 import connect, field, frame, read_frame


def certificates(directory):
    ca, cert, key = (directory / name for name in ("ca.pem", "server.pem", "server.key"))
    extensions = directory / "extensions"
    extensions.write_text("basicConstraints=CA:FALSE\nsubjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n")
    for args in [
        ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=ViaMQ test CA",
         "-addext", "basicConstraints=critical,CA:TRUE", "-keyout", "ca.key", "-out", ca],
        ["req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=ViaMQ", "-keyout", key, "-out", "server.csr"],
        ["x509", "-req", "-in", "server.csr", "-CA", ca, "-CAkey", "ca.key", "-set_serial", "2",
         "-days", "1", "-extfile", extensions, "-out", cert],
    ]:
        subprocess.run(["openssl", *args], cwd=directory, check=True, capture_output=True)
    return ca, cert, key


@contextmanager
def browser(directory, url):
    env = dict(os.environ, HOME=str(directory), XDG_DATA_HOME=str(directory / ".local/share"),
               XDG_CONFIG_HOME=str(directory / ".config"), XDG_CACHE_HOME=str(directory / ".cache"))
    with subprocess.Popen(["google-chrome", "--headless", "--disable-background-networking", "--no-first-run",
                           f"--user-data-dir={directory / 'profile'}", url], env=env,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as proc:
        try:
            yield
        finally:
            proc.terminate()


def page(port):
    start = frame(0x10, field(b"MQTT") + bytes([4, 2, 0, 0]) + field(b"browser"))
    subscribe = frame(0x82, MID + field(b"to/web") + b"\0")
    outgoing = frame(0x32, field(b"to/tcp") + MID + b"from browser")
    incoming = frame(0x30, field(b"to/web") + b"from tcp")
    expected = [frame(0x20, bytes(2)), frame(0x90, MID + bytes(1)), frame(0x40, MID), incoming]
    return f"""<!doctype html><script>
const ws = new WebSocket("wss://127.0.0.1:{port}/mqtt", "mqtt");
ws.binaryType = "arraybuffer";
const report = status => fetch("/" + status, {{method: "POST"}});
ws.onerror = () => report("socket-error");
ws.onopen = () => {{
    if (ws.protocol !== "mqtt") return report("bad-protocol");
    ws.send(Uint8Array.from({list(start)}));
}};
const expected = {list(map(list, expected))};
const replies = {[list(subscribe), list(outgoing)]};
ws.onmessage = event => {{
    const packet = Array.from(new Uint8Array(event.data));
    if (JSON.stringify(packet) !== JSON.stringify(expected.shift())) return report("bad-packet");
    if (replies.length) ws.send(Uint8Array.from(replies.shift()));
    if (!expected.length) report("delivered");
}};
</script>""".encode()


def check(directory):
    ca, cert, key = certificates(directory)
    conf = directory / "broker.toml"
    conf.write_text('listen="127.0.0.1:0"\n[[additional_listeners]]\nlisten="127.0.0.1:0"\nwebsocket=true\n'
                    f'[additional_listeners.tls]\ncert_file="{cert}"\nkey_file="{key}"\n')
    with instance(conf) as (broker, tcp):
        html = page(int(broker.stderr.readline().rsplit(":", 1)[1]))
        events = Queue()

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.end_headers()
                self.wfile.write(html)

            def do_POST(self):
                self.send_response(204)
                self.end_headers()
                events.put(self.path)

            def log_message(self, *args):
                pass

        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            url = f"http://127.0.0.1:{server.server_port}/"
            try:
                with browser(directory, url):
                    assert events.get(timeout=15) == "/socket-error"
                db = directory / ".local/share/pki/nssdb"
                db.mkdir(parents=True, exist_ok=True)
                if not (db / "cert9.db").exists():
                    subprocess.run(["certutil", "-N", "-d", f"sql:{db}", "--empty-password"], check=True)
                subprocess.run(["certutil", "-A", "-d", f"sql:{db}", "-n", "ViaMQ test CA",
                                "-t", "C,,", "-i", ca], check=True)
                with connect(("127.0.0.1", tcp), b"tcp", False) as peer:
                    sub(peer, b"to/tcp")
                    with browser(directory, url):
                        peer.settimeout(15)
                        assert read_frame(peer) == (0x30, field(b"to/tcp") + b"from browser")
                        publish(peer, b"to/web", b"from tcp")
                        assert events.get(timeout=10) == "/delivered"
            finally:
                server.shutdown()
                thread.join()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(tmp))
    print("PASS: Chrome rejects untrusted WSS and exchanges MQTT over trusted WSS with TCP")
