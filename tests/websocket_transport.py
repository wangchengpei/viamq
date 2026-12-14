"""TCP, WS and WSS share a broker and negotiate the mqtt subprotocol."""
import asyncio
from pathlib import Path
import ssl
import subprocess
import tempfile

from websockets.exceptions import ConnectionClosed, InvalidStatus
from websockets.asyncio.client import connect as websocket
from bridge import MID, instance, publish, sub
from qos2 import connect, field, frame, read_frame


async def check(directory):
    cert, key = directory / "cert.pem", directory / "key.pem"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                    "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-keyout", key, "-out", cert], check=True, capture_output=True)
    config = directory / "broker.toml"
    config.write_text('listen="127.0.0.1:0"\n' +
                      '[[additional_listeners]]\nlisten="127.0.0.1:0"\nwebsocket=true\n' * 2 +
                      f'[additional_listeners.tls]\ncert_file="{cert}"\nkey_file="{key}"\n')
    with instance(config) as (broker, tcp):
        with connect(("127.0.0.1", tcp), b"tcp", False) as peer:
            sub(peer, b"to/tcp")
            for scheme, tls in (("ws", None), ("wss", ssl.create_default_context(cafile=str(cert)))):
                port = int(broker.stderr.readline().rsplit(":", 1)[1])
                url = f"{scheme}://127.0.0.1:{port}/mqtt"
                options = dict(ssl=tls, subprotocols=["mqtt"], open_timeout=3, close_timeout=2)
                async with websocket(url, **options) as ws:
                    assert ws.subprotocol == "mqtt"
                    start = frame(0x10, field(b"MQTT") + bytes([4, 2, 0, 0]) + field(b"web"))
                    await ws.send(start[:3])
                    await ws.send([start[3:8], start[8:]])
                    assert await asyncio.wait_for(ws.recv(), 3) == frame(0x20, bytes(2))
                    await ws.send(frame(0x82, MID + field(b"to/web") + b"\0") + frame(0xc0, b""))
                    assert await asyncio.wait_for(ws.recv(), 3) == frame(0x90, MID + b"\0")
                    assert await asyncio.wait_for(ws.recv(), 3) == frame(0xd0, b"")
                    publish(peer, b"to/web", b"edge")
                    assert await asyncio.wait_for(ws.recv(), 3) == frame(0x30, field(b"to/web") + b"edge")
                    await ws.send(frame(0x32, field(b"to/tcp") + MID + b"client"))
                    assert await asyncio.wait_for(ws.recv(), 3) == frame(0x40, MID)
                    assert read_frame(peer) == (0x30, field(b"to/tcp") + b"client")
                    await ws.send("text")
                    try:
                        await asyncio.wait_for(ws.recv(), 3)
                    except ConnectionClosed:
                        pass
                    else:
                        raise AssertionError("accepted text message")
                for path, protocols in ((url + "/bad", ["mqtt"]), (url, ["other"])):
                    try:
                        async with websocket(path, ssl=tls, subprotocols=protocols, open_timeout=3):
                            raise AssertionError("accepted invalid MQTT upgrade")
                    except InvalidStatus as exc:
                        assert exc.response.status_code == 400


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        asyncio.run(check(Path(tmp)))
    print("PASS: WS/WSS upgrade, binary framing and bidirectional TCP interoperability")
