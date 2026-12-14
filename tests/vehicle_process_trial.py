"""Run independent Compass and OTA processes through direct, bridged and interrupted MQTT paths."""
import argparse
import asyncio
import ipaddress
import json
import multiprocessing
import select
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
from contextlib import ExitStack, contextmanager
from pathlib import Path

from bridge import instance, ready
from broker_stats import expect_stats
from m1 import connected, until
from upstream_connections import count_connections
from vehicle_routes import ECHO, HEARTBEAT, QUERY, REPLY, VIN, receipts

HOST = "127.0.0.1"
SCRIPTS = Path(__file__).parent


def relay(bind_host, port, cloud_host, cloud_port, pem, started, one_way_delay_ms=0):

    async def copy(reader, writer):
        if not one_way_delay_ms:
            while chunk := await reader.read(65536):
                writer.write(chunk)
                await writer.drain()
            return

        # Timestamp on ingress so consecutive chunks can spend their delay in parallel.
        loop = asyncio.get_running_loop()
        pending = asyncio.Queue(maxsize=64)

        async def enqueue():
            try:
                while chunk := await reader.read(65536):
                    await pending.put((loop.time() + one_way_delay_ms / 1000, chunk))
            except OSError:
                pass
            await pending.put(None)

        producer = asyncio.create_task(enqueue())
        try:
            while item := await pending.get():
                due, chunk = item
                await asyncio.sleep(max(0, due - loop.time()))
                writer.write(chunk)
                await writer.drain()
        finally:
            producer.cancel()
            await asyncio.gather(producer, return_exceptions=True)

    async def forward(reader, writer):
        try:
            upstream, remote = await asyncio.open_connection(cloud_host, cloud_port)
            try:
                tasks = [asyncio.create_task(copy(reader, remote)), asyncio.create_task(copy(upstream, writer))]
                _, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in pending:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
            finally:
                remote.close()
        except OSError:
            pass
        finally:
            writer.close()

    async def serve():
        tls = None
        if pem:
            tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            tls.load_cert_chain(pem, pem.with_suffix(".key"))
        async with await asyncio.start_server(forward, bind_host, port, ssl=tls) as server:
            started.send(server.sockets[0].getsockname()[1])
            await server.serve_forever()

    asyncio.run(serve())


@contextmanager
def link(bind_host, port, cloud_host, cloud_port, pem, one_way_delay_ms=0):
    rx, tx = multiprocessing.Pipe(False)
    proc = multiprocessing.get_context("spawn").Process(target=relay, args=(bind_host, port, cloud_host, cloud_port, pem, tx, one_way_delay_ms))
    proc.start()
    tx.close()
    try:
        assert rx.poll(5), "relay startup timed out"
        yield rx.recv(), proc
    finally:
        proc.terminate()
        proc.join()
        rx.close()


def output(proc):
    assert select.select([proc.stdout], [], [], 8)[0], "simulator timed out"
    line = proc.stdout.readline().strip()
    assert line, f"simulator exited: {proc.poll()}"
    return line


@contextmanager
def simulator(name, port):
    with subprocess.Popen([sys.executable, SCRIPTS / f"{name}_sim.py", str(port)],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as proc:
        try:
            assert output(proc) == "ready"
            yield proc
        finally:
            proc.stdin.close()
            proc.wait(timeout=8)


def step(proc, action):
    proc.stdin.write(f"{action}\n")
    proc.stdin.flush()
    return output(proc)


def connections(proc, port, ip=HOST):
    return count_connections([ipaddress.ip_address(ip)], port, proc.pid)


def receive(cloud, reports):
    until(cloud, lambda: reports)
    return reports.pop(0)


def query(cloud, ota):
    sent = cloud.publish(QUERY, json.dumps({"vin": VIN, "channel": "mapservice/get_cache_size", "params": {}}))
    until(cloud, sent.is_published)
    assert step(ota, "query") == "ok"


def round_trip(cloud, reports, compass, ota, seq):
    assert step(compass, seq) == "ok"
    packet = struct.pack(">IBH", seq, 20, 300)
    assert receive(cloud, reports) == (HEARTBEAT, packet)
    sent = cloud.publish(ECHO, packet)
    until(cloud, sent.is_published)
    assert step(compass, "echo") == "ok"
    query(cloud, ota)
    reply = step(ota, "reply 11 22")
    assert receive(cloud, reports) == (REPLY, reply.encode())


def check(directory, dual_stack_host=None):
    pem = None
    backup_host = HOST
    if dual_stack_host:
        resolved = {r[4][0] for r in socket.getaddrinfo(dual_stack_host, 0, type=socket.SOCK_STREAM)}
        if resolved != {HOST, "::1"}:
            raise ValueError(f"{dual_stack_host} must resolve to both loopbacks only; got {sorted(resolved)}")
        backup_host = "::1"
        pem = directory / "relay.pem"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                        "-subj", "/CN=vehicle-trial", "-addext", "basicConstraints=critical,CA:FALSE",
                        "-addext", f"subjectAltName=DNS:{dual_stack_host}", "-keyout", pem.with_suffix(".key"),
                        "-out", pem], check=True, capture_output=True)

    config = directory / "cloud.toml"
    def cloud_at(primary, secondary):
        config.write_text(f'listen="{HOST}:{primary}"\nstorage_db="{directory / "cloud.db"}"\n'
                          f'[[additional_listeners]]\nlisten="127.0.0.2:{secondary}"\n')
    cloud_at(0, 0)
    with instance(config) as (upstream, cloud_port), connected(HOST, cloud_port, client_id="monitor", clean_session=False) as cloud:
        backup_port = int(upstream.stderr.readline().rsplit(":", 1)[1])
        reports = receipts(cloud, HEARTBEAT, REPLY, qos=1)
        with simulator("compass", cloud_port) as compass, simulator("ota", cloud_port) as ota:
            assert connections(compass, cloud_port) == connections(ota, cloud_port) == 1
            round_trip(cloud, reports, compass, ota, 1)
            print("direct: Compass=1 OTA=1 upstream connections, both round trips OK")

        with ExitStack() as stack:
            route = ExitStack()
            stack.enter_context(route)
            port, primary = route.enter_context(link(HOST, 0, HOST, cloud_port, pem))
            edge_cfg = directory / "edge.toml"
            edge_cfg.write_text(f'listen="{HOST}:0"\nstorage_db="{directory / "edge.db"}"\nstats_interval_secs=1\n'
                                f'[bridge]\nremote_address="{dual_stack_host or HOST}:{port}"\nclient_id="edge"\n'
                                f'local_to_remote_queue_max_messages=4\nlocal_to_remote=[{{local_topic="{HEARTBEAT}", remote_topic="{HEARTBEAT}"}}, {{local_topic="{REPLY}", remote_topic="{REPLY}"}}]\n'
                                f'remote_to_local=[{{local_topic="{ECHO}", remote_topic="{ECHO}"}}, {{local_topic="{QUERY}", remote_topic="{QUERY}"}}]\n')
            if pem:
                with edge_cfg.open("a") as cfg:
                    cfg.write(f'ca_cert_file="{pem}"\n')
            edge, local = stack.enter_context(instance(edge_cfg))
            ready(edge)
            compass = stack.enter_context(simulator("compass", local))
            ota = stack.enter_context(simulator("ota", local))

            def topology(relay_proc, edge_ip, cloud_ip, target):
                assert connections(edge, port, edge_ip) == 1
                assert connections(edge, port, "::1" if edge_ip == HOST else HOST) == 0
                assert connections(relay_proc, target, cloud_ip) == 1
                for app in (compass, ota):
                    assert connections(app, local) == 1 and connections(app, cloud_port) == 0
                    assert connections(app, port) == connections(app, port, "::1") == 0
                    assert connections(app, backup_port, "127.0.0.2") == 0

            topology(primary, HOST, HOST, cloud_port)
            round_trip(cloud, reports, compass, ota, 2)
            print(f"gateway: Compass PID {compass.pid}, OTA PID {ota.pid}, upstream=1, both round trips OK")
            query(cloud, ota)
            route.close()
            expect_stats(edge, bridge_ready=0)
            assert step(compass, 3) == "ok"
            offline = step(ota, "reply 11 22")
            expect_stats(edge, bridge_uplink_pending=1, bridge_realtime_offline_drops=1)
            _, backup = stack.enter_context(link(backup_host, port, "127.0.0.2", backup_port, pem))
            snapshot = expect_stats(edge, bridge_ready=1, bridge_uplink_pending=0)
            topology(backup, backup_host, "127.0.0.2", backup_port)
            assert receive(cloud, reports) == (REPLY, offline.encode())
            round_trip(cloud, reports, compass, ota, 4)
            print(f"backup relay (edge peer {backup_host}, cloud peer 127.0.0.2): replayed OTA reply, skipped offline heartbeat, recovery_ms={snapshot['bridge_last_recovery_ms']}")

            query(cloud, ota)
            cloud.disconnect()
            upstream.terminate()
            upstream.wait(timeout=5)
            expect_stats(edge, bridge_ready=0)
            offline = step(ota, "reply 11 22")
            expect_stats(edge, bridge_uplink_pending=1)
            cloud_at(cloud_port, backup_port)
            stack.enter_context(instance(config))
            snapshot = expect_stats(edge, bridge_ready=1, bridge_uplink_pending=0)
            # Keep the reply subscriber offline until OTA has received the retry.
            with connected(HOST, cloud_port) as requester:
                query(requester, ota)
            cloud.reconnect()
            assert receive(cloud, reports) == (REPLY, offline.encode())
            retry_reply = step(ota, "reply 33 44")
            assert receive(cloud, reports) == (REPLY, retry_reply.encode())
            first, second = json.loads(offline), json.loads(retry_reply)
            assert first.pop("params") == {"code": 0, "map_size": 11, "software_size": 22}
            assert second.pop("params") == {"code": 0, "map_size": 33, "software_size": 44}
            assert first.pop("timestamp") < second.pop("timestamp")
            assert first == second == {"vin": VIN, "channel": "vehicle/cache_size"}
            topology(backup, backup_host, "127.0.0.2", backup_port)
            round_trip(cloud, reports, compass, ota, 5)
            print(f"cloud restart: received the delayed reply then the same-VIN retry reply, both round trips OK, recovery_ms={snapshot['bridge_last_recovery_ms']}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dual-stack-host", help="test DNS name mapped to 127.0.0.1 and ::1 (enables TLS)")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(tmp), args.dual_stack_host)
