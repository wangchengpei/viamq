"""Verify the broker's read-only stats snapshot and its MQTT subscription ACL."""
from pathlib import Path
import secrets
import tempfile

from acl import connect
from bridge import instance
from m1 import until

TOPIC = "$SYS/broker/stats"


def check(directory):
    token = secrets.token_hex(32)
    config = directory / "broker.toml"
    config.write_text('listen="127.0.0.1:0"\nstats_interval_secs=1\npublish_stats=true\n[auth]\nenabled=true\n'
                      f'[[auth.accounts]]\nusername="monitor"\npassword="{token}"\nsubscribe=["$SYS/#"]\npublish=["$SYS/#"]\n'
                      f'[[auth.accounts]]\nusername="service"\npassword="{token}"\nsubscribe=["#"]\npublish=["jobs"]\n')
    with instance(config) as (_, port):
        monitor = connect(port, "monitor", token)
        service = connect(port, "service", token)
        try:
            grants, values, ordinary = [], [], []
            service.on_subscribe = lambda _, __, mid, codes, props: grants.extend(c.value for c in codes)
            service.on_message = lambda _, __, msg: ordinary.append(msg.topic)
            service.subscribe([("#", 0), (TOPIC, 0)])
            until(service, lambda: grants)
            assert grants == [0, 128]
            monitor.on_message = lambda _, __, msg: values.append(msg)
            monitor.subscribe("$SYS/#", qos=1)
            until(monitor, lambda: values)
            msg = values[0]
            assert (msg.topic, msg.qos, msg.retain) == (TOPIC, 0, False)
            prefix, *fields = msg.payload.decode().split()
            snapshot = dict(pair.split("=") for pair in fields)
            assert prefix == "stats" and snapshot["online"] == "2"
            assert snapshot["pending_messages"] == "0" and "tcp_rejections" in snapshot
            service.publish("jobs", b"marker", qos=1)
            until(service, lambda: ordinary)
            assert ordinary == ["jobs"]
            sent = monitor.publish(TOPIC, b"forged", qos=1, retain=True)
            for _ in range(20):
                if monitor.loop(timeout=0.1) != 0:
                    break
            assert not monitor.is_connected()
            assert not sent.is_published()
            connect(port, "monitor", token, will=TOPIC, accepted=False)
        finally:
            monitor.disconnect()
            service.disconnect()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temp:
        check(Path(temp))
    print("PASS: read-only system stats, explicit topic ACL and wildcard isolation")
