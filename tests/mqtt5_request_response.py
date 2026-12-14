"""Verify MQTT 5 request/response between mosquitto_rr and Paho on ViaMQ."""
import os
import subprocess
import tempfile
from contextlib import ExitStack
from pathlib import Path

import paho.mqtt.client as mqtt

from mixed_versions import connected, until
from retained_db import broker


def check(address):
    host, port = address
    topic = "commands/query"
    with connected(host, port, mqtt.MQTTv5, "handler") as handler, ExitStack() as stack:
        grants, requests = [], []
        handler.on_subscribe = lambda _, __, mid, reasons, props: grants.extend(reasons)
        handler.on_message = lambda _, __, msg: requests.append(msg)
        handler.subscribe(topic, qos=1)
        until(handler, lambda: grants)
        assert [reason.value for reason in grants] == [1]

        callers = []
        for index in (1, 2):
            inbox = f"reply/{index}"
            token = f"query-{index}"
            caller = stack.enter_context(subprocess.Popen([
                "mosquitto_rr", "-h", host, "-p", str(port), "-V", "5", "-q", "1",
                "-t", topic, "-e", inbox, "-m", str(index), "-W", "10",
                "-D", "PUBLISH", "correlation-data", token,
                "-D", "PUBLISH", "content-type", "text/plain", "-F", "%t|%C|%D|%p",
            ], stdout=subprocess.PIPE, stderr=subprocess.PIPE))
            stack.callback(caller.kill)
            callers.append(caller)
            until(handler, lambda: len(requests) == index)
            msg = requests[-1]
            assert (msg.topic, msg.qos, msg.payload) == (topic, 1, str(index).encode())
            assert msg.properties.ResponseTopic == inbox
            assert msg.properties.CorrelationData == token.encode()
            assert msg.properties.ContentType == "text/plain"

        for msg, caller in reversed(list(zip(requests, callers))):
            response = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
            response.CorrelationData = msg.properties.CorrelationData
            response.ContentType = "application/json"
            payload = b'{"id":' + msg.payload + b'}'
            sent = handler.publish(msg.properties.ResponseTopic, payload, qos=1, properties=response)
            until(handler, sent.is_published)
            output, error = caller.communicate(timeout=5)
            assert caller.returncode == 0, error
            expected = [msg.properties.ResponseTopic.encode(), b"application/json",
                        response.CorrelationData, payload]
            assert output == b"|".join(expected) + b"\n", output


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        config = Path(directory) / "broker.toml"
        config.write_text("experimental_mqtt5 = true\n")
        env = {**os.environ, "VIAMQ_CONFIG": str(config)}
        env.pop("VIAMQ_AUTH_FILE", None)
        with broker(env) as (_, address):
            check(address)
    print("PASS: mosquitto_rr and Paho MQTT 5 requests and reverse-order replies")
