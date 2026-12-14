"""Black-box MQTT 3.1.1 check using mosquitto-clients and GNU stdbuf."""
import argparse
import signal
import subprocess
import uuid


def timed_out(*_):
    raise TimeoutError("subscriber did not receive SUBACK and PUBLISH in time")


def check(host, port):
    topic = "demo/hello/" + uuid.uuid4().hex
    payload = b"hello\x00\xff"
    common = ["-h", host, "-p", str(port), "-V", "mqttv311", "-q", "0", "-t", topic]
    subscriber = subprocess.Popen(
        ["stdbuf", "-oL", "mosquitto_sub", *common, "-d", "-C", "1", "-F", "%t %x"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    signal.signal(signal.SIGALRM, timed_out)
    signal.alarm(10)
    try:
        for line in subscriber.stdout:
            if b"received SUBACK" in line:
                break
        else:
            raise RuntimeError("subscriber exited before SUBACK")
        subprocess.run(["mosquitto_pub", *common, "-s"], input=payload, check=True, timeout=5)
        output, _ = subscriber.communicate(timeout=5)
        expected = f"{topic} {payload.hex()}".encode()
        if subscriber.returncode or expected not in output.splitlines():
            raise AssertionError(output)
    finally:
        signal.alarm(0)
        subscriber.kill()
        subscriber.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", default=1883, type=int)
    args = parser.parse_args()
    check(args.host, args.port)
    print("PASS: exact topic and binary QoS 0 payload")
