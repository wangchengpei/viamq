"""Run the MQTT 3.1.1 baseline against an isolated ViaMQ instance."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def check(directory):
    config = directory / "broker.toml"
    config.write_text('listen = "127.0.0.1:0"\n')
    env = dict(os.environ, VIAMQ_CONFIG=str(directory / "unused.toml"))
    env.pop("VIAMQ_AUTH_FILE", None)
    command = ["target/debug/viamq", "--config", str(config)]
    with subprocess.Popen(command, env=env, stderr=subprocess.PIPE, text=True) as broker:
        try:
            startup = broker.stderr.readline().strip()
            prefix = "ViaMQ listening on 127.0.0.1:"
            assert startup.startswith(prefix), startup
            port = startup[len(prefix):]
            address = f"127.0.0.1:{port}"
            conflict = subprocess.run([*command, address], env=env, capture_output=True,
                                      text=True, timeout=5)
            assert conflict.returncode and f"bind {address}" in conflict.stderr, conflict.stderr
            for test in ("qos0", "m1", "qos1", "qos2", "retain_will"):
                subprocess.run([sys.executable, f"tests/{test}.py", "--port", port],
                               check=True, timeout=60)
        finally:
            broker.terminate()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(tmp))
