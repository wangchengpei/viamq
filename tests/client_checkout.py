"""Load the vehicle MQTT client base with synthetic device services for loopback tests."""
import importlib.util
import logging
import sys
import threading
from types import ModuleType
from unittest.mock import patch


def load_client(repo):
    # Supply the vehicle environment without importing its service supervisor or device configuration.
    package = ModuleType("vehicle_probe")
    package.__path__ = []
    package.get_mac = lambda *args, **kwargs: "00:00:00:00:00:01"
    package.MQTT_BASE_LOGGER = logging.getLogger("vehicle_probe")
    package.MQTT_CS_CONNECTED = 1
    utils = ModuleType("vehicle_probe.utils")
    utils.retreive_cert_info = lambda _: None
    utils.get_native_tid = threading.get_native_id
    source = repo / "vehicle_backend/utils/mqtt_client_base.py"
    spec = importlib.util.spec_from_file_location("vehicle_probe.mqtt_client_base", source)
    module = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, {"vehicle_probe": package, "vehicle_probe.utils": utils}):
        spec.loader.exec_module(module)
    return module.MQTTClientBase
