"""Read one immutable allocation manifest shared by a Pod's Serve and Ray containers."""

import json
import os
from pathlib import Path


def service_device(index, path=None):
    path = path or os.environ.get("NPU_MAPPING_FILE", "/tmp/npu-runtime/assigned.json")
    value = json.loads(Path(path).read_text())
    devices = value["devices"]
    if len(devices) != 2 or len({d["physical_id"] for d in devices}) != 2:
        raise RuntimeError("Worker allocation must contain two distinct devices")
    if index not in (0, 1):
        raise ValueError("A dual-device Worker has only Serve 0 and Serve 1")
    return devices[index]
