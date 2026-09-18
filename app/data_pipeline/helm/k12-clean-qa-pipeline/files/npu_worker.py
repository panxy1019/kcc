#!/usr/bin/env python3
"""Start two TP1 services only on devices assigned to this Pod by Volcano."""
import json
import os
import re
import signal
import subprocess
import sys
import time
import urllib.request
from pathlib import Path


def discover(assignment, smi_output, device_exists=lambda p: Path(p).exists()):
    ids = re.findall(r"Ascend910-(\d+)", assignment)
    if len(ids) != 2 or len(set(ids)) != 2:
        raise ValueError("Volcano must assign exactly two distinct Ascend910 devices")
    rows = {}
    for line in smi_output.splitlines():
        fields = line.split()
        if len(fields) != 5 or fields[-1] != "Ascend910":
            continue
        npu, chip, logical, physical, _ = fields
        if physical not in ids:
            continue
        path = f"/dev/davinci{logical}"
        if not device_exists(path):
            raise RuntimeError(f"Missing allocated device {path}")
        rows[physical] = dict(physical_id=int(physical), logical_id=int(logical),
                              npu_id=int(npu), chip_id=int(chip), device_path=path)
    if set(rows) != set(ids):
        raise RuntimeError("Allocated physical devices not present in npu-smi mapping")
    if len({r["logical_id"] for r in rows.values()}) != 2:
        raise RuntimeError("Allocated devices map to the same logical device")
    return [rows[i] for i in ids]


def verify_assignment(assigned, real):
    expected = set(assigned.split(","))
    actual = set(real.split(","))
    if len(expected) != 2 or expected != actual or "" in actual:
        raise RuntimeError("Volcano assignment and device-plugin AscendReal differ; refusing model startup")
    return real


def healthy(port):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(f"http://127.0.0.1:{port}/health", timeout=3) as response:
            return response.status == 200
    except Exception:
        return False


def main():
    role = sys.argv[1]
    config = json.loads(Path("/opt/k12-launcher/runtime.json").read_text())
    output = subprocess.check_output(["npu-smi", "info", "-m"], text=True)
    assigned = verify_assignment(os.environ.get("ASSIGNED_NPU_DEVICES", ""),
                                 os.environ.get("ASSIGNED_NPU_REAL_DEVICES", ""))
    devices = discover(assigned, output)
    state = Path("/tmp/npu-runtime")
    state.mkdir(parents=True, exist_ok=True)
    mapping = {"devices": devices, "pod_name": os.environ["HOSTNAME"],
               "assignment": assigned, "real_assignment": os.environ["ASSIGNED_NPU_REAL_DEVICES"],
               "npu_smi_mapping": output}
    temporary = state / "assigned.tmp"
    temporary.write_text(json.dumps(mapping, indent=2))
    temporary.replace(state / "assigned.json")
    print(json.dumps(mapping), flush=True)
    if role == "qwen" and config.get("guardEmbeddingCopy", False):
        from embedding_copy_guard import apply_guard
        print(json.dumps(apply_guard()), flush=True)
    children = []
    logs = []

    def stop(*_):
        for process in children:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
        deadline = time.monotonic() + 20
        for process in children:
            try:
                process.wait(timeout=max(.1, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()

    def terminate(*_):
        stop()
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, terminate)
    signal.signal(signal.SIGINT, terminate)
    cpus = sorted(os.sched_getaffinity(0))
    halves = [cpus[:max(1, len(cpus)//2)], cpus[max(1, len(cpus)//2):] or cpus]
    try:
        for index, device in enumerate(devices):
            env = os.environ.copy()
            logical = str(device["logical_id"])
            env.update(ASCEND_VISIBLE_DEVICES=logical, ASCEND_RT_VISIBLE_DEVICES=logical,
                       OMP_NUM_THREADS="1", VLLM_CACHE_ROOT=f"/tmp/vllm-{index}",
                       XDG_CACHE_HOME=f"/tmp/xdg-{index}")
            for key in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
                env.pop(key, None)
            command = config["commands"][index]
            log = open(state / f"{role}-{index}.log", "ab", buffering=0)
            logs.append(log)
            process = subprocess.Popen(["taskset", "-c", ",".join(map(str, halves[index]))] + command,
                                       env=env, stdout=log, stderr=subprocess.STDOUT,
                                       start_new_session=True)
            children.append(process)
        deadline = time.monotonic() + config.get("startupTimeout", 1200)
        while not all(healthy(port) for port in config["ports"]):
            if any(p.poll() is not None for p in children):
                raise RuntimeError("A model service exited during startup; inspect /tmp/npu-runtime logs")
            if time.monotonic() >= deadline:
                raise TimeoutError("Dual model services did not become healthy")
            time.sleep(2)
        if role == "mineru":
            children.append(subprocess.Popen([
                "ray", "start", "--address=" + os.environ["RAY_ADDRESS"], "--block",
                "--num-cpus=64", '--resources={"NPU":2,"MINERU_NPU":2,"mineru_npu":2}'
            ], start_new_session=True))
        while all(p.poll() is None for p in children):
            time.sleep(2)
        raise RuntimeError("A managed process exited; terminating this Pod's remaining services")
    finally:
        stop()
        for log in logs:
            log.close()


if __name__ == "__main__":
    main()
