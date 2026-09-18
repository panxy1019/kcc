"""Bounded Deployment lifecycle; Volcano remains the physical-device allocator."""

import datetime
import json
import math
import os
import re
import ssl
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path


NPU = "huawei.com/Ascend910"


def quantity(value):
    match = re.fullmatch(r"([0-9.]+)([a-zA-Z]*)", str(value))
    if not match:
        raise ValueError(f"Unsupported Kubernetes quantity: {value}")
    number, suffix = match.groups()
    factors = {"": 1, "m": .001, "Ki": 1024, "Mi": 1024**2,
               "Gi": 1024**3, "Ti": 1024**4, "K": 1000,
               "M": 1000**2, "G": 1000**3, "T": 1000**4}
    return float(number) * factors[suffix]


def pod_requests(spec):
    total = {"cpu": 0., "memory": 0., NPU: 0.}
    for container in spec["containers"]:
        for key in total:
            resources = container.get("resources", {})
            total[key] += quantity(resources.get("requests", {}).get(
                key, resources.get("limits", {}).get(key, 0)))
    # Account for restartable init containers as sidecars, not ordinary init maxima.
    sidecars = dict.fromkeys(total, 0.)
    peak = total.copy()
    for container in spec.get("initContainers", []):
        requests = container.get("resources", {}).get("requests", {})
        for key in total:
            amount = quantity(requests.get(key, 0))
            if container.get("restartPolicy") == "Always":
                sidecars[key] += amount
                peak[key] = max(peak[key], sidecars[key])
            else:
                peak[key] = max(peak[key], sidecars[key] + amount)
    for key in total:
        total[key] = max(total[key] + sidecars[key], peak[key])
        total[key] += quantity(spec.get("overhead", {}).get(key, 0))
    return total


class KubernetesAPI:
    def __init__(self):
        self.base = "https://kubernetes.default.svc"
        self.ca = ssl.create_default_context(
            cafile="/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")

    def call(self, method, path, body=None):
        token = Path("/var/run/secrets/kubernetes.io/serviceaccount/token").read_text().strip()
        headers = {"Authorization": f"Bearer {token}"}
        if body is not None:
            headers["Content-Type"] = (
                "application/merge-patch+json" if method == "PATCH" else "application/json")
        request = urllib.request.Request(
            self.base + path, method=method, headers=headers,
            data=json.dumps(body).encode() if body is not None else None)
        # Never route Kubernetes control-plane traffic through an installation proxy.
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=self.ca))
        with opener.open(request, timeout=15) as response:
            return json.loads(response.read())


class WorkerLifecycle:
    def __init__(self, owner, namespace, mineru, qwen, api=None):
        self.api = api or KubernetesAPI()
        self.owner = owner
        self.namespace = namespace
        self.names = {"mineru": mineru, "qwen": qwen}
        self.targets = {"mineru": 0, "qwen": 0}
        self.maximum = {"mineru": 2, "qwen": 6}
        self.slots = {r: [name] for r, name in self.names.items()}
        self.replicas = {name: 0 for name in self.names.values()}
        self.lease_path = f"/apis/coordination.k8s.io/v1/namespaces/{namespace}/leases/k12-npu-pipeline"
        self.lease = None
        self.failure = None
        self.stopped = threading.Event()
        self.thread = None
        self.lock = threading.RLock()

    def acquire(self):
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()
        lease = {"apiVersion": "coordination.k8s.io/v1", "kind": "Lease",
                 "metadata": {"name": "k12-npu-pipeline"},
                 "spec": {"holderIdentity": self.owner, "leaseDurationSeconds": 90,
                          "acquireTime": now, "renewTime": now}}
        # Existing leases, even expired ones, require audited recovery. Never steal resources.
        self.lease = self.api.call("POST", self.lease_path.rsplit("/", 1)[0], lease)
        try:
            for role in self.names:
                root = self.deployment(role)
                count = int(root.get("metadata", {}).get("annotations", {}).get(
                    "k12.ai/independent-worker-count", "1"))
                if count not in (1, self.maximum[role]):
                    raise RuntimeError(f"Invalid independent {role} Worker count")
                self.slots[role] = [self.names[role]] + [
                    f"{self.names[role]}-{i}" for i in range(1, count)]
                for name in self.slots[role]:
                    deployment = self.deployment(role, name)
                    if deployment["spec"].get("replicas", 0):
                        raise RuntimeError(f"{name} Deployment already has replicas; refusing to adopt")
                    self.replicas[name] = 0
                    spec = deployment["spec"]["template"]["spec"]
                    annotations = deployment["spec"]["template"]["metadata"].get("annotations", {})
                    if annotations.get(NPU):
                        raise RuntimeError(f"{role} template still requests fixed devices")
                    if (spec.get("schedulerName") != "volcano" or
                        spec.get("nodeSelector", {}).get("accelerator-type") != "module-a3-16"):
                        raise RuntimeError(f"{role} template must use Volcano and the A3 selector")
                    if pod_requests(spec)[NPU] != 2:
                        raise RuntimeError(f"{role} Worker must request exactly two NPUs")
                    if pod_requests(spec) != pod_requests(root["spec"]["template"]["spec"]):
                        raise RuntimeError(f"{name} Worker cost differs from its role template")
                    if role == "mineru" and pod_requests(spec)["cpu"] < 64:
                        raise RuntimeError("MinerU Worker needs a 64-CPU request for its two actors")
            if self.owned_pods():
                raise RuntimeError("Previous worker Pods still exist; refusing to adopt or reuse them")
            self.thread = threading.Thread(target=self._heartbeat, daemon=True)
            self.thread.start()
        except Exception:
            self._delete_lease()
            raise

    def deployment(self, role, name=None):
        return self.api.call("GET", f"/apis/apps/v1/namespaces/{self.namespace}/deployments/{name or self.names[role]}")

    def owned_pods(self, role=None):
        names = {self.names[role]} if role else set(self.names.values())
        return [p for p in self.api.call("GET", "/api/v1/pods")["items"]
                if p["metadata"].get("namespace") == self.namespace
                and p["metadata"].get("labels", {}).get("k12.ai/workload") in names]

    def wait_empty(self, role=None, timeout=180):
        deadline = time.monotonic() + timeout
        while self.owned_pods(role):
            if time.monotonic() >= deadline:
                raise TimeoutError("Worker Pods did not terminate; retaining ownership Lease")
            time.sleep(2)

    def check(self):
        if self.failure:
            raise RuntimeError(f"Worker lifecycle lease lost: {self.failure}")

    def _heartbeat(self):
        while not self.stopped.wait(20):
            try:
                with self.lock:
                    lease = self.api.call("GET", self.lease_path)
                    if lease["spec"]["holderIdentity"] != self.owner:
                        raise RuntimeError("Lease holder changed")
                    lease["spec"]["renewTime"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
                    self.lease = self.api.call("PUT", self.lease_path, lease)
            except Exception as exc:
                self.failure = type(exc).__name__
                return

    def resize(self, role, desired):
        with self.lock:
            self.check()
            if not self.lease:
                raise RuntimeError("Lifecycle lease must be acquired before scaling")
            nodes = self.api.call("GET", "/api/v1/nodes?labelSelector=accelerator-type%3Dmodule-a3-16")["items"]
            nodes = [n for n in nodes if not n["spec"].get("unschedulable") and
                     any(c["type"] == "Ready" and c["status"] == "True"
                         for c in n["status"].get("conditions", []))]
            costs = {r: pod_requests(self.deployment(r)["spec"]["template"]["spec"])
                     for r in self.names}
            pods = self.api.call("GET", "/api/v1/pods")["items"]
            other_role = "qwen" if role == "mineru" else "mineru"
            total_slots = 0
            for node in nodes:
                free = {k: quantity(node["status"]["allocatable"].get(k, 0)) for k in costs[role]}
                for pod in pods:
                    if pod["status"]["phase"] in ("Succeeded", "Failed"):
                        continue
                    if pod["spec"].get("nodeName") != node["metadata"]["name"]:
                        continue
                    own = (pod["metadata"]["namespace"] == self.namespace and
                           pod["metadata"].get("labels", {}).get("k12.ai/workload") in self.names.values())
                    if own:
                        continue
                    requests = pod_requests(pod["spec"])
                    for k in free:
                        free[k] -= requests[k]
                # There is one A3 in the current environment. Reserve all other-role targets
                # on every eligible node conservatively if an operator adds more nodes later.
                for k in free:
                    free[k] -= costs[other_role][k] * self.targets[other_role]
                free["memory"] -= quantity(os.environ.get("K12_A3_MEMORY_RESERVE", "64Gi"))
                slots = min(math.floor(max(0, free[k]) / v)
                            for k, v in costs[role].items() if v)
                total_slots += slots
            target = min(self.maximum[role], max(0, desired), total_slots)
            # Never evict busy replicas because another workload arrived. Explicit
            # downscaling is only requested by the driver after its actors drain.
            if desired >= self.targets[role]:
                target = max(self.targets[role], target)
            if target != self.targets[role]:
                current = self.api.call("GET", self.lease_path)
                if current["spec"]["holderIdentity"] != self.owner:
                    raise RuntimeError("Lease no longer owned; refusing to scale")
                self.lease = current
                names = self.slots[role]
                plan = [(name, int(i < target)) for i, name in enumerate(names)]
                if len(names) == 1:
                    plan = [(names[0], target)]
                if target < self.targets[role]:
                    plan.reverse()
                for name, replicas in plan:
                    if self.replicas[name] == replicas:
                        continue
                    current = self.api.call("GET", self.lease_path)
                    if current["spec"]["holderIdentity"] != self.owner:
                        raise RuntimeError("Lease no longer owned; refusing to scale")
                    self.lease = current
                    self.api.call("PATCH", f"/apis/apps/v1/namespaces/{self.namespace}/deployments/{name}/scale",
                                  {"spec": {"replicas": replicas}})
                    self.replicas[name] = replicas
                    self.targets[role] = sum(self.replicas[n] for n in names)
            return target

    def _delete_lease(self):
        if self.lease:
            preconditions = {"uid": self.lease["metadata"]["uid"]}
            if self.lease["metadata"].get("resourceVersion"):
                preconditions["resourceVersion"] = self.lease["metadata"]["resourceVersion"]
            self.api.call("DELETE", self.lease_path, {
                "apiVersion": "v1", "kind": "DeleteOptions",
                "preconditions": preconditions})
            self.lease = None

    def close(self):
        self.stopped.set()
        if self.thread:
            self.thread.join(timeout=20)
        with self.lock:
            if self.lease:
                current = self.api.call("GET", self.lease_path)
                if current["spec"]["holderIdentity"] != self.owner:
                    raise RuntimeError("Lease no longer owned; refusing cleanup")
                self.lease = current
                # A failed heartbeat need not strand resources when ownership can
                # still be verified freshly. Never clear a changed-holder error.
                self.failure = None
                for role in self.names:
                    self.resize(role, 0)
                self.wait_empty()
                self._delete_lease()
