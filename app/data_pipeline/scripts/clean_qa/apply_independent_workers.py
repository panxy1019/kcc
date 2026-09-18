#!/usr/bin/env python3
"""Idle-only migration to one Volcano scheduling group per TP1 Worker."""
import argparse
import copy
import json
import os
import subprocess
import urllib.request
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--namespace", default="k12")
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--backup", type=Path, required=True)
    parser.add_argument("--dagster-url", default="http://127.0.0.1:30080")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    kubectl = ["/usr/local/bin/k3s", "kubectl", "-n", args.namespace]

    def get(kind):
        return json.loads(subprocess.check_output(kubectl + ["get", kind, "-o", "json"]))

    query = "{runsOrError(filter:{statuses:[STARTED,STARTING,QUEUED,CANCELING]}){__typename ... on Runs{results{runId}}}}"
    request = urllib.request.Request(args.dagster_url + "/graphql",
        data=json.dumps({"query": query}).encode(), headers={"Content-Type": "application/json"})
    result = json.load(urllib.request.urlopen(request, timeout=20))
    assert not result.get("errors") and not result["data"]["runsOrError"]["results"], "Dagster is busy"
    assert not any(x["metadata"]["name"] == "k12-npu-pipeline" for x in get("leases")["items"]), "Lease exists"
    names = [args.prefix + "-mineru", args.prefix + "-qwen"]
    pods = get("pods")["items"]
    assert not any(p["metadata"].get("labels", {}).get("k12.ai/workload") in names for p in pods), "Worker Pods exist"
    head = next(p for p in pods if p["metadata"].get("labels", {}).get("ray.io/node-type") == "head"
                and p["metadata"]["name"].startswith(args.prefix))
    check = "import urllib.request,json; d=json.load(urllib.request.urlopen('http://127.0.0.1:8265/api/jobs/')); assert not any(j['status'] in ('PENDING','RUNNING') for j in d), 'Ray is busy'"
    subprocess.run(kubectl + ["exec", head["metadata"]["name"], "--", "python3", "-c", check], check=True)
    deployments = {d["metadata"]["name"]: d for d in get("deployments")["items"]}
    roles = get("roles")["items"]
    role = next(r for r in roles if r["metadata"]["name"] == args.prefix + "-lifecycle")
    originals = [deployments[n] for n in names] + [role]
    objects = []
    scale_names = []
    for name, count in zip(names, (2, 6)):
        root = deployments[name]
        assert root["spec"].get("replicas", 0) == 0, "Deployment is not idle"
        assert root["spec"]["template"]["spec"]["schedulerName"] == "volcano"
        for slot in range(count):
            d = copy.deepcopy(root)
            d.pop("status", None)
            d["metadata"] = {"name": name if slot == 0 else f"{name}-{slot}",
                "namespace": args.namespace, "labels": copy.deepcopy(root["metadata"].get("labels", {})),
                "annotations": {"k12.ai/independent-worker-count": str(count)}}
            model_name = "ray-worker" if name.endswith("-mineru") else "vllm-ascend"
            for container in d["spec"]["template"]["spec"]["containers"]:
                if container["name"] != model_name:
                    continue
                fields = {
                    "ASCEND_VISIBLE_DEVICES": "huawei.com/Ascend910",
                    "ASSIGNED_NPU_DEVICES": "huawei.com/Ascend910",
                    "ASSIGNED_NPU_REAL_DEVICES": "huawei.com/AscendReal",
                }
                env = [e for e in container.get("env", []) if e["name"] not in fields]
                env.extend({"name": key, "valueFrom": {"fieldRef": {
                    "fieldPath": f"metadata.annotations['{annotation}']"}}}
                    for key, annotation in fields.items())
                container["env"] = env
            if slot:
                assert d["metadata"]["name"] not in deployments, "Child Deployment already exists; audit before retry"
                for labels in [d["metadata"]["labels"], d["spec"]["selector"]["matchLabels"],
                               d["spec"]["template"]["metadata"]["labels"]]:
                    labels["app.kubernetes.io/component"] += f"-{slot}"
            objects.append(d)
            scale_names.append(d["metadata"]["name"])
    new_role = copy.deepcopy(role)
    new_role.pop("metadata")
    new_role["metadata"] = {"name": role["metadata"]["name"], "namespace": args.namespace}
    for rule in new_role["rules"]:
        if rule["resources"] == ["deployments/scale"]:
            rule["resourceNames"] = scale_names
    objects.append(new_role)
    body = json.dumps({"apiVersion": "v1", "kind": "List", "items": objects})
    subprocess.run(kubectl + ["apply", "--dry-run=server", "-f", "-"], input=body, text=True, check=True)
    print("Dry-run passed: 8 independent Deployments; 0 initial replicas; 2 NPU per Worker")
    if not args.apply:
        return
    args.backup.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(args.backup, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as file:
        json.dump(originals, file, indent=2)
    subprocess.run(kubectl + ["apply", "-f", "-"], input=body, text=True, check=True)


if __name__ == "__main__":
    main()
