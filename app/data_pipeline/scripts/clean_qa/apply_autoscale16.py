#!/usr/bin/env python3
"""Migrate idle standalone workers without redeploying Ray Head or the data lake."""
import argparse
import copy
import json
import pathlib
import shlex
import subprocess
import urllib.request

import yaml


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kubectl", default="kubectl")
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--rendered", required=True)
    parser.add_argument("--dagster-image", required=True)
    parser.add_argument("--ray-dashboard", required=True)
    parser.add_argument("--dagster-url", required=True)
    parser.add_argument("--backup-dir", required=True)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    kubectl = shlex.split(args.kubectl)

    def get(kind, name=None):
        command = [*kubectl, "-n", args.namespace, "get", kind]
        if name:
            command.append(name)
        return json.loads(subprocess.check_output(command + ["-o", "json"]))

    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(args.ray_dashboard.rstrip("/") + "/api/jobs/", timeout=15) as response:
        jobs = json.load(response)
    if any(j.get("status") in ("PENDING", "RUNNING") for j in jobs):
        raise RuntimeError("Active Ray jobs exist; refusing migration")
    query = '{runsOrError(filter:{statuses:[STARTED,STARTING,QUEUED,CANCELING]}){__typename ... on Runs{results{runId}}}}'
    request = urllib.request.Request(args.dagster_url.rstrip("/") + "/graphql",
                                     data=json.dumps({"query": query}).encode(),
                                     headers={"Content-Type": "application/json"})
    with opener.open(request, timeout=15) as response:
        result = json.load(response)
    runs = result.get("data", {}).get("runsOrError", {})
    if result.get("errors") or runs.get("__typename") != "Runs" or runs.get("results"):
        raise RuntimeError("Dagster active-run precheck did not pass")
    if any(l["metadata"]["name"] == "k12-npu-pipeline" for l in get("leases")["items"]):
        raise RuntimeError("An existing lifecycle lease needs audited recovery")
    heads = [p for p in get("pods")["items"]
             if p["metadata"].get("labels", {}).get("ray.io/node-type") == "head"]
    if len(heads) != 1 or not any(
            any("serviceAccountToken" in source for source in volume.get("projected", {}).get("sources", []))
            for volume in heads[0]["spec"].get("volumes", [])):
        raise RuntimeError("Ray Head requires a projected ServiceAccount token; apply the Head auth profile and controlled idle restart first")

    rendered = [d for d in yaml.safe_load_all(pathlib.Path(args.rendered).read_text()) if d]
    desired = {d["metadata"]["name"]: d for d in rendered if d["kind"] == "Deployment"}
    originals = []
    patches = []
    mineru = get("deployment", args.prefix + "-mineru")
    qwen = get("deployment", args.prefix + "-qwen")
    for original in (mineru, qwen):
        name = original["metadata"]["name"]
        if original["spec"].get("replicas", 0):
            raise RuntimeError(f"{name} is not scaled to zero")
        if any(p["metadata"].get("labels", {}).get("k12.ai/workload") == name
               for p in get("pods")["items"]):
            raise RuntimeError(f"{name} still has Pods, possibly terminating")
        target = desired[name]["spec"]["template"]["spec"]
        spec = copy.deepcopy(original["spec"]["template"]["spec"])
        spec["schedulerName"] = "volcano"
        spec["nodeSelector"]["accelerator-type"] = "module-a3-16"
        spec["terminationGracePeriodSeconds"] = 60
        for container in spec["containers"]:
            template = next(c for c in target["containers"] if c["name"] == container["name"])
            container["resources"] = template["resources"]
            if container["name"] == "ray-bridge":
                container["image"] = mineru["spec"]["template"]["spec"]["containers"][0]["image"]
            container["env"] = [e for e in container.get("env", [])
                                if e["name"] not in ("MINERU_PHYSICAL_DEVICES", "QWEN_ENDPOINT_SPECS", "ASSIGNED_NPU_DEVICES", "NPU_MAPPING_FILE")]
            container["env"].extend(e for e in template["env"] if e["name"] in ("ASSIGNED_NPU_DEVICES", "NPU_MAPPING_FILE"))
            if "qwen" in name:
                container["volumeMounts"] = [m for m in container["volumeMounts"] if m["name"] != "npu-runtime"]
                container["volumeMounts"].append({"name": "npu-runtime", "mountPath": "/tmp/npu-runtime"})
        if "qwen" in name:
            spec["volumes"] = [v for v in spec["volumes"] if v["name"] != "npu-runtime"]
            spec["volumes"].append({"name": "npu-runtime", "emptyDir": {}})
        patches.append((name, {"metadata": {"annotations": {"huawei.com/Ascend910": None}},
                               "spec": {"template": {"metadata": {"annotations": {
                                   "huawei.com/Ascend910": None, "predicate-time": None}}, "spec": spec}}}))
        originals.append(original)

    dagster_name = args.prefix + "-dagster"
    dagster = get("deployment", dagster_name)
    originals.append(dagster)
    containers = copy.deepcopy(dagster["spec"]["template"]["spec"]["containers"])
    for container in containers:
        container["image"] = args.dagster_image
        container["env"] = [e for e in container.get("env", []) if e["name"] != "K12_WORKER_DEPLOYMENT_PREFIX"]
        container["env"].append({"name": "K12_WORKER_DEPLOYMENT_PREFIX", "value": args.prefix})
    patches.append((dagster_name, {"spec": {"template": {"spec": {"containers": containers}}}}))
    service_account = dagster["spec"]["template"]["spec"]["serviceAccountName"]
    objects = []
    for document in rendered:
        if document["kind"] == "ConfigMap" and document["metadata"]["name"] in (
                args.prefix + "-mineru-launcher", args.prefix + "-qwen-launcher"):
            originals.append(get("configmap", document["metadata"]["name"]))
            objects.append(document)
        elif document["kind"] in ("Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding"):
            if "subjects" in document:
                document["subjects"][0]["name"] = service_account
            objects.append(document)
    backup = pathlib.Path(args.backup_dir)
    backup.mkdir(parents=True, exist_ok=True)
    path = backup / "originals.json"
    if path.exists():
        raise RuntimeError("Backup already exists; refusing to overwrite recovery evidence")
    path.write_text(json.dumps(originals, indent=2))
    path.chmod(0o600)
    manifest = json.dumps({"apiVersion": "v1", "kind": "List", "items": objects})
    subprocess.run([*kubectl, "apply", "--dry-run=server", "-f", "-"], input=manifest, text=True, check=True)
    for name, patch in patches:
        subprocess.run([*kubectl, "-n", args.namespace, "patch", "deployment", name,
                        "--type=merge", "--dry-run=server", "-p", json.dumps(patch)], check=True)
    if args.apply:
        subprocess.run([*kubectl, "apply", "-f", "-"], input=manifest, text=True, check=True)
        for name, patch in patches:
            subprocess.run([*kubectl, "-n", args.namespace, "patch", "deployment", name,
                            "--type=merge", "-p", json.dumps(patch)], check=True)
    print(json.dumps({"applied": args.apply, "workers_initial_replicas": 0,
                      "caps": {"mineru": 2, "qwen": 6}, "backup": str(path)}))


if __name__ == "__main__":
    main()
