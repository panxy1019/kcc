#!/usr/bin/env python3
"""Read-only Kubernetes gates for the existing autoscale no-Judge pipeline."""

import argparse
import json
import re
import shlex
import subprocess
import sys


def preflight(kubectl, namespace, cluster_name, backend="deployments", prefix="k12-platform-cpu-k12-clean-qa-pipeline"):
    def get(*args):
        result = subprocess.run(
            [*kubectl, *args, "-o", "json"],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
        return json.loads(result.stdout)

    nodes = get("get", "nodes", "-l", "accelerator-type=module-a3-16")
    cluster = get("-n", namespace, "get", "raycluster", cluster_name)
    pods = get("-n", namespace, "get", "pods")
    deployments = get("-n", namespace, "get", "deployments")
    blockers = []
    warnings = []
    mismatches = []
    capacity = sum(
        int(node["status"]["allocatable"].get("huawei.com/Ascend910", "0"))
        for node in nodes["items"]
    )
    if capacity < 16:
        blockers.append(f"A3-labelled nodes offer only {capacity} NPU resources")
    if backend == "kuberay" and not cluster["spec"].get("enableInTreeAutoscaling", False):
        blockers.append("RayCluster enableInTreeAutoscaling is false")

    groups = cluster["spec"].get("workerGroupSpecs", [])
    mineru_groups = []
    qa_groups = []
    for group in groups:
        resources = group.get("rayStartParams", {}).get("resources", "{}")
        # KubeRay may preserve shell quoting around the structured JSON value.
        try:
            while isinstance(resources, str):
                resources = json.loads(resources.strip("'"))
        except (ValueError, AttributeError):
            blockers.append(f"Unparseable Ray resources in {group['groupName']}")
            continue
        if not isinstance(resources, dict):
            blockers.append(f"Ray resources are not a mapping in {group['groupName']}")
            continue
        if resources.get("MINERU_NPU", 0) >= 2:
            mineru_groups.append(group["groupName"])
        if resources.get("qa_vllm_npu", 0) >= 2:
            qa_groups.append(group["groupName"])
        if resources.get("MINERU_NPU", 0) or resources.get("qa_vllm_npu", 0):
            spec = group["template"]["spec"]
            if spec.get("schedulerName") != "volcano":
                blockers.append(f"{group['groupName']} does not use Volcano")
            if spec.get("nodeSelector", {}).get("accelerator-type") != "module-a3-16":
                blockers.append(f"{group['groupName']} lacks the A3 selector")
    if backend == "kuberay" and not mineru_groups:
        blockers.append("No autoscalable MINERU_NPU Worker Group exists")
    if backend == "kuberay" and not qa_groups:
        blockers.append("No autoscalable qa_vllm_npu Worker Group exists")

    if backend == "deployments":
        if mineru_groups or qa_groups:
            blockers.append("Deployment lifecycle must not coexist with KubeRay NPU groups")
        by_name = {d["metadata"]["name"]: d for d in deployments["items"]}
        for role in ("mineru", "qwen"):
            name = prefix + "-" + role
            deployment = by_name.get(name)
            if deployment is None:
                blockers.append(f"Missing {name}")
                continue
            template = deployment["spec"]["template"]
            spec = template["spec"]
            if deployment["spec"].get("replicas", 0):
                blockers.append(f"{name} is already running; lifecycle will not adopt it")
            if template["metadata"].get("annotations", {}).get("huawei.com/Ascend910"):
                blockers.append(f"{name} still pins physical devices")
            if spec.get("schedulerName") != "volcano" or spec.get("nodeSelector", {}).get("accelerator-type") != "module-a3-16":
                blockers.append(f"{name} must use Volcano and A3 selector")
            npu = sum(int(c.get("resources", {}).get("requests", {}).get("huawei.com/Ascend910", 0)) for c in spec["containers"])
            if npu != 2:
                blockers.append(f"{name} must request exactly two NPUs")
            env = {e["name"]: e for c in spec["containers"] for e in c.get("env", [])}
            if "ASSIGNED_NPU_DEVICES" not in env or "NPU_MAPPING_FILE" not in env:
                blockers.append(f"{name} lacks dynamic allocation mapping")
        leases = get("-n", namespace, "get", "leases")
        if any(l["metadata"]["name"] == "k12-npu-pipeline" for l in leases["items"]):
            blockers.append("Lifecycle lease exists; inspect its owner before starting another run")

    for deployment in deployments["items"]:
        name = deployment["metadata"]["name"]
        if not name.endswith("-mineru") or not deployment["spec"].get("replicas"):
            continue
        template = deployment["spec"]["template"]
        requested = set()
        for container in template["spec"]["containers"]:
            for env in container.get("env", []):
                if env["name"] == "MINERU_PHYSICAL_DEVICES":
                    requested.update(int(x) for x in env.get("value", "").split(",") if x)
        for pod in pods["items"]:
            if not pod["metadata"]["name"].startswith(name + "-"):
                continue
            annotation = pod["metadata"].get("annotations", {}).get("huawei.com/Ascend910", "")
            assigned = set(int(x) for x in re.findall(r"Ascend910-(\d+)", annotation))
            if requested and assigned and requested != assigned:
                mismatches.append({
                    "pod_name": pod["metadata"]["name"],
                    "scheduler_assigned": sorted(assigned),
                    "application_requested": sorted(requested),
                })
    if mismatches:
        blockers.append("MinerU runtime device IDs disagree with Volcano allocation")
    warnings.append("Read-only template gate; model startup and physical binding require live smoke validation")
    return {
        "status": "blocked" if blockers else "passed",
        "read_only": True,
        "backend": backend,
        "raycluster": cluster_name,
        "a3_npu_capacity": capacity,
        "mineru_groups": mineru_groups,
        "qa_groups": qa_groups,
        "device_mismatches": mismatches,
        "blockers": blockers,
        "warnings": warnings,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kubectl", default="kubectl", help="Example: 'k3s kubectl'")
    parser.add_argument("--namespace", default="k12")
    parser.add_argument("--backend", choices=["deployments", "kuberay"], default="deployments")
    parser.add_argument("--deployment-prefix", default="k12-platform-cpu-k12-clean-qa-pipeline")
    parser.add_argument(
        "--raycluster", default="k12-platform-cpu-k12-clean-qa-pipeline-k12-clean-qa"
    )
    args = parser.parse_args()
    try:
        result = preflight(shlex.split(args.kubectl), args.namespace, args.raycluster,
                           args.backend, args.deployment_prefix)
    except (OSError, subprocess.SubprocessError, ValueError, KeyError) as exc:
        result = {"status": "blocked", "read_only": True, "error": str(exc)}
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    sys.exit(main())
