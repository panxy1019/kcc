from __future__ import annotations

import argparse
import json
import math
import os
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import ray
from ray.util.placement_group import placement_group, remove_placement_group

from clean_qa.k12_clean_qa_pipeline.autoscale_nojudge.qwen_pool import (
    QwenPoolCoordinator,
    QwenTP1Endpoint,
)
from clean_qa.k12_clean_qa_pipeline.common.atomic_writer import atomic_write_json
from clean_qa.k12_clean_qa_pipeline.common.manifests import document_artifacts
from clean_qa.k12_clean_qa_pipeline.common.minio_client import ObjectStore
from clean_qa.k12_clean_qa_pipeline.common.progress import utc_now
from clean_qa.k12_clean_qa_pipeline.common.hashing import sha256_bytes
from clean_qa.k12_clean_qa_pipeline.stage1_clean.driver import process_document_remote
from clean_qa.k12_clean_qa_pipeline.stage2_qa.core import process_document as process_stage2
from runtime.mineru34_hybrid_lake.hybrid_lake_ray_job import HybridLakeActor
from .lifecycle import WorkerLifecycle

EVENT_LOCK = threading.RLock()


def emit_event(
    store: ObjectStore,
    args: argparse.Namespace,
    events: list[dict[str, Any]],
    component: str,
    event: str,
    **details: Any,
) -> None:
    row = {
        "timestamp": utc_now(),
        "epoch_seconds": time.time(),
        "component": component,
        "event": event,
        **details,
    }
    with EVENT_LOCK:
        events.append(row)
        atomic_write_json(
            store,
            args.output_bucket,
            f"{args.output_prefix.rstrip('/')}/_AUTOSCALING_EVENTS.json",
            list(events),
        )
    print("AUTOSCALE_EVENT " + json.dumps(row, ensure_ascii=False), flush=True)


class QAPoolManager:
    def __init__(
        self,
        store: ObjectStore,
        args: argparse.Namespace,
        events: list[dict[str, Any]],
        lifecycle: WorkerLifecycle,
    ) -> None:
        self.store = store
        self.args = args
        self.events = events
        self.lifecycle = lifecycle
        self.pool = QwenPoolCoordinator.remote(args.worker_start_timeout_seconds)
        self.placement_groups: list[Any] = []
        self.endpoints: list[Any] = []
        self.created_at: list[float] = []
        self.pod_metadata: dict[int, dict[str, Any]] = {}
        self.startup_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="qa-startup")
        self.startup_stop = threading.Event()
        self.startup_future = None
        self.requested = 0
        self.workload = 0
        self.next_attempt = 0.
        self.capacity_requested_at = None

    def request_capacity(self, desired: int, workload: int) -> None:
        if self.capacity_requested_at is None:
            self.capacity_requested_at = time.monotonic()
        self.requested = max(self.requested, desired)
        self.workload = workload
        self.tick()

    def tick(self) -> None:
        if self.startup_future is not None:
            if not self.startup_future.done():
                return
            self.startup_future.result()
            self.startup_future = None
        if (self.requested and not self.pod_count and self.capacity_requested_at is not None
                and time.monotonic() - self.capacity_requested_at > self.args.worker_start_timeout_seconds):
            raise TimeoutError("No A3 capacity became available for a Qwen Worker")
        if self.requested > self.pod_count and time.monotonic() >= self.next_attempt:
            self.next_attempt = time.monotonic() + 30
            self.startup_future = self.startup_pool.submit(self.ensure, self.requested, self.workload)

    def wait_startup(self, references):
        pending = list(references)
        values = {}
        deadline = time.monotonic() + self.args.worker_start_timeout_seconds
        while pending:
            self.lifecycle.check()
            if self.startup_stop.is_set():
                raise RuntimeError("QA startup cancelled by driver shutdown")
            if time.monotonic() >= deadline:
                raise TimeoutError("QA Worker startup timed out")
            ready, pending = ray.wait(pending, num_returns=1, timeout=2)
            for reference in ready:
                values[reference] = ray.get(reference, timeout=5)
        return [values[reference] for reference in references]

    @property
    def pod_count(self) -> int:
        return len(self.placement_groups)

    def ensure(self, desired: int, workload: int) -> None:
        desired = max(self.pod_count, min(self.args.qa_max_pods, desired))
        desired = self.lifecycle.resize("qwen", desired)
        emit_event(
            self.store,
            self.args,
            self.events,
            "qa_scaling_controller",
            "decision",
            pending_blocks=workload,
            inflight_requests=0,
            capacity_per_pod=(
                self.args.qa_actors_per_pod
                * self.args.generation_max_inflight_per_actor
            ),
            current_pods=self.pod_count,
            desired_pods=desired,
            decision=(
                "scale_up"
                if desired > self.pod_count
                else "hold"
                if desired == self.pod_count
                else "defer_scale_down"
            ),
        )
        new_groups: list[tuple[int, Any, float]] = []
        for index in range(self.pod_count, desired):
            requested_at = time.time()
            pg = placement_group(
                [
                    {"CPU": 1, "qa_vllm_npu": 1},
                    {"CPU": 1, "qa_vllm_npu": 1},
                ],
                strategy="STRICT_PACK",
                name=f"{self.args.ray_job_id}-qa-pg-{index}",
            )
            emit_event(
                self.store,
                self.args,
                self.events,
                "qa_scaling_controller",
                "pod_requested",
                pod_index=index,
                requested_at=requested_at,
            )
            new_groups.append((index, pg, requested_at))
            # Register before health checks so failed startup cannot leak reservations.
            self.placement_groups.append(pg)
            self.created_at.append(requested_at)
        if not new_groups:
            return

        self.wait_startup([pg.ready() for _, pg, _ in new_groups])
        scheduled_at = time.time()
        new_endpoints: list[Any] = []
        endpoint_groups: list[tuple[int, Any, float, list[Any]]] = []
        for index, pg, requested_at in new_groups:
            chip_ids = [-1, -1]
            endpoints = [
                QwenTP1Endpoint.options(
                    placement_group=pg,
                    placement_group_bundle_index=bundle_index,
                    name=(
                        f"{self.args.ray_job_id}-qa-{index}-"
                        f"{bundle_index}"
                    ),
                    lifetime="non_detached",
                ).remote(
                    f"qa-pod-{index}-actor-{bundle_index}",
                    8000 + bundle_index,
                    self.args.qwen_model,
                    self.args.generation_max_inflight_per_actor,
                    self.args.qwen_timeout_seconds,
                    self.args.qwen_max_retries,
                    index,
                    chip_ids[bundle_index],
                )
                for bundle_index in range(2)
            ]
            for bundle_index, endpoint in enumerate(endpoints):
                emit_event(
                    self.store,
                    self.args,
                    self.events,
                    "qa_serve",
                    "requested",
                    pod_index=index,
                    serve_id=f"qa-pod-{index}-actor-{bundle_index}",
                    actor_id=str(endpoint._actor_id),
                    chip_id=chip_ids[bundle_index],
                )
            new_endpoints.extend(endpoints)
            self.endpoints.extend(endpoints)
            endpoint_groups.append((index, pg, requested_at, endpoints))

        health = self.wait_startup([endpoint.health.remote() for endpoint in new_endpoints])
        if not all(row.get("healthy") for row in health):
            raise RuntimeError(f"Qwen TP1 endpoints failed health: {health}")
        endpoint_ids = [row["endpoint_id"] for row in health]
        ray.get(self.pool.add_endpoints.remote(new_endpoints, endpoint_ids))

        health_by_actor = {
            str(endpoint._actor_id): row
            for endpoint, row in zip(new_endpoints, health)
        }
        for index, pg, requested_at, endpoints in endpoint_groups:
            group_health = [
                health_by_actor[str(endpoint._actor_id)]
                for endpoint in endpoints
            ]
            worker_group = str(group_health[0]["worker_group"])
            pod_name = str(group_health[0]["pod_name"])
            self.pod_metadata[index] = {
                "worker_group": worker_group,
                "pod_name": pod_name,
                "chip_ids": sorted(
                    int(row["chip_id"]) for row in group_health
                ),
            }
            emit_event(
                self.store,
                self.args,
                self.events,
                "qa_scaling_controller",
                "pod_ready",
                pod_index=index,
                scheduled_at=scheduled_at,
                model_ready_at=time.time(),
                startup_seconds=round(time.time() - requested_at, 3),
                worker_group=worker_group,
                pod_name=pod_name,
                chip_ids=self.pod_metadata[index]["chip_ids"],
                endpoints=group_health,
            )
            for endpoint_health in group_health:
                emit_event(
                    self.store,
                    self.args,
                    self.events,
                    "qa_serve",
                    "ready",
                    **endpoint_health,
                )

    def snapshot(self) -> dict[str, Any]:
        return ray.get(self.pool.snapshot.remote(), timeout=20)

    def close(self) -> None:
        self.startup_stop.set()
        self.startup_pool.shutdown(wait=True, cancel_futures=True)
        try:
            endpoint_snapshots = (
                ray.get(
                    [
                        endpoint.snapshot.remote()
                        for endpoint in self.endpoints
                    ],
                    timeout=10,
                )
                if self.endpoints
                else []
            )
        except Exception as exc:
            print(
                f"observability snapshot failed during QA cleanup: {exc!r}",
                flush=True,
            )
            endpoint_snapshots = [
                {
                    "pod_index": index // 2,
                    "pod_name": "unknown",
                    "serve_id": (
                        f"qa-pod-{index // 2}-actor-{index % 2}"
                    ),
                    "actor_id": str(endpoint._actor_id),
                    "chip_id": -1,
                }
                for index, endpoint in enumerate(self.endpoints)
            ]
        for snapshot in endpoint_snapshots:
            emit_event(
                self.store,
                self.args,
                self.events,
                "qa_serve",
                "draining",
                **snapshot,
            )
        for index in range(len(self.placement_groups)):
            metadata = self.pod_metadata.get(index, {})
            emit_event(
                self.store,
                self.args,
                self.events,
                "qa_scaling_controller",
                "pod_draining",
                pod_index=index,
                **metadata,
            )
        for endpoint, snapshot in zip(self.endpoints, endpoint_snapshots):
            ray.kill(endpoint, no_restart=True)
            emit_event(
                self.store,
                self.args,
                self.events,
                "qa_serve",
                "released",
                pod_index=snapshot["pod_index"],
                pod_name=snapshot["pod_name"],
                worker_group=snapshot.get("worker_group", "unknown"),
                serve_id=snapshot["serve_id"],
                actor_id=snapshot["actor_id"],
                chip_id=snapshot["chip_id"],
                port=snapshot.get("port"),
            )
        for index, pg in reversed(
            list(enumerate(self.placement_groups))
        ):
            remove_placement_group(pg)
        self.lifecycle.resize("qwen", 0)
        self.lifecycle.wait_empty("qwen")
        for index in reversed(range(len(self.placement_groups))):
            metadata = self.pod_metadata.get(index, {})
            emit_event(
                self.store,
                self.args,
                self.events,
                "qa_scaling_controller",
                "pod_released",
                pod_index=index,
                **metadata,
            )
        emit_event(
            self.store,
            self.args,
            self.events,
            "qa_scaling_controller",
            "all_resources_released",
            stopped_at=time.time(),
            released_pods=len(self.placement_groups),
            released_actors=len(self.endpoints),
        )


def create_mineru_pool(
    args: argparse.Namespace,
    store: ObjectStore,
    events: list[dict[str, Any]],
    lifecycle: WorkerLifecycle,
    groups: list[Any],
    actors: dict[str, Any],
    document_count: int,
) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    requested_at = time.time()
    desired = min(args.mineru_max_workers, max(1, math.ceil(document_count / 8)))
    count = lifecycle.resize("mineru", desired)
    if count == 0:
        raise RuntimeError("No A3 capacity for one dual-device MinerU Worker")
    for pod_index in range(count):
        pg = placement_group(
            [
                {"CPU": 32, "NPU": 1, "MINERU_NPU": 1},
                {"CPU": 32, "NPU": 1, "MINERU_NPU": 1},
            ],
            strategy="STRICT_PACK",
            name=f"{args.ray_job_id}-mineru-pg-{pod_index}",
        )
        groups.append(pg)
        emit_event(
            store,
            args,
            events,
            "mineru_resource_manager",
            "pod_requested",
            requested_at=requested_at,
            pod_index=pod_index,
        )
        ray.get(pg.ready(), timeout=args.worker_start_timeout_seconds)
        for index in range(2):
            service = "ABCD"[pod_index * 2 + index]
            actors[service] = HybridLakeActor.options(
                placement_group=pg, placement_group_bundle_index=index,
                name=f"{args.ray_job_id}-mineru-{service.lower()}",
                lifetime="non_detached",
            ).remote(service, None, f"http://127.0.0.1:{30001 + index}",
                     list(range(index * 32, (index + 1) * 32)))
    for service, actor in actors.items():
        emit_event(
            store,
            args,
            events,
            "mineru_serve",
            "requested",
            serve_id=f"mineru-serve-{service.lower()}",
            actor_id=str(actor._actor_id),
            chip_id=-1,
        )
    health = ray.get(
        [actor.health.remote() for actor in actors.values()],
        timeout=args.worker_start_timeout_seconds,
    )
    node_names = {
        str(node["NodeID"]): str(node.get("NodeManagerHostname", "unknown"))
        for node in ray.nodes()
    }
    resources: dict[str, dict[str, Any]] = {}
    for row in health:
        service = str(row["service"])
        resource = {
            **row,
            "pod_name": node_names.get(str(row.get("node_id")), "unknown"),
            "serve_id": f"mineru-serve-{service.lower()}",
            "actor_id": str(actors[service]._actor_id),
            "chip_id": int(row["physical_id"]),
            "pod_index": "ABCD".index(service) // 2,
            "lifecycle": "ready",
        }
        resources[service] = resource
    emit_event(
        store,
        args,
        events,
        "mineru_resource_manager",
        "pod_ready",
        model_ready_at=time.time(),
        startup_seconds=round(time.time() - requested_at, 3),
        pod_name=next(iter(resources.values()))["pod_name"],
        actors=list(resources.values()),
    )
    for pod_index in range(count):
        rows = [r for r in resources.values() if r["pod_index"] == pod_index]
        emit_event(store, args, events, "mineru_worker", "pod_ready",
                   pod_index=pod_index, pod_name=rows[0]["pod_name"], actors=rows)
    for resource in resources.values():
        emit_event(
            store,
            args,
            events,
            "mineru_serve",
            "ready",
            **resource,
        )
    return actors, resources


def assign_services(documents: list[dict[str, Any]], services=("A", "B")) -> dict[str, deque]:
    queues = {service: deque() for service in services}
    load = {service: 0 for service in services}
    for document in sorted(
        documents,
        key=lambda row: int(row.get("estimated_page_count", 1)),
        reverse=True,
    ):
        service = min(load, key=load.get)
        queues[service].append(document)
        load[service] += int(document.get("estimated_page_count", 1))
    return queues


def count_stage1_workload(
    store: ObjectStore,
    bucket: str,
    prefix: str,
    document_id: str,
    maximum: int,
) -> int:
    body = store.read_bytes(
        bucket,
        f"{prefix.rstrip('/')}/{document_id}/blocks.jsonl",
    )
    blocks = sum(1 for line in body.splitlines() if line.strip())
    return min(maximum, max(1, blocks))


@ray.remote(num_cpus=1, max_retries=0)
def validate_reused_stage1(bucket, prefix, document):
    store = ObjectStore()
    root = f"{prefix.rstrip('/')}/{document['document_id']}"
    marker = store.read_json(bucket, root + "/_SUCCESS.json")
    if marker.get("document_id") != document["document_id"] or marker.get("source_etag") != document["etag"]:
        raise RuntimeError("Reused Stage 1 input identity/ETag mismatch")
    hashes = marker.get("artifact_sha256", {})
    if not hashes or not {"blocks.jsonl", "clean.md", "exercises.jsonl"}.issubset(hashes):
        raise RuntimeError("Incomplete reused Stage 1 artifact contract")
    for name, expected in hashes.items():
        if name not in {"clean.md", "book_metadata.json", "blocks.jsonl", "exercises.jsonl", "image_manifest.jsonl", "quarantine.jsonl", "cleaning_report.json"}:
            raise RuntimeError("Unexpected reused Stage 1 artifact path")
        body = store.read_bytes(bucket, root + "/" + name)
        if sha256_bytes(body) != expected:
            raise RuntimeError(f"Reused Stage 1 SHA mismatch: {name}")
        if name.endswith(".jsonl"):
            for line in body.splitlines():
                if line.strip():
                    json.loads(line)
    if sha256_bytes(store.read_bytes(marker["source_bucket"], marker["source_markdown_key"])) != marker["source_sha256"]:
        raise RuntimeError("Original MinerU Markdown changed; refusing reuse")
    return {"status": "skipped", "metrics": marker.get("metrics", {}), "reused": True}


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser()
    result.add_argument("--manifest-bucket", required=True)
    result.add_argument("--manifest-key", required=True)
    result.add_argument("--input-bucket", required=True)
    result.add_argument("--mineru-bucket", required=True)
    result.add_argument("--mineru-prefix", required=True)
    result.add_argument("--output-bucket", required=True)
    result.add_argument("--stage1-prefix", required=True)
    result.add_argument("--output-prefix", required=True)
    result.add_argument("--ray-job-id", required=True)
    result.add_argument("--mineru-batch-size", type=int, default=4)
    result.add_argument("--mineru-max-workers", type=int, default=2)
    result.add_argument("--inference-slots", type=int, default=4)
    result.add_argument("--queue-size", type=int, default=8)
    result.add_argument("--pair-timeout-seconds", type=int, default=7200)
    result.add_argument("--worker-start-timeout-seconds", type=int, default=1800)
    result.add_argument("--qa-max-pods", type=int, default=6)
    result.add_argument("--qa-actors-per-pod", type=int, default=2)
    result.add_argument(
        "--generation-max-inflight-per-actor", type=int, default=8
    )
    result.add_argument("--qwen-model", default="qwen3.6-35b-a3b")
    result.add_argument("--qwen-timeout-seconds", type=int, default=180)
    result.add_argument("--qwen-max-retries", type=int, default=3)
    result.add_argument("--block-inflight", type=int, default=8)
    result.add_argument("--microbatch-size", type=int, default=2)
    result.add_argument("--max-blocks-per-document", type=int, default=0)
    result.add_argument("--merge-max-chars", type=int, default=3200)
    result.add_argument("--merge-max-blocks", type=int, default=8)
    result.add_argument("--chapter-max-units", type=int, default=12)
    result.add_argument("--document-max-units", type=int, default=48)
    result.add_argument("--resume", action="store_true")
    result.add_argument("--reuse-stage1", action="store_true")
    return result


def main() -> None:
    args = parser().parse_args()
    if args.mineru_batch_size != 4:
        raise ValueError("this reviewed Job requires mineru_batch_size=4")
    if not (1 <= args.mineru_max_workers <= 2 and 1 <= args.qa_max_pods <= 6):
        raise ValueError("Worker caps must be MinerU<=2, QA<=6")
    if args.qa_actors_per_pod != 2:
        raise ValueError("Each QA Worker must contain two TP1 endpoints")
    ray.init(address="auto")
    store = ObjectStore()
    documents = store.read_json(
        args.manifest_bucket, args.manifest_key
    )["documents"]
    started = time.time()
    events: list[dict[str, Any]] = []
    queued_at = time.time()
    states = {
        row["document_id"]: {
            "document_id": row["document_id"],
            "object_key": row["object_key"],
            "status": "pending",
            "history": [{"stage": "pending", "at": utc_now()}],
            "queued_at": queued_at,
            "stages": {},
        }
        for row in documents
    }
    active: dict[Any, dict[str, Any]] = {}
    results: dict[str, dict[str, Any]] = {}
    mineru_groups: list[Any] = []
    mineru_actors: dict[str, Any] = {}
    mineru_resources: dict[str, dict[str, Any]] = {}
    mineru_released = False
    prefix = os.environ.get("K12_WORKER_DEPLOYMENT_PREFIX", "k12-platform-cpu-k12-clean-qa-pipeline")
    lifecycle = WorkerLifecycle(args.ray_job_id, os.environ.get("QWEN_NAMESPACE", "k12"),
                                prefix + "-mineru", prefix + "-qwen")
    lifecycle.acquire()
    try:
        qa = QAPoolManager(store, args, events, lifecycle)
    except BaseException:
        lifecycle.close()
        raise
    qa_started = False
    qa_workload: dict[str, int] = {}
    qa_observation: dict[str, Any] = {}
    last_observation_write = 0.0

    def write_progress() -> None:
        atomic_write_json(
            store,
            args.output_bucket,
            f"{args.output_prefix.rstrip('/')}/_PROGRESS.json",
            {
                "updated_at": utc_now(),
                "documents": states,
                "qa_worker_pods_requested": qa.pod_count,
                "qa_worker_pods_ready": len(qa.pod_metadata),
                "qa_vllm_actors_ready": len(qa.endpoints),
                "resources": {
                    "mineru": list(mineru_resources.values()),
                    "qa": qa_observation,
                },
            },
        )

    def transition(document_id: str, status: str, **details: Any) -> None:
        states[document_id].update({"status": status, **details})
        states[document_id]["history"].append(
            {"stage": status, "at": utc_now()}
        )
        write_progress()

    def update_stage(
        document_id: str,
        stage: str,
        status: str,
        **details: Any,
    ) -> None:
        now = time.time()
        previous = states[document_id]["stages"].get(stage, {})
        states[document_id]["stages"][stage] = {
            **previous,
            "status": status,
            "started_at": previous.get("started_at", now),
            "updated_at": now,
            **details,
        }
        if status in {"completed", "failed"}:
            states[document_id]["stages"][stage]["completed_at"] = now
            states[document_id]["stages"][stage]["processing_time"] = round(
                now - states[document_id]["stages"][stage]["started_at"],
                3,
            )
        write_progress()

    def release_mineru_workers(reason: str) -> None:
        nonlocal mineru_actors, mineru_released
        if mineru_released:
            return
        pod_name = (
            next(iter(mineru_resources.values())).get("pod_name", "unknown")
            if mineru_resources
            else "unknown"
        )
        emit_event(
            store,
            args,
            events,
            "mineru_resource_manager",
            "pod_draining",
            pod_name=pod_name,
            reason=reason,
        )
        for service, actor in mineru_actors.items():
            resource = mineru_resources.get(service, {})
            emit_event(
                store,
                args,
                events,
                "mineru_serve",
                "draining",
                **resource,
            )
            ray.kill(actor, no_restart=True)
            emit_event(
                store,
                args,
                events,
                "mineru_serve",
                "released",
                **resource,
            )
            if resource:
                resource["lifecycle"] = "released"
        mineru_actors = {}
        for pg in mineru_groups:
            remove_placement_group(pg)
        mineru_groups.clear()
        lifecycle.resize("mineru", 0)
        lifecycle.wait_empty("mineru")
        emit_event(
            store,
            args,
            events,
            "mineru_resource_manager",
            "pod_released",
            pod_name=pod_name,
            reason=reason,
        )
        mineru_released = True
        emit_event(
            store,
            args,
            events,
            "mineru_resource_manager",
            "all_cleaning_resources_released",
            reason=reason,
            stopped_at=time.time(),
        )

    try:
        if args.reuse_stage1:
            if args.output_prefix.rstrip('/').startswith(args.stage1_prefix.rstrip('/') + '/') or args.output_prefix.rstrip('/') == args.stage1_prefix.rstrip('/'):
                raise ValueError("QA output must not overlap reused Stage 1 input")
            for document in documents:
                document_id = document["document_id"]
                update_stage(document_id, "mineru", "completed", reused=True)
                transition(document_id, "cleaning")
                update_stage(document_id, "cleaning", "busy", reused=True)
                ref = validate_reused_stage1.remote(args.output_bucket, args.stage1_prefix, document)
                active[ref] = {"stage": "cleaning", "document": document}
        else:
            (
                mineru_actors,
                mineru_resources,
            ) = create_mineru_pool(args, store, events, lifecycle, mineru_groups,
                               mineru_actors, len(documents))
        service_queues = assign_services(documents, tuple(mineru_actors)) if mineru_actors else {}
        routing_plan = []
        for service, queue in service_queues.items():
            resource = mineru_resources[service]
            routing_plan.extend(
                {
                    "document_id": document["document_id"],
                    "object_key": document["object_key"],
                    "estimated_page_count": int(
                        document.get("estimated_page_count", 1)
                    ),
                    "service": service,
                    "pod_name": resource["pod_name"],
                    "serve_id": resource["serve_id"],
                    "actor_id": resource["actor_id"],
                    "chip_id": resource["chip_id"],
                }
                for document in queue
            )
        atomic_write_json(
            store,
            args.output_bucket,
            f"{args.output_prefix.rstrip('/')}/_MINERU_ROUTING_PLAN.json",
            {
                "created_at": utc_now(),
                "documents": routing_plan,
            },
        )
        service_busy = {service: False for service in mineru_actors}

        def submit_mineru(service: str) -> None:
            if service_busy[service] or not service_queues[service]:
                return
            batch = [
                service_queues[service].popleft()
                for _ in range(
                    min(args.mineru_batch_size, len(service_queues[service]))
                )
            ]
            assignment_started_at = time.time()
            resource = mineru_resources[service]
            resource["lifecycle"] = "busy"
            resource["active_documents"] = [
                document["document_id"] for document in batch
            ]
            for document in batch:
                assignment = {
                    "pod_name": resource["pod_name"],
                    "serve_id": resource["serve_id"],
                    "actor_id": resource["actor_id"],
                    "chip_id": resource["chip_id"],
                    "queue_wait": round(
                        assignment_started_at
                        - states[document["document_id"]]["queued_at"],
                        3,
                    ),
                    "assigned_at": assignment_started_at,
                }
                transition(
                    document["document_id"],
                    "mineru",
                    service=service,
                    mineru_assignment=assignment,
                )
                update_stage(
                    document["document_id"],
                    "mineru",
                    "busy",
                    **assignment,
                )
            reference = mineru_actors[service].parse_pair.remote(
                batch,
                args.input_bucket,
                args.mineru_bucket,
                args.mineru_prefix,
                args.inference_slots,
                args.queue_size,
                args.pair_timeout_seconds,
            )
            active[reference] = {
                "stage": "mineru",
                "service": service,
                "documents": batch,
                "started_at": assignment_started_at,
            }
            service_busy[service] = True

        for service in mineru_actors:
            submit_mineru(service)
        while active:
            lifecycle.check()
            qa.tick()
            ready, _ = ray.wait(list(active), num_returns=1, timeout=2)
            if not ready:
                if qa_started and time.time() - last_observation_write >= 5:
                    try:
                        qa_observation = qa.snapshot()
                    except Exception as exc:
                        print(
                            "QA observability snapshot failed: "
                            f"{exc!r}",
                            flush=True,
                        )
                    last_observation_write = time.time()
                    write_progress()
                continue
            reference = ready[0]
            task = active.pop(reference)
            try:
                value = ray.get(reference)
            except Exception as exc:
                value = {"status": "failed", "error": repr(exc)}
            if task["stage"] == "mineru":
                service = task["service"]
                service_busy[service] = False
                mineru_resources[service]["lifecycle"] = "ready"
                mineru_resources[service]["active_documents"] = []
                rows = value if isinstance(value, list) else [value]
                by_id = {row.get("document_id"): row for row in rows}
                for document in task["documents"]:
                    document_id = document["document_id"]
                    row = by_id.get(document_id, {"status": "failed"})
                    if row.get("status") != "success":
                        update_stage(
                            document_id,
                            "mineru",
                            "failed",
                            error=row.get(
                                "error", "missing MinerU result"
                            ),
                        )
                        transition(
                            document_id,
                            "failed",
                            failed_stage="mineru",
                            error=row.get("error", "missing MinerU result"),
                        )
                        results[document_id] = states[document_id]
                        continue
                    update_stage(
                        document_id,
                        "mineru",
                        "completed",
                        page_count=row.get("page_count"),
                        image_count=row.get("image_count", 0),
                        service_batch_processing_time=round(
                            time.time() - task["started_at"], 3
                        ),
                    )
                    resolved = {
                        **document_artifacts(
                            store,
                            args.mineru_bucket,
                            args.mineru_prefix,
                            document_id,
                        ),
                        "document_id": document_id,
                        "source_bucket": args.mineru_bucket,
                        "source_prefix": args.mineru_prefix,
                        "source_etag": document.get("etag", ""),
                        "source_input": row.get("input", {}),
                        "page_count": row.get("page_count"),
                        "image_count": row.get("image_count", 0),
                    }
                    transition(document_id, "cleaning")
                    update_stage(document_id, "cleaning", "busy")
                    clean_ref = process_document_remote.remote(
                        resolved,
                        args.output_bucket,
                        args.stage1_prefix,
                        args.resume,
                    )
                    active[clean_ref] = {
                        "stage": "cleaning",
                        "document": document,
                        "started_at": time.time(),
                    }
                submit_mineru(service)
            elif task["stage"] == "cleaning":
                document = task["document"]
                document_id = document["document_id"]
                if value.get("status") not in {"success", "skipped"}:
                    update_stage(
                        document_id,
                        "cleaning",
                        "failed",
                        error=value.get("error"),
                    )
                    transition(
                        document_id,
                        "failed",
                        failed_stage="cleaning",
                        error=value.get("error"),
                    )
                    results[document_id] = states[document_id]
                    continue
                update_stage(
                    document_id,
                    "cleaning",
                    "completed",
                    result_status=value.get("status"),
                    metrics=value.get("metrics", {}),
                )
                workload = count_stage1_workload(
                    store,
                    args.output_bucket,
                    args.stage1_prefix,
                    document_id,
                    args.document_max_units,
                )
                qa_workload[document_id] = workload
                total_workload = sum(qa_workload.values())
                capacity = (
                    args.qa_actors_per_pod
                    * args.generation_max_inflight_per_actor
                )
                desired = min(
                    args.qa_max_pods,
                    max(1, math.ceil(total_workload / capacity)),
                )
                qa.request_capacity(desired, total_workload)
                qa_started = True
                try:
                    qa_observation = qa.snapshot()
                except Exception as exc:
                    print(
                        f"QA observability snapshot failed: {exc!r}",
                        flush=True,
                    )
                last_observation_write = time.time()
                transition(document_id, "qa")
                qa_ref = process_stage2.remote(
                    document_id,
                    args.output_bucket,
                    args.stage1_prefix,
                    args.output_bucket,
                    args.output_prefix,
                    qa.pool,
                    args.qwen_model,
                    args.block_inflight,
                    args.microbatch_size,
                    args.max_blocks_per_document,
                    args.merge_max_chars,
                    args.merge_max_blocks,
                    args.chapter_max_units,
                    args.document_max_units,
                    1,
                    args.resume,
                    False,
                    True,
                )
                active[qa_ref] = {
                    "stage": "qa",
                    "document": document,
                }
            elif task["stage"] == "qa":
                document_id = task["document"]["document_id"]
                qa_workload.pop(document_id, None)
                if value.get("status") not in {"success", "skipped"}:
                    transition(
                        document_id,
                        "failed",
                        failed_stage="qa",
                        error=value.get("error"),
                    )
                else:
                    transition(
                        document_id,
                        "success",
                        metrics=value.get("metrics", {}),
                        qwen_assignments=value.get(
                            "qwen_assignments", []
                        ),
                    )
                results[document_id] = states[document_id]

            if not any(
                row["status"] in {"pending", "mineru", "cleaning"}
                for row in states.values()
            ):
                release_mineru_workers("all_cleaning_outputs_emitted")

        qwen = qa.snapshot() if qa_started else {}
        failed = [
            row for row in states.values() if row["status"] != "success"
        ]
        summary = {
            "status": "success" if not failed else "partial",
            "created_at": utc_now(),
            "elapsed_seconds": round(time.time() - started, 3),
            "total_documents": len(documents),
            "success_documents": len(documents) - len(failed),
            "failed_documents": len(failed),
            "judge_enabled": False,
            "validation_status": "schema_valid_unjudged",
            "mineru_batch_size": args.mineru_batch_size,
            "qwen": qwen,
            "autoscaling_events": events,
            "results": list(states.values()),
        }
        atomic_write_json(
            store,
            args.output_bucket,
            f"{args.output_prefix.rstrip('/')}/_SUMMARY.json",
            summary,
        )
        if failed:
            raise RuntimeError(f"{len(failed)} documents failed")
    finally:
        for reference in active:
            try:
                ray.cancel(reference, force=False, recursive=True)
            except Exception as exc:
                print(f"Task cancellation failed: {exc!r}", flush=True)
        try:
            qa.close()
        finally:
            try:
                release_mineru_workers("driver_shutdown")
            finally:
                lifecycle.close()
        emit_event(
            store,
            args,
            events,
            "mineru_resource_manager",
            "all_resources_released",
            stopped_at=time.time(),
        )


if __name__ == "__main__":
    main()
