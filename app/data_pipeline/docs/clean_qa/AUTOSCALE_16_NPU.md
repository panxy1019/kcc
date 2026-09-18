# MinerU / Qwen 16-NPU bounded automatic lifecycle

## 1. Scope

This implementation changes `k12_e2e_autoscale_nojudge_job` to use two
independent single-replica Kubernetes Deployments with an exclusive lifecycle Lease. The
existing Ray Head and CPU worker stay in place; the data lake is external.
This is Deployment-driven scaling, not KubeRay in-tree NPU autoscaling.
Volcano remains responsible for choosing the actual Ascend devices.

| Worker | Maximum Pods | NPU per Pod | TP1 services per Pod | Maximum NPUs |
| --- | ---: | ---: | ---: | ---: |
| MinerU | 2 | 2 | 2 | 4 |
| Qwen | 6 | 2 | 2 | 12 |
| Total | 8 | 2 | 16 | 16 |

These are limits, not an instruction to immediately start eight Pods. Lower
available CPU/memory/NPU resources reduce the requested replica count.
Resource availability is computed from allocatable resources minus Pod
requests, not from instantaneous AICore utilization. A card is not free merely
because its utilization is zero. Untracked host processes are an external
dependency and must not occupy otherwise allocatable devices.

## 2. Runtime flow

```mermaid
flowchart TD
  D[Dagster: manifest / submission / book observation] --> R[Ray Coordinator]
  R --> L[Acquire exclusive namespace Lease]
  L --> C[Audit A3 CPU / memory / NPU requests]
  C --> M[Activate 0..2 independent MinerU Deployments]
  M --> V[Volcano: two devices per Pod]
  V --> MAP[Pod annotation + npu-smi + device-file validation]
  MAP --> MS[Two TP1 MinerU services per Pod]
  MS --> PDF[S3 download / optimized Hybrid windows / image archive / upload]
  PDF --> CLEAN[CPU Stage 1: blocks.jsonl -> clean.md]
  CLEAN --> Q[Activate 0..6 independent Qwen Deployments]
  Q --> QS[Two TP1 HTTP endpoints per Pod]
  CLEAN --> GEN[Block-level Qwen pool: QA / MCQ]
  QS --> GEN
  GEN --> OUT[Schema-valid-unjudged results -> S3]
  OUT --> END[Drain actors / placement groups -> replicas 0 -> release Lease]
```

MinerU starts at `min(mineru_max_workers, ceil(document_count / 8))`, subject
to resource capacity. Every Pod hosts two Ray actors in a STRICT_PACK group.
The actor service IDs are A/B for Pod 0 and C/D for Pod 1. Books are assigned
by estimated remaining pages and stay on one service. The existing
`parse_pair()` optimized Hybrid runner, `inference_slots=4`, official window
ordering, prefetch=1, image-only zstd archive and no-PDF upload stay intact.

After CPU cleaning completes for a book, Qwen capacity is requested from the
total remaining units divided by two endpoint request capacities. Startup
runs in a separate bounded thread so model loading does not block the main
Ray Coordinator from scheduling more parsing/cleaning. The block-level pool
adds only healthy endpoints and uses least-inflight request dispatch; a book
does not exclusively own a vLLM service. Generation remains no-Judge in this
job. Its output must never be presented as verified training data.

## 3. Device safety

No physical device list is inserted into dynamic Pod templates. The launcher
reads `metadata.annotations['huawei.com/Ascend910']` through the Downward API.
It requires exactly two distinct assigned devices, joins their physical IDs
with `npu-smi info -m`, and verifies `/dev/davinci<logical_id>` exists. Missing
or ambiguous allocation fails before any model is launched.

The model container must also expose the exact `ASCEND_VISIBLE_DEVICES`
Downward API field: the installed device plugin recognizes this name when
honoring Volcano allocation. `ASSIGNED_NPU_REAL_DEVICES` reads
`huawei.com/AscendReal`; startup requires it to match `Ascend910` before
loading either model. The plugin can patch `AscendReal` after initial
container environment resolution: a first attempt may safely exit, and
Kubernetes retries with the updated annotation. This is not a license to
ignore a persistent mismatch. Privileged Pods can see other device files;
device visibility environment variables are not a hardware security boundary.

`/tmp/npu-runtime/assigned.json` records physical ID, logical ID, NPU ID,
chip ID, device path, Pod name and the allocation annotation. MinerU actors
and Qwen proxy actors use that same manifest. Qwen model and Ray bridge
containers share the manifest via emptyDir. Two models use separate visible
device environments and separate ports; TP2 is not used.

Model child processes have independent process groups. SIGTERM terminates
only this Pod's managed groups, with a bounded TERM/KILL grace period. A
model process exit terminates its sibling managed processes. No host-wide
`pkill` or driver reset is performed. CPU affinity is split within the
container's allowed cpuset; exclusive host CPU pinning requires a static
Kubernetes CPU Manager policy and is not implied by CPU quota alone.

## 4. Resource budget

The autoscale profile reserves 64Gi headroom per eligible A3 node:

| Pod | CPU requests/limits | Memory requests/limits |
| --- | --- | --- |
| MinerU | 64 | 256Gi |
| Qwen vLLM | 32 | 192Gi |
| Qwen Ray bridge | 8 | 32Gi |

At the full cap: CPU=368, host-memory requests=1856Gi, NPUs=16. This fits the
audited A3 allocatable CPU=640 and approximately 2013Gi memory before other
workload requests and the reserve. Reducing Qwen host memory from its prior
larger allocation is necessary to fit six Qwen Pods alongside two MinerU
Pods; this budget is not itself a six-Pod performance validation. HBM remains
a separate per-device constraint. Increase budgets only with measured RSS
and sufficient node capacity; do not remove the safety reserve to hide OOM.

## 5. Configuration and installation

```bash
cd app/data_pipeline
helm lint helm/k12-clean-qa-pipeline \
  -f helm/k12-clean-qa-pipeline/values-autoscale16.yaml
helm template k12-platform-cpu helm/k12-clean-qa-pipeline -n k12 \
  -f helm/k12-clean-qa-pipeline/values-autoscale16.yaml \
  -f <site-images-and-external-s3-values.yaml>
```

Use the site override for existing image repositories/tags, external S3
endpoint, Secret references and model mount. No passwords or Access Keys
belong in values. `workerLifecycle.enabled=true` is incompatible with NPU
Ray worker groups; both must be disabled. With
`workerLifecycle.independentWorkers=true`, the autoscale16 profile creates
two MinerU and six Qwen Deployments, each initially zero and never scaled
above one. The canonical root names remain unchanged; child names use
`-1` (MinerU) and `-1` through `-5` (Qwen). Services match the shared workload
label, while Deployment component selectors are unique. Do not install
another Ray Head alongside the existing one.

This distinction matters with the installed Ascend Volcano v26.1.0 plugin:
multiple NPU replicas in one scheduling group trigger distributed/network
health filtering. These services are independent TP1 workloads, not a
distributed multi-Pod model. The migration does not clear MindX fault state
or change global Volcano configuration. `apply_independent_workers.py`
provides an additional idle-only, server-dry-run migration for an existing
installation; use the updated launcher ConfigMaps and controller image too.

For an existing idle installation, `scripts/clean_qa/apply_autoscale16.py`
performs a targeted migration rather than reinstalling the whole Chart. It
requires no active Dagster/Ray jobs, no lifecycle Lease, and no existing or
terminating NPU worker Pods. It backs up the existing Deployments/launchers,
does server-side dry-run, changes launchers/resources/device mapping/RBAC,
and updates only the Dagster overlay image. It preserves worker images,
model mounts and external S3 references. It requires Head's projected
ServiceAccount token to have been mounted first; when this was disabled,
an explicitly guarded idle Head restart is required. Run its
`--help`; default mode is dry-run, `--apply` is explicit. Use an immutable
image digest. A backup directory cannot be reused or overwritten.

## 6. Dagster Launchpad

```yaml
ops:
  prepare_autoscale_nojudge_run:
    config:
      mineru_max_workers: 2
      qa_max_pods: 6
      qa_actors_per_pod: 2
      mineru_batch_size: 4
      inference_slots: 4
      queue_size: 8
      generation_max_inflight_per_actor: 8
      block_inflight: 8
      microbatch_size: 2
      count: 10
      resume: true
      output_root: stage2/npu-smoke/autoscale-nojudge
```

The current smoke defaults reuse the existing `k12-pipeline-s3` IAM policy:
MinerU writes `k12-mineru-output/npu-smoke/autoscale-nojudge/<run_key>/`;
manifest, Cleaning, QA and control files write
`k12-cleaned-corpus/stage2/npu-smoke/autoscale-nojudge/<run_key>/`.
Each Dagster run has its own directory. Existing Launchpad sessions can retain
the older `output_root`; set the value above explicitly for new runs.
The policy permits deletion only of `*.tmp-*` objects, which matches the atomic
writer. Do not replace this limited account with root credentials.

The reviewed job still uses the existing fixed ten-book smoke input. The
resource caps cannot exceed 2/6. Book-level dynamic nodes show parsing,
cleaning, QA/MCQ, schema validation and MinIO write. Six optional Qwen Pod
branches each expose two endpoint branches; never-requested Pods are skipped
once the Ray run finishes. Physical IDs are metadata, not node names. The
MinerU-ready node includes all actual service records across both Pods.
Observers consume events/progress, not the scheduling decisions themselves.

Optional `reuse_stage1_prefix` reuses completed Stage 1 input read-only for
QA recovery. It validates input identity, ETag and all artifact/source hashes;
MinerU stays at zero. QA still gets a new run-specific output directory.
Leave it empty for a fresh complete pipeline. The internal Ray network policy
must allow dynamically assigned Actor RPC TCP ports from this pipeline's
trusted same-namespace Ray/model Worker Pods, not just 6379/8265/10001.
See `QA_AUTOSCALE_RPC_REPAIR_20260918.md` for the reproduced failure and fix.

The image overlay copies only the modified autoscale modules and Hybrid
actor into the already deployed image. Existing Definitions/code locations,
other jobs and asset demos are preserved.

## 7. Monitoring and recovery

```bash
kubectl -n k12 get deployment,pods -w
kubectl -n k12 get lease k12-npu-pipeline -o yaml
kubectl -n k12 logs <mineru-pod> -c ray-worker --tail=100
kubectl -n k12 exec <mineru-pod> -c ray-worker -- \
  cat /tmp/npu-runtime/assigned.json
kubectl -n k12 exec <qwen-pod> -c ray-bridge -- \
  cat /tmp/npu-runtime/assigned.json
kubectl -n k12 exec <mineru-pod> -c ray-worker -- npu-smi info
kubectl -n k12 exec <qwen-pod> -c vllm-ascend -- \
  tail -100 /tmp/npu-runtime/qwen-0.log
```

S3 `_PROGRESS.json`, `_AUTOSCALING_EVENTS.json`, routing plan and summary
retain Pod/Serve/Actor/device IDs, timing and book/block assignments.
Replica scale-to-zero is asynchronous: a released actor event does not prove
its Pod has already terminated. The controller waits for worker Pods to
disappear before releasing its Lease; termination timeout retains the Lease.
Confirm no worker Pods remain before a new run. Busy replicas are not shrunk
simply because another workload arrived.

The controller does not steal an expired Lease or adopt existing replicas.
Normal completion/errors call cleanup; a forcibly killed Ray driver can
leave replicas and a stale Lease. Recovery requires verifying the recorded
owner is terminal, stopping only that run's workers, checking all worker
Pods/processes are gone, then deleting that Lease. Never delete a live Lease
or run legacy lifecycle jobs concurrently. A failed preflight is not a reason
to bypass this ownership contract.

GitOps must not self-heal Deployment replicas while the runtime controller
owns them. Configure ignoreDifferences for these replica fields, or keep
automated self-heal off during execution. The audited ArgoCD Application has
no automated sync policy; a later manual sync can still revert these changes.
Commit the profile/overlay before intentionally synchronizing GitOps.

## 8. Validation record

The original implementation validation on 2026-09-18 had twelve
standard-library controller/device tests passing; both
default and autoscale16 Helm lint passed; autoscale16 template rendered; the
overlay image loaded the full Dagster Definitions and validated default
Launchpad config with MinerU=2 and Qwen=6. Targeted migration passed
server-side dry-run and was applied. Read-only live preflight reports 16 A3
NPU resources and no configuration blockers. This does not yet certify
eight simultaneously healthy model workers or an end-to-end successful run.
The attempted ten-book runs were blocked by S3 PutObject permissions before
Ray submission. Details, Head/CPU runtime alignment and the precise remaining
IAM prerequisites are recorded in `AUTOSCALE_16_NPU_IMPLEMENTATION_REPORT.md`.

The subsequent scheduling/device repair and actual running submission are
recorded separately in `AUTOSCALE_16_NPU_REPAIR_20260918.md`. Historical failed
attempts above are not evidence that the repaired run has completed.
