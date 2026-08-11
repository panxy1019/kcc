# Qwen3.6 PD minimal runtime

This module is the smallest reproducible subset of the validated
`Qwen3.6-27B-w8a8` Prefill/Decode experiment on Ascend 910C. It intentionally
keeps one topology only:

```text
OpenAI client
    -> token-aware proxy :8080
       -> Prefill TP2 :13700       physical NPU 2,3
       -> Decode A TP2 :13701      physical NPU 4,5
       -> Decode B TP2 :13702      physical NPU 6,7
```

The three vLLM engines run in one Pod and use Mooncake KV transfer. Decode A
and Decode B are independent replicas selected by the proxy; they are not
ranks of one TP4 or DP2 engine.

## Included

```text
Dockerfile                 reproducible vLLM-Ascend/Ray worker image
k8s/pd-worker.yaml         scale-to-zero Deployment and API Service
scripts/pd-worker-entrypoint.sh
                           device discovery and 1P2D process lifecycle
scripts/pd_proxy.py        OpenAI proxy, token admission, Decode scheduling
scripts/discover_npu_mapping.py
scripts/check_target_npus_idle.py
scripts/deploy.sh          register ConfigMap/Deployment at replicas=0
scripts/start.sh           guarded scale-up
scripts/stop.sh            scale-to-zero rollback
scripts/status.sh          workload and service status
scripts/smoke.sh           port-forwarded API smoke
scripts/chat.py            optional interactive client
scripts/validate.sh        local static checks
```

Historical logs, benchmark results, diagnostics archives, A/B decode-graph
experiments, load generators, observers, and research reports are excluded.

## Prerequisites

- Kubernetes with the Ascend device plugin and resource
  `huawei.com/Ascend910`.
- Existing Ray 2.48.0 Head reachable at the configured `RAY_ADDRESS`.
- A3 node with six assignable logical devices and the model directory.
- Host driver, DCMI, `npu-smi`, `hccn_tool`, and `/etc/hccn.conf` paths used by
  the manifest.
- Worker image built from the included Dockerfile or an equivalent image with
  vLLM-Ascend 0.22.1rc1, Mooncake, Ray 2.48.0, FastAPI, Transformers, and httpx.

Defaults reflect the validated environment and must be reviewed before use:

```text
namespace:       infra-learning
node:            a3-server-00
physical IDs:    2,3,4,5,6,7
model path:      /home/admin/models/Qwen3.6-27B-w8a8
Ray Head:        ray-vllm-lab-head.infra-learning.svc.cluster.local:6379
```

## Validate and build

```bash
cd app/resource_management/pd
./scripts/validate.sh

docker build --network=host \
  -t 110.120.0.3:8889/infra/qwen36-pd-worker:v0.22.1rc1-a3-ray248 \
  .
```

No registry credentials are stored in this module. Push policy and registry
TLS configuration belong to the deployment environment.

## Register at scale zero

`deploy.sh` recreates the scripts ConfigMap, applies the workload, sets the
image, and leaves the Deployment at zero replicas.

```bash
KUBECTL_CMD="sudo /usr/local/bin/k3s kubectl" \
IMAGE=110.120.0.3:8889/infra/qwen36-pd-worker:v0.22.1rc1-a3-ray248 \
./scripts/deploy.sh
```

Environment-specific image, model path, Ray address, physical IDs, node name,
and `NO_PROXY` values can be changed in `k8s/pd-worker.yaml` or by maintaining
a site overlay outside this minimal module.

## Start safely

First run the read-only gate on the A3 host:

```bash
sudo python3 scripts/check_target_npus_idle.py --physical-ids 2,3,4,5,6,7
```

Only after it reports `PASS`:

```bash
KUBECTL_CMD="sudo /usr/local/bin/k3s kubectl" \
NPU_IDLE_CONFIRMED=YES ./scripts/start.sh
```

The confirmation is deliberately explicit. The script will not infer that a
device is safe merely because the Deployment currently has zero replicas.

## Observe, smoke, and stop

```bash
KUBECTL_CMD="sudo /usr/local/bin/k3s kubectl" ./scripts/status.sh
KUBECTL_CMD="sudo /usr/local/bin/k3s kubectl" ./scripts/smoke.sh
KUBECTL_CMD="sudo /usr/local/bin/k3s kubectl" ./scripts/stop.sh
```

For interactive chat, port-forward the Service and run:

```bash
kubectl -n infra-learning port-forward service/qwen36-pd 18080:8080
QWEN_API_BASE=http://127.0.0.1:18080 python3 scripts/chat.py
```

`stop.sh` only scales this Deployment to zero. It does not stop the shared Ray
Head or modify other NPU workloads.

