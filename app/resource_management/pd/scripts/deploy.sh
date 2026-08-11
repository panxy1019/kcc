#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

run_kubectl -n "$NAMESPACE" create configmap qwen36-pd-worker-scripts \
  --from-file=discover_npu_mapping.py="$SCRIPT_DIR/discover_npu_mapping.py" \
  --from-file=pd-worker-entrypoint.sh="$SCRIPT_DIR/pd-worker-entrypoint.sh" \
  --from-file=pd_proxy.py="$SCRIPT_DIR/pd_proxy.py" \
  --from-file=status.sh="$SCRIPT_DIR/status.sh" \
  --from-file=smoke.sh="$SCRIPT_DIR/smoke.sh" \
  --dry-run=client -o yaml | run_kubectl apply -f -

run_kubectl apply -f "$PD_ROOT/k8s/pd-worker.yaml"
run_kubectl -n "$NAMESPACE" set image \
  "deployment/$DEPLOYMENT" "pd-worker=$IMAGE"
run_kubectl -n "$NAMESPACE" scale "deployment/$DEPLOYMENT" --replicas=0
run_kubectl -n "$NAMESPACE" get deployment "$DEPLOYMENT"

