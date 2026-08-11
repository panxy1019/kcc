#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

if [[ ${NPU_IDLE_CONFIRMED:-} != YES ]]; then
  echo "refusing to start without NPU_IDLE_CONFIRMED=YES" >&2
  echo "run check_target_npus_idle.py on the target A3 node first" >&2
  exit 2
fi

run_kubectl -n "$NAMESPACE" scale "deployment/$DEPLOYMENT" --replicas=1
run_kubectl -n "$NAMESPACE" rollout status \
  "deployment/$DEPLOYMENT" --timeout="${ROLLOUT_TIMEOUT:-40m}"

