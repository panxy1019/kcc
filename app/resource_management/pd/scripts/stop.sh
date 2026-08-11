#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

run_kubectl -n "$NAMESPACE" scale "deployment/$DEPLOYMENT" --replicas=0
run_kubectl -n "$NAMESPACE" rollout status \
  "deployment/$DEPLOYMENT" --timeout="${ROLLOUT_TIMEOUT:-5m}"

