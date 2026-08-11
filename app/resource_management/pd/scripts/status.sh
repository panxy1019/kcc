#!/usr/bin/env bash
set -euo pipefail

if [[ -f "$(dirname "$0")/common.sh" ]]; then
  source "$(dirname "$0")/common.sh"
  run_kubectl -n "$NAMESPACE" get deployment,pod,service \
    -l app.kubernetes.io/name=qwen36-pd -o wide
  exit 0
fi

for item in "prefill:13700" "decode-a:13701" "decode-b:13702" "proxy:8080"; do
  name=${item%%:*}
  port=${item##*:}
  printf '%-10s ' "$name"
  curl --noproxy '*' -fsS --max-time 3 "http://127.0.0.1:$port/health" >/dev/null \
    && echo healthy || echo unavailable
done
cat /var/run/qwen36-pd/service-device-map.txt 2>/dev/null || true
npu-smi info

