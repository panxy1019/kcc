#!/usr/bin/env bash
set -euo pipefail

BASE_URL=${BASE_URL:-}
MODEL_NAME=${MODEL_NAME:-qwen36-27b-w8a8}
port_forward_pid=

cleanup() {
  [[ -z "$port_forward_pid" ]] || kill "$port_forward_pid" 2>/dev/null || true
}
trap cleanup EXIT

if [[ -z "$BASE_URL" ]]; then
  if [[ -f "$(dirname "$0")/common.sh" ]]; then
    source "$(dirname "$0")/common.sh"
    local_port=${LOCAL_PORT:-18080}
    run_kubectl -n "$NAMESPACE" port-forward "service/$SERVICE" \
      "$local_port:8080" >/tmp/qwen36-pd-port-forward.log 2>&1 &
    port_forward_pid=$!
    BASE_URL="http://127.0.0.1:$local_port"
    for _ in $(seq 1 30); do
      curl --noproxy '*' -fsS --max-time 1 "$BASE_URL/healthcheck" >/dev/null && break
      sleep 1
    done
  else
    BASE_URL=http://127.0.0.1:8080
  fi
fi

curl --noproxy '*' -fsS "$BASE_URL/v1/chat/completions" \
  -H "Content-Type: application/json" \
  -d "{
    \"model\": \"$MODEL_NAME\",
    \"messages\": [
      {\"role\": \"user\", \"content\": \"用一句中文解释 Prefill 和 Decode 分离。\"}
    ],
    \"temperature\": 0,
    \"max_completion_tokens\": 96
  }" | python3 -m json.tool

