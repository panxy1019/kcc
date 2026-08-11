#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
PD_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)

NAMESPACE=${NAMESPACE:-infra-learning}
DEPLOYMENT=${DEPLOYMENT:-qwen36-pd-worker}
SERVICE=${SERVICE:-qwen36-pd}
IMAGE=${IMAGE:-110.120.0.3:8889/infra/qwen36-pd-worker:v0.22.1rc1-a3-ray248}
KUBECTL_CMD=${KUBECTL_CMD:-kubectl}
read -r -a KUBECTL_ARGS <<<"$KUBECTL_CMD"

run_kubectl() {
  "${KUBECTL_ARGS[@]}" "$@"
}

require_command() {
  command -v "$1" >/dev/null 2>&1 || {
    printf 'required command not found: %s\n' "$1" >&2
    exit 127
  }
}

