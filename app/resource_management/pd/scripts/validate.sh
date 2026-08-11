#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

find "$SCRIPT_DIR" -type f -name '*.sh' -print0 | xargs -0 -n1 bash -n
python3 -m compileall -q "$SCRIPT_DIR"

python3 - "$PD_ROOT/k8s/pd-worker.yaml" <<'PY'
import sys
from pathlib import Path
import yaml

documents = list(yaml.safe_load_all(Path(sys.argv[1]).read_text(encoding="utf-8")))
deployment = next(item for item in documents if item["kind"] == "Deployment")
service = next(item for item in documents if item["kind"] == "Service")
assert deployment["spec"]["replicas"] == 0
container = deployment["spec"]["template"]["spec"]["containers"][0]
assert container["resources"]["requests"]["huawei.com/Ascend910"] == "6"
assert service["spec"]["ports"][0]["targetPort"] == 8080
assert deployment["spec"]["selector"]["matchLabels"] == service["spec"]["selector"]
print("PASS: Kubernetes scale-zero, NPU request, selector, and Service contract")
PY

if python3 -c 'import fastapi, httpx' >/dev/null 2>&1; then
  python3 "$SCRIPT_DIR/test_pd_proxy_scheduler.py"
else
  echo "SKIP: proxy scheduler test requires fastapi and httpx"
fi

echo "PASS: PD minimal runtime static validation"

