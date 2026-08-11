#!/usr/bin/env bash
set -euo pipefail

STATE_DIR=${STATE_DIR:-/var/run/qwen36-pd}
LOG_DIR=${LOG_DIR:-/var/log/qwen36-pd}
MODEL_PATH=${MODEL_PATH:-/models/Qwen3.6-27B-w8a8}
MODEL_NAME=${MODEL_NAME:-qwen36-27b-w8a8}
PHYSICAL_IDS=${PHYSICAL_IDS:-2,3,4,5,6,7}
RAY_ADDRESS=${RAY_ADDRESS:-ray-vllm-lab-head.infra-learning.svc.cluster.local:6379}
: "${POD_IP:?POD_IP is required}"

IFS=',' read -r -a physical_id_list <<<"$PHYSICAL_IDS"
if [[ ${#physical_id_list[@]} -ne 6 ]]; then
  echo "1P2D requires exactly six physical IDs; got: $PHYSICAL_IDS" >&2
  exit 2
fi

mkdir -p "$STATE_DIR" "$LOG_DIR"
rm -f "$STATE_DIR/READY"
source /usr/local/Ascend/driver/bin/setenv.bash
if [[ -f /usr/local/Ascend/ascend-toolkit/set_env.sh ]]; then
  source /usr/local/Ascend/ascend-toolkit/set_env.sh
fi
export LD_LIBRARY_PATH="/usr/local/lib:/usr/local/lib64:/usr/local/lib64/python3.12/site-packages/mooncake:${LD_LIBRARY_PATH:-}"
export PYTORCH_NPU_ALLOC_CONF=expandable_segments:True
export TASK_QUEUE_ENABLE=1
export HCCL_OP_EXPANSION_MODE=AIV
export OMP_PROC_BIND=false
export NO_PROXY="${NO_PROXY:-},localhost,127.0.0.1,::1,.svc,.svc.cluster.local"
export no_proxy="$NO_PROXY"
ulimit -n 65536

python3 /opt/qwen36-pd/discover_npu_mapping.py \
  --physical-ids "$PHYSICAL_IDS" \
  --output "$STATE_DIR/npu-mapping.json"

logical_pair() {
  python3 - "$STATE_DIR/npu-mapping.json" "$1" "$2" <<'PY'
import json
import sys
with open(sys.argv[1], encoding="utf-8") as stream:
    devices = json.load(stream)["devices"]
print(f'{devices[sys.argv[2]]["logical_id"]},{devices[sys.argv[3]]["logical_id"]}')
PY
}

wait_http() {
  local name=$1 port=$2 pid=$3 path=${4:-/health}
  local timeout=${VLLM_STARTUP_TIMEOUT:-3600} started=$SECONDS
  while (( SECONDS - started < timeout )); do
    if ! kill -0 "$pid" 2>/dev/null; then
      tail -n 200 "$LOG_DIR/$name.log" >&2 || true
      return 1
    fi
    if curl --noproxy '*' -fsS --max-time 3 "http://127.0.0.1:$port$path" >/dev/null; then
      return 0
    fi
    sleep 5
  done
  tail -n 200 "$LOG_DIR/$name.log" >&2 || true
  return 1
}

start_vllm() {
  local name=$1 devices=$2 api_port=$3 kv_role=$4 kv_port=$5 batched_tokens=$6 sequences=$7
  local kv_config pid
  kv_config=$(printf \
    '{"kv_connector":"MooncakeConnectorV1","kv_role":"%s","kv_port":"%s","kv_connector_extra_config":{"prefill":{"dp_size":1,"tp_size":2},"decode":{"dp_size":1,"tp_size":2}}}' \
    "$kv_role" "$kv_port")
  nohup env \
    ASCEND_VISIBLE_DEVICES="$devices" \
    ASCEND_RT_VISIBLE_DEVICES="$devices" \
    HCCL_IF_IP="$POD_IP" \
    GLOO_SOCKET_IFNAME=eth0 \
    TP_SOCKET_IFNAME=eth0 \
    HCCL_SOCKET_IFNAME=eth0 \
    OMP_NUM_THREADS=16 \
    HTTP_PROXY= HTTPS_PROXY= ALL_PROXY= http_proxy= https_proxy= all_proxy= \
    vllm serve "$MODEL_PATH" \
      --host 0.0.0.0 \
      --port "$api_port" \
      --served-model-name "$MODEL_NAME" \
      --tensor-parallel-size 2 \
      --quantization ascend \
      --trust-remote-code \
      --no-enable-prefix-caching \
      --gpu-memory-utilization "${GPU_MEMORY_UTILIZATION:-0.88}" \
      --max-model-len "${MAX_MODEL_LEN:-32768}" \
      --max-num-batched-tokens "$batched_tokens" \
      --max-num-seqs "$sequences" \
      --seed 1024 \
      --safetensors-load-strategy eager \
      --kv-transfer-config "$kv_config" \
      >"$LOG_DIR/$name.log" 2>&1 &
  pid=$!
  echo "$pid" >"$STATE_DIR/$name.pid"
  wait_http "$name" "$api_port" "$pid"
}

stop_children() {
  set +e
  rm -f "$STATE_DIR/READY"
  for pid_file in "$STATE_DIR"/*.pid; do
    [[ -f "$pid_file" ]] || continue
    kill "$(cat "$pid_file")" 2>/dev/null || true
  done
  ray stop --force >/dev/null 2>&1 || true
}
trap stop_children EXIT TERM INT

ray start \
  --address="$RAY_ADDRESS" \
  --node-ip-address="$POD_IP" \
  --num-cpus=64 \
  --resources='{"NPU":6,"PD_PREFILL":1,"PD_DECODE":2,"QWEN36_PD_WORKER":1}'

prefill_devices=$(logical_pair "${physical_id_list[0]}" "${physical_id_list[1]}")
decode_a_devices=$(logical_pair "${physical_id_list[2]}" "${physical_id_list[3]}")
decode_b_devices=$(logical_pair "${physical_id_list[4]}" "${physical_id_list[5]}")
printf 'prefill=%s\ndecode_a=%s\ndecode_b=%s\n' \
  "$prefill_devices" "$decode_a_devices" "$decode_b_devices" \
  >"$STATE_DIR/service-device-map.txt"

start_vllm prefill "$prefill_devices" 13700 kv_producer 36000 \
  "${PREFILL_MAX_BATCHED_TOKENS:-8192}" "${PREFILL_MAX_NUM_SEQS:-16}"
start_vllm decode-a "$decode_a_devices" 13701 kv_consumer 36100 \
  "${DECODE_MAX_BATCHED_TOKENS:-4096}" "${DECODE_MAX_NUM_SEQS:-64}"
start_vllm decode-b "$decode_b_devices" 13702 kv_consumer 36200 \
  "${DECODE_MAX_BATCHED_TOKENS:-4096}" "${DECODE_MAX_NUM_SEQS:-64}"

nohup python3 /opt/qwen36-pd/pd_proxy.py \
  --host 0.0.0.0 \
  --port 8080 \
  --prefiller-hosts 127.0.0.1 \
  --prefiller-ports 13700 \
  --decoder-hosts 127.0.0.1 127.0.0.1 \
  --decoder-ports 13701 13702 \
  --tokenizer "$MODEL_PATH" \
  --max-prefill-inflight-tokens "${MAX_PREFILL_INFLIGHT_TOKENS:-8192}" \
  >"$LOG_DIR/proxy.log" 2>&1 &
proxy_pid=$!
echo "$proxy_pid" >"$STATE_DIR/proxy.pid"
wait_http proxy 8080 "$proxy_pid" /openapi.json

touch "$STATE_DIR/READY"
echo "Qwen3.6 1P2D worker is ready"
wait -n \
  "$(cat "$STATE_DIR/prefill.pid")" \
  "$(cat "$STATE_DIR/decode-a.pid")" \
  "$(cat "$STATE_DIR/decode-b.pid")" \
  "$proxy_pid"
exit 1

