FROM quay.io/ascend/vllm-ascend:v0.22.1rc1-a3

ARG PIP_INDEX_URL=https://mirrors.huaweicloud.com/repository/pypi/simple

RUN python3 -m pip install --no-cache-dir \
      --index-url "${PIP_INDEX_URL}" \
      "ray[default]==2.48.0" \
      "httpx>=0.27,<1" \
      "psutil>=5.9,<8" \
    && python3 -c "import mooncake, ray; print('ray', ray.__version__, 'mooncake', mooncake.__file__)" \
    && test -x /usr/local/bin/mooncake_master

LABEL org.opencontainers.image.title="Qwen3.6-27B W8A8 PD worker"
LABEL org.opencontainers.image.description="Minimal vLLM-Ascend 1P2D runtime with Mooncake and Ray 2.48.0"

