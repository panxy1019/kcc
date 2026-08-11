## TODO (Priority from high to low)
1. [ ] support llm serving workload
2. [ ] support llm traning workload
3. [ ] automatically failed/resume for llm serving/training
4. [ ] auto-scaling and resource allocation based on workload priority

## Implementations

- `pd/`: minimal Qwen3.6-27B W8A8 Prefill/Decode disaggregation runtime for
  Ascend 910C. It deploys one TP2 Prefill engine, two independent TP2 Decode
  engines, and one token-aware OpenAI-compatible proxy.
