# Qwen 调度与质量状态修复

## 已复现根因

原 Run `51a064ca-d29c-491d-9cb1-151bc7c5dd50` 已完成 10 本、554 页
MinerU 及 Stage 1 清洗，但 Qwen endpoint=0、requests=0，QA/MCQ=0。
Ray 返回 SUCCEEDED，旧汇总把全部文档标记为 success，不能作为端到端通过证据。

Head Actor PID 2736 的 CoreWorker 日志明确记录监听 `10.42.0.162:10011`。
CPU Worker 的生成调用记录 `ActorUnavailableError / Connection refused`。
独立 CPU-only 探针复现：Head 本地调用成功，CPU Worker 调用同一 Actor 失败；
进程中没有代理环境变量。现有 Head ingress NetworkPolicy 仅允许
6379、8265、10001，阻断动态 Actor RPC 端口。

## 修复内容

### 内部网络

新增模块级 `ray-internal-networkpolicy.yaml`，与现有限制策略叠加：

- 目标仅为本 Chart 的 Ray Head。
- 来源仅为同 namespace、本 RayCluster Pod 或本 Chart 的 MinerU/Qwen workload Pod。
- 放行来源的 TCP 动态端口；Ray 的 Actor/object-manager 不限于 Dashboard/GCS 端口。
- 不使用任意 namespace selector、ipBlock 或公网放行。
- 不更改已有 Dashboard 访问入口，不重启 Head/CPU Worker。

修复后同一跨 Worker 探针返回 `CROSS_ACTOR_OK`，证明此 RPC 路径已恢复。

### 真实失败与产物合同

Stage 2 的生成调用异常现在记录 `qwen_request_failed`，而非伪装成
`source_not_answerable`。任一生成批次重试后仍失败，该文档写 `_FAILED.json`
和 rejected 记录，观察阶段标红并抛出错误，不发布 `_SUCCESS.json`。
符合生成条件的文档若没有任何通过当前校验的 QA/MCQ，也不得发布成功标记。
单本文档失败仍由 Ray driver 隔离，其他文档继续执行；汇总有失败即非零退出。

输入合同更新为 `quality_contract_version=3`，旧合同的假成功或截断响应不会被新代码直接跳过。
旧路径中的文件不删除、不覆盖，本轮恢复使用新 QA 前缀。
`max_blocks_per_document=0` 修复为不限；章节和 document_max_units=48 配额不变。
未改变 Stage 2 版本、Prompt、数学校验及 no-Judge 的数据等级。

### 可观测性和收尾

- 等待节点把 Ray SUCCEEDED/FAILED/STOPPED 全部视为终态，缺少预期结果就失败，
  不再依赖长时间超时结束。
- Resume 跳过有效文档时补写 qa_mcq/schema_validate/minio_write 已完成观察记录。
- requested Worker 数与真正健康 ready Worker 数分别统计。
- Coordinator 等待健康 endpoint 有上限；观察 snapshot 也设有超时。

原 Run 在复查时已自行收尾为 Dagster SUCCESS，终止调用因此拒绝操作；
未强行改写历史 Run 状态。其业务数据问题仍如上，不因为 UI 成功而消失。

## 只读恢复入口

现有 Job 支持可选 `reuse_stage1_prefix`。默认空字符串仍执行完整新流水线。
指定已完成 Stage 1 前缀后，不启动 MinerU、不重新清洗，只执行输入合同校验和 QA。
校验包含 document_id、原 PDF ETag、Stage 1 产物 SHA256、JSONL 可解析，
以及原始 MinerU Markdown SHA256 未变化。QA 输出不得位于 Stage 1 输入之下。
UI 节点记录 reused_input，不宣称重新启动了 MinerU 服务。

本次 Launchpad 配置：

```yaml
ops:
  prepare_autoscale_nojudge_run:
    config:
      count: 10
      mineru_batch_size: 4
      qa_max_pods: 3
      max_blocks_per_document: 0
      resume: true
      reuse_stage1_prefix: stage2/npu-smoke/autoscale-nojudge/51a064ca-d29/stage1
```

第一轮恢复 Run：`87661dd0-5402-4c33-9ba4-35a9d7445ff7`。
该轮发现下述 Qwen 权重拷贝停顿，已主动中断，finally 清理 Worker 和独占 Lease。

加入对齐保护后的恢复 Run：`2942d17f-9638-4b0a-bcb5-18f7227a6de2`。
Ray Job：`k12-autoscale-nojudge-2942d17f-963`。该轮权重加载及真实 HTTP 请求恢复，
最后 5/10 成功、5/10 因生成 JSON 失败而隔离，Ray 按新合同正确返回 FAILED。
已发布成功文档的真实 QA/MCQ，不再是全零假成功；随后修复有限输出预算重试。
独立输出：
`s3://k12-cleaned-corpus/stage2/npu-smoke/autoscale-nojudge/2942d17f-963/stage2/`。

恢复时请求 3 个 Qwen Pod、6 个 TP1 endpoint，不是 TP2，也不是额外启动 vLLM。
系统硬上限仍为 MinerU=2、Qwen=6；本测试只限制 QA 为 3。
此 Job 没有 Judge，产物只能是 schema-valid-unjudged，禁止汇入 verified 训练集。

## 镜像与验证

```text
110.120.0.3:30670/container-images/platform/kcc-data-pipeline:0.5.3-autoscale16-20260918-r9
sha256:5aedca9e61299a76b0f791d68623f3e9eaa330eb9c39152ecc32efb0747077cf
```

该镜像加载完整 Dagster Definitions 和恢复配置 Schema 验证通过，已更新
Dagster webserver/daemon；原 MinerU/Qwen 镜像、模型挂载和推理参数不变。

25 个测试通过，包括实际生产函数的异常、空产出、终态等待、截断响应重试路径测试，以及
Helm 内部网络来源范围、独立 Worker、RBAC 和设备环境合同测试。
`helm lint` 与 `git diff --check` 通过。已在真实集群验证跨 Worker RPC。
恢复 Run 的模型健康、实际请求和最终产出应以其进度/汇总记录为准，
不能仅依据已提交或 Pod Running 宣称 10/10 QA 通过。

本次不修改原始 MinerU/Stage 1 数据、MinIO IAM、全局 Volcano、模型 Deployment
镜像或 RayCluster。未执行 Git commit/push/PR。

## Qwen 权重拷贝保护

第一轮恢复的 3 个 Pod / 6 个引擎均停在 90% checkpoint 加载进度，未进入推理。
栈采样定位到当前安装源码 `vocab_parallel_embedding.py:467`：

```python
param[: loaded_weight.shape[0]].data.copy_(loaded_weight)
```

在本任务独立申请的诊断 Pod 内使用原镜像和只读 checkpoint 做对照：

| 检查 | 实测结果 |
| --- | --- |
| 普通 CPU 张量，508559360 个 BF16 元素，拷到同一 NPU | 约 0.132 秒，包含 CPU 初始化 |
| safetensors 原 embedding，shape=[248320,2048]，地址 mod 64=8 | 拷贝 70 秒超时 |
| 对该 embedding 执行 CPU clone，地址 mod 64=0 | clone 约 0.125 秒，NPU copy 约 0.019 秒 |
| 原张量与 CPU clone 全量比较 | torch.equal=True |
| NPU 拷贝读回与原张量全量比较 | torch.equal=True |

这些结果证明当前组合中，拷贝输入缓冲区处理影响加载；不应据此泛化为所有
Ascend/CANN 版本都存在同一缺陷，也不能把该停顿归因于推理请求排队。

新增 `files/embedding_copy_guard.py`，Qwen supervisor 启动两个模型之前显式调用。
只在 CPU embedding 的地址未按 64 字节对齐时执行 clone，再调用原 copy_。
不改 checkpoint，不改模型数值，不改 TP1、量化、batch、ACLGraph 参数；
没有 sitecustomize 或全局运行时 monkey patch。

保护仅写入本 Pod 的容器可写层，重建即回到镜像原始文件。先验证完整源码哈希：

```text
48c6fdc736e89f44b13b41fb4c100403cf0e3ebaaac90c0ef5346aa3da4be5a6
```

然后原子替换文件，并输出原始/保护后的 SHA256。重复调用幂等。
未知源码版本 fail-closed，不能把补丁盲目应用到新版 vLLM。
Helm 开关为 `qwen.runtime.guardEmbeddingCopy`，基础 values 默认 false，
当前已审计的 autoscale16 profile 为 true。未来换镜像必须重新审计这个开关。
真实集群只更新 Qwen launcher ConfigMap，未替换基础模型镜像。
临时诊断 Deployment/Pod 已删除，无额外常驻诊断服务。

第二轮恢复的最终业务成功与否，仍须检查实际 Qwen 请求、QA/MCQ 数量和汇总，
而不是仅看本补丁、权重拷贝探针或 Pod Running。

## 截断响应与健康探针

第二轮模型恢复后，真实 `/v1/chat/completions` 返回 HTTP 200，六路均有 running
请求和输出 token。观察到 `finish_reason=length`，原 1200-token 固定预算不足以
始终容纳同批两个块的完整 JSON，固定预算重试可能重复产生同样截断。
失败文档的日志包含 `JSONDecodeError`，成功文档已有真实 QA/MCQ。

r9 代理在 JSON 解析前拒绝 length 响应，包括偶然可解析的截断响应；
重试预算按 1200 -> 2400 -> 4800 递增，不超过有限重试次数和上限。
全部尝试的 token 消耗均统计，并记录 truncated_responses/last_error。
这不改变 Prompt、源证据、数学/结构校验或 no-Judge 等级；若仍失败，文档隔离
并且不发布成功标记，不能用 JSON 文本拼接去猜补缺失内容。

真实 Kubernetes Events 还记录 Qwen readiness command 每次 1 秒超时。
HTTP 服务已经健康，原 `/bin/bash -lc` 的登录 shell 探针却反复误报。
Chart 改为非登录 `/bin/sh -c`，每个 curl connect-timeout=1/max-time=2，
两个服务总探针 timeoutSeconds=5。只在六个 Deployment 全部 replicas=0、
独占 Lease 已释放后更新真实模板，不重启仍在执行生成的模型。

## r9 恢复测试

Run：`78c7d58d-31fe-47d5-8a74-b41d22a035af`。
Ray：`k12-autoscale-nojudge-78c7d58d-31f`。
输出：`s3://k12-cleaned-corpus/stage2/npu-smoke/autoscale-nojudge/78c7d58d-31f/stage2/`。
配置继续使用本文的 10 本只读 Stage 1 恢复配置。
Ray 上传包已变化为 `_ray_pkg_ff9dc2bdb47b5aee`，不是原 r8 包。
已部署并通过实际镜像内 Definitions/Launchpad config 校验。
实际 `_SUMMARY.json`：10/10 成功、0 失败，Ray SUCCEEDED。
Dagster 最终 SUCCESS：139 个观察/处理节点 SUCCESS、12 个未实际启动服务的
下游节点 SKIPPED、0 个失败节点，所有观察步骤已收尾。
批次墙钟
651.879 秒（约 10 分 52 秒），包含冷启动、等待 endpoint 和生成。
六个服务全部可用后的首请求到末请求约 237 秒；这不是整批端到端耗时。

| 验证项 | 实际结果 |
| --- | --- |
| Qwen Pod / TP1 endpoint | 3 / 6 |
| 完成的逻辑生成请求 | 303 / 303 |
| 截断响应和有限重试 | 34 次，全部恢复；没有耗尽重试的文档 |
| QA schema-valid-unjudged | 384 条 |
| MCQ schema-valid-unjudged | 369 条 |
| 所有成功标记及其产物合同哈希 | 10/10 校验通过 |
| 所有 JSON/JSONL 解析、最终 item_id 唯一性 | 通过 |
| 原 Stage 1 产物 SHA256 复查 | 全部未变 |
| MinerU / Qwen Deployment replicas | 全部恢复为 0 |
| Lifecycle Lease | 已释放，无残留 Lease |

34 次 errors 是拒绝截断响应的中间尝试统计，不是 34 个最终失败请求；
服务各自重试次数为 7、8、3、8、4、4。没有使用 JSON 字符串修补或猜补答案。
当前 no-Judge 产物仍不具备语义 verified 资格，不可交给 verified 汇集器。

本轮是只读 Stage 1 恢复测试，没有重新执行 PDF 下载、MinerU 和确定性清洗；
因此不能把 651.879 秒称为完整 PDF -> MinerU -> Cleaning -> QA 的新实测。
之前 10 本、554 页的 MinerU/Stage 1 成功产物仅作为已完成输入，并重新核验哈希。
Dagster 观察节点的耗时还包含观察轮询与执行进程启动，不等于 Ray 内业务阶段耗时。

只读查看入口：

- Dagster：`http://110.120.0.3:30080/runs/78c7d58d-31fe-47d5-8a74-b41d22a035af`。
- server-00 root 终端：`kubectl -n k12 get pods -w`。
- MinIO 上述独立输出前缀的 `_PROGRESS.json`、`_SUMMARY.json`。

Helm/NPU 模板升级应在 Lifecycle Lease 释放、Worker 全部为 0 后执行，
避免安装时的 replicas=0 覆盖正在运行任务的临时 scale-up。
