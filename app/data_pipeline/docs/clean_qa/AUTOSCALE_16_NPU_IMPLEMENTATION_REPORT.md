# MinerU / Qwen 16 卡自动资源控制实施报告

## 一、交付状态

已实现并部署 `k12_e2e_autoscale_nojudge_job` 的自动 Worker 生命周期控制。
配置上限为 MinerU 2 个 Worker、Qwen 6 个 Worker，每个申请 2 个
`huawei.com/Ascend910`，合计最多 16 个设备资源。

已部署 Dagster overlay：

```text
110.120.0.3:30670/container-images/platform/kcc-data-pipeline:0.5.3-autoscale16-20260918-r3
sha256:e401f90aacb554cc8a23503399bd6acba0980250830a227a69ef7edc5162c932
```

**配置、控制器单元测试、Helm 静态验证以及真实 Kubernetes RBAC/容量
dry-run 已通过；端到端解析与问答测试未通过，原因是现有 MinIO 凭据权限
不足，测试在 manifest 写入阶段就被拒绝，尚未启动任何 NPU Worker。**
不能将本轮结果表述为“16 卡实际跑通”或“八个模型 Worker 已运行”。

## 二、实际控制方式

```mermaid
flowchart LR
  Dagster --> Manifest[Daft / S3 manifest]
  Manifest --> Ray[Ray Head Coordinator]
  Ray --> Lease[独占生命周期 Lease]
  Lease --> Capacity[A3 allocatable 减去已有 Pod requests]
  Capacity --> MinerU[MinerU Deployment 0..2]
  Capacity --> Qwen[Qwen Deployment 0..6]
  MinerU --> Parse[每 Pod 两个 TP1 Serve / 优化 Hybrid window 流水]
  Parse --> CPU[Stage 1 CPU 清洗]
  CPU --> QA[块级共享 Qwen endpoint pool]
  Qwen --> QA
  QA --> Output[Schema Validate / MinIO 输出]
  Output --> Drain[排空 / Worker 缩到 0 / 等待 Pod 删除 / 释放 Lease]
```

采用显式 Deployment 控制器，不将独立 NPU Deployment 同时交给 KubeRay
in-tree autoscaler。KubeRay 继续管理现有 Head 和 CPU Worker；Volcano
选择实际设备。两个 NPU Pod 模板使用：

```yaml
schedulerName: volcano
nodeSelector:
  accelerator-type: module-a3-16
```

MinerU 根据输入书籍数量和节点余量启动 1 或 2 个 Worker；Qwen 在清洗
产物出现后，按待处理单元和 endpoint 并发容量请求扩容，最多 6 个。
模型启动使用独立后台线程，不阻塞主 Coordinator 推进其他书籍。
运行中只按需增加 Worker；不会为“缩容优化”随机删除正在处理任务的 Pod。

## 三、设备与所有权保护

- 移除动态模板中固定物理卡号和 `predicate-time` 注解。
- 从 Pod 实际分配注解读取两个设备，再通过 `npu-smi info -m` 关联
  physical/logical ID，并检查对应 `/dev/davinci*` 存在。
- 不从“容器可见全部设备”推导可用卡，不再把物理 ID 当成逻辑 ID。
- 动态模式下 CPU affinity 从容器实际允许 cpuset 中分成两组，避免多个
  MinerU Pod 的 client 都硬编码在主机 0-63 核；跨 Pod 独占仍依赖 CPU Manager。
- 统一写入 `/tmp/npu-runtime/assigned.json`；Qwen 模型容器和 Ray bridge
  通过 emptyDir 共享该文件，Ray actors 使用同一映射。
- 每个 Pod 启动两个独立单设备 TP1 模型副本，不使用 TP2。
- 使用 namespace Lease `k12-npu-pipeline` 阻止两个运行同时控制相同
  Deployment；不接管已有副本，也不自动抢占过期 Lease。
- 退出时清理自身 actors/placement groups，缩容并等待 Worker Pod
  实际删除，最后删除 Lease；Lease 删除使用 UID/resourceVersion 前置条件。
- 模型进程使用独立进程组，只终止本 Pod 的子进程，不执行主机级 pkill
  或 NPU 驱动复位。强杀 driver 的恢复仍需要依据 Lease owner 审计。

## 四、资源预算

| 类型 | 每 Worker CPU | 每 Worker 主机内存 | 最大数量 | NPU |
| --- | ---: | ---: | ---: | ---: |
| MinerU | 64 | 256Gi | 2 | 每个 2 |
| Qwen，含 bridge | 32 + 8 | 192Gi + 32Gi | 6 | 每个 2 |
| 合计 | 368 | 1856Gi | 8 | 16 |

另保留 A3 主机内存 64Gi 余量。实际 A3 allocatable 为 CPU=640、
约 2013Gi 内存、Ascend910=16；真实 server-side dry-run 在审计其他
Pod 请求后计算得到 MinerU=2、Qwen=6。这个结果证明预算与 API 权限
可行，不等于六个 Qwen Pod 的 RSS/HBM 或性能已经实测通过。

## 五、主要文件

| 文件 | 职责 |
| --- | --- |
| `autoscale_nojudge/lifecycle.py` | Lease、容量计算、Deployment scale、终止等待 |
| `autoscale_nojudge/device_mapping.py` | Serve/actor 共用设备映射 |
| `autoscale_nojudge/driver.py` | 四个 MinerU Serve、最多十二个 Qwen endpoint、后台启动 |
| `autoscale_nojudge/qwen_pool.py` | 实际卡号元数据和块级 least-inflight 分发 |
| `dagster_defs/autoscale_nojudge_job.py` | 2/6 Launchpad 上限、书籍动态步骤、六个 QA 观察分支 |
| `runtime/mineru34_hybrid_lake/hybrid_lake_ray_job.py` | 从实际设备映射建立 Hybrid actor |
| `helm/.../files/npu_worker.py` | 双 TP1 服务启动、设备验证、进程组清理 |
| `helm/.../templates/dynamic-launchers.yaml` | 新模式 launcher ConfigMaps |
| `helm/.../values-autoscale16.yaml` | 16 设备预算、scale-to-zero 和 Volcano profile |
| `helm/.../values-autoscale16-site-example.yaml` | 当前站点镜像与资源引用，无凭据值 |
| `scripts/clean_qa/apply_autoscale16.py` | 空闲部署迁移、备份、server-side dry-run |
| `scripts/clean_qa/preflight_autoscale_npu.py` | 新模式只读预检查 |
| `tests/test_npu_lifecycle.py` | 控制器与设备映射回归测试 |
| `Dockerfile.autoscale16` | 保留原 Definitions 的代码 overlay |

原有优化 Hybrid runner、官方 window/page/request 顺序、图片归档、
md/json/txt 上传、Stage 1 结构化合同以及 no-Judge 数据隔离均保留。
manifest 属于当前运行输出，写在 output bucket，而不是写回原始产物目录。

## 六、部署审计发现与修复

现有 ServiceAccount 关闭了默认 Token 自动挂载。为让 Ray Coordinator
调用 Kubernetes API，在 Head Pod 模板显式启用 projected ServiceAccount
Token，并增加最小生命周期权限：固定两个 Deployment 的 scale、固定
Lease 的读取/更新/删除、Lease 创建，以及 nodes/pods 的只读容量审计。
没有使用 cluster-admin，没有复制或保存 kubeconfig、Token 或 S3 密钥。

确认无活动任务和 Actor 后受控重建 Head，发现旧运行 Pod 和当前模板的
镜像不同：旧 CPU Worker 为 `0.4.0-cpu-528da6f`、Python 3.11.13；
模板 `0.5.1-npu-smoke-3b51c26` 启动后为 Python 3.11.16，Ray 拒绝
跨补丁版本加入。将 Head 和 CPU Worker 模板统一到已验证的 CPU runtime
镜像及 digest，Ray=2.48.0、Python=3.11.13，并恢复两者 Ready。
这改变的是 runtime 镜像对齐，不回退 Stage 2 源码或 Prompt：新源码由
Dagster 的工作目录上传到 Ray runtime_env。

新 Head 的默认探针还引用不存在的 wget，已在 profile 中改为原生 HTTP
健康检查，避免依赖容器安装工具。Head/CPU Worker 的 CPU、内存及数据湖
配置保持原值。此次空闲重建使 Ray 的临时 dashboard 历史重置；Dagster
运行历史和 S3 生产结果未被修改。

## 七、真实测试结果与阻断

| 项目 | 结果 |
| --- | --- |
| 控制器、设备与 Lease 单元测试 | 12/12 通过 |
| Helm 渲染合同回归测试 | 通过，覆盖两个新 profile、设备/卷/端口/TP1/Head Token 合同 |
| Python compile / git diff --check | 通过 |
| 默认 Helm lint | 通过 |
| autoscale16 Helm lint/template | 通过 |
| autoscale16 + site-example lint/template | 通过 |
| 完整 Dagster Definitions 加载、默认配置验证 | 通过 |
| 部署 server-side dry-run | 通过 |
| 真实 Head SA 身份的 Lease/scale/capacity dry-run | 通过，2 + 6，最终归零并释放 Lease |
| 十本端到端解析/清洗/QA | 未通过，S3 PutObject 拒绝，未进入 Ray 提交 |

两个测试 Run ID：

1. `820c34aa-c340-4c4d-bf86-9efb79cd75bc`：
   `inventory_source_documents` 写 manifest 时，MinerU bucket 返回 AccessDenied。
2. `3559ea60-4a28-43bb-8bcf-980ef5071f61`：
   独立测试位置改到 cleaned bucket 后，相同步骤仍返回 AccessDenied。

两次都未提交 Ray Job、未拉起 NPU Worker，不能虚构 Ray Job ID 或吞吐。
安全权限探针进一步确认 `stage1/platform-smoke` 可以 PUT/GET，但 DELETE
被拒绝；`stage2/platform-smoke` 和 MinerU `platform-smoke` 的 PUT 被拒绝。
这会阻止现有临时对象清理和原子发布，不能通过忽略错误绕过。

留有一份本轮新建的无敏感信息权限探针：

```text
s3://k12-cleaned-corpus/stage1/platform-smoke/autoscale16-permission-probe-04afac4d9aef4ed99fdf001f3e4c9fc8.json
```

当前凭据无法删除它，后续由有该前缀删除权限的账户清理；未修改原始
文档或现有生产输出。没有扩大 MinIO IAM 权限或替换成管理员凭据。

## 八、后续启动条件与入口

数据湖管理员需要为管线引用的 Secret 对应身份配置独立运行输出范围，
包括 GET/PUT、原子 COPY 所需的源 GET 和目标 PUT、临时对象 DELETE、
multipart 的中止/分片读取权限，以及必要的 bucket list。输入 PDF 和
原始生产结果保持只读。默认运行范围为：

```text
k12-mineru-output/autoscale-nojudge/<run_key>/mineru/
k12-cleaned-corpus/stage2/training-jsonl-collection-nojudge-autoscale-v1/runs/<run_key>/
```

不要授予原始 MinerU full-output 或原始 PDF 的删除/覆盖权限。
凭据通过现有 `k12-pipeline-s3` Secret 引用，不写入 values 或脚本。

权限合同满足后，从 Dagster UI 提交同一个 Job：

```yaml
ops:
  prepare_autoscale_nojudge_run:
    config:
      mineru_max_workers: 2
      qa_max_pods: 6
      qa_actors_per_pod: 2
      mineru_batch_size: 4
      inference_slots: 4
      count: 10
```

观察命令：

```bash
kubectl -n k12 get deployment,pods -w
kubectl -n k12 get lease k12-npu-pipeline -o yaml
kubectl -n k12 exec <worker-pod> -c <container> -- cat /tmp/npu-runtime/assigned.json
kubectl -n k12 exec <mineru-pod> -c ray-worker -- npu-smi info
```

正常任务完成后，应看到 MinerU/Qwen replicas=0、NPU Worker Pods 消失、
Lease 删除。当前预检查通过不代表 S3 写权限已满足；不应反复重试失败的
端到端 Job 来“碰运气”。完整运行规则参见 `AUTOSCALE_16_NPU.md`。
