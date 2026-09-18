# 16 NPU 自动调度启动前检查

## 结论

2026-09-18 对 `k12_e2e_autoscale_nojudge_job` 完成真实集群只读检查。
Dagster Job 默认配置有效，10/10 输入 PDF 可读取，但未提交执行：设备安全与自动伸缩
前置条件不满足。本轮没有修改集群配置、停止已有服务或写入数据湖产物。

## 已通过

- `a3-server-00` Ready，具有 `accelerator-type=module-a3-16`。
- 节点可分配 `huawei.com/Ascend910=16`。
- Volcano scheduler/controller Running，PodGroup CRD 存在。
- 当前 MinerU 和 Qwen Deployment 模板已经有 `schedulerName: volcano` 与该节点标签。
- Dagster `k12_e2e_autoscale_nojudge_job` 的默认配置 GraphQL 校验通过。
- 默认 10 本输入 PDF 的 S3 HEAD 全部成功；只读取对象元数据，没有下载 PDF。
- 检查时没有 active Dagster Run 或 active Ray Job。

## 阻断一：实际设备不遵守调度结果

当前 MinerU Pod：

```text
k12-platform-cpu-k12-clean-qa-pipeline-mineru-5fd7f64b74-nrhsz
```

调度注解：

```yaml
huawei.com/Ascend910: Ascend910-4,Ascend910-5
```

应用配置与启动脚本仍固定：

```text
MINERU_PHYSICAL_DEVICES=14,15
start_service a 14 30001 0-31
start_service b 15 30002 32-63
```

容器 `npu-smi info` 显示物理 14、15 上各约 34,300 MB / 34,244 MB HBM 使用，
推理进程对应容器内 PID 286 / 1204。容器是 privileged，能看到全部
`/dev/davinci0..15`，所以仅检查设备文件存在不能证明这些设备被调度器分配给了该 Pod。

现有 `discover_npu_mapping.py` 从用户指定的 14/15 中筛选设备，并没有与 Volcano
实际分配做交叉校验；这会使调度器账本与实际 HBM 占用不一致。

继续拉起 QA Worker 可能把实际仍有 MinerU 进程使用的设备再次分配给 QA，因此 fail-closed。

## 阻断二：当前 RayCluster 不支持所需伸缩

```text
RayCluster: k12-platform-cpu-k12-clean-qa-pipeline-k12-clean-qa
enableInTreeAutoscaling: false
workerGroupSpecs: 仅 cpu-data-worker
```

当前 MinerU 是独立 Deployment，通过 `ray start` 加入 Ray，不是 KubeRay autoscalable
Worker Group。当前 Qwen Deployment replicas=0。

旧 driver 通过 placement group 请求专用资源：

```text
MinerU: STRICT_PACK，两份 CPU=32、NPU=1、MINERU_NPU=1
QA: STRICT_PACK，两份 CPU=1、qa_vllm_npu=1
```

独立 Deployment replicas=0 不会因为上述 Ray 资源需求自动扩容；RayCluster 必须有匹配
的 Worker Group 与可运行的 autoscaler，或明确实现 Deployment lifecycle 控制。

## 阻断三：旧 Job 不是 16 设备版本

```text
mineru_batch_size=4
qa_max_pods<=3
qa_actors_per_pod=2
MinerU 两个 Serve，固定 Actor logical_id=14/15
QA 设备信息与观察节点基于 qa-8-9 / qa-10-11 / qa-12-13
```

因此其现有上限为两个 MinerU 加六个 QA，共八个逻辑设备。`nodeSelector` 选择 16 设备
节点不代表一个任务自动使用全部 16 设备，也不会移除 driver 和可视化代码中的上限。

## 修复顺序与验收

1. 建立实际分配的权威输入：Ascend 插件运行时设备列表，或通过 Pod 身份读取分配注解。
   不能把 Deployment 模板上的请求注解当成最终分配结果；调度器会修改 Pod 分配。
2. 用运行时分配与 `npu-smi info -m`、设备文件、可见环境变量交叉核验；不一致时退出。
3. MinerU Serve、MinerU Hybrid Actor、Qwen Serve 与 QA Actor 全部使用同一运行时映射，
   元数据明确区分 logical ID、physical ID、Pod、Serve，不再从 Pod 名猜测真实物理卡。
4. 审计当前独立 MinerU 服务所有权并通过其控制器滚动更新；不要直接杀不明宿主机进程。
5. 恢复可伸缩 MinerU/QA Worker Group，或采用明确的 Deployment lifecycle controller；
   不混用两个控制器管理同一副本。NPU 模板使用 Volcano 与 A3 selector，初始 replicas=0。
6. 首先让原 10 本、`mineru_batch_size=4` 的八设备能力通过端到端 smoke，验证安全映射、
   scale-up、健康、书籍流水、no-Judge 隔离、scale-to-zero。
7. 再移除 QA 三 Pod 上限并动态生成观察节点。若保持两个 MinerU，则 16 设备上限为
   一个双设备 MinerU Pod加七个双设备 QA Pod；这是容量方案，不是当前已验证配置。
8. 扩容前核算 CPU/内存请求与宿主机余量。当前每个双设备 Pod 约 256Gi，直接复制八份
   总计 2Ti，超过节点可分配约 2013Gi 且没有系统余量，不能照搬。
9. 使用小规模正确性测试后逐步升容量，按吞吐与队列扩容，不强制无积压时占满所有 NPU。

## 可重复执行的只读检查

脚本：`app/data_pipeline/scripts/clean_qa/preflight_autoscale_npu.py`。

在有 kubectl 权限的工程目录运行：

```bash
python3 app/data_pipeline/scripts/clean_qa/preflight_autoscale_npu.py
```

在 k3s 节点可指定：

```bash
sudo python3 preflight_autoscale_npu.py --kubectl '/usr/local/bin/k3s kubectl'
```

脚本只执行 `get`，不会提交 Job 或修改资源。失败返回 2，基础检查通过返回 0。
它不是完整的上线验收；模型健康、输入合同、driver 上限和实际 NPU 进程仍需单独核验。

## 本轮实际执行状态

```text
Dagster Schema: passed
S3 input HEAD: 10/10 passed
Volcano and node: passed
NPU runtime allocation: blocked
Ray autoscale prerequisites: blocked
16-device driver/UI capacity: not implemented
New Dagster Run: not submitted
Cluster mutation: none
Production data mutation: none
```
