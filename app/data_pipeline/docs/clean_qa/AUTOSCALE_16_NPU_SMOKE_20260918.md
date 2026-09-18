# 16 NPU 自动伸缩：授权前缀调整与 Smoke 测试

## 1. 结论

2026-09-18 已将演示 Job 输出调整至现有 IAM 白名单，并部署、提交
`k12_e2e_autoscale_nojudge_job` 的固定 10 本 Smoke。
S3 权限验证和 manifest 写入成功。端到端测试未通过：Volcano 将 A3
全部设备视为不可分配，两个 MinerU Pod 均 Pending，未进入模型启动和解析。
在只读核实阻断原因后，向本次 Ray driver 发送 SIGINT，由其 finally
执行资源清理；没有修改 MindX、Volcano 配置或绕过设备隔离。

## 2. 修改范围

- `src/clean_qa/k12_clean_qa_pipeline/dagster_defs/autoscale_nojudge_job.py`：
  默认 output_root 改为 `stage2/npu-smoke/autoscale-nojudge`；
  MinerU 前缀改为 `npu-smoke/autoscale-nojudge/<run_key>`。
- `helm/k12-clean-qa-pipeline/values-autoscale16-site-example.yaml`：更新 Dagster 镜像。
- `docs/clean_qa/AUTOSCALE_16_NPU.md`：记录授权路径及旧 Launchpad 配置注意事项。

没有修改 IAM Policy、Secret、原始 PDF、生产结果、Worker 镜像或解析参数。
Ray Head 和 CPU Worker 没有重启；仅 Dagster 在确认无活动 Run 后滚动更新。

## 3. 实际执行记录

| 项目 | 值 |
| --- | --- |
| Dagster Job | `k12_e2e_autoscale_nojudge_job` |
| Dagster Run ID | `8cacf0ee-8718-4a6f-83d5-a8399a4434f4` |
| Ray Job ID | `k12-autoscale-nojudge-8cacf0ee-871` |
| 输入文档 | 现有固定 Smoke 清单，10 本 |
| MinerU 最大 Worker | 2，每个 2 NPU |
| Qwen 最大 Worker | 6，每个 2 NPU，2 个 TP1 endpoint |
| MinerU batch / inference slots | 4 / 4 |
| Dagster 最终状态 | FAILURE |
| Ray 最终状态 | FAILED，因阻断后主动 SIGINT 触发 KeyboardInterrupt |
| 解析 / Cleaning / QA 完成数 | 0 / 0 / 0 |

本次新建独立输出目录：

```text
s3://k12-mineru-output/npu-smoke/autoscale-nojudge/8cacf0ee-871/
s3://k12-cleaned-corpus/stage2/npu-smoke/autoscale-nojudge/8cacf0ee-871/
```

后者成功保存 `manifests/source.json`（10 本，4766 bytes）及
`stage2/_AUTOSCALING_EVENTS.json`（1465 bytes）。前者未生成解析结果。
检查后者该运行前缀，残留 `.tmp-*` 对象数量为 0。
本 Job 仍为 no-Judge 路径，其未来产物不得标记为 verified。

部署镜像：

```text
110.120.0.3:30670/container-images/platform/kcc-data-pipeline:0.5.3-autoscale16-20260918-r4
sha256:1908747080ea31e74de96e1de87091776666202cd10f46b0c6d73f520429b04c
```

## 4. 权限与代码验证

通过 Dagster 容器的实际 S3 环境验证两个授权前缀：

1. PUT 临时对象；COPY 至另一个临时名称；GET 验证；DELETE 两个临时对象。
2. 上传 17 MiB 对象，multipart threshold/chunk 为 16 MiB，concurrency=4。
3. HEAD 确认大小，然后删除临时对象。

以上均通过，所有本次权限探测对象已清理。没有使用 root 凭据执行写入测试。
授权仅允许删除匹配 `*.tmp-*` 的对象，不能以普通对象 DELETE 失败
推断原子写入缺少临时对象删除权限。

- 12 个 NPU 生命周期/设备映射单元测试通过。
- 新镜像中完整 Job 默认配置 `validate_run_config` 通过。
- 实际调用 prepare op，核实 MinerU/清洗前缀和 manifest bucket 合同通过。
- Docker 构建、推送、Dagster rollout 均成功。
- GraphQL 提交成功，前四个 Dagster 步骤成功，Ray Job 实际运行。
- `git diff --check` 通过。

## 5. 基础设施阻断证据

Volcano FailedScheduling：

```text
NPUResourceShortage: node don't have enough resource, req<2>, idle<0>
```

只读检查 `kube-system/mindx-dl-deviceinfo-a3-server-00`：

- `huawei.com/Ascend910-NetworkUnhealthy` 包含 Ascend910-0 至 Ascend910-15。
- 全部 16 个设备 fault_type 为 `CardNetworkUnhealthy`。
- fault_level / fault_handling 为 `PreSeparateNPU`。
- fault_code 为 `81078603`。
- 这是设备健康上报，不是 NPU Pod 占用导致的资源耗尽。

从本机 SSH 至 A3，执行只读 `npu-smi info`：

- npu-smi 26.0.rc1。
- 16 个设备 Health=OK，AICore=0%，HBM 约 2.8-3.1 GiB/64 GiB。
- 所有 NPU 均无运行进程。

两者描述不同的健康维度：npu-smi 汇总 Health=OK 不能证明设备网络状态
满足调度器要求。当前证据不足以认定网络故障是假阳性，因而未清空故障字段、
更改 Volcano 插件或通过 nodeName/全设备挂载绕过调度。

## 6. 清理结果与后续操作

Ray driver finally 中记录 MinerU draining / released / all_resources_released。
两个 Pending MinerU Pod 已移除；MinerU、Qwen replicas 均为 0；Lease 已释放。
Dagster、Ray Head、CPU Worker 保持 Running。未创建 Qwen Worker。

应先诊断设备网络故障及 MindX 上报，再重新提交同一个 Job。
无需再次调整 S3 权限。新运行将自动生成新 run_key，不覆盖本次或生产结果。
在旧 Launchpad 会话中，显式设置以下配置，避免旧 output_root 被缓存：

```yaml
ops:
  prepare_autoscale_nojudge_run:
    config:
      output_root: stage2/npu-smoke/autoscale-nojudge
      count: 10
      mineru_batch_size: 4
      inference_slots: 4
      mineru_max_workers: 2
      qa_max_pods: 6
      qa_actors_per_pod: 2
```

Dagster 入口：`http://110.120.0.3:30080`。
本轮没有提交、推送 Git 或发起 PR。
