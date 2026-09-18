# 16-NPU 自动生命周期任务修复记录

## 范围

任务：`k12_e2e_autoscale_nojudge_job`，固定 10 本测试书籍。
本次只修复本管线 Worker 拓扑、分配核验、控制器及相应权限。
未清空 MindX 故障记录，未修改全局 Volcano 配置，未重置 NPU，
未改动 MinIO IAM，未重建 Ray Head/CPU Worker，未覆盖原始或生产数据。

## 根因与修复

### 调度组语义不正确

原先两个 MinerU 副本属于同一个 Deployment/PodGroup。
已安装 Ascend Volcano v26.1.0 对 `NPUTaskNum > 1` 启用网络健康过滤。
MindX 当前报告 16 个设备网络不健康，导致 PodGroup 无可用拓扑并持续 Pending。
主机 `npu-smi` 显示设备 Health OK、无运行模型进程；设备插件同时报告
设备 IP 查询错误 `-8023`。本次没有将这些证据解释为已修复物理网络。

修复为独立 TP1 推理服务对应独立单副本 Deployment：

| 角色 | Deployment 数量 | 每个副本范围 | 每个 Pod NPU | 总上限 |
| --- | ---: | --- | ---: | ---: |
| MinerU | 2 | 0 或 1 | 2 | 4 |
| Qwen | 6 | 0 或 1 | 2 | 12 |

统一 Lease 控制所有槽位；按实际资源限制激活数量，最后逐个缩回 0。
命名保留原根 Deployment，子槽位增加数字后缀。
Selector 独立，Service 使用共同 workload label。RBAC 的 scale 权限只列出这 8 个名称。
部分扩容失败时已激活槽位仍被记录，确保 finally 清理。

### 设备分配环境字段缺失

第一次修复验证发现 Volcano `Ascend910` 注解与设备插件 `AscendReal`
不一致。模板缺少插件识别的确切 `ASCEND_VISIBLE_DEVICES` Downward API 字段。
当时立即中止本任务并完成清理，再为两类模型容器补齐：

```yaml
- name: ASCEND_VISIBLE_DEVICES
  valueFrom:
    fieldRef:
      fieldPath: metadata.annotations['huawei.com/Ascend910']
- name: ASSIGNED_NPU_DEVICES
  valueFrom:
    fieldRef:
      fieldPath: metadata.annotations['huawei.com/Ascend910']
- name: ASSIGNED_NPU_REAL_DEVICES
  valueFrom:
    fieldRef:
      fieldPath: metadata.annotations['huawei.com/AscendReal']
```

Supervisor 加载模型前要求两份分配完全一致，并通过 `npu-smi info -m`
转换物理/逻辑设备编号，核验 `/dev/davinci*`。各服务独立可见设备，TP=1。
首次启动可能因插件尚未回写 Real 注解被拒绝；重启后必须重新核验通过。
本次两个 MinerU Pod 各发生一次这种安全拒绝，随后分配一致且服务健康。
Privileged 容器仍可能看到全部设备文件，不宣称实现硬件访问安全隔离。

## 最新提交与已核验事实

- Dagster Run：`51a064ca-d29c-491d-9cb1-151bc7c5dd50`。
- Ray Job：`k12-autoscale-nojudge-51a064ca-d29`。
- Dagster：`http://110.120.0.3:30080`。
- 两个 MinerU Pod 已在 A3 Running：根槽物理/逻辑 `10,11`，子槽 `8,9`。
- 每个 Pod 两个端口 `30001/30002`：四个服务均有 `/health` 200 记录。
- 已观察到真实 `/v1/chat/completions` POST 200 和推理 running/waiting 指标。
- 两个 Ray Worker 已实际注册，每个 `CPU=64,NPU=2,MINERU_NPU=2`。
- 以上是启动及真实解析证据，不等于 10/10 完成或 Qwen 全生命周期通过。

02:39 UTC 的 Kubernetes 状态仍为 Running / Ready=false，事件显示
双端口 exec readiness probe 超过 5 秒。不能把启动健康检查通过等同于
Pod 持续 Ready；需要继续观察忙碌期间健康延迟及后续阶段。

Dagster 修复镜像：

```text
110.120.0.3:30670/container-images/platform/kcc-data-pipeline:0.5.3-autoscale16-20260918-r5
sha256:e4863d37b45cc0e706861c3a6934e01b77ce2bb300f14e94c12c1d8f8bd7eba3
```

本次输出全部使用独立 run key `51a064ca-d29`：

```text
s3://k12-mineru-output/npu-smoke/autoscale-nojudge/51a064ca-d29/
s3://k12-cleaned-corpus/stage2/npu-smoke/autoscale-nojudge/51a064ca-d29/
```

no-Judge 输出只允许标记 schema-valid-unjudged，不是 verified 训练数据。

## 代码与验证

- `autoscale_nojudge/lifecycle.py`：独立槽位、严格所有权、资源预算、逐槽扩缩容。
- `files/npu_worker.py`：调度/实际分配一致性检查和设备映射。
- `templates/mineru-worker.yaml`、`qwen-worker.yaml`：独立 Deployment 与设备环境字段。
- `templates/rbac.yaml`：8 个 scale 名称的最小授权。
- `scripts/clean_qa/apply_independent_workers.py`：空闲检查、server dry-run、独占备份。
- `tests/test_npu_lifecycle.py`：控制器、设备和故障清理测试。
- `tests/test_autoscale16_chart.py`：独立模板、RBAC、设备环境和资源约束检查。

本次复验：16 个控制器/设备测试通过，1 个 Helm render 合同测试通过，
autoscale16 + site profile `helm lint` 通过，`git diff --check` 通过。

迁移原始 Deployment/Role 备份：
`/home/admin/testpanxy/ray_job_test/autoscale16_20260918/backup/independent-workers.json`。
迁移前强制无活动任务、无 Lease、无 Worker Pod；不允许在活动运行中重跑迁移。

## 观测

```bash
kubectl -n k12 get pods -l k12.ai/workload=k12-platform-cpu-k12-clean-qa-pipeline-mineru -w
kubectl -n k12 get deployment | grep -E 'mineru|qwen'
kubectl -n k12 get lease k12-npu-pipeline -o yaml
```

当前控制平面通过 kubelet 读取 A3 日志存在 TLS handshake timeout，
排查中使用 A3 本机 `k3s crictl logs/exec` 只读获取模型日志；
这是独立运维问题，不应通过关闭 TLS 或扩大集群权限来绕过。

未执行 Git commit/push/PR。集群网络健康上报问题需单独排查，
本次只纠正独立服务不应进入分布式调度路径的配置。
