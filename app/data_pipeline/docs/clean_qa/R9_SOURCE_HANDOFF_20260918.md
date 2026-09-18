# r9 源码、生产参数与镜像交付核验

## 1. 交付范围和版本结论

核验日期：2026-09-18。namespace：`k12`，Helm 渲染 release 名：
`k12-platform-cpu`，对象前缀：`k12-platform-cpu-k12-clean-qa-pipeline`。

本轮交付完整模块源码 tar，不执行 Git commit/push。Fork 地址为
`https://github.com/panxy1019/kcc`；本地工作树是
`/home/admin/Desktop/sql/kcc-dagster-asset-demos`，分支
`feature/dagster-asset-demos`，HEAD `ba77f638e15af889e47d246fbc235b149be25d0f`。
HEAD 不是本次最终修复的完整提交；尚有未提交和未跟踪文件。
不能用当前远端分支或单独 `git archive HEAD` 替代此交付。

交付目录：`/home/admin/Desktop/sql/k12-r9-handoff-20260918/`。

```text
k12-r9-handoff-20260918/
├── README.md
├── source/app/data_pipeline/     # 完整模块，包含 Chart、values、tests、Dockerfile
├── evidence/
│   ├── live-runtime.json         # 23 个对象；不读取或导出 Secret
│   ├── rendered-production.yaml
│   ├── runtime-diff.json
│   ├── deployed-src.tar.gz
│   ├── r9-image-source-inventory.json
│   ├── r9-source-hashes.json
│   ├── full-source-comparison.json
│   ├── worktree-vs-r9-source.diff
│   └── source-sha256.json
└── validation-results.json
```

`source/app/data_pipeline/src/` 取自正在运行的 r9 webserver 容器；其余模块文件
取自当前工作树，包括未跟踪的 Chart launcher、tests 和 Dockerfile。
这是模块级完整源码，不包含整个 KCC 仓库、模型权重、Python 虚拟环境、镜像层、
数据湖数据或任何 credential。数据湖模块的已有源码只随模块保留，不部署新数据湖。

## 2. 源码核验发现

7 个 Dockerfile.autoscale16 overlay 文件与运行中 r9 文件 SHA256 全部一致。
全量 Python 源码比对共 140 个文件：131 个一致，8 个不同，1 个仅在镜像中。
8 个差异是继承基础镜像的文件，不是刚刚验证一致的 r9 overlay：

```text
clean_qa/mineru_dagster/definitions.py
clean_qa/mineru_dagster/ops/ray_job_ops.py
clean_qa/mineru_dagster/jobs/mineru_smoke_job.py
clean_qa/mineru_dagster/resources/ray_job_resource.py
clean_qa/mineru_dagster/sensors/__init__.py
clean_qa/k12_clean_qa_pipeline/dagster_defs/jobs.py
clean_qa/k12_clean_qa_pipeline/dagster_defs/stage2_jobs.py
clean_qa/k12_clean_qa_pipeline/dagster_defs/__init__.py
```

镜像独有：`clean_qa/mineru_dagster/tests/test_profiles.py`。
为避免以本地旧文件假冒运行版本，交付 tar 已使用容器源码，且全量重新验哈希；
本地工作树未被这些容器文件覆盖。具体内容差异保存在 evidence，不应盲目把
工作树全量 COPY 覆盖 r9 的运行源码。

`Dockerfile.autoscale16` 是 amd64 Dagster overlay，不是 MinerU 或 Qwen 镜像。
其基础镜像固定为：

```text
110.120.0.3:30670/container-images/platform/kcc-data-pipeline:0.5.2-asset-demos-20260915@sha256:529ec350df4a7930791aec93893ae761956238d27b367575e883c5104441a342
```

## 3. 最终镜像引用

### Dagster r9：本次最终已部署修复镜像

```text
110.120.0.3:30670/container-images/platform/kcc-data-pipeline:0.5.3-autoscale16-20260918-r9@sha256:5aedca9e61299a76b0f791d68623f3e9eaa330eb9c39152ecc32efb0747077cf
```

Deployment 的 webserver/daemon 均为上述引用；运行 Pod 的两个 imageID 均为同一
manifest digest，两个容器 ready=true。不得把 container config ID
`sha256:1abf3304...` 与 registry manifest digest 混淆。

### MinerU 与 Qwen：基础镜像 digest 未变

```text
MinerU / Qwen Ray bridge:
110.120.0.3:30670/container-images/platform/kcc-mineru-npu:official-v0.11.0-20260715-ray248-lake-20260716@sha256:878cce76d3e954cbddec8d7870d8d7288ce1e561fc52a99cf2d5346efee026ae

Qwen model container:
110.120.0.3:30670/container-images/platform/kcc-qwen-vllm-ascend:v0.21.0rc1-a3-20260713-s3@sha256:d6f9824f0460e1bc814e4eb2466c5dfd5878b821263c42bd1d17cc9b0504cc28
```

两个 MinerU 和六个 Qwen Deployment 均已核对。测试结束后 NPU replicas=0，
当前无 NPU Pod 可供 imageID 复核；这里的证据是当前模板引用及已完成的真实恢复测试。
Ray Head/CPU 使用 `0.4.0-cpu-528da6f`，digest
`f37687ea197794cbeb471505f193c19adbbb5e29133b245dff6c505dc1756718`，没有改成 r9。

无认证的 Registry manifest HEAD 三次均返回 401。本轮不读取或导出 registry token，
不声称完成了无认证 tag 查询；digest 核验依赖 Deployment 引用、实际 Pod imageID
及原构建/测试证据，后续安装还需要现有 imagePullSecret。

Qwen embedding 对齐保护是 launcher ConfigMap 启动时对容器可写层的显式、哈希门控修复，
不是基础镜像重新打包。必须同时交付 `files/npu_worker.py`、
`files/embedding_copy_guard.py`、`runtime.json` 和 profile 中的 guard 开关。

## 4. 真实 site values

新增 `helm/k12-clean-qa-pipeline/values-autoscale16-site-production.yaml`，
由 live 对象反推，按下列顺序渲染，而不是使用 site-example：

```bash
cd source/app/data_pipeline
helm lint helm/k12-clean-qa-pipeline \
  -f helm/k12-clean-qa-pipeline/values-autoscale16.yaml \
  -f helm/k12-clean-qa-pipeline/values-autoscale16-site-production.yaml
helm template k12-platform-cpu helm/k12-clean-qa-pipeline -n k12 \
  -f helm/k12-clean-qa-pipeline/values-autoscale16.yaml \
  -f helm/k12-clean-qa-pipeline/values-autoscale16-site-production.yaml \
  > rendered.yaml
```

关键参数：S3 endpoint 为 `http://minio-k12.k12-lake.svc.cluster.local:9000`；
credential Secret 名为 `k12-pipeline-s3`，key 为 `access-key`/`secret-key`。
拉镜像 Secret 为 `artifact-keeper-image-pull`。只记录 Secret 引用，不记录内容。
Qwen hostPath 为 `/home/admin/models/Qwen3.6-35B-A3B-w8a8`，容器 mountPath 为
`/models/Qwen3.6-35B-A3B-w8a8`，readOnly=true。
这是 Kubernetes 实际 hostPath 合同，不应用底层磁盘 mountinfo 路径替代。
Dagster 使用现有 PVC `k12-dagster-home` 和 ServiceAccount `k12-data-pipeline`。

Dagster 每容器 requests=1CPU/2Gi、limits=1CPU/4Gi；Head=1CPU/2Gi；
CPU Worker=8CPU/32Gi。MinerU 每 Pod=64CPU/256Gi/NPU2；
Qwen model=32CPU/192Gi/NPU2，bridge=8CPU/32Gi。
MinerU 上限2、Qwen上限6，各自初始0；Volcano 动态分卡，不固定物理设备号。
NPU 分配验证同时核对 Ascend910/AscendReal 与 npu-smi 逻辑映射。

live Dagster Service 为 ClusterIP:3000，不是当前 UI 的直接 NodePort。
`http://110.120.0.3:30080` 是既有平台入口，源码模块 Chart 不复制该外部入口。
MinerU/Qwen 采用 Pod 内 localhost HTTP，不新增模型 Service。

ConfigMap 中的 stage2.yaml 是历史通用 Stage2 smoke 配置，不等于本次 autoscale
Run 的有效 Launchpad 配置；本次 Run 使用独立的 npu-smoke/autoscale-nojudge 输出。
site values 中保留实测静态 ConfigMap 参数，但不得拿历史输出路径恢复本次 Run。

## 5. live / render 逐项 diff

19 个同名对象按关键运行字段比较，17 个一致、2 个不同；无 rendered-only 对象。
对比包含镜像、CPU/内存/NPU、env/Secret引用、节点选择、SA、挂载、探针、命令、
Ray group、ConfigMap、RBAC 与 Service；不是完整 API 对象字节级 diff。
API 注入默认值、Pod status、metadata 和 RBAC 集合顺序进行了规范化。

两个实际差异保存在 `evidence/runtime-diff.json`：

1. **MinerU launcher ConfigMap**：最新 Chart 共享 supervisor 增加 Qwen 专用 guard
   分支/辅助文件，并显式设置 MinerU guard=false；live MinerU 仍为上一版 supervisor。
   该分支仅 role=qwen 执行，MinerU 模型启动 commands/ports/timeout 保持一致。
2. **RayCluster**：Chart 的 Head 增加 namespace/prefix/memoryReserve env；live Head
   没有这些 env，提交 runtime_env 已提供所需 namespace/prefix。live CPU Worker
   有明确的 shell/Ray start 启动命令，原 Chart 交给 KubeRay 注入；当前成功 Worker
   是前者。后续完整 Helm 迁移必须保留该启动合同或单独验证 operator 注入，不能
   把此 diff 当作零差异升级。

live-only 对象：已有 dagster-ingress / ray-head-ingress NetworkPolicy、KubeRay
生成的 head-svc、外部 ServiceAccount。应保留，不做 prune/delete。
新 ray-internal policy 是叠加放行可信 Pod 的动态 Actor RPC，不替换旧策略。
Chart 的 MinerU probe 已补齐 live 的 timeoutSeconds=5；此项只更新源码模板，
本轮没有 apply，因为 live 已是5。

离线重跑对比：

```bash
python3 scripts/clean_qa/diff_runtime_snapshot.py \
  --snapshot ../../../evidence/live-runtime.json \
  --rendered rendered.yaml --output runtime-diff.json
```

新 `export_runtime_snapshot.py` 可只读重采集，明确排除 Secret，遇到 env 明文
credential 则拒绝导出。不要直接对 `live-runtime.json` 做 apply。

## 6. 验证和部署边界

25 个原有修复/生命周期测试通过；新增生产 site values 的 helm lint/template 通过，
git diff --check 通过。本轮只读审计并打包，没有执行 Helm upgrade、kubectl apply、
Worker 启动或新生产任务，没有修改 MinIO、原结果或 Git 历史。

最近真实恢复测试：Dagster `78c7d58d-31fe-47d5-8a74-b41d22a035af` SUCCESS，
Ray `k12-autoscale-nojudge-78c7d58d-31f` SUCCEEDED；10/10、QA384、MCQ369；
业务墙钟651.879秒。复用已完成 Stage1，未重跑 MinerU。no-Judge 产物严格为
schema_valid_unjudged，不能进入 verified 汇集器。

全量 Helm 迁移不是本次交付中已经完成的事项。未来只有在没有活跃 Job、
所有 NPU Worker=0、Lifecycle Lease 已释放时才允许升级；还需审计 CPU Worker
启动命令差异、平台入口、外部 SA/PVC/IAM、KubeRay/Volcano/Ascend/CANN 和模型文件。
无需重新建 MinIO，也不得创建明文 Secret 到 values 或 Git。
