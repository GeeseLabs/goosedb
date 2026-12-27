---
title: 集群运维手册
description: GooseDB 集群的本地与 Kubernetes 生产部署、健康探针、优雅排空、Prometheus/Grafana 监控及 logforth JSON 日志排障指南。
source: /guide/cluster/operations-runbook
---

# 集群运维手册

Coordinator 和 Worker 使用同一个 `goose` 可执行文件，都支持只读根文件系统，并会根据 Linux cgroup 限额调整线程和内存配额。Coordinator 内置离线 Web Console，无需外部作业数据库。

## 1. 用 Docker Compose 启动本机集群

从仓库根目录使用官方镜像启动一个带 Web Console 的 Coordinator 和两个常驻 Worker（若需从本地源码构建镜像，附加 `-f deploy/compose.local.yaml --build`）。默认只在本机回环地址发布服务。

```sh
docker compose -f deploy/compose.yaml up -d --wait
```

在 `http://127.0.0.1:8080` 用默认开发令牌 `goose-dev-token` 打开 Web Console。可以在启动前设置 `GOOSE_CLIENT_TOKEN` 和 `GOOSE_CLUSTER_TOKEN` 来覆盖开发令牌。只有 Coordinator 接收客户端令牌。两个角色都从各自的内存文件系统读取集群令牌。

### 确认查询用到了 Worker

等 Console 的 **Cluster** 页面显示两个健康 Worker 后，在仓库根目录运行下面的命令。它使用当前源码的 Python 3.10+ 远端客户端，无需安装本地引擎。查询使用生成的整数，不需要准备数据文件。

```sh
PYTHONPATH="$PWD/python/src" python3 - <<'PY'
import os
import pygoose

token = os.environ.get("GOOSE_CLIENT_TOKEN", "goose-dev-token")
with pygoose.connect("http://127.0.0.1:8080", token=token) as db:
    job = db.submit("SELECT SUM(x) FROM range(0, 34000000) t(x)")
    job.wait(timeout=60)
    print(job.routing_mode, job.routing_reason, job.needed_workers)
    print(job.result().fetchone())
PY
```

总和应为 `(577999983000000,)`。若第一行是 `DistributedCluster warm_lease 2`，说明这次查询使用了两个 Worker。若看到 `LocalScaleUp`，请根据[调度原因](./coordinator-and-workers.md)检查阈值或成本判断。

### 调整容量和停止服务

如需调整静态 Worker 数量，直接扩缩 `worker` 服务副本数：

```sh
docker compose -f deploy/compose.yaml up -d --scale worker=4
```

用完后执行 `docker compose -f deploy/compose.yaml down`。该命令保留 Coordinator 的临时卷。如果之前的测试留下了 root 拥有的卷并在启动时遇到 `Permission denied`，可在启动前设置 `COMPOSE_PROJECT_NAME` 为新的项目名，使用新卷。

### 备份或迁移本地 Iceberg 仓库

本地 Iceberg 目录在 `_catalog/` 中记录表的规范化绝对路径。请备份整个仓库，恢复时将仓库挂载到 GooseDB 在宿主机或容器中看到的原路径。如果必须更改路径，请将表导出到新位置并重新注册。直接移动 `_catalog/` 会保留旧路径。

## 2. 生产级 Kubernetes 部署与健康探针

两个 Deployment 使用带版本标签的镜像 `ghcr.io/geeselabs/goosedb:<tag>`（确保 Coordinator 与 Worker 使用同一版本标签；本地从源码构建可用 `deploy/compose.local.yaml`）。Worker Deployment 默认运行固定静态池（`replicas: 2`）。

创建客户端和内部集群凭据，然后应用三个清单。

```sh
kubectl create secret generic goose-auth \
  --from-file=token=/secure/path/to/client-token \
  --from-file=cluster-token=/secure/path/to/cluster-token

export GOOSE_VERSION=v1.0.0-rc1
envsubst '${GOOSE_VERSION}' < deploy/k8s/coordinator.yaml | kubectl apply -f -
envsubst '${GOOSE_VERSION}' < deploy/k8s/worker.yaml | kubectl apply -f -
kubectl apply -f deploy/k8s/networkpolicy.yaml

kubectl rollout status deployment/goose-coordinator
kubectl rollout status deployment/goose-worker
```

可随时通过 `kubectl scale deployment/goose-worker --replicas=<N>` 调整静态 Worker 数量。

内置清单遵循以下生产基线：

- **存活与就绪探针**：Coordinator 暴露 `GET /healthz`（进程存活）与 `GET /readyz`（工作区加载完成且就绪；进入优雅排空后立即返回非就绪状态以便网关摘流）。
- **受限 Pod 安全标准（`restricted`）**：启用 `runAsNonRoot: true`、UID/GID `10001`、`seccompProfile: RuntimeDefault`、`readOnlyRootFilesystem: true`、`allowPrivilegeEscalation: false`、`capabilities.drop: [ALL]`，并将密钥卷权限设为 `0400`。
- **单 Coordinator 更新策略与优雅排空**：每个 Flock 运行单一活跃 Coordinator（`replicas: 1`，Helm Chart 强制校验）并使用 `strategy: type: Recreate`，确保旧 Coordinator 排空退出后新 Pod 再接管 Worker 注册与 `--state-uri` 租约；通过增减无状态 `goose-worker` 副本水平扩缩算力。Worker 配置 `preStop: sleep 5` 与 `terminationGracePeriodSeconds: 40`（大于默认的 `--drain-timeout 25s`），收到 `SIGTERM` 时主动向 Coordinator 发起 `drain` 并等待在飞片段排空。
- **cgroup 自动定容（80% 内存包络）**：Worker 默认省略 `--threads` 与 `--memory-limit`，使执行线程数、算子内存池（容器/宿主机内存上限的 **80%** 由并发阶段共享）与 Shuffle 收件箱上限（**15%**）随 Pod 资源规格自动缩放。
- **网络策略隔离（`networkpolicy.yaml`）**：Worker RPC 端口 `9001` 仅允许 `app: goose-coordinator` 与同集群 `app: goose-worker` Pod 访问；Coordinator 端口 `8080` 承载客户端 API、Web Console、健康探针与 Worker 心跳注册。

### 重启后保留作业状态

使用 `--job-store-tier object-store` 时，为每个运行中的 Coordinator 指定独立的 `--state-uri`。先停止旧实例，再让新实例接管同一前缀。新实例可按作业 ID 读取已完成的作业及其保留结果。首次读取旧实例未完成的作业记录时，新实例会将状态设为 `FAILED`，错误码为 `transport`。

使用相同的幂等键和请求内容重试会返回原作业，包括恢复后标记为失败的作业。写入可能已在重启前提交，仅凭失败记录无法判断。请先核实提交结果，再使用新键提交作业。

在 S3 或 R2 存储桶中为以下三个前缀分别设置生命周期规则。例如，需要保留七天时，可将每条规则都设为对象满七天后过期。

- `<state-uri>/jobs/` 保存作业记录。
- `<state-uri>/idempotency/` 保存幂等键与作业的映射。
- `<state-uri>/results/` 保存物化结果。

在规则中填写相对于存储桶的对象键前缀。保留期应长于最长作业运行时间与客户端重试或取回结果所需时间之和。各对象的创建时间可能不同。幂等键映射过期后，在新实例上重试可能再次执行 SQL。

#### 本地 S3 重启验证

仅在本机回环地址上使用以下 HTTP 和免认证配置。先启动本地 S3 服务，准备好 `Goosefile.toml`，并在两个终端中设置本地服务的 `AWS_ACCESS_KEY_ID` 和 `AWS_SECRET_ACCESS_KEY`。在两个终端执行以下环境变量设置。用 AWS CLI 建桶只需执行一次，桶已存在时跳过建桶命令。使用空的 `state/` 前缀。

```bash
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
export AWS_ENDPOINT_URL=http://127.0.0.1:9000
export AWS_ENDPOINT_URL_S3="$AWS_ENDPOINT_URL" AWS_ALLOW_HTTP=true
aws --endpoint-url "$AWS_ENDPOINT_URL" s3 mb s3://warehouse
```

在终端一启动协调器。

```bash
goose serve -w Goosefile.toml --http 127.0.0.1:8080 --insecure-no-auth --no-config \
  --job-store-tier object-store --state-uri s3://warehouse/state
```

在终端二用 Python 3 读取租约，首次应为 1。提交作业并等到 `SUCCEEDED`，保留此终端。

```bash
read_epoch() {
  aws --endpoint-url "$AWS_ENDPOINT_URL" s3 cp s3://warehouse/state/lease.json - |
    python3 -c 'import json,sys; print(json.load(sys.stdin)["epoch"])'
}
read_epoch
url=http://127.0.0.1:8080
job_id=$(goose sql --no-config --connect "$url" --detach -c 'SELECT 155 AS total')
goose job --no-config --connect "$url" wait "$job_id"
```

在终端一按 Ctrl+C，等旧进程退出后，原样重跑启动命令。在终端二确认 epoch 变为 2，并用原作业 ID 读回 `{"total":155}`，无需重新提交 SQL。

```bash
read_epoch
goose job --no-config --connect "$url" result "$job_id" --format jsonl
```

## 3. 升级与协议兼容性

当前 Worker 内部通信协议版本为 **v1**，握手与作业准入阶段都会校验交换哈希与 CTE 剖析标识的布局标记：

- **同协议版本与引擎版本内升级**：以 `replicas: 1`、`strategy: type: Recreate` 重建 `goose-coordinator`，待旧实例排空并释放 `--state-uri` 租约后由新实例接管，随后滚动升级 `goose-worker`。
- **跨越协议版本或布局变更**：
  1. 如需零停机切换，可部署一套短暂并行的蓝绿 Flock 并切流。
  2. 将 Coordinator 与 Worker 同步切换至同一镜像版本，随后在 Web Console 的 **Cluster** 页面或通过指标 `goose_healthy_workers` 确认所有节点处于 `HEALTHY` 状态。

## 4. 无重启热重载 `Goosefile`

更新 `ConfigMap/goose-workspace`（或宿主机上的 `/etc/goose/Goosefile`）后，向 `goose serve` 进程发送 `SIGHUP`：

```sh
kill -HUP "$(pidof goose)"
```

Coordinator 会在后台重新解析并校验新 `Goosefile`，通过后原子替换至新会话。正在运行的查询继续基于原有快照完成；若新文件存在语法错误或不可达挂载，服务端会记录错误并完整保留上一版生效配置。

## 5. 优雅排空（Drain）与节点维护

在对宿主机进行维护或缩容前，推荐使用 CLI（`goose worker list` / `drain` / `undrain`）、Web Console（**Cluster → Drain**）或管理员 HTTP 接口（需 `cluster:admin` 权限）优雅排空指定 Worker：

```sh
goose worker list --connect http://goose-coordinator:8080 --token "$GOOSE_ADMIN_TOKEN"
goose worker drain goose-worker-abcde --connect http://goose-coordinator:8080 --token "$GOOSE_ADMIN_TOKEN" --wait --timeout 60s
# 如需撤销排空并恢复调度：
goose worker undrain goose-worker-abcde --connect http://goose-coordinator:8080 --token "$GOOSE_ADMIN_TOKEN"
```

也可直接调用管理员 HTTP 接口：

```sh
curl -X PATCH http://goose-coordinator:8080/api/v1/workers/goose-worker-abcde \
  -H "Authorization: Bearer $GOOSE_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"state":"draining"}'
```

在请求体中传入 `GET /api/v1/cluster` 返回的十进制字符串 `generation`，可避免误排空同名的新实例。进入排空状态后，Worker 不再接收新任务。等待活跃分片完成后即可停止进程。

## 6. 无停机凭据轮换

- **客户端 JWT / OIDC 或静态令牌**：使用 OIDC 时直接在身份提供商（IdP）轮换密钥（JWKS 自动刷新）；使用静态作用域令牌时，先在 `server.toml` 的 `[[auth.tokens]]` 中追加新令牌摘要，通过 `POST /api/v1/cluster/reload` 或 `SIGHUP` 热重载 Coordinator，待客户端切换完毕后再移除旧条目。
- **内部集群令牌（`--cluster-token-file`，重叠密钥无停机轮换）**：按 [集群密钥轮换与热重载](./security-and-deployment.md#集群密钥轮换与热重载) 的三步重叠密钥流程操作（追加新密钥并热重载 Coordinator → 滚动重启 Worker 切至新密钥 → 将新密钥置顶并移除旧密钥）。

## 7. 监控告警（Prometheus 与 Grafana）

`goose serve` 在 `GET /metrics` 暴露 Prometheus 文本格式指标，接受最小权限的 `metrics:read` 作用域或 `cluster:admin`（请使用带 `metrics:read` Bearer Secret 的 Prometheus 抓取配置，勿在 Pod 上使用无鉴权注解）：

- **Kubernetes ServiceMonitor**：参考 [`deploy/k8s/servicemonitor.yaml`](https://github.com/GeeseLabs/GooseDB/blob/main/deploy/k8s/servicemonitor.yaml) 配置带 `metrics:read` 令牌 Secret 的受保护指标抓取。
- **Prometheus 告警规则**：应用 [`deploy/observability/prometheus-alerts.yaml`](https://github.com/GeeseLabs/GooseDB/blob/main/deploy/observability/prometheus-alerts.yaml)，覆盖 Coordinator 存活、排空卡死、队列积压、I/O 争用与 L2 磁盘缓存过载告警。
- **Grafana 监控看板**：导入 [`deploy/observability/grafana-dashboard.json`](https://github.com/GeeseLabs/GooseDB/blob/main/deploy/observability/grafana-dashboard.json)，实时观测 Worker 健康数、活跃/排队并发、L1/L2 对象缓存命中率、查询延迟与磁盘溢写速率、I/O 队列压力及多租户 WFQ 资源占比。

## 8. 分布式 `logforth` JSON 日志关联排障

`goose serve` 与 `goose worker` 通过 `logforth` 向 `stderr` 输出结构化执行日志，每条执行事件对应一行 JSON 对象（启动横幅同样写往 `stderr`）。从采集的日志文件中提取纯执行事件流：

```sh
jq -Rc 'fromjson? | select(.event != null)' coordinator.stderr > coordinator.jsonl
```

节点启动事件会记录服务版本、线程数、内存上限、文件描述符上限与 `--scratch-dir` 所在文件系统的可用字节数；Worker 启动事件还会列出共享内存池、Shuffle 收件箱预算与默认单阶段内存上限（`null` 表示无上限或不适用）。排查某条分布式作业时，按以下顺序跨节点关联事件：

1. **核对调度决策（`scheduling_decision`）**：按公开的 `job_id` 检索该记录，查看候选节点与最终选定的 Worker 列表，同时核对请求并行度、实际获批宽度、租用槽位数以及被排除的节点原因。
2. **排查缺失或离线节点**：若目标 Worker 未被选中，比对其注册代数与 `worker_offline` 或 `worker_probe_failed` 事件（心跳超时与传输层探测失败具有不同原因码）。Worker 会记录失败心跳及是否触发重新注册；结合 Worker 的 `registration_failed` 与 Coordinator 告警中的 Worker ID 和 HTTP 状态码，即可定位底层探测错误码与 OS `errno`（正常心跳不会逐周期刷屏）。
3. **跨节点追踪分片（`execution_id`）**：从 Coordinator 的 `execution_started.execution_id` 关联到各 Worker 本地日志。每条 `fragment_dispatch` 记录标明阶段号、逻辑分片、目标 RPC 地址与重放标记（`replay`）；Worker 以相同的 `execution_id` 记录分片启动与终态结果（当前事件不可用的字段输出为 JSON `null`）。
4. **审视成功执行的资源水位**：检查输出行数、算子输出字节、扫描字节、耗时微秒数、落盘字节与峰值内存。在 Linux 上，文件描述符峰值（FD peak）在分片边界及执行期间约每 `100 ms` 对进程级 `/proc/self/fd` 采样一次（自动扣除采样自身打开的描述符；并发分片共享进程级计数，不支持的平台输出 `null`）。
5. **定位失败与恢复事件**：将终态错误码与 OS `errno` 关联至对应的资源事件——文件类别会明确区分保留交换帧、接收端批次、算子溢写文件与数据源文件，传输探测错误则定位具体套接字；恢复记录会标明触发的是单阶段分片重放（Fragment Replay）还是整作业重试。

默认日志过滤级别为 `warn,goose_execution=info`。如需在基准对比时彻底关闭执行事件输出，可在 Coordinator 与所有 Worker 上设置 `RUST_LOG=warn,goose_execution=off`。所有结构化执行事件均自动剥离 SQL 原文、凭据、请求体与行数据。

## 9. 常见故障现象与快速处理

| 故障现象 | 常见原因 | 排查与处理措施 |
| --- | --- | --- |
| 启动报错 `non-loopback bind requires auth` | 监听 `0.0.0.0` 但未配置客户端或集群认证参数 | 挂载 `--token-file` 与 `--cluster-token-file`（本地测试可用 `--dev-token`） |
| Worker 无法加入集群 | `cluster-token` 不一致、Worker 广播的 `POD_IP` 不可达或端口 `9001` 被拦截 | 检查 `goose_healthy_workers`、Worker 日志、`POD_IP` 与 `networkpolicy.yaml` |
| 返回 `401 Unauthorized` 或 `403 AccessDenied` | 令牌缺失/过期、权限作用域不足（`/api/v1/cluster*`、`/api/v1/workers/{id}` 需 `cluster:admin`），或请求内含受限的本地/内网路径 | 核对令牌作用域；将共享目录挂载声明在服务端 `Goosefile` 中，不要在客户端请求里传本地路径 |
| `POST /api/v1/jobs` 返回 `409 Conflict` | 复用了相同的 `idempotency_key`，但 SQL、参数、`workspace` 或 `stage_execution_mode` 发生变化 | 每次修改查询文本或会话参数时生成新的 `idempotency_key` |
| 返回 `429 Too Many Requests` | 达到租户或调用方主体的并发配额上限 | 查看 `goose_tenant_active_queries` 与 `goose_queued_jobs`，或调高 `PrincipalQuota.max_concurrency` |
| 内存不足（OOM）或大量磁盘落盘 | 宽表关联或高基数聚合超出单阶段内存预算 | 确认 `/scratch` 挂载在磁盘 `emptyDir`（而非内存 `tmpfs`），在控制台 **Profile DAG** 检查落盘算子，将大型多阶段 ETL 切换为 `stage_execution_mode = "batch"` 或调高 Worker 内存上限 |
| 重启或跨实例轮询 `/api/v1/jobs/{id}` 返回 `404` / `409` | 作业状态已随旧 Coordinator 退出，或请求发往了不同 Flock | 每个 Flock 保持单活跃 Coordinator（`replicas: 1`、`strategy: type: Recreate`），需要跨重启读取作业结果时启用 `--job-store-tier object-store --state-uri` 并使用 `X-Goose-State-Id` |
