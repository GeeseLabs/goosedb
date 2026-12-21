---
title: Coordinator 与无状态 Worker
description: 使用 goose serve 与无状态 goose worker 水平扩展 SQL 查询，配置双模 Shuffle、多阶段执行、弹性扩缩容至零与客户端连接。
source: /guide/cluster/coordinator-and-workers
---

# Coordinator 与无状态 Worker

客户端选择把查询发给哪个 Coordinator。到达服务端后，Coordinator 负责规划，决定自己执行还是租用 Worker。先用[同一条 SQL 验证客户端选址](../local-to-cluster.md)，再用本页的步骤观察 Worker 分配和回收。

Worker 通过 TCP 直接交换数据，查询之间不保留目录状态。Coordinator 在内存里跟踪作业，恢复作业需要回到原实例。

<ArchDiagram id="distributed-cluster" />

## 阶段内存预算

Coordinator 与 Worker 拥有各自独立的内存池，使轻量网关节点也能调度大内存计算节点。以 `--memory-limit 128MiB` 启动的 Coordinator 可将执行阶段派发到预算为 1,280 MiB 的 Worker，阶段默认可使用该 Worker 的完整配额。

Worker 的共享内存池默认使用可见内存的一半。显式设置更大的 `--memory-limit` 可以把池上限提高至指定值，最多为可见内存。例如，128 GiB 的独占节点可以将上限设为 104 GiB。所有并发阶段共用该池。容器内同一进程的多个 Worker 共用一份总账，以最大的活动预算为限。请给运行时、分配器和未计入池的缓冲区预留空间。

提交作业时可通过 `limits.memory_limit`（字节数）限制单个阶段的内存上限，实际生效值受调用方配额与 Worker 自身上限共同约束。例如传入 `536870912` 会将该阶段在每个 Worker 上的预算限制为 512 MiB。

分布式作业完成后，JSON 剖析结果的顶层包含 `stage_memory` 数组。每条记录列出阶段 ID、请求上限（未指定时为 `null`）以及参与 Worker 上报的实际生效上限（无上限内存池为 `null`）；该预算同时覆盖算子与交换缓冲区，且同一 Worker 上的并发阶段共享进程总预算。

## 启动集群与连接客户端

在本机试跑时，给 Coordinator 设置一个常驻名额，再手动启动一个 Worker。每条命令各用一个终端。用完后先在 Worker 终端按 Ctrl+C，再停止 Coordinator。

```sh
goose serve --http 127.0.0.1:8080 --min-workers 1
```

```sh
goose worker --join http://127.0.0.1:8080
```

`--min-workers` 指定池中至少保留多少个 Worker。默认 `manual` 模式下，进程启停由操作者或外部控制器负责。需要固定容量时，将最小值与实际启动的进程数设为一致，关闭 Worker 自身的空闲退出。

也可以从仓库根目录用 [Docker Compose](./operations-runbook.md) 启动一个 Coordinator 和两个常驻 Worker。跨主机部署前，请配置[认证与共享存储](./security-and-deployment.md)。以下两条命令各用一个终端，要求两个令牌文件和服务端工作区已就绪。Worker 在空闲时自行退出，适合由控制器补充进程的环境。

```sh
goose serve -w /etc/goose/Goosefile --http 127.0.0.1:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --token-file /etc/goose-auth/client-token

# 启动 Direct-TCP Worker（默认绑定 0.0.0.0:0 并自动探测朝向 Coordinator 的本地 IP；
# 防火墙或 NetworkPolicy 固定端口环境请传 --direct-bind 0.0.0.0:9001 或 --advertise <HOST:PORT>）
goose worker --join http://127.0.0.1:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token --threads 4 --idle-exit-secs 120
```

客户端通过 HTTP `/api/v1/jobs` 连接 Coordinator，认证时使用 `--token` 或 `--token-file`（环境变量 `GOOSE_TOKEN` / `GOOSE_TOKEN_FILE`）：

```sh
# CLI 单次远程查询与后台作业
goose --connect http://127.0.0.1:8080 --token-file /etc/goose-auth/client-token "CALL sample_query('tpch', 6)"
goose sql --connect http://127.0.0.1:8080 --token "$GOOSE_TOKEN" --detach "SELECT COUNT(*) FROM sample.tpch.lineitem"

# REPL 内动态切换至远程集群
goose sql
# 在交互提示符下输入：.connect http://127.0.0.1:8080 --token-file /etc/goose-auth/client-token
```

Python（`pygoose.connect("http://127.0.0.1:8080", token=...)`）、[TypeScript 与 Go 客户端](../embed/sdks.md) 共享同一套 Bearer 令牌协议。生产级 Kubernetes 清单、Prometheus 告警与滚动升级流程见 [集群运维手册](./operations-runbook.md)。

**共享输出路径**：`goose serve` 拒绝相对本地输出路径（如 `COPY ... TO './out.goose'`）；写入目标必须是已挂载的 Catalog、对象存储 URI 或共享绝对路径。

### Worker 传输与凭据隔离

Worker 通过专用集群令牌与 Coordinator 建立控制通道与点对点数据通道，不接触客户端 Bearer 凭据。

| 传输机制 | 启动参数 / 环境变量 | 注册、心跳与排空流程 |
| --- | --- | --- |
| **Direct TCP P2P（`--transport direct`，默认）** | `--join <COORDINATOR_URL>`（或 `GOOSE_COORDINATOR_URL`）；可选 `--direct-bind <HOST:PORT>`（启用集群认证或 `GOOSE_INSECURE_NO_AUTH=true` 时默认 `0.0.0.0:0`，否则为 `127.0.0.1:0`）；可选 `--advertise <HOST:PORT>` / `GOOSE_ADVERTISE_HOST` / `POD_IP`；以及 `--cluster-token-file <PATH>` | 从 `GET /api/v1/internal/worker/bootstrap` 获取元数据，经 `POST /api/v1/internal/worker/register` 注册，使用集群令牌认证 RPC，每 `3s` 发送心跳（`30s` 超时驱逐），并通过 `POST /api/v1/internal/worker/{id}/drain`（或管理员接口 `PATCH /api/v1/workers/{id}`）优雅排空。 |
| **出站 WebSocket 隧道（`--transport tunnel`）** | `--join <COORDINATOR_URL>`、`--transport tunnel`（或 `GOOSE_WORKER_TRANSPORT=tunnel`、`[server].worker_transport = "tunnel"`）与 `--cluster-token-file <PATH>`；**不绑定任何入站 TCP 端口** | Worker 主动通过 `GET /api/v1/internal/worker/channel` 与 Coordinator 建立认证 WebSocket 长连接，复用同一条双向通道承载阶段 RPC、流式结果回传、心跳、排空以及扫描预算扣减（`ChargeScanBytes`）；连接断开即刻标记离线，适合 NAT、七层代理与 Serverless 容器环境。 |

`--cluster-token-file`（`GOOSE_CLUSTER_TOKEN_FILE`、`[auth].cluster_token_file`）将内部 Worker HTTP/TCP RPC 与客户端鉴权隔离。通配监听（`0.0.0.0` / `::`）未显式设置广播地址时，Worker 通过朝向 Coordinator 的 UDP 路由查询自动选定出站本地 IP。Coordinator 在每个阶段载荷中内嵌预裁剪的扫描描述符与表级临时存储授权，实时汇总进度并在取消时排空活跃阶段。

## 多阶段执行、自适应扩缩容与双模 Shuffle

默认情况下，`--scale-out-threshold` 决定从多大规模开始考虑分布式执行。即使有可用 Worker，Coordinator 也可能根据核心数、数据交换开销和计划结构选择自己执行。估算扫描量超过 `--max-local-scan` 时，必须使用 Worker。

| 作业的 `progress.routing_reason` | 发生了什么 |
| --- | --- |
| `below_threshold` | 估算扫描量低于通常的分布式候选阈值，默认 64 MiB。 |
| `cold_prewarm` | 当前没有可用 Worker，扫描量仍低于冷启动阈值。Coordinator 执行本次查询，同时请求预热后续容量。 |
| `local_cost` | 已有 Worker，成本估算仍倾向于在 Coordinator 执行。 |
| `warm_lease` / `pool_lease` | 直接复用热池，或经资源池准入后取得租约。 |

冷启动阈值默认取 1 GiB 与分布式候选阈值的较大值。初始需求按每个 Worker 约 256 MiB 估算，受池上限约束。分布式只读查询内存不足时，可在上限内按两倍 Worker 数重试一次。

在 `Goosefile`、REPL（`set stage_execution_mode = "..."`）或作业请求中可选择多阶段执行策略：

| `stage_execution_mode` | 执行方式与适用场景 |
| --- | --- |
| `auto`（默认） | 按查询特征与阶段图自动选择流水线或物化边界 |
| `interactive` | 低延迟全流水线 MPP 执行；输出发布前若发生节点故障，基于扫描检查点整条重试 |
| `batch` | 阶段边界物化输出，支持单阶段分片重放（Stage-Fragment Replay）与阶段间自适应查询执行（AQE） |

分区数据通过 **64 个虚拟 Shuffle 桶**交换（发送端 `32 MiB` 信用窗口；Worker 收件箱上限为 `2 GiB` 或容器 cgroup 内存的 `15%`）。阶段间 AQE 会将小表关联输入自动切换为广播（`<= 16 MiB`），按每 Worker `64 MiB` 目标合并细碎分桶，并自动切分倾斜分桶（`>= 64 MiB` 且不低于中位数的 `8×`）。

| `--shuffle-mode`（`GOOSE_SHUFFLE_MODE`） | 数据交换行为 |
| --- | --- |
| `auto`（默认） | 当所有参与 Worker 均有直连 TCP 时走 `direct-tcp`；若多机查询包含出站隧道（无直连 TCP）Worker，自动切换至 `object-store`（单 Worker 查询仅在节点内完成，不依赖 `shuffle_uri`） |
| `direct-tcp` | Worker 之间通过 TCP 流式交换 Shuffle 分区，内存不足时溢写到各自节点的本地 `--scratch-dir/spill`；多机包含无直连隧道 Worker 时拒绝执行 |
| `object-store` | 通过远程对象存储 `--shuffle-uri`（`<shuffle_uri>/job_<id>/...`，远程 warehouse 默认自动派生 `<warehouse>/_goose_shuffle`）交换物化分区，作业结束后自动清理 |

两类临时存储职责完全解耦：**`--scratch-dir` 仅用于节点本地 spill 与 L2 对象缓存**（无盘或只读容器环境省略即可）；**`--shuffle-uri`（`GOOSE_SHUFFLE_URI`）必须为跨节点共享的远程对象存储 URI**（如 `s3://bucket/_goose_shuffle`），入口会直接拒绝本地目录路径。

在共享或公开只读 Flock 中，可在服务端 `Goosefile` 中为运维级存储凭证加上 `internal = true`（仅对 Coordinator 托管 Shuffle 及服务端显式绑定的 `mount ... { auth = secret.<name> }` 生效，对用户即席 SQL 与客户端 `Goosefile` 叠加层完全不可见），并配合 `goose serve --read-only`（`GOOSE_READ_ONLY=true`）强制只读沙箱边界。

## 多租户公平调度

多租户工作负载按租户权重（`tenant_id` 默认 `"default"`，`weight` 范围 `1..=10_000`，默认 `100`）成比例共享 CPU、远程 I/O 与集群槽位，无竞争时保持约 `1 ns` 的快速路径：

- **CPU 时间片**：多租户竞争时采用 `2.5 ms` 协作式时间片轮转与调用方挂起机制。
- **对象存储 I/O**：全局限制 `128` 个并发远程范围读取许可，按租户字节虚拟时间排序分配，并在查询中止或命中 `LIMIT` 时立即释放许可。
- **集群 Worker 槽位**：排队作业按最低租户虚拟运行时间调度（`>= 30 s` 防饥饿抢占，同租户内最短作业优先），并将租户权重下推至 Worker。

## 保护小规格 Coordinator

设置 `--max-local-scan 32MiB` 后，预计扫描超过 32 MiB 的计划必须拿到 Worker 才能执行。这条规则优先于冷热池阈值。计划只能在本机执行时，超限会返回 `quota_exceeded`。申请资源超时会返回传输错误。默认不设置这条限制。

这个阈值依据规划时的估算值决定执行位置。实际扫描和内存用量仍由作业的 `max_scan_bytes` 和服务端的 `--memory-limit` 控制。

复用上一次查询的内存结果时，如果编码大小上界在预算内，Worker 可以直接参与 Join。所有输入别名共享预算，计算时考虑最大 Worker 数、广播阈值和内存限制。已溢写为 Parquet 的结果和超过传输预算的输入仍留在 Coordinator。

### 在本机验证冷启动和回收

在仓库根目录中使用 Python 3.10 或更新版本运行以下命令。脚本在回环网络启动临时 Coordinator 和带认证的 webhook，按需创建两个 Worker 进程。

```sh
cargo build --bin goose
python3 scripts/verify-provisioning.py
```

脚本设置 `--max-local-scan 4MiB`，确保第一次聚合必须等待 Worker。收到 webhook 请求后，脚本启动两个进程。第一次应看到 `pool_lease`，第二次复用热池时应看到 `warm_lease`。脚本根据排空通知停止进程，再执行小查询，确认 Coordinator 仍可用。

### 对照作业与资源池

在上面的本机免认证服务运行期间，用第三个终端查看一次作业和整个池。启用认证后，读取池指标需要 `cluster:admin` 权限。

```sh
export GOOSE_CONNECT=http://127.0.0.1:8080
job_id=$(goose sql --detach "SELECT 42")
goose job wait "$job_id"
curl -fsS "$GOOSE_CONNECT/api/v1/cluster"
```

作业的 `needed_workers` 描述本次需求。集群响应中的 `autoscaler.desired_workers` 描述希望维持的总容量。预热时前者可以为零，后者可以大于零。申请资源的时间 `provisioning_ms` 已包含在 `pool_wait_ms` 中。详见[作业字段](../../../reference/api/protocols-and-console.md)。

`manual` 模式在 `GET /api/v1/cluster/autoscaler` 暴露容量计划，`webhook` 模式向外部服务推送同一份 `ProvisioningPlan`（包含 `coordinator_id`、`desired_workers` 以及每个 Worker 的 `generation` 与 `releasable`）。控制器应对照 `desired_workers` 扩容，并仅回收标记为 `releasable: true` 的排空实例。空闲超时只会把多余的 Worker 标记为排空。确认进程已退出，请检查进程管理器或容器状态。

要在本机持续运行一个控制器，或为算力服务编写适配器，请看[接入弹性算力服务](./provisioning.md)。

## 弹性扩缩容至零与池参数

通过 `--provisioner <KIND>`（`GOOSE_PROVISIONER`、`[pool].provisioner`）对接外部弹性伸缩器，支持无流量时将 Worker 缩容至 `0`：

| 伸缩器模式 | 关联参数 | 行为说明 |
| --- | --- | --- |
| `manual`（默认） | 无 | 在 `GET /api/v1/cluster/autoscaler` 暴露 `desired_workers`，供 KEDA 或外部伸缩器拉取 |
| `webhook` | `--provisioner-webhook <URL>`，可选 `--provisioner-webhook-token` | 在期望池规模变化时主动推送 JSON（受出站 SSRF 校验保护） |

| 启动参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--min-workers` / `--max-workers` | `0` / `16` | 期望 Worker 数量上下界（默认支持缩容至零） |
| `--idle-ttl-secs` | `120` | 标记多余的空闲 Worker 进入排空前等待的秒数 |
| `--max-local-scan` | 无 | 预计扫描量超过此值时必须使用 Worker，可通过 `[pool].max_local_scan` 或 `GOOSE_MAX_LOCAL_SCAN` 配置 |
| `--scale-out-threshold` | `64MiB` | 开始考虑使用热备 Worker 的扫描估算阈值 |
| `--drain-timeout-secs` | `25` | 收到 `SIGTERM` / `SIGINT` 时的优雅排空超时秒数 |
| `--idle-exit-secs` | 无 | `serve` 或 `worker` 空闲达到指定秒数后以状态码 `0` 自动退出 |

默认配置同时控制冷集群外扩阈值（`1 GiB`）、单 Worker 估算容量（`256 MiB`/Worker，每 Worker `4` 个并发槽位）以及扩容宽限与超时窗口（`3s` / `60s`）。

## TOML 配置文件与 `SIGHUP` 热重载

使用 `--config /etc/goose/server.toml`（或 `GOOSE_SERVER_CONFIG`）加载服务端配置；未知配置键会在启动阶段直接报错拒绝：

```toml
[server]
http = "0.0.0.0:8080"
workspace = "/etc/goose/Goosefile"
scratch_dir = "/scratch"
shuffle_mode = "auto"
drain_timeout_secs = 25

[auth]
cluster_token_file = "/etc/goose-auth/cluster-token"
token_file = "/etc/goose-auth/token" # 或配置 [[auth.tokens]]、hmac_* (HS256)、oidc_* (RS256/ES256 JWKS)，详见安全与多租户部署指南

[execution]
threads = 4
memory_limit = "512MiB" # 可选，每阶段的上限

[cache]
cache_disk = "4GiB"

[pool]
provisioner = "manual"
min_workers = 0
max_workers = 16
idle_ttl_secs = 120
```

在 Unix 系统上向 `goose serve` 发送 `SIGHUP` 会重新校验 `-w` / `--workspace` 指定的 `Goosefile`，校验通过后原子切换至新配置，不中断正在运行的查询；若新文件校验失败则保留原配置不变。

**多 Coordinator 粘性路由**：每个 Coordinator 仅在内存中维护本节点受理的作业状态，节点间不共享会话存储；负载均衡器需基于响应头 `X-Goose-Coordinator-Id`（或会话亲和性）将 `/api/v1/jobs/{id}*` 路由回原节点。
