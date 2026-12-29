---
title: Coordinator 与无状态 Worker
description: 使用 goose serve 与无状态 goose worker 水平扩展 SQL 查询，配置双模 Shuffle、多阶段执行、静态集群调度与客户端连接。
source: /guide/cluster/coordinator-and-workers
---

# Coordinator 与无状态 Worker

客户端选择把查询发给哪个 Coordinator。到达服务端后，Coordinator 负责规划，决定自己执行还是租用 Worker。先用[同一条 SQL 验证客户端选址](../local-to-cluster.md)，再用本页的步骤观察静态 Worker 池的调度方式。

Worker 通过 TCP 直接交换数据，查询之间不保留目录状态。Coordinator 在内存里跟踪作业，恢复作业需要回到原实例。

<ArchDiagram id="distributed-cluster" />

## 阶段内存预算

Coordinator 与 Worker 拥有各自独立的内存池，使轻量网关节点也能调度大内存计算节点。以 `--memory-limit 128MiB` 启动的 Coordinator 可将执行阶段派发到预算为 1,280 MiB 的 Worker，阶段默认可使用该 Worker 的完整配额。

Worker 的共享内存池默认使用可见内存（Linux cgroup 上限或宿主机 RAM）的 **80%**（默认 4 并发槽位下每槽 `20%`）。显式设置 `--memory-limit` 可按需调整上限，例如 128 GiB 的独占节点可以显式设为 `104GiB`。所有并发阶段共用该池。请给运行时、分配器与 Shuffle 收件箱（默认 `15%` 上限，最高 `2 GiB`）预留空间。

提交作业时可通过 `limits.memory_limit`（字节数）限制单个阶段的内存上限，实际生效值受调用方配额与 Worker 自身上限共同约束。例如传入 `536870912` 会将该阶段在每个 Worker 上的预算限制为 512 MiB。

分布式作业完成后，JSON 剖析结果的顶层包含 `stage_memory` 数组。每条记录列出阶段 ID、请求上限（未指定时为 `null`）以及参与 Worker 上报的实际生效上限（无上限内存池为 `null`）；该预算同时覆盖算子与交换缓冲区，且同一 Worker 上的并发阶段共享进程总预算。

## 启动集群与连接客户端

在本机试跑静态集群时，在两个终端分别启动 Coordinator 和 Worker。用完后先在 Worker 终端按 Ctrl+C，再停止 Coordinator。

```sh
goose serve --http 127.0.0.1:8080
```

```sh
goose worker --join http://127.0.0.1:8080
```

按实际需求启动固定数量的 Worker 进程即可：无 Worker 注册时，允许本地执行的查询零等待在 Coordinator 执行；有健康 Worker 注册后，Coordinator 直接派发到空闲 Worker，满载时排队等待空闲槽位。

也可以从仓库根目录用 [Docker Compose](./operations-runbook.md) 启动一个 Coordinator 和两个常驻 Worker。跨主机部署前，请配置[认证与共享存储](./security-and-deployment.md)。以下两条命令各用一个终端，要求两个令牌文件和服务端工作区已就绪。

```sh
goose serve -w /etc/goose/Goosefile --http 127.0.0.1:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --token-file /etc/goose-auth/client-token

# 启动 Direct-TCP Worker（默认绑定 0.0.0.0:0 并自动探测朝向 Coordinator 的本地 IP；
# 防火墙或 NetworkPolicy 固定端口环境请传 --direct-bind 0.0.0.0:9001 或 --advertise <HOST:PORT>）
goose worker --join http://127.0.0.1:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token --threads 4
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

## 多阶段执行、静态集群路由与双模 Shuffle

默认情况下，`--scale-out-threshold` 决定从多大规模开始考虑分布式执行。即使有健康 Worker 注册，Coordinator 也可能根据核心数、数据交换开销和计划结构选择自己执行。估算扫描量超过 `--max-local-scan` 时，必须使用 Worker。

| 作业的 `progress.routing_reason` | 发生了什么 |
| --- | --- |
| `below_threshold` | 估算扫描量低于分布式候选阈值，默认 64 MiB。 |
| `local_cost` | 已有 Worker，成本估算仍倾向于在 Coordinator 执行。 |
| `local_only` | 当前无健康 Worker，或计划只能在 Coordinator 执行。 |
| `warm_lease` / `pool_lease` | 直接复用空闲 Worker，或经静态资源池排队后取得租约。 |

初始并行宽度按每个 Worker 约 256 MiB 估算，受当前健康 Worker 总数约束。分布式只读查询内存不足时，可在健康 Worker 总数上限内按两倍 Worker 数重试一次。

在 `goose.toml`（`[execution]`）或作业请求（`stage_execution_mode`）中可选择多阶段执行策略：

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
| `object-store` | 通过显式配置的远程对象存储 `--shuffle-uri`（`<shuffle_uri>/job_<id>/...`）交换物化分区，作业结束后自动清理 |

两类临时存储职责完全解耦：**`--scratch-dir` 仅用于节点本地 spill 与 L2 对象缓存**（无盘或只读容器环境省略即可）；**`--shuffle-uri`（`GOOSE_SHUFFLE_URI`）必须显式指定为跨节点共享的远程对象存储 URI**（如 `s3://bucket/goose-shuffle`，不会从 warehouse 路径隐式派生），入口会直接拒绝本地目录路径。

在共享或公开只读 Flock 中，可在服务端 `Goosefile` 中为运维级存储凭证（如 `[auth.<name>]` 配合 `type = "aws_chain"` 等）加上 `internal = true`（仅对 Coordinator 托管 Shuffle 及服务端显式绑定的 `[catalogs.<name>]` 生效，对用户即席 SQL 与客户端 `Goosefile` 叠加层完全不可见），并配合 `goose serve --read-only`（`GOOSE_READ_ONLY=true`）强制只读沙箱边界。

## 多租户公平调度

多租户工作负载按租户权重（`tenant_id` 默认 `"default"`，`weight` 范围 `1..=10_000`，默认 `100`）成比例共享 CPU、远程 I/O 与集群槽位，无竞争时保持约 `1 ns` 的快速路径：

- **CPU 时间片**：多租户竞争时采用 `2.5 ms` 协作式时间片轮转与调用方挂起机制。
- **对象存储 I/O**：全局限制 `128` 个并发远程范围读取许可，按租户字节虚拟时间排序分配，并在查询中止或命中 `LIMIT` 时立即释放许可。
- **集群 Worker 槽位**：排队作业按最低租户虚拟运行时间调度（`>= 30 s` 防饥饿抢占，同租户内最短作业优先），并将租户权重下推至 Worker。

## 保护小规格 Coordinator

设置 `--max-local-scan 32MiB` 后，预计扫描超过 32 MiB 的计划必须拿到 Worker 才能执行。计划只能在本机执行时，超限会返回 `quota_exceeded`。当前无健康 Worker 时会立即返回传输错误。默认不设置这条限制。

这个阈值依据规划时的估算值决定执行位置。实际扫描和内存用量仍由作业的 `max_scan_bytes` 和服务端的 `--memory-limit` 控制。

复用上一次查询的内存结果时，如果编码大小上界在预算内，Worker 可以直接参与 Join。所有输入别名共享预算，计算时考虑健康 Worker 数、广播阈值和内存限制。已溢写为 Parquet 的结果和超过传输预算的输入仍留在 Coordinator。

### 对照作业与资源池

在上面的本机免认证服务运行期间，用第三个终端查看一次作业和整个池。启用认证后，读取集群指标需要 `cluster:admin` 权限。

```sh
export GOOSE_CONNECT=http://127.0.0.1:8080
job_id=$(goose sql --detach "SELECT 42")
goose job wait "$job_id"
curl -fsS "$GOOSE_CONNECT/api/v1/cluster"
```

作业的 `needed_workers` 描述本次需求，`progress.pool_wait_ms` 记录等待获取 Worker 租约的耗时（排查 Coordinator 准入排队延迟请查看 `job.queue_ms` 或提交/启动时间戳）。集群响应中的 `metrics` 汇总健康/排空 Worker 数量、活跃/排队查询数与总核数。详见[作业字段](../../../reference/api/protocols-and-console.md)。

## 连接 PostgreSQL 客户端

`--pg-port` 在 HTTP 绑定地址上接受使用 PostgreSQL 3.0 协议的客户端：

```sh
goose serve ./lake --pg-port 5432 --token-file /etc/goose-auth/client-token
PGPASSWORD="$(cat /etc/goose-auth/client-token)" psql -h 127.0.0.1 -U analyst lake
```

密码即客户端 token，仅由它决定身份，用户名和数据库名只作展示。查询以作业方式运行，与 HTTP 共用 scope、catalog 规则、配额、超时和只读模式，每次请求前都会重新校验 token。未启用客户端认证时，除非设置 `--insecure-no-auth`，否则只能绑定回环地址。

- 该端口不提供 TLS，token 以明文传输。远程客户端请使用私有网络或 TLS 隧道。
- 查询可以放在 `BEGIN`、`COMMIT`、`ROLLBACK` 之间，但每条查询读取各自的快照。事务块内的写语句无法回滚，因此会报错；写入时请在驱动中启用 autocommit。
- `SET statement_timeout`、`SET default_transaction_read_only` 与 `SET search_path`（设置未限定表名的主 Schema）会生效，其他会话设置仅为兼容而接受，不影响查询结果。
- 提供只读的 `system.*`（`catalogs`、`schemas`、`tables`、`views`、`columns`、`table_properties`、`settings`、`functions`）与 ANSI `information_schema.{schemata, tables, views, columns}` 视图，同时支持 `SHOW` 与 `DESCRIBE`。此外还提供部分 `pg_catalog` 兼容视图：`pg_namespace`、`pg_type`、`pg_class`、`pg_attribute`、`pg_tables`、`pg_views` 与 `pg_am` 返回真实元数据，`pg_index`、`pg_description`、`pg_attrdef`、`pg_constraint` 作为空兼容视图提供，并响应 `version()`、`current_database()`、`current_schema()`、`current_user` 等连接探测；查询未实现的 `pg_catalog` 视图仍会报错。
- `UINT64` 列以 `NUMERIC` 发送，`VARIANT` 列以 `JSON` 发送。`TIMESTAMP` 不带时区，值为 UTC。

## 静态池路由与生命周期参数

| 启动参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--max-local-scan` | 无 | 预计扫描量超过此值时必须使用远端 Worker，可通过 `[server].max_local_scan` 或 `GOOSE_MAX_LOCAL_SCAN` 配置 |
| `--scale-out-threshold` | `64MiB` | 开始考虑分发到健康 Worker 的扫描估算阈值 |
| `--drain-timeout` | `25s` | 收到 `SIGTERM` / `SIGINT` 时的优雅排空超时（`GOOSE_DRAIN_TIMEOUT` / `GOOSE_DRAIN_TIMEOUT_SECS`，兼容旧别名 `--drain-timeout-secs`） |
| `--default-timeout` | 无 | 默认单作业超时时间，如 `5m`（`GOOSE_DEFAULT_TIMEOUT`，兼容旧别名 `--default-timeout-secs`） |
| `--idle-exit` | 无 | `serve` 或 `worker` 空闲达到指定时长后以状态码 `0` 自动退出（`GOOSE_IDLE_EXIT` / `GOOSE_IDLE_EXIT_SECS`） |

## TOML 配置文件与 `SIGHUP` 热重载

使用 `--config /etc/goose/server.toml`（或 `GOOSE_SERVER_CONFIG`）加载服务端配置；未知配置键会在启动阶段直接报错拒绝：

```toml
[server]
http = "0.0.0.0:8080"
workspace = "/etc/goose/Goosefile"
shuffle_mode = "auto"
drain_timeout = "25s"
scale_out_threshold = "64MiB"

[auth]
cluster_token_file = "/etc/goose-auth/cluster-token"
token_file = "/etc/goose-auth/token" # 或配置 [[auth.tokens]]、hmac_* (HS256)、oidc_* (RS256/ES256 JWKS)，详见安全与多租户部署指南

[execution]
threads = 4
memory_limit = "512MiB" # 可选，每阶段的上限
scratch_dir = "/scratch"
cache_disk = "4GiB"
```

在 Unix 系统上向 `goose serve` 发送 `SIGHUP` 会重新校验 `-w` / `--workspace` 指定的 `Goosefile`，校验通过后原子切换至新配置，不中断正在运行的查询；若新文件校验失败则保留原配置不变。

**单 Flock 单活跃 Coordinator 模型**：每个 Flock 运行单一活跃 Coordinator（`replicas: 1`、`strategy: type: Recreate`），通过增加无状态 Worker 水平扩展算力；客户端在 `/api/v1/jobs/{id}*` 后续请求中自动携带 `X-Goose-Coordinator-Id`（启用 `--state-uri` 时也接受 `X-Goose-State-Id`）以核验归属。
