---
title: v1.0 稳定策略
description: GooseDB v1.0 三级 SemVer 稳定分层、五大产品架构不变量、线协议演进契约与公开 GOOSE_* 环境变量白名单。
source: /reference/stability
---

# v1.0 稳定策略

本页定义 GooseDB `v1.0` 及 `1.x` 次版本在 SQL、CLI、配置文件、HTTP API、客户端 SDK、C11 ABI 与存储格式上的公开兼容边界。

## 五大产品架构不变量

1. **一套引擎，零客户端 Sizing**：客户端只连接嵌入会话、Coordinator URL 或具名 Flock（`--connect`、`pygoose.connect(...)`），不在查询侧传递节点数或 `XS`/`S`/`M`/`L` 规格。
2. **物理节点运维模型**：算力规格仅在进程启动或编排层配置（`--threads`、`--memory-limit`、`--node-size` 与静态 Worker 副本数）。
3. **零外部数据库单 Flock 控制面**：GooseDB 核心仅包含一个无状态 Coordinator 与静态 Worker 池；多 Flock 编排、自动扩缩容与计费归属外部平台层。
4. **本地暂存与远端对象存储严格分离**：`--scratch-dir` 仅存放单节点本地易失数据（缓存、算子溢写、本地层结果）；对象存储 Shuffle 必须显式配置 `--shuffle-uri`（绝不从 warehouse 路径隐式派生）；跨重启持久化作业状态使用 `--state-uri`（`--job-store-tier object-store`）。
5. **分层凭据与路径隔离**：非受信或只读远端请求无法访问宿主机路径、宿主环境变量/文件或服务端 `Goosefile.toml` 中的 `internal = true` 运营凭据；Worker 仅凭 `--cluster-token-file` 通过 `--transport direct|tunnel` 接入。

## SemVer 稳定分层

| 层级 | 覆盖表面 | `1.x` 兼容承诺 |
| --- | --- | --- |
| **Tier 1 · Stable（稳定）** | 分析型 SQL（`SELECT`、DML、带 `USING <format>` 与 `WITH (...)` 的格式中立 DDL、`AT (...)` 时间旅行、`system.*` 与 `information_schema.*` 视图、`SHOW`、`DESCRIBE`、`SET`/`RESET`、`read_<format>` 与 `iceberg_*` 表函数）；`goose` CLI 公开子命令与标志（不含 `goose flock`）；HTTP `/api/v1/*` 核心公开路由（`/api/v1`、`/api/v1/query`、`/api/v1/jobs*`、`/api/v1/uploads*`、`/api/v1/cluster*`）、请求/响应头、状态码与 21 个 `ErrorCode`（含 `not_supported`、`invalid_request`、`conflict`、`cas_conflict` 与不可重试的 `commit_unknown`）；[`Goosefile.toml`](./workspace-dsl.md)（含 `type = "cas"` 与 `"iceberg"` 别名）；5 段式 [`goose.toml` 与公开 `GOOSE_*` 白名单](/reference/configuration)；`goosedb` Rust 嵌入门面；16 符号 [C11 ABI (`goose.h`)](/reference/clients/c-abi)；[`pygoose`](/reference/clients/python) 12 个导出符号与 `pygoose.dbapi` PEP 249 接口；[`goose-profile-v1` (`.gprof.jsonl`)](./profile-format.md)；核心 Prometheus `/metrics` 指标名。 | **严格向后兼容。** `1.x` 次版本仅新增可选字段、参数、路由、函数或错误码；移除废弃项至少提前一个次版本公告并推迟至 `2.0`。 |
| **Tier 2 · Provisional（演进中）** | Worker 管理路由（`/api/v1/workers/{id}`）、[Go SDK（`sdks/go`）与 TypeScript SDK（`sdks/typescript`）](/reference/clients/sdks)、`goose flock` 子命令、`pygoose.Flock` 本地编排辅助、非门面 `goose-dataframe` 模块、内置 Web Console UI 结构与离线 HTML/SVG 剖析布局。 | 平滑演进；次版本经变更日志说明后可精细调整签名或界面细节，成熟后晋升 Tier 1。 |
| **Tier 3 · Internal & Experimental（内部与实验性）** | 原生 [`.goose` 文件格式](/reference/formats/goose-format)（`v1.0` 实验性，跨版本持久化存储请使用 Parquet 或 Apache Iceberg）、`/api/v1/internal/*` 内部 Worker 路由、Coordinator-Worker TCP/WebSocket 线协议、远端 Shuffle 临时对象布局、内部 Rust crate（`publish = false`）及未列入白名单的调试/测试 `GOOSE_*` 变量。 | 无跨版本兼容承诺；同一 Flock 内的 Coordinator 与 Worker 须运行一致版本。 |

## 线协议、配置与提交治理约定

- **JSON 响应与严格请求校验**：客户端须忽略未知 JSON 响应字段（超过 IEEE 754 安全范围的 64 位标识如 `generation` 编码为十进制字符串）。`goose.toml`、`Goosefile.toml`、`POST /api/v1/query` 与 `POST /api/v1/jobs` 均启用 `deny_unknown_fields`、非事务单 DML 脚本守卫（`>= 2` 条写语句返回 `400 invalid_sql`）、`limits` 资源限额、`write_origin` RBAC 写入来源校验、`ephemeral: true` 辅助查询隔离、`Idempotency-Key` 幂等重放与 `X-Content-SHA256` 上传校验。
- **CAS 与 Iceberg 提交契约**：`INSERT` 支持格式中立 `expected_version` 与 `commit.<key>`（兼容 Iceberg 别名 `expected_snapshot_id` 与 `summary.<key>`），在快照摘要中记录 `goose.idempotency_key` 防止重启重复提交，允许不改变表结构与分区规范的纯物理 `OPTIMIZE` `replace` 压缩对 `expected_version` / `expected_snapshot_id` 无缝快进，拦截 `adhoc` 抢注 `goose.managed_by`，并在每次 Iceberg 提交发布四项压缩健康水位（`goose.small_data_files`、`goose.puffin_dv_files`、`goose.delete_row_ratio`、`goose.unclustered_bytes`）。
- **统一 `bsize` 单位与 C11 `struct_size`**：所有配置与 CLI 参数严格区分十进制 SI（`KB`..`TB`）与二进制 IEC（`KiB`..`TiB`）；C11 选项与进度结构体通过 `struct_size` 实施前缀零扩展与未知非零尾字节拒绝；公开租户标签（`X-Goose-Tenant`、`tenant_id`）限定为 `1..=128` 位 ASCII `[A-Za-z0-9-_.:@/]`（默认 `"default"`）。

## 公开 Tier-1 `GOOSE_*` 环境变量白名单

各变量的对应 CLI 参数与默认值详表见 [`goose.toml` 与环境变量 (EN)](/reference/configuration)：

| 分组 | Tier-1 公开环境变量 |
| --- | --- |
| **配置与连接** | `GOOSE_CONFIG`、`GOOSE_SERVER_CONFIG`、`GOOSE_NO_CONFIG`、`GOOSE_CONNECT`、`GOOSE_TOKEN`、`GOOSE_TOKEN_FILE`、`GOOSE_CATALOG`、`GOOSE_WORKSPACE`、`GOOSE_WORKSPACE_AUTH_FILE`、`GOOSE_PROFILE`、`GOOSE_FLOCK_DIR` |
| **输出与诊断** | `GOOSE_FORMAT`、`GOOSE_TIMING`、`GOOSE_HISTORY`、`GOOSE_AI_CMD`、`GOOSE_ERROR_TRACE`、`GOOSE_AGENT_MODE`、`GOOSE_LOG_LEVEL`、`GOOSE_LOG_FORMAT` |
| **执行与缓存** | `GOOSE_THREADS`、`GOOSE_MEMORY_LIMIT`、`GOOSE_SCRATCH_DIR`、`GOOSE_REMOTE_SPILL_URI`、`GOOSE_CACHE_DIR`、`GOOSE_CACHE_DISK`、`GOOSE_CACHE_MEMORY`、`GOOSE_STATE_URI`、`GOOSE_JOB_STORE_TIER` |
| **服务端与安全** | `GOOSE_HTTP_ADDR`、`GOOSE_PG_PORT`、`GOOSE_READ_ONLY`、`GOOSE_ALLOW_LOCAL_PATHS`、`GOOSE_GRANTS`、`GOOSE_INSECURE_NO_AUTH`、`GOOSE_CORS_ALLOW_ORIGIN`、`GOOSE_CLUSTER_TOKEN_FILE`、`GOOSE_HMAC_SECRET`、`GOOSE_HMAC_SECRET_FILE`、`GOOSE_HMAC_ISSUER`、`GOOSE_HMAC_AUDIENCE`、`GOOSE_OIDC_ISSUER`、`GOOSE_OIDC_AUDIENCE`、`GOOSE_OIDC_JWKS_URI`、`GOOSE_TENANT_CLAIM`、`GOOSE_DEFAULT_TIMEOUT`（`GOOSE_DEFAULT_TIMEOUT_SECS`）、`GOOSE_DEFAULT_MAX_SCAN`、`GOOSE_MAX_CONCURRENT_JOBS`、`GOOSE_MAX_QUEUED_JOBS`、`GOOSE_SLOW_QUERY_MS`、`GOOSE_MAX_INPUT_ROWS`、`GOOSE_MAX_INPUT_BYTES`、`GOOSE_RESULT_CACHE_BYTES`、`GOOSE_DRAIN_TIMEOUT`（`GOOSE_DRAIN_TIMEOUT_SECS`）、`GOOSE_IDLE_EXIT`（`GOOSE_IDLE_EXIT_SECS`） |
| **集群与 Shuffle** | `GOOSE_COORDINATOR_URL`、`GOOSE_WORKER_TRANSPORT`、`GOOSE_ADVERTISE_HOST`（及 `POD_IP`）、`GOOSE_SCALE_OUT_THRESHOLD`、`GOOSE_MAX_LOCAL_SCAN`、`GOOSE_SHUFFLE_MODE`、`GOOSE_SHUFFLE_COMPRESSION`、`GOOSE_SHUFFLE_URI` |
