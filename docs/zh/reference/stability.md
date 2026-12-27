---
title: v1.0 稳定接口与约定契约
description: GooseDB 首个稳定版本（v1.0）的三级稳定分层、SemVer 兼容承诺、架构不变量、字节单位标准与公开环境变量白名单。
source: /reference/stability
---

# v1.0 稳定接口与约定契约

本页定义 GooseDB 首个稳定版本（`v1.0`）的对外接口边界与演进规则，明确区分长期 SemVer 稳定承诺、演进中接口与内部实现细节。

## 五大产品架构不变量

所有 `1.x` 版本严格遵守以下五项核心不变量：

1. **一套引擎，零客户端 Sizing**：客户端只连接逻辑端点或 Flock（`--connect` 或 `pygoose.connect(...)`），绝不在查询侧传 `XS`/`S`/`M`/`L` 或节点数。
2. **物理节点运维模型**：运维在启动/编排层声明单节点物理规格（`--threads`、`--memory-limit` 或推荐预设 `--node-size`）与静态 Worker 数量（本地 Flock 通过 `--workers`，Kubernetes/Compose 通过静态副本数）。
3. **单 Flock 轻控制面**：GooseDB 核心严格止步于“1 个无外部数据库依赖的轻量 Coordinator + 静态 Worker 池”；多 Flock 舰队编排、自动扩缩容、计费与控制面留在外部平台层。
4. **本地暂存与远端对象存储严格解耦**：`--scratch-dir` 仅用于单节点本地易失状态（对象缓存、算子溢写、本地模式结果）；远端 Shuffle 走 `--shuffle-uri`，跨重启作业状态与结果持久化走 `--state-uri`（`--job-store-tier object-store`）。
5. **三层凭据与路径隔离**：只读或非受信远端客户端无法触碰宿主机路径及服务端 `Goosefile` 中的 `internal = true` 运营密钥；Worker 通过 `--transport direct|tunnel` 接入 Coordinator。

## 三级稳定承诺

| 层级 | 覆盖范围 | `1.x` 兼容承诺 |
| --- | --- | --- |
| **Tier 1 · Stable（稳定）** | 标准分析型 SQL（`SELECT`、DML、带 `USING <format>` 与 `WITH (...)` 的格式中立 DDL、`AT (...)` 时间旅行、`system.*` 与 `information_schema.*` 元数据视图、规范 `SHOW` / `DESCRIBE` / `SET` / `RESET` 以及 `read_<format>` 与 `iceberg_*` 表函数）；`goose` CLI 公开子命令与参数（不含 `goose flock`）；HTTP `/api/v1/*` 核心公开路由（`/api/v1`、`/api/v1/query`、`/api/v1/jobs*`、`/api/v1/uploads*`、`/api/v1/cluster*`）、请求/响应头、状态码与 20 个 `ErrorCode`（含 `invalid_request`、`conflict` 与不可重试的 `commit_unknown`）；`Goosefile.toml` 工作区声明（及无后缀 TOML `Goosefile`）；5 段式 `goose.toml` 配置与公开 `GOOSE_*` 环境变量白名单；Rust 极简嵌入门面（`goosedb`：`Database`、`DatabaseOptions`、`Session`、`SessionOptions`、`QueryStream`、`ExecutionProgressSnapshot`、`Error`、`Result`）与 C11 ABI（`goose-dataframe::ffi` / `include/goose.h`）；`pygoose` 核心 API（`connect`、`sql`、`table`、`read`、`Relation`、`Session`、`Job`、`QueryResult`、`GooseError`、`pygoose.dbapi` PEP 249 常量与异常、`version`）；核心 Prometheus `/metrics` 指标名。 | **严格向后兼容。** 次版本仅做增量扩展（新增可选字段、端点、编码或错误码）。移除废弃项至少提前一个次版本公告，并推迟到 `2.0` 移除。 |
| **Tier 2 · Provisional（演进中）** | Worker 管理 HTTP 路由（`/api/v1/workers/{id}`）、Rust 内部导出模块（`goose-dataframe` 中除顶层 `Database`/`Session` 与 C11 ABI 之外的导出模块）、Go SDK（`github.com/GeeseLabs/GooseDB/sdks/go`）、TypeScript SDK（`sdks/typescript`）、`goose flock` 子命令、`pygoose.Flock` 编排工具、内置 Web Console UI 细节与离线 Profile HTML 结构。 | 尽量保持平滑演进，允许在次版本经发版说明后调整，成熟后晋升 Tier 1。 |
| **Tier 3 · Internal & Unstable（内部与不稳定）** | 可组合管道 / ScopeQL 语法（`FROM ... AGGREGATE ... WINDOW ...` —— 在 `v1.0` 中标记为 **Experimental（实验性）**，不纳入 Tier 1 的 `1.x` 严格 SemVer 冻结承诺，标准分析型 SQL 属于 Tier 1）、原生 `.goose` 文件格式（实验性 / 不稳定，不纳入 `v1.0` 稳定承诺；`1.x` 持久化存储请使用 Parquet 或 Apache Iceberg）、`/api/v1/internal/*` 路由（含 `/api/v1/internal/worker/*`）、Coordinator-Worker TCP/WebSocket 线协议、远端 Shuffle 临时对象布局、其余内部 Rust crate（`publish = false`）及调试/测试类 `GOOSE_*` 环境变量。 | 无跨版本兼容承诺。同一 Flock 内的 Coordinator 与 Worker 须保持版本一致。 |

## 演进与线协议约定

- **JSON 响应**：调用方必须忽略未知字段；服务端在 `1.x` 内保持已有字段名与类型不变（如 Worker `generation` 等 64 位整数在 JSON 中编码为十进制字符串以保障浏览器精度）。
- **JSON 与 TOML 请求**：配置结构体（`goose.toml`、`Goosefile.toml`、`[auth]`）以及 `POST /api/v1/query`、`POST /api/v1/jobs` 均开启 `deny_unknown_fields`。非事务多语句脚本最多允许包含一条变更型 DDL/DML 语句（否则返回 `400 invalid_sql`）。`POST /api/v1/query` 与 `POST /api/v1/jobs` 的作业级资源限额统一收口在 `limits: { memory_limit, timeout_ms, max_scan_bytes, max_inflight_reads }`（外加 `X-Goose-Timeout-Ms` 请求头），按 `authorize_write_origin` RBAC 策略接受 `write_origin`（默认 `adhoc`，回显在 `JobRecord.write_origin`；受管 `{"managed":"<owner>"}` 需具备 `query:write` 或仅限语句级 `OPTIMIZE` 维护的 `query:maintain` 且拥有 `managed-writer:<owner>` 角色，或为 `cluster:admin` / 未启用鉴权的本地服务；管理员 `"override"` 仅限已鉴权的 `cluster:admin`），支持只读辅助查询设置 `ephemeral: true`（默认从 `GET /api/v1/jobs` 隐藏），且 `idempotency_key` 仅重放运行中与 `SUCCEEDED` 作业，允许在 `FAILED` / `CANCELLED` 后安全重试。`POST /api/v1/uploads` 支持可选 `X-Content-SHA256`（64 位十六进制）校验并在 `201` 回执中返回 `sha256`。
- **Iceberg 提交与健康契约**：Iceberg 提交在快照摘要中校验 `goose.idempotency_key` 实现跨重试与重启去重，允许不改变表结构与分区布局的纯物理 `replace` 压缩对 `expected_snapshot_id` 无缝快进，拦截 `adhoc` 写入在建表/替换表或视图时抢注 `goose.managed_by`，并在快照摘要中发布四项规范压缩健康水位（`goose.small_data_files`、`goose.puffin_dv_files`、`goose.delete_row_ratio`、`goose.unclustered_bytes`）。
- **字节大小单位（统一由 `bsize` 解析）**：CLI 参数、`GOOSE_*` 环境变量、TOML 配置与 `Goosefile` 共用一套 `bsize` 解析器，严格区分十进制 SI（`K`/`KB` = `10^3`、`M`/`MB` = `10^6`、`G`/`GB` = `10^9`、`T`/`TB` = `10^12`）与二进制 IEC（`Ki`/`KiB` = `2^10`、`Mi`/`MiB` = `2^20`、`Gi`/`GiB` = `2^30`、`Ti`/`TiB` = `2^40`），支持小数写法（如 `"1.5GiB"`）。
- **C11 ABI（`struct_size` 前缀兼容）**：`GooseDbOptions`、`GooseSessionOptions` 与 `GooseProgress` 遵循前缀兼容协商。老版本 `1.0` 前缀在新库上自动零扩展；新调用方携带非零尾部新字段访问老库时显式报错；`goose_session_progress` 写入支持的前缀、将 `struct_size` 更新为实际写入字节数并清零调用方多余尾部字节。
- **租户标签边界**：公开 HTTP（`X-Goose-Tenant`）、C11（`GooseSessionOptions.tenant_id`）与 `pygoose`（`tenant_id`）仅暴露不可变租户标签（`1..=128` ASCII `[A-Za-z0-9-_.:@/]`，默认 `"default"`），用于公平调度与指标归因。
- **可组合管道 / ScopeQL 语法（`v1.0` 阶段为 Experimental）**：标准分析型 SQL 属于 Tier 1 稳定契约；可组合管道（`ScopeQL`）扩展子句（`FROM ... AGGREGATE ... WINDOW ...` 及无参数位置列 `$0`）在 `v1.0` 标记为 **Experimental（实验性）**，不纳入 Tier 1 的 `1.x` 严格 SemVer 冻结范围。
- **`.goose` 文件格式（`v1.0` 阶段为 Unstable）**：不纳入 `v1.0` 稳定承诺，留待后续版本定型；`1.x` 跨版本持久化存储请使用 Parquet 或 Apache Iceberg。

## 公开 `GOOSE_*` 环境变量白名单（Tier 1）

仅以下环境变量属于 `1.x` 稳定契约，其余 `GOOSE_*`（如 `GOOSE_SHUFFLE_FORCE_SPILL`、`GOOSE_SHUFFLE_INBOX_LIMIT`、`GOOSE_PROFILE_*`、`GOOSE_TEST_*`）均属 Tier 3 内部调试开关：

| 分组 | 稳定公开环境变量 |
| --- | --- |
| **配置与连接** | `GOOSE_CONFIG`（客户端 TOML）、`GOOSE_NO_CONFIG`、`GOOSE_SERVER_CONFIG`（服务端/Worker TOML，与客户端配置隔离）、`GOOSE_CONNECT`、`GOOSE_TOKEN`、`GOOSE_TOKEN_FILE`、`GOOSE_CATALOG`、`GOOSE_WORKSPACE`、`GOOSE_WORKSPACE_AUTH_FILE`、`GOOSE_PROFILE`、`GOOSE_FLOCK_DIR` |
| **输出与诊断** | `GOOSE_FORMAT`、`GOOSE_TIMING`、`GOOSE_HISTORY`、`GOOSE_AI_CMD`、`GOOSE_ERROR_TRACE`、`GOOSE_AGENT_MODE`、`GOOSE_LOG_LEVEL`、`GOOSE_LOG_FORMAT` |
| **执行与存储** | `GOOSE_THREADS`、`GOOSE_MEMORY_LIMIT`、`GOOSE_SCRATCH_DIR`、`GOOSE_REMOTE_SPILL_URI`、`GOOSE_CACHE_DIR`、`GOOSE_CACHE_DISK`、`GOOSE_CACHE_MEMORY`、`GOOSE_STATE_URI`、`GOOSE_JOB_STORE_TIER` |
| **服务端与安全** | `GOOSE_HTTP_ADDR`、`GOOSE_PG_PORT`、`GOOSE_READ_ONLY`、`GOOSE_ALLOW_LOCAL_PATHS`、`GOOSE_GRANTS`、`GOOSE_INSECURE_NO_AUTH`、`GOOSE_CORS_ALLOW_ORIGIN`、`GOOSE_CLUSTER_TOKEN_FILE`、`GOOSE_HMAC_SECRET`、`GOOSE_HMAC_SECRET_FILE`、`GOOSE_HMAC_ISSUER`、`GOOSE_HMAC_AUDIENCE`、`GOOSE_OIDC_ISSUER`、`GOOSE_OIDC_AUDIENCE`、`GOOSE_OIDC_JWKS_URI`、`GOOSE_TENANT_CLAIM`、`GOOSE_DEFAULT_TIMEOUT`（别名 `GOOSE_DEFAULT_TIMEOUT_SECS`）、`GOOSE_DEFAULT_MAX_SCAN`、`GOOSE_MAX_CONCURRENT_JOBS`、`GOOSE_MAX_QUEUED_JOBS`、`GOOSE_SLOW_QUERY_MS`、`GOOSE_MAX_INPUT_ROWS`、`GOOSE_MAX_INPUT_BYTES`、`GOOSE_RESULT_CACHE_BYTES`、`GOOSE_DRAIN_TIMEOUT`（别名 `GOOSE_DRAIN_TIMEOUT_SECS`）、`GOOSE_IDLE_EXIT`（别名 `GOOSE_IDLE_EXIT_SECS`） |
| **集群与路由** | `GOOSE_COORDINATOR_URL`、`GOOSE_WORKER_TRANSPORT`、`GOOSE_ADVERTISE_HOST`（及 K8s `POD_IP`）、`GOOSE_SCALE_OUT_THRESHOLD`、`GOOSE_MAX_LOCAL_SCAN`、`GOOSE_SHUFFLE_MODE`、`GOOSE_SHUFFLE_COMPRESSION`、`GOOSE_SHUFFLE_URI` |
