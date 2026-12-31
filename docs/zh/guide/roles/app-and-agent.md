---
title: 日常操作手册 · 应用与 AI Agent 开发者
description: 在 Rust、C11、Python 应用中嵌入 GooseDB，通过 goose mcp 或无状态 HTTP Jobs API 对接 AI Agent，并落实 RemoteUntrusted 与最小权限隔离。
source: /guide/roles/app-and-agent
---

# 日常操作手册 · 应用与 AI Agent 开发者

应用后端与 AI Agent 需要可预期的延迟、机器可解析的结构化错误、无隐式全局状态以及面向不可信 SQL 的硬安全边界。GooseDB 同时面向**进程内嵌入**与**无状态 HTTP / MCP 自动化**设计。

## 1. 选择最合适的接入方式

| 你的技术栈 | 推荐接入面 | 核心优势 |
| --- | --- | --- |
| **Rust 服务** | `goosedb`（`goose-dataframe`） | 单进程可隔离多个 `Arc<Database>`、写时复制 `Session`、无锁 `progress()` / `cancel()`。 |
| **C / C++ / Zig / Go (cgo) / FFI** | 16 符号 C11 ABI（`goose.h`） | `struct_size` 前向兼容、零拷贝 Arrow C Stream、`goose_session_last_error_json` 结构化错误。 |
| **Python 服务 / Agent 工具** | `pygoose` | 零强制依赖（`ctypes` + `PyCapsule`），同一接口无缝跑本地或远端 Coordinator。 |
| **TS / Go / Shell / AI Agent** | `goose mcp` / HTTP API（`/api/v1/jobs`） / `--format jsonl` | 无状态请求、严格 JSON 信封、细粒度 Bearer Scope，调用方无需编译原生库。 |

## 2. 面向 AI Agent 的 CLI 与 MCP 自动化

让脚本或 AI Agent 驱动 GooseDB 时，统一使用结构化 JSON 输出（或默认非 TTY 纯净 TSV）、显式工作区校验或原生 MCP 服务：

```sh
# 提交前按 RemoteUntrusted 姿态校验生成的 Goosefile
goose workspace check ./Goosefile.toml --posture remote --format json

# 返回结构化 JSON 信封（含 rows、columns、wall_ms）
goose --format json -c "SELECT region, COUNT(*) AS n FROM sales GROUP BY 1 LIMIT 20"

# 先探查 Schema 与分布统计再让 Agent 生成 SQL
goose --format json -c "SUMMARIZE './dataset/*.parquet'"

# 直接通过 stdio 向兼容 MCP 的 AI Agent 暴露受限只读查询工具
# 桌面端宿主（如 Claude Desktop / Cursor）请传绝对路径 `/absolute/path/to/Goosefile.toml`；
# 省略 `--workspace` 时会尝试当前目录发现，未找到则以纯内存工作区启动
goose mcp -w /absolute/path/to/Goosefile.toml
goose mcp -C "$GOOSE_CONNECT" --token-file /run/secrets/agent-token
```

对模型生成的 SQL 务必加上 `LIMIT`、`--max-scan-bytes` 或查询超时，避免探索性查询无界扫描整桶对象存储。

## 3. 无状态 HTTP Jobs API 三步循环

远端作业无需会话粘性，每次请求携带作用域 Token 与可选校验工作区即可：

```sh
export GOOSE_CONNECT="http://127.0.0.1:8080"
export GOOSE_TOKEN="goose-dev-token"

# 1. 提交带参数与超时限制的只读作业
JOB_ID=$(curl -fsS -X POST "$GOOSE_CONNECT/api/v1/jobs" \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT r_regionkey, r_name FROM sample.tpch.region WHERE r_regionkey < $max_key ORDER BY 1",
    "params": { "max_key": 3 },
    "limits": { "timeout_ms": 15000 }
  }' | python3 -c 'import sys, json; print(json.load(sys.stdin)["job_id"])')

# 2. 循环长轮询直至终态（SUCCEEDED / FAILED / CANCELLED）
while true; do
  STATUS_JSON=$(curl -fsS -H "Authorization: Bearer $GOOSE_TOKEN" \
    "$GOOSE_CONNECT/api/v1/jobs/$JOB_ID?wait_ms=5000")
  STATE=$(printf '%s' "$STATUS_JSON" | python3 -c 'import sys, json; print(json.load(sys.stdin)["state"])')
  case "$STATE" in
    SUCCEEDED|FAILED|CANCELLED) break ;;
  esac
done

# 3. 仅在 SUCCEEDED 时拉取无损 NDJSON（失败或取消则输出错误详情）
if [ "$STATE" = "SUCCEEDED" ]; then
  curl -fsS -H "Authorization: Bearer $GOOSE_TOKEN" \
    -H "Accept: application/x-ndjson" \
    "$GOOSE_CONNECT/api/v1/jobs/$JOB_ID/results"
else
  printf '%s\n' "$STATUS_JSON" >&2
  exit 1
fi
```

若大结果集需要边算边流而不经过 Coordinator 全量物化，设置 `"result_mode": "stream_arrow"` 并拉取 `/results`：Coordinator 会在作业终态提交前扣留 Arrow 结束标记，防止客户端把中途失败误判为正常结束。

## 4. 多租户与不可信调用方的安全隔离

当你的服务或 AI Agent 代表终端用户执行 SQL 时：

- **最小权限 Scope**：只读用户仅授予 `query:read`（不给 `query:write`、`workspace:override` 与 `cluster:admin`）。
- **租户公平调度与配额**：为每个调用方配置 `tenant` 标签与 `PrincipalQuota`，超限返回 `429` 或在 WFQ 时间片中自动让路。
- **信任姿态围栏**：Coordinator 上的客户端工作区一律按 `RemoteUntrusted` 运行，硬拦截宿主机环境变量、本地路径及内网/云元数据 IP（SSRF）；嵌入式应用打开不可信仓库时选择 `UntrustedProject` 将文件读取限制在项目根目录内。
- **字节级错误定位**：直接解析 HTTP 错误信封中的 `span` 或 C11 `goose_session_last_error_json`，在前端标红出错 SQL 片段或反馈给 AI Agent 自动修正。

## 相关指南与参考

- [Rust 与 C11 ABI](../embed/c-abi-and-rust.md) · [Python (`pygoose`)](../embed/python.md) · [TS / Go / `curl` 客户端](../embed/sdks.md)
- [HTTP API、监控指标与控制台 (EN)](/reference/api/protocols-and-console) · [C11 ABI 参考 (EN)](/reference/clients/c-abi)
- [安全与多租户架构](../../architecture/security.md)
