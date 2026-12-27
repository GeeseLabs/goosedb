---
title: "13. Coordinator 服务与 goose CLI"
description: goose-control 如何提供无状态 HTTP 作业服务、代际固定原子热重载、三级结果持久化、四工作区 Web Console 及单一 goose 二进制。
source: /architecture/coordinator
---

# 13. Coordinator 服务与 `goose` CLI

有状态的数据库协调节点容易堆积粘性会话表和脆弱的临时目录，重启即断服。GooseDB 的 HTTP Coordinator（`goose-control`，由 `goose serve` 启动）选择相反路线：**服务端不保存客户端会话**。每个 Flock 运行单一活跃无状态 Coordinator，每次请求自带经校验的工作区叠加层或依托 Coordinator 代际固定的基线 `Goosefile`，通过水平扩展完全可互换的无状态 Worker 承担计算。

## 单一 `goose` 二进制（`goose-cli`）

一份可执行文件覆盖 12 个子命令：`mcp`、`inspect`、`diff`、`copy`、`completions`、`sql`（本地/远端执行、TUI REPL 与 `--perf`/`--perf-out` 剖析）、`ui`、`serve`、`worker`、`job`、`flock`、`workspace`（`init`/`check`/`diff`/`reload`）。参数优先级严格为 **CLI 参数 → `GOOSE_*` 环境变量 → `--config` TOML → 默认值**；REPL 自动发现当前目录 `Goosefile.toml` 且绝不把凭据写入 `~/.goose_history`；交互终端超过 2 秒自动展示进度条（远端长轮询 `wait_ms=150`）。

## 作业准入、三级结果存储与两阶段流式终止

- **准入与超时**：`POST /api/v1/jobs` 按序执行分号分隔 SQL 脚本，一律以 `RemoteUntrusted` 运行且禁止 `TEMP TABLE`；动态 `PIVOT` 无锁探索列值，遇并发修改返回 `409 CasConflict`。统一截止时间贯通排队、执行与结果发布（超时得 `timeout` / HTTP 504，取消或未及时附着流得 `cancelled` / HTTP 409）。
- **三级结果保留（`--job-store-tier`）**：`object-store`（依赖 `--state-uri`，通过 `<state-uri>/lease.json` 条件写按 Epoch 独占写入，失权自动退出，旧 Epoch 未完作业首读标 `FAILED`/`transport`，`X-Goose-State-Id` 跨重启稳定）、`scratch`（溢写 `--scratch-dir/results/`）与 `memory`（仅内存缓存）。
- **两阶段流式游标（`result_mode: "stream"` / `"stream_arrow"`）**：仅允许单读者同步附着；首批数据发出即锁死重试闩防重复行；**在作业终态真正提交前扣留 Arrow EOS 标记与 HTTP 尾块**，客户端绝不会把中途失败误当正常结束。

## HTTP 路由、四工作区 Console 与原子热重载

主要路由涵盖 `/api/v1/query`（同步 SQL 执行、`ephemeral: true` 下基于 `system.*` 与 `iceberg_*` 的目录与表元数据自省、以及 `dry_run: true` 计划校验）、`/api/v1/jobs`（含 `GET /results` 与 `/profile`；结果的过滤、排序与 `SUMMARIZE` 统计通过 `inputs` 提交 SQL 作业完成）、`/api/v1/uploads`、`/api/v1/workers/{id}`、`/api/v1/cluster`、`/api/v1/cluster/reload` 与 `/metrics`。嵌入式 Web Console 为零外链单 HTML 文件，提供 **`SQL ⌘1`、`Jobs ⌘2`、`Cluster ⌘3`、`Profile ⌘4`** 四大工作区，Unlock Token 仅存浏览器 `sessionStorage`。

`POST /api/v1/cluster/reload`、Unix `SIGHUP` 与 `--watch`（500 ms 无外部依赖内容哈希/mtime 轮询，兼容 K8s ConfigMap symlink）全部收敛到同一事务化重载流水线：内存校验通过后单写锁发布新代际，在途作业继续用原代际执行，不可热更启动项显式报告在 `restart_required_fields`；`--cluster-token-file` 按行支持多密钥平滑滚动轮换。表级访问由 `CatalogPolicyAuthorizer` 按 `[auth]` 与 `[auth.catalogs.<name>]`（`default_deny`、`public`、`allow_roles`、`maintain_roles`、`write_roles`）强制执行。

## 代码入口与导航

- `crates/goose-cli/src/`、`crates/goose-control/src/`（`lib.rs`、`jobs/`、`profile_v1.rs`、`http_server.rs`、`authz.rs`、`pool.rs`）、`console/`
- **上一章：** [← 12. Flock 控制面](./compute-control-plane.md) · **下一章：** [14. 嵌入与 C11 ABI →](./embedding.md)
