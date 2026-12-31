---
title: Guides
description: Role-based daily playbooks and step-by-step engineering guides to query, embed, scale, deploy, share, and operate GooseDB.
---

# GooseDB Guides

GooseDB is an open-source analytical SQL engine written in Rust under the Apache-2.0 license. Run queries in-process on local or object-store Parquet and Iceberg, or deploy stateless Flocks near your cloud storage — using the same SQL front end, cost-based optimizer, and vectorized execution engine.

## Pick Your Daily Playbook by Role

New to GooseDB? Start with [Query in 60 seconds](./quickstart.md) and [Installation](./installation.md), then jump straight to the playbook that matches your day-to-day work:

| Role | Daily Playbook | What you do every day |
| --- | --- | --- |
| **Data Analyst / BI** | [Data Analyst & BI Playbook](./roles/analyst.md) | Explore Parquet & Iceberg with TUI REPL and Web Console (`SQL ⌘1`), export reports, connect BI tools via PGWire, and triage slow queries in `Profile ⌘4`. |
| **Data Scientist / ML** | [Data Scientist & ML Playbook](./roles/data-scientist.md) | Query with `pygoose` zero-copy Arrow/Polars/pandas, bound local spill, and promote heavy feature jobs to a remote Flock without rewriting SQL. |
| **Data Engineer / Lakehouse** | [Data Engineer Playbook](./roles/data-engineer.md) | Run incremental Iceberg v3 loads, compact with `OPTIMIZE TABLE`, materialize `.goose` hot marts, isolate Writer/Reader Flocks, and diff profiles. |
| **App & AI Agent Dev** | [App & AI Agent Dev Playbook](./roles/app-and-agent.md) | Embed Rust/C11/Python, expose `goose mcp` stdio tools, call the stateless HTTP Jobs API or `--format jsonl`, and enforce `RemoteUntrusted` & Bearer scope isolation. |
| **Platform / SRE Operator** | [Platform & Operator Playbook](./roles/operator.md) | Monitor `/metrics`, hot-reload `Goosefile.toml` with `--watch`/CLI/Console, drain & upgrade stateless workers, rotate keys, and export redacted profiles. |

## Six Core Engineering Workflows

| # | Workflow | Deep-dive guides | What you get |
| --- | --- | --- | --- |
| **1** | **Query in 60 seconds** | [Quickstart](./quickstart.md) · [Installation](./installation.md) · [Sample datasets](./sample-datasets.md) | Install `goose` or `pygoose`, query built-in TPC-H / TPC-DS / market datasets, and write Parquet or Iceberg locally. |
| **2** | **Embed the engine** | [Python (`pygoose`)](./embed/python.md) · [Rust & C11 ABI](./embed/c-abi-and-rust.md) · [TypeScript, Go & `curl`](./embed/sdks.md) | Embed zero-copy Arrow execution inside Python, Rust (`goosedb`), or C11 (`goose.h`), or call the HTTP API from Go, TypeScript, or `curl`. |
| **3** | **Run a Flock on S3 and Iceberg** | [Parquet, Iceberg & S3](./data-sources.md) · [Local to cluster](./local-to-cluster.md) · [Coordinator & workers](./cluster/coordinator-and-workers.md) | Move from a single node to a stateless multi-worker Flock with `Goosefile.toml` and AWS IAM Role (`aws_chain`) credentials. |
| **4** | **Deploy** | [Security & deployment](./cluster/security-and-deployment.md) | Production templates for Docker Compose (`deploy/compose.yaml`), Kubernetes (`deploy/k8s/`), and AWS ECS (`deploy/ecs/`), plus Bearer / OIDC auth. |
| **5** | **Share data across Flocks** | [Share data across Flocks](./share-across-flocks.md) | Connect separate ETL and BI Flocks to one Iceberg warehouse with zero copy, isolated memory/caches, and safe `OPTIMIZE TABLE` retention windows. |
| **6** | **Operate and trust it** | [Operations runbook](./cluster/operations-runbook.md) · [Memory, cache & spill](./caching-and-spill.md) · [Profiling](./profiling.md) · [v1.0 stability](../reference/stability.md) | 80% host/cgroup RAM envelope with external spill, worker drain/undrain, `/metrics`, key rotation, and v1.0 contract guarantees. |

## Production Lakehouse Recipes

End-to-end blueprints showing how GooseDB's stateless primitives compose across ingestion, governance, orchestration, and serving:

| Recipe | Primitives composed | What you build |
| --- | --- | --- |
| [Real-Time CDC Ingestion & Incremental Serving](./recipes/cdc-to-serving.md) | `postberg run` · shared `Goosefile.toml` (`type = "cas"`) · `gooseflow up --watch` · `goose serve` | Stream PostgreSQL WAL changes into Iceberg v3 with 500 ms Parquet batches and Puffin deletion vectors, then serve snapshot-pinned Flow Tables and views without an external catalog database. |
| [Multi-Tenant Governance, Masking & Cross-Flock Sharing](./recipes/governance-and-sharing.md) | `SECURITY INVOKER` views · `goose.managed_by` · `[profiles.*]` · `goose.toml` `[auth]` · `--read-only` Reader Flock | Enforce least-privilege RBAC, mask row and column PII without leaking view SQL, fence managed tables against ad-hoc corruption, and isolate ETL writes from BI reads. |
| [Idempotent Writes, Orchestration & Elastic Cost Control](./recipes/idempotent-pipelines.md) | `POST /api/v1/uploads` (`X-Content-SHA256`) · `--input` · `idempotency_key` · `expected_version` · `--idle-exit` · `--state-uri` | Run retry-safe Airflow, Dagster, and Kubernetes CronJob pipelines without duplicate rows, cap scan budgets with `quota_exceeded`, and scale idle compute to zero cost. |
| [BI, Notebooks, AI Agents & 24/7 Maintenance](./recipes/bi-agents-and-maintenance.md) | `--pg-port` · `pygoose` `PyCapsule` · `goose mcp` · `iceberg_snapshots()` (`goose.*`) · `query:maintain` `OPTIMIZE TABLE` | Connect BI dashboards, Python notebooks, and bounded AI agents to one runtime while compacting high-churn tables online without maintenance windows. |

## Reference, Architecture & Benchmarks

- **[Reference](../reference/index.md)** — Authoritative specifications with quick-lookup catalogs and runnable examples for SQL, CLI, `Goosefile`, Python/C11 APIs, HTTP Jobs API, `goose-profile-v1`, and file formats.
- **[Architecture](../architecture/index.md)** — Five-part narrative module design book covering crate boundaries, optimizer, morsel execution, memory/spill, storage/caching, distributed shuffle, and profiling.
- **[Benchmarks](../benchmarks/index.md)** — Public AWS Graviton4 (`m8gd`) SF1000 & SF100 benchmark suite, operator microbenchmarks, and reproducible harness instructions.
