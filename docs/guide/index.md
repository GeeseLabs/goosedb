---
title: Guides
description: Six infrastructure-first entrypoints to query, embed, scale, deploy, share, and operate GooseDB.
---

# GooseDB Guides

GooseDB is an open-source analytical SQL engine written in Rust under the Apache-2.0 license. Run queries in-process on local or object-store Parquet and Iceberg, or deploy stateless Flocks near your cloud storage — using the same SQL front end, cost-based optimizer, and vectorized execution engine.

## Six ways to put GooseDB to work

| # | Workflow | Start here | What you get |
| --- | --- | --- | --- |
| **1** | **Query in 60 seconds** | [Quickstart](./quickstart.md) · [Installation](./installation.md) · [Sample datasets](./sample-datasets.md) | Install `goose` or `pygoose`, query built-in TPC-H / TPC-DS / market datasets, and write Parquet or Iceberg locally. |
| **2** | **Embed the engine** | [Python (`pygoose`)](./embed/python.md) · [Rust & C11 ABI](./embed/c-abi-and-rust.md) · [TypeScript, Go & `curl`](./embed/sdks.md) | Embed zero-copy Arrow execution inside Python, Rust (`goosedb`), or C11 (`goose.h`), or call the HTTP API from Go, TypeScript, or `curl`. |
| **3** | **Run a Flock on S3 and Iceberg** | [Parquet, Iceberg & S3](./data-sources.md) · [Local to cluster](./local-to-cluster.md) · [Coordinator & workers](./cluster/coordinator-and-workers.md) | Move from a single node to a stateless multi-worker Flock with `Goosefile.toml` and AWS IAM Role (`aws_chain`) credentials. |
| **4** | **Deploy** | [Security & deployment](./cluster/security-and-deployment.md) | Production templates for Docker Compose (`deploy/compose.yaml`), Kubernetes (`deploy/k8s/`), and AWS ECS (`deploy/ecs/`), plus Bearer / OIDC auth. |
| **5** | **Share data across Flocks** | [Share data across Flocks](./share-across-flocks.md) | Connect separate ETL and BI Flocks to one Iceberg warehouse with zero copy, isolated memory/caches, and safe `OPTIMIZE TABLE` retention windows. |
| **6** | **Operate and trust it** | [Operations runbook](./cluster/operations-runbook.md) · [Memory, cache & spill](./caching-and-spill.md) · [Profiling](./profiling.md) · [v1.0 stability](../reference/stability.md) | 80% host/cgroup RAM envelope with external spill, `goose worker list/drain/undrain`, `/metrics` (`metrics:read`), key rotation, and v1.0 contract guarantees. |

## Reference, Architecture & Benchmarks

- **[Reference](../reference/index.md)** — Authoritative specifications for [v1.0 stability & contracts](../reference/stability.md), [SQL types & functions](../reference/sql/functions.md), [CLI flags & TOML](../reference/cli.md), [Goosefile DSL](../reference/workspace-dsl.md), [Python](../reference/clients/python.md), [C11 ABI](../reference/clients/c-abi.md), [HTTP Jobs API](../reference/api/protocols-and-console.md), and [file formats](../reference/formats/open-formats.md).
- **[Architecture](../architecture/index.md)** — Crate boundaries, optimizer, morsel-driven vectorized execution, memory governance, distributed shuffle, and security isolation.
- **[Benchmarks](../benchmarks/index.md)** — Public AWS Graviton4 (`m8gd`) SF1000 & SF100 benchmark matrix, operator microbenchmarks, and reproducible harness instructions.
