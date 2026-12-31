# GooseDB architecture

GooseDB is an analytical SQL engine written in Rust. The same engine runs embedded in a process (the `goose` CLI, the Python package, the C library) or spread across a coordinator and stateless workers. This page explains how a query flows through the system and why the code is split the way it is. Details live in [docs/architecture/](docs/architecture/); each section below links to its page.

## How a query runs

```mermaid
flowchart LR
  SQL[SQL text] --> P[Parse<br/>goose-parser]
  P --> B[Bind and type-check<br/>goose-sql + goose-function]
  B --> O1[Rewrite<br/>goose-optimizer]
  O1 --> R{Where does it run?}
  R --> O2[Join order for the chosen topology<br/>goose-optimizer]
  O2 --> PP[Physical plan<br/>goose-exec]
  PP --> L[Local pipelines<br/>goose-exec]
  PP --> D[Stages on workers<br/>goose-distributed + goose-control]
  L --> LH[Lakehouse and formats<br/>goose-lakehouse]
  D --> LH
  LH --> IO[Storage I/O<br/>goose-io]
  IO --> Q[Parquet decoding<br/>goose-parquet]
  LH --> F[Native .goose format<br/>goose-format]
  L --> Res[Result stream]
  D --> Res
```

1. **Parse.** The parser turns SQL text into a syntax tree and remembers where each piece came from in the text, so errors can point at the exact place. → [SQL front end](docs/architecture/sql.md)
2. **Bind.** The binder looks names up in the catalog, picks the function overload, and inserts casts. After this step every expression has a type. → [Types and functions](docs/architecture/types.md)
3. **Rewrite.** The optimizer applies rules that are always profitable: constant folding, pushing filters down, removing unused columns, and turning correlated subqueries into joins. → [Optimizer](docs/architecture/optimizer.md)
4. **Choose the topology.** GooseDB decides whether the query runs in this process or on workers, and how many. Join order is chosen only after this, because the best order depends on how many machines share the work.
5. **Physical plan.** The planner picks algorithms (hash join, sort, aggregation strategy) and decides where data must move between workers. → [Physical planning](docs/architecture/physical-plan.md)
6. **Execute.** Work is cut into small units called *morsels* (a slice of rows, usually part of a Parquet row group). A shared thread pool runs them, so one slow query cannot block others. Operators that run out of memory spill to disk. → [Execution engine](docs/architecture/execution.md)
7. **Distribute (optional).** For a distributed query, the coordinator splits the plan into *stages* connected by data exchanges and sends each stage to workers. Workers keep no state between queries. → [Distributed execution](docs/architecture/distributed.md)
8. **Read and write data.** Engine scans use `goose-io` for file/object-store access, caching, and credentials, and `goose-lakehouse` above it for `.goose` tables, Iceberg catalogs/DML/compaction, dataset sinks, and workspaces. For a registered Iceberg table, it resolves the SQL name to a specific metadata file before scanning. → [Storage and formats](docs/architecture/storage.md)

## Crates and why the boundaries are where they are

The rule behind the split: **the engine core depends on no async runtimes and no external storage SDKs.** Pure data, parsing, and logical rewrite crates work in memory; host OS primitives live behind an explicit boundary in `goose-common`, and storage/object-store I/O sits at the edge in `goose-io` / `goose-lakehouse` and is passed into the engine through traits. This keeps the core deterministic and testable, and lets the same engine run embedded or distributed. `cargo x policy` (run by `cargo x lint`) enforces exact dependency allowlists for all 27 workspace packages, shipping-crate feature hygiene, and zero dev-dependency cycles (`xtask/src/policy/`).

**Core (no async runtimes or external storage SDKs):**

- **`goose-common`**: the explicit host/runtime boundary (clock, filesystem, OS probes, `GlobalContext`, `SimRuntime`), SIMD dispatch boundary, and shared utilities.
- **`goose-types`**, **`goose-variant`**, **`goose-value`**: pure CPU logical data types, semi-structured `Variant` values, and scalar value/comparison semantics.
- **`goose-ir`**: the shared vocabulary — logical plans, expressions, schemas, error codes, statistics.
- **`goose-vector`**: columnar data in memory — aligned buffers, string views, selection masks, spill workspace — plus the traits through which the engine reads and writes data. The traits are defined here so that the engine can call storage without depending on it.
- **`goose-function`**: every scalar, aggregate and window function, with its type rules and shared scalar/cast semantics.
- **`goose-optimizer`**: logical rewrites and join ordering. It reads plans, statistics, and host configuration snapshots with no storage or network I/O.
- **`goose-parser`**: SQL lexer, parser, and AST (usable directly by `goose-sql`, `goose-control`, and `goose-cli`).
- **[`goose-exec`](crates/goose-exec/src/lib.rs)** builds the [physical plan](crates/goose-exec/src/planner.rs) and runs it through the pure local [morsel engine](crates/goose-exec/src/engine.rs) with zero network or filesystem code (`CORE_NET_ALLOWLIST = &[]`), owning the WFQ scheduler, memory pools, spill buffers, and pure [stage trait seams](crates/goose-exec/src/stage.rs).

**SQL front end, codecs, distributed runtime, and edge (talks to the world):**

- **`goose-sql`**: SQL binder and type-checker built on `goose-parser` and `goose-function`.
- **`goose-format`**: portable metadata (`rkyv`), column encodings, and pruning indexes for native `.goose` files (pure in-memory CPU codec, zero I/O or async runtime dependencies).
- **`goose-parquet`**: reads individual Parquet files synchronously, prunes row groups and pages, and decodes selected columns into vectors.
- **`goose-sample`**: bundled sample datasets and sample URI resolution.
- **`goose-io`**: storage substrate — Parquet integration and writes, CSV/JSON/Avro/Arrow I/O, object stores through OpenDAL, `cache2`, spill/shuffle storage, and core credentials/grants. It is the only crate allowed to use OpenDAL, `cache2`, `arrow-ipc`, or `io-uring`; it forbids `goose-format`, `goose-iceberg-*`, `goose-lakehouse`, `roaring`, `datasketches`, `schemars`, `toml`, and every crate above it.
- **`goose-lakehouse`**: lakehouse and workspace layer strictly above `goose-io` — native `.goose` table I/O, Apache Iceberg v1–v3 catalogs/DML/compaction, atomic dataset sinks, `FormatDriver` SPI, and `Goosefile` workspace/mount governance (with JSON Schema generation gated behind optional `workspace-schema`). Forbids `opendal`, `cache2`, `arrow-ipc`, `io-uring`, `tokio`, and every parser/planner/executor/session/control/CLI crate.
- **[`goose-distributed`](crates/goose-distributed/src/lib.rs)**: distributed stage DAG compilation, adaptive exchange planning (AQE), three-tier shuffle reservoir, Guided Self-Scheduling dynamic work leases, and framed TCP/tunnel worker transport built strictly acyclically on `goose-exec` (with no async runtime or storage SDK dependencies).
- **`goose-session`**: shared SQL session, catalog runtime, DDL/DML/maintenance orchestration, and pull-based stream wiring connecting the zero-I/O engine core to `goose-io` and `goose-lakehouse`. Both `goose-dataframe` and `goose-control` build directly on `goose-session`.
- **`goose-dataframe`**: the embeddable API: `Database`, copy-on-write `Session`, `QueryStream`, allocator hooks, and the C11 ABI (`goose.h`). Built on `goose-session`. → [Embedding API](docs/architecture/embedding.md)
- **`goosedb`**: thin public Rust facade re-exporting `goose-dataframe`.
- **`goose-control`**: the coordinator service — HTTP job API, PGWire, worker WebSocket channels, cluster membership, metrics, and the web console. Depends on `goose-session` directly (never on `goose-dataframe`). → [Coordinator service and CLI](docs/architecture/coordinator.md)
- **`goose-cli`**: the single `goose` binary and its subcommands.

**Testing and benchmarks:** → [Testing](docs/architecture/testing.md)

- **`goose-test-kit`**: lean, cycle-free test primitives (`ResultPolicy`, pure I/O fault injectors, low-level batch/vector fixtures) usable across the workspace.
- **`goose-test-utils`**: a row-by-row reference engine, the `.slt` runner, `goose-dst` simulator, and cross-layer multi-mode parity tests.
- **`goose-bench`**: benchmarks, run with `cargo x bench`.
- **`goose-test-s3`**: S3 interoperability tests.

→ Full dependency table: [Crate boundaries](docs/architecture/crates.md)

## Cross-cutting mechanisms

| Topic | One-line summary | Page |
| --- | --- | --- |
| Memory | Every query has a memory budget; operators reserve before they allocate and spill when refused. | [Memory and spilling](docs/architecture/memory.md) |
| Allowed dependencies | `cargo x lint` checks every crate's dependencies and host access. | [Crate boundaries](docs/architecture/crates.md) |
| Scheduling | One thread pool shared fairly between queries in short time slices. | [Execution engine](docs/architecture/execution.md) |
| Data exchange | Workers exchange data either directly over TCP or through the object store. | [Distributed execution](docs/architecture/distributed.md) |
| Failure and retry | Stages can be retried; results are published once. | [Distributed execution](docs/architecture/distributed.md) |
| I/O admission | Object-store and disk requests are queued per device so one query cannot saturate them. | [Storage and formats](docs/architecture/storage.md) |
| Security | Token auth, tenant isolation, SSRF limits for untrusted workspaces. | [Security](docs/architecture/security.md) |
| Observability | `EXPLAIN ANALYZE`, `goose profile`, Prometheus metrics. | [Observability](docs/architecture/observability.md) |

## Terms

Short definitions of the terms used here are in the [glossary](docs/reference/glossary.md). All topic pages are listed in the [architecture overview](docs/architecture/index.md).

## Verifying changes

See [CONTRIBUTING.md](CONTRIBUTING.md#verification-gates) for the checks every change must pass.
