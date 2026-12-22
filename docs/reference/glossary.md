# Glossary

This page freezes GooseDB's v1.0 public vocabulary. Public APIs, CLI flags, SQL statements, SDKs, and documentation share this minimal orthogonal terminology.

## Minimal Orthogonal Core Concepts

GooseDB's public execution model composes **five orthogonal Tier 1 concepts**:

```text
Database / Flock  ──▶  Session  ──▶  Workspace (Catalog)  +  Job
```

| Concept | Role | Meaning | Reference |
| --- | --- | --- | --- |
| **Database / Flock** | Execution host | `Database` is an in-process embedded engine instance owning a shared cache and scheduler; `Flock` is a zero-external-database coordinator plus a static worker pool executing queries over a shared workspace. | [Rust & C11 ABI](../guide/embed/c-abi-and-rust.md), [Flock control plane](../architecture/compute-control-plane.md) |
| **Session** | Execution context | An isolated copy-on-write SQL session opened on a `Database`, remote coordinator, or `Flock`. Holds temporary tables, active workspace overlays, read-only posture, and tenant identity (`RemoteSession` and `FlockSession` are aliases of the unified `Session` surface). | [Python API](./clients/python.md) |
| **Workspace (`Catalog`)** | Data & policy declaration | A declarative `Goosefile` (`Goosefile.toml`) binding named **Catalog**s (`iceberg`, `iceberg_rest`, `directory`, `goose`, `sample`, `remote`), tables, views, credentials, limits, and environment overlays. Public interfaces standardize on **Catalog** rather than *mount*. | [Workspace DSL (Goosefile)](./workspace-dsl.md) |
| **Job** | Tracked execution | A submitted SQL execution (`submit()` / `POST /api/v1/jobs` / `goose sql --detach`) with unified local and remote `wait()`, `result()`, `progress()`, and `cancel()` semantics, resource limits, idempotency keys, and live streaming or materialized results. | [Protocols & Console](./api/protocols-and-console.md) |
| **Table & View** | Data relations | A persisted or temporary relation inside a **Catalog**. Persisted Iceberg tables carry atomic CAS snapshots and optional `goose.managed_by` ownership; persisted views (`CREATE VIEW`) execute with `SECURITY INVOKER` live query binding. | [DML & DDL](./sql/dml-and-ddl.md) |

> [!NOTE]
> **Tier 2 Console concepts**: **Notebook** (`.goose.nb` / Web Console notebooks) is a Tier 2 Web Console workflow built on top of `Session` and `Job`; it is not a core storage or execution primitive.

## Frozen Terminology Disambiguation

To prevent naming collisions across CLI flags, `Goosefile` keys, and SDK options, the following terms are strictly separated:

| Term | Frozen Scope | Never Used For |
| --- | --- | --- |
| **`Catalog`** | Public name for any attached namespace tree in SQL (`SHOW CATALOGS`), `Goosefile` (`[catalogs.<name>]`), CLI (`--catalog`), and documentation. | Do not call public catalogs *"mounts"* (`mount` is reserved for internal storage runtime attachments only). |
| **`profile`** | Named **Workspace overlay** declared in a `Goosefile` (`[profiles.<name>]`, selected via `--profile <name>` or `GOOSE_PROFILE`). | Do not use for query execution profiling (use **`perf`**) or physical hardware sizing (use **`node-size`** / physical `threads` + `memory_limit`). |
| **`node-size`** | Physical per-node compute sizing (`threads`, `memory_limit`, and host-validated sizing presets listed by `goose flock profiles`). | Do not conflate with Workspace `profile` overlays or query performance captures. |
| **`perf`** | Execution performance profiling (`--perf`, `goose perf`, REPL `.perf`) capturing operator timelines, CPU flamegraphs, and memory telemetry. | Do not use `.profile` in CLI or REPL commands. |

## Architecture & Internal Terms

Terms used across the architecture documentation, each linked to the page that explains it.

| Term | Meaning | Page |
| --- | --- | --- |
| Admission | The coordinator's decision whether a query may run now and on which workers. | [Optimizer](../architecture/optimizer.md) |
| Adaptive execution (AQE) | Changing the plan while it runs, from observed sizes. | [Distributed execution](../architecture/distributed.md#adaptive-execution) |
| Binder | The step that resolves names and types against the catalog. | [SQL front end](../architecture/sql.md#binder) |
| Core crates | `goose-ir`, `goose-vector`, `goose-function`, `goose-optimizer`, `goose-exec`; they do no I/O. | [Crate boundaries](../architecture/crates.md) |
| Credit | Permission to send a number of bytes or batches, granted by the receiver. | [Distributed execution](../architecture/distributed.md#direct-tcp-shuffle) |
| Driver | One pipeline running on one thread. | [Execution engine](../architecture/execution.md#scheduler) |
| Exchange | A plan node that moves rows between workers or threads. | [Physical planning](../architecture/physical-plan.md#physical-properties) |
| Fixed point | Applying rules until a full round changes nothing. | [Optimizer](../architecture/optimizer.md) |
| Global context | The one place library code reads environment, clock and CPU count. | [Crate boundaries](../architecture/crates.md#host-access) |
| GooseFrame | *(Internal architecture term)* The binary batch format for shuffle and spill (`GSF1`). | [Types](../architecture/types.md#gooseframe) |
| Grace hash join | A hash join that partitions both inputs and joins one partition at a time. | [Memory and spilling](../architecture/memory.md#grace-hash-join) |
| Memory pool | A tracker of reserved bytes against a limit; pools form a tree. | [Memory and spilling](../architecture/memory.md#memory-pools) |
| Morsel | One unit of scheduled work, usually a slice of rows from one part of a file. | [Execution engine](../architecture/execution.md) |
| Mount | *(Internal architecture term)* Runtime storage attachment backing a workspace `Catalog` under a name. | [Storage](../architecture/storage.md#mounts) |
| Pipeline | A chain of operators that pass batches without stopping. | [Execution engine](../architecture/execution.md) |
| Rendezvous hashing | Placement that ranks workers per item by a hash and picks the best. | [Distributed execution](../architecture/distributed.md#scan-placement) |
| Runtime filter | A filter built from a join's build side during the query and applied to the probe side's scan. | [Execution engine](../architecture/execution.md#runtime-filters) |
| Selection mask | A bitmap of the rows still live in a batch. | [Types](../architecture/types.md#selection-masks) |
| Shuffle | Repartitioning rows by hash across workers. | [Distributed execution](../architecture/distributed.md#shuffle) |
| Source range | A half-open range of UTF-8 byte offsets in the SQL text. | [SQL front end](../architecture/sql.md#source-locations) |
| Spill | Writing operator state to disk when memory is refused. | [Memory and spilling](../architecture/memory.md#spilling) |
| Stage | Part of a distributed plan that runs on workers without moving rows between machines. | [Distributed execution](../architecture/distributed.md) |
| Stage execution mode | `auto`, `interactive` or `batch`: how stages overlap and recover. | [Distributed execution](../architecture/distributed.md#stage-execution-modes) |
| Tenant | The customer or team a request belongs to; the unit of fair sharing and isolation. | [Security](../architecture/security.md#scopes-tenants-and-quotas) |
| Topology | Which workers, and how many, run a query. | [Optimizer](../architecture/optimizer.md) |
| WFQ | Weighted fair queuing: each query or tenant gets time in proportion to its weight. | [Execution engine](../architecture/execution.md#scheduler) |
| Workspace posture | `TrustedHost` or `RemoteUntrusted`: what a workspace may access. | [Storage](../architecture/storage.md#workspace) |
| Zone map | Minimum and maximum per column for a block of data, used to skip blocks. | [Storage](../architecture/storage.md#the-native-goose-format) |
