# Glossary

## Core Concepts

GooseDB's public model centers on five user-facing concepts:

| Concept | Meaning | Reference |
| --- | --- | --- |
| **Workspace** | A `Goosefile.toml` (or `Goosefile`) declaring catalogs, tables, views, credentials, limits, and environment profiles. | [Goosefile workspaces](./workspace-dsl.md) |
| **Catalog** | A named namespace tree backing tables and views — local or S3 Apache Iceberg (`type = "iceberg"`), Iceberg REST (`type = "iceberg_rest"`), local directory, or remote coordinator (`type = "remote"`). | [Open formats](./formats/open-formats.md) |
| **Table & View** | A persisted or ad-hoc relation inside a catalog. Persisted Iceberg tables carry atomic CAS snapshots and optional `goose.managed_by` ownership; persisted views (`CREATE VIEW`) use `SECURITY INVOKER` live query binding. | [DML & DDL](./sql/dml-and-ddl.md) |
| **Flock** | One zero-external-database coordinator plus an optional elastic worker pool executing queries over a shared workspace. | [Flock compute control plane](../architecture/compute-control-plane.md) |
| **Job** | A tracked SQL execution submitted via `POST /api/v1/jobs` (or `goose sql --detach`), carrying `write_origin`, resource limits, idempotency keys, progress counters, and paged or streamed results. | [Protocols & Console](./api/protocols-and-console.md) |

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
| Flock | A temporary group of compute nodes. A name lets sessions share the group. | [Flock compute control plane](../architecture/compute-control-plane.md) |
| Global context | The one place library code reads environment, clock and CPU count. | [Crate boundaries](../architecture/crates.md#host-access) |
| GooseFrame | *(Internal architecture term)* The binary batch format for shuffle and spill (`GSF1`). | [Types](../architecture/types.md#gooseframe) |
| Grace hash join | A hash join that partitions both inputs and joins one partition at a time. | [Memory and spilling](../architecture/memory.md#grace-hash-join) |
| Memory pool | A tracker of reserved bytes against a limit; pools form a tree. | [Memory and spilling](../architecture/memory.md#memory-pools) |
| Morsel | One unit of scheduled work, usually a slice of rows from one part of a file. | [Execution engine](../architecture/execution.md) |
| Mount | *(Internal architecture term)* Runtime attachment backing a workspace catalog or directory under a name. | [Storage](../architecture/storage.md#mounts) |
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
| Workspace | Mounts, secrets and settings that say where data lives. | [Storage](../architecture/storage.md#workspace) |
| Workspace posture | `TrustedHost` or `RemoteUntrusted`: what a workspace may access. | [Storage](../architecture/storage.md#workspace) |
| Zone map | Minimum and maximum per column for a block of data, used to skip blocks. | [Storage](../architecture/storage.md#the-native-goose-format) |
