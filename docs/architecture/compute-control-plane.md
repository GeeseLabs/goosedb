---
title: "12. Flock Compute Control Plane"
description: How a Flock separates managed compute pool lifecycle from client sessions — transparent catalog routing, lazy loopback coordinator startup, idle exit, and scoped job lifetimes.
---

# 12. Flock Compute Control Plane

A recurring friction point in analytical workflows is the cliff between laptop analysis and cluster compute: data scientists prototype in-process with `pygoose`, hit a 200 GB table, and then have to rewrite connection code, provision credentials, and manually start/stop background daemons.

A **[Flock](../reference/glossary.md)** bridges that gap by separating **compute pool operations** from **client sessions**. Operators (or a local context manager) define a pool's physical limits—per-node `threads`, `memory_limit` (or a recommended `--node-size`), static `workers` count, and an optional `idle_secs` shutdown timeout—while CLI, Python, and `Goosefile` clients join and leave the named Flock freely without ever sizing infrastructure or owning daemon lifecycles.

<ArchDiagram id="compute-control-plane" />

## Placement Routing: Local vs. Flock in One Connection

Callers choose between two explicit execution contracts over the same `pygoose.compute.ComputeProvider` interface:

| Statement | Embedded session with a remote catalog | Explicit Flock session (`connect(flock=...)`) |
| --- | --- | --- |
| `SELECT 1` or generated `range()` | Runs locally in-process | Runs on Flock coordinator / workers |
| Query on a bound remote catalog | Routes to the catalog's named compute binding | Uses the Flock's server-side catalog |
| Mix local and remote tables in one query | Rejected cleanly before starting compute | Only server-side tables are visible |

In embedded mode, placement runs offline through `crates/goose-dataframe/src/database/placement.rs`: parameters are validated before acquiring compute, `EXPLAIN PLACEMENT` works with zero network traffic, and a project `Goosefile` can only reference connections explicitly injected by the host application in `compute`.

In Python, `connect(flock="analytics")` resolves the Flock name from the current Python context (or an explicit connection map so multi-threaded programs avoid global registries). **Opening a session never starts compute**—processes launch lazily on the first statement that actually requires them.

## Process Lifecycle State Machine

For process-local Flocks (`LocalFlock` + `WorkerController`), startup is serialized across concurrent callers and pinned strictly to loopback:

| Transition | Trigger & invariant |
| --- | --- |
| **Suspended → Running** | First query calls `acquire()`. Concurrent callers coalesce onto one startup: spawns a loopback coordinator on an OS-assigned port, starts the configured static workers, and waits for worker registration before handing out the session. A failed start cleans up all child processes and returns to `Suspended`. |
| **Running → Suspended** | Coordinator exits cleanly after `idle_secs` with zero active jobs/distributed queries, or when the owning process exits. Releases all worker processes and temporary files. |
| **Any → Closed** | Anonymous connection closes or the owner exits the named Flock context. Borrowed sessions leave the shared group alive. |

Active jobs and in-flight distributed queries always block idle exit.

## Scoped Credentials & Ephemeral Job References

Every fresh Flock startup generates independent, ephemeral credentials: a `query:read` reader token for query sessions, an operator token, hashed user tokens in a temporary coordinator config, and a cluster token handed to local workers with a minimal environment.

A remote job handle carries **`(coordinator_id, job_id)`**. Resuming via `attach()` looks up **only that exact live coordinator**:

- If the coordinator has exited after idle timeout or the result has expired, `attach()` returns an error—**the client never silently re-executes SQL on a fresh coordinator**, because the underlying Iceberg/Parquet data may have moved on.
- A Flock holds no durable job registry or result archive; user catalogs and source tables keep their own independent lifetimes.

## Code Entry Points & Next Steps

- `crates/goose-cli/src/flock.rs`: local capacity resolution and `goose flock` CLI commands.
- `crates/goose-dataframe/src/database/placement.rs`: offline catalog placement resolution.
- `python/src/pygoose/compute.py`, `flock.py`, `_local_workers.py`: `ComputeProvider`, `LocalFlock`, and `WorkerController`.
- `crates/goose-cli/src/serve.rs` and `crates/goose-control/src/http_server.rs`: idle-exit tracking and activity guards.
- **Previous:** [← 11. Distributed Stages & Shuffle](./distributed.md) · **Next:** [13. Coordinator & CLI →](./coordinator.md)
