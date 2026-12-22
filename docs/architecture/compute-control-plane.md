---
title: Flock compute control plane
description: How a process-local Flock starts a coordinator, attaches static workers and expires job references on shutdown.
---

# Flock compute control plane

A [Flock](../reference/glossary.md) is a shared, managed compute pool. Pool operations are separated from client sessions: any CLI, Python, or Goosefile client can join a named Flock and leave at any time without owning pool lifecycle. Job references remain valid while the original coordinator retains the result.

Operators configure physical per-node limits (`threads`, `memory_limit`, or a recommended `profile`), a static worker count (`workers`), and an optional idle shutdown timeout (`idle_secs`). Clients never specify sizing.

<ArchDiagram id="compute-control-plane" />

## Choose where SQL runs

Choose an embedded connection for catalog routing, or a Flock session to send every statement to one binding. Both paths use the same compute provider interface (`pygoose.compute.ComputeProvider`).

| Statement | Embedded with a remote catalog | Explicit Flock session |
| --- | --- | --- |
| `SELECT 1` or a generated range | Embedded engine | Coordinator or workers |
| Read from a bound remote catalog | Resolve its connection name | Use the Flock's server catalog |
| Mix local and remote tables | Reject before starting compute | Only server-side tables are visible |

Embedded placement uses the engine's catalog resolution. It checks parameters before acquiring compute. `EXPLAIN PLACEMENT` works offline. A project Goosefile can name only connections the application explicitly supplies in `compute`.

An explicit `connect(flock="analytics")` resolves the name in the current Python context. An explicit connection map replaces that lookup. This allows another thread to use the same provider without a global registry. Opening a session does not start compute.

## Own processes for a bounded lifetime

The local backend serializes first use. It starts a loopback coordinator on an OS-assigned port, launches the configured static workers, and waits for them to register before sharing the session. The coordinator owns physical admission, execution and result retention.

| Transition | Trigger |
| --- | --- |
| Suspended to running | A new query calls `acquire()`. Concurrent callers share one startup. A failed start cleans up and leaves the provider suspended. |
| Running to suspended | The coordinator exits after its idle interval or the process ends. The provider releases its worker processes and temporary files. |
| Any state to closed | The anonymous connection closes or the owner exits the named Flock context. Borrowed sessions leave the group alive. |

Active jobs and distributed queries block idle exit.

## Keep credentials and results scoped

Each startup generates independent reader, operator and worker registration credentials. The query session has `query:read`. The coordinator gets a temporary configuration with hashed user tokens. The local worker adapter gives workers the cluster credential and a minimal environment.

A job reference carries `coordinator_id` and `job_id`. Resume calls `attach()`, which only looks up the original live coordinator. If the coordinator has exited or the result has expired, the caller gets an error. The client never replays the SQL on a new process. A fresh submission may see different data.

The Flock keeps no durable registry, job queue or result archive. The coordinator can spill to temporary scratch space during execution. User-managed catalogs and source files have their own lifetimes.

## Code entry points

- `crates/goose-cli/src/flock.rs` resolves local capacity and runs the CLI group.
- `crates/goose-dataframe/src/database/placement.rs` resolves catalog placement.
- `python/src/pygoose/compute.py` implements Flock sessions and provider selection.
- `python/src/pygoose/flock.py` and `python/src/pygoose/_local_workers.py` own local coordinator and static worker lifetimes.
- `crates/goose-cli/src/serve.rs` and `crates/goose-control/src/http_server.rs` govern idle exit and activity.
