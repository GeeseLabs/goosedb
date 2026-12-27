---
title: "13. Coordinator Service & goose CLI"
description: How goose-control serves stateless HTTP SQL jobs, atomic generation-pinned reloads, multi-tier result retention, and the embedded Web Console alongside the single goose CLI binary.
---

# 13. Coordinator Service & `goose` CLI

Stateful database coordinators accumulate sticky session tables, fragile in-memory temp catalogs, and single-point-of-failure restarts. GooseDB's HTTP coordinator (`goose-control`, launched via `goose serve`) takes the opposite stance: **sessions do not live on the coordinator.** Each flock runs a single active stateless coordinator whose requests carry validated workspace overlays or rely on the coordinator's generation-pinned baseline `Goosefile`, while workers remain completely interchangeable ([Ch. 11: Distributed Stages & Shuffle](./distributed.md)).

User guides: [Coordinator & Workers](../guide/cluster/coordinator-and-workers.md), [Protocols, Metrics & Web Console](../reference/api/protocols-and-console.md).

## The Single `goose` Binary (`goose-cli`)

`goose-cli` compiles into one self-contained binary exposing twelve subcommands over the exact same engine core:

| Subcommand | Role |
| --- | --- |
| `sql` | Executes SQL locally in-process or remotely against a coordinator (supporting `--perf` / `--perf-out` profile export); launches the interactive TUI REPL when invoked without a query. |
| `inspect` | Inspects schema, stats, and metadata for a file, directory, stdin (`-`), or workspace relation. |
| `diff` | Compares schemas, summaries, and rows across two files, URIs, or relations. |
| `copy` | Copies or converts between files, remote URIs, tables, and stdio (`-`). |
| `completions` | Generates shell completion scripts (`bash`, `zsh`, `fish`, `powershell`). |
| `mcp` | Serves GooseDB catalog and query tools over Model Context Protocol stdio. |
| `ui` | Launches the local Web Console on `127.0.0.1` (with hot reload support and remote worker routes disabled). |
| `flock` | Starts, inspects, and manages local managed compute pools (`goose flock up`, etc.). |
| `serve` | Starts an HTTP coordinator service. |
| `worker` | Starts a stateless worker and registers with a coordinator, or manages registered workers (`list`, `drain`, `undrain`). |
| `job` | Manages remote coordinator jobs (`ls`, `show`, `wait`, `result`, `cancel`). |
| `workspace` | Authoring and operations for `Goosefile.toml` (`init`, `check`, `diff`, `reload`). |

### Local vs. Remote CLI Behavior

- **Settings precedence (first wins):** CLI flags → `GOOSE_*` environment variables → `--config` TOML file → built-in defaults.
- **Workspace discovery & REPL hygiene:** the CLI automatically discovers a `Goosefile` in the working directory and prints its path. The TUI REPL supports `.connect` and `.workspace`, and never writes secrets to `~/.goose_history`.
- **Unified output & live progress:** local and remote modes share `output.rs`. On interactive terminals, a progress bar appears once a query runs past **2 seconds** (`Duration::from_secs(2)`), using a **150 ms** HTTP long-poll interval (`wait_ms=150`) for remote jobs.
- **Stateless remote execution:** with `--connect`, the CLI sends the workspace as JSON on each request and streams results back as Arrow IPC.

## Job Admission, Execution & Failure Semantics

`POST /api/v1/jobs` executes either a single SQL statement or a semicolon-separated multi-statement script in order, returning the final statement's result (`result_mode: "stream_arrow"` requires a single read-only statement). Every remote job runs under **`RemoteUntrusted`** ([Ch. 9: Storage](./storage.md#workspace)) and cannot create temporary tables.

Walk through the admission lifecycle:

1. **Preflight & dynamic `PIVOT` discovery:** preflight checks auth scopes, table authorization, and principal quotas before allocating execution slots. Dynamic `PIVOT` discovers its output column values lock-free against the job's workspace snapshot within the same budget, deadline, and cancellation handle; concurrent conflicting writes fail cleanly with `409 CasConflict`.
2. **Unified deadline propagation:** one deadline governs admission queuing, worker execution, and result publication—expiring into a `FAILED` job with `timeout` (`HTTP 504` on direct errors). Explicit cancellation or a missed stream attachment produces `cancelled` (`HTTP 409`).

<a id="results"></a>

## Multi-Tier Result Retention & Two-Phase Streaming

Small results stay in a bounded in-memory cache by default. Operators select a persistence tier with `--job-store-tier` / `GOOSE_JOB_STORE_TIER` (default `auto` picks the first available tier below):

| Tier | Backing store | Failure & restart behavior |
| --- | --- | --- |
| `object-store` | Remote `--state-uri` (`GOOSE_STATE_URI`) | Persists terminal job records, idempotency bindings, and materialized Parquet results. Each coordinator start acquires the next epoch in `<state-uri>/lease.json` via conditional write and stamps issued job IDs with that epoch; a displaced coordinator stops writing and exits. Any unfinished job from an older epoch transitions to `FAILED` (`transport`) on first read. `X-Goose-State-Id` remains stable across restarts and is accepted anywhere `X-Goose-Coordinator-Id` is. |
| `scratch` | Local `--scratch-dir/results/` | Spills larger results to local scratch until eviction or coordinator restart. |
| `memory` | In-memory cache only | Rejects oversized results and forced Parquet spills (use SQL `LIMIT` or `stream_arrow`). |

State, shuffle, and scratch paths are reserved strictly for the coordinator—SQL queries cannot read/write them or write under read-only mounts.

`/api/v1/jobs/{id}/results` negotiates output via `Accept` across **Arrow IPC**, lossless **NDJSON**, **CSV**, **TSV**, and **JSON**.

When a caller selects **`result_mode: "stream_arrow"`**, the coordinator opens a live streaming cursor with three safety guarantees:

1. **Single synchronized attachment:** at most one reader can attach to the stream.
2. **Retry latch on first batch:** once the first Arrow batch leaves the coordinator, the retry latch closes so rows can never be duplicated by a transparent retry.
3. **Two-phase stream termination:** the Arrow EOS marker and final HTTP chunk terminator are **withheld until the job's terminal state commits**—guaranteeing a client never mistakes a mid-stream failure for a clean end-of-stream.

## HTTP API & Embedded Web Console

| Route | Purpose |
| --- | --- |
| `/api/v1/query` | Synchronous SQL execution (waits up to effective timeout when `wait_ms` is omitted) or `dry_run: true` plan/schema validation (`POST`). |
| `/api/v1/jobs` | Submit SQL jobs (`POST`) and list job history with execution profiles (`GET`; pass `?include_internal=true` to include `ephemeral: true` helper jobs). |
| `/api/v1/jobs/{id}` | Long-poll job status (`GET`) or cancel (`DELETE`). |
| `/api/v1/jobs/{id}/results` | Fetch paged materialized results (`GET`), or attach to a live `stream` / `stream_arrow` cursor (filtering, sorting, and `SUMMARIZE` run as standard SQL/ScopeQL jobs via `inputs`). |
| `/api/v1/jobs/{id}/profile` | Export a `goose-profile-v1` `.gprof.jsonl` execution profile (`?redacted=true&max_bytes=`). |
| `/api/v1/uploads` | Stage (`POST`, with optional `X-Content-SHA256` verification and `sha256` receipt) and release (`DELETE /api/v1/uploads/{id}`) temporary input files. |
| `/api/v1/tables`, `/api/v1/tables/{name}` | List visible tables and inspect maintenance metadata. |
| `/api/v1/workers/{id}` | Inspect slot events or trigger graceful drain/undrain. |
| `/api/v1/cluster` | Inspect membership, sandbox posture, cache stats, and cluster metrics. |
| `/api/v1/cluster/reload` | Atomically hot-reload server `Goosefile.toml`, secrets, tokens, and cluster keys (`POST`). |
| `/metrics` | Prometheus metrics endpoint (`metrics:read` or `cluster:admin`). |

The HTTP server enforces `MAX_CONNECTIONS = 256` and `MAX_HTTP_HEADER_BYTES = 64 KiB` (plus auth/CORS/header guards in [Ch. 15: Security](./security.md)). The embedded Web Console (`console/`) ships as a single self-contained HTML bundle served straight from the binary, storing unlock tokens strictly in browser `sessionStorage` and hosting four workspaces (`SQL ⌘1`, `Jobs ⌘2`, `Cluster ⌘3`, and the unified `Profile ⌘4` player).

## Topology, Atomic Hot Reload & Key Rotation

Each flock runs a single active coordinator (`replicas: 1`, `strategy: type: Recreate`) and scales compute horizontally across a static pool of stateless workers that register directly with the coordinator (`X-Goose-Coordinator-Id`):

- With zero healthy workers, local-eligible queries execute immediately on the coordinator.
- With healthy workers registered, the static pool leases workers immediately and queues excess queries until slots free; draining workers reject new assignments while completing active stages.

### Generation-Pinned Hot Reload & Zero-Downtime Rotation

`POST /api/v1/cluster/reload`, Unix `SIGHUP`, and `--watch` (500 ms content-hash/mtime polling with zero OS watcher dependency) all converge on one **transactional reload pipeline**:

1. Stage the new `Goosefile`, secrets, static token table, and cluster keys completely in memory and run full validation + auth non-downgrade checks.
2. Publish a new generation atomically under one write lock, reporting any startup-only fields (`read_only`, `threads`, `drain_timeout`, `idle_exit`, listen address) in `ReloadSummary.restart_required_fields` rather than silently swallowing them.
3. Every HTTP request pins one generation before authentication; in-flight jobs finish against their original snapshot, and invalid configs leave the active generation untouched.

For cluster key rotation, `--cluster-token-file` (or TOML `[auth].cluster_token_files`) accepts an ordered list of keys (primary first): outbound calls authenticate with the primary key while HTTP and worker RPC listeners accept **all** configured keys during the rolling worker transition.

## Authorization & Table Policies

Every route checks fine-grained Bearer scopes (`query:read`, `query:maintain`, `query:write`, `workspace:override`, `metrics:read`, `cluster:admin`). Beyond route scopes, the default **`CatalogPolicyAuthorizer`** (`TableAuthorizer`, replaceable via `ControlPlane::with_table_authorizer`) enforces server `[auth]` and `[auth.catalogs.<name>]` rules (`default_deny`, `public`, `allow_roles`, `maintain_roles`, `write_roles`) across metadata, scans, and sinks per catalog alias and storage prefix. Job visibility follows `owner_subject`; the `tenant` label drives fair scheduling and metrics without granting data access.

## Code Entry Points & Next Steps

- `crates/goose-cli/src/cli.rs`, `sql.rs`, `repl/`, `output.rs`, `workspace_tools.rs`: `goose` binary and subcommands.
- `crates/goose-control/src/lib.rs`, `jobs/`, `profile_v1.rs`: job lifecycle, multi-tier results, hot reload, and profile export.
- `crates/goose-control/src/http_server.rs`, `http_server/jobs.rs`, `http_protocol.rs`: HTTP API and workspace endpoints.
- `crates/goose-control/src/authz.rs`, `pool.rs`, `cluster.rs`: `CatalogPolicyAuthorizer`, static pool admission, and membership.
- `console/`: embedded Web Console (`SQL`, `Jobs`, `Cluster`, `Profile`).
- **Previous:** [← 12. Flock Control Plane](./compute-control-plane.md) · **Next:** [14. Embedding & C11 ABI →](./embedding.md)
