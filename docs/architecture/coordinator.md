# Coordinator service and CLI

The coordinator is the HTTP service that accepts SQL jobs, plans them, runs them on workers and stores their results. It lives in `goose-control` and is started with `goose serve`. A coordinator keeps jobs in memory and treats workers as interchangeable, so several coordinators can run side by side. How a job runs on workers is in [Distributed execution](distributed.md). User guides: [Coordinator and workers](../guide/cluster/coordinator-and-workers.md), [Protocols and console](../reference/api/protocols-and-console.md).

## The `goose` CLI

`goose-cli` builds one binary, `goose`, with these subcommands:

| Subcommand | What it does |
| --- | --- |
| `sql` | Runs SQL locally, or against a coordinator. Also the REPL. |
| `inspect` | Inspects a file, directory or workspace relation. |
| `ui` | Opens the local Web Console on `127.0.0.1`. |
| `flock` | Manages shared local compute pools. |
| `serve` | Starts a coordinator. |
| `worker` | Starts a worker and joins a coordinator. |
| `perf` | Profiles one query locally or on a coordinator; see [Observability](observability.md#profiling-a-local-query). |
| `config` | Shows the effective client configuration and setting sources (`goose config show`). |
| `job` | Lists, inspects, waits for, reads results of, or cancels remote coordinator jobs (`ls`, `show`, `wait`, `result`, `cancel`). |
| `workspace` | Manages Goosefiles (`init`, `check`, `plan`, `diff`, `schema`, `save`). |

**Local mode.** `goose sql` runs in-process, on an embedded database and session. Settings are resolved in this order, first wins: command-line flags, `GOOSE_*` environment variables, the `--config` TOML file, defaults.

**Workspace discovery.** The CLI discovers a Goosefile in the working directory and reports its path.

**REPL.** The REPL supports `.connect` and `.workspace` commands. Secrets are never written to the history file, `~/.goose_history`.

**Output.** Local and remote modes share one output module (`output.rs`). On an interactive terminal, a progress bar appears once a query has run for more than 2 seconds (`Duration::from_secs(2)`); once active, remote polling uses a 150 ms HTTP long-poll interval (`wait_ms=150`).

**Remote mode.** With `--connect`, the CLI sends the workspace as JSON with each request, so the coordinator needs no session state. Results come back as Arrow IPC.

## Jobs

`POST /api/v1/jobs` executes a single SQL statement or a semicolon-separated multi-statement SQL script in order and returns the final statement's result. Setting `result_mode: "stream_arrow"` requires a single read-only statement. Every remote job runs under the `RemoteUntrusted` workspace posture (see [Storage and formats](storage.md#workspace)) and may not create temporary tables.

Dynamic `PIVOT` must discover its column values before planning. The coordinator does this without taking a lock, against the job's own workspace snapshot, and within the job's budget, deadline and cancellation. If an ad-hoc write changes the data at the same time, the job fails with `409 CasConflict`.

Preflight reserves quota before the job starts. A concurrent conflicting change returns `409 CasConflict`. The same deadline applies through admission, execution and publication. Expiry produces a failed job with `timeout` (HTTP 504 for a direct error). User cancellation and a missed stream attachment produce `cancelled` (HTTP 409).

## Results

By default, the coordinator keeps small results in a bounded memory cache. Choose a tier with `--job-store-tier` or `GOOSE_JOB_STORE_TIER`. The default `auto` selects the first available tier below.

- `object-store` requires a remote `--state-uri`. The coordinator persists terminal job records, idempotency bindings and materialized Parquet results there. A replacement coordinator can retrieve completed jobs by ID. Job listings reflect the local cache.
  One coordinator writes a state root at a time. Each start takes the next epoch in `<state-uri>/lease.json` with a conditional write, and the job IDs it issues carry that epoch. A coordinator that finds a newer epoch stops writing state and exits. The first read of a job that an earlier epoch left unfinished marks it `FAILED` with error code `transport`. Job records and responses carry the root's `state_id` (header `X-Goose-State-Id`), which stays the same across restarts and is accepted wherever `X-Goose-Coordinator-Id` is.
- `scratch` requires `--scratch-dir`. Larger results spill to `results/` under that directory until eviction or restart.
- `memory` rejects oversized results and forced Parquet spills. Use a SQL limit or request a live stream.

Set the remote root with `GOOSE_STATE_URI` or configure both options under `[server]` as `state_uri` and `job_store_tier`. Reserve the state, shuffle, scratch and notebook locations for the coordinator. SQL cannot read or write those locations or write under a read-only mount.

`/api/v1/jobs/{id}/results` returns a job's result in the format the client asks for in `Accept`: Arrow IPC, lossless NDJSON, CSV, TSV or JSON.

With `result_mode: "stream_arrow"`, the client instead reads a live streaming cursor:

- Only one reader can attach, and attachment is synchronized.
- The retry latch closes when the first batch is published. After that, the job is not retried.
- Encoding finishes in two phases. The Arrow end-of-stream marker and the HTTP chunk terminator are withheld until the job's final state is committed. A client therefore never sees a clean end for a job that later fails.

## HTTP API

| Path | Purpose |
| --- | --- |
| `/api/v1/jobs` | Submit jobs and list history with profiles. |
| `/api/v1/jobs/{id}` | Long-poll status with GET or cancel with DELETE. |
| `/api/v1/jobs/{id}/results` | Fetch or filter job results. |
| `/api/v1/jobs/{id}/column-stats` | Compute column statistics with POST. |
| `/api/v1/tables`, `/api/v1/tables/{name}` | List tables and inspect maintenance details. |
| `/api/v1/workspaces/validate` | Validate a remote workspace. |
| `/api/v1/notebooks` | Manage notebooks and check source versions. |
| `/api/v1/workers/{id}` | Read slot events or request a drain. |
| `/api/v1/cluster` | Read membership, sandbox, cache and autoscaler metrics. |
| `/api/v1/cluster/reload` | Reload the server baseline and credentials with POST. |
| `/api/v1/cluster/autoscaler` | Poll the provisioning plan without resetting idle time. |
| `/metrics` | Prometheus metrics. |

The HTTP server accepts at most 256 connections at once (`MAX_CONNECTIONS`). Request headers are limited to 64 KiB (`MAX_HTTP_HEADER_BYTES`).

The web console is a single embedded HTML file. Its unlock dialog keeps the token in the browser's `sessionStorage`.

Authentication and request guards are in [Security](security.md).

## Scaling and reload

Coordinators that do not share a `--state-uri` run active-active. Workers are provisioned either by hand (`manual`) or by calling out to a webhook (`webhook`). Each coordinator identifies itself with the `X-Goose-Coordinator-Id` header.

The [worker plan](../guide/cluster/provisioning.md) combines membership and admission state under the pool lock. The pool withholds release permission while a draining worker holds a query slot or a maintenance lease, even between tasks. External providers own resource identity, startup and termination. A new process joins through normal registration and health checks.

An administrator can send `POST /api/v1/cluster/reload`. Unix `SIGHUP` invokes the same callback. The coordinator stages the Goosefile, secrets, static token table and cluster keys before publishing a generation under one write lock. Each HTTP request pins a generation before authentication. In-flight jobs keep their workspace, and invalid input leaves the active generation intact.

During rotation, `--cluster-token-file` accepts one key per line, with the primary first. The ordered TOML alternative is `[auth].cluster_token_files`. Outbound connections use the primary. HTTP and direct RPC listeners accept all configured keys. [Rotate keys](../guide/cluster/security-and-deployment.md#rotate-cluster-keys-and-reload-configuration) by rolling workers through the overlap period.

## Authorization

SQL admission checks `query:read` and `query:write` per statement. Non-empty client overlays require `workspace:override`. Notebook routes check `notebook:read` or `notebook:write`. Cluster operations, cross-caller job access and scheduling overrides require `cluster:admin`.

The default `TableAuthorizer` (`CatalogPolicyAuthorizer`) enforces server-configured `[access]` and `policies.d/*.toml` rules across the operator snapshot for each catalog alias and matching storage prefix, applying `default_deny`, `public`, `allow_roles`, and `write_roles` to metadata, scans and sinks. Embedders can supply a replacement through `ControlPlane::with_table_authorizer`. Catalog delegation forwards the verified identity independently of the scheduling tag.

Job ownership follows `owner_subject`. The `tenant` label and weight drive scheduling and metrics without granting data access.

## Code entry points

- `crates/goose-cli/src/cli.rs`, `sql.rs`, `repl/`, `output.rs`: CLI.
- `crates/goose-control/src/authz.rs` defines table policy.
- `crates/goose-control/src/lib.rs`, `jobs/`: jobs and results.
- `crates/goose-control/src/http_server.rs`, `http_server/jobs.rs`, `http_protocol.rs`: HTTP API.
- `crates/goose-control/src/provisioner.rs`, `pool.rs` and `cluster.rs` implement admission and scaling.
- `console/`: web console source.
