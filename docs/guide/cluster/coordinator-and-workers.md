---
title: Coordinator & Workers
description: Start a coordinator and a static worker pool, and inspect how each job used workers.
---

# Coordinator & Workers

The client chooses a coordinator. That coordinator plans the query and decides whether to run it itself or lease workers. Try [the same SQL locally and remotely](../local-to-cluster.md) to check the first decision, then use this page to inspect the second.

Coordinators plan against mounted catalogs and dispatch stage fragments with scoped storage grants over TCP. Workers keep no persistent catalog. The coordinator tracks jobs in memory, so follow-up requests must return to the original instance.

## Starting a Coordinator & Workers

Use two terminals for a static local pool. Run one command in each, then press Ctrl+C in the worker terminal first when finished.

```sh
goose serve --http 127.0.0.1:8080
```

```sh
goose worker --join http://127.0.0.1:8080
```

Start as many worker processes as your cluster needs. With zero workers registered, local-eligible queries run immediately on the coordinator; once workers join, the coordinator dispatches distributed queries across the healthy pool.

For a 1-coordinator + 2-worker local cluster, use [Docker Compose](./operations-runbook.md) from the repository root. For a shared deployment, configure [authentication and shared storage](./security-and-deployment.md). The next example assumes the workspace and token files already exist.

```sh
goose serve -w /etc/goose/Goosefile --http 127.0.0.1:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --token-file /etc/goose-auth/client-token

goose worker --join http://127.0.0.1:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --threads 4 --scratch-dir /var/tmp/goose-worker
```

- **Shared write targets**: `goose serve` rejects relative local sink paths (`COPY ... TO './out.parquet'`). Write distributed outputs to object-store URIs, mounted catalogs, or absolute shared paths.
- **Stage memory ceilings**: Concurrent stages share a worker memory pool sized to **80% of visible host/cgroup RAM** by default (with a 15% shuffle inbox envelope, leaving headroom for the runtime and allocator). For example, a dedicated 128 GiB worker budgets ~102.4 GiB for operator execution automatically without flags. Workers sharing a process in a cgroup share the largest active budget. A job's `limits.memory_limit` caps each participating worker stage (clamped to caller quota and worker capacity), and completed job profiles report effective limits under `stage_memory`.

## Query history

Use `goose serve --history-dir /var/lib/goose/history` to keep the latest 200 completed queries on local disk. With only `--scratch-dir`, the coordinator uses the `history` subdirectory. Without either directory, query history stays in memory. A managed local Flock keeps its log in `<name>.history` beside its per-run state directory.

Reserve a private directory for each coordinator. The `queries.jsonl` file includes SQL, timings, plans, errors and tenant IDs. GooseDB removes URI credentials and masks credential fields. Keep secrets out of SQL literals. The log is separate from HTTP job listings and result storage.

The coordinator writes in the background and drains pending records on close. A crash can lose pending writes. Startup repairs a partial final line. When an append would exceed twice the retention limit, the coordinator replaces the file atomically with the retained records.

## Worker Registration & Network Topology

Workers receive scoped storage grants for their work and support two control-plane transports:

- **Direct TCP (`--transport direct`, default)**: Worker registers over HTTP and binds a direct TCP listener for coordinator RPCs and peer-to-peer shuffles. `--direct-bind <HOST:PORT>` defaults to `0.0.0.0:0` when cluster auth is configured (or `127.0.0.1:0` on unauthenticated loopback). On Kubernetes or firewalled networks, bind a fixed port (`--direct-bind 0.0.0.0:9001`) and set `POD_IP` or `--advertise <HOST:PORT>` if route auto-detection does not match the routable address.
- **Outbound WebSocket Tunnel (`--transport tunnel` / `GOOSE_WORKER_TRANSPORT=tunnel`)**: Worker binds **no inbound TCP port** and opens an authenticated outbound WebSocket to `GET /api/v1/internal/worker/channel` over the coordinator's HTTP/HTTPS endpoint. Stage RPCs, streaming results, heartbeats, drain signals, and scan-credit debits multiplex over this channel; disconnect marks the worker offline immediately. Ideal for NAT, L7 proxies, and serverless containers.
- **Internal cluster auth**: `--cluster-token-file <PATH>` (`GOOSE_CLUSTER_TOKEN_FILE`, `[auth].cluster_token_file`) authenticates worker bootstrap, registration, WebSocket channels, heartbeats (`3 s` interval, `30 s` eviction), and direct TCP streams separately from client Bearer tokens.

## Adaptive Routing & Shuffle Modes

The default `--scale-out-threshold` determines when to consider distributed execution. Even with healthy workers registered, the coordinator can choose to run a plan itself based on CPU capacity, exchange cost and plan shape. Setting `--max-local-scan` requires workers above that estimate.

| Job field `progress.routing_reason` | What happened |
| --- | --- |
| `below_threshold` | The scan estimate fell below the scale-out threshold, 64 MiB by default. |
| `local_cost` | Workers were available but the cost model favored execution on the coordinator. |
| `local_only` | No healthy workers were registered or the plan could only run on the coordinator. |
| `warm_lease` / `pool_lease` | The job obtained workers directly from idle capacity or through the static pool queue. |

Initial width targets 256 MiB per worker, capped by the number of healthy registered workers. A distributed read that runs out of memory can retry once with twice the workers up to the healthy worker count.

| `--shuffle-mode` (`GOOSE_SHUFFLE_MODE`) | Behavior |
| --- | --- |
| `auto` (default) | Uses `direct-tcp` when all participating workers expose direct TCP; automatically switches multi-worker queries to `object-store` when any participating worker is tunnel-only (single-worker queries stay in worker memory). |
| `direct-tcp` | Streams partitions peer-to-peer over direct TCP (spilling to each node's local `--scratch-dir/spill` when memory fills). Fails if participating multi-worker nodes are tunnel-only. |
| `object-store` | Exchanges shuffle partitions through an explicitly configured remote `--shuffle-uri` (`<shuffle_uri>/job_<id>/...`) with automatic cleanup. |

Storage roles stay strictly separated: `--scratch-dir` is **node-local** ephemeral disk for operator spill, TCP shuffle spill, coordinator result spill, and L2 object cache (omit on diskless/read-only containers); `--shuffle-uri` (`GOOSE_SHUFFLE_URI`) requires an explicit **remote object-store URI** (such as `s3://bucket/goose-shuffle`, with no implicit warehouse subdirectory fallback) shared across workers.

To isolate operator storage from user SQL in shared or public Flocks, mark infrastructure credentials in the server `Goosefile.toml` (`[auth.<name>]`, including `type = "aws_chain"`) with `internal = true` (available only to coordinator-managed `--state-uri` / `--shuffle-uri` and explicit trusted server `[catalogs.<name>]` entries referencing `auth = "<name>"`, never to ad-hoc user queries or untrusted client workspaces), and start `goose serve --read-only` (`GOOSE_READ_ONLY=true`) when serving read-only sandboxes.

Multi-tenant workloads share CPU, remote object-store range permits, and worker slots proportionally by `tenant_id` and `weight` (`1..=10,000`, default `100`). See [Distributed Execution](../../architecture/distributed.md) for adaptive query execution (broadcast switching, partition coalescing, skew splitting) and three-layer fair-scheduling internals.

## Protect a small coordinator

Set `--max-local-scan 32MiB` on the coordinator to require a worker lease when a plan's estimated scan exceeds 32 MiB. A plan with local-only inputs fails with `quota_exceeded` above the limit. If no healthy workers are registered, execution returns a transport error immediately. The default leaves local execution unrestricted by this estimate.

Use the job's `max_scan_bytes` for scan accounting and `--memory-limit` for memory. The placement check uses estimates and cannot bound actual reads or memory usage.

A retained inline result can join another table on workers. All aliases share a transfer budget based on the healthy worker count, broadcast threshold and memory limits. Results spilled to Parquet and inline inputs that exceed this budget require coordinator execution.

### Compare a job with its worker pool

With the unauthenticated loopback server above running, inspect a small job and the entire pool from a third terminal. On an authenticated deployment, the cluster endpoint requires `cluster:admin`.

```sh
export GOOSE_CONNECT=http://127.0.0.1:8080
job_id=$(goose sql --detach "SELECT 42")
goose job wait "$job_id"
curl -fsS "$GOOSE_CONNECT/api/v1/cluster"
```

The job's `needed_workers` describes that query and `progress.pool_wait_ms` reports time spent waiting to acquire a worker lease when workers were saturated (use `job.queue_ms` or submission/start timestamps to diagnose coordinator admission queue delay). The cluster response field `metrics` summarizes healthy/draining workers, active/queued queries, and total cores.

## Connect PostgreSQL clients

`--pg-port` accepts clients that speak PostgreSQL protocol 3.0 on the HTTP bind address:

```sh
goose serve ./lake --pg-port 5432 --token-file /etc/goose-auth/client-token
PGPASSWORD="$(cat /etc/goose-auth/client-token)" psql -h 127.0.0.1 -U analyst lake
```

The password is a client token. It alone selects the principal, so the user and database names are informational. Queries run as jobs with the same scopes, catalog rules, quotas, timeouts and read-only mode as HTTP. The token is checked again before each request. Without client authentication, the listener accepts only loopback binds unless `--insecure-no-auth` is set.

- The listener does not offer TLS. Use a private network or a TLS tunnel for remote clients, because the token is sent in clear text.
- `BEGIN`, `COMMIT` and `ROLLBACK` are accepted around queries, but each query reads its own snapshot. Statements that change data fail inside a transaction block, because they could not be rolled back. Enable autocommit in the driver to write.
- `SET statement_timeout`, `SET default_transaction_read_only`, and `SET search_path` (selecting the primary schema for unqualified table references) take effect. Other session settings are accepted for compatibility and do not change query results.
- Read-only `system.*` (`catalogs`, `schemas`, `tables`, `views`, `columns`, `table_properties`, `settings`, `functions`) and ANSI `information_schema.{schemata, tables, views, columns}` views are available alongside `SHOW` and `DESCRIBE`. Partial `pg_catalog` compatibility is also provided: `pg_namespace`, `pg_type`, `pg_class`, `pg_attribute`, `pg_tables`, `pg_views`, and `pg_am` are populated alongside empty compatibility relations (`pg_index`, `pg_description`, `pg_attrdef`, `pg_constraint`) and basic connection probes (`version()`, `current_database()`, `current_schema()`, `current_user`); clients querying unsupported `pg_catalog` relations may still see errors.
- `UINT64` columns are sent as `NUMERIC` and `VARIANT` columns as `JSON`. `TIMESTAMP` values have no time zone and are in UTC.

## Pool Routing & Lifecycle Flags

Configure static pool routing via CLI flags, environment variables, or `[server]` in `server.toml`:

| Flag | Env Var | Default | Purpose |
| --- | --- | --- | --- |
| `--max-local-scan <SIZE>` | `GOOSE_MAX_LOCAL_SCAN` | unset | Require remote workers above this estimated scan size |
| `--scale-out-threshold <SIZE>` | `GOOSE_SCALE_OUT_THRESHOLD` | `64MiB` | Scan estimate at which to consider healthy workers |
| `--default-timeout <DURATION>` | `GOOSE_DEFAULT_TIMEOUT` | none | Default per-job execution deadline (e.g. `30s`, `5m`; legacy alias `--default-timeout-secs`) |
| `--drain-timeout <DURATION>` | `GOOSE_DRAIN_TIMEOUT` (`GOOSE_DRAIN_TIMEOUT_SECS` alias) | `25s` | Graceful drain window on `SIGTERM` / `SIGINT` (legacy alias `--drain-timeout-secs`) |
| `--idle-exit <DURATION>` | `GOOSE_IDLE_EXIT` (`GOOSE_IDLE_EXIT_SECS` alias) | none | Optional self-exit timeout when a coordinator or worker is completely idle |
| `--log-level <LEVEL>` / `--log-format <FMT>` | `GOOSE_LOG_LEVEL` / `GOOSE_LOG_FORMAT` | `warn,goose_execution=info` / `text` | Structured stderr log level and `text` or `json` format |

## Server TOML & `SIGHUP` Reload

Pass `--config /etc/goose/server.toml` (`GOOSE_SERVER_CONFIG`) for reproducible deployments (unknown keys fail startup):

```toml
[server]
http = "0.0.0.0:8080"
workspace = "/etc/goose/Goosefile"
shuffle_mode = "auto"
drain_timeout = "25s"
scale_out_threshold = "64MiB"

[auth]
cluster_token_file = "/etc/goose-auth/cluster-token"
token_file = "/etc/goose-auth/client-token"

[execution]
threads = 4
scratch_dir = "/scratch"
cache_disk = "4GiB"
```

- **Atomic `Goosefile` reload**: Sending `SIGHUP` to `goose serve` on Unix re-validates `-w` / `workspace` and swaps mounts and secrets atomically for new jobs while in-flight queries finish undisturbed.
- **Single active coordinator per flock**: Each flock runs one active coordinator (`replicas: 1`, `strategy: type: Recreate`); scale compute horizontally by adding stateless workers. Clients send `X-Goose-Coordinator-Id` (and `X-Goose-State-Id` when `--state-uri` is configured) automatically on `/api/v1/jobs/{id}*` follow-ups to verify coordinator ownership.

Continue to [Security & Deployment](./security-and-deployment.md) and [Operations Runbook](./operations-runbook.md) for authentication, Kubernetes manifests, and production monitoring.
