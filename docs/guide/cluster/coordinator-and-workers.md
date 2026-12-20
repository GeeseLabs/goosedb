---
title: Coordinator & Workers
description: Start a coordinator, keep a fixed worker pool or verify a cold start, and inspect how each job used workers.
---

# Coordinator & Workers

The client chooses a coordinator. That coordinator plans the query and decides whether to run it itself or lease workers. Try [the same SQL locally and remotely](../local-to-cluster.md) to check the first decision, then use this page to inspect the second.

Coordinators plan against mounted catalogs and dispatch stage fragments with scoped storage grants over TCP. Workers keep no persistent catalog. The coordinator tracks jobs in memory, so follow-up requests must return to the original instance.

## Starting a Coordinator & Workers

Use two terminals for a fixed local pool. Run one command in each, then press Ctrl+C in the worker terminal first when finished.

```sh
goose serve --http 127.0.0.1:8080 --min-workers 1
```

```sh
goose worker --join http://127.0.0.1:8080
```

`--min-workers` sets the warm capacity to keep. With the default `manual` provisioner, you or an external controller manage processes. For a fixed pool, start that many workers and leave worker idle exit disabled.

For two warm workers, use [Docker Compose](./operations-runbook.md) from the repository root. For a shared deployment, configure [authentication and shared storage](./security-and-deployment.md). The next example assumes the workspace and token files already exist. Run the commands in separate terminals with a controller that can replace idle workers.

```sh
goose serve -w /etc/goose/Goosefile --http 127.0.0.1:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --token-file /etc/goose-auth/client-token

goose worker --join http://127.0.0.1:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --threads 4 --scratch-dir /var/tmp/goose-worker --idle-exit-secs 120
```

- **Shared write targets**: `goose serve` rejects relative local sink paths (`COPY ... TO './out.parquet'`). Write distributed outputs to object-store URIs, mounted catalogs, or absolute shared paths.
- **Stage memory ceilings**: Concurrent stages share a worker pool sized to half the visible memory by default. A larger worker `--memory-limit` raises that pool up to the visible capacity. For example, a dedicated 128 GiB worker can use a 104 GiB budget. Workers sharing a process in a cgroup share the largest active budget. Leave room for the runtime, allocator and buffers outside the pool. A job's `limits.memory_limit` caps each participating worker stage (clamped to caller quota and worker capacity), and completed job profiles report effective limits under `stage_memory`.

## Worker Registration & Network Topology

Workers receive scoped storage grants for their work and support two control-plane transports:

- **Direct TCP (`--transport direct`, default)**: Worker registers over HTTP and binds a direct TCP listener for coordinator RPCs and peer-to-peer shuffles. `--direct-bind <HOST:PORT>` defaults to `0.0.0.0:0` when cluster auth is configured (or `127.0.0.1:0` on unauthenticated loopback). On Kubernetes or firewalled networks, bind a fixed port (`--direct-bind 0.0.0.0:9001`) and set `POD_IP` or `--advertise <HOST:PORT>` if route auto-detection does not match the routable address.
- **Outbound WebSocket Tunnel (`--transport tunnel` / `GOOSE_WORKER_TRANSPORT=tunnel`)**: Worker binds **no inbound TCP port** and opens an authenticated outbound WebSocket to `GET /api/v1/internal/worker/channel` over the coordinator's HTTP/HTTPS endpoint. Stage RPCs, streaming results, heartbeats, drain signals, and scan-credit debits multiplex over this channel; disconnect marks the worker offline immediately. Ideal for NAT, L7 proxies, and serverless containers.
- **Internal cluster auth**: `--cluster-token-file <PATH>` (`GOOSE_CLUSTER_TOKEN_FILE`, `[auth].cluster_token_file`) authenticates worker bootstrap, registration, WebSocket channels, heartbeats (`3 s` interval, `30 s` eviction), and direct TCP streams separately from client Bearer tokens.

## Adaptive Routing & Shuffle Modes

The default `--scale-out-threshold` determines when to consider distributed execution. Even with warm workers, the coordinator can choose to run a plan itself based on CPU capacity, exchange cost and plan shape. Setting `--max-local-scan` requires workers above that estimate.

| Job field `progress.routing_reason` | What happened |
| --- | --- |
| `below_threshold` | The scan estimate fell below the normal scale-out threshold, 64 MiB by default. |
| `cold_prewarm` | The pool was cold and the scan was below the cold threshold. The coordinator ran the query and requested capacity for later work. |
| `local_cost` | Workers were available but the cost model favored execution on the coordinator. |
| `warm_lease` / `pool_lease` | The job obtained workers directly from warm capacity or through pool admission. |

The default cold threshold is the larger of 1 GiB and the scale-out threshold. Initial demand targets 256 MiB per worker, capped by pool size. A distributed read that runs out of memory can retry once with twice the workers up to that cap.

| `--shuffle-mode` (`GOOSE_SHUFFLE_MODE`) | Behavior |
| --- | --- |
| `auto` (default) | Uses `direct-tcp` when all participating workers expose direct TCP; automatically switches multi-worker queries to `object-store` when any participating worker is tunnel-only (single-worker queries stay in worker memory). |
| `direct-tcp` | Streams partitions peer-to-peer over direct TCP (spilling to each node's local `--scratch-dir/spill` when memory fills). Fails if participating multi-worker nodes are tunnel-only. |
| `object-store` | Exchanges shuffle partitions through remote `--shuffle-uri` (`<shuffle_uri>/job_<id>/...`, defaulting to `<warehouse>/_goose_shuffle` for remote warehouses) with automatic cleanup. |

Storage roles stay strictly separated: `--scratch-dir` is **node-local** ephemeral disk for operator spill, TCP shuffle spill, coordinator result spill, and L2 object cache (omit on diskless/read-only containers); `--shuffle-uri` (`GOOSE_SHUFFLE_URI`) must be a **remote object-store URI** (such as `s3://bucket/_goose_shuffle`) shared across workers.

To isolate operator storage from user SQL in shared or public Flocks, mark infrastructure secrets in the server `Goosefile` with `internal = true` (available only to coordinator-managed shuffle and explicit trusted server `mount ... { auth = secret.<name> }`, never to ad-hoc user queries or untrusted client workspaces), and start `goose serve --read-only` (`GOOSE_READ_ONLY=true`) when serving read-only sandboxes.

Multi-tenant workloads share CPU, remote object-store range permits, and worker slots proportionally by `tenant_id` and `weight` (`1..=10,000`, default `100`). See [Distributed Execution](../../architecture/distributed.md) for adaptive query execution (broadcast switching, partition coalescing, skew splitting) and three-layer fair-scheduling internals.

## Protect a small coordinator

Set `--max-local-scan 32MiB` on the coordinator to require a worker lease when a plan's estimated scan exceeds 32 MiB. This takes precedence over warm and cold thresholds. A plan with local-only inputs fails with `quota_exceeded` above the limit. A provisioning timeout returns a transport error. The default leaves local execution unrestricted by this estimate.

Use the job's `max_scan_bytes` for scan accounting and `--memory-limit` for memory. The placement check uses estimates and cannot bound actual reads or memory usage.

A retained inline result can join another table on workers. All aliases share a transfer budget based on the configured pool width, broadcast threshold and memory limits. Results spilled to Parquet and inline inputs that exceed this budget require coordinator execution.

### Try a cold pool on one machine

From the repository root, run the following commands with Python 3.10 or newer. The script uses a temporary authenticated loopback webhook to start two worker processes on demand.

```sh
cargo build --bin goose
python3 scripts/verify-provisioning.py
```

The test sets `--max-local-scan 4MiB` so the first aggregate must wait for workers. The script starts two processes in response to the webhook. Expect `pool_lease` on the first query and `warm_lease` on the second. The script stops workers after idle drain and checks that the coordinator can still answer a small query.

### Compare a job with its worker pool

With the unauthenticated loopback server above running, inspect a small job and the entire pool from a third terminal. On an authenticated deployment, the pool endpoint requires `cluster:admin`.

```sh
export GOOSE_CONNECT=http://127.0.0.1:8080
job_id=$(goose sql --detach "SELECT 42")
goose job wait "$job_id"
curl -fsS "$GOOSE_CONNECT/api/v1/cluster"
```

The job's `needed_workers` describes that query. The cluster response field `autoscaler.desired_workers` gives the target total. During prewarming, the first can be zero while the second is positive. The [job timings](../../reference/api/protocols-and-console.md) include `provisioning_ms` within `pool_wait_ms`.

The `manual` provisioner exposes demand on `GET /api/v1/cluster/autoscaler` and `webhook` pushes the same `ProvisioningPlan` payload (including `coordinator_id`, `desired_workers`, and per-worker `generation` / `releasable`) to an external service. Controllers should reconcile against `desired_workers` and terminate only workers marked `releasable: true`. Idle expiry marks excess workers for drain. Check the process manager or container runtime to confirm they exited.

To run a local controller or write an adapter, see [Connect a compute provider](./provisioning.md).

## Autoscaling & Pool Flags

Configure elastic worker scaling via CLI flags, environment variables, or `[pool]` in `server.toml`:

| Flag | Env Var | Default | Purpose |
| --- | --- | --- | --- |
| `--provisioner <KIND>` | `GOOSE_PROVISIONER` | `manual` | `manual` exposes `desired_workers` at `GET /api/v1/cluster/autoscaler` (for KEDA); `webhook` posts pool state changes to `--provisioner-webhook <URL>` |
| `--min-workers` / `--max-workers` | `GOOSE_MIN_WORKERS` / `GOOSE_MAX_WORKERS` | `0` / `16` | Minimum warm workers (`0` enables scale-to-zero) and upper pool bound |
| `--idle-ttl-secs <N>` | `GOOSE_IDLE_TTL_SECS` | `120` | Seconds before idle warm workers are marked for scale-down |
| `--max-local-scan <SIZE>` | `GOOSE_MAX_LOCAL_SCAN` | unset | Require workers above this estimated scan size |
| `--scale-out-threshold <SIZE>` | `GOOSE_SCALE_OUT_THRESHOLD` | `64MiB` | Scan estimate at which to consider warm workers |
| `--drain-timeout-secs <N>` | `GOOSE_DRAIN_TIMEOUT_SECS` | `25` | Graceful drain window on `SIGTERM` / `SIGINT` |
| `--idle-exit-secs <N>` | `GOOSE_IDLE_EXIT_SECS` | none | Optional self-exit timeout when a coordinator or worker is completely idle |

## Server TOML & `SIGHUP` Reload

Pass `--config /etc/goose/server.toml` (`GOOSE_SERVER_CONFIG`) for reproducible deployments (unknown keys fail startup):

```toml
[server]
http = "0.0.0.0:8080"
workspace = "/etc/goose/Goosefile"
scratch_dir = "/scratch"
shuffle_mode = "auto"
drain_timeout_secs = 25

[auth]
cluster_token_file = "/etc/goose-auth/cluster-token"
token_file = "/etc/goose-auth/client-token"

[execution]
threads = 4

[cache]
cache_disk = "4GiB"

[pool]
provisioner = "manual"
min_workers = 0
max_workers = 16
idle_ttl_secs = 120
```

- **Atomic `Goosefile` reload**: Sending `SIGHUP` to `goose serve` on Unix re-validates `-w` / `workspace` and swaps mounts and secrets atomically for new jobs while in-flight queries finish undisturbed.
- **Multi-coordinator sticky routing**: Because coordinators keep job state in memory without peer gossip, configure your load balancer for session affinity or route `/api/v1/jobs/{id}*` using the `X-Goose-Coordinator-Id` response header (handled automatically by `pygoose`, TypeScript, and Go SDKs).

Continue to [Security & Deployment](./security-and-deployment.md) and [Operations Runbook](./operations-runbook.md) for authentication, Kubernetes manifests, and production monitoring.
