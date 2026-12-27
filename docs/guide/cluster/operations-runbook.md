---
title: Operations Runbook
description: Day-2 operations for GooseDB clusters — Docker Compose, Kubernetes rollouts, zero-downtime upgrades, SIGHUP reloads, Prometheus/Grafana monitoring, JSON execution logs, and failure triage.
---

# Operations Runbook

Use the same `goose` binary for coordinators and workers. Both support a read-only root filesystem and size CPU and memory from Linux cgroups. The coordinator includes an offline Web Console and needs no external job database.

## 1. Run a local cluster with Docker Compose

From the repository root, start a coordinator with the Web Console and two warm workers. The default host binding is loopback.

```sh
docker compose -f deploy/compose.yaml up -d --wait
# Or build from local source checkout:
# docker compose -f deploy/compose.yaml -f deploy/compose.local.yaml up --build -d --wait
```

Open the Web Console at `http://127.0.0.1:8080` with the development token `goose-dev-token`. Set `GOOSE_CLIENT_TOKEN` and `GOOSE_CLUSTER_TOKEN` before startup to override the defaults. Only the coordinator receives the client token. Both roles read the cluster token from a private in-memory file.

### Check that a query used workers

Wait for two healthy workers on the **Cluster** page. Run the following command from the repository root with Python 3.10+. It uses the remote client from the checkout and generates integers on the server. No native client build or data files are needed.

```sh
PYTHONPATH="$PWD/python/src" python3 - <<'PY'
import os
import pygoose

token = os.environ.get("GOOSE_CLIENT_TOKEN", "goose-dev-token")
with pygoose.connect("http://127.0.0.1:8080", token=token) as db:
    job = db.submit("SELECT SUM(x) FROM range(0, 34000000) t(x)")
    job.wait(timeout=60)
    print(job.routing_mode, job.routing_reason, job.needed_workers)
    print(job.result().fetchone())
PY
```

Expect the sum `(577999983000000,)`. A first line of `DistributedCluster warm_lease 2` means the query used both workers. If you see `LocalScaleUp`, check the [routing reason](./coordinator-and-workers.md) for a threshold or local cost decision.

### Resize or stop the cluster

To adjust the static worker count, scale the worker service:

```sh
docker compose -f deploy/compose.yaml up -d --scale worker=4
```

Run `docker compose -f deploy/compose.yaml down` when finished. This keeps the coordinator scratch volume. If startup fails with `Permission denied` on a root-owned volume from an earlier run, set `COMPOSE_PROJECT_NAME` to a fresh project name before starting to get a new volume.

### Back up or relocate a local Iceberg warehouse

Local Iceberg catalogs store canonical table paths in `_catalog/`. Back up the entire warehouse and restore it at the same absolute path seen by GooseDB on the host or inside the container. If the path must change, export the tables to the new location and register them there. Moving `_catalog/` alone leaves the old paths in place.

## 2. Production Kubernetes Rollout

Both Deployments pull the versioned release image `ghcr.io/geeselabs/goosedb:<tag>` (replace `<tag>` with a pinned release tag matching coordinator and workers). The worker Deployment runs a fixed static pool (`replicas: 2` by default).

Create the client and cluster credentials, then apply the manifests.

```sh
kubectl create secret generic goose-auth \
  --from-file=token=/secure/path/to/client-token \
  --from-file=cluster-token=/secure/path/to/cluster-token

export GOOSE_VERSION=v1.0.0-rc1
envsubst '${GOOSE_VERSION}' < deploy/k8s/coordinator.yaml | kubectl apply -f -
envsubst '${GOOSE_VERSION}' < deploy/k8s/worker.yaml | kubectl apply -f -
kubectl apply -f deploy/k8s/networkpolicy.yaml

kubectl rollout status deployment/goose-coordinator
kubectl rollout status deployment/goose-worker
```

Resize the static worker pool at any time with `kubectl scale deployment/goose-worker --replicas=<N>`.

The included manifests enforce:
- **Pod Security Standards (`restricted`)**: `runAsNonRoot: true`, UID/GID `10001`, `seccompProfile: RuntimeDefault`, `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: [ALL]`, `defaultMode: 0400` on auth secrets.
- **Single-coordinator rollout strategy & graceful drains**: Each flock runs a single active coordinator (`replicas: 1`, enforced by the Helm chart) with `strategy: type: Recreate` so the old coordinator finishes draining before the replacement pod claims worker registrations or the `--state-uri` state lease. Scale compute horizontally through stateless `goose-worker` replicas. Workers use `preStop: sleep 5` before `SIGTERM` and `terminationGracePeriodSeconds: 40` (matching GooseDB's default `--drain-timeout 25s`), and automatically call `/api/v1/internal/worker/{id}/drain` on `SIGTERM` before exiting.
- **Automatic cgroup sizing (80% RAM envelope)**: Workers omit `--threads` and `--memory-limit` so thread count, operator memory envelope (**80%** of container/host RAM shared across stages), and shuffle inbox cap (**15%** of container/host RAM) adjust automatically when you resize pod requests/limits.
- **Network isolation (`networkpolicy.yaml`)**: Worker RPC port `9001` accepts traffic exclusively from `app: goose-coordinator` and peer `app: goose-worker` pods, while coordinator port `8080` serves client API, Console, probes, and worker registration/heartbeats.

### Retain job state across restarts

With `--job-store-tier object-store`, give each active coordinator its own `--state-uri`. Stop the old coordinator before its replacement uses the same prefix. The coordinator persists every job before execution, even without an idempotency key. After a restart, `GET /api/v1/jobs` reports `listing_scope: "hot_cache"`. Use `GET /api/v1/jobs/{id}` to look up retained jobs missing from that list.

On first lookup, the replacement marks an unfinished job as `FAILED` with `error_code: "transport"` and `recovered_interrupted: true`. A retry with the same key and payload returns the original job for in-flight work, successes and recovered interruptions. A key whose job record is missing also returns a recovered failure. Check the target table snapshots and any other write destinations before using a fresh key to rerun interrupted work. The record alone cannot establish whether a write committed.

After a failure or cancellation recorded by the live coordinator, retrying the same key and payload creates a new job ID. Check for partial changes before retrying a script.

Configure S3 or R2 bucket lifecycle rules to expire objects under these three prefixes. For a seven-day retention window, set each rule to expire objects after seven days.

- `<state-uri>/jobs/` holds job records.
- `<state-uri>/idempotency/` maps retry keys to jobs.
- `<state-uri>/results/` holds materialized results.

Use the key prefix relative to the bucket in each rule. Choose a retention period longer than the longest job plus the time clients need to retry or fetch results. Objects have different creation times. Once a binding expires, a retry on a fresh coordinator can execute the SQL again.

#### Test a restart with local S3

Use HTTP and unauthenticated access only on loopback. Start a local S3 endpoint,
prepare `Goosefile.toml`, and set the local service's `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY` in both terminals. Run the exports below in both.
Run the AWS CLI bucket creation command once, skipping it if the bucket exists.
Start with an empty `state/` prefix.

```bash
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1
export AWS_ENDPOINT_URL=http://127.0.0.1:9000
export AWS_ENDPOINT_URL_S3="$AWS_ENDPOINT_URL" AWS_ALLOW_HTTP=true
aws --endpoint-url "$AWS_ENDPOINT_URL" s3 mb s3://warehouse
```

Configure the coordinator's state store separately from the shell client. Add this scoped credential to `Goosefile.toml` in both terminals. Replace the endpoint and region for your service.

```toml
[auth.state]
type = "s3"
internal = true
scope = "s3://warehouse/state"
endpoint = "http://127.0.0.1:9000"
region = "us-east-1"
url_style = "path"
access_key_id.env = "AWS_ACCESS_KEY_ID"
secret_access_key.env = "AWS_SECRET_ACCESS_KEY"
```

Start the coordinator in terminal one.

```bash
goose serve -w Goosefile.toml --http 127.0.0.1:8080 --insecure-no-auth --no-config \
  --job-store-tier object-store --state-uri s3://warehouse/state
```

In terminal two, read the lease epoch with Python 3. Expect 1. Submit a job,
wait for `SUCCEEDED`, and keep this terminal open.

```bash
read_epoch() {
  aws --endpoint-url "$AWS_ENDPOINT_URL" s3 cp s3://warehouse/state/lease.json - |
    python3 -c 'import json,sys; print(json.load(sys.stdin)["epoch"])'
}
read_epoch
url=http://127.0.0.1:8080
job_id=$(goose sql --no-config --connect "$url" --detach -c 'SELECT 155 AS total')
goose job --no-config --connect "$url" wait "$job_id"
```

Press Ctrl+C in terminal one. Wait for the process to exit and rerun the same
serve command. In terminal two, verify epoch 2 and retrieve `{"total":155}`
by the original job ID without resubmitting the SQL.

```bash
read_epoch
goose job --no-config --connect "$url" result "$job_id" --format jsonl
```

## 3. Upgrades & Worker Protocol Compatibility

The worker protocol is **v1**. Handshake and registration check `protocol_version` and `engine_version` (rejecting mismatches with `409 Conflict`) and log a warning when `git_sha` differs across compatible builds.

- **Within the same protocol & engine version**: Recreate `goose-coordinator` (`replicas: 1`, `strategy: type: Recreate`) so the old coordinator drains cleanly before its replacement takes over worker registrations or the `--state-uri` lease, then drain and roll `goose-worker` pods.
- **Across an engine or protocol version change**: Drain and roll coordinator and workers together to the matching `ghcr.io/geeselabs/goosedb:<tag>` image; verify all workers report `Healthy` and matching versions via `goose worker list` or `goose_healthy_workers`.

## 4. Hot-Reloading `Goosefile` Without Restart

Update `ConfigMap/goose-workspace` (or `/etc/goose/Goosefile` on bare metal) and send `SIGHUP` to `goose serve`:

```sh
kill -HUP "$(pidof goose)"
```

GooseDB re-parses and validates the `Goosefile` atomically before swapping it into active sessions. In-flight queries finish against their original snapshot; invalid syntax or unreachable mounts leave the previous configuration intact and log an error.

For HTTP jobs, set `timeout` and `max_scan` under `[limits]` in `Goosefile.toml` and reload with `SIGHUP` or `POST /api/v1/cluster/reload` to update defaults for new requests. Configure execution memory caps under `[execution]` in `goose.toml` and upstream materialized input caps (`--max-input-rows` / `--max-input-bytes`) at startup. Explicit server flags take precedence, and principal quotas and per-request limits can further tighten ceilings.

## 5. Graceful Worker Drain, Undrain & Maintenance

Inspect, drain, wait for in-flight fragments to finish, or restore a worker using the `goose worker` CLI subcommands (or Web Console **Cluster → Drain** / `PATCH /api/v1/workers/{id}` with `cluster:admin` scope):

```sh
goose worker list --connect http://goose-coordinator:8080 --token "$GOOSE_ADMIN_TOKEN"
goose worker drain goose-worker-abcde --connect http://goose-coordinator:8080 --token "$GOOSE_ADMIN_TOKEN" --wait --timeout 60s
goose worker undrain goose-worker-abcde --connect http://goose-coordinator:8080 --token "$GOOSE_ADMIN_TOKEN"
```

Alternatively, call the HTTP endpoint directly (include the decimal-string `generation` from `GET /api/v1/cluster` to guard against draining a replacement worker):

```sh
curl -X PATCH http://goose-coordinator:8080/api/v1/workers/goose-worker-abcde \
  -H "Authorization: Bearer $GOOSE_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"state":"draining"}'
```

Drain stops new assignments; `undrain` (or `{"state":"healthy"}`) idempotently restores a draining worker to `Healthy`. Wait for active tasks to finish before stopping the process. On `SIGTERM`, workers self-drain against the coordinator and wait up to `--drain-timeout` for active fragments to complete.

For coordinator `--idle-exit`, monitor with GET requests to the following paths. They leave the idle timer unchanged.

- Probes and metrics use `/healthz`, `/readyz` and `/metrics`.
- Worker bootstrap uses `/api/v1/internal/worker/bootstrap`.
- The API manifest and static console use `/api/v1`, `/`, `/index.html` and `/favicon.ico`.

Polling cluster details, workers, tables or jobs resets the timer. Worker heartbeat requests also count as activity.

## 6. Credential Rotation Without Downtime

- **Client JWT / OIDC (`GOOSE_OIDC_*` / `GOOSE_HMAC_*`)**: Rotate keys at your IdP (JWKS refreshes automatically) or add the next scoped `[[auth.tokens]]` entry in `server.toml`, reload via `POST /api/v1/cluster/reload` or `SIGHUP`, then retire the old token.
- **Internal `--cluster-token-file` (zero-downtime overlapping keys)**: Follow the 3-step overlapping-key procedure in [Rotate cluster keys and reload configuration](./security-and-deployment.md#rotate-cluster-keys-and-reload-configuration) (append new key → reload coordinators & roll workers → promote new key first → remove old key).

## 7. Observability (Prometheus & Grafana)

`goose serve` exposes Prometheus text metrics on `GET /metrics`, accepting either the dedicated least-privilege `metrics:read` scope or `cluster:admin` (configure Prometheus with a scoped bearer token secret rather than unauthenticated pod scrape annotations).

- **Kubernetes ServiceMonitor**: Apply [`deploy/k8s/servicemonitor.yaml`](https://github.com/GeeseLabs/GooseDB/blob/main/deploy/k8s/servicemonitor.yaml) with a `metrics:read` bearer token secret for authenticated scraping.
- **Alerting rules**: Apply [`deploy/observability/prometheus-alerts.yaml`](https://github.com/GeeseLabs/GooseDB/blob/main/deploy/observability/prometheus-alerts.yaml) for coordinator liveness, stuck drains, queue backlogs, I/O contention, and L2 disk cache overloads.
- **Grafana dashboard**: Import [`deploy/observability/grafana-dashboard.json`](https://github.com/GeeseLabs/GooseDB/blob/main/deploy/observability/grafana-dashboard.json) to monitor worker health, active/queued concurrency, L1/L2 object cache hit rates, query & disk spill rates, I/O queue pressure, and per-tenant WFQ utilization.

## 8. Following a Distributed Job in JSON Execution Logs

`goose serve` and `goose worker` write one JSON object per execution event to `stderr` through `logforth`. The startup banner also appears on `stderr`. To save only execution events from a captured log, run:

```sh
jq -Rc 'fromjson? | select(.event != null)' coordinator.stderr > coordinator.jsonl
```

At startup, check the service version, thread count, memory limit, file descriptor limits, and available bytes on the configured scratch filesystem. Worker startup includes the shared worker pool, shuffle pool, and default per-stage limit in bytes. A coordinator reports its requested remote stage limit. A `null` budget indicates an unbounded or inapplicable limit, and a job can request a smaller stage limit. For a job, follow these records in order:

1. Find its `scheduling_decision` by `job_id`. The candidates list identifies the selected workers. Pool admission also records requested and granted widths, leased slots, and workers excluded from consideration.
2. If a worker is missing, match its registration generation to `worker_offline` or `worker_probe_failed`. A missed heartbeat and a failed transport probe have distinct reasons. A worker reports unsuccessful heartbeats and whether it will re-register. Match a worker's `registration_failed` to the coordinator warning using the worker ID and HTTP status to find the probe error code and `errno`. Healthy heartbeats do not produce a record per interval.
3. Follow `execution_started.execution_id` from the coordinator to the worker. Each `fragment_dispatch` identifies the stage, logical fragment, destination RPC address, and replay flag. The worker records the start and terminal outcome. Fields unavailable at an event are JSON `null`. Worker-local events use `execution_id` to join back to the coordinator's public `job_id`.
4. On success, inspect rows out, operator output bytes, scanned bytes, elapsed microseconds, spilled bytes, and peak memory. On Linux the FD peak is a process-wide sample taken at fragment boundaries and approximately every `100 ms` during execution. Concurrent fragments share the process count and a shorter spike can fall between samples. When the Linux `procfs` directory size is zero, the sampler counts entries in `/proc/self/fd` and excludes the descriptor it opened for the count. Unsupported measurements are `null`.
5. On failure, match the error code and available OS `errno` to a resource event. File categories distinguish retained exchange frames, receiver batches, operator spill, and data files. Transport probe errors identify sockets. Recovery records identify a fragment replay or a job retry.

The default filter is `warn,goose_execution=info`. Set `RUST_LOG=warn,goose_execution=off` on the coordinator and every worker for a logging-disabled comparison. Execution events omit SQL, credentials, request bodies, and row data.

## 9. Common Failure Modes & Quick Triage

| Symptom | Likely Cause | Action |
| --- | --- | --- |
| Startup fails: `non-loopback bind requires auth` | Bound `0.0.0.0` without client or cluster credentials | Mount `--token-file` + `--cluster-token-file` (or `--dev-token` for local trials). |
| Workers failing to join | Bad `cluster-token`, wrong worker `POD_IP` advertise address, or worker port `9001` blocked | Check `goose_healthy_workers`, worker logs, `POD_IP`, and `networkpolicy.yaml`. |
| `401 Unauthorized` / `403 AccessDenied` | Missing/expired Bearer token, insufficient scope (`cluster:admin` required for `/api/v1/cluster`, `/api/v1/workers/{id}`), or untrusted per-job local/private URL | Verify token scopes; declare shared mounts in the server `Goosefile` instead of per-request local paths. |
| `409` with `error.reason: "idempotency_mismatch"` | Reused `idempotency_key` with different SQL, params, workspace, or `stage_execution_mode` | Generate a fresh `idempotency_key` whenever request parameters change. |
| `429 Too Many Requests` | Tenant or principal concurrency quota reached | Inspect `goose_tenant_active_queries`, `goose_queued_jobs`, or raise `PrincipalQuota.max_concurrency`. |
| OOM or heavy disk spill | Memory limit exceeded on wide joins/aggregations | Verify disk-backed `/scratch` (`emptyDir`, not `Memory` tmpfs), check Console **Profile DAG** spill metrics, switch large multi-stage ETL to `stage_execution_mode = "batch"`, or raise worker memory limits. |
| `404` / `409` polling `/api/v1/jobs/{id}` after restart or across instances | Job state lived in an evicted/restarted coordinator or request hit a different flock | Run a single active coordinator per flock (`replicas: 1`, `strategy: type: Recreate`) and enable `--job-store-tier object-store --state-uri` for cross-restart lookups via `X-Goose-State-Id`. |
