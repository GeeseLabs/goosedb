# goose Deployment Guide

goose ships as a single binary (`goose`) whose root command runs local and remote SQL / inline REPL, paired with 8 subcommands: local Web Console (`ui`), HTTP coordinator (`serve`), elastic workers (`worker`), remote Flock operations (`flock`), remote jobs (`job`), local workspace validation (`workspace`), MCP stdio tools (`mcp`), and shell completions (`completions`).

## Local CLI

```sh
cargo build --locked --release -p goose-cli

# Query local Parquet, Iceberg, CSV/TSV, or JSONL directly
./target/release/goose -c "COPY (SELECT id FROM range(1000) AS t(id)) TO './nums.parquet' WITH (FORMAT PARQUET)"
./target/release/goose -c "SELECT COUNT(*) FROM read_parquet('./nums.parquet')"
./target/release/goose -c "CREATE TABLE nums_ice USING iceberg LOCATION './nums_ice' AS SELECT * FROM './nums.parquet'"

# Declare credentials ([auth.*]) and catalogs ([catalogs.*]) via a Goosefile (-w / --workspace)
./target/release/goose -w Goosefile -c "SHOW CATALOGS"
./target/release/goose --no-workspace -d ./data -c "SHOW TABLES"

# Direct SQL over object storage
./target/release/goose -c "SELECT COUNT(*) FROM 's3://bucket/events/**/*.parquet'"
./target/release/goose -c "DESCRIBE 's3://bucket/events/*.parquet'"
```

## Stateless Coordinator & Workers

`goose serve` exposes the HTTP API (`/api/v1/*`), embedded web console (`/`), health probes (`/healthz`, `/readyz`), and Prometheus `/metrics`.

Each flock runs a single active coordinator (`replicas: 1`, `strategy: type: Recreate`) and scales compute horizontally across stateless workers (`worker.yaml` replicas). Clients pass `X-Goose-Coordinator-Id` (or `X-Goose-State-Id` when `--state-uri` is configured) on async `/api/v1/jobs/{id}` polling, `/results` fetching, and cancellation so requests confirm coordinator ownership. Declare shared operator credentials (`[auth.*]`), lazy catalogs (`[catalogs.*]` for `.goose`, directory, Iceberg, Iceberg REST, or `sample`), and defaults with `-d` / `--catalog <URI>` or `-w` / `--workspace <FILE>` (`GOOSE_WORKSPACE` or `[server].workspace` in TOML). Send `SIGHUP` to reload the `Goosefile` atomically without dropping active queries.

By default goose performs no local filesystem writes (`readOnlyRootFilesystem: true` compatible) and keeps all coordinator job state strictly in memory. Pass `--scratch-dir <DIR>` (`GOOSE_SCRATCH_DIR`) to enable disposable `<DIR>/cache`, `<DIR>/spill`, and `<DIR>/results` (stale result spills are purged automatically on startup). Capacity flags accept `64MiB`, `1GiB`, `256KB`, or raw byte counts. Server configuration resolves strictly in `CLI > GOOSE_* > --config TOML > defaults` order and rejects unknown TOML keys.

Binding `--http` to a non-loopback address (`0.0.0.0`, `::`, or a LAN/WAN IP) fails closed unless client/cluster auth is configured, `--dev-token` is passed (generating an ephemeral 256-bit token printed once to `stderr`), or `--insecure-no-auth` (`GOOSE_INSECURE_NO_AUTH=true`) is explicitly set with a startup warning.

```sh
# Coordinator (isolated client and internal cluster credentials)
goose serve -w /etc/goose/Goosefile \
  --http 0.0.0.0:8080 \
  --token-file /etc/goose-auth/token \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --shuffle-mode auto \
  --scale-out-threshold 64MiB

# Quick non-loopback trial with an ephemeral 256-bit --dev-token (printed once to stderr)
goose serve --http 0.0.0.0:8080 --dev-token

# Stateless direct-TCP workers (default --direct-bind 0.0.0.0:0 with outbound IP auto-detect;
# set --direct-bind 0.0.0.0:9001 or --advertise <HOST:PORT> for fixed firewall/NetworkPolicy ports)
goose worker --join http://127.0.0.1:8080 --cluster-token-file /etc/goose-auth/cluster-token --id worker-1
goose worker --join http://127.0.0.1:8080 --direct-bind 0.0.0.0:9001 --cluster-token-file /etc/goose-auth/cluster-token --id worker-2

# Query remotely via CLI (stateless per-request workspace JSON + Arrow IPC /results)
goose --connect http://127.0.0.1:8080 --token-file /etc/goose-auth/token -c "SHOW CATALOGS" --format jsonl
```

## Docker & Kubernetes

For a 1-coordinator + 2-worker local cluster with the embedded Web Console (`http://127.0.0.1:8080`, default dev token `goose-dev-token`), run Docker Compose with the published GHCR image (pin `GOOSE_VERSION` to a release tag, or layer `deploy/compose.local.yaml` to build from your local checkout):

```sh
# Pull published GHCR images (use GOOSE_VERSION=v1.0.0-rc1 for a prerelease)
docker compose -f deploy/compose.yaml up -d

# Or build from local source
docker compose -f deploy/compose.yaml -f deploy/compose.local.yaml up --build
```

The Kubernetes manifests parameterize the container tag as `ghcr.io/geeselabs/goosedb:${GOOSE_VERSION}` (set `GOOSE_VERSION` to the exact release you are deploying, such as `v1.0.0-rc1`, on both `coordinator.yaml` and `worker.yaml`) and deploy a fixed static worker pool (`replicas: 2` in `deploy/k8s/worker.yaml`). Adjust `replicas` (or run `kubectl scale deployment/goose-worker --replicas=<N>`) to resize the static pool. Follow the [rollout commands](../../docs/guide/cluster/operations-runbook.md) when upgrading.

The worker checks the coordinator's `/readyz` endpoint from inside its Pod before registering. If the Service is still coming up, the startup command resolves its name again on each retry. It allows thirty retries one second apart, with a two-second timeout per request. Custom images need `/bin/sh` and `curl`, both included in the repository image.

The Kubernetes manifests mount `ConfigMap/goose-workspace` (`Goosefile`) at `/etc/goose/Goosefile` passed via `--workspace /etc/goose/Goosefile`, mount `Secret/goose-auth` (`0400`) with isolated `token` and `cluster-token` keys, enforce Pod Security Standards (`restricted`: non-root UID `10001`, `readOnlyRootFilesystem: true`, `capabilities.drop: [ALL]`, `RuntimeDefault` seccomp), use `strategy: type: Recreate` on `goose-coordinator` so `--state-uri` object-store leases are never preempted by a surging pod during rollouts, configure `preStop` drains (`terminationGracePeriodSeconds: 40`), let workers inherit container cgroup CPU/memory limits automatically, and isolate worker RPC port `9001` via `networkpolicy.yaml`:

```sh
# The image defaults to 127.0.0.1:8080 inside the container.
# To publish the port locally, bind all container interfaces with client auth.
export GOOSE_VERSION=v1.0.0-rc1
docker run --rm -p 127.0.0.1:8080:8080 "ghcr.io/geeselabs/goosedb:${GOOSE_VERSION}" serve --http 0.0.0.0:8080 --dev-token

# Kubernetes deployment with separated client and cluster credentials
kubectl create secret generic goose-auth \
  --from-file=token=/secure/path/to/client-token \
  --from-file=cluster-token=/secure/path/to/cluster-token
envsubst '${GOOSE_VERSION}' < deploy/k8s/coordinator.yaml | kubectl apply -f -
envsubst '${GOOSE_VERSION}' < deploy/k8s/worker.yaml | kubectl apply -f -
kubectl apply -f deploy/k8s/networkpolicy.yaml
kubectl port-forward svc/goose-coordinator 8080:8080
```

Prometheus scraping uses authenticated bearer tokens (least-privilege `metrics:read` scope; `cluster:admin` remains accepted) via `deploy/k8s/servicemonitor.yaml` rather than unauthenticated pod annotations. Alerting rules (`deploy/observability/prometheus-alerts.yaml`), an importable Grafana dashboard (`deploy/observability/grafana-dashboard.json`), and Day-2 procedures live in [Operations Runbook](../../docs/guide/cluster/operations-runbook.md).

- **Workspace ConfigMap**: Edit `ConfigMap/goose-workspace` (`Goosefile`) to declare shared `[auth.<name>]` credential entries (for example, `type = "aws_chain"`, `type = "s3"` with `.env` references, or `credential_file`) and `[catalogs.<name>]` catalog entries (for example, Iceberg, Iceberg REST, or S3/GCS directories), then send `SIGHUP` or roll the coordinator Deployment to apply changes:

  ```toml
  [auth.warehouse_s3]
  type = "aws_chain"
  region = "us-east-1"
  scope = "s3://example-bucket/"

  [catalogs.warehouse]
  type = "iceberg"
  uri = "s3://example-bucket/warehouse"
  auth = "warehouse_s3"
  ```

- **Single-Coordinator Rollout Strategy**: `coordinator.yaml` runs a single active coordinator per flock (`replicas: 1`) with `strategy.type: Recreate` so the old coordinator drains and exits before the replacement pod starts and acquires the `--state-uri` lease or worker registrations (a surging `RollingUpdate` would preempt the lease and split worker registrations). Scale compute horizontally by adjusting `worker.yaml` replicas rather than coordinator replicas.
- **Authenticated Prometheus Metrics**: `GET /metrics` requires a bearer token with `metrics:read` scope (`cluster:admin` remains accepted for compatibility), so `coordinator.yaml` omits `prometheus.io/*` pod annotations. Apply `deploy/k8s/servicemonitor.yaml` (or use the plain Prometheus `scrape_configs` snippet inside that file): either reuse the static token in `Secret/goose-auth` when running with `--token-file`, or replace `--token-file` with `--config /etc/goose/server.toml` defining scoped `[[auth.tokens]]` (`scopes = ["metrics:read"]`) and store the scraper token in `Secret/goose-metrics-auth`.
- **Separated Auth Secrets**: `coordinator.yaml` projects both `token` and `cluster-token` from `Secret/goose-auth` into `/etc/goose-auth` (`--token-file /etc/goose-auth/token` and `--cluster-token-file /etc/goose-auth/cluster-token`). `worker.yaml` projects **only** `cluster-token` (`--cluster-token-file /etc/goose-auth/cluster-token`) so worker pods never receive client credentials. To switch client auth from a single static token to scoped `[[auth.tokens]]`, `HS256` HMAC JWT, or `RS256`/`ES256` OIDC+JWKS, pass `--config /etc/goose/server.toml` or set `GOOSE_OIDC_*` / `GOOSE_HMAC_*` environment variables on `coordinator.yaml` while keeping `--cluster-token-file` unchanged.
- **Resource budgets**: Each pod mounts a disk-backed 8 GiB ephemeral `/scratch` volume (prefer disk-backed `emptyDir` over `Memory`-medium `tmpfs` so operator spills do not consume container RAM). On a 4 GiB memory limit, goose shares an **80%** (`~3,276 MiB`) container operator memory pool across 4 query slots by default (`~819 MiB` per slot, or a custom cap when `--memory-limit` is set explicitly) alongside cgroup-derived worker shuffle inbox sizing (`15%` of container memory, `~614 MiB`).
- **Static Worker Pool**: Scale `Deployment/goose-worker` directly with `kubectl scale` or by editing `spec.replicas` in `deploy/k8s/worker.yaml`. The coordinator dispatches across all currently healthy registered workers without provisioning waits.

## Authentication, TLS & Session Confinement

goose validates client credentials statelessly per request into a verified `Principal` (`subject`, `tenant`, `roles`, `scopes`, `quota`) using one configured mode: single-client `--token`/`--token-file`, scoped `[[auth.tokens]]` (literal `token` or 64-hex `sha256` digest, `tenant` defaulting to `"default"` when omitted, `scopes` validated against `query:read`/`query:maintain`/`query:write`/`workspace:override`/`metrics:read`/`cluster:admin`, role-derived when `scopes` is omitted and `roles` is non-empty), `HS256` HMAC JWT (`[auth].hmac_*` / `GOOSE_HMAC_*`), `RS256`/`ES256` OIDC+JWKS (`[auth].oidc_*` / `GOOSE_OIDC_*`, `tenant_claim` / `GOOSE_TENANT_CLAIM`), or ephemeral `--dev-token`:

- **Plane separation**: Internal worker HTTP (`/api/v1/internal/worker/*`) and direct worker TCP RPCs accept only `--cluster-token-file`; client OIDC/HMAC/scoped-static/`--dev-token` credentials are rejected on worker RPCs, and cluster tokens are rejected on external routes.
- **Compute-layer AuthZ & Quotas**: `JobRecord` binds `owner_subject` and `tenant_id`, `idempotency_key` namespaces by `(tenant_id, owner_subject, idempotency_key)`, `X-Goose-Tenant` overrides require `cluster:admin` (`403` otherwise), `PATCH /api/v1/workers/{id}` with `{"state":"draining"}` lets `cluster:admin` clients and the Web Console drain workers without touching cluster secrets, and `PrincipalQuota` clamps per-job `max_memory`, `max_timeout`, `max_scan`, and `max_concurrency` (`429 Too Many Requests`).
- **Health & Console**: `/healthz`, `/readyz`, and `GET /` (Web Console shell) stay unauthenticated; on `401`, the Web Console opens a tab-scoped `sessionStorage` Bearer token unlock modal that verifies the credential before saving.

Keep `svc/goose-coordinator` private. Terminate HTTPS at an Ingress or gateway in front of port `8080`, and restrict worker RPC port `9001` to the coordinator and peer workers. Workers also connect directly to the coordinator Pod IP on TCP ports `1024–65535` for HTTP registration, scan credits and work leases.

For a shared local warehouse, enable the volume, mount and `--grant rw:/warehouse` together in `worker.yaml`. Use `--grant r:/warehouse` with a read-only mount for read-only workers.

For local warehouses or Parquet/Iceberg directories, mount a persistent volume at an explicit path (such as `/warehouse`) on the coordinator and any workers that scan it, and declare it via `-d /warehouse` or `-w /etc/goose/Goosefile` (set `read_only = true` under `[catalogs.<name>]` and a read-only volume mount for read-only workloads). `goose serve` validates per-job `workspace` JSON under `WorkspacePosture::RemoteUntrusted`, confines runtime HTTP sessions to startup local roots (`--allow-local-paths` opens local paths only while preserving remote session SSRF and credential confinement), rejects `.env` / `credential_file` / `type = "aws_chain"` host credential sources (`400` `InvalidSql`), rejects `token_file`/`credential_path`, local catalog paths, operator-secret binding, and loopback/private/CGNAT/ULA/link-local/metadata URLs (`403` `AccessDenied`), and rejects cross-request `TEMP TABLE` DDL (`400` `InvalidSql`); avoid `--allow-local-paths` in production.
