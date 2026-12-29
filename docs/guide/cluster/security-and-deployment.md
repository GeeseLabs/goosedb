---
title: Security & Deployment
description: Fail-closed authentication, RBAC scopes, local path confinement, outbound SSRF guards, and hardened Kubernetes deployment for GooseDB clusters.
---

# Security & Deployment

GooseDB enforces fail-closed authentication, job ownership checks, path confinement, and outbound SSRF protections across multi-tenant clusters.

## Isolation & Confinement

- **Two-scope runtime**: Coordinator startup builds a host baseline from `<WAREHOUSE>` and `-w` / `--workspace <Goosefile>` (hot-reloaded atomically on Unix `SIGHUP`). Each `POST /api/v1/jobs` request clones that baseline into an ephemeral per-job session dropped on completion. No job or secret files persist on disk, secrets never appear in SQL or logs, and `TEMP` tables cannot leak across jobs.
- **Local path confinement**: Local catalog directories and table paths in the startup baseline define the allowed local roots. Out-of-root paths, dangling symlinks, write symlinks, and `..` globs fail with HTTP `403` unless `--allow-local-paths` is passed (which never relaxes SSRF or credential checks).
- **Ambient isolation**: Object stores disable host environment and cloud IMDS lookups by default. AWS metadata access requires an explicit trusted `Goosefile` source using IMDSv2 with redirects and proxies disabled. Remote job `workspace` JSON rejects `env(...)`, `file(...)`, `aws_chain(...)`, `token_file`, `credential_path`, local mounts, and operator secret names, allowing only literal secrets, `auth.passthrough`, and `auth.oidc_sts`.
- **Outbound HTTP / SSRF checks**: OIDC JWKS fetches require `https://` or loopback `http://` with no userinfo and zero redirects. They block link-local (`169.254.0.0/16`, `fe80::/10`), AWS IPv6 IMDS (`fd00:ec2::254`), Alibaba metadata (`100.100.100.200`), and `metadata.google.internal`. Remote job workspaces additionally block loopback (`localhost`, `*.localhost`, `127.0.0.0/8`, `::1`, `0.0.0.0`, `::`), RFC 1918 private ranges, CGNAT (`100.64.0.0/10`), benchmark (`198.18.0.0/15`), IPv6 ULA (`fc00::/7`), documentation/multicast/broadcast ranges, and IPv4-mapped IPv6 across URL parsing, DNS resolution, disabled proxies, and up to 10 redirects.

## Stateless Authentication (AuthN)

GooseDB stores no user database; every Bearer token resolves to `(subject, tenant, roles, scopes, quota)`.

### Internal Cluster Token (`--cluster-token-file`)

- `/api/v1/internal/worker/*` HTTP routes, direct worker TCP RPCs, and distributed `OPTIMIZE` use the cluster keys from `--cluster-token-file <PATH>`, `GOOSE_CLUSTER_TOKEN_FILE`, `[auth].cluster_token_file` or `[auth].cluster_token_files`.
- Client credentials are rejected on worker endpoints, and cluster credentials return `401` on `/api/v1/*` and `/metrics`. When client authentication is enabled without a cluster credential, the coordinator generates an unprinted internal secret.
- Token files (`<= 32 KiB`, trailing `\r`/`\n` trimmed, printable ASCII `0x21..=0x7E`) compare with constant-time SHA-256 without echoing secrets.

### Rotate cluster keys and reload configuration

Put one key per line in `--cluster-token-file`. Blank lines and lines beginning with `#` are ignored. Alternatively, list files in order under `[auth]` with `cluster_token_files = ["current.key", "next.key"]`. Relative paths resolve from the TOML file. The first key authenticates outbound connections. Listeners check every configured key on new connections.

1. Add the new key after the old key on every coordinator and worker. Reload each coordinator and restart workers in batches.
2. Once every listener accepts both keys, put the new key first. Reload coordinators and restart workers in batches again.
3. Once all senders use the new key and old jobs finish, remove the old key. Repeat the reload and worker restarts.

Send `POST /api/v1/cluster/reload` with an admin bearer token and an empty body or JSON `{}`. On Unix, sending `SIGHUP` to the coordinator runs the same operation. The coordinator validates the server Goosefile, client credentials (including scoped TOML tokens and `--token-file`) and cluster keys together. A failed reload keeps the previous configuration. Disabling client or cluster authentication requires a restart. Running jobs keep their workspace snapshot. Listener addresses, storage tiers and other startup settings require a restart.

### Bind Policy & Client AuthN Modes

Loopback `--http` (`127.0.0.1`, `::1`, `localhost`) runs unauthenticated with `Host`, `Origin`, and `415` defenses. Non-loopback `--http` fails startup unless configured with one exclusive mode:

1. **Client AuthN mode** via CLI/env or `--config` TOML (`[auth]`):
   - **Single static token**: `--token` or `--token-file` (`GOOSE_TOKEN`, `GOOSE_TOKEN_FILE`, `[auth].token*`) granting all eight operator scopes.
   - **Scoped tokens (`[[auth.tokens]]`)**: `subject`, optional `tenant` (defaults to `"default"` when omitted), `token` or 64-hex `sha256` (no empty or duplicate digests), optional `roles`, `scopes`, and optional `quota`. `scopes` accepts any subset of the eight scopes below. `scopes = []` grants zero permissions, while omitting `scopes` intersects `roles` or grants full scopes when `roles` is empty.
   - **HMAC (`HS256`) / OIDC + JWKS (`RS256`, `ES256`)**: Configure `[auth].hmac_secret*` (`>= 32` B) with `hmac_issuer`/`hmac_audience` (`GOOSE_HMAC_*`), or `oidc_jwks_uri`, `oidc_issuer`, and `oidc_audience` (`GOOSE_OIDC_*`). Rejects `alg: none`, `crit`, and `b64`, and caches JWKS keys (`300 s` TTL, `5 s` refresh cooldown, `256 KiB` / `128`-key cap). Validates `iss`, `aud`, `exp`/`nbf` (`60 s` skew), `sub`, `tenant_claim` (`GOOSE_TENANT_CLAIM`, default `"tenant"`, failing closed if missing), `roles`/`scope`/`scp`, and optional quota claims.
2. **`--dev-token`**: Prints one ephemeral 256-bit Bearer token to `stderr` only.
3. **`--insecure-no-auth`** (`GOOSE_INSECURE_NO_AUTH=true`): Allows unauthenticated non-loopback traffic with a `WARN` banner.

```toml
[auth]
cluster_token_file = "/etc/goose-auth/cluster-token"
[[auth.tokens]] # Option A: Scoped static tokens (exclusive with hmac_* and oidc_*)
sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
subject = "svc:analytics-reader"
tenant = "acme"
scopes = ["query:read"]
quota = { max_memory = "1GiB", max_timeout = "30s", max_scan = "5GiB", max_concurrency = 4 }
# Option B: oidc_jwks_uri = "https://idp.example.com/.well-known/jwks.json"
#           oidc_issuer = "https://idp.example.com/", oidc_audience = "goose-prod", tenant_claim = "org_id"
```

## Outbound Catalog & S3 Delegation

JWT-authenticated jobs can delegate verified identity to mounts (static, dev, cluster, and anonymous callers cannot). Configure `auth.passthrough` on Iceberg REST mounts (direct JWT forward or RFC 8693 `token_exchange_uri`, delivering table-scoped vended credentials to workers) or `auth.oidc_sts` on S3 mounts and AWS-signed Iceberg REST mounts. Exchanged credentials cache in memory bounded by caller token, mount config, and earliest expiration while enforcing SSRF checks ([Goosefile](../../reference/workspace-dsl.md)).

## Authorization, Quotas & Transport Guards

| Scope | Permitted Operations |
| --- | --- |
| `query:read` | Read SQL (`SELECT`, `WITH`, `VALUES`, `SHOW`, `DESCRIBE`, `SUMMARIZE`, `EXPLAIN`, `CALL sample_query`, `system.*` and `information_schema.*` metadata views, and `iceberg_*` inspection functions) and the caller's own jobs |
| `query:maintain` | Run statement-level `OPTIMIZE` compaction and table maintenance (including on `goose.managed_by` tables when paired with role `managed-writer:<owner>`) without granting general DML/DDL writes |
| `query:write` | Create and delete uploads, and run supported write SQL (`CREATE`, `CLONE`, `ALTER`, `DROP`, `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `COPY`, `REGISTER`, `OPTIMIZE`, `CALL` sample loaders) |
| `workspace:override` | Supply a non-empty workspace when submitting a job or `dry_run` query |
| `notebook:read` | Reserved notebook read scope accepted in static/JWT scope lists (no dedicated HTTP notebook route exposed in `1.0`) |
| `notebook:write` | Reserved notebook write scope accepted in static/JWT scope lists (no dedicated HTTP notebook route exposed in `1.0`) |
| `metrics:read` | Read Prometheus `GET /metrics` without requiring `cluster:admin` |
| `cluster:admin` | `/metrics`, `/api/v1/cluster`, `/api/v1/workers/{id}` (slots, drain, and undrain), `POST /api/v1/cluster/reload`, cross-caller job inspection and cancellation, `override` writes, and `X-Goose-Tenant*` headers |

A write that reads a source table also requires `query:read`. In `--read-only` mode, the server blocks SQL writes, upload creation and deletion, and non-empty workspace overrides. To validate SQL and permissions against the server baseline without executing queries, send `POST /api/v1/query` with `dry_run: true`.

Scopes are independent (`cluster:admin` does not grant `query:read` or `query:write`; missing scopes return `403`). Storage prefixes can also be confined at server startup with repeatable `--grant <r|m|rw>:<path-or-uri>` flags (`GOOSE_GRANTS` or `[server].grants`).

- **Job isolation & quotas**: Non-admin callers see only their own jobs (`404` on others), `idempotency_key` is isolated per caller and workspace, and `X-Goose-Tenant` requires `cluster:admin` when AuthN is active (`403`). Per-job `limits` (`memory_limit`, `timeout_ms`, and `max_scan_bytes`) clamp to `min(server, caller, request)`, while `max_concurrency` violations return `429` (`Retry-After: 1`).
- **HTTP, worker TCP & TLS**: Missing or duplicate security headers return `400`, untrusted `Origin` or loopback `Host` mismatches return `403`, and non-JSON `POST` bodies return `415`. Pre-auth worker TCP handshakes cap frames at `64 KiB` (`256` max concurrent connections). `--cors-allow-origin` requires exact origins (rejecting `*`), permits `Authorization`, `Content-Type`, `X-Goose-Tenant`, and `X-Goose-Timeout-Ms`, and exposes `X-Goose-Coordinator-Id`. Terminate HTTPS at a reverse proxy or Ingress.

## Server catalog access policies and job ownership

Catalog visibility and role rules live inline in server configuration (`server.toml` under `[auth]` and `[auth.catalogs.<name>]`) — never inside `Goosefile.toml`.

```toml
# server.toml
[auth]
default_deny = true            # default when [auth.catalogs] is configured

[auth.catalogs.finance]
allow_roles = ["analyst", "auditor"]
maintain_roles = ["compactor"]
write_roles = ["accountant", "manager"]

[auth.catalogs.marketing]
allow_roles = ["marketer", "analyst"]
write_roles = ["marketing-etl"]

[auth.catalogs.sample]
public = true
```

Changes to `[auth.catalogs.*]` reload atomically on `POST /api/v1/cluster/reload` or `SIGHUP`. Omitting `[auth.catalogs]` and `default_deny` leaves local development servers open by default. Configuring catalog rules or `default_deny = true` denies unlisted catalogs by default. The rules cover catalog and table listings, reads, maintenance, and writes.

- `public = true` grants authenticated callers visibility and reads.
- `allow_roles` grants visibility and reads to the listed roles.
- `maintain_roles` grants `OPTIMIZE` maintenance permissions (and visibility) without enabling arbitrary table writes.
- `write_roles` grants reads, maintenance, and writes to the listed roles. Omitting it inherits `allow_roles`. Setting `write_roles = []` grants no role permission to write.

Role names are case-sensitive. The `cluster:admin` scope bypasses role checks. Read-only mounts still block writes.

GooseDB checks the server alias and every matching storage prefix, including direct paths and workspace aliases. Embedders can replace the default policy with a `TableAuthorizer` via `ControlPlane::with_table_authorizer`. Delegated catalogs (`type = "passthrough"` on Iceberg REST) receive the verified caller identity for fine-grained downstream governance.

The `tenant` label groups fair scheduling and metrics. The label grants no data permissions. Mount policies and downstream catalogs control data access. Job ownership follows `owner_subject`, including when callers share a label.

## Container Image & Kubernetes (`deploy/k8s/` & `deploy/ecs/`)

Use the published versioned image `ghcr.io/geeselabs/goosedb:<tag>` (or build from source with `deploy/compose.local.yaml` / `Dockerfile`):

```sh
docker run --rm -p 8080:8080 ghcr.io/geeselabs/goosedb:v1.0.0-rc1 serve --http 0.0.0.0:8080 --dev-token
docker build --target cabi --output dist .   # export Linux libgoose_dataframe.{so,a} and goose.h
```

The `debian:bookworm-slim` image runs as UID `10001` exposing `8080` (coordinator HTTP) and `9001` (worker RPC). Shipped Kubernetes manifests (`deploy/k8s/`) and AWS ECS Fargate task definitions (`deploy/ecs/`) run `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `/healthz` and `/readyz` probes, `ConfigMap/goose-workspace` (`/etc/goose/Goosefile`), and separated secrets:

```sh
kubectl create secret generic goose-auth \
  --from-file=token=/secure/path/to/client-token \
  --from-file=cluster-token=/secure/path/to/cluster-token
export GOOSE_VERSION=v1.0.0-rc1
envsubst '${GOOSE_VERSION}' < deploy/k8s/coordinator.yaml | kubectl apply -f -
envsubst '${GOOSE_VERSION}' < deploy/k8s/worker.yaml | kubectl apply -f -
```

`coordinator.yaml` mounts both `token` and `cluster-token`; `worker.yaml` mounts only `cluster-token` and deploys a static worker pool (`replicas: 2`).

On `4Gi` pods, omitting `--memory-limit` gives concurrent worker stages a shared **80%** memory pool (`~3.2 GiB` / `3276 MiB`). Mount a disk-backed `emptyDir` (`8Gi`) on `--scratch-dir /scratch` rather than `Memory`-medium `tmpfs` so external spills stay outside the RAM envelope.

## Docker Compose & AWS ECS

For local or single-host multi-container testing, use the official Compose files in `deploy/`:

- `deploy/compose.yaml` — pulls the published container image (`ghcr.io/geeselabs/goosedb:<tag>`) and starts a coordinator plus two static workers.
- `deploy/compose.local.yaml` — builds the image locally from source when iterating on unpublished changes.

For AWS ECS (Fargate or EC2), see the starter task definitions, `Goosefile.toml`, and IAM permission guide in `deploy/ecs/`. Prefer attaching an ECS Task Role and configuring `[auth.<name>]` with `type = "aws_chain"` and `internal = true` in the server `Goosefile.toml` rather than injecting static AWS access keys.
