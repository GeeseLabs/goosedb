---
title: "15. Security, Authentication & Multi-Tenant Isolation"
description: How GooseDB protects multi-tenant coordinators — aws-lc-rs token/JWT verification, scoped authorization and WFQ quotas, browser/CSWSH HTTP guards, and RemoteUntrusted SSRF confinement.
---

# 15. Security, Authentication & Multi-Tenant Isolation

An analytical coordinator accepts arbitrary SQL and user-supplied workspace overlays (`Goosefile`) over HTTP. Without hard boundaries, three classic attack paths open immediately: a browser tab on a malicious site hijacks a local developer's `goose ui` or worker WebSocket (CSWSH / DNS rebinding), a crafted `Goosefile` points an Iceberg REST URL at cloud instance metadata (`169.254.169.254`) to steal host IAM credentials (SSRF), or one noisy tenant saturates every worker thread and starves everyone else.

GooseDB layers defense-in-depth across **`goose_io::auth` / `policy.rs`** (authentication, quotas, SSRF confinement) and **`goose-control`** (HTTP transport guards and table authorization). Deployment guide: [Security & Deployment](../guide/cluster/security-and-deployment.md).

## Layer 1: Authentication (`goose_io::auth`)

All cryptographic primitives and constant-time comparisons use **`aws-lc-rs`** (`aws_lc_rs::constant_time`) with standard `base64` decoding. Coordinators verify three caller credential types:

- **Static Bearer tokens:** stored exclusively as SHA-256 hashes under `[[auth.tokens]]` (never plaintext on disk).
- **Symmetric JWTs (`HS256`).**
- **Asymmetric JWTs (`RS256`, `ES256`)** verified against a remote JWKS endpoint:
  - JWKS key sets cache for **300 seconds**.
  - When an unknown key ID arrives, refresh is rate-limited to **at most once every 5 seconds** (rejecting unknown keys in between) to prevent JWKS refresh-storm DoS.
  - The JWKS URL itself is validated against `HttpUrlPolicy` SSRF rules.

For local development, `--dev-token` provisions a single development token. Worker-to-coordinator traffic authenticates with a **separate** cluster credential from `--cluster-token-file` (supporting ordered multi-key rotation; see [Ch. 13: Coordinator](./coordinator.md)).

## Layer 2: Scopes, Table Authorization & Multi-Tenant Fairness

Every authenticated principal carries a subset of six explicit active scopes:

- `query:read` / `query:maintain` / `query:write` (`query:maintain` permits statement-level `OPTIMIZE` maintenance, including on `goose.managed_by` tables when paired with role `managed-writer:<owner>`)
- `workspace:override` (required for non-empty per-request client workspace overlays)
- `metrics:read` (least-privilege Prometheus `/metrics` scraping)
- `cluster:admin` (required for cluster management, hot reload, worker drain/undrain, cross-caller job access, `override` writes, and scheduling overrides)

Access control and resource fairness stay strictly orthogonal:

- **Data access** is governed by `CatalogPolicyAuthorizer` (`[auth]` / `[auth.catalogs.<name>]` roles: `allow_roles`, `maintain_roles`, `write_roles`) and delegated catalog grants (`auth.passthrough` / `auth.oidc_sts`). Job read/cancel access follows `owner_subject`.
- **Resource fairness** is governed by `PrincipalQuota` (returning `HTTP 429` on quota overflow) and the `tenant` scheduling label—enforced across coordinator admission, `MorselThreadPool` (`WfqClock`), and `HostIoScheduler` (`WeightedIoLimiter`). Having a `tenant` label never grants access to another tenant's catalogs or jobs.

## Layer 3: Browser, Loopback & WebSocket Guards (`goose-control`)

Because developers routinely run `goose ui` or local coordinators on `127.0.0.1`, HTTP request guards defend explicitly against browser-borne cross-site attacks:

1. **Loopback `Host` pinning:** on loopback listeners, the HTTP `Host` header must name a loopback address (blocking DNS rebinding).
2. **Strict `Origin` / CSWSH rejection:** browser requests undergo `Origin`/CORS verification, and **all `/api/v1/internal/worker/*` routes (including `GET /api/v1/internal/worker/channel`) reject any request carrying an `Origin` header**, shutting down cross-site WebSocket hijacking completely.
3. **`goose ui` isolation:** local workbench sessions (`goose ui`) disable all `/api/v1/internal/worker/*` routes and remote worker registration entirely.
4. **Defensive response headers & content-type checks:** every HTTP response sets `X-Content-Type-Options: nosniff` and `X-Frame-Options: DENY`; unexpected `Content-Type` headers are rejected with `HTTP 415`.
5. **Declarative server workspaces only:** Server `Goosefile.toml` files are never echoed or overwritten over HTTP; administrators deploy declarative workspace updates to disk or remote object storage and trigger atomic reloads via `POST /api/v1/cluster/reload`, `SIGHUP`, or `--watch` (which rejects auth downgrades before publishing).

## Layer 4: Confinement of `RemoteUntrusted` Workspaces

Every client-submitted workspace on a coordinator executes under **`TrustPosture::RemoteUntrusted`** ([Ch. 9: Storage](./storage.md#workspace)):

- Reading host environment variables (`env(...)`) or local host filesystem paths is unconditionally blocked.
- OpenDAL ambient credentials (including cloud IMDS) are disabled.
- Every outbound HTTP/S3/catalog URL passes through **`HttpUrlPolicy`** (`crates/goose-io/src/policy.rs`), blocking loopback, link-local, metadata, and disallowed internal IP ranges against SSRF.

## Code Entry Points & Next Steps

- `crates/goose-io/src/auth.rs`: `aws-lc-rs` token/JWT/JWKS verification and `PrincipalQuota`.
- `crates/goose-io/src/policy.rs` and `http_client.rs`: `HttpUrlPolicy` SSRF confinement.
- `crates/goose-io/src/credentials.rs`: `TrustPosture` enforcement.
- `crates/goose-control/src/http_server.rs`, `http_protocol.rs`, `worker_channel.rs`: `Host`/CORS/`Origin`/CSWSH guards and security headers.
- **Previous:** [← 14. Embedding & C11 ABI](./embedding.md) · **Next:** [16. Observability & Profile Pipeline →](./observability.md)
