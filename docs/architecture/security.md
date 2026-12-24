# Security

A coordinator accepts SQL and workspaces from clients it does not fully trust. Security has three parts: knowing who the caller is (authentication), limiting what they can do and use (scopes, tenants, quotas), and stopping a submitted workspace from reaching the host or the internal network. Authentication code lives in `goose_io::auth`; HTTP guards live in `goose-control`. Deployment advice is in [Security and deployment](../guide/cluster/security-and-deployment.md).

## Authentication

Cryptography and constant-time comparison come from `aws-lc-rs` (`aws_lc_rs::constant_time`). Encoding comes from `base64`. `goose_io::auth` accepts:

- static tokens, stored as SHA-256 hashes in `[[auth.tokens]]`;
- JWTs signed with `HS256`;
- JWTs signed with `RS256` or `ES256`, verified against a JWKS key set.

JWKS key sets are cached for 300 s. When a key is not in the cache, a refresh is attempted at most once every 5 s; in between, the unknown key is rejected. The JWKS URL itself is checked against the SSRF policy.

For development, `--dev-token` enables a development token. Workers authenticate to the coordinator with a separate cluster token, read from `--cluster-token-file`.

## Scopes, tenants and quotas

A token can carry any subset of these scopes.

- `query:read`
- `query:write`
- `workspace:override`
- `notebook:read`
- `notebook:write`
- `cluster:admin`

The tenant label groups scheduling and metrics. Authenticated overrides require `cluster:admin`. Job access follows `owner_subject`. Mount roles and delegated catalogs govern data access.

Each principal has a quota (`PrincipalQuota`). A request over quota gets `429`.

Tenants share resources fairly through the coordinator's pool, using the same WFQ clock as the thread pool (`WfqClock`) and a weighted I/O limiter (`WeightedIoLimiter`). See [Execution engine](execution.md#scheduler).

## HTTP request guards

- On loopback, the `Host` header must name a loopback host.
- `Origin` and CORS are checked for browser requests; all `/api/v1/internal/worker/*` routes (including `GET /api/v1/internal/worker/channel`) reject any request carrying an `Origin` header to prevent cross-site browser and WebSocket hijacking.
- Local workbench sessions (`goose ui`) disable all `/api/v1/internal/worker/*` routes and remote worker registration.
- Every HTTP response includes `X-Content-Type-Options: nosniff` and `X-Frame-Options: DENY`.
- A request with an unexpected content type gets `415`.

## Untrusted workspaces

A workspace submitted to a coordinator runs as `RemoteUntrusted`. It cannot read host environment variables or files. Its outbound URLs are confined by the URL policy (`HttpUrlPolicy`), so it cannot reach internal addresses (SSRF).

## Code entry points

- `crates/goose-io/src/auth.rs`: authentication and quotas.
- `crates/goose-io/src/policy.rs`, `http_client.rs`: URL policy.
- `crates/goose-io/src/credentials.rs`: workspace posture.
- `crates/goose-control/src/http_server.rs`, `http_protocol.rs`: request guards.
