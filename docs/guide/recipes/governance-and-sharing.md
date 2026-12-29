---
title: Multi-Tenant Governance, Masking & Cross-Flock Sharing
description: Enforce least-privilege catalog RBAC, mask row and column PII with SECURITY INVOKER views, fence managed tables against ad-hoc writes, and isolate ETL and BI Flocks over S3.
---

# Multi-Tenant Governance, Masking & Cross-Flock Sharing

Shared analytical lakehouses must protect curated tables from accidental ad-hoc mutations, redact PII across tenant teams without exposing filter logic, and prevent heavy ETL shuffles from starving interactive BI dashboards. GooseDB solves all three requirements by composing `goose.managed_by` ownership fences, `SECURITY INVOKER` persisted views, `[profiles.<team>]` workspace overlays, 5-section `goose.toml` RBAC, and zero-copy Writer/Reader [Flocks](../../reference/glossary.md).

No external policy proxy or duplicate masked Parquet copy is required. Access rules evaluate inside the binder and storage boundary, while compute isolation follows physical Flock boundaries over one shared object-store warehouse.

## Architecture Topology

Managed pipelines write and compact base tables on a dedicated Writer Flock. Tenant analysts connect to a `--read-only` Reader Flock that exposes masked `SECURITY INVOKER` views under per-role catalog policies and scan quotas.

<ArchDiagram id="recipe-governance-sharing" />

| Guardrail Layer | Primitive | Enforcement Boundary |
| --- | --- | --- |
| **Table ownership fence** | `goose.managed_by` + `--write-origin managed:<owner>` | Rejects ad-hoc or cross-owner `INSERT`, `UPDATE`, `DELETE`, `DROP`, and `CREATE OR REPLACE` with HTTP `403`. |
| **Row & column masking** | Persisted `SECURITY INVOKER` `CREATE VIEW` | Hashes or omits PII columns, filters rows live, and hides raw view SQL in `system.views` and `SHOW VIEWS`. |
| **Team workspace bounds** | `[profiles.<team>]` (`read_only = true`, `[limits]`) | Caps per-query `timeout` and `max_scan` and scopes storage credentials by URI prefix. |
| **Principal & catalog RBAC** | `goose.toml` `[[auth.tokens]]` & `[auth.catalogs.*]` | Gates `query:read`, `query:maintain`, `query:write`, `managed-writer:<owner>`, and per-tenant WFQ quotas. |
| **Compute & cache isolation** | Writer Flock + `--read-only` Reader Flock | Separates `MemoryPool` RAM, `--scratch-dir` spill disks, and L1/L2 caches over zero-copy S3 snapshots. |

## 1. Fence Managed Tables Against Ad-Hoc Corruption

Tables built by automated pipelines should never be altered or dropped by interactive SQL sessions—even when an engineer holds general `query:write` permissions on a catalog. When a job runs with `--write-origin managed:gooseflow` (or HTTP `"write_origin": {"managed": "gooseflow"}`), GooseDB requires the caller principal to hold role `managed-writer:gooseflow` and automatically stamps `goose.managed_by = "gooseflow"` onto the created table or view.

```sh
# Create a fenced base table containing raw PII as the managed pipeline principal
goose -C writer-flock --token-file /run/secrets/gooseflow.token --write-origin managed:gooseflow "
CREATE TABLE IF NOT EXISTS curated.core.customers (
  customer_id BIGINT NOT NULL,
  tenant_region VARCHAR NOT NULL,
  email VARCHAR NOT NULL,
  tax_id VARCHAR NOT NULL,
  tier VARCHAR NOT NULL,
  lifetime_cents BIGINT NOT NULL
) USING iceberg
PARTITION BY (tenant_region)
WITH (FORMAT_VERSION = 3, COMPRESSION = 'zstd(3)')
"
```

Once stamped, `goose.managed_by` persists automatically across `CREATE OR REPLACE TABLE`, incremental `INSERT`, and `OPTIMIZE TABLE`:

- **Ad-hoc write rejection:** Any job submitted with the default `write_origin = "adhoc"` (or a different `managed:<other>` owner) that attempts `INSERT`, `UPDATE`, `DELETE`, `ALTER`, or `DROP` against `curated.core.customers` fails immediately with HTTP `403`.
- **Anti-squatting guard:** Ad-hoc callers cannot set `goose.managed_by` manually in `WITH (...)` or `ALTER TABLE ... SET PROPERTIES (...)`.
- **Audited emergency break-glass:** Only an authenticated `cluster:admin` principal passing `--write-origin override` can modify or drop a fenced table during incident recovery, and `JobRecord.write_origin` records `"override"` in job history.

Audit active ownership fences across every catalog through `system.table_properties`:

```sql
SELECT catalog_name, schema_name, table_name, key, value
FROM system.table_properties
WHERE key = 'goose.managed_by'
ORDER BY catalog_name, schema_name, table_name;
```

## 2. Mask PII With `SECURITY INVOKER` Persisted Views

Publish tenant-safe views in a dedicated `shared` catalog so analysts query clean relational projections without touching raw PII base tables. Persisted views in `cas` (`iceberg`) and `iceberg_rest` catalogs store Apache Iceberg View Spec v1 pointers and execute under `SECURITY INVOKER` semantics.

```sh
goose -C writer-flock --token-file /run/secrets/gooseflow.token --write-origin managed:gooseflow "
CREATE OR REPLACE VIEW shared.finance.eu_customers_masked AS
SELECT
  customer_id,
  tenant_region,
  CONCAT('***@', SPLIT_PART(email, '@', 2)) AS email_domain,
  SHA256(tax_id) AS tax_id_sha256,
  tier,
  ROUND(lifetime_cents / 100.0, 2) AS lifetime_usd
FROM curated.core.customers
WHERE tenant_region = 'eu-central'
"
```

Persisted views enforce two governance guarantees:

1. **Zero SQL-definition leakage:** View discovery exposes only metadata names, never raw view SQL text, hashing salts, or row-filter predicates (`SHOW VIEWS` returns `(view_name, schema_name)`, `system.views` returns `(catalog_name, schema_name, view_name)`, and `information_schema.views` returns `(table_catalog, table_schema, table_name, table_type)`).
2. **Live schema binding:** Views re-bind against upstream column types by Iceberg field ID on every query, and stamps placed via `--write-origin managed:gooseflow` protect the view pointer itself from ad-hoc replacement.

```sql
-- Analysts can discover available views without seeing underlying SQL predicates
SELECT catalog_name, schema_name, view_name
FROM system.views
WHERE catalog_name = 'shared'
ORDER BY schema_name, view_name;
```

## 3. Bound Team Sessions With `[profiles.<team>]` Overlays

Use `[profiles.<team>]` in [`Goosefile.toml`](../../reference/workspace-dsl.md) to package read-only catalog visibility, prefix-scoped credentials, and hard scan/timeout limits for each analytical team or environment.

```toml
# /etc/goose/Goosefile.toml
version = 1

[defaults]
catalog = "shared"
read_only = true

[limits]
timeout = "60s"
max_scan = "10GiB"

[auth.s3_writer]
type = "aws_chain"
region = "us-east-1"
scope = "s3://company-lake/"
internal = true

[auth.s3_reader]
type = "aws_chain"
region = "us-east-1"
scope = "s3://company-lake/"
internal = true

[catalogs.curated]
type = "cas"
uri = "s3://company-lake/curated"
auth = "s3_reader"
read_only = true

[catalogs.shared]
type = "cas"
uri = "s3://company-lake/shared"
auth = "s3_reader"
read_only = true

[profiles.etl]
defaults = { catalog = "curated", read_only = false }
limits = { timeout = "30m", max_scan = "500GiB" }

[profiles.etl.catalogs.curated]
type = "cas"
uri = "s3://company-lake/curated"
auth = "s3_writer"
read_only = false

[profiles.etl.catalogs.shared]
type = "cas"
uri = "s3://company-lake/shared"
auth = "s3_writer"
read_only = false

[profiles.finance]
defaults = { catalog = "shared.finance", read_only = true }
limits = { timeout = "45s", max_scan = "20GiB" }

[profiles.support]
defaults = { catalog = "shared.support", read_only = true }
limits = { timeout = "15s", max_scan = "2GiB" }
```

Setting `internal = true` on `[auth.s3_writer]` and `[auth.s3_reader]` confines IAM role credentials strictly to server-declared catalogs and coordinator `--state-uri` / `--shuffle-uri` prefixes, blocking ad-hoc `SELECT * FROM 's3://company-lake/...'` URI bypasses.

Inspect any team overlay's merged, redacted configuration before rollout:

```sh
goose workspace check /etc/goose/Goosefile.toml --profile finance --show --format json
goose workspace check /etc/goose/Goosefile.toml --profile support --show
goose workspace diff /etc/goose/Goosefile.prev.toml /etc/goose/Goosefile.toml --profile support
```

## 4. Enforce Multi-Principal RBAC in 5-Section `goose.toml`

Catalog role policies and static or OIDC principal mappings live in [`goose.toml`](../../reference/configuration.md) under `[auth]` and `[auth.catalogs.*]`. Every principal resolves to `(subject, tenant, roles, scopes, quota)` (`tenant` defaults to `"default"` when omitted, grouping Weighted Fair Queuing CPU/IO slices and metrics without granting cross-caller job visibility).

```toml
# /etc/goose/goose.toml
[client]
format = "table"

[connection.reader]
endpoint = "https://bi-flock.internal"
token_file = "/run/secrets/finance-analyst.token"

[execution]
threads = 16
scratch_dir = "/mnt/nvme/goose-scratch"
timeout = "45s"
max_scan = "20GiB"
stage_execution_mode = "auto"

[server]
http = "0.0.0.0:8080"
pg_port = 5432
workspace = "/etc/goose/Goosefile.toml"
read_only = true
shuffle_mode = "direct-tcp"
drain_timeout = "30s"

[auth]
cluster_token_file = "/run/secrets/bi-cluster.token"
default_deny = true

[[auth.tokens]]
subject = "gooseflow-prod"
tenant = "gooseflow"
sha256 = "3d7757915a6a2406265c6608531f935def8d2c861652f2bee8a350f6f4dfe3a5"
roles = ["etl-writer", "managed-writer:gooseflow"]
scopes = ["query:read", "query:write", "query:maintain"]

[[auth.tokens]]
subject = "compactor-svc"
tenant = "maintenance"
sha256 = "6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b"
roles = ["compactor", "managed-writer:gooseflow"]
scopes = ["query:read", "query:maintain"]

[[auth.tokens]]
subject = "finance-bi"
tenant = "finance"
sha256 = "d4735e3a265e16eee03f59718b9b5d03019c07d8b6c51f90da3a666eec13ab35"
roles = ["finance-analyst"]
scopes = ["query:read"]
quota = { max_memory = "4GiB", max_timeout = "45s", max_scan = "20GiB", max_concurrency = 4 }

[[auth.tokens]]
subject = "support-portal"
tenant = "default"
sha256 = "4e07408562bedb8b60ce05c1decfe3ad16b72230967de01f640b7e4729b49fce"
roles = ["support-agent"]
scopes = ["query:read"]
quota = { max_memory = "1GiB", max_timeout = "15s", max_scan = "2GiB", max_concurrency = 8 }

[auth.catalogs.curated]
allow_roles = ["etl-writer", "finance-analyst", "support-agent"]
maintain_roles = ["compactor", "etl-writer"]
write_roles = ["etl-writer"]

[auth.catalogs.shared]
allow_roles = ["finance-analyst", "support-agent", "etl-writer"]
write_roles = ["etl-writer"]
```

Verify effective permissions safely without scanning storage or creating a job by submitting `dry_run: true` to `POST /api/v1/query`, and hot-reload updated `[auth.catalogs.*]` or token digests without restarting active queries:

```sh
# Dry-run RBAC and schema check as finance-bi
curl -fsS https://bi-flock.internal/api/v1/query \
  -H "Authorization: Bearer $(cat /run/secrets/finance-analyst.token)" \
  -H 'Content-Type: application/json' \
  -d '{
    "sql": "SELECT tier, COUNT(*) AS customers, SUM(lifetime_usd) AS total_usd FROM shared.finance.eu_customers_masked GROUP BY tier",
    "dry_run": true
  }'

# Atomically reload Goosefile.toml and goose.toml tokens/policies (requires cluster:admin)
goose workspace reload -C admin-bi
```

## 5. Isolate Heavy ETL From BI With Writer & Reader Flocks

To prevent large backfills and compaction jobs from competing with low-latency dashboards for RAM, shuffle bandwidth, or NVMe block cache, deploy two independent Flocks against the same S3 warehouse (see [Share Data Across Flocks](../share-across-flocks.md)):

```sh
# 1. Writer Flock: writable profile, batch shuffle/AQE, explicit S3 shuffle prefix
GOOSE_PROFILE=etl goose serve \
  --config /etc/goose/writer-goose.toml \
  -w /etc/goose/Goosefile.toml \
  --shuffle-mode auto \
  --shuffle-uri s3://company-lake/etl-shuffle \
  --scratch-dir /mnt/nvme/goose-writer-scratch

# 2. Reader Flock: process-wide --read-only lock for BI and tenant analysts
GOOSE_PROFILE=finance goose serve \
  --config /etc/goose/goose.toml \
  -w /etc/goose/Goosefile.toml \
  --read-only \
  --scratch-dir /mnt/nvme/goose-reader-scratch
```

- **Defense in depth on `--read-only`:** Starting the Reader Flock with `--read-only` (`[server].read_only = true`) blocks all SQL writes, `POST /api/v1/uploads`, and per-request `workspace` overrides at the HTTP/PGWire gate even if a write-scoped token is misrouted.
- **Snapshot retention safety:** Because Reader Flocks read immutable S3 files without holding distributed locks on the Writer Flock, keep `OPTIMIZE TABLE ... WITH (EXPIRE_SNAPSHOTS, OLDER_THAN '24h', RETAIN_LAST 10)` set to at least `2×` the maximum Reader Flock query timeout (`45s` → `24h` gives generous time-travel and zero-race margin).

## Related Guides & Reference

- [Share Data Across Flocks](../share-across-flocks.md) — what is shared vs. isolated across Flocks and snapshot retention rules.
- [Security & Deployment](../cluster/security-and-deployment.md) — OIDC/JWKS configuration, cluster key rotation, and SSRF confinement.
- [`goose.toml` & Env Vars](../../reference/configuration.md) · [`Goosefile.toml` Reference](../../reference/workspace-dsl.md) · [System Views & Settings](../../reference/sql/system-views.md)
