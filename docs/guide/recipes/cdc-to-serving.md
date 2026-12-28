---
title: Real-Time CDC Ingestion & Incremental Serving
description: Stream PostgreSQL WAL into zero-catalog Apache Iceberg v3 storage with Postberg, refresh snapshot-pinned Flow Tables and views with GooseFlow, and serve low-latency SQL with GooseDB.
---

# Real-Time CDC Ingestion & Incremental Serving

Operational analytics pipelines often require sub-minute freshness from PostgreSQL write-ahead logs (WAL) on open object storage without operating a separate catalog database or dual streaming and batch clusters. Composing Postberg, one shared [`Goosefile.toml`](../../reference/workspace-dsl.md), a single GooseFlow daemon, and `goose serve` delivers end-to-end CDC ingestion, incremental SQL materialization, and low-latency serving directly over object-store conditional writes.

Every table pointer, Flow Table watermark, and persisted view lives inside the warehouse's built-in `_catalog/` hierarchy ([Glossary](../../reference/glossary.md)). Local filesystem development and cloud S3 production share the exact same SQL models and workspace file.

## Architecture Topology

Postberg owns raw CDC replication and background online garbage collection. GooseFlow coordinates snapshot-pinned incremental SQL jobs on GooseDB and publishes curated views after quality gates pass.

<ArchDiagram id="recipe-cdc-to-serving" />

| Component | Ownership | Storage & Catalog Role |
| --- | --- | --- |
| **`postberg run`** | Streams PostgreSQL logical replication into `raw` tables with 500 ms Parquet micro-batches, Iceberg v3 Puffin deletion vectors, and lease-aware online GC. | Writes `raw/_catalog/` pointers and `goose.*` physical health watermarks. |
| **`Goosefile.toml`** | Declares `raw` (`read_only = true`) and `curated` (`read_only = false`) zero-ops `cas` catalogs with a `[profiles.prod]` S3 overlay. | Shared read-only mount across Postberg, GooseFlow, and GooseDB. |
| **`gooseflow up --watch`** | Compiles standard SQL `CREATE FLOW TABLE` and `CREATE OR REPLACE VIEW` waves, pinning upstream versions with `AT (VERSION => ...)` and checking quality gates. | Stores pause/recompute state under external `--state-uri` without table metadata churn. |
| **`goose serve`** | Executes managed incremental transformations and serves sub-second analytical reads over HTTP and PGWire. | Enforces `goose.managed_by` fences and scoped principal tokens from `goose.toml`. |

## 1. Declare One Shared Zero-Catalog Workspace

Create a single `Goosefile.toml` mounted by Postberg, GooseFlow, and GooseDB. Setting `type = "cas"` stores atomic table and view pointers under `_catalog/` using local lockfiles during development and S3 conditional writes (`If-None-Match` / `If-Match`) under `--profile prod`.

Marking `[catalogs.raw]` as `read_only = true` inside the shared workspace ensures SQL clients and transformation jobs on GooseDB can read replicated CDC snapshots while never mutating raw replication targets directly.

```toml
# /etc/goose/Goosefile.toml
version = 1

[defaults]
catalog = "curated"

[limits]
timeout = "60s"
max_scan = "10GiB"

[auth.lake_s3]
type = "aws_chain"
region = "us-east-1"
scope = "s3://company-lake/"
internal = true

[catalogs.raw]
type = "cas"
uri = "/warehouse/raw"
read_only = true
description = "PostgreSQL CDC raw Iceberg v3 tables owned by Postberg"

[catalogs.curated]
type = "cas"
uri = "/warehouse/curated"
read_only = false
description = "Incremental Flow Tables and persisted serving views"

[profiles.prod.catalogs.raw]
type = "cas"
uri = "s3://company-lake/raw"
auth = "lake_s3"
read_only = true

[profiles.prod.catalogs.curated]
type = "cas"
uri = "s3://company-lake/curated"
auth = "lake_s3"
read_only = false
```

Validate both local and production workspace overlays offline before starting any service:

```sh
goose workspace check /etc/goose/Goosefile.toml --show
goose workspace check /etc/goose/Goosefile.toml --profile prod --show --format json
```

## 2. Stream PostgreSQL WAL Into Iceberg v3 With Postberg

Enable logical replication (`wal_level = logical`) on PostgreSQL and expose the source OLTP tables through a publication. Native `UUID` and `JSONB` columns require zero flattening triggers on the OLTP database.

```sql
-- Run once on PostgreSQL (wal_level = logical)
CREATE TABLE IF NOT EXISTS public.customers (
  customer_id BIGINT PRIMARY KEY,
  account_uuid UUID NOT NULL,
  region TEXT NOT NULL,
  tier TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS public.orders (
  order_id BIGINT PRIMARY KEY,
  order_uuid UUID NOT NULL,
  customer_id BIGINT NOT NULL REFERENCES public.customers (customer_id),
  status TEXT NOT NULL,
  amount_cents BIGINT NOT NULL,
  payload JSONB NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE PUBLICATION postberg_pub FOR TABLE public.customers, public.orders;
```

Configure Postberg to read the shared `Goosefile.toml` and flush committed WAL transactions into the `raw` catalog every `500 ms` (`flush_interval_ms = 500`):

- **Iceberg v3 Puffin Deletion Vectors**: Row-level OLTP `UPDATE` and `DELETE` events emit compact `deletion-vector-v1` Puffin bitmaps while preserving `_row_id` and `_last_updated_sequence_number` lineage.
- **Lossless type mapping**: PostgreSQL `uuid` maps to Iceberg `uuid` (exposed as `VARCHAR` in GooseDB SQL), and `jsonb` maps to binary `Variant` so downstream queries extract typed paths such as `payload['channel']::VARCHAR` with sub-column pruning.
- **Online lease-aware GC**: Under `[destination.retention]`, Postberg tracks active writer leases (`retention_owner = "postberg"`) and expires superseded CDC snapshots and orphan files in the background without pausing replication.

```toml
# /etc/postberg/postberg.toml
[source]
host = "postgres.internal"
port = 5432
database = "shop"
user = "postberg_repl"
sslmode = "require"
namespace = "public"
publication = "postberg_pub"
slot = "postberg_lakehouse"
tables = ["customers", "orders"]

[destination]
workspace = "/etc/goose/Goosefile.toml"
catalog = "raw"
namespace = "public"

[destination.retention]
retention_owner = "postberg"
exclusion = "inception_exclusion"
list_delete_granted = true

[scratch]
directory = "/var/lib/postberg"
spool_dir = "/var/lib/postberg/spool"
flush_interval_ms = 500
flush_max_events = 1000
metrics_addr = "0.0.0.0:9109"
```

Start the daemon with the matching `GOOSE_PROFILE` and verify its readiness and online GC counters:

```sh
GOOSE_PROFILE=prod postberg run --config /etc/postberg/postberg.toml
```

```sh
curl -fsS http://127.0.0.1:9109/readyz
curl -fsS http://127.0.0.1:9109/metrics | grep -E 'postberg_gc_(runs|errors)_total'
```

## 3. Configure Scoped Principals and Start `goose serve`

Configure `goose.toml` using its 5-section schema so `gooseflow` authenticates as a dedicated non-admin principal holding `managed-writer:gooseflow`, while serving clients receive read-only query scope under the default `tenant = "default"` pool.

```toml
# /etc/goose/goose.toml
[client]
format = "table"
timing = true

[connection.prod]
endpoint = "http://127.0.0.1:8080"
token_file = "/run/secrets/serving-reader.token"

[execution]
threads = 8
scratch_dir = "/mnt/nvme/goose-scratch"
timeout = "60s"
stage_execution_mode = "auto"

[server]
http = "0.0.0.0:8080"
pg_port = 5432
workspace = "/etc/goose/Goosefile.toml"
shuffle_mode = "auto"
shuffle_uri = "s3://company-lake/goose-shuffle"
state_uri = "s3://company-lake/goose-state"
job_store_tier = "object-store"
drain_timeout = "30s"

[auth]
cluster_token_file = "/run/secrets/cluster.token"
default_deny = true

[[auth.tokens]]
subject = "gooseflow"
tenant = "gooseflow"
sha256 = "3d7757915a6a2406265c6608531f935def8d2c861652f2bee8a350f6f4dfe3a5"
roles = ["managed-writer:gooseflow"]
scopes = ["query:read", "query:write", "query:maintain"]

[[auth.tokens]]
subject = "serving-reader"
tenant = "default"
sha256 = "89faa1f874a3f8065fe3707ac93f8afc9416662febd5b160230ed63ae48c4459"
roles = ["serving"]
scopes = ["query:read"]

[auth.catalogs.raw]
allow_roles = ["managed-writer:gooseflow", "serving"]

[auth.catalogs.curated]
allow_roles = ["managed-writer:gooseflow", "serving"]
maintain_roles = ["managed-writer:gooseflow"]
write_roles = ["managed-writer:gooseflow"]
```

Start the coordinator (and optional stateless workers for scale-out scans):

```sh
GOOSE_PROFILE=prod goose serve --config /etc/goose/goose.toml
```

## 4. Materialize Incremental Flow Tables With `gooseflow`

Author the entire transformation DAG and its downstream serving views in a single pure standard SQL file (`models.sql`). Every `CREATE FLOW TABLE` and `CREATE OR REPLACE VIEW` body uses standard `SELECT ... FROM ...` syntax.

```sql
-- /etc/gooseflow/models.sql
CREATE FLOW TABLE curated.default.clean_orders
  FRESHNESS = '5 seconds'
  CHECK (amount_cents >= 0)
AS
SELECT
  order_id,
  order_uuid,
  customer_id,
  payload['channel']::VARCHAR AS channel,
  amount_cents,
  updated_at
FROM raw.public.orders
WHERE status = 'paid';

CREATE FLOW TABLE curated.default.regional_revenue
  FRESHNESS = '5 seconds'
  ASSERT (paid_orders > 0)
AS
SELECT
  c.region,
  c.tier,
  o.channel,
  COUNT(*) AS paid_orders,
  SUM(o.amount_cents) AS revenue_cents
FROM curated.default.clean_orders AS o
JOIN raw.public.customers AS c
  ON o.customer_id = c.customer_id
GROUP BY c.region, c.tier, o.channel;

CREATE OR REPLACE VIEW curated.default.regional_revenue_view AS
SELECT
  region,
  tier,
  channel,
  paid_orders,
  ROUND(revenue_cents / 100.0, 2) AS revenue_usd
FROM curated.default.regional_revenue;
```

During each poll wave, the single `gooseflow` daemon composes four GooseDB primitives automatically:

1. **Consistent snapshot pinning (`AT (VERSION => ...)`):** Resolves the latest committed snapshot IDs on `raw.public.orders` and `raw.public.customers` and binds every read in the wave with `AT (VERSION => <snapshot_id>)` (plus `iceberg_diff(...)` deltas), preventing torn joins when Postberg commits mid-wave.
2. **Row and aggregate quality gates (`CHECK` / `ASSERT`):** Validates row-level invariants (`CHECK (amount_cents >= 0)`) and post-aggregation invariants (`ASSERT (paid_orders > 0)`) before advancing curated table pointers. A failed gate halts downstream promotion while leaving the prior serving snapshot intact.
3. **Managed CAS commits:** Submits jobs with `write_origin = {"managed": "gooseflow"}` and `WITH ('expected_version' = '...', 'commit.gooseflow.refresh_mode' = 'incremental')` so curated tables stay fenced under `goose.managed_by = "gooseflow"`.
4. **Atomic view publication:** Refreshes downstream `SECURITY INVOKER` Iceberg views (`regional_revenue_view`) in the same DAG wave without a separate view-deployment service.

Run the single `gooseflow` daemon with an externalized `--state-uri` under `<warehouse>/_gooseflow/control` and Prometheus observability on `:9108`:

```sh
export GOOSE_CONNECT="http://127.0.0.1:8080"
export GOOSE_TOKEN="$(cat /run/secrets/gooseflow.token)"

gooseflow up /etc/gooseflow/models.sql \
  --watch \
  -w /etc/goose/Goosefile.toml \
  --profile prod \
  --state-uri s3://company-lake/curated/_gooseflow/control \
  --tenant gooseflow \
  --token-env GOOSE_TOKEN \
  --poll-interval-ms 5000 \
  --metrics-addr 0.0.0.0:9108
```

### Zero-Churn `pause`, `resume`, and `recompute`

Storing operational control leases under `--state-uri s3://company-lake/curated/_gooseflow/control` keeps `pause`, `resume`, and full-backfill `recompute` transitions out of Iceberg table properties—avoiding unnecessary metadata commits on `curated` tables:

```sh
# Inspect DAG freshness and upstream watermarks
gooseflow status /etc/gooseflow/models.sql \
  -w /etc/goose/Goosefile.toml --profile prod \
  --state-uri s3://company-lake/curated/_gooseflow/control

# Pause refreshes during an upstream OLTP migration, queue a clean recompute, and resume
gooseflow pause curated.default.regional_revenue \
  -w /etc/goose/Goosefile.toml --profile prod \
  --state-uri s3://company-lake/curated/_gooseflow/control

gooseflow recompute curated.default.regional_revenue \
  -w /etc/goose/Goosefile.toml --profile prod \
  --state-uri s3://company-lake/curated/_gooseflow/control

gooseflow resume curated.default.regional_revenue \
  -w /etc/goose/Goosefile.toml --profile prod \
  --state-uri s3://company-lake/curated/_gooseflow/control

# Probe daemon readiness and model lag metrics
curl -fsS http://127.0.0.1:9108/readyz
curl -fsS http://127.0.0.1:9108/metrics | grep gooseflow_model_refresh
```

## 5. Serve Low-Latency SQL and Verify Metadata via `system.*`

Clients query the curated view directly through named connections (`goose -C prod`), HTTP `/api/v1/query`, or PGWire (`--pg-port 5432`):

```sh
goose -C prod --perf "
SELECT region, tier, channel, paid_orders, revenue_usd
FROM curated.default.regional_revenue_view
ORDER BY revenue_usd DESC
"
```

Introspect catalog writability, table formats, ownership fences, and committed CDC/Flow snapshots strictly through SQL `system.*` views and `iceberg_snapshots(...)`:

```sql
-- 1. Verify catalog types and read-only posture
SELECT catalog_name, catalog_type, read_only
FROM system.catalogs
ORDER BY catalog_name;

-- 2. Inspect materialized Flow Tables and persisted views
SELECT catalog_name, schema_name, table_name, table_type, format, read_only
FROM system.tables
WHERE catalog_name IN ('raw', 'curated')
ORDER BY catalog_name, table_name;

-- 3. Confirm goose.managed_by write fencing on curated relations
SELECT table_name, key, value
FROM system.table_properties
WHERE catalog_name = 'curated'
  AND key = 'goose.managed_by'
ORDER BY table_name;

-- 4. Inspect refresh mode, upstream watermarks, and physical health stats
SELECT
  snapshot_id,
  committed_at,
  operation,
  summary['gooseflow.refresh_mode']::VARCHAR AS refresh_mode,
  summary['goose.small_data_files']::VARCHAR AS small_files,
  summary['goose.puffin_dv_files']::VARCHAR AS puffin_dvs
FROM iceberg_snapshots('curated.default.clean_orders')
ORDER BY committed_at DESC
LIMIT 5;
```

> [!TIP]
> A runnable Docker Compose stack wiring PostgreSQL 16, RustFS S3, Postberg, GooseFlow, and GooseDB lives under `deploy/zero-catalog-lakehouse/` in the repository.

## Related Guides & Reference

- [Multi-Tenant Governance, Masking & Cross-Flock Sharing](./governance-and-sharing.md) — fence managed tables, mask PII with `SECURITY INVOKER` views, and isolate Reader Flocks.
- [BI, Notebooks, AI Agents & 24/7 Maintenance](./bi-agents-and-maintenance.md) — compact high-churn CDC and Flow Tables online using `goose.*` health watermarks.
- [`Goosefile.toml` Reference](../../reference/workspace-dsl.md) · [`goose.toml` & Env Vars](../../reference/configuration.md) · [System Views & Settings](../../reference/sql/system-views.md)
