# Zero-catalog lakehouse

PostgreSQL logical replication feeds Postberg. Postberg owns the raw Iceberg
tables (with background online GC and `goose.*` physical health watermarks). A
single GooseFlow daemon submits snapshot-pinned jobs to GooseDB and publishes
both Flow Tables and the downstream persistent view from one standard SQL
`models.sql` file. Each warehouse holds its own catalog
pointers. There is no separate catalog service.

## Run locally

Use Docker Compose 2.24.4 or newer. From this directory, build the three
images once. The default contexts use this checkout for GooseDB and the
main branches of Postberg and GooseFlow. To pin those builds set
`POSTBERG_BUILD_CONTEXT` and `GOOSEFLOW_BUILD_CONTEXT` to local checkout paths.

```sh
unset GOOSE_PROFILE
docker compose build goose postberg gooseflow
docker compose up -d --no-build
docker compose logs -f gooseflow
```

Wait for the initial snapshot and view publication (or wait for the `gooseflow`
health check at `http://127.0.0.1:9108/readyz` to return `200 ready`; the
controller polls every five seconds, so querying before the first wave finishes
may report that the view does not exist yet or still show the previous wave's
totals), then run in another shell:

```sh
./scripts/query-lakehouse.sh
./scripts/simulate-oltp.sh
# Wait one 5-second poll cycle (or re-run until revenue_cents totals 166200):
./scripts/query-lakehouse.sh
```

The first query should show five paid orders worth 109400 cents. After
replication and refresh it should show seven worth 166200 cents. Refresh
is asynchronous. The controller polls every five seconds and may restart
while the upstream tables are first being created. To inspect the DAG,
observability endpoints, and attributed jobs:

```sh
docker compose exec gooseflow gooseflow status /etc/gooseflow/models.sql -w /etc/goose/Goosefile.toml
curl -fsS http://127.0.0.1:9108/readyz
curl -fsS http://127.0.0.1:9108/metrics
docker compose exec -e GOOSE_TOKEN="${GOOSE_FLOW_TOKEN:-goose-lakehouse-flow-token}" \
  goose goose job list --no-config --connect http://127.0.0.1:8080
```

A single `gooseflow` container drives `gooseflow/models.sql` with
`--tenant gooseflow`, `--metrics-addr 0.0.0.0:9108` (`/healthz`, `/readyz`,
`/metrics`), and `GOOSE_CONNECT=http://goose:8080` (pinning `--tenant gooseflow`
so the non-admin `gooseflow` principal stays inside its scoped tenant).
`clean_orders` filters paid orders (`SELECT * FROM raw.public.orders WHERE status = 'paid'`),
`regional_revenue` joins it to `raw.public.customers` and aggregates revenue by region and tier, and
`regional_revenue_view` is published as a persistent SQL Iceberg view after
each Flow Table wave commits. Postberg keeps its scratch directory on an
independent volume and runs online snapshot and orphan-file GC automatically.
Pause and recompute state live in externalized CAS control records under
`<warehouse>/_gooseflow/control/` (or `--state-uri`), avoiding table metadata
churn.

## Switch storage

The three applications share `Goosefile.toml`. By default they use
`/warehouse/raw` and `/warehouse/curated`. The prod profile uses the
same keys under `s3://lakehouse/` on the bundled RustFS S3-compatible service.
Use a different project to keep PostgreSQL replication slots and scratch
volumes separate. Keep these environment variables set for subsequent commands.

```sh
docker compose down
export COMPOSE_PROJECT_NAME=lakehouse-prod GOOSE_PROFILE=prod
docker compose up -d --no-build
./scripts/query-lakehouse.sh
docker compose exec gooseflow gooseflow status /etc/gooseflow/models.sql -w /etc/goose/Goosefile.toml --profile prod
docker compose down
```

Use the default credentials only in an isolated demo. The host bindings
default to loopback (`LAKEHOUSE_PG_PORT`, `LAKEHOUSE_GOOSE_PORT`,
`LAKEHOUSE_GOOSEFLOW_PORT`). GooseDB loads scoped principals from `goose.toml`
(`gooseflow` with `managed-writer:gooseflow` and `lakehouse-client` with
ad-hoc read/write only, neither holding `cluster:admin`). Override
`PG_PASSWORD`, `GOOSE_FLOW_TOKEN`, `GOOSE_CLIENT_TOKEN` (updating the
corresponding `sha256` digests in `goose.toml` or setting
`GOOSE_SERVER_CONFIG_FILE`), `S3_ACCESS_KEY` and `S3_SECRET_KEY` before
first startup.
`docker compose down` retains data. Only add `-v` to discard the selected
project's data. When restarting an existing remote S3 (`GOOSE_PROFILE=prod`)
deployment with retained volumes after confirming the previous writer has
stopped, advance the fencing epoch via `POSTBERG_WRITER_EPOCH` (or
`[advanced].writer_epoch` in `postberg/postberg.toml`), or opt in to
`POSTBERG_AUTO_BUMP_EPOCH=true`. Local directory mode advances its epoch
automatically under the local directory lock.

## Acceptance checks

With the three images built, use Python 3.11+ on the host (from this directory
or the repository root):

```sh
./scripts/verify-v1-e2e.sh --dry-run
python3 scripts/verify.py --dry-run
./scripts/verify-v1-e2e.sh
```

Dry run parses both Compose configurations, enforces single-daemon `gooseflow`
with `--metrics-addr` and `/readyz` health check, validates the standard SQL Flow
Table and View declarations in `gooseflow/models.sql`, and checks TOML bindings.
The live run creates two random project names with ephemeral loopback
ports, uses fresh volumes and removes only those projects and volumes on exit.

1. Check both raw pointers, both curated pointers, the `goose.*` physical health watermarks (`goose.small_data_files`, `goose.puffin_dv_files`, `goose.delete_row_ratio`, `goose.unclustered_bytes`), the persistent view, and ordered results on both backends.
2. Probe single-daemon `gooseflow` (`/healthz`, `/readyz`, `/metrics`) and `postberg` (`/readyz`, `/metrics` online GC counters), and verify `JobRecord.write_origin` (`{"managed":"gooseflow"}` vs `"adhoc"`) and principal isolation on `GET /api/v1/jobs`.
3. Add a discount column and then widen the amount column. Verify field IDs, a value beyond the 32-bit range, full refresh and subsequent incremental refresh.
4. Require HTTP 403 for ad hoc inserts and drops on raw and managed tables (including spoofed `write_origin` values `{"managed": "gooseflow"}` and `"override"` on `/api/v1/query` and `/api/v1/jobs`) and for an S3 alias write into the protected raw prefix.
5. Stop the controller and synchronize two fresh controllers at job submission. Check their shared key, expected snapshot and exact counts and sums.
6. Replace one successful submission response with HTTP 503 after forwarding the job. Run a fresh tick and check that another tick leaves the snapshot unchanged. This tests a lost acknowledgement, not a storage outage.
