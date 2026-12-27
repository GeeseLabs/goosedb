# Zero-catalog lakehouse

PostgreSQL logical replication feeds Postberg. Postberg owns the raw Iceberg
tables. GooseFlow submits snapshot-pinned jobs to GooseDB and publishes two
Flow Tables and a persistent view. Each warehouse holds its own catalog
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
docker compose logs -f gooseflow views
```

Wait for the initial snapshot and view publication (the controllers poll every
five seconds, so querying immediately before the first wave finishes may report
that the view does not exist yet or still show the previous wave's totals), then
run in another shell:

```sh
./scripts/query-lakehouse.sh
./scripts/simulate-oltp.sh
# Wait one 5-second poll cycle (or re-run until revenue_cents totals 166200):
./scripts/query-lakehouse.sh
```

The first query should show five paid orders worth 109400 cents. After
replication and refresh it should show seven worth 166200 cents. Refresh
is asynchronous. The controllers poll every five seconds and may restart
while the upstream tables are first being created. To inspect the DAG:

```sh
docker compose exec gooseflow gooseflow status /etc/gooseflow/models.sql -w /etc/goose/Goosefile.toml
```

The two controllers use separate inputs. `models.sql` filters paid orders
into `curated.default.clean_orders` and joins them to `raw.public.customers`
for regional totals. `views.sql` consumes those totals after publication.
Postberg keeps its scratch directory on an independent volume. Pause and
recompute state live in table metadata.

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
default to loopback. GooseDB loads scoped principals from `goose.toml`
(`gooseflow` with `managed-writer:gooseflow` and `lakehouse-client` with
ad-hoc read/write only, neither holding `cluster:admin`). Override
`PG_PASSWORD`, `GOOSE_FLOW_TOKEN`, `GOOSE_CLIENT_TOKEN` (updating the
corresponding `sha256` digests in `goose.toml` or setting
`GOOSE_SERVER_CONFIG_FILE`), `S3_ACCESS_KEY` and `S3_SECRET_KEY` before
first startup.
`docker compose down` retains data. Only add `-v` to discard the selected
project's data. When restarting an existing remote S3 (`GOOSE_PROFILE=prod`)
deployment with retained volumes, bump `[advanced].writer_epoch` in
`postberg/postberg.toml` after confirming the previous writer has stopped so
fencing remains explicit on object storage. Local directory mode advances its
epoch automatically under the local directory lock.

## Acceptance checks

With the three images built, use Python 3.11+ on the host:

```sh
./scripts/verify-v1-e2e.sh --dry-run
./scripts/verify-v1-e2e.sh
```

Dry run parses both Compose configurations and checks TOML bindings.
The live run creates two random project names with ephemeral loopback
ports, uses fresh volumes and removes only those projects and volumes on exit.

1. Check both raw pointers, both curated pointers, the view and ordered results on both backends.
2. Add a discount column and then widen the amount column. Verify field IDs, a value beyond the 32-bit range, full refresh and subsequent incremental refresh.
3. Require HTTP 403 for ad hoc inserts and drops on raw and managed tables (including spoofed `write_origin` values `{"managed": "gooseflow"}` and `"override"` on `/api/v1/query` and `/api/v1/jobs`) and for an S3 alias write into the protected raw prefix.
4. Stop the table watcher and synchronize two fresh controllers at job submission. Check their shared key, expected snapshot and exact counts and sums.
5. Replace one successful submission response with HTTP 503 after forwarding the job. Run a fresh tick and check that another tick leaves the snapshot unchanged. This tests a lost acknowledgement, not a storage outage.
