---
title: Idempotent Writes, Orchestration & Elastic Cost Control
description: Build retry-safe Airflow, Dagster, and Kubernetes CronJob pipelines with SHA-256 two-phase uploads, storage-persisted idempotency keys, CAS preconditions, scan caps, and scale-to-zero Flocks.
---

# Idempotent Writes, Orchestration & Elastic Cost Control

External workflow schedulers such as Apache Airflow, Dagster, and Kubernetes CronJobs routinely retry tasks after transient HTTP `503` drops, pod preemptions, or client timeouts. Without end-to-end idempotency and resource bounds, retries append duplicate rows, partial multi-statement scripts leave tables inconsistent, runaway joins blow up cloud bills, and idle clusters burn compute 24/7.

GooseDB eliminates duplicate commits and idle compute waste by composing SHA-256 verified two-phase uploads, storage-level `idempotency_key` replay, `expected_version` compare-and-swap (CAS) preconditions, single-DML request atomicity, hard `max_scan` budgets, and `--idle-exit` scale-to-zero coordinators leased over `--state-uri` ([Glossary](../../reference/glossary.md)).

## Architecture Topology

Orchestrator tasks stream local extracts through verified upload handles (via `--input` or SDK upload helpers), submit single-DML [Jobs](../../reference/glossary.md) carrying deterministic idempotency keys and CAS version checks, and let the Flock exit cleanly after `--idle-exit`.

<ArchDiagram id="recipe-idempotent-pipelines" />

| Failure or Cost Hazard | GooseDB Primitive | Observable Guarantee |
| --- | --- | --- |
| **Corrupted upload or premature cleanup on retry** | `POST /api/v1/uploads` (`X-Content-SHA256`) + terminal-only `DELETE` | Byte mismatch returns `422` and discards data; staged `upl_...` handles survive `5xx` / timeout retries. |
| **Lost HTTP response after commit (double append)** | `--idempotency-key` / `JobRequest.idempotency_key` → `goose.idempotency_key` | Replays in-flight/`SUCCEEDED` jobs and detects already-committed Iceberg snapshots across coordinator restarts. |
| **Stale upstream assumption vs. concurrent compaction** | `INSERT INTO ... WITH ('expected_version' = '...')` | Fails with `409 cas_conflict` on competing logical writes; fast-forwards cleanly across pure physical `OPTIMIZE`. |
| **Half-applied multi-write script** | Single-DML script guard (`400 invalid_sql`) | Each HTTP request allows multiple read-only queries or at most one mutating DDL/DML statement. |
| **Runaway full-bucket scan or idle cluster burn** | `[limits]` (`max_scan`, `timeout`) + `--idle-exit` & `--state-uri` | Aborts over-budget queries with `quota_exceeded`, fences stale coordinators via `lease.json`, and scales idle pods to `$0`. |

## 1. Stage Extracts With Two-Phase SHA-256 Uploads (`--input` & SDKs)

Pipeline runners do not need direct S3 write credentials to load batch extracts into a remote Flock. Stage immutable payloads over HTTP using CLI `--input`, the Go and TypeScript SDK upload helpers, or raw `POST /api/v1/uploads`.

### CLI: `--input` Automatic Staging

Bind a local CSV, Parquet, JSONL, or `.goose` extract via `--input` (which stages `/api/v1/uploads` with SHA-256 verification automatically when `-C` is active) and run a single idempotent `INSERT INTO`:

```sh
# Filter a staged local CSV extract directly into a remote Iceberg table
goose -C prod \
  --input batch=./settlements_2026_12_28.csv \
  --write-origin managed:gooseflow \
  --idempotency-key settlements-csv-2026-12-28 \
  -c "INSERT INTO lake.billing.settlements BY NAME SELECT * FROM batch WHERE amount_cents > 0"

# Or stage a local Parquet batch with an explicit idempotency key
goose -C prod \
  --input batch=./settlements_2026_12_28.parquet \
  --write-origin managed:gooseflow \
  --idempotency-key settlements-2026-12-28 \
  -c "INSERT INTO lake.billing.settlements BY NAME SELECT * FROM batch"
```

### Go & TypeScript SDKs: `RunWithUpload` and `withUpload`

Both zero-dependency SDKs compute `X-Content-SHA256` automatically, verify the coordinator's `201 Created` `sha256` receipt, attach deterministic idempotency key `upl-<upload_id>` with `X-Goose-Coordinator-Id`, and call `DELETE /api/v1/uploads/{id}` **only** after a confirmed terminal state (`SUCCEEDED`, `FAILED`, `CANCELLED`) or definite non-retryable `4xx` pre-creation error:

```go
package pipeline

import (
	"context"
	"os"

	goose "github.com/GeeseLabs/GooseDB/sdks/go"
)

func IngestSettlements(ctx context.Context, endpoint, token, parquetPath string) error {
	db, err := goose.Connect(endpoint, goose.WithToken(token))
	if err != nil {
		return err
	}
	f, err := os.Open(parquetPath)
	if err != nil {
		return err
	}
	defer f.Close()

	// Automatically hashes seekable *os.File for X-Content-SHA256 and verifies receipt
	handle, err := db.Upload(ctx, f, goose.Parquet)
	if err != nil {
		return err
	}

	// Preserves upload handle on 5xx / timeout / context deadline; deletes on terminal state
	_, err = db.RunWithUpload(
		ctx,
		handle,
		"staged_batch",
		`INSERT INTO lake.billing.settlements BY NAME
		 WITH ('commit.dag_run' = 'billing-2026-12-28')
		 SELECT * FROM staged_batch`,
		goose.WithWriteOrigin(goose.ManagedOrigin("gooseflow")),
		goose.WithIdempotencyKey("billing-settlements-2026-12-28"),
	)
	return err
}
```

```ts
import { readFile } from "node:fs/promises";
import { connect } from "./sdks/typescript/goose.ts";

const db = connect({
  endpoint: process.env.GOOSE_CONNECT!,
  token: process.env.GOOSE_TOKEN,
});

const payload = await readFile("./settlements_2026_12_28.parquet");
const handle = await db.upload(payload, "parquet");

await db.withUpload(
  handle,
  "staged_batch",
  `INSERT INTO lake.billing.settlements BY NAME
   WITH ('commit.dag_run' = 'billing-2026-12-28')
   SELECT * FROM staged_batch`,
  {
    writeOrigin: { managed: "gooseflow" },
    idempotencyKey: "billing-settlements-2026-12-28",
  },
);
```

### Raw HTTP (`curl`) Protocol for Custom Orchestrators

When implementing the three-step loop directly in an Airflow or Dagster HTTP operator, never delete the upload handle inside an unconditional `finally` block—keep it alive when polling encounters `5xx`, `408`, `429`, or socket drops so the next task retry reuses it:

```sh
file="./settlements_2026_12_28.parquet"
digest=$(sha256sum "$file" | awk '{print $1}')

# 1. Stream-stage bytes with SHA-256 verification (422 on mismatch)
receipt=$(curl -fsS -X POST "$GOOSE_CONNECT/api/v1/uploads?format=parquet" \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H 'Content-Type: application/octet-stream' \
  -H "X-Content-SHA256: $digest" \
  --data-binary @"$file")

upl_id=$(printf '%s' "$receipt" | jq -r '.upload_id')
coord_id=$(printf '%s' "$receipt" | jq -r '.coordinator_id')

# 2. Submit single-DML job bound to X-Goose-Coordinator-Id and deterministic idempotency_key
job=$(curl -fsS -X POST "$GOOSE_CONNECT/api/v1/jobs" \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H "X-Goose-Coordinator-Id: $coord_id" \
  -H 'Content-Type: application/json' \
  -d "{
    \"sql\": \"INSERT INTO lake.billing.settlements BY NAME SELECT * FROM staged\",
    \"inputs\": {\"staged\": \"upload:$upl_id\"},
    \"write_origin\": {\"managed\": \"gooseflow\"},
    \"idempotency_key\": \"settlements-2026-12-28\",
    \"wait_ms\": 10000
  }")

state=$(printf '%s' "$job" | jq -r '.state')

# 3. Release staged upload ONLY after confirming a terminal job state
if [ "$state" = "SUCCEEDED" ] || [ "$state" = "FAILED" ] || [ "$state" = "CANCELLED" ]; then
  curl -fsS -X DELETE "$GOOSE_CONNECT/api/v1/uploads/$upl_id" \
    -H "Authorization: Bearer $GOOSE_TOKEN" \
    -H "X-Goose-Coordinator-Id: $coord_id"
fi
```

## 2. Deduplicate Retries Across Restarts With `idempotency_key`

Derive every scheduled task's `idempotency_key` deterministically from the DAG ID, target table, and logical window (for example, `airflow-settlements-2026-12-28T04`) rather than generating a fresh random UUID on each retry attempt.

GooseDB scopes each key to `(tenant_id, owner_subject, idempotency_key)` and hashes the full submission contract (SQL, parameters, workspace digest, `write_origin`, `inputs`, `limits`, and execution modes):

- **In-flight & succeeded replay:** Retrying the same key and payload attaches to the running job or returns the `SUCCEEDED` `JobRecord` without re-executing the write.
- **Payload mismatch safety:** Reusing an active or succeeded key with altered SQL or parameters fails fast with HTTP `409` (`reason: "idempotency_mismatch"`).
- **Failed or cancelled jobs** release the key only if no statement committed and the outcome is known. If a later statement fails, check the job's `committed` flag before retrying. The same key and payload return the recorded failure.
- **Snapshot replay** uses an opaque value in `goose.idempotency_key` derived from the tenant, principal, job key and statement position. Keep the same script and identity across retries. Check outstanding writes before upgrading from a version that stored raw job keys.

Audit committed idempotency keys and custom commit lineage tags directly in SQL:

```sql
SELECT
  snapshot_id,
  committed_at,
  operation,
  summary['goose.idempotency_key']::VARCHAR AS idempotency_key,
  summary['dag_run']::VARCHAR AS dag_run
FROM iceberg_snapshots('lake.billing.settlements')
ORDER BY committed_at DESC
LIMIT 10;
```

## 3. Guard State Transitions With `expected_version` CAS & Single-DML Atomicity

When an incremental pipeline computes a delta from a known target table version, assert that version explicitly on `INSERT` using `WITH ('expected_version' = '...')` (or `'expected_snapshot_id'`; pass `'0'` when expecting an empty table with zero prior commits):

```sql
-- First commit into a newly created table ('expected_version' = '0')
INSERT INTO lake.billing.daily_rollup BY NAME
WITH (
  'expected_version' = '0',
  'commit.pipeline' = 'billing_rollup',
  'commit.window_date' = '2026-12-28'
)
SELECT
  CAST(settled_at AS DATE) AS settlement_date,
  currency,
  COUNT(*) AS tx_count,
  SUM(amount_cents) AS total_cents
FROM lake.billing.settlements
WHERE settled_at >= TIMESTAMPTZ '2026-12-28T00:00:00Z'
  AND settled_at <  TIMESTAMPTZ '2026-12-29T00:00:00Z'
GROUP BY ALL;
```

- **Fast-forward across background `OPTIMIZE`:** If a competing writer appends logical rows or alters the schema/partition spec after your expected version, GooseDB aborts the write immediately with `409 cas_conflict`. By contrast, if background `OPTIMIZE TABLE` runs a pure physical `replace` compaction with unchanged schema and partition layout, GooseDB fast-forwards your `expected_version` precondition cleanly so online maintenance never breaks scheduled ETL!
- **Single-DML-per-request atomicity:** Multi-statement scripts submitted to `/api/v1/query` or `/api/v1/jobs` permit multiple read-only queries or **at most one** mutating DDL/DML statement (`400 invalid_sql` if two writes appear in one request). Model multi-table DAGs as separate single-DML tasks with individual `idempotency_key` values so every task boundary is atomic and independently retryable.

## 4. Cap Runaway Costs With `[limits]` (`max_scan` & `timeout`)

Layer scan-byte and wall-clock ceilings across [`Goosefile.toml`](../../reference/workspace-dsl.md), [`goose.toml`](../../reference/configuration.md), and per-job `limits`. GooseDB enforces `effective_limit = min(server_default, principal_quota, workspace_limit, request_limit)`.

```toml
# Goosefile.toml
version = 1

[defaults]
catalog = "lake"

[limits]
timeout = "5m"
max_scan = "50GiB"

[auth.lake_s3]
type = "aws_chain"
region = "us-east-1"
scope = "s3://company-lake/"
internal = true

[catalogs.lake]
type = "cas"
uri = "s3://company-lake/warehouse"
auth = "lake_s3"
read_only = false
limits = { timeout = "5m", max_scan = "50GiB" }
```

When a missing `WHERE` partition predicate causes a query to exceed `max_scan`, execution aborts deterministically with error code `quota_exceeded` before draining S3 bandwidth. Pre-flight untrusted or dynamically templated pipeline SQL using `dry_run: true` to inspect `estimated_scan_bytes` prior to execution:

```sh
curl -fsS "$GOOSE_CONNECT/api/v1/query" \
  -H "Authorization: Bearer $GOOSE_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{
    "sql": "SELECT currency, SUM(amount_cents) FROM lake.billing.settlements WHERE settled_at >= $start GROUP BY 1",
    "params": {"start": {"type": "TIMESTAMPTZ", "value": "2026-12-28T00:00:00Z"}},
    "limits": {"max_scan_bytes": 5368709120, "timeout_ms": 60000},
    "dry_run": true
  }'
```

## 5. Scale Idle Compute to `$0` With `--idle-exit` and `--state-uri`

Batch and hourly pipelines do not need an always-on cluster. Configure `goose serve` and `goose worker` with `--idle-exit 300s` alongside `--state-uri` and `--job-store-tier object-store` in `goose.toml`:

```toml
# /etc/goose/elastic-goose.toml
[client]
format = "json"

[connection.prod]
endpoint = "https://etl-flock.internal"
token_file = "/run/secrets/gooseflow.token"

[execution]
threads = 16
scratch_dir = "/mnt/nvme/goose-scratch"
timeout = "10m"
max_scan = "100GiB"
stage_execution_mode = "batch"

[server]
http = "0.0.0.0:8080"
workspace = "/etc/goose/Goosefile.toml"
shuffle_mode = "object-store"
shuffle_uri = "s3://company-lake/goose-shuffle"
state_uri = "s3://company-lake/goose-state"
job_store_tier = "object-store"
drain_timeout = "30s"
idle_exit = "300s"

[auth]
cluster_token_file = "/run/secrets/cluster.token"
default_deny = true

[[auth.tokens]]
subject = "dagster-runner"
tenant = "etl"
sha256 = "3d7757915a6a2406265c6608531f935def8d2c861652f2bee8a350f6f4dfe3a5"
roles = ["managed-writer:gooseflow"]
scopes = ["query:read", "query:write", "query:maintain"]

[auth.catalogs.lake]
allow_roles = ["managed-writer:gooseflow"]
maintain_roles = ["managed-writer:gooseflow"]
write_roles = ["managed-writer:gooseflow"]
```

```sh
# Launch an ephemeral coordinator that exits cleanly after 5 minutes of zero active jobs
goose serve --config /etc/goose/elastic-goose.toml --idle-exit 300s
```

- **Single-coordinator epoch fencing (`--state-uri`):** On startup, the coordinator acquires the next monotonic epoch in `s3://company-lake/goose-state/lease.json` via conditional write (run Kubernetes Coordinator Deployments with `replicas: 1` and `strategy: type: Recreate`). If a stale coordinator instance loses its lease, it stops writing immediately and exits, and any unfinished job from the prior epoch transitions deterministically to `FAILED` (`transport`) on first read.
- **Durable result & idempotency retention:** Because `job_store_tier = "object-store"` persists terminal `JobRecord` envelopes and Parquet results under `--state-uri`, orchestrators presenting `X-Goose-State-Id` can inspect completed job statuses and paginate results even after `--idle-exit` has terminated the compute pods.

## Related Guides & Reference

- [HTTP, TypeScript & Go Clients](../embed/sdks.md) — complete SDK error handling (`GooseHttpError`, `GooseJobError`) and streaming patterns.
- [Operations Runbook](../cluster/operations-runbook.md) — Kubernetes `Recreate` coordinator lifecycle, graceful `SIGTERM` drain, and worker scaling.
- [HTTP API & Web Console Reference](../../reference/api/protocols-and-console.md) · [DDL, DML & OPTIMIZE Reference](../../reference/sql/dml-and-ddl.md)
