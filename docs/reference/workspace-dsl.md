---
title: Goosefile.toml
description: Reference specification for Goosefile.toml workspaces — declarative catalogs (cas, iceberg_rest, directory, goose, sample, remote), tables, views, scoped auth, limits, profiles, and trust postures.
---

# `Goosefile.toml`

`Goosefile.toml` (or an extensionless `Goosefile`) is GooseDB's declarative TOML workspace specification for catalogs, external tables, SQL views, scoped storage credentials, scan/timeout limits, and environment profile overlays. Embedded FFI and HTTP APIs (`/api/v1/query`, `/api/v1/jobs`) also accept the equivalent schema as an in-memory JSON workspace object (`{...}`).

Engine runtime parameters (`threads`, `memory_limit`, `scratch_dir`, `stage_execution_mode`, `[server]`, and client `[auth]` tokens) belong in [`goose.toml`](./configuration.md) rather than `Goosefile.toml`.

## Discovery & Trust Postures

| Posture | When Applied | Security Rules |
| --- | --- | --- |
| **`TrustedHost`** | Explicit `-w Goosefile.toml`, `[server].workspace` on `goose serve`, or offline `goose workspace check` | Honors `read_only = false` catalogs/tables, `include` files, local paths, and `{ env = ... }` / `{ file = ... }` / `aws_chain` credential sources. |
| **`UntrustedProject`** | Implicit auto-discovery of `./Goosefile.toml` or `./Goosefile` in `goose sql` (disable with `--no-workspace`) | Automatically downgrades all writable catalogs and tables (`read_only = false`) to read-only with a warning until `-w Goosefile.toml` is passed explicitly. |
| **`RemoteUntrusted`** | Per-request `workspace` overlay on HTTP `/api/v1/query` or `/api/v1/jobs`, remote `s3://` `--workspace`, or `read_only` embedded sessions | Rejects `include`, host `{ env }` / `{ file }` / `aws_chain` credentials, local filesystem paths, `internal = true` operator secrets, and private/loopback/metadata SSRF endpoints. |

## Complete `Goosefile.toml` Example

```toml
version = 1
include = ["base.toml"]

[defaults]
catalog = "lake"
read_only = false

[limits]
timeout = "30s"
max_scan = "2GiB"

[auth.lake_s3]
type = "aws_chain"
region = "us-east-1"
scope = "s3://company-lake/"

[catalogs.lake]
type = "cas"
uri = "./warehouse"
read_only = false
description = "Primary zero-ops CAS lakehouse catalog"

[catalogs.raw]
uri = "./events"

[tables.fx_rates]
uri = "./reference/fx_rates.csv"
format = { type = "csv", header = true }

[views.recent_events]
sql = '''
SELECT *
FROM raw.events
ORDER BY event_ts DESC
LIMIT 100
'''

[profiles.prod.limits]
timeout = "2m"
max_scan = "20GiB"

[profiles.prod.catalogs.lake]
type = "cas"
uri = "s3://company-lake/warehouse"
auth = "lake_s3"
read_only = false
```

## Top-Level Sections

Every section enforces `deny_unknown_fields`:

- **`version`**: Optional integer; must be `1` when specified.
- **`include`**: Optional list of relative TOML file paths (`include = ["shared.toml"]`). Included files merge in order before the declaring file, and `[profiles.<name>]` overlays apply last. Relative paths resolve against the directory of the file that declares them; duplicate resource names fail validation.
- **`[defaults]`**: Accepts `catalog` (`"<catalog>"` or `"<catalog>.<schema>"`) and `read_only` (`bool`).
- **`[limits]`**: Accepts `timeout` (duration string such as `"30s"`, `"2m"`, `"500ms"` or integer milliseconds) and `max_scan` (`bsize` byte string such as `"512MiB"`, `"10GiB"` or integer bytes). Individual catalogs and tables may also declare a nested `limits = { timeout = ..., max_scan = ... }` cap.

## `[catalogs.<name>]`

Storage catalogs default to `read_only = true`. Specify `read_only = false` explicitly to allow DDL, DML, or `OPTIMIZE`:

| `type` | Required & Optional Keys | Behavior |
| --- | --- | --- |
| `"cas"` *(alias: `"iceberg"`, `"iceberg_s3"`)* | `uri`, optional `auth`, `read_only` (default `true`), `limits`, `description` | Built-in zero-ops object-store and local-directory CAS catalog storing atomic metadata under `_catalog/` (`_catalog/catalog_meta.json`, `_catalog/namespaces/`, `_catalog/tables/`, `_catalog/views/`). Supports multi-format tables (`iceberg`, `parquet`, `goose`, etc.) and Iceberg View v1 pointers using S3 conditional writes (`If-None-Match` / `If-Match`) or local lockfiles + atomic rename without an external catalog server. `type = "iceberg"` is supported as an alias. |
| `"iceberg_rest"` | `uri`, optional `warehouse`, `prefix`, `auth`, `sigv4_region`, `sigv4_service`, `read_only`, `limits`, `description` | Apache Iceberg REST Catalog client supporting vended storage credentials (`X-Iceberg-Access-Delegation`) and AWS SigV4 signing (`s3tables`, `glue`, `execute-api`). |
| `"directory"` *(inferred for local dirs)* | `uri`, optional `auth`, `read_only`, `limits`, `description` | Discovers Parquet, Hive-partitioned datasets, Iceberg directories, CSV/TSV, JSONL, Avro, and `.goose` files directly from a local directory or object-store prefix. Inferred automatically when `type` is omitted and `uri` is a local directory path without a `.goose` suffix. |
| `.goose` file *(or `type = "goose"`)* | `uri = "./file.goose"`, optional `read_only`, `description` | Single-file local columnar working-set container (experimental; opens read-only by default and does not support multi-process concurrent writes). |
| `"sample"` | `dataset` (`"tpch"` \| `"telemetry"` \| `"market"`), optional `sf` (`0..=1000`), `seed`, `description` | Deterministic, zero-I/O in-memory benchmark and sample data generator (always read-only). |
| `"remote"` | `endpoint`, optional `auth`, `read_only` (default `true`), `description` | Federated remote GooseDB coordinator (`http(s)://...`). Queries targeting a remote catalog route transparently to that endpoint. |

<a id="read-local-and-remote-catalogs-in-one-session"></a>

### Federated Remote Catalogs (`type = "remote"`)

Declare a remote coordinator base URL under `[catalogs.<name>]` and reference a `bearer` or `oauth2` `[auth.<name>]` block (requires explicit `-w Goosefile.toml`):

```toml
[auth.sg_token]
type = "bearer"
token = { env = "GOOSE_SG_TOKEN" }

[catalogs.prod]
type = "remote"
endpoint = "https://goose-sg.example.com"
auth = "sg_token"
```

Set `read_only = false` to allow remote writes when every table in the statement belongs to the same remote endpoint and credential. Statements mixing local tables/files with remote catalogs are rejected; use `EXPLAIN PLACEMENT <sql>` to inspect routing offline.

## `[tables.<name>]` & `[views.<name>]`

### `[tables.<name>]`

Binds single files, globs, file arrays, or cached remote job results into the default `memory.default` namespace:

| Field | Type | Description |
| --- | --- | --- |
| `uri` | `string` or `string[]` | File path, glob, remote URI, array of URIs, or `"job:<ref>"` (`job_<id>`, `<conn>:<job_id>`, `@last`, `@<tag>`). |
| `format` | `string` or table | `"auto"` (default), `"parquet"` (`hive_partitioning = true`), `"csv"` (`delimiter`, `header`, `compression`), `"tsv"` (`header`, `compression`), `"jsonl"` (`compression`), `"avro"`, `"iceberg"` (`snapshot_id`), `"goose"`, or `{ type = "plugin", driver = "...", options = {...} }`. |
| `auth` | `string` (optional) | Name of an `[auth.<name>]` entry (`"none"` disables ambient auth matching). |
| `read_only` | `bool` (default `true`) | Permit writes to this table when `false`. |
| `limits` | `{ timeout?, max_scan? }` | Per-table scan/timeout ceiling. |
| `description` | `string` (optional) | Human/agent metadata annotation. |

### `[views.<name>]`

Declares a read-only SQL `sql` query string (and optional `description`). Views must contain a single read-only query; `PIVOT` views must specify an explicit `IN (...)` list so `goose workspace check` can verify output columns offline.

## `[auth.<name>]` & Scoped Secrets

Secret fields (`access_key_id`, `secret_access_key`, `session_token`, `token`, `sas_token`, `access_key`, `client_id`, `client_secret`) use structured secret references so credentials never live in plain text:
- `{ env = "VAR_NAME" }` — read from environment variable (`TrustedHost` only).
- `{ file = "./path/to/secret" }` — read from file relative to declaring `Goosefile.toml` (`TrustedHost` only).
- `{ literal = "..." }` — inline value (masked as `***` in diagnostics and rejected by `.workspace save`).

| `type` | Supported Fields |
| --- | --- |
| `"s3"` | `access_key_id`, `secret_access_key`, optional `session_token`, `region`, `endpoint`, `url_style` (`"virtual"` \| `"path"`), `scope`, `internal` (`bool`) |
| `"aws_chain"` | Optional `profile`, `region`, `endpoint`, `scope`, `internal` (`bool`) — resolves IAM task/node roles, `~/.aws`, and `AWS_*` env vars |
| `"oidc_sts"` | `role_arn`, `region`, optional `sts_endpoint`, `role_session_name`, `session_policy`, `scope` |
| `"gcs"` | Optional `credential_file`, `token`, `scope` |
| `"azure"` | `account_name`, optional `endpoint`, `sas_token`, `access_key`, `scope` |
| `"bearer"` | `token` (for `remote` coordinator or `iceberg_rest` catalogs) |
| `"oauth2"` | `token_url`, `client_id`, `client_secret`, optional `audience`, `scope` |
| `"passthrough"` | Optional `token_exchange_uri`, `audience`, `scope` (delegates caller JWT/OIDC tokens to downstream catalogs) |

- **Prefix scoping (`scope`)**: Binds credentials by longest URI prefix match (such as `scope = "s3://company-lake/sales/"`), preventing confused-deputy leakage to unrelated buckets.
- **Operator-only secrets (`internal = true`)**: On `s3` and `aws_chain` entries in a server `Goosefile.toml`, `internal = true` restricts the credential strictly to coordinator-managed `--state-uri` / `--shuffle-uri` storage and server-declared `[catalogs.<name>]` entries referencing `auth = "<name>"`, blocking ad-hoc user URI scans.
- **Dormant profile auth**: `[auth.*]` blocks referenced exclusively inside unselected `[profiles.<name>]` overlays remain dormant and are not evaluated until that `--profile` is selected.

## Validation, Inspection & REPL Export

```sh
goose workspace init
goose workspace check ./Goosefile.toml
goose workspace check ./Goosefile.toml --show --profile prod --format json
goose workspace check ./Goosefile.toml --online
goose workspace check --schema
goose workspace diff ./base.toml ./candidate.toml --profile prod
```

- `check --show --format json` outputs the merged, redacted workspace alongside a `sources` JSON-Pointer map (`/catalogs/lake/uri`) attributing every effective field to its declaring file, profile overlay, or default.
- In the interactive REPL, `.workspace save [snapshot.toml]` exports interactive `ATTACH`, `USE`, and `CREATE VIEW` state to TOML without executing queries or writing literal secrets.
