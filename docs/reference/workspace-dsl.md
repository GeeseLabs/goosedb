# Goosefile workspaces

Local SQL discovers a single TOML Goosefile in the working directory: `Goosefile.toml` or an extensionless `Goosefile`. Select a file with `-w FILE` (`.toml` or extensionless `Goosefile`) or disable discovery with `--no-workspace`. Remote SQL and the coordinator require explicit configuration. In-memory wire and FFI APIs (HTTP `/api/v1/query`, `/api/v1/jobs`, and embedded SDKs) also accept per-request stateless JSON workspace objects (`{...}`).

The optional version is the integer 1. A URI ending in .goose identifies a columnar working-set file: a single local file that opens read-only by default and does not provide concurrent multi-process write transactions. A local directory uses the directory catalog. Specify the type for other catalogs, including Iceberg warehouses. Storage catalogs default to read-only.

```toml
[auth.s3_lake]
type = "aws_chain"
scope = "s3://my-bucket/"
region = "us-east-1"

[defaults]
catalog = "lake"
read_only = false

[catalogs.raw]
uri = "./events"

[catalogs.lake]
type = "iceberg"
uri = "./warehouse"
read_only = false

[limits]
timeout = "30s"
max_scan = "2 GiB"

[tables.events]
uri = "./events.csv"
format = "csv"

[views.recent]
sql = '''
SELECT *
FROM events
LIMIT 10
'''

[profiles.prod.limits]
timeout = "2m"
max_scan = "10 GiB"

[profiles.prod.catalogs.lake]
type = "iceberg"
uri = "s3://my-bucket/warehouse"
auth = "s3_lake"
read_only = false
```

`[defaults]` declares only `catalog` and `read_only`; `[limits]` declares only `timeout` and `max_scan`. Engine execution settings (`stage_execution_mode`, `max_recursion_depth`, `max_inflight_reads`, and notebook cell input limits) belong in server/CLI configuration, per-job requests, or SQL `SET` statements rather than `Goosefile.toml`.

Put `include = ["base.toml"]` at the top of the file. Includes load in order, followed by this file and then the selected profile. Each relative path uses the directory of the file declaring it. Duplicate resource names are errors. Views require a single read-only query. Use explicit values in a pivot so validation can determine columns without running a discovery query.

```sh
goose workspace init
goose workspace check
goose workspace plan --profile prod --format json
goose workspace diff base.toml candidate.toml
goose workspace schema
```

Initialization preserves existing files. The default check and plan operate offline. Reference credentials under `[auth.*]` using IAM roles (`aws_chain`), an environment variable, or a file in a trusted configuration; in server `Goosefile` files, set `internal = true` on `[auth.*]` (including `aws_chain`) to restrict operator credentials to server-declared catalogs and managed shuffle. See [Data sources](../guide/data-sources.md). An HTTP job accepts a resolved workspace object or text. Remote submissions cannot include host files, environment references, local paths or unresolved profiles.

## Read local and remote catalogs in one session

Declare the coordinator base URL directly under the remote catalog and reference an optional `bearer` or `oauth2` entry under `[auth.*]`. Remote catalogs require an explicit workspace (`-w FILE`).

```toml
[auth.sg_token]
type = "bearer"
token.env = "GOOSE_SG_TOKEN"

[catalogs.prod]
type = "remote"
endpoint = "https://goose-sg.example.com"
auth = "sg_token"
```

Remote catalogs default to read-only. Set `read_only = false` under `[catalogs.prod]` to forward writes. Every source and target must use the same remote endpoint and auth profile and explicitly allow writes. The session, workspace and coordinator can still refuse them. Statements that mix local and remote data, including `COPY` between files and remote tables, are rejected.

## Use a retained job result as a table

A local table URI of the form `job:<ref>` reads a remote job result from the client cache. The reference accepts a job ID, `<connection>:<job_id>`, `@last` or `@<tag>` as printed by `goose sql --detach`. A cache miss downloads the result once through the job's connection. Later sessions read the cached file without contacting the coordinator.

```toml
[tables.summary]
uri = "job:@nightly"
```

## Inspect field origins and read access

Catalogs, tables and views accept an optional `description` for business definitions and caveats. Local paths with no extension or a trailing slash infer a directory. Use `archive.2026/` or an explicit type for a directory with a suffix. Declare individual data files under `tables`.

`plan --format json` prints the resolved configuration with an additional `sources` map. The `sources` map uses JSON pointers such as `/catalogs/raw/uri` to identify the declaring file, profile, inference or default. Credential references retain the variable name or file path. Literal credentials are masked.

`goose workspace check Goosefile.toml --online` resolves credentials, opens tables, binds views and lists catalog contents. For remote compute, specify the file explicitly to test access to the configured coordinator's job list. This read-only check cannot establish write access.

## Save a session

In the local REPL, enter the following commands.

```text
ATTACH './events' AS raw;
USE raw;
CREATE VIEW recent AS SELECT * FROM raw.events LIMIT 10;
.workspace save snapshot.toml
```

Omitting the destination saves to `Goosefile.toml` (rendering multi-line `views.*.sql` as TOML multiline literal strings `'''...'''` when possible). Outside the REPL, use `goose workspace save snapshot.toml -w base.toml --profile prod -c "USE raw"`. Repeat `-c` for additional session declarations. Export never executes queries, copies data or persists temporary tables. It rejects existing destinations and literal credentials. Use environment or file references instead.
