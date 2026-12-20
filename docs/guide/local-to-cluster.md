---
title: Run the same SQL near your data
description: Route a catalog to a coordinator, resume a job in a new Python process and bring just two rows back to your laptop.
---

# Run the same SQL near your data

Query five rows in Python, then send the same SQL to a coordinator. Quit Python, fetch just two rows in a new process and keep working on the full result remotely.

This walkthrough uses two processes on one machine, each with its own sample catalog. In a deployment, run the coordinator where it can read the data directly. Your client needs the catalog name and access to the service. The source files stay in place.

## 1. Set up the server catalog

Catalog routing and job recovery use the current source tree. Open two terminals at the root of the same checkout with Rust 1.98+ and Python 3.10+. The example uses the Python bindings in this checkout and needs no Docker or third-party Python packages.

In **terminal one**, build the CLI and native library. The coordinator mounts the built-in sample as `prod` and listens only on loopback. Wait for it to start and leave it running. If you have an older release build, set `GOOSE_LIB_PATH` in terminal two to the newly built library under `target/debug`.

```sh
cargo build --locked -p goose-cli -p goose-dataframe
server_dir=$(mktemp -d)
printf '[catalogs.prod]\ntype="sample"\ndataset="tpch"\n' > "$server_dir/Goosefile"
target/debug/goose serve -w "$server_dir/Goosefile" --http 127.0.0.1:8080
```

## 2. Switch the client catalog

In **terminal two**, use the Python package from this checkout and start in an empty directory. The client `Goosefile` points `prod` directly at the coordinator `endpoint`.

```sh
export PATH="$PWD/target/debug:$PATH"
export PYTHONPATH="$PWD/python/src"
cd "$(mktemp -d)"
printf '[catalogs.prod]\ntype="remote"\nendpoint="http://127.0.0.1:8080"\n' > Goosefile
```

In the same terminal, run the following block. The first connection mounts the sample directly. The second reads the client `Goosefile`. Both use the same `query` variable.

```sh
python3 - <<'PY'
import json
from pathlib import Path
import pygoose

query = "SELECT r_regionkey AS k FROM prod.region ORDER BY k"
with pygoose.connect(workspace='[catalogs.prod]\ntype="sample"\ndataset="tpch"') as db:
    print(db.sql(query).fetchall())

with pygoose.connect(workspace="Goosefile", compute={"http://127.0.0.1:8080": "http://127.0.0.1:8080"}) as db:
    for sql in ["SELECT 1", query]:
        print(db.sql("EXPLAIN PLACEMENT " + sql).fetchone()[0])
    job = db.submit(query)
    Path("job.json").write_text(json.dumps(job.reference))
PY
```

The first line should be `[(0,), (1,), (2,), (3,), (4,)]`. The next two lines show where the client would send each statement, before execution.

| Statement | `EXPLAIN PLACEMENT` output | Destination |
| --- | --- | --- |
| `SELECT 1` | `{"endpoint":null}` | This Python process |
| Read `prod.region` | `{"endpoint":"http://127.0.0.1:8080","workspace":{...}}` | The coordinator at `http://127.0.0.1:8080` |

Use `sql()` to stream a result or `submit()` to let the coordinator retain it. Python has now exited. The only job data in `job.json` is a pair of IDs for the job and its coordinator.

## 3. Fetch two rows in a new process

Run a second Python process in the same directory in terminal two.

```sh
python3 - <<'PY'
import json
from pathlib import Path
import pygoose

ref = json.loads(Path("job.json").read_text())
with pygoose.connect(workspace="Goosefile", compute={"http://127.0.0.1:8080": "http://127.0.0.1:8080"}) as db:
    job = db.resume("http://127.0.0.1:8080", **ref)
    job.wait(timeout=30)
    print(job.routing_mode, job.routing_reason, job.needed_workers)
    db.register("page", job.preview(2, offset=1))
    print(db.sql("SELECT sum(k) FROM page").fetchone())
    print(job.sql("SELECT count(*) FROM prior").fetchone())
PY
```

| Output | What happened |
| --- | --- |
| `LocalScaleUp below_threshold 0` | The remote coordinator ran this small query itself with zero workers. |
| `(3,)` | The client skipped the first row, registered values 1 and 2 as a local table and added them. |
| `(5,)` | The coordinator counted all five rows of the retained result through `prior`. |

To resume, you need access to the original coordinator under an authorized identity while it still holds the result. Route follow-up requests to that instance behind a load balancer. The reference expires when the result is evicted or the coordinator restarts.

## 4. Submit the same query from the CLI

Keep the client `Goosefile` in terminal two. Because the remote catalog carries its own `endpoint`, `goose sql` needs no separate client config file. The detached command prints the job ID; pass the same endpoint (or a named `[connection.<name>]` alias in your personal CLI config) to inspect the job and fetch the result.

```sh
query='SELECT r_regionkey AS k FROM prod.region ORDER BY k'
goose sql -w Goosefile -c "EXPLAIN PLACEMENT $query"
job_id=$(goose sql -w Goosefile --detach -c "$query")
goose job --endpoint http://127.0.0.1:8080 wait "$job_id" |
  python3 -c 'import json, sys; j = json.load(sys.stdin); print(j["progress"]["routing_reason"], j["needed_workers"])'
goose job --endpoint http://127.0.0.1:8080 result "$job_id" --format jsonl
```

The last command prints five JSON lines. Press Ctrl+C in terminal one to stop the server. Close terminal two to leave the temporary environment.

## Use your own data

- Mount your Iceberg catalog or object storage in the server [Goosefile](../reference/workspace-dsl.md) and grant it read access. Reuse the SQL when table and column names match. Files on the client stay on the client.
- Configure [HTTPS and authentication](./cluster/security-and-deployment.md). In `Goosefile`, attach a `[auth.<name>]` (`type = "bearer"` or `type = "oauth2"`) entry to the remote catalog; in Python, pass an authenticated connection to [`compute`](./embed/python.md); for personal CLI `goose job --connection <name>` aliases, add `token_file` under `[connection.<name>]`.
- A remote statement must use a single compute target (same `endpoint` and `auth`). The client rejects statements that mix local and remote tables or span targets. Remote catalogs default to `read_only = true` as a client safety rail; set `read_only = false` on the remote catalog entry to forward writes to the coordinator (subject to server `query:write` and `write_roles`). To join with local data, fetch the rows you need explicitly as in step 3.
- To see workers start, run `python3 scripts/verify-provisioning.py` from the repository root. This [local scaling test](./cluster/coordinator-and-workers.md) starts its own services and checks that the worker count goes from zero to two and back to zero.
