# Iceberg interoperability tests

These tests write Apache Iceberg tables with one engine and read them with the other. [PyIceberg](https://py.iceberg.apache.org/), the Python implementation of the Apache Iceberg project, is the reference. Rows, schemas, partition values and snapshot lineage must match exactly.

| File | Scope |
| --- | --- |
| `test_pyiceberg_writes.py` | PyIceberg writes and GooseDB reads: types, NULLs, nested values, partition pruning, time travel, schema and partition evolution, deletes |
| `test_goosedb_writes.py` | GooseDB writes v2 and v3 tables and PyIceberg reads: `CREATE TABLE`, `INSERT`, `CREATE OR REPLACE`, partitions, `OPTIMIZE`, deletion vectors |
| `test_rest_catalog.py` | Both engines write the same tables through an Iceberg REST catalog |

## Run the tests

Run these commands from the repository root. The suite needs no Docker or network access after installation.

```sh
cargo build --locked -p goose-dataframe
uv venv .venv
uv pip install --python .venv/bin/python -r python/tests/iceberg_interop/requirements.txt ./python
.venv/bin/python -m pytest -ra python/tests/iceberg_interop
```

By default the REST tests start `rest_catalog.py`, a loopback server that applies commits with PyIceberg. PyIceberg cannot apply v3 commits, so the v3 cases are skipped there.

## Use the Apache Iceberg REST server

Set `ICEBERG_REST_URI` to run the REST tests, including v3, against another server. The server and both engines must reach the warehouse at the same path. This example uses the Apache Iceberg test image with a shared directory:

```sh
warehouse=$(mktemp -d)
docker run --detach --rm --name iceberg-rest --publish 127.0.0.1:8181:8181 \
  --user "$(id -u):$(id -g)" --volume /etc/passwd:/etc/passwd:ro \
  --volume "$warehouse:$warehouse" --env CATALOG_WAREHOUSE="$warehouse" \
  --env CATALOG_URI="jdbc:sqlite:/tmp/iceberg_catalog.db?journal_mode=WAL" \
  apache/iceberg-rest-fixture:1.10.1
ICEBERG_REST_URI=http://127.0.0.1:8181 \
  .venv/bin/python -m pytest -ra python/tests/iceberg_interop/test_rest_catalog.py
docker stop iceberg-rest
```

## Known gaps

Each known incompatibility is a strict `xfail` that states its cause. When a fix lands, the test reports `XPASS(strict)` and fails, so remove its marker in the same change.
