The input is GooseDB's deterministic `sample://tpch?sf=0.01` dataset. The GooseDB SQL procedure `dbgen` exports that sample to Parquet. Its generator at commit `f2eedb4c` is `crates/goose-io/src/sample/tpch.rs`, SHA-256 `c97b49c648bf3faf85ec1512a3c4404b41043454189efedfcf46e0caccce21c7`. DuckDB 1.4.3 reads those exported rows and evaluates the SQL independently.

To reproduce from the repository root with a fresh output directory, run

```sh
cargo run --locked --bin goose -- sql -c "CALL load_sample('tpch', 0.01, format='parquet', location='./reference_input')"
python3 -m venv /tmp/goose-tpch-reference
/tmp/goose-tpch-reference/bin/pip install duckdb==1.4.3
/tmp/goose-tpch-reference/bin/python - <<'PY'
from pathlib import Path
import duckdb
import json

db = duckdb.connect()
data = Path('reference_input')
for table in ('region', 'nation', 'part', 'partsupp', 'supplier', 'customer', 'orders', 'lineitem'):
    paths = sorted(data.glob(f'{table}.parquet')) or sorted((data / table).rglob('*.parquet'))
    db.read_parquet(list(map(str, paths))).create_view(table)
cases = Path('crates/goose-control/tests/it/subqueries')
results = {q.stem: db.execute(q.read_text()).fetchall() for q in sorted(Path('crates/goose-io/src/sample/tpch_sql').glob('q*.sql'))}
assert json.loads(json.dumps(results, default=str)) == json.loads((cases / 'sf001-reference.json').read_text())
PY
```
