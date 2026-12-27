// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::any::Any;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Once;

use goose_dataframe::SessionContext;
use goose_io::MemoryTableSource;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue::Int64;
use goose_ir::Schema;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::ScanPlanRequest;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;

use crate::parquet_fixture::rows_from_columns;
use crate::query_rows;

// Pause the SQL input at its first read, after the target snapshot has been selected.
// A retry can read the same keys again without scheduling a second competing commit.
struct Keys {
    data: MemoryTableSource,
    once: Once,
    target: PathBuf,
    competing: &'static str,
}

impl TableSource for Keys {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.data.name()
    }

    fn schema(&self) -> &Schema {
        self.data.schema()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.data.estimated_size_bytes()
    }

    fn plan_morsels(
        &self,
        request: ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.data.plan_morsels(request)
    }

    fn read_morsel(&self, morsel: &IoMorsel, size: usize) -> exn::Result<Vec<RowVector>, IoError> {
        self.once.call_once(|| {
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    session(&self.target)
                        .execute_etl_sql(self.competing)
                        .unwrap();
                });
            })
        });
        self.data.read_morsel(morsel, size)
    }
}

fn session(path: &Path) -> SessionContext {
    let mut ctx = SessionContext::new();
    ctx.register_iceberg("items", path, None).unwrap();
    ctx
}

#[test]
fn concurrent_sql_retries_rewrites_but_rejects_overlapping_updates() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("items");
    SessionContext::new()
        .execute_etl_sql(&format!(
            "CREATE TABLE items (id BIGINT, v BIGINT) LOCATION '{}' WITH (FORMAT_VERSION = 3);
             INSERT INTO items VALUES (1, 10), (2, 20);
             INSERT INTO items VALUES (3, 30)",
            path.display()
        ))
        .unwrap();

    let run = |sql: &str, keys: &[i64], competing: &'static str| {
        let mut ctx = session(&path);
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let ids = keys.iter().copied().map(Int64).collect::<Vec<_>>();
        let batch = rows_from_columns(&schema, &[&ids]);
        let input = Arc::new(Keys {
            data: MemoryTableSource::new("delta", schema, vec![batch]),
            once: Once::new(),
            target: path.clone(),
            competing,
        });
        ctx.register_table("delta", input);
        ctx.execute_etl_sql(sql)
    };
    let optimize = "OPTIMIZE TABLE items WITH (DATA, FORCE)";
    let update = "UPDATE items SET v = v + 1 FROM delta WHERE items.id = delta.id";
    for (sql, keys) in [
        ("INSERT INTO items SELECT id, id * 10 FROM delta", &[4][..]),
        ("DELETE FROM items WHERE id IN (SELECT id FROM delta)", &[2]),
        (update, &[1]),
        (
            "MERGE INTO items t USING delta s ON t.id = s.id
             WHEN MATCHED THEN UPDATE SET v = t.v + 7
             WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, 50)",
            &[3, 5],
        ),
    ] {
        run(sql, keys, optimize).unwrap();
    }
    let verify = |first| {
        let ctx = session(&path);
        let expected = [[1, first], [3, 37], [4, 40], [5, 50]];
        let checksum = expected.iter().map(|[id, v]| id * v).sum();
        assert_eq!(
            query_rows(&ctx, "SELECT id, v FROM items ORDER BY id, v"),
            expected.map(|row| row.map(Int64))
        );
        assert_eq!(
            query_rows(&ctx, "SELECT COUNT(*), SUM(id * v) FROM items"),
            [[Int64(4), Int64(checksum)]]
        );
    };
    verify(11);
    let err = run(update, &[1], "UPDATE items SET v = v + 100 WHERE id = 1").unwrap_err();
    assert_eq!(err.code, ErrorCode::CasConflict, "{err}");
    verify(111);
    // Two seed appends, four rewrites, four successful statements and one conflict winner.
    assert_eq!(
        query_rows(
            &session(&path),
            "SELECT COUNT(*), COUNT(*) FILTER (WHERE operation = 'replace') FROM iceberg_snapshots('items')"
        ),
        [[Int64(11), Int64(4)]]
    );
}
