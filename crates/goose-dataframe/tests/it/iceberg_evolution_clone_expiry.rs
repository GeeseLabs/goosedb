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

use std::path::Path;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::ScalarValue::Int32;
use goose_ir::ScalarValue::Int64;
use goose_ir::ScalarValue::Null;
use goose_ir::variant::json::json_leaf;
use goose_lakehouse::IcebergTableMetadata;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::iceberg::expire_snapshots;
use goose_lakehouse::iceberg::metadata::find_latest_metadata_file_with_version;
use goose_session::SessionContext;

use crate::query_rows;

fn snapshot(path: &Path) -> i64 {
    IcebergTableMetadata::load_from_table_dir(path)
        .unwrap()
        .current_snapshot_id
        .unwrap()
}

fn lineage(path: &Path) -> Vec<Vec<ScalarValue>> {
    let source = IcebergTableSource::open("lineage", path, None)
        .unwrap()
        .with_row_locator_and_lineage_columns("file_path", "pos", "rid")
        .unwrap();
    let mut ctx = SessionContext::new();
    ctx.register_table("lineage", Arc::new(source));
    query_rows(&ctx, "SELECT id, rid FROM lineage ORDER BY id")
}

#[test]
fn historical_schema_and_partition_layout_survive_clone_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("src");
    let dst = dir.path().join("dst");
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE src (id BIGINT, qty INT) LOCATION '{}' WITH (FORMAT_VERSION = 3);
         INSERT INTO src VALUES (1, 10)",
        src.display()
    ))
    .unwrap();
    let original = snapshot(&src);
    ctx.execute_etl_sql(
        "ALTER TABLE src ADD COLUMN region BIGINT;
         ALTER TABLE src RENAME COLUMN qty TO amount;
         ALTER TABLE src ALTER COLUMN amount TYPE BIGINT;
         ALTER TABLE src ADD PARTITION FIELD region;
         INSERT INTO src VALUES (2, 3000000000, 7)",
    )
    .unwrap();
    let evolved = snapshot(&src);
    let files = query_rows(
        &ctx,
        "SELECT file_path FROM iceberg_files('src') ORDER BY file_path",
    );
    ctx.execute_etl_sql("INSERT INTO src VALUES (3, 30, 8)")
        .unwrap();

    // SQL reads named references but has no CREATE BRANCH/TAG. Supply external Iceberg refs.
    let (_, file) = find_latest_metadata_file_with_version(&src.join("metadata")).unwrap();
    let metadata = std::fs::read_to_string(&file).unwrap();
    let old = json_leaf(&metadata, &["refs".into()]).unwrap().unwrap();
    let refs = format!(
        r#"{{"main":{{"type":"branch","snapshot-id":{}}},
             "initial":{{"type":"tag","snapshot-id":{original}}},
             "review":{{"type":"branch","snapshot-id":{evolved}}}}}"#,
        snapshot(&src)
    );
    std::fs::write(file, metadata.replacen(old, &refs, 1)).unwrap();
    ctx.register_iceberg("src", &src, None).unwrap();
    for selector in [format!("VERSION => {original}"), "TAG => 'initial'".into()] {
        assert_eq!(
            query_rows(&ctx, &format!("SELECT id, qty FROM src AT ({selector})")),
            [[Int64(1), Int32(10)]]
        );
    }
    let rows = [
        [Int64(1), Int64(10), Null(DataType::Int64)],
        [Int64(2), Int64(3_000_000_000), Int64(7)],
    ];
    assert_eq!(
        query_rows(
            &ctx,
            "SELECT id, amount, region FROM src AT (BRANCH => 'review') ORDER BY id"
        ),
        rows
    );
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE dst CLONE src AT (BRANCH => 'review') LOCATION '{}'",
        dst.display()
    ))
    .unwrap();
    assert_eq!(query_rows(&ctx, "SELECT * FROM dst ORDER BY id"), rows);
    assert_eq!(
        query_rows(
            &ctx,
            "SELECT file_path FROM iceberg_files('dst') ORDER BY file_path"
        ),
        files
    );
    assert_eq!(
        query_rows(
            &ctx,
            "SELECT COUNT(DISTINCT spec_id) FROM iceberg_files('dst')"
        ),
        [[Int64(2)]]
    );
    let cloned = snapshot(&dst);
    let before = lineage(&dst);
    ctx.execute_etl_sql("INSERT INTO dst VALUES (4, 40, 7)")
        .unwrap();
    let after = lineage(&dst);
    assert_eq!(after.len(), 3);
    assert_eq!(&after[..2], before);
    assert_ne!(before[0][1], before[1][1]);
    assert!(after.iter().all(|row| matches!(row[1], Int64(_))));
    assert!(before.iter().all(|row| row[1] != after[2][1]));

    // Expire snapshots on both the clone and the source; the source retention tag must protect
    // shared files still referenced by the clone.
    assert_eq!(
        expire_snapshots(&dst, 1, None).unwrap().snapshots_expired,
        1
    );
    expire_snapshots(&src, 1, None).unwrap();
    ctx.register_iceberg("dst", &dst, None).unwrap();
    ctx.register_iceberg("src", &src, None).unwrap();
    let err = ctx
        .execute_etl_sql(&format!("SELECT * FROM dst AT (VERSION => {cloned})"))
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");
    assert_eq!(lineage(&dst), after);
    assert_eq!(
        query_rows(&ctx, "SELECT id, qty FROM src AT (TAG => 'initial')"),
        [[Int64(1), Int32(10)]]
    );
    for (name, last) in [("src", [3, 30, 8]), ("dst", [4, 40, 7])] {
        let mut expected = rows.to_vec();
        expected.push(last.map(Int64));
        assert_eq!(
            query_rows(&ctx, &format!("SELECT * FROM {name} ORDER BY id")),
            expected
        );
    }
}
