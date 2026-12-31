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

//! Dirty-Upstream Golden Corpus for open-storage dataset interoperability (`#1205`, `#1206`).
//!
//! Covers end-to-end SQL workflows (`SELECT` with partition pruning, `DESCRIBE`, `REGISTER TABLE`,
//! `INSERT INTO`, `INSERT OVERWRITE`, `COPY ... TO ... WITH (APPEND TRUE)`, `DROP TABLE PURGE`,
//! and `ARRAY(...)`) against real-world dirty directory trees and Parquet layouts produced by
//! external engines.

use std::fs;
use std::path::Path;
use std::path::PathBuf;

use goose_io::ParquetTableSource;
use goose_io::test_utils::dirty_parquet;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::workspace::TrustPosture;
use goose_lakehouse::workspace::WorkspaceSpec;
use goose_session::SessionContext;
use goose_session::SqlOutput;
use goose_vector::TableSource;

fn query_output(ctx: &mut SessionContext, sql: &str) -> (Schema, Vec<Vec<ScalarValue>>) {
    let SqlOutput::Rows {
        batches, schema, ..
    } = ctx
        .execute_etl_sql(sql)
        .unwrap_or_else(|err| panic!("SQL failed: {sql}\nerror: {err}"))
    else {
        panic!("Expected row output for SQL: {sql}");
    };
    let mut rows = Vec::new();
    for batch in &batches {
        for r in 0..batch.num_rows {
            rows.push(batch.get_row(r));
        }
    }
    (schema, rows)
}

fn query_rows(ctx: &mut SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    query_output(ctx, sql).1
}

fn escaped_path(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "\\\\")
}

fn cas_session(warehouse: &Path) -> SessionContext {
    let mut ctx = SessionContext::new();
    let toml = format!(
        "version = 1\n[catalogs.lake]\ntype = \"cas\"\nuri = \"{}\"\nread_only = false\n",
        escaped_path(warehouse)
    );
    let spec = WorkspaceSpec::parse(&toml).unwrap();
    ctx.apply_workspace(&spec, TrustPosture::TrustedHost)
        .unwrap();
    ctx
}

fn write_parquet_via_sql(path: &Path, select_sql: &str) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    // Write to a temporary single file outside any Hive-shaped parent and move into place so the
    // test fixture can deterministically construct arbitrary dirty directory layouts.
    let tmp_dir = tempfile::tempdir().unwrap();
    let staged = tmp_dir.path().join("staged.parquet");
    SessionContext::new()
        .execute_etl_sql(&format!(
            "COPY ({select_sql}) TO '{}' WITH (FORMAT PARQUET, OVERWRITE TRUE)",
            staged.display()
        ))
        .unwrap();
    fs::copy(&staged, path).unwrap();
}

fn collect_lock_files(root: &Path) -> Vec<PathBuf> {
    let mut locks = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if ft.is_dir() {
                stack.push(path);
            } else if name.ends_with(".lock") || name.starts_with(".goose-lock-") {
                locks.push(path);
            }
        }
    }
    locks
}

/// Collects residual lock files belonging to dropped tables (everything outside live catalog
/// root metadata and live namespace metadata locks).
fn collect_table_lock_files(root: &Path) -> Vec<PathBuf> {
    collect_lock_files(root)
        .into_iter()
        .filter(|path| {
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            name != ".catalog_meta.json.lock" && name != "._namespace.json.lock"
        })
        .collect()
}

fn plant_benign_upstream_sidecars(root: &Path) {
    fs::write(root.join("_SUCCESS"), b"").unwrap();
    fs::write(root.join("._SUCCESS.crc"), b"crc").unwrap();
    fs::write(root.join(".part-00000.parquet.crc"), b"crc").unwrap();
    fs::write(root.join("_metadata"), b"parquet-mr-meta").unwrap();
    fs::write(root.join("_common_metadata"), b"parquet-mr-common").unwrap();
    fs::write(root.join("_committed_20260101"), b"{}").unwrap();
    fs::write(root.join("_started_20260101"), b"").unwrap();
    fs::create_dir_all(root.join("_temporary/0/task_0")).unwrap();
    fs::write(
        root.join("_temporary/0/task_0/part-tmp.parquet"),
        b"partial",
    )
    .unwrap();
    fs::write(root.join("part-99999.parquet._COPYING_"), b"in-flight").unwrap();
    fs::write(root.join("p=A_$folder$"), b"").unwrap();
    fs::write(root.join(".DS_Store"), b"mac").unwrap();
    fs::write(root.join("._part-00000.parquet"), b"appledouble").unwrap();
}

#[test]
fn golden_dirty_sidecars_coexist_on_read_overwrite_and_purge_while_foreign_control_dirs_fail_closed()
 {
    let tmp = tempfile::tempdir().unwrap();
    let wh = tmp.path().join("lake");
    fs::create_dir_all(&wh).unwrap();

    // 1. Build a dirty external PathOnlyHive dataset full of upstream sidecars.
    let ext_dir = wh.join("ext_dirty_events");
    write_parquet_via_sql(
        &ext_dir.join("p=A/part-00000.parquet"),
        "SELECT 1::BIGINT AS id",
    );
    write_parquet_via_sql(
        &ext_dir.join("p=B/part-00001.parquet"),
        "SELECT 2::BIGINT AS id",
    );
    plant_benign_upstream_sidecars(&ext_dir);
    fs::write(ext_dir.join("p=A/._SUCCESS.crc"), b"crc").unwrap();

    let mut ctx = cas_session(&wh);
    ctx.execute_etl_sql("CREATE SCHEMA lake.s").unwrap();
    ctx.execute_etl_sql(&format!(
        "REGISTER TABLE lake.s.events USING parquet LOCATION '{}'",
        ext_dir.display()
    ))
    .unwrap();

    // SELECT + partition pruning ignores every benign sidecar.
    assert_eq!(
        query_rows(&mut ctx, "SELECT id, p FROM lake.s.events ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("A".into())],
            vec![ScalarValue::Int64(2), ScalarValue::Utf8("B".into())],
        ]
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            "SELECT id, p FROM lake.s.events WHERE p = 'B' ORDER BY id"
        ),
        vec![vec![ScalarValue::Int64(2), ScalarValue::Utf8("B".into())]]
    );

    // DESCRIBE shows p as partition_key = true.
    let desc = query_rows(&mut ctx, "DESCRIBE lake.s.events");
    assert_eq!(
        desc,
        vec![
            vec![
                ScalarValue::Utf8("id".into()),
                ScalarValue::Utf8("BIGINT".into()),
                ScalarValue::Boolean(false),
                ScalarValue::Boolean(false),
            ],
            vec![
                ScalarValue::Utf8("p".into()),
                ScalarValue::Utf8("VARCHAR".into()),
                ScalarValue::Boolean(false),
                ScalarValue::Boolean(true),
            ],
        ]
    );

    // INSERT INTO appends cleanly into PathOnlyHive without schema corruption error.
    ctx.execute_etl_sql("INSERT INTO lake.s.events VALUES (3, 'C')")
        .unwrap();
    assert_eq!(
        query_rows(&mut ctx, "SELECT id, p FROM lake.s.events ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("A".into())],
            vec![ScalarValue::Int64(2), ScalarValue::Utf8("B".into())],
            vec![ScalarValue::Int64(3), ScalarValue::Utf8("C".into())],
        ]
    );
    // Appended part under p=C/ preserves PathOnlyHive physical schema (id only).
    let appended_parts: Vec<PathBuf> = fs::read_dir(ext_dir.join("p=C"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
        .collect();
    assert_eq!(appended_parts.len(), 1);
    let appended_src = ParquetTableSource::open("part_c", appended_parts).unwrap();
    assert_eq!(
        appended_src
            .schema()
            .fields()
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        vec!["id"]
    );

    // Schema mismatch on APPEND reports TypeMismatch (never DataCorruption).
    let bad_append = ctx
        .execute_etl_sql(&format!(
            "COPY (SELECT 'wrong'::VARCHAR AS id, 'D'::VARCHAR AS p) TO '{}' WITH (FORMAT PARQUET, APPEND TRUE)",
            ext_dir.display()
        ))
        .unwrap_err();
    assert_eq!(bad_append.code, ErrorCode::TypeMismatch, "{bad_append}");

    // INSERT OVERWRITE succeeds despite Spark/Hadoop benign sidecars, sweeps them, and keeps p=*/.
    ctx.execute_etl_sql("INSERT OVERWRITE lake.s.events SELECT 10::BIGINT AS id, 'Z' AS p")
        .unwrap();
    assert!(!ext_dir.join("_SUCCESS").exists());
    assert!(!ext_dir.join("._SUCCESS.crc").exists());
    assert!(!ext_dir.join("_temporary").exists());
    assert!(ext_dir.join("p=Z").is_dir());
    assert_eq!(
        query_rows(&mut ctx, "SELECT id, p FROM lake.s.events"),
        vec![vec![ScalarValue::Int64(10), ScalarValue::Utf8("Z".into())]]
    );
    // Cross-session DESCRIBE still reports partition_key = true after INSERT OVERWRITE.
    let mut fresh = cas_session(&wh);
    let desc_after = query_rows(&mut fresh, "DESCRIBE lake.s.events");
    assert_eq!(desc_after[1][3], ScalarValue::Boolean(true));

    // DROP TABLE ... PURGE removes the dataset and leaves ZERO residual table-owned .lock files.
    fresh
        .execute_etl_sql("DROP TABLE lake.s.events PURGE")
        .unwrap();
    assert!(!ext_dir.exists());
    assert!(
        collect_table_lock_files(&wh).is_empty(),
        "residual table lock files after PURGE: {:?}",
        collect_table_lock_files(&wh)
    );

    // Non-empty `$folder$` file must fail closed on overwrite (`G03`).
    let nonempty_folder_dir = wh.join("nonempty_folder_marker");
    write_parquet_via_sql(
        &nonempty_folder_dir.join("p=A/part-00000.parquet"),
        "SELECT 1::BIGINT AS id",
    );
    fs::write(nonempty_folder_dir.join("p=A_$folder$"), b"not-empty").unwrap();
    let err = fresh
        .execute_etl_sql(&format!(
            "COPY (SELECT 9::BIGINT AS id, 'X' AS p) TO '{}' WITH (FORMAT PARQUET, PARTITION_BY (p), OVERWRITE TRUE)",
            nonempty_folder_dir.display()
        ))
        .unwrap_err();
    assert_eq!(
        err.code,
        ErrorCode::CasConflict,
        "non-empty $folder$: {err}"
    );
    assert_eq!(
        fs::read(nonempty_folder_dir.join("p=A_$folder$")).unwrap(),
        b"not-empty"
    );

    // 2. Negative golden tests: foreign table-format control directories MUST fail closed!
    for control in ["_delta_log", ".hoodie", "_spark_metadata", ".git"] {
        let foreign_dir = wh.join(format!(
            "foreign_{}",
            control.trim_start_matches(['.', '_'])
        ));
        write_parquet_via_sql(
            &foreign_dir.join("p=A/part-00000.parquet"),
            "SELECT 1::BIGINT AS id",
        );
        let control_dir = foreign_dir.join(control);
        fs::create_dir_all(&control_dir).unwrap();
        let sentinel = control_dir.join("sentinel.json");
        fs::write(&sentinel, b"{\"commit\":1}").unwrap();

        let err = fresh
            .execute_etl_sql(&format!(
                "COPY (SELECT 9::BIGINT AS id, 'X' AS p) TO '{}' WITH (FORMAT PARQUET, PARTITION_BY (p), OVERWRITE TRUE)",
                foreign_dir.display()
            ))
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::CasConflict, "{control}: {err}");
        assert!(
            sentinel.is_file(),
            "{control} sentinel must remain untouched after failed overwrite"
        );
    }
}

#[test]
fn golden_dirty_hive_encodings_underscore_keys_null_roundtrip_escapes_mixed_case_and_empty_parts() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();

    // 1. Underscore-prefixed partition keys (`_dt`, `_tenant`), `__HIVE_DEFAULT_PARTITION__`,
    //    special escaped characters (%20, %3A, %2F, %3D, %25, %09, UTF-8), and a 0-row empty part.
    let dir = root.join("dirty_hive");
    write_parquet_via_sql(
        &dir.join(
            "_dt=2026-01-01/_tenant=org%2Fsub%3D1%2520%3A%09%E5%8C%97%E4%BA%AC/part-0.parquet",
        ),
        "SELECT 1::BIGINT AS id",
    );
    write_parquet_via_sql(
        &dir.join("_dt=2026-01-02/_tenant=__HIVE_DEFAULT_PARTITION__/part-1.parquet"),
        "SELECT 2::BIGINT AS id",
    );
    // Literal "__HIVE_DEFAULT_PARTITION__" encoded with %5F must stay a non-null string.
    write_parquet_via_sql(
        &dir.join("_dt=2026-01-03/_tenant=%5F_HIVE_DEFAULT_PARTITION__/part-2.parquet"),
        "SELECT 3::BIGINT AS id",
    );
    // 0-row empty part file under its own partition.
    write_parquet_via_sql(
        &dir.join("_dt=2026-01-04/_tenant=empty_part/part-empty.parquet"),
        "SELECT 0::BIGINT AS id WHERE false",
    );

    let mut ctx = SessionContext::new();
    let rows = query_rows(
        &mut ctx,
        &format!(
            "SELECT id, CAST(_dt AS VARCHAR), _tenant FROM read_parquet('{}') ORDER BY id",
            dir.display()
        ),
    );
    assert_eq!(
        rows,
        vec![
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Utf8("2026-01-01".into()),
                ScalarValue::Utf8("org/sub=1%20:\t北京".into()),
            ],
            vec![
                ScalarValue::Int64(2),
                ScalarValue::Utf8("2026-01-02".into()),
                ScalarValue::Null(DataType::Utf8),
            ],
            vec![
                ScalarValue::Int64(3),
                ScalarValue::Utf8("2026-01-03".into()),
                ScalarValue::Utf8("__HIVE_DEFAULT_PARTITION__".into()),
            ],
        ]
    );

    // Partition pruning on `_dt` and `_tenant IS NULL` / `IS NOT NULL`.
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id FROM read_parquet('{}') WHERE _tenant IS NULL",
                dir.display()
            ),
        ),
        vec![vec![ScalarValue::Int64(2)]]
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id FROM read_parquet('{}') WHERE _dt = DATE '2026-01-01'",
                dir.display()
            ),
        ),
        vec![vec![ScalarValue::Int64(1)]]
    );

    // 2. Cross-directory case-inconsistent partition keys (`Region=us`, `region=eu`, `REGION=ap`).
    let case_dir = root.join("mixed_case_keys");
    write_parquet_via_sql(
        &case_dir.join("Region=us/part-0.parquet"),
        "SELECT 1::BIGINT AS id",
    );
    write_parquet_via_sql(
        &case_dir.join("region=eu/part-1.parquet"),
        "SELECT 2::BIGINT AS id",
    );
    write_parquet_via_sql(
        &case_dir.join("REGION=ap/part-2.parquet"),
        "SELECT 3::BIGINT AS id",
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, region FROM read_parquet('{}') ORDER BY id",
                case_dir.display()
            ),
        ),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("us".into())],
            vec![ScalarValue::Int64(2), ScalarValue::Utf8("eu".into())],
            vec![ScalarValue::Int64(3), ScalarValue::Utf8("ap".into())],
        ]
    );
}

#[test]
fn golden_cross_file_dirty_schemas_mixed_hive_reordered_cols_int96_and_pandas_index() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut ctx = SessionContext::new();

    // 1. Mixed directory: PathOnlyHive file (only `id`) + InFileAndPath file (`id`, `p`) in the
    //    exact same directory. Both files must return exact `p` values and support `WHERE p = ...`.
    let mixed_dir = root.join("mixed_hive");
    write_parquet_via_sql(
        &mixed_dir.join("p=A/part-path-only.parquet"),
        "SELECT 1::BIGINT AS id",
    );
    write_parquet_via_sql(
        &mixed_dir.join("p=B/part-in-file.parquet"),
        "SELECT 2::BIGINT AS id, 'B'::VARCHAR AS p",
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, p FROM read_parquet('{}') ORDER BY id",
                mixed_dir.display()
            ),
        ),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("A".into())],
            vec![ScalarValue::Int64(2), ScalarValue::Utf8("B".into())],
        ]
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, p FROM read_parquet('{}') WHERE p = 'A'",
                mixed_dir.display()
            ),
        ),
        vec![vec![ScalarValue::Int64(1), ScalarValue::Utf8("A".into())]]
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, p FROM read_parquet('{}') WHERE p = 'B'",
                mixed_dir.display()
            ),
        ),
        vec![vec![ScalarValue::Int64(2), ScalarValue::Utf8("B".into())]]
    );

    // 2. Different part files with reordered columns (`(id, name, val)` vs `(val, id, name)`).
    let reorder_dir = root.join("reordered_cols");
    write_parquet_via_sql(
        &reorder_dir.join("part-00000.parquet"),
        "SELECT 1::BIGINT AS id, 'alpha'::VARCHAR AS name, 10::BIGINT AS val",
    );
    write_parquet_via_sql(
        &reorder_dir.join("part-00001.parquet"),
        "SELECT 20::BIGINT AS val, 2::BIGINT AS id, 'beta'::VARCHAR AS name",
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, name, val FROM read_parquet('{}') ORDER BY id",
                reorder_dir.display()
            ),
        ),
        vec![
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Utf8("alpha".into()),
                ScalarValue::Int64(10),
            ],
            vec![
                ScalarValue::Int64(2),
                ScalarValue::Utf8("beta".into()),
                ScalarValue::Int64(20),
            ],
        ]
    );

    // 3. Legacy INT96 timestamp Parquet file (pre-1970, Unix epoch, post-1970, and NULL — `G28`).
    let int96_path = root.join("legacy_int96.parquet");
    let nanos_pre: u64 = 86_399_999_999_000;
    let nanos_post: u64 = 45_296_123_456_000;
    dirty_parquet::write_int96_timestamp_parquet_nullable(
        &int96_path,
        &[
            (1, Some((2_440_587, nanos_pre))),
            (2, Some((2_440_588, 0))),
            (3, Some((2_451_545, nanos_post))),
            (4, None),
        ],
    )
    .unwrap();
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, CAST(ts AS VARCHAR) FROM read_parquet('{}') ORDER BY id",
                int96_path.display()
            ),
        ),
        vec![
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Utf8("1969-12-31 23:59:59.999999".into()),
            ],
            vec![
                ScalarValue::Int64(2),
                ScalarValue::Utf8("1970-01-01 00:00:00".into()),
            ],
            vec![
                ScalarValue::Int64(3),
                ScalarValue::Utf8("2000-01-01 12:34:56.123456".into()),
            ],
            vec![ScalarValue::Int64(4), ScalarValue::Null(DataType::Utf8)],
        ]
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id FROM read_parquet('{}') WHERE ts < TIMESTAMP '1970-01-01 00:00:00'",
                int96_path.display()
            ),
        ),
        vec![vec![ScalarValue::Int64(1)]]
    );

    // 4. Pandas Parquet file with `__index_level_0__` + `.parq` sibling file (`G29`).
    let pandas_dir = root.join("pandas_and_parq");
    dirty_parquet::write_pandas_index_parquet(
        &pandas_dir.join("part-00000.snappy.parquet"),
        &[(10, "x", 100), (20, "y", 200)],
    )
    .unwrap();
    write_parquet_via_sql(
        &pandas_dir.join("export.parq"),
        "SELECT 30::BIGINT AS id, 'z'::VARCHAR AS label",
    );
    fs::write(pandas_dir.join("_SUCCESS"), b"").unwrap();
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, label, \"__index_level_0__\" FROM read_parquet('{}') ORDER BY id",
                pandas_dir.display()
            ),
        ),
        vec![
            vec![
                ScalarValue::Int64(10),
                ScalarValue::Utf8("x".into()),
                ScalarValue::Int64(100),
            ],
            vec![
                ScalarValue::Int64(20),
                ScalarValue::Utf8("y".into()),
                ScalarValue::Int64(200),
            ],
            vec![
                ScalarValue::Int64(30),
                ScalarValue::Utf8("z".into()),
                ScalarValue::Null(DataType::Int64),
            ],
        ]
    );

    // 5. All-null 0-entry RLE_DICTIONARY page (`G25`) + UNKNOWN null-only logical merge (`G27`)
    //    + lossless numeric widening (`INT32+INT64 -> BIGINT`, `FLOAT+DOUBLE -> DOUBLE`) &
    //    incompatible type rejection (`G26`).
    let dict_dir = root.join("all_null_dict");
    dirty_parquet::write_all_null_dict_parquet(&dict_dir.join("part-0.parquet"), &[1, 2]).unwrap();
    write_parquet_via_sql(
        &dict_dir.join("part-1.parquet"),
        "SELECT 3::INT AS id, 'ok'::VARCHAR AS tag",
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, tag FROM read_parquet('{}') ORDER BY id",
                dict_dir.display()
            ),
        ),
        vec![
            vec![ScalarValue::Int32(1), ScalarValue::Null(DataType::Utf8)],
            vec![ScalarValue::Int32(2), ScalarValue::Null(DataType::Utf8)],
            vec![ScalarValue::Int32(3), ScalarValue::Utf8("ok".into())],
        ]
    );

    let unknown_dir = root.join("unknown_logical");
    dirty_parquet::write_unknown_null_logical_parquet(&unknown_dir.join("part-0.parquet"), &[1, 2])
        .unwrap();
    write_parquet_via_sql(
        &unknown_dir.join("part-1.parquet"),
        "SELECT 3::INT AS id, 'three'::VARCHAR AS label, 300::BIGINT AS total",
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, label, total FROM read_parquet('{}') ORDER BY id",
                unknown_dir.display()
            ),
        ),
        vec![
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Null(DataType::Int64),
            ],
            vec![
                ScalarValue::Int32(2),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Null(DataType::Int64),
            ],
            vec![
                ScalarValue::Int32(3),
                ScalarValue::Utf8("three".into()),
                ScalarValue::Int64(300),
            ],
        ]
    );

    let widen_dir = root.join("numeric_widen");
    write_parquet_via_sql(
        &widen_dir.join("part-0.parquet"),
        "SELECT 1::INT AS id, 1.5::FLOAT AS ratio",
    );
    write_parquet_via_sql(
        &widen_dir.join("part-1.parquet"),
        "SELECT 5000000000::BIGINT AS id, 2.25::DOUBLE AS ratio",
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, ratio FROM read_parquet('{}') ORDER BY id",
                widen_dir.display()
            ),
        ),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Float64(1.5)],
            vec![
                ScalarValue::Int64(5_000_000_000),
                ScalarValue::Float64(2.25)
            ],
        ]
    );
    write_parquet_via_sql(
        &widen_dir.join("part-2.parquet"),
        "SELECT 'not-a-number'::VARCHAR AS id, 3.0::DOUBLE AS ratio",
    );
    assert!(
        SessionContext::new()
            .execute_etl_sql(&format!(
                "SELECT * FROM read_parquet('{}')",
                widen_dir.display()
            ))
            .is_err()
    );
}

#[test]
fn issue_1205_cas_parquet_partition_by_persists_across_sessions_and_purge_leaves_zero_locks() {
    let tmp = tempfile::tempdir().unwrap();
    let wh = tmp.path().join("lake");
    fs::create_dir_all(&wh).unwrap();

    // Session 1: CREATE TABLE ... USING parquet PARTITION BY (p) AS ...
    {
        let mut s1 = cas_session(&wh);
        s1.execute_etl_sql("CREATE SCHEMA lake.s").unwrap();
        s1.execute_etl_sql(
            "CREATE TABLE lake.s.pq USING parquet PARTITION BY (p) \
             AS SELECT i::BIGINT AS id, CAST(i % 4 AS VARCHAR) AS p FROM range(40) t(i)",
        )
        .unwrap();
        // Also test empty partitioned table (no p=*/ dirs on disk yet).
        s1.execute_etl_sql(
            "CREATE TABLE lake.s.pq_empty (id BIGINT NOT NULL, _dt VARCHAR) USING parquet PARTITION BY (_dt)",
        )
        .unwrap();
    }

    // Session 2: fresh session DESCRIBE reports partition_key = true for both tables.
    {
        let mut s2 = cas_session(&wh);
        let desc = query_rows(&mut s2, "DESCRIBE lake.s.pq");
        assert_eq!(desc[0][3], ScalarValue::Boolean(false));
        assert_eq!(desc[1][3], ScalarValue::Boolean(true));

        let desc_empty = query_rows(&mut s2, "DESCRIBE lake.s.pq_empty");
        assert_eq!(desc_empty[0][3], ScalarValue::Boolean(false));
        assert_eq!(desc_empty[1][3], ScalarValue::Boolean(true));

        // INSERT INTO routes into p=<val>/ with ZERO root part-*.parquet files!
        s2.execute_etl_sql(
            "INSERT INTO lake.s.pq SELECT i::BIGINT AS id, CAST(i % 4 AS VARCHAR) AS p FROM range(40, 60) t(i)",
        )
        .unwrap();
        let table_dir = find_cas_table_dir(&wh, "s", "pq");
        let root_parquets: Vec<_> = fs::read_dir(&table_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_type().is_ok_and(|t| t.is_file())
                    && e.path().extension().is_some_and(|ext| ext == "parquet")
            })
            .collect();
        assert!(
            root_parquets.is_empty(),
            "INSERT INTO must not leak root parquet files: {root_parquets:?}"
        );
        for p in ["0", "1", "2", "3"] {
            assert!(table_dir.join(format!("p={p}")).is_dir());
        }
        assert_eq!(
            query_rows(&mut s2, "SELECT count(*) FROM lake.s.pq"),
            vec![vec![ScalarValue::Int64(60)]]
        );

        // First INSERT INTO empty partitioned table routes under _dt=2026-01-01/.
        s2.execute_etl_sql("INSERT INTO lake.s.pq_empty VALUES (1, '2026-01-01')")
            .unwrap();
        let empty_dir = find_cas_table_dir(&wh, "s", "pq_empty");
        assert!(empty_dir.join("_dt=2026-01-01").is_dir());
    }

    // Session 3: INSERT OVERWRITE keeps p=*/ directories and DESCRIBE partition_key = true.
    {
        let mut s3 = cas_session(&wh);
        s3.execute_etl_sql(
            "INSERT OVERWRITE lake.s.pq SELECT i::BIGINT AS id, CAST(i % 2 AS VARCHAR) AS p FROM range(10) t(i)",
        )
        .unwrap();
        let table_dir = find_cas_table_dir(&wh, "s", "pq");
        assert!(table_dir.join("p=0").is_dir());
        assert!(table_dir.join("p=1").is_dir());
        assert!(!table_dir.join("p=2").exists());
        assert_eq!(
            query_rows(&mut s3, "SELECT count(*) FROM lake.s.pq"),
            vec![vec![ScalarValue::Int64(10)]]
        );
        assert_eq!(
            query_rows(&mut s3, "DESCRIBE lake.s.pq")[1][3],
            ScalarValue::Boolean(true)
        );

        // Iceberg + Parquet DROP TABLE ... PURGE leaves ZERO .lock files anywhere in warehouse.
        s3.execute_etl_sql("CREATE TABLE lake.s.ice USING iceberg AS SELECT 1::BIGINT AS id")
            .unwrap();
        s3.execute_etl_sql("DROP TABLE lake.s.pq PURGE").unwrap();
        s3.execute_etl_sql("DROP TABLE lake.s.pq_empty PURGE")
            .unwrap();
        s3.execute_etl_sql("DROP TABLE lake.s.ice PURGE").unwrap();
        assert!(
            collect_table_lock_files(&wh).is_empty(),
            "DROP TABLE ... PURGE left residual table lock files: {:?}",
            collect_table_lock_files(&wh)
        );
    }
}

#[test]
fn golden_g10_g11_g14_g15_g16_g17_g21_g22_clean_room_invariants() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut ctx = SessionContext::new();

    // G10: NULL sentinel across four partition types (Int, Date, Varchar, Boolean).
    let g10 = root.join("g10");
    write_parquet_via_sql(
        &g10.join("n=7/d=2026-01-01/s=acme/b=true/part-0.parquet"),
        "SELECT 1::INT AS id",
    );
    write_parquet_via_sql(
        &g10.join("n=__HIVE_DEFAULT_PARTITION__/d=2026-01-02/s=beta/b=false/part-0.parquet"),
        "SELECT 2::INT AS id",
    );
    write_parquet_via_sql(
        &g10.join("n=8/d=__HIVE_DEFAULT_PARTITION__/s=__HIVE_DEFAULT_PARTITION__/b=__HIVE_DEFAULT_PARTITION__/part-0.parquet"),
        "SELECT 3::INT AS id",
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, n, CAST(d AS VARCHAR), s, b FROM read_parquet('{}') ORDER BY id",
                g10.display()
            ),
        ),
        vec![
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int64(7),
                ScalarValue::Utf8("2026-01-01".into()),
                ScalarValue::Utf8("acme".into()),
                ScalarValue::Boolean(true),
            ],
            vec![
                ScalarValue::Int32(2),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Utf8("2026-01-02".into()),
                ScalarValue::Utf8("beta".into()),
                ScalarValue::Boolean(false),
            ],
            vec![
                ScalarValue::Int32(3),
                ScalarValue::Int64(8),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Null(DataType::Boolean),
            ],
        ]
    );

    // G11: NULL vs empty string `k=` vs spaces `%20` / `%20%20` vs literal `NULL`.
    let g11 = root.join("g11");
    write_parquet_via_sql(
        &g11.join("k=__HIVE_DEFAULT_PARTITION__/part-0.parquet"),
        "SELECT 1::INT AS id",
    );
    write_parquet_via_sql(&g11.join("k=/part-0.parquet"), "SELECT 2::INT AS id");
    write_parquet_via_sql(&g11.join("k=%20/part-0.parquet"), "SELECT 3::INT AS id");
    write_parquet_via_sql(&g11.join("k=%20%20/part-0.parquet"), "SELECT 4::INT AS id");
    write_parquet_via_sql(&g11.join("k=NULL/part-0.parquet"), "SELECT 5::INT AS id");
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, k FROM read_parquet('{}') ORDER BY id",
                g11.display()
            ),
        ),
        vec![
            vec![ScalarValue::Int32(1), ScalarValue::Null(DataType::Utf8)],
            vec![ScalarValue::Int32(2), ScalarValue::Utf8(String::new())],
            vec![ScalarValue::Int32(3), ScalarValue::Utf8(" ".into())],
            vec![ScalarValue::Int32(4), ScalarValue::Utf8("  ".into())],
            vec![ScalarValue::Int32(5), ScalarValue::Utf8("NULL".into())],
        ]
    );

    // G14: Timestamp partition inference and write escaping.
    let g14 = root.join("g14");
    write_parquet_via_sql(
        &g14.join("ts=2026-01-01 12%3A30%3A45/part-0.parquet"),
        "SELECT 1::INT AS id",
    );
    write_parquet_via_sql(
        &g14.join("ts=2026-01-02%2000%3A00%3A00/part-0.parquet"),
        "SELECT 2::INT AS id",
    );
    write_parquet_via_sql(
        &g14.join("ts=__HIVE_DEFAULT_PARTITION__/part-0.parquet"),
        "SELECT 3::INT AS id",
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id FROM read_parquet('{}') WHERE ts = TIMESTAMP '2026-01-01 12:30:45'",
                g14.display()
            ),
        ),
        vec![vec![ScalarValue::Int32(1)]]
    );
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 4::INT AS id, TIMESTAMP '2026-01-03 08:09:10' AS ts) TO '{}' WITH (FORMAT PARQUET, APPEND TRUE)",
        g14.display()
    ))
    .unwrap();
    assert!(g14.join("ts=2026-01-03%2008%3A09%3A10").is_dir());

    // G15 + G16: Leading-zero numeric inference vs VARCHAR fallback (`00501`, `007`, `2026-02-30`).
    let g15 = root.join("g15");
    write_parquet_via_sql(
        &g15.join("month=01/zip=00501/code=123/batch=2026-01-01/part-0.parquet"),
        "SELECT 1::INT AS id",
    );
    write_parquet_via_sql(
        &g15.join("month=12/zip=SW1A/code=abc/batch=2026-02-30/part-0.parquet"),
        "SELECT 2::INT AS id",
    );
    write_parquet_via_sql(
        &g15.join(
            "month=__HIVE_DEFAULT_PARTITION__/zip=02108/code=007/batch=latest/part-0.parquet",
        ),
        "SELECT 3::INT AS id",
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, month, zip, code, batch FROM read_parquet('{}') ORDER BY id",
                g15.display()
            ),
        ),
        vec![
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Int64(1),
                ScalarValue::Utf8("00501".into()),
                ScalarValue::Utf8("123".into()),
                ScalarValue::Utf8("2026-01-01".into()),
            ],
            vec![
                ScalarValue::Int32(2),
                ScalarValue::Int64(12),
                ScalarValue::Utf8("SW1A".into()),
                ScalarValue::Utf8("abc".into()),
                ScalarValue::Utf8("2026-02-30".into()),
            ],
            vec![
                ScalarValue::Int32(3),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Utf8("02108".into()),
                ScalarValue::Utf8("007".into()),
                ScalarValue::Utf8("latest".into()),
            ],
        ]
    );

    // G17: All 6 variants A–F of inconsistent partition depth / key order / duplicate key MUST
    // fail.
    for (variant, extra_rel) in [
        ("A", "dt=2026-01-02/part-0.parquet"),
        ("B", "dt=2026-01-02/country=uk/part-0.parquet"),
        ("C", "region=uk/dt=2026-01-02/part-0.parquet"),
        ("D", "part-root.parquet"),
        ("E", "dt=2026-01-02/region=uk/hour=12/part-0.parquet"),
        ("F", "dt=2026-01-02/DT=2026-01-03/part-0.parquet"),
    ] {
        let g17 = root.join(format!("g17_{variant}"));
        write_parquet_via_sql(
            &g17.join("dt=2026-01-01/region=us/part-0.parquet"),
            "SELECT 1::INT AS id",
        );
        write_parquet_via_sql(&g17.join(extra_rel), "SELECT 2::INT AS id");
        assert!(
            ctx.execute_etl_sql(&format!("SELECT * FROM read_parquet('{}')", g17.display()))
                .is_err(),
            "G17 variant {variant} must reject inconsistent partition hierarchy"
        );
    }

    // G21: All 4 variants A–D of InFileAndPath conflicting values MUST fail even when projecting
    // away `p` (`SELECT id FROM ...`).
    for (variant, bad_rel, bad_sql) in [
        (
            "A",
            "p=2/part-0.parquet",
            "SELECT 2::INT AS id, 3::INT AS p",
        ),
        (
            "B",
            "p=2/part-0.parquet",
            "SELECT 2::INT AS id, CAST(NULL AS INT) AS p",
        ),
        (
            "C",
            "p=__HIVE_DEFAULT_PARTITION__/part-0.parquet",
            "SELECT 2::INT AS id, 2::INT AS p",
        ),
        (
            "D",
            "p=2/part-0.parquet",
            "SELECT 2::INT AS id, 2::INT AS p UNION ALL SELECT 3::INT AS id, 99::INT AS p",
        ),
    ] {
        let g21 = root.join(format!("g21_{variant}"));
        write_parquet_via_sql(
            &g21.join("p=1/part-0.parquet"),
            "SELECT 1::INT AS id, 1::INT AS p",
        );
        write_parquet_via_sql(&g21.join(bad_rel), bad_sql);
        assert!(
            ctx.execute_etl_sql(&format!("SELECT id FROM read_parquet('{}')", g21.display()))
                .is_err(),
            "G21 variant {variant} must reject conflicting physical vs path value even without projecting p"
        );
    }

    // G22: Mixed PathOnlyHive + InFileAndPath append & overwrite canonicalize new parts to
    // PathOnlyHive.
    let g22 = root.join("g22");
    write_parquet_via_sql(
        &g22.join("p=1/part-0.parquet"),
        "SELECT 1::INT AS id, 'a'::VARCHAR AS name",
    );
    write_parquet_via_sql(
        &g22.join("p=1/part-1.parquet"),
        "SELECT 2::INT AS id, 'b'::VARCHAR AS name, 1::INT AS p",
    );
    write_parquet_via_sql(
        &g22.join("p=2/part-0.parquet"),
        "SELECT 2::INT AS p, 3::INT AS id, 'c'::VARCHAR AS name",
    );
    write_parquet_via_sql(
        &g22.join("p=__HIVE_DEFAULT_PARTITION__/part-0.parquet"),
        "SELECT 4::INT AS id, 'd'::VARCHAR AS name",
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, name, p FROM read_parquet('{}') ORDER BY id",
                g22.display()
            ),
        ),
        vec![
            vec![
                ScalarValue::Int32(1),
                ScalarValue::Utf8("a".into()),
                ScalarValue::Int32(1),
            ],
            vec![
                ScalarValue::Int32(2),
                ScalarValue::Utf8("b".into()),
                ScalarValue::Int32(1),
            ],
            vec![
                ScalarValue::Int32(3),
                ScalarValue::Utf8("c".into()),
                ScalarValue::Int32(2),
            ],
            vec![
                ScalarValue::Int32(4),
                ScalarValue::Utf8("d".into()),
                ScalarValue::Null(DataType::Int32),
            ],
        ]
    );
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 5::INT AS id, 'e'::VARCHAR AS name, 2::INT AS p UNION ALL SELECT 6::INT, 'f', CAST(NULL AS INT)) TO '{}' WITH (FORMAT PARQUET, APPEND TRUE)",
        g22.display()
    ))
    .unwrap();
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, name, p FROM read_parquet('{}') ORDER BY id",
                g22.display()
            ),
        )
        .len(),
        6
    );
}

fn find_cas_table_dir(warehouse: &Path, schema: &str, table: &str) -> PathBuf {
    let adapter = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
        warehouse.to_str().unwrap(),
        Default::default(),
    )
    .unwrap();
    let loaded = adapter
        .load_generic_table(&[schema.to_owned()], table)
        .unwrap()
        .unwrap();
    goose_io::local_path_from_location(&loaded.pointer.location).unwrap()
}

#[test]
fn issue_1206_sql_array_constructor_copy_to_append_and_empty_hive_first_export() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let mut ctx = SessionContext::new();

    // 1. Standard SQL ARRAY(...) constructor (including empty ARRAY()) matches [...] / ARRAY[...].
    assert_eq!(
        query_rows(&mut ctx, "SELECT TO_JSON(ARRAY()), TO_JSON([])"),
        vec![vec![
            ScalarValue::Utf8("[]".into()),
            ScalarValue::Utf8("[]".into()),
        ]]
    );
    assert_eq!(
        query_rows(
            &mut ctx,
            "SELECT TO_JSON(ARRAY(1, 'x', NULL, ARRAY(2, 3))), TO_JSON([1, 'x', NULL, [2, 3]])"
        ),
        vec![vec![
            ScalarValue::Utf8("[1,\"x\",null,[2,3]]".into()),
            ScalarValue::Utf8("[1,\"x\",null,[2,3]]".into()),
        ]]
    );

    // 2. Empty `dir/dt=2026-01-01/` first-time COPY ... TO single file export is allowed.
    let fresh_hive = root.join("fresh_export");
    fs::create_dir_all(fresh_hive.join("dt=2026-01-01")).unwrap();
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 42::BIGINT AS id) TO '{}' WITH (FORMAT PARQUET)",
        fresh_hive.join("dt=2026-01-01/part-0.parquet").display()
    ))
    .unwrap();
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, CAST(dt AS VARCHAR) FROM read_parquet('{}')",
                fresh_hive.display()
            ),
        ),
        vec![vec![
            ScalarValue::Int64(42),
            ScalarValue::Utf8("2026-01-01".into()),
        ]]
    );
    // Once populated, writing another child directly under the dataset is still blocked.
    let child_err = ctx
        .execute_etl_sql(&format!(
            "COPY (SELECT 99::BIGINT AS id) TO '{}' WITH (FORMAT PARQUET)",
            fresh_hive.join("dt=2026-01-01/extra.parquet").display()
        ))
        .unwrap_err();
    assert_eq!(child_err.code, ErrorCode::InvalidSql, "{child_err}");

    // 3. Catalog-free `COPY (...) TO '<dir>' WITH (FORMAT PARQUET, APPEND TRUE)` across flat and
    //    Hive-partitioned directories, plus conflict check against OVERWRITE.
    let flat_dir = root.join("append_flat");
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 1::BIGINT AS id, 'a' AS v) TO '{}' WITH (FORMAT PARQUET, APPEND TRUE)",
        flat_dir.display()
    ))
    .unwrap();
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 2::BIGINT AS id, 'b' AS v) TO '{}' WITH (FORMAT PARQUET, APPEND TRUE)",
        flat_dir.display()
    ))
    .unwrap();
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, v FROM read_parquet('{}') ORDER BY id",
                flat_dir.display()
            ),
        ),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("a".into())],
            vec![ScalarValue::Int64(2), ScalarValue::Utf8("b".into())],
        ]
    );

    // Append into an existing Hive-partitioned directory preserves partition routing automatically.
    let part_dir = root.join("append_hive");
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 1::BIGINT AS id, 'us' AS region) TO '{}' WITH (FORMAT PARQUET, PARTITION_BY (region))",
        part_dir.display()
    ))
    .unwrap();
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 2::BIGINT AS id, 'eu' AS region) TO '{}' WITH (FORMAT PARQUET, APPEND TRUE)",
        part_dir.display()
    ))
    .unwrap();
    assert!(part_dir.join("region=us").is_dir());
    assert!(part_dir.join("region=eu").is_dir());
    assert_eq!(
        query_rows(
            &mut ctx,
            &format!(
                "SELECT id, region FROM read_parquet('{}') ORDER BY id",
                part_dir.display()
            ),
        ),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("us".into())],
            vec![ScalarValue::Int64(2), ScalarValue::Utf8("eu".into())],
        ]
    );

    // Combining APPEND and OVERWRITE is rejected.
    let conflict = ctx
        .execute_etl_sql(&format!(
            "COPY (SELECT 1 AS id) TO '{}' WITH (FORMAT PARQUET, APPEND TRUE, OVERWRITE TRUE)",
            flat_dir.display()
        ))
        .unwrap_err();
    assert_eq!(conflict.code, ErrorCode::InvalidSql, "{conflict}");

    // 4. Red-team regression: PathOnlyHive & Mixed APPEND reject partition column type mismatch
    //    with `TypeMismatch`, and Mixed PathOnlyHive files with non-parseable Hive path values fail
    //    closed instead of silently decoding as SQL NULL.
    let mixed_dir = root.join("mixed_type_guard");
    write_parquet_via_sql(&mixed_dir.join("p=1/part-0.parquet"), "SELECT 1::INT AS id");
    write_parquet_via_sql(
        &mixed_dir.join("p=1/part-1.parquet"),
        "SELECT 2::INT AS id, 1::INT AS p",
    );
    let bad_append = ctx
        .execute_etl_sql(&format!(
            "COPY (SELECT 9::INT AS id, 'not_an_int'::VARCHAR AS p) TO '{}' WITH (FORMAT PARQUET, APPEND TRUE)",
            mixed_dir.display()
        ))
        .unwrap_err();
    assert_eq!(bad_append.code, ErrorCode::TypeMismatch, "{bad_append}");
    assert!(!mixed_dir.join("p=not_an_int").exists());

    // Pure PathOnlyHive also rejects partition column type mismatch on APPEND.
    let path_only_dir = root.join("path_only_type_guard");
    write_parquet_via_sql(
        &path_only_dir.join("p=1/part-0.parquet"),
        "SELECT 1::INT AS id",
    );
    let bad_path_only_append = ctx
        .execute_etl_sql(&format!(
            "COPY (SELECT 9::INT AS id, 'not_an_int'::VARCHAR AS p) TO '{}' WITH (FORMAT PARQUET, APPEND TRUE)",
            path_only_dir.display()
        ))
        .unwrap_err();
    assert_eq!(
        bad_path_only_append.code,
        ErrorCode::TypeMismatch,
        "{bad_path_only_append}"
    );
    assert!(!path_only_dir.join("p=not_an_int").exists());

    // Mixed directory with an unparsable non-null path value on a PathOnlyHive file fails closed.
    let bad_mixed_read = root.join("mixed_bad_hive_value");
    write_parquet_via_sql(
        &bad_mixed_read.join("p=abc/part-0.parquet"),
        "SELECT 1::INT AS id",
    );
    write_parquet_via_sql(
        &bad_mixed_read.join("p=1/part-1.parquet"),
        "SELECT 2::INT AS id, 1::INT AS p",
    );
    let mut fresh_ctx = SessionContext::new();
    let bad_read = fresh_ctx.execute_etl_sql(&format!(
        "SELECT id, p FROM read_parquet('{}')",
        bad_mixed_read.display()
    ));
    assert!(
        bad_read.is_err(),
        "Mixed PathOnlyHive directory with unparsable non-null path value must fail closed"
    );

    // 5. Symlinked sidecar inside overwrite target is rejected fail-closed.
    #[cfg(unix)]
    {
        let sym_dir = root.join("overwrite_symlink_sidecar");
        write_parquet_via_sql(
            &sym_dir.join("part-00000.parquet"),
            "SELECT 1::BIGINT AS id",
        );
        let outside = root.join("outside_secret.txt");
        fs::write(&outside, b"keep").unwrap();
        std::os::unix::fs::symlink(&outside, sym_dir.join("_SUCCESS")).unwrap();
        let sym_err = ctx
            .execute_etl_sql(&format!(
                "COPY (SELECT 2::BIGINT AS id) TO '{}' WITH (FORMAT PARQUET, OVERWRITE TRUE)",
                sym_dir.display()
            ))
            .unwrap_err();
        assert_eq!(sym_err.code, ErrorCode::CasConflict, "{sym_err}");
        assert_eq!(fs::read(&outside).unwrap(), b"keep");
    }
}

#[test]
fn local_cas_concurrent_drop_purge_and_create_preserves_flock_exclusivity_and_leaves_zero_locks() {
    let dir = tempfile::tempdir().unwrap();
    let wh = dir.path().join("wh");
    fs::create_dir_all(&wh).unwrap();

    {
        let mut init = cas_session(&wh);
        init.execute_etl_sql("CREATE SCHEMA lake.s").unwrap();
    }

    // Exercise concurrent `CREATE TABLE` / `DROP TABLE PURGE` races on the same table name across
    // threads to validate `(dev, ino)` flock retry and safe lock unlink under contention.
    let creates_ok = std::sync::atomic::AtomicUsize::new(0);
    let drops_ok = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for worker in 0..4usize {
            let wh_ref = &wh;
            let creates_ref = &creates_ok;
            let drops_ref = &drops_ok;
            scope.spawn(move || {
                let mut ctx = cas_session(wh_ref);
                for iter in 0..6usize {
                    if ctx
                        .execute_etl_sql(&format!(
                            "CREATE TABLE IF NOT EXISTS lake.s.raced_tbl \
                             USING parquet PARTITION BY (p) AS \
                             SELECT {}::BIGINT AS id, 'w{}' AS p",
                            iter, worker
                        ))
                        .is_ok()
                    {
                        creates_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    if ctx
                        .execute_etl_sql("DROP TABLE IF EXISTS lake.s.raced_tbl PURGE")
                        .is_ok()
                    {
                        drops_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                }
            });
        }
    });
    assert!(
        creates_ok.load(std::sync::atomic::Ordering::Relaxed) > 0,
        "Concurrent CREATE TABLE loop must succeed at least once"
    );
    assert!(
        drops_ok.load(std::sync::atomic::Ordering::Relaxed) > 0,
        "Concurrent DROP TABLE PURGE loop must succeed at least once"
    );

    // Final deterministic create -> drop purge must leave zero table-owned `.lock` files.
    let mut ctx = cas_session(&wh);
    ctx.execute_etl_sql(
        "CREATE TABLE IF NOT EXISTS lake.s.raced_tbl \
         USING parquet PARTITION BY (p) AS SELECT 1::BIGINT AS id, 'a' AS p",
    )
    .unwrap();
    ctx.execute_etl_sql("DROP TABLE lake.s.raced_tbl PURGE")
        .unwrap();
    assert_eq!(
        collect_table_lock_files(&wh),
        Vec::<PathBuf>::new(),
        "Zero table-owned .lock files may remain after concurrent CREATE/DROP PURGE"
    );
}
