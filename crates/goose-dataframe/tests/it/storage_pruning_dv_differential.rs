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

//! Compare pushed filters with materialized scans and Rust row predicates across storage formats.

use std::path::Path;
use std::sync::Arc;

use goose_dataframe::Database;
use goose_dataframe::Session;
use goose_io::AdaptiveEncoderConfig;
use goose_io::AdaptiveParquetWriter;
use goose_io::ParquetTableSource;
use goose_io::ScanPlanRequest;
use goose_io::TableSource;
use goose_ir::DataType as T;
use goose_ir::Field;
use goose_ir::ScalarValue as S;
use goose_ir::ScalarValue::Int64;
use goose_ir::ScalarValue::Utf8;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;
use goose_lakehouse::GooseTableSource;
use goose_lakehouse::GooseWriteOptions;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::SinkWriteMode;
use goose_lakehouse::iceberg::IcebergDmlRequest;
use goose_lakehouse::iceberg::commit_iceberg_dml_location;
use goose_lakehouse::iceberg::metadata::path_to_file_uri;
use goose_lakehouse::iceberg::writer::IcebergCommitMode;
use goose_lakehouse::iceberg::writer::IcebergStagedFile;
use goose_lakehouse::write_goose_file;
use goose_session::SessionContext;
use goose_vector::RowVector;
use goose_vector::Vector;

// A plain key exceeds the 128 KiB page target at the writer's first 2048-row
// flush. Its significant prefix survives truncation of the page bounds.
const GROUP: i64 = 3000;
const FILE: i64 = 2 * GROUP;
const PAGE_FILTER: &str = "k >= '05100' AND k < '05900'";

fn key(i: i64) -> String {
    format!("{i:05}{:064}", 0)
}

fn batch(columns: Vec<(&str, Vec<S>)>) -> RowVector {
    let mut fields = Vec::new();
    let mut vectors = Vec::new();
    for (name, values) in columns {
        let ty = values[0].data_type();
        vectors.push(Vector::from_scalars(&ty, &values).unwrap());
        fields.push(Field::new(name, ty, true));
    }
    RowVector::new(Arc::new(Schema::new(fields)), vectors).unwrap()
}

fn parquet(path: &Path, data: &RowVector) -> u64 {
    let mut config = AdaptiveEncoderConfig {
        row_group_rows_override: Some(GROUP as usize),
        ..Default::default()
    };
    config.column_encodings.insert("k".into(), "plain".into());
    if data.schema.fields.iter().any(|f| f.name == "tag") {
        config
            .column_encodings
            .insert("tag".into(), "dictionary".into());
    }
    let ids: Vec<_> = (1..=data.columns.len() as i32).collect();
    let mut writer =
        AdaptiveParquetWriter::new_with_field_ids(path, &data.schema, config, Some(&ids)).unwrap();
    writer.write_batch(data).unwrap();
    let summary = writer.finish().unwrap();
    for c in summary.encode_report.columns {
        match c.column.as_str() {
            "k" => assert!(!c.dictionary_enabled),
            "tag" => assert!(c.dictionary_enabled),
            _ => {}
        }
    }
    summary.bytes_written
}

// The second group overlaps, but only its last page can match.
fn check_pages(source: &dyn TableSource, files: usize) {
    let filters = [col("k").gte(lit("05100")), col("k").lt(lit("05900"))];
    let (splits, stats) = source
        .plan_morsels(ScanPlanRequest::new(Some(&[0]), &filters, 1024))
        .unwrap();
    assert!(stats.pruned_row_groups >= files, "{stats:?}");
    let rows: usize = splits.iter().map(|s| s.estimated_rows()).sum();
    assert!(
        (1..GROUP as usize * files).contains(&rows),
        "{rows} planned, {stats:?}"
    );
}

fn session(ctx: SessionContext) -> Session {
    Database::from_context(ctx)
        .session(Default::default())
        .unwrap()
}

fn check(db: &Session, sql: &str, expected: &[Vec<S>]) {
    let (batches, _) = db
        .query(sql, &[])
        .and_then(|q| q.collect_with_profile())
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let mut actual = Vec::new();
    for b in batches {
        actual.extend(b.active_indices().map(|i| b.get_row(i)));
    }
    if !sql.contains("ORDER BY") {
        actual.sort_unstable();
    }
    assert_eq!(actual.len(), expected.len(), "{sql}");
    for (i, (a, b)) in actual.iter().zip(expected).enumerate() {
        assert_eq!(a, b, "{sql}, row {i}");
    }
}

fn random(i: i64) -> i64 {
    let mut x = i as u64 ^ 0x40_5eed;
    x = (x ^ (x >> 16)).wrapping_mul(0x9e3779b97f4a7c15);
    ((x >> 32) % 101) as i64 - 50
}

fn present(i: i64) -> bool {
    i / GROUP != 1 && i % 17 == 0
}

#[test]
fn storage_pruning() {
    let dir = tempfile::tempdir().unwrap();
    let n = 3 * GROUP;
    let values = |f: fn(i64) -> S| (0..n).map(f).collect();
    let floats = [-0.0, 0.0, f64::NAN, -1.0].map(S::Float64);
    let docs =
        [r#"{"x":1}"#, r#"{"x":2}"#].map(|s| S::Variant(goose_ir::variant::parse_json(s).unwrap()));
    let rare = |i| {
        if present(i) {
            Int64(i)
        } else {
            S::Null(T::Int64)
        }
    };
    let data = batch(vec![
        ("id", values(Int64)),
        ("k", values(|i| Utf8(key(i)))),
        ("rev", values(|i| Int64(GROUP - i))),
        ("rnd", values(|i| Int64(random(i)))),
        ("rare", values(rare)),
        ("ts", values(|i| S::TimestampMicros(i - GROUP))),
        ("amt", values(|i| S::Decimal128((i - FILE).into(), 22, 2))),
        (
            "tag",
            values(|i| Utf8(if i % 101 == 0 { "cold" } else { "hot" }.into())),
        ),
        ("bin", values(|i| S::Binary(vec![(i / GROUP) as u8, 255]))),
        ("f", floats.into_iter().cycle().take(n as usize).collect()),
        ("flag", values(|i| S::Boolean(i >= FILE))),
        ("doc", docs.into_iter().cycle().take(n as usize).collect()),
    ]);
    let pq = dir.path().join("t.parquet");
    parquet(&pq, &data);
    let pq = ParquetTableSource::open("pq", vec![pq]).unwrap();
    check_pages(&pq, 1);
    let path = dir.path().join("t.goose");
    let mut options = GooseWriteOptions {
        stripe_rows: Some(GROUP as usize),
        page_rows: Some(256),
        ..Default::default()
    };
    for (name, encoding) in [("tag", "dictionary"), ("k", "plain")] {
        options
            .column_options
            .entry(name.into())
            .or_default()
            .encoding = Some(encoding.into());
    }
    let schema = data.schema.clone();
    write_goose_file(
        &path,
        &schema,
        &[data],
        options,
        &[],
        SinkWriteMode::Overwrite,
    )
    .unwrap();
    let native = Arc::new(
        GooseTableSource::open_location("native", path.to_str().unwrap(), Default::default())
            .unwrap(),
    );
    let mut ctx = SessionContext::new();
    let sources: [Arc<dyn TableSource>; 2] = [Arc::new(pq), native.clone()];
    for (name, source) in ["pq", "native"].into_iter().zip(sources) {
        // No predicates reach storage on the reference path.
        let (splits, _) = source
            .plan_morsels(ScanPlanRequest::new(None, &[], 4096))
            .unwrap();
        let batches: Vec<_> = splits
            .iter()
            .flat_map(|m| source.read_morsel(m, 4096).unwrap())
            .collect();
        assert_eq!(
            batches.iter().map(RowVector::active_rows).sum::<usize>(),
            n as usize
        );
        ctx.register_memory(format!("{name}_full"), source.schema().clone(), batches);
        ctx.register_table(name, source);
    }
    let db = session(ctx);
    type Predicate = (&'static str, fn(i64) -> bool);
    let cases: &[Predicate] = &[
        ("id = 2999", |i| i == GROUP - 1),
        ("rev < -3000", |i| i > FILE),
        ("rnd IN (-50, 0, 49)", |i| matches!(random(i), -50 | 0 | 49)),
        ("rare IS NULL", |i| !present(i)),
        ("rare IS NOT NULL", present),
        ("NOT (rare <= 6000 OR flag = false)", |i| {
            present(i) && i > FILE
        }),
        ("ts < TIMESTAMP '1970-01-01 00:00:00'", |i| i < GROUP),
        ("ts = TIMESTAMP '1969-12-31 23:59:59.999999'", |i| {
            i == GROUP - 1
        }),
        ("amt BETWEEN -30.01 AND -29.99", |i| {
            (2999..=3001).contains(&i)
        }),
        ("tag != 'hot'", |i| i % 101 == 0),
        (PAGE_FILTER, |i| (5100..5900).contains(&i)),
        ("k BETWEEN '05047' AND '05049'", |i| {
            matches!(i, 5047 | 5048)
        }),
        ("bin <= X'00FF'", |i| i < GROUP),
        ("f = 0.0", |i| i % 4 < 2),
        ("f > 0.0", |i| i % 4 == 2),
        ("flag = true OR id = 0", |i| i >= FILE || i == 0),
        ("CAST(doc['x'] AS BIGINT) = 1", |i| i % 2 == 0),
    ];
    for &(predicate, keeps) in cases {
        let expected: Vec<_> = (0..n)
            .filter(|&i| keeps(i))
            .map(|i| vec![Int64(i)])
            .collect();
        for table in ["pq_full", "pq", "native_full", "native"] {
            let sql = format!("SELECT id FROM {table} WHERE {predicate}");
            check(&db, &sql, &expected);
        }
    }
    assert!(native.scan_metrics().pruned_pages > 0);
}

fn verify_snapshot(table: &Path, live: &[i64], indexed_files: usize) {
    let source = IcebergTableSource::open("dv", table, None).unwrap();
    if indexed_files > 0 {
        check_pages(&source, indexed_files);
    }
    let mut ctx = SessionContext::new();
    ctx.register_table("dv", Arc::new(source));
    let lineage = IcebergTableSource::open("hist", table, None)
        .unwrap()
        .with_row_locator_and_lineage_columns("_file", "_pos", "_row_id")
        .unwrap();
    ctx.register_table("hist", Arc::new(lineage));
    let db = session(ctx);
    // Files were committed in id order in a fresh v3 table.
    check(
        &db,
        "SELECT COUNT(*) FROM dv",
        &[vec![Int64(live.len() as i64)]],
    );
    let rows = |ids: &[i64]| {
        ids.iter()
            .map(|&i| vec![Int64(i), Int64(i)])
            .collect::<Vec<_>>()
    };
    check(&db, "SELECT id, _row_id FROM hist", &rows(live));
    let filter = PAGE_FILTER;
    let selected: Vec<_> = live
        .iter()
        .copied()
        .filter(|i| (5100..5900).contains(&(i % FILE)))
        .collect();
    check(
        &db,
        &format!("SELECT id, _row_id FROM hist WHERE {filter}"),
        &rows(&selected),
    );
    let ids: Vec<_> = selected.iter().map(|&i| vec![Int64(i)]).collect();
    check(&db, &format!("SELECT id FROM dv WHERE {filter}"), &ids);
    let top: Vec<_> = ids.into_iter().rev().take(7).collect();
    check(
        &db,
        &format!("SELECT id FROM dv WHERE {filter} ORDER BY id DESC LIMIT 7"),
        &top,
    );
    for (suffix, ids) in [
        (String::new(), live),
        (format!(" WHERE {filter}"), selected.as_slice()),
    ] {
        let sum = ids
            .iter()
            .copied()
            .reduce(|a, b| a + b)
            .map_or(S::Null(T::Int64), Int64);
        check(
            &db,
            &format!("SELECT COUNT(*), CAST(SUM(id) AS BIGINT) FROM dv{suffix}"),
            &[vec![Int64(ids.len() as i64), sum]],
        );
    }
}

#[test]
fn puffin_deletion_vectors() {
    let dir = tempfile::tempdir().unwrap();
    let table = dir.path().join("v3");
    let data = batch(vec![
        ("id", (0..2 * FILE).map(Int64).collect()),
        ("k", (0..2 * FILE).map(|i| Utf8(key(i % FILE))).collect()),
    ]);
    // DML removes a fully deleted file. Also read a live manifest entry
    // whose Puffin vector masks every position.
    for step in [1000, 1] {
        let path = dir.path().join(format!("every-{step}"));
        let first = data.slice(0, FILE as usize);
        let deletes = [(0, (0..FILE as u64).step_by(step).collect())];
        let live: Vec<_> = (0..FILE).filter(|i| i % step as i64 != 0).collect();
        IcebergTableWriter::write_table_v3(&path, &data.schema, &[first], None, 3000, &deletes)
            .unwrap();
        verify_snapshot(&path, &live, 0);
    }

    let mut staged = Vec::new();
    for i in 0..2 {
        let relative_name = format!("part-{i}.parquet");
        let staged_path = dir.path().join(&relative_name);
        staged.push(IcebergStagedFile {
            bytes_written: parquet(&staged_path, &data.slice(i * FILE as usize, FILE as usize)),
            rows_written: FILE as u64,
            staged_path,
            relative_name,
            partition_values: Default::default(),
            remote_uri: None,
            precomputed_stats: None,
        });
    }
    let commit = IcebergTableWriter::commit_parquet_files(
        &table,
        &data.schema,
        &[],
        &staged,
        IcebergCommitMode::Overwrite,
        3,
    )
    .unwrap();
    let mut snapshot = commit.snapshot_id;
    let mut live: Vec<_> = (0..2 * FILE).collect();
    verify_snapshot(&table, &live, 2);

    // Apply only new positions. Every step must also preserve the prior DV.
    type Delete = (&'static str, fn(i64) -> bool, usize, usize);
    let single = |i| matches!(i, 3011 | 3900 | 5047 | 5048 | 5201 | 5899);
    let scattered = |i| matches!(i, 3093 | 4503 | 5501 | 6099 | 8187 | 11300);
    let clustered = |i| (GROUP..FILE).contains(&i) || (11100..11500).contains(&i);
    let steps: &[Delete] = &[
        ("single 0.1%", single, 11994, 0),
        ("scattered 0.1%", scattered, 11988, 0),
        ("group and span", clustered, 8598, 0),
        ("50%", |i| i >= FILE && i % 1000 < 500, 6000, 0),
        ("99%", |i| i % 50 != 49, 120, 0),
        ("whole file", |i| i < FILE, 60, 1),
        ("empty", |_| true, 0, 1),
    ];
    let mut files = 2;
    for &(name, delete, remaining, removed) in steps {
        let mut request = IcebergDmlRequest::new(snapshot);
        request.policy.cow_rewrite_ratio = 1.0;
        let before = live.len();
        for (index, path) in commit.committed_files.iter().enumerate() {
            let positions: Vec<_> = live
                .iter()
                .filter(|&&i| i / FILE == index as i64 && delete(i))
                .map(|&i| (i % FILE) as u64)
                .collect();
            if !positions.is_empty() {
                request
                    .deleted_positions
                    .insert(path_to_file_uri(path).unwrap(), positions);
            }
        }
        live.retain(|&i| !delete(i));
        assert_eq!(live.len(), remaining, "{name}");
        let report =
            commit_iceberg_dml_location(table.to_str().unwrap(), request, &Default::default())
                .unwrap();
        assert_eq!(report.deleted_rows, (before - remaining) as u64, "{name}");
        assert_eq!(report.cow_files_rewritten, 0, "{name}");
        assert_eq!(report.dv_files_written, usize::from(removed == 0), "{name}");
        assert_eq!(report.files_removed, removed, "{name}");
        snapshot = report.new_snapshot_id.unwrap();
        files -= removed;
        verify_snapshot(&table, &live, files);
    }
}
