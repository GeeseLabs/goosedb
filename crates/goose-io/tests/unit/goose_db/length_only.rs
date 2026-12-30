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

use super::*;
use goose_ir::ColumnId;
use goose_ir::LengthKind;
use goose_vector::LengthProjection;

fn length_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8, true),
        Field::new("b", DataType::Binary, true),
    ])
}

fn length_data() -> RowVector {
    let schema = length_schema();
    let rows = 20usize;
    let ids: Vec<ScalarValue> = (0..rows).map(|i| ScalarValue::Int64(i as i64)).collect();
    let strings: Vec<ScalarValue> = (0..rows)
        .map(|i| match i {
            3 | 11 => ScalarValue::Null(DataType::Utf8),
            5 => ScalarValue::Utf8(String::new()),
            7 => ScalarValue::Utf8("你好世界".into()),
            9 => ScalarValue::Utf8("a😀b".into()),
            _ => ScalarValue::Utf8(format!("value-{i:02}-{}", "x".repeat(i % 7))),
        })
        .collect();
    let binaries: Vec<ScalarValue> = (0..rows)
        .map(|i| match i {
            2 => ScalarValue::Null(DataType::Binary),
            _ => ScalarValue::Binary(vec![b'a'; i % 5]),
        })
        .collect();
    batch(&schema, &[ids, strings, binaries])
}

fn write_length_file(path: &Path) {
    let schema = length_schema();
    let data = length_data();
    let options = GooseWriteOptions {
        page_rows: Some(8),
        ..Default::default()
    };
    write_goose_file(
        path,
        &schema,
        std::slice::from_ref(&data),
        options,
        &[],
        SinkWriteMode::Overwrite,
    )
    .unwrap();
}

fn read_all(
    source: &GooseTableSource,
    projection: Option<&[usize]>,
    lengths: &[LengthProjection],
    filters: &[Expr],
) -> (Schema, Vec<Vec<ScalarValue>>, u64) {
    let req = goose_vector::ScanPlanRequest::new(projection, filters, 4096)
        .with_length_projections(lengths);
    let (morsels, _) = source.plan_morsels(req).unwrap();
    let mut schema = None;
    let mut rows = Vec::new();
    for m in &morsels {
        for b in source.read_morsel(m, 4096).unwrap() {
            if schema.is_none() {
                schema = Some((*b.schema).clone());
            }
            let b = b.compact();
            rows.extend(rows_of(&b));
        }
    }
    (
        schema.unwrap_or_else(|| Schema::new(Vec::new())),
        rows,
        source.scan_metrics().bytes_read,
    )
}

fn expected_len(s: &Option<String>, kind: LengthKind) -> ScalarValue {
    match s {
        None => ScalarValue::Null(DataType::Int32),
        Some(s) => ScalarValue::Int32(match kind {
            LengthKind::Byte => s.len() as i32,
            LengthKind::Char => s.chars().count() as i32,
        }),
    }
}

#[test]
fn length_projection_output_contract_is_shared_across_layers() {
    let text = Field::new("s", DataType::Utf8, true);
    let bytes = Field::new("b", DataType::Binary, false);
    let lp_text = LengthProjection {
        column: 0,
        kind: LengthKind::Char,
        id: ColumnId(7),
    };
    let output = lp_text.output_field(2, &text).unwrap();
    assert_eq!(output.name, "__goose_len_2");
    assert_eq!(output.data_type, DataType::Int32);
    assert!(output.nullable);
    assert_eq!(output.id, ColumnId(7));
    assert!(lp_text.output_field(0, &bytes).is_err());

    let mut spec = goose_ir::TableScanSpec::new("t", Schema::new(vec![text.clone()]));
    spec.projection = Some(Vec::new());
    spec.length_projections.push(lp_text);
    let schema = spec.try_scan_output_schema(Some(&[])).unwrap();
    assert_eq!(schema.len(), 1);
    assert_eq!(schema.fields[0].name, "__goose_len_0");
    assert_eq!(schema.fields[0].id, ColumnId(7));
    assert_eq!(spec.try_projected_schema().unwrap().len(), 1);
}

#[test]
fn goose_scan_serves_utf8_and_binary_length_projections() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lengths.goose");
    write_length_file(&path);

    let db = inspect(&path);
    let source = db.open_table("t");
    let lengths = [
        LengthProjection {
            column: 1,
            kind: LengthKind::Char,
            id: ColumnId::UNBOUND,
        },
        LengthProjection {
            column: 1,
            kind: LengthKind::Byte,
            id: ColumnId::UNBOUND,
        },
        LengthProjection {
            column: 2,
            kind: LengthKind::Byte,
            id: ColumnId::UNBOUND,
        },
    ];
    let (schema, rows, _) = read_all(&source, Some(&[0]), &lengths, &[]);
    assert_eq!(schema.len(), 4);
    assert_eq!(schema.fields[0].name, "id");
    assert_eq!(schema.fields[1].data_type, DataType::Int32);
    assert_eq!(schema.fields[2].data_type, DataType::Int32);
    assert_eq!(schema.fields[3].data_type, DataType::Int32);
    assert_eq!(rows.len(), 20);

    let expected_strings: Vec<Option<String>> = (0..20)
        .map(|i| match i {
            3 | 11 => None,
            5 => Some(String::new()),
            7 => Some("你好世界".into()),
            9 => Some("a😀b".into()),
            _ => Some(format!("value-{i:02}-{}", "x".repeat(i % 7))),
        })
        .collect();
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row[0], ScalarValue::Int64(i as i64));
        assert_eq!(row[1], expected_len(&expected_strings[i], LengthKind::Char));
        assert_eq!(row[2], expected_len(&expected_strings[i], LengthKind::Byte));
        let expected_bin = if i == 2 {
            ScalarValue::Null(DataType::Int32)
        } else {
            ScalarValue::Int32((i % 5) as i32)
        };
        assert_eq!(row[3], expected_bin);
    }
}

#[test]
fn goose_scan_handles_pure_length_projection_and_filters() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lengths_pure.goose");
    write_length_file(&path);

    let db = inspect(&path);
    let lengths = [LengthProjection {
        column: 1,
        kind: LengthKind::Char,
        id: ColumnId::UNBOUND,
    }];
    let source = db.open_table("t");
    let (schema, rows, _) = read_all(&source, Some(&[]), &lengths, &[]);
    assert_eq!(schema.len(), 1);
    assert_eq!(schema.fields[0].data_type, DataType::Int32);
    assert_eq!(rows.len(), 20);
    assert_eq!(rows[7][0], ScalarValue::Int32(4));

    // Filtered scan with sparse surviving pages/rows must return matching lengths.
    let filter = goose_ir::col("id").gte(Expr::Literal(ScalarValue::Int64(12)));
    let source = db.open_table("t");
    let (_, rows, _) = read_all(&source, Some(&[]), &lengths, std::slice::from_ref(&filter));
    assert_eq!(rows.len(), 8);
    for (k, row) in rows.iter().enumerate() {
        let i = 12 + k;
        assert_eq!(
            row[0],
            expected_len(&expected_strings_at(i), LengthKind::Char)
        );
    }
}

fn expected_strings_at(i: usize) -> Option<String> {
    match i {
        3 | 11 => None,
        5 => Some(String::new()),
        7 => Some("你好世界".into()),
        9 => Some("a😀b".into()),
        _ => Some(format!("value-{i:02}-{}", "x".repeat(i % 7))),
    }
}

#[test]
fn goose_scan_falls_back_to_raw_decode_without_length_region() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lengths_fallback.goose");
    write_length_file(&path);
    // Simulate a file written before length regions existed by dropping every length span
    // from the re-encoded footer.
    rewrite_v3_footer(&path, |state| {
        for stripe in &mut state.stripes {
            for col in &mut stripe.columns {
                col.paged.length = None;
            }
        }
    });
    let db = inspect(&path);
    let source = db.open_table("t");
    let lengths = [LengthProjection {
        column: 1,
        kind: LengthKind::Char,
        id: ColumnId::UNBOUND,
    }];
    let (_, rows, _) = read_all(&source, Some(&[0]), &lengths, &[]);
    assert_eq!(rows.len(), 20);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(
            row[1],
            expected_len(&expected_strings_at(i), LengthKind::Char)
        );
    }
}

#[test]
fn goose_scan_length_projection_reads_less_than_raw_string_scan() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lengths_io.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]);
    let rows = 5000usize;
    let ids: Vec<ScalarValue> = (0..rows).map(|i| ScalarValue::Int64(i as i64)).collect();
    let strings: Vec<ScalarValue> = (0..rows)
        .map(|i| ScalarValue::Utf8(format!("{i:08}-{}", "abcdefgh".repeat(20))))
        .collect();
    let data = batch(&schema, &[ids, strings]);
    write_goose_file(
        &path,
        &schema,
        std::slice::from_ref(&data),
        GooseWriteOptions::default(),
        &[],
        SinkWriteMode::Overwrite,
    )
    .unwrap();
    let db = inspect(&path);
    let raw_source = db.open_table("t");
    let (_, raw_rows, raw_bytes) = read_all(&raw_source, Some(&[0, 1]), &[], &[]);
    assert_eq!(raw_rows.len(), rows);
    let length_source = db.open_table("t");
    let lengths = [LengthProjection {
        column: 1,
        kind: LengthKind::Char,
        id: ColumnId::UNBOUND,
    }];
    let (_, length_rows, length_bytes) = read_all(&length_source, Some(&[0]), &lengths, &[]);
    assert_eq!(length_rows.len(), rows);
    assert!(
        length_bytes < raw_bytes,
        "length-only scan read {length_bytes} bytes, raw scan read {raw_bytes}"
    );
}

#[test]
fn goose_scan_estimators_use_normal_scan_bytes_and_shared_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lengths_estimate.goose");
    write_length_file(&path);
    let db = inspect(&path);
    let view = db.view();
    let summary = &view.column_summaries[1];
    let mut length_bytes = 0u64;
    for s_idx in 0..view.num_stripes() {
        let sv = view.stripe(s_idx).unwrap();
        let meta = sv.column(1).unwrap().paged_meta().unwrap();
        length_bytes += u64::from(meta.length.unwrap().compressed_len);
    }
    assert!(length_bytes > 0);
    assert_eq!(
        summary.storage_bytes - summary.scan_storage_bytes,
        length_bytes
    );

    let source = db.open_table("t");
    let expected_raw: u64 = (0..view.num_stripes())
        .map(|s_idx| {
            let sv = view.stripe(s_idx).unwrap();
            (0..3)
                .map(|col| sv.column(col).unwrap().scan_storage_bytes())
                .sum::<u64>()
        })
        .sum();
    assert_eq!(
        source.estimated_scan_input_bytes(Some(&[0, 1, 2]), &[]),
        Some(expected_raw)
    );
    // The striped fallback path (used when filters are present) must use the same footprint.
    let tautology = goose_ir::col("id").gte(Expr::Literal(ScalarValue::Int64(0)));
    assert_eq!(
        source.estimated_scan_input_bytes(Some(&[0, 1, 2]), std::slice::from_ref(&tautology)),
        Some(expected_raw)
    );

    let lengths = [LengthProjection {
        column: 1,
        kind: LengthKind::Char,
        id: ColumnId::UNBOUND,
    }];
    let expected_length_only: u64 = (0..view.num_stripes())
        .map(|s_idx| {
            let sv = view.stripe(s_idx).unwrap();
            let meta = sv.column(1).unwrap().paged_meta().unwrap();
            u64::from(meta.length.unwrap().compressed_len)
                + u64::from(meta.page_index.compressed_len)
        })
        .sum();
    let length_est = source
        .estimated_scan_input_bytes_with_lengths(Some(&[]), &lengths, &[])
        .unwrap();
    assert_eq!(length_est, expected_length_only);
    assert!(length_est < expected_raw);

    // A file without length regions must make both the planner and estimator fall back to
    // decoding the raw column, rather than estimating a region read.
    let fallback_path = dir.path().join("lengths_estimate_fallback.goose");
    write_length_file(&fallback_path);
    rewrite_v3_footer(&fallback_path, |state| {
        for stripe in &mut state.stripes {
            for col in &mut stripe.columns {
                col.paged.length = None;
            }
        }
    });
    let fallback_db = inspect(&fallback_path);
    let fallback_view = fallback_db.view();
    let fallback_summary = &fallback_view.column_summaries[1];
    assert_eq!(
        fallback_summary.storage_bytes,
        fallback_summary.scan_storage_bytes
    );
    let fallback_source = fallback_db.open_table("t");
    let fallback_expected: u64 = (0..fallback_view.num_stripes())
        .map(|s_idx| {
            let sv = fallback_view.stripe(s_idx).unwrap();
            sv.column(1).unwrap().scan_storage_bytes()
        })
        .sum();
    assert_eq!(
        fallback_source.estimated_scan_input_bytes_with_lengths(Some(&[]), &lengths, &[]),
        Some(fallback_expected)
    );
}

#[test]
fn goose_pure_length_scan_splits_pages_with_multiple_drivers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lengths_split.goose");
    write_length_file(&path);
    let db = inspect(&path);
    let source = db.open_table("t");
    let lengths = [LengthProjection {
        column: 1,
        kind: LengthKind::Char,
        id: ColumnId::UNBOUND,
    }];
    let req = goose_vector::ScanPlanRequest::new(Some(&[]), &[], 4096)
        .with_length_projections(&lengths)
        .with_drivers(4);
    let (morsels, _) = source.plan_morsels(req).unwrap();
    assert!(morsels.len() > 1, "expected page-split morsels");
    let mut rows = Vec::new();
    for m in &morsels {
        for b in source.read_morsel(m, 4096).unwrap() {
            rows.extend(rows_of(&b.compact()));
        }
    }
    assert_eq!(rows.len(), 20);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(
            row[0],
            expected_len(&expected_strings_at(i), LengthKind::Char)
        );
    }
}
