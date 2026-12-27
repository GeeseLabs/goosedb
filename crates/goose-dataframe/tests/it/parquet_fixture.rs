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

#[path = "../common/rows.rs"]
mod rows;

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_dataframe::DataFrameError;
use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_exec::ExecutionProfile;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::VariantBuilder;
use goose_ir::VariantValue;
use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_ir::variant::parse_json_into;
use goose_vector::RowVector;
pub use rows::batch_from_columns;
pub use rows::collect_rows;
pub use rows::rows_from_columns;

pub fn write_parquet_file(
    path: &Path,
    schema: &Schema,
    row_group_size: usize,
    batches: &[RowVector],
) {
    goose_io::write_parquet_file(path, schema, batches, row_group_size).unwrap();
}

pub fn make_batch(schema: &Schema, cols: impl AsRef<[Vec<ScalarValue>]>) -> RowVector {
    let cols = cols.as_ref();
    let cols: Vec<_> = cols.iter().map(Vec::as_slice).collect();
    rows_from_columns(schema, &cols)
}

/// Lossless typed row key. Every value keeps its type, decimals their coefficient, precision
/// and scale, and floats their exact value: the shortest round-trip digits, with SQL equality
/// so every NaN renders alike and `-0.0` renders as `0.0`. Two rows share a key only when they
/// are equal without any numerical tolerance.
pub fn canonical_row_key(row: &[ScalarValue]) -> String {
    row.iter()
        .map(|sv| match sv {
            ScalarValue::Float64(v) => {
                format!("Float64({:?})", f64::from_bits(canonical_f64_bits(*v)))
            }
            ScalarValue::Float32(v) => {
                format!("Float32({:?})", f32::from_bits(canonical_f32_bits(*v)))
            }
            other => format!("{other:?}"),
        })
        .collect::<Vec<_>>()
        .join("|")
}

pub fn sorted_canonical_rows(batches: &[RowVector]) -> Vec<String> {
    let mut keys: Vec<String> = collect_rows(batches)
        .iter()
        .map(|r| canonical_row_key(r))
        .collect();
    keys.sort();
    keys
}

pub fn assert_dir_empty_or_missing(dir: &Path) {
    if !dir.exists() {
        return;
    }
    let entries: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(
        entries.is_empty(),
        "expected spill dir {} to be empty after cleanup, found: {:?}",
        dir.display(),
        entries.iter().map(|e| e.path()).collect::<Vec<_>>()
    );
}

pub fn high_entropy_tag(seed: u64, width: usize) -> String {
    let mut x = seed ^ 0x9e37_79b9_7f4a_7c15;
    let mut out = String::with_capacity(width);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    while out.len() < width {
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        let v = x.wrapping_mul(0x2545_f491_4f6c_dd1d);
        for shift in (0..16).step_by(4) {
            if out.len() >= width {
                break;
            }
            out.push(HEX[((v >> (shift * 4)) & 0xf) as usize] as char);
        }
        x = x.wrapping_add(0x6c8e_9cf5_7093_2bd5);
    }
    out
}

pub fn run_sql_with_profile(
    ctx: &SessionContext,
    sql: &str,
) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DataFrameError> {
    match crate::fixture_output(ctx, sql)? {
        SqlOutput::Rows {
            batches, profile, ..
        } => Ok((batches, *profile)),
        SqlOutput::Explain(_) => panic!("expected SqlOutput::Rows"),
    }
}

pub fn write_spilled_rows(
    ctx: &SessionContext,
    sql: &str,
    target: &Path,
) -> (Vec<RowVector>, ExecutionProfile) {
    let copy = format!(
        "COPY ({sql}) TO '{}' WITH (FORMAT PARQUET)",
        target.display()
    );
    let (_, profile) = run_sql_with_profile(ctx, &copy).unwrap();
    let read = format!(
        "SELECT * FROM read_parquet('{}/**/*.parquet')",
        target.display()
    );
    let (rows, _) = run_sql_with_profile(&SessionContext::new(), &read).unwrap();
    (rows, profile)
}

pub fn json_var(s: &str) -> VariantValue {
    let mut b = VariantBuilder::new();
    parse_json_into(s, &mut b).unwrap();
    b.finish().unwrap()
}

pub fn write_parquet_users(path: &Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("user_id", DataType::Int64, false),
        Field::new("tier", DataType::Utf8, false),
        Field::new("profile", DataType::Variant, true),
    ]));
    let p1 = json_var(r#"{"region":"us","vip":true}"#);
    let p2 = json_var(r#"{"region":"eu","vip":false}"#);
    let batch = batch_from_columns(
        &schema,
        &[
            &[
                ScalarValue::Int64(1),
                ScalarValue::Int64(2),
                ScalarValue::Int64(3),
            ],
            &[
                ScalarValue::Utf8("gold".into()),
                ScalarValue::Utf8("silver".into()),
                ScalarValue::Utf8("bronze".into()),
            ],
            &[
                ScalarValue::Variant(p1),
                ScalarValue::Null(DataType::Variant),
                ScalarValue::Variant(p2),
            ],
        ],
        3,
    );
    goose_io::write_parquet_file(path, &schema, &[batch], 1024).unwrap();
}

pub fn write_aqe_join_inputs(dir: &Path) -> (PathBuf, PathBuf) {
    let probe_path = dir.join("probe.parquet");
    let build_path = dir.join("build.parquet");
    let probe_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("pid", DataType::Int64, false),
        Field::new("p_val", DataType::Int64, false),
    ]);
    let build_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("bid", DataType::Int64, false),
        Field::new("b_flag", DataType::Utf8, false),
        Field::new("b_note", DataType::Utf8, false),
    ]);

    let p_rows = 12_000usize;
    let p_ks: Vec<ScalarValue> = (0..p_rows)
        .map(|i| {
            if i.is_multiple_of(37) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((i % 2_000) as i64)
            }
        })
        .collect();
    let p_ids: Vec<ScalarValue> = (0..p_rows).map(|i| ScalarValue::Int64(i as i64)).collect();
    let p_vals: Vec<ScalarValue> = (0..p_rows)
        .map(|i| ScalarValue::Int64((i * 13) as i64))
        .collect();
    write_parquet_file(
        &probe_path,
        &probe_schema,
        4_096,
        &[make_batch(&probe_schema, vec![p_ks, p_ids, p_vals])],
    );

    let b_rows = 8_000usize;
    let b_ks: Vec<ScalarValue> = (0..b_rows)
        .map(|i| {
            if i.is_multiple_of(43) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((i % 1_000) as i64)
            }
        })
        .collect();
    let b_ids: Vec<ScalarValue> = (0..b_rows).map(|i| ScalarValue::Int64(i as i64)).collect();
    let b_flags: Vec<ScalarValue> = (0..b_rows)
        .map(|i| ScalarValue::Utf8(if i < 64 { "HOT".into() } else { "COLD".into() }))
        .collect();
    let b_notes: Vec<ScalarValue> = (0..b_rows)
        .map(|i| ScalarValue::Utf8(high_entropy_tag(i as u64 + 55, 32)))
        .collect();
    write_parquet_file(
        &build_path,
        &build_schema,
        4_096,
        &[make_batch(
            &build_schema,
            vec![b_ks, b_ids, b_flags, b_notes],
        )],
    );

    (probe_path, build_path)
}
