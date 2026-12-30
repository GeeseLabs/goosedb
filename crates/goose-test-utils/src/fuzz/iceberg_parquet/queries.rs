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

//! Randomized projection, filter-pushdown, nested-leaf-pruning, runtime-filter, and
//! footer-aggregate differential checks against the unpruned `arrow-rs` reference reader.

use std::cmp::Ordering;
use std::fs;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_io::ParquetTableSource;
use goose_io::test_utils::parquet_reader::ParquetTableSourceTestExt;
use goose_io::test_utils::parquet_reader::goose_parquet::ParquetReadOptions;
use goose_io::test_utils::parquet_reader::goose_parquet::ParquetReader;
use goose_io::test_utils::prefetch::ObjectStoreScanMode;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::cast;
use goose_ir::col;
use goose_ir::is_not_null;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::runtime::SplitMix64;
use goose_ir::scalar_fn;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::runtime_filter::RuntimeFilter;

use crate::ResultPolicy;
use crate::comparison::compare_rows;
use crate::comparison::compare_schemas;
use crate::fixtures::TestDir;
use crate::fixtures::batches_to_rows;
use crate::fixtures::collect_rows;
use crate::fixtures::compare_with_oracle;
use crate::fuzz::iceberg_parquet::corrupt::exercise_corruptions;
use crate::fuzz::iceberg_parquet::generator::ColKind;
use crate::fuzz::iceberg_parquet::generator::GeneratedColSpec;
use crate::fuzz::iceberg_parquet::generator::GeneratedParquetFile;
use crate::fuzz::iceberg_parquet::generator::derive_file_seed;
use crate::fuzz::iceberg_parquet::generator::generate_parquet_file;
use crate::fuzz::iceberg_parquet::generator::pre_mix_seed;
use crate::fuzz::iceberg_parquet::oracle::ReferenceTable;
use crate::fuzz::iceberg_parquet::oracle::decode_reference_parquet;

/// Summary counts returned by [`parquet_layout_differential`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ParquetFuzzReport {
    pub files: usize,
    pub queries: usize,
    pub mutations: usize,
}

impl ParquetFuzzReport {
    fn merge(&mut self, other: Self) {
        self.files += other.files;
        self.queries += other.queries;
        self.mutations += other.mutations;
    }
}

/// Runs the structured Parquet layout × pushdown & leaf-pruning differential fuzzer for `cases`
/// generated files derived from `seed`, plus structure-aware bit-flip & truncation resilience.
pub fn parquet_layout_differential(seed: u64, cases: usize) -> ParquetFuzzReport {
    if cases == 0 {
        return ParquetFuzzReport::default();
    }
    let workers = if cases >= 16 { 8 } else { 1 };
    if workers == 1 {
        return run_shard(seed, 0, cases, 1);
    }
    let mut total = ParquetFuzzReport::default();
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|worker| scope.spawn(move || run_shard(seed, worker, cases, workers)))
            .collect();
        for handle in handles {
            match handle.join() {
                Ok(report) => total.merge(report),
                Err(payload) => std::panic::resume_unwind(payload),
            }
        }
    });
    total
}

/// Target XOR discriminator used by `fuzz_smoke` for
/// `parquet_layout_pushdown_and_pruning_differential`.
const FUZZ_SMOKE_TARGET_XOR: u64 = 8;

fn run_shard(seed: u64, start: usize, cases: usize, stride: usize) -> ParquetFuzzReport {
    let dir = TestDir::new("fuzz-parquet-layout");
    let mut report = ParquetFuzzReport::default();
    let mut idx = start;
    while idx < cases {
        let file_seed = derive_file_seed(seed, idx);
        let mutate_sample = cases == 1 || (file_seed >> 16).is_multiple_of(4);
        match catch_unwind(AssertUnwindSafe(|| {
            verify_one_file(&dir, file_seed, mutate_sample)
        })) {
            Ok(one) => report.merge(one),
            Err(payload) => {
                let replay_seed = pre_mix_seed(seed, idx) ^ FUZZ_SMOKE_TARGET_XOR;
                let msg = crate::error::panic_message(payload.as_ref());
                panic!(
                    "replay=GOOSE_FUZZ_SMOKE_SEED={replay_seed} GOOSE_FUZZ_SMOKE_CASES=1 cargo test --locked -p goose-test-utils --test fuzz_smoke parquet_layout_pushdown_and_pruning_differential -- --exact --nocapture\n\
                     case={idx} file_seed={file_seed:#018x}\n{msg}"
                );
            }
        }
        idx += stride;
    }
    report
}

/// Replays one deterministic `file_seed` through every differential query and corruption check.
pub fn verify_parquet_file_seed(file_seed: u64) -> ParquetFuzzReport {
    let dir = TestDir::new("fuzz-parquet-single");
    verify_one_file(&dir, file_seed, true)
}

fn verify_one_file(dir: &TestDir, file_seed: u64, run_corruptions: bool) -> ParquetFuzzReport {
    let generated = generate_parquet_file(file_seed);
    let reference = decode_reference_parquet(generated.bytes.clone());
    assert_eq!(
        reference.rows.len(),
        generated.row_count,
        "reference row count mismatch for seed {:#018x} ({})",
        generated.file_seed,
        generated.summary
    );
    let mut rng = SplitMix64::new(generated.file_seed ^ 0xA5A5_5A5A_F00D_CAFE);

    let mut queries = 0usize;
    queries += check_direct_parquet_reader(&generated, &reference, &mut rng);
    queries += check_sql_table_source(dir, &generated, &reference, &mut rng);

    let mutations = if run_corruptions {
        exercise_corruptions(&generated, &mut rng)
    } else {
        0
    };

    ParquetFuzzReport {
        files: 1,
        queries,
        mutations,
    }
}

fn pick_below(rng: &mut SplitMix64, n: usize) -> usize {
    if n == 0 {
        0
    } else {
        (rng.next_u64() % n as u64) as usize
    }
}

fn random_projection(rng: &mut SplitMix64, ncols: usize, allow_nested: &[bool]) -> Vec<usize> {
    let candidates: Vec<usize> = (0..ncols).filter(|&i| allow_nested[i]).collect();
    if candidates.is_empty() {
        return vec![0];
    }
    let len = 1 + pick_below(rng, candidates.len().min(5));
    (0..len)
        .map(|_| candidates[pick_below(rng, candidates.len())])
        .collect()
}

fn project_reference_rows(rows: &[Vec<ScalarValue>], proj: &[usize]) -> Vec<Vec<ScalarValue>> {
    rows.iter()
        .map(|row| proj.iter().map(|&c| row[c].clone()).collect())
        .collect()
}

fn check_direct_parquet_reader(
    generated: &GeneratedParquetFile,
    reference: &ReferenceTable,
    rng: &mut SplitMix64,
) -> usize {
    let reader = ParquetReader::from_bytes(generated.bytes.clone()).unwrap_or_else(|e| {
        panic!(
            "ParquetReader::from_bytes failed ({}): {e}",
            generated.summary
        )
    });
    compare_schemas(&reference.schema, reader.schema())
        .unwrap_or_else(|e| panic!("ParquetReader schema mismatch ({}): {e}", generated.summary));

    let ncols = reference.schema.len();
    let all_allowed = vec![true; ncols];
    let mut queries = 0usize;

    // 1. Unfiltered permuted/duplicate subset projection with small batch size & bitwise float
    //    check.
    let proj = if pick_below(rng, 4) == 0 {
        (0..ncols).collect::<Vec<_>>()
    } else {
        random_projection(rng, ncols, &all_allowed)
    };
    let batch_size = [1usize, 2, 5, 17, 64][pick_below(rng, 5)];
    let batches = reader
        .read(&ParquetReadOptions {
            projection: Some(proj.clone()),
            filters: Vec::new(),
            runtime_filters: Vec::new(),
            batch_size,
        })
        .unwrap_or_else(|e| {
            panic!(
                "ParquetReader unfiltered read failed ({}): {e}",
                generated.summary
            )
        });
    let actual = batches_to_rows(&batches);
    let expected = project_reference_rows(&reference.rows, &proj);
    compare_rows(&expected, &actual, &ResultPolicy::ordered().bitwise()).unwrap_or_else(|e| {
        panic!(
            "ParquetReader unfiltered mismatch ({}) proj={proj:?} batch_size={batch_size}:\n{e}",
            generated.summary
        )
    });
    queries += 1;

    // 2. Empty projection row-count check.
    let empty_batches = reader
        .read(&ParquetReadOptions {
            projection: Some(Vec::new()),
            filters: Vec::new(),
            runtime_filters: Vec::new(),
            batch_size: 13,
        })
        .unwrap_or_else(|e| {
            panic!(
                "ParquetReader empty projection failed ({}): {e}",
                generated.summary
            )
        });
    let empty_rows: usize = empty_batches.iter().map(RowVector::active_rows).sum();
    assert_eq!(
        empty_rows,
        reference.rows.len(),
        "ParquetReader empty projection row count mismatch ({})",
        generated.summary
    );
    queries += 1;

    // 3. Direct pushdown Expr + exact RuntimeFilter check (including unprojected filter columns).
    let (filters, rfs, mask) = build_direct_reader_filters(generated, reference, rng);
    if !filters.is_empty() || !rfs.is_empty() {
        let proj2 = random_projection(rng, ncols, &all_allowed);
        let filtered_batches = reader
            .read(&ParquetReadOptions {
                projection: Some(proj2.clone()),
                filters: filters.clone(),
                runtime_filters: rfs.clone(),
                batch_size: [1usize, 3, 19, 64][pick_below(rng, 4)],
            })
            .unwrap_or_else(|e| {
                panic!(
                    "ParquetReader filtered read failed ({}) filters={filters:?} rfs={rfs:?}: {e}",
                    generated.summary
                )
            });
        let actual_filtered = batches_to_rows(&filtered_batches);
        let expected_filtered: Vec<Vec<ScalarValue>> = reference
            .rows
            .iter()
            .enumerate()
            .filter(|(r, _)| mask[*r])
            .map(|(_, row)| proj2.iter().map(|&c| row[c].clone()).collect())
            .collect();
        compare_rows(
            &expected_filtered,
            &actual_filtered,
            &ResultPolicy::ordered().bitwise(),
        )
        .unwrap_or_else(|e| {
            panic!(
                "ParquetReader filtered mismatch ({}) proj={proj2:?} filters={filters:?} rfs={rfs:?}:\n{e}",
                generated.summary
            )
        });
        queries += 1;
    }

    queries
}

fn build_direct_reader_filters(
    generated: &GeneratedParquetFile,
    reference: &ReferenceTable,
    rng: &mut SplitMix64,
) -> (Vec<Expr>, Vec<RuntimeFilter>, Vec<bool>) {
    let nrows = reference.rows.len();
    let mut keep = vec![true; nrows];
    let mut filters = Vec::new();
    let mut rfs = Vec::new();

    // Pick up to 2 scalar columns for exact early predicates.
    let scalar_cols: Vec<usize> = generated
        .columns
        .iter()
        .enumerate()
        .filter(|(_, c)| !c.kind.is_nested())
        .map(|(i, _)| i)
        .collect();

    for _ in 0..1 + pick_below(rng, 2) {
        if scalar_cols.is_empty() {
            break;
        }
        let col_idx = scalar_cols[pick_below(rng, scalar_cols.len())];
        let field = reference.schema.field(col_idx);
        if let Some((expr, pred_mask)) = synthesize_direct_scalar_filter(
            &field.name,
            &field.data_type,
            col_idx,
            &reference.rows,
            rng,
        ) {
            for (k, m) in keep.iter_mut().zip(pred_mask) {
                *k &= m;
            }
            filters.push(expr);
        }
    }

    // Add a struct filter (`CAST(s_obj['b'] AS INT) <op> lit`) when `StructProfile` is present.
    if let Some((s_idx, s_col)) = generated
        .columns
        .iter()
        .enumerate()
        .find(|(_, c)| matches!(c.kind, ColKind::StructProfile))
        && pick_below(rng, 2) == 0
    {
        let pivot = [-15_i32, 0, 7, 25][pick_below(rng, 4)];
        let op = [BinaryOp::Gt, BinaryOp::LtEq, BinaryOp::Eq, BinaryOp::NotEq][pick_below(rng, 4)];
        let get_b = scalar_fn(
            ScalarFunc::VariantGetField,
            vec![col(&s_col.name), lit("b")],
        );
        let cast_b = cast(get_b, DataType::Int32);
        let expr = Expr::BinaryExpr {
            left: Box::new(cast_b),
            op,
            right: Box::new(lit(pivot)),
            data_type: DataType::Boolean,
        };
        let target = ScalarValue::Int32(pivot);
        for (r, row) in reference.rows.iter().enumerate() {
            let b_val = extract_struct_int_field(&row[s_idx], "b");
            let matches = b_val
                .and_then(|v| eval_cmp_op(&ScalarValue::Int32(v), op, &target))
                .unwrap_or(false);
            keep[r] &= matches;
        }
        filters.push(expr);
    }

    // Add an exact RuntimeFilter on `id` (~50% of files).
    if pick_below(rng, 2) == 0
        && let Some(id_idx) = reference.schema.index_of("id")
    {
        let id_field = reference.schema.field(id_idx);
        if pick_below(rng, 8) == 0 {
            rfs.push(RuntimeFilter::empty_for_type(
                &id_field.name,
                &id_field.data_type,
            ));
            keep.fill(false);
        } else {
            match &id_field.data_type {
                DataType::Int32 => {
                    let mut keys = sample_i32_keys(id_idx, &reference.rows, rng);
                    keys.push(117);
                    let rf = RuntimeFilter::from_i32_keys(&id_field.name, &keys);
                    if rf.is_exact() {
                        for (r, row) in reference.rows.iter().enumerate() {
                            keep[r] &=
                                matches!(row[id_idx], ScalarValue::Int32(v) if keys.contains(&v));
                        }
                        rfs.push(rf);
                    }
                }
                DataType::Int64 => {
                    let mut keys = sample_i64_keys(id_idx, &reference.rows, rng);
                    keys.push(117);
                    let rf = RuntimeFilter::from_i64_keys(&id_field.name, &keys);
                    if rf.is_exact() {
                        for (r, row) in reference.rows.iter().enumerate() {
                            keep[r] &=
                                matches!(row[id_idx], ScalarValue::Int64(v) if keys.contains(&v));
                        }
                        rfs.push(rf);
                    }
                }
                _ => {}
            }
        }
    }

    (filters, rfs, keep)
}

fn extract_struct_int_field(cell: &ScalarValue, field_name: &str) -> Option<i32> {
    let ScalarValue::Variant(v) = cell else {
        return None;
    };
    let goose_ir::variant::VariantRef::Object(obj) = v.as_ref() else {
        return None;
    };
    let val = obj.get(field_name)?;
    match val {
        goose_ir::variant::VariantRef::Int(n) => i32::try_from(n).ok(),
        goose_ir::variant::VariantRef::UInt(n) => i32::try_from(n).ok(),
        _ => None,
    }
}

fn sample_i32_keys(col_idx: usize, rows: &[Vec<ScalarValue>], rng: &mut SplitMix64) -> Vec<i32> {
    let present: Vec<i32> = rows
        .iter()
        .filter_map(|r| match r[col_idx] {
            ScalarValue::Int32(v) if (-10_000..=10_000).contains(&v) => Some(v),
            _ => None,
        })
        .collect();
    if present.is_empty() {
        return vec![-5, 0, 42];
    }
    let count = 1 + pick_below(rng, 4);
    (0..count)
        .map(|_| present[pick_below(rng, present.len())])
        .collect()
}

fn sample_i64_keys(col_idx: usize, rows: &[Vec<ScalarValue>], rng: &mut SplitMix64) -> Vec<i64> {
    let present: Vec<i64> = rows
        .iter()
        .filter_map(|r| match r[col_idx] {
            ScalarValue::Int64(v) if (-10_000..=10_000).contains(&v) => Some(v),
            _ => None,
        })
        .collect();
    if present.is_empty() {
        return vec![-5, 0, 42];
    }
    let count = 1 + pick_below(rng, 4);
    (0..count)
        .map(|_| present[pick_below(rng, present.len())])
        .collect()
}

fn eval_cmp_op(lhs: &ScalarValue, op: BinaryOp, rhs: &ScalarValue) -> Option<bool> {
    if lhs.is_null() || rhs.is_null() {
        return None;
    }
    let ord = lhs.sql_partial_cmp(rhs)?;
    Some(match op {
        BinaryOp::Eq => ord == Ordering::Equal,
        BinaryOp::NotEq => ord != Ordering::Equal,
        BinaryOp::Lt => ord == Ordering::Less,
        BinaryOp::LtEq => matches!(ord, Ordering::Less | Ordering::Equal),
        BinaryOp::Gt => ord == Ordering::Greater,
        BinaryOp::GtEq => matches!(ord, Ordering::Greater | Ordering::Equal),
        _ => return None,
    })
}

fn pick_probe_scalar(
    dt: &DataType,
    col_idx: usize,
    rows: &[Vec<ScalarValue>],
    rng: &mut SplitMix64,
) -> ScalarValue {
    let non_null: Vec<&ScalarValue> = rows
        .iter()
        .map(|r| &r[col_idx])
        .filter(|v| !v.is_null())
        .collect();
    if !non_null.is_empty() && pick_below(rng, 3) != 0 {
        return (*non_null[pick_below(rng, non_null.len())]).clone();
    }
    match dt {
        DataType::Boolean => ScalarValue::Boolean(rng.next_u64() & 1 == 1),
        DataType::Int32 => ScalarValue::Int32([-100, -1, 0, 1, 17, 42, 999][pick_below(rng, 7)]),
        DataType::Int64 => ScalarValue::Int64([-1000, -1, 0, 1, 42, 117, 5000][pick_below(rng, 7)]),
        DataType::Float32 => ScalarValue::Float32(
            [-0.0_f32, 0.0, 1.0, -42.25, f32::INFINITY, f32::NAN][pick_below(rng, 6)],
        ),
        DataType::Float64 => ScalarValue::Float64(
            [-0.0_f64, 0.0, 2.75, -128.125, f64::INFINITY, f64::NAN][pick_below(rng, 6)],
        ),
        DataType::Decimal(p, s) => ScalarValue::Decimal128(
            [-500_i128, -1, 0, 1, 42, 12_345][pick_below(rng, 6)]
                % (10_i128.pow(u32::from(*p)) - 1).max(1),
            *p,
            *s,
        ),
        DataType::Date32 => ScalarValue::Date32([-365, 0, 1000, 19_000][pick_below(rng, 4)]),
        DataType::TimestampMicros => ScalarValue::TimestampMicros(
            1_700_000_000_000_000 + (pick_below(rng, 100) as i64) * 1000,
        ),
        DataType::Utf8 => ScalarValue::Utf8(
            [
                "",
                "a",
                "ab",
                "prefix_aaaa_0001_long_view",
                "héllo_世界",
                "nonexistent_probe_key",
            ][pick_below(rng, 6)]
            .to_owned(),
        ),
        DataType::Binary => ScalarValue::Binary(
            [
                &b""[..],
                &b"\x00"[..],
                &b"\x7f\x80"[..],
                &b"\xff"[..],
                &b"missing_bytes"[..],
            ][pick_below(rng, 5)]
            .to_vec(),
        ),
        other => panic!("unexpected scalar probe type: {other:?}"),
    }
}

fn synthesize_direct_scalar_filter(
    col_name: &str,
    dt: &DataType,
    col_idx: usize,
    rows: &[Vec<ScalarValue>],
    rng: &mut SplitMix64,
) -> Option<(Expr, Vec<bool>)> {
    let choice = pick_below(rng, 9);
    match choice {
        0 => {
            let mask = rows.iter().map(|r| r[col_idx].is_null()).collect();
            Some((is_null(col(col_name)), mask))
        }
        1 => {
            let mask = rows.iter().map(|r| !r[col_idx].is_null()).collect();
            Some((is_not_null(col(col_name)), mask))
        }
        2 => {
            let v1 = pick_probe_scalar(dt, col_idx, rows, rng);
            let v2 = pick_probe_scalar(dt, col_idx, rows, rng);
            let v3 = pick_probe_scalar(dt, col_idx, rows, rng);
            let set = [v1, v2, v3];
            let mask = rows
                .iter()
                .map(|r| {
                    let cell = &r[col_idx];
                    !cell.is_null()
                        && set
                            .iter()
                            .any(|s| eval_cmp_op(cell, BinaryOp::Eq, s) == Some(true))
                })
                .collect();
            let expr = Expr::InList {
                expr: Box::new(col(col_name)),
                list: set.into_iter().map(Expr::Literal).collect(),
                negated: false,
            };
            Some((expr, mask))
        }
        3 if *dt == DataType::Utf8 => {
            let prefix =
                ["", "a", "prefix_aaaa", "ord_000", "héllo", "missing_"][pick_below(rng, 6)];
            let pattern = format!("{prefix}%");
            let mask = rows
                .iter()
                .map(|r| matches!(&r[col_idx], ScalarValue::Utf8(s) if s.starts_with(prefix)))
                .collect();
            let expr = scalar_fn(ScalarFunc::Like, vec![col(col_name), lit(pattern)]);
            Some((expr, mask))
        }
        _ => {
            let op = [
                BinaryOp::Eq,
                BinaryOp::NotEq,
                BinaryOp::Lt,
                BinaryOp::LtEq,
                BinaryOp::Gt,
                BinaryOp::GtEq,
            ][pick_below(rng, 6)];
            let probe = pick_probe_scalar(dt, col_idx, rows, rng);
            let mask = rows
                .iter()
                .map(|r| eval_cmp_op(&r[col_idx], op, &probe).unwrap_or(false))
                .collect();
            let expr = Expr::BinaryExpr {
                left: Box::new(col(col_name)),
                op,
                right: Box::new(Expr::Literal(probe)),
                data_type: DataType::Boolean,
            };
            Some((expr, mask))
        }
    }
}

fn check_sql_table_source(
    dir: &TestDir,
    generated: &GeneratedParquetFile,
    reference: &ReferenceTable,
    rng: &mut SplitMix64,
) -> usize {
    let mut ref_ctx = SessionContext::new();
    ref_ctx.register_memory("t", reference.schema.clone(), vec![reference.batch.clone()]);
    let build_batch = make_join_build_batch(reference, rng);
    let build_schema = build_batch.schema.as_ref().clone();
    ref_ctx.register_memory("u", build_schema.clone(), vec![build_batch.clone()]);

    let batch_size = [1usize, 3, 7, 17, 64, 512][pick_below(rng, 6)];
    let num_drivers = [1usize, 2, 4][pick_below(rng, 3)];
    let exec_cfg = ExecutionConfig {
        batch_size,
        num_drivers,
        ..Default::default()
    };
    let mut pq_ctx = SessionContext::with_config(exec_cfg);
    pq_ctx.register_memory("u", build_schema, vec![build_batch]);

    // Exercise local-file `ParquetTableSource::open`, object-store `NaiveSerial`, and
    // object-store `AsyncPrefetchCoalesced` deterministically from `file_seed` so single-case
    // `GOOSE_FUZZ_SMOKE_CASES=1` replay uses the identical storage backend.
    let backend_mode = (generated.file_seed as usize) % 3;
    let source = if backend_mode == 0 {
        let path = dir.join(format!("case_{:016x}.parquet", generated.file_seed));
        fs::write(&path, generated.bytes.as_ref()).expect("write temp parquet file");
        ParquetTableSource::open("t", vec![path]).unwrap_or_else(|e| {
            panic!(
                "ParquetTableSource::open failed ({}): {e}",
                generated.summary
            )
        })
    } else {
        let mut src =
            ParquetTableSource::from_bytes("t", generated.bytes.clone()).unwrap_or_else(|e| {
                panic!(
                    "ParquetTableSource::from_bytes failed ({}): {e}",
                    generated.summary
                )
            });
        src.object_store_opts_mut().mode = if backend_mode == 1 {
            ObjectStoreScanMode::AsyncPrefetchCoalesced
        } else {
            ObjectStoreScanMode::NaiveSerial
        };
        src
    };
    pq_ctx.register_table("t", Arc::new(source));

    let mut sql_list = Vec::with_capacity(8);

    // Query 1: Projected column subsets & permuted/duplicated column order.
    let select_proj = build_projected_select_list(&generated.columns, rng, false);
    sql_list.push(format!("SELECT {select_proj} FROM t"));

    // If the file has nested columns, also run a scalar-only projection + filter query
    // specifically to exercise `native_scalar_layout` on a file with nested Parquet fields!
    if generated.has_nested {
        let scalar_proj = build_projected_select_list(&generated.columns, rng, true);
        let scalar_where = build_sql_where_clause(generated, reference, rng, false);
        sql_list.push(format!("SELECT {scalar_proj} FROM t WHERE {scalar_where}"));
    }

    // Queries 2 & 3: Randomized pushdown filters (conjunctions, disjunctions, IN, NOT IN,
    // BETWEEN, IS NULL/IS NOT NULL, LIKE, shifted arithmetic, float -0.0/NaN).
    for _ in 0..2 {
        let proj = build_projected_select_list(&generated.columns, rng, false);
        let pred = build_sql_where_clause(generated, reference, rng, generated.has_nested);
        sql_list.push(format!("SELECT {proj} FROM t WHERE {pred}"));
    }

    // Query 4: Nested Variant leaf reads + Struct pushdown filters.
    if generated.has_nested {
        let leaf_select = build_variant_leaf_select_list(&generated.columns);
        let nested_where = build_nested_where_clause(generated, reference, rng);
        sql_list.push(format!("SELECT {leaf_select} FROM t WHERE {nested_where}"));
    }

    // Query 5: Pure MIN/MAX footer-only extrema query (`exact_column_endpoints`).
    if let Some(extrema_sql) = build_footer_extrema_sql(&generated.columns) {
        sql_list.push(extrema_sql);
    }

    // Query 6: Mixed COUNT(*), COUNT(c), MIN(c), MAX(c) footer aggregate query
    // (`footer_aggregate`).
    if let Some(agg_sql) = build_footer_mixed_agg_sql(&generated.columns) {
        sql_list.push(agg_sql);
    }

    // Query 7: Hash join against `u` exercising runtime-filter generation & scan pushdown.
    if (generated.file_seed >> 8).is_multiple_of(3) {
        let id_is_i32 = generated
            .columns
            .iter()
            .find(|c| c.name == "id")
            .is_some_and(|c| matches!(c.kind, ColKind::Int32));
        let join_col = if id_is_i32 { "k32" } else { "k" };
        let proj = build_table_qualified_select(&generated.columns, rng);
        sql_list.push(format!(
            "SELECT {proj} FROM t JOIN u ON t.id = u.{join_col}"
        ));
    }

    for (q_idx, sql) in sql_list.iter().enumerate() {
        // Every 4th query also runs through the independent row-by-row `eval_oracle` interpreter
        // in addition to `MemoryTableSource` SQL execution.
        if q_idx == 1 {
            if let Err(err) = compare_with_oracle(&ref_ctx, &[&pq_ctx], sql) {
                panic!(
                    "Parquet SQL vs eval_oracle mismatch ({}) backend={backend_mode} \
                     batch_size={batch_size} drivers={num_drivers}\nSQL: {sql}\n{err}",
                    generated.summary
                );
            }
        } else {
            let expected = collect_rows(&ref_ctx, sql);
            let actual = collect_rows(&pq_ctx, sql);
            let checked = compare_schemas(&expected.schema, &actual.schema)
                .and_then(|()| compare_rows(&expected.rows, &actual.rows, &expected.policy()));
            if let Err(err) = checked {
                panic!(
                    "Parquet SQL differential mismatch ({}) backend={backend_mode} \
                     batch_size={batch_size} drivers={num_drivers}\nSQL: {sql}\n{err}",
                    generated.summary
                );
            }
        }
    }

    sql_list.len()
}

fn make_join_build_batch(reference: &ReferenceTable, rng: &mut SplitMix64) -> RowVector {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("k32", DataType::Int32, true),
    ]);
    let mut k64 = vec![
        ScalarValue::Int64(-10),
        ScalarValue::Int64(0),
        ScalarValue::Int64(42),
    ];
    let mut k32 = vec![
        ScalarValue::Int32(-10),
        ScalarValue::Int32(0),
        ScalarValue::Int32(42),
    ];
    let id_idx = reference.schema.index_of("id").unwrap_or(0);
    for _ in 0..3 {
        if !reference.rows.is_empty() {
            let r = pick_below(rng, reference.rows.len());
            match reference.rows[r][id_idx] {
                ScalarValue::Int64(v) => {
                    k64.push(ScalarValue::Int64(v));
                    k32.push(ScalarValue::Int32(
                        v.clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as i32,
                    ));
                }
                ScalarValue::Int32(v) => {
                    k64.push(ScalarValue::Int64(i64::from(v)));
                    k32.push(ScalarValue::Int32(v));
                }
                _ => {}
            }
        }
    }
    RowVector::new(
        Arc::new(schema),
        vec![
            Vector::from_scalars(&DataType::Int64, &k64).expect("k64 vector"),
            Vector::from_scalars(&DataType::Int32, &k32).expect("k32 vector"),
        ],
    )
    .expect("join build RowVector")
}

fn build_projected_select_list(
    cols: &[GeneratedColSpec],
    rng: &mut SplitMix64,
    scalars_only: bool,
) -> String {
    let pool: Vec<&GeneratedColSpec> = cols
        .iter()
        .filter(|c| !scalars_only || !c.kind.is_nested())
        .collect();
    let count = 1 + pick_below(rng, pool.len().min(5));
    (0..count)
        .map(|i| {
            let col = pool[pick_below(rng, pool.len())];
            format!("{} AS out_{i}", col.name)
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn build_table_qualified_select(cols: &[GeneratedColSpec], rng: &mut SplitMix64) -> String {
    let count = 1 + pick_below(rng, cols.len().min(4));
    (0..count)
        .map(|i| {
            let col = &cols[pick_below(rng, cols.len())];
            format!("t.{} AS j_{i}", col.name)
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn build_variant_leaf_select_list(cols: &[GeneratedColSpec]) -> String {
    let mut items = vec!["id".to_owned()];
    for col in cols {
        match col.kind {
            ColKind::StructProfile => {
                items.push(format!("{}['b']::INT AS sb", col.name));
                items.push(format!(
                    "TRY_CAST({}['label'] AS INT) AS slabel_i",
                    col.name
                ));
                items.push(format!("{}['nested']['x']::BIGINT AS snx", col.name));
            }
            ColKind::ListInt32 => {
                items.push(format!("{}[1]::INT AS l1", col.name));
                items.push(format!("{}[2]::INT AS l2", col.name));
            }
            ColKind::ListStruct => {
                items.push(format!("{}[1]['k']::INT AS lsk", col.name));
                items.push(format!("{}[1]['v']::VARCHAR AS lsv", col.name));
            }
            ColKind::MapInt32Utf8 => {
                items.push(format!("{}['1']::VARCHAR AS m1", col.name));
                items.push(format!("{}['2']::VARCHAR AS m2", col.name));
            }
            ColKind::MapUtf8Int32 => {
                items.push(format!("{}['k1']::INT AS mk1", col.name));
                items.push(format!("{}['tier']::INT AS mtier", col.name));
            }
            _ => {}
        }
    }
    items.join(", ")
}

fn supports_min_max_sql(kind: &ColKind) -> bool {
    !kind.is_nested() && !matches!(kind, ColKind::Boolean)
}

fn build_footer_extrema_sql(cols: &[GeneratedColSpec]) -> Option<String> {
    let items: Vec<String> = cols
        .iter()
        .filter(|c| supports_min_max_sql(&c.kind))
        .take(4)
        .enumerate()
        .map(|(i, c)| format!("MIN({0}) AS min_{i}, MAX({0}) AS max_{i}", c.name))
        .collect();
    (!items.is_empty()).then(|| format!("SELECT {} FROM t", items.join(", ")))
}

fn build_footer_mixed_agg_sql(cols: &[GeneratedColSpec]) -> Option<String> {
    let mut items = vec!["COUNT(*) AS cnt_all".to_owned()];
    for (i, col) in cols
        .iter()
        .filter(|c| !c.kind.is_nested())
        .take(3)
        .enumerate()
    {
        items.push(format!("COUNT({}) AS cnt_{i}", col.name));
        if supports_min_max_sql(&col.kind) {
            items.push(format!("MIN({}) AS mn_{i}", col.name));
            items.push(format!("MAX({}) AS mx_{i}", col.name));
        }
    }
    Some(format!("SELECT {} FROM t", items.join(", ")))
}

fn build_nested_where_clause(
    generated: &GeneratedParquetFile,
    reference: &ReferenceTable,
    rng: &mut SplitMix64,
) -> String {
    let mut terms = Vec::new();
    if let Some(s_col) = generated
        .columns
        .iter()
        .find(|c| matches!(c.kind, ColKind::StructProfile))
    {
        match pick_below(rng, 5) {
            0 => terms.push(format!("{}['b']::INT > -10", s_col.name)),
            1 => terms.push(format!("TRY_CAST({}['label'] AS INT) >= 0", s_col.name)),
            2 => terms.push(format!("{}['label']::VARCHAR = 'alpha'", s_col.name)),
            3 => terms.push(format!("{} IS NOT NULL", s_col.name)),
            _ => terms.push(format!(
                "({0} IS NULL OR {0}['nested']['x']::BIGINT >= -200)",
                s_col.name
            )),
        }
    }
    if terms.is_empty() || pick_below(rng, 2) == 0 {
        terms.push(single_sql_predicate(generated, reference, rng, false));
    }
    terms.join(" AND ")
}

fn build_sql_where_clause(
    generated: &GeneratedParquetFile,
    reference: &ReferenceTable,
    rng: &mut SplitMix64,
    allow_nested: bool,
) -> String {
    let p1 = single_sql_predicate(generated, reference, rng, allow_nested);
    match pick_below(rng, 4) {
        0 => p1,
        1 | 2 => {
            let p2 = single_sql_predicate(generated, reference, rng, allow_nested);
            format!("({p1}) AND ({p2})")
        }
        _ => {
            let p2 = single_sql_predicate(generated, reference, rng, allow_nested);
            format!("({p1}) OR ({p2})")
        }
    }
}

fn sql_literal(val: &ScalarValue, dt: &DataType) -> Option<String> {
    if val.is_null() {
        return None;
    }
    Some(match val {
        ScalarValue::Boolean(b) => if *b { "TRUE" } else { "FALSE" }.to_owned(),
        ScalarValue::Int32(n) => format!("CAST({n} AS INT)"),
        ScalarValue::Int64(n) => format!("CAST({n} AS BIGINT)"),
        ScalarValue::Float32(f) => {
            if f.is_nan() {
                "CAST('NaN' AS FLOAT)".to_owned()
            } else if *f == f32::INFINITY {
                "CAST('Infinity' AS FLOAT)".to_owned()
            } else if *f == f32::NEG_INFINITY {
                "CAST('-Infinity' AS FLOAT)".to_owned()
            } else if *f == 0.0 && f.is_sign_negative() {
                "CAST('-0.0' AS FLOAT)".to_owned()
            } else {
                format!("CAST({f:?} AS FLOAT)")
            }
        }
        ScalarValue::Float64(f) => {
            if f.is_nan() {
                "CAST('NaN' AS DOUBLE)".to_owned()
            } else if *f == f64::INFINITY {
                "CAST('Infinity' AS DOUBLE)".to_owned()
            } else if *f == f64::NEG_INFINITY {
                "CAST('-Infinity' AS DOUBLE)".to_owned()
            } else if *f == 0.0 && f.is_sign_negative() {
                "CAST('-0.0' AS DOUBLE)".to_owned()
            } else {
                format!("CAST({f:?} AS DOUBLE)")
            }
        }
        ScalarValue::Decimal128(_, p, s) => {
            let text = val.to_string();
            format!("CAST('{text}' AS DECIMAL({p}, {s}))")
        }
        ScalarValue::Date32(days) => {
            // `DATE '1970-01-01' + INTERVAL '<days>' DAY` avoids date-string formatting pitfalls.
            format!("(DATE '1970-01-01' + INTERVAL '{days}' DAY)")
        }
        ScalarValue::TimestampMicros(us) => {
            let secs = us.div_euclid(1_000_000);
            let rem = us.rem_euclid(1_000_000);
            format!(
                "(TIMESTAMP '1970-01-01 00:00:00' + INTERVAL '{secs}' SECOND + INTERVAL '{rem}' MICROSECOND)"
            )
        }
        ScalarValue::Utf8(s) => {
            if s.chars().any(char::is_control) {
                return None;
            }
            let escaped = s.replace('\'', "''");
            let _ = dt;
            format!("'{escaped}'")
        }
        ScalarValue::Binary(bytes) => {
            let mut hex = String::with_capacity(bytes.len() * 2 + 3);
            hex.push_str("X'");
            for b in bytes {
                use std::fmt::Write as _;
                let _ = write!(hex, "{b:02x}");
            }
            hex.push('\'');
            hex
        }
        _ => return None,
    })
}

fn single_sql_predicate(
    generated: &GeneratedParquetFile,
    reference: &ReferenceTable,
    rng: &mut SplitMix64,
    allow_nested: bool,
) -> String {
    let candidates: Vec<usize> = generated
        .columns
        .iter()
        .enumerate()
        .filter(|(_, c)| allow_nested || !c.kind.is_nested())
        .map(|(i, _)| i)
        .collect();
    let idx = candidates[pick_below(rng, candidates.len())];
    let spec = &generated.columns[idx];
    if spec.kind.is_nested() {
        return match spec.kind {
            ColKind::StructProfile if pick_below(rng, 2) == 0 => {
                let bound = [-20, 0, 10, 35][pick_below(rng, 4)];
                format!("{}['b']::INT >= {bound}", spec.name)
            }
            _ if pick_below(rng, 2) == 0 => format!("{} IS NOT NULL", spec.name),
            _ => format!("{} IS NULL", spec.name),
        };
    }

    let dt = &reference.schema.field(idx).data_type;
    let choice = pick_below(rng, 10);
    if choice == 0 {
        return format!("{} IS NULL", spec.name);
    }
    if choice == 1 {
        return format!("{} IS NOT NULL", spec.name);
    }

    // Shifted integer predicate (`col + 1 > lit` / `col - 2 = lit`) exercising `filter::shifted`.
    if choice == 2
        && matches!(dt, DataType::Int32 | DataType::Int64)
        && let Some(probe) = safe_shifted_sql_predicate(&spec.name, dt, idx, &reference.rows, rng)
    {
        return probe;
    }

    // String LIKE / NOT LIKE / STARTS_WITH.
    if choice == 3 && *dt == DataType::Utf8 {
        let pat = ["a%", "prefix_aaaa%", "%long_view", "ord_00%", "héllo%"][pick_below(rng, 5)];
        return if pick_below(rng, 3) == 0 {
            format!("{} NOT LIKE '{pat}'", spec.name)
        } else {
            format!("{} LIKE '{pat}'", spec.name)
        };
    }

    let v1 = pick_probe_scalar(dt, idx, &reference.rows, rng);
    let Some(lit1) = sql_literal(&v1, dt) else {
        return format!("{} IS NOT NULL", spec.name);
    };

    match choice {
        4 => {
            let v2 = pick_probe_scalar(dt, idx, &reference.rows, rng);
            let v3 = pick_probe_scalar(dt, idx, &reference.rows, rng);
            let mut list = vec![lit1];
            if let Some(l2) = sql_literal(&v2, dt) {
                list.push(l2);
            }
            if let Some(l3) = sql_literal(&v3, dt) {
                list.push(l3);
            }
            let kw = if pick_below(rng, 4) == 0 {
                "NOT IN"
            } else {
                "IN"
            };
            format!("{} {kw} ({})", spec.name, list.join(", "))
        }
        5 => {
            let v2 = pick_probe_scalar(dt, idx, &reference.rows, rng);
            if let Some(lit2) = sql_literal(&v2, dt) {
                let (lo, hi) = if v1.sql_partial_cmp(&v2) == Some(Ordering::Greater) {
                    (lit2, lit1)
                } else {
                    (lit1, lit2)
                };
                let kw = if pick_below(rng, 4) == 0 {
                    "NOT BETWEEN"
                } else {
                    "BETWEEN"
                };
                format!("{} {kw} {lo} AND {hi}", spec.name)
            } else {
                format!("{} = {lit1}", spec.name)
            }
        }
        6 => {
            let kw = if pick_below(rng, 2) == 0 {
                "IS DISTINCT FROM"
            } else {
                "IS NOT DISTINCT FROM"
            };
            format!("{} {kw} {lit1}", spec.name)
        }
        _ => {
            let op = ["=", "<>", "<", "<=", ">", ">="][pick_below(rng, 6)];
            format!("{} {op} {lit1}", spec.name)
        }
    }
}

fn safe_shifted_sql_predicate(
    col_name: &str,
    dt: &DataType,
    col_idx: usize,
    rows: &[Vec<ScalarValue>],
    rng: &mut SplitMix64,
) -> Option<String> {
    let safe = rows.iter().all(|r| match &r[col_idx] {
        ScalarValue::Int32(v) => *v > i32::MIN + 16 && *v < i32::MAX - 16,
        ScalarValue::Int64(v) => *v > i64::MIN + 16 && *v < i64::MAX - 16,
        ScalarValue::Null(_) => true,
        _ => false,
    });
    if !safe {
        return None;
    }
    let delta = [1, 2, 5][pick_below(rng, 3)];
    let bound = [-50, 0, 17, 100][pick_below(rng, 4)];
    let sign = if pick_below(rng, 2) == 0 { "+" } else { "-" };
    let op = ["=", "<>", "<", "<=", ">", ">="][pick_below(rng, 6)];
    Some(match dt {
        DataType::Int32 => {
            format!("({col_name} {sign} CAST({delta} AS INT)) {op} CAST({bound} AS INT)")
        }
        DataType::Int64 => {
            format!("({col_name} {sign} CAST({delta} AS BIGINT)) {op} CAST({bound} AS BIGINT)")
        }
        _ => return None,
    })
}
