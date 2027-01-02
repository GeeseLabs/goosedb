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

//! Fast (< 15s) regression benchmark suite covering core specialized execution kernels:
//! multi-small-page native Parquet decoding, `.goose` `Decimal64`/dictionary scans,
//! high-cardinality multithreaded radix `HashAgg` and sharded direct `HashJoin`,
//! `ROLLUP` over pre-grouped input with bounded `WindowTopN`, ordered-prefix `Window`,
//! and `SetOpDedup` (`INTERSECT`/`EXCEPT`).

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_exec::FastPath;
use goose_exec::FastPathSet;
use goose_io::AdaptiveEncoderConfig;
use goose_io::GooseSortKey;
use goose_io::GooseWriteOptions;
use goose_io::write_adaptive_parquet_file;
use goose_io::write_goose_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkWriteMode;
use goose_session::SessionContext;
use goose_test_utils::fixtures::SplitMixRng;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::QUICK_BENCH_ROWS;
use super::WorkloadDef;
use super::dataset::load_matching_manifest;
use super::dataset::save_manifest;
use crate::BenchError;

const FAST_PATHS_MANIFEST_VERSION: u32 = 2;
const SHARDED_BUILD_MIN_ROWS: usize = 140_000;

#[derive(Debug, Clone)]
pub struct FastKernelsDataset {
    pub parquet_multipage: PathBuf,
    pub goose_dec_dict: PathBuf,
    pub goose_sorted_seq: PathBuf,
    pub dim_direct: PathBuf,
    pub dim_sharded: PathBuf,
    pub set_right: PathBuf,
    pub total_bytes: u64,
    pub cache_reused: bool,
}

fn direct_dim_row_count(rows: usize) -> usize {
    (rows / 4).clamp(1, 32_768)
}

fn sharded_dim_row_count(rows: usize) -> usize {
    if rows >= QUICK_BENCH_ROWS {
        rows.max(SHARDED_BUILD_MIN_ROWS)
    } else {
        rows.max(1)
    }
}

/// Generates or loads the deterministic fast-path regression dataset under `dir/fast_paths`.
pub fn generate_or_load_fast_kernels_dataset(
    dir: &Path,
    seed: u64,
    rows: usize,
    row_group_size: usize,
) -> exn::Result<FastKernelsDataset, BenchError> {
    let sub = dir.join("fast_paths");
    std::fs::create_dir_all(&sub)
        .map_err(|e| BenchError::internal(format!("Failed to create {}: {e}", sub.display())))?;

    let parquet_multipage = sub.join("parquet_multipage.parquet");
    let goose_dec_dict = sub.join("goose_dec_dict.goose");
    let goose_sorted_seq = sub.join("goose_sorted_seq.goose");
    let dim_direct = sub.join("dim_direct.goose");
    let dim_sharded = sub.join("dim_sharded.goose");
    let set_right = sub.join("set_right.goose");
    let manifest_path = sub.join("fast_paths_manifest.json");
    let files = [
        parquet_multipage.as_path(),
        goose_dec_dict.as_path(),
        goose_sorted_seq.as_path(),
        dim_direct.as_path(),
        dim_sharded.as_path(),
        set_right.as_path(),
    ];

    if let Some(total_bytes) = load_matching_manifest(
        &manifest_path,
        &files,
        FAST_PATHS_MANIFEST_VERSION,
        seed,
        rows,
        row_group_size,
    ) {
        return Ok(FastKernelsDataset {
            parquet_multipage,
            goose_dec_dict,
            goose_sorted_seq,
            dim_direct,
            dim_sharded,
            set_right,
            total_bytes,
            cache_reused: true,
        });
    }

    let mut rng = SplitMixRng::from_raw_seed(seed ^ 0xFA57_9A74_u64);
    let direct_rows = direct_dim_row_count(rows);
    let sharded_rows = sharded_dim_row_count(rows);
    let chunk_size = row_group_size.max(1_024);

    // 1. Multi-page Parquet table: PLAIN int64/float64/utf8/nullable-int64 + dictionary utf8.
    let pq_schema = Schema::new(vec![
        Field::new("k_i64", DataType::Int64, false),
        Field::new("val_f64", DataType::Float64, false),
        Field::new("cat_dict", DataType::Utf8, false),
        Field::new("payload_plain", DataType::Utf8, false),
        Field::new("opt_i64", DataType::Int64, true),
    ]);
    let cats: Vec<String> = (0..16usize).map(|i| format!("cat_{i:02}")).collect();
    let mut pq_batches = Vec::with_capacity(rows.div_ceil(chunk_size));
    let mut remaining = rows;
    let mut idx = 0usize;
    while remaining > 0 {
        let take = remaining.min(chunk_size);
        let mut k_col = Vec::with_capacity(take);
        let mut f_col = Vec::with_capacity(take);
        let mut c_col = Vec::with_capacity(take);
        let mut p_col = Vec::with_capacity(take);
        let mut o_col = Vec::with_capacity(take);
        for _ in 0..take {
            let r = rng.next_u64();
            k_col.push(ScalarValue::Int64((idx as i64) + 1));
            f_col.push(ScalarValue::Float64(((r % 100_000) as f64) * 0.125));
            c_col.push(ScalarValue::Utf8(cats[(r as usize) % cats.len()].clone()));
            p_col.push(ScalarValue::Utf8(format!(
                "rec_{:08x}_{:06}",
                r as u32, idx
            )));
            if r.is_multiple_of(5) {
                o_col.push(ScalarValue::Null(DataType::Int64));
            } else {
                o_col.push(ScalarValue::Int64(((r >> 16) % 10_000) as i64));
            }
            idx += 1;
        }
        let batch = RowVector::new_with_rows(
            Arc::new(pq_schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &k_col).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Float64, &f_col)
                    .map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Utf8, &c_col).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Utf8, &p_col).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &o_col).map_err(BenchError::from_vector)?,
            ],
            take,
        )
        .map_err(BenchError::from_vector)?;
        pq_batches.push(batch);
        remaining -= take;
    }
    let pq_config = AdaptiveEncoderConfig {
        row_group_rows_override: Some(row_group_size.max(1)),
        column_encodings: BTreeMap::from([
            ("k_i64".to_owned(), "plain".to_owned()),
            ("val_f64".to_owned(), "plain".to_owned()),
            ("payload_plain".to_owned(), "plain".to_owned()),
            ("cat_dict".to_owned(), "dictionary".to_owned()),
            ("opt_i64".to_owned(), "plain".to_owned()),
        ]),
        ..Default::default()
    };
    write_adaptive_parquet_file(&parquet_multipage, &pq_schema, &pq_batches, pq_config)
        .map_err(BenchError::from_io)?;

    // 2. Native `.goose` table with narrow Decimal(12, 2), low-NDV dict strings, high-NDV key, and
    //    join key into `dim_sharded`.
    let goose_schema = Schema::new(vec![
        Field::new("region_code", DataType::Utf8, false),
        Field::new("status_code", DataType::Utf8, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("subcat", DataType::Utf8, false),
        Field::new("amount", DataType::Decimal(12, 2), false),
        Field::new("qty", DataType::Int64, false),
        Field::new("hi_key", DataType::Int64, false),
        Field::new("dim_key", DataType::Int64, false),
    ]);
    let regions = ["NA", "EU", "APAC", "LATAM"];
    let statuses = ["OPEN", "FILLED", "HOLD", "DONE"];
    let categories: Vec<String> = (0..12usize).map(|i| format!("grp_{i:02}")).collect();
    let subcats: Vec<String> = (0..24usize).map(|i| format!("sub_{i:02}")).collect();
    let mut g_batches = Vec::with_capacity(rows.div_ceil(chunk_size));
    let mut remaining = rows;
    let mut g_idx = 0usize;
    while remaining > 0 {
        let take = remaining.min(chunk_size);
        let mut reg_v = Vec::with_capacity(take);
        let mut st_v = Vec::with_capacity(take);
        let mut cat_v = Vec::with_capacity(take);
        let mut sub_v = Vec::with_capacity(take);
        let mut amt_v = Vec::with_capacity(take);
        let mut qty_v = Vec::with_capacity(take);
        let mut hi_v = Vec::with_capacity(take);
        let mut dim_v = Vec::with_capacity(take);
        for _ in 0..take {
            let r1 = rng.next_u64();
            let r2 = rng.next_u64();
            reg_v.push(ScalarValue::Utf8(
                regions[(r1 as usize) % regions.len()].into(),
            ));
            st_v.push(ScalarValue::Utf8(
                statuses[((r1 >> 8) as usize) % statuses.len()].into(),
            ));
            cat_v.push(ScalarValue::Utf8(
                categories[((r1 >> 16) as usize) % categories.len()].clone(),
            ));
            sub_v.push(ScalarValue::Utf8(
                subcats[((r1 >> 24) as usize) % subcats.len()].clone(),
            ));
            let cents = ((r1 >> 32) % 500_000) as i128 + 100;
            amt_v.push(ScalarValue::Decimal128(cents, 12, 2));
            qty_v.push(ScalarValue::Int64(((r2 % 64) + 1) as i64));
            // Keep > 80% distinct keys across a wide (> 262,144) integer domain so multi-driver
            // HashAgg reliably promotes to radix at >= 100k rows.
            let hi = if r2 % 10 < 8 {
                ((g_idx as i64) + 1) * 10_000
            } else {
                (((g_idx / 5) as i64) + 1) * 10_000
            };
            hi_v.push(ScalarValue::Int64(hi));
            dim_v.push(ScalarValue::Int64(
                (((r2 >> 16) % (direct_rows as u64)) + 1) as i64,
            ));
            g_idx += 1;
        }
        let batch = RowVector::new_with_rows(
            Arc::new(goose_schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Utf8, &reg_v).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Utf8, &st_v).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Utf8, &cat_v).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Utf8, &sub_v).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Decimal(12, 2), &amt_v)
                    .map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &qty_v).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &hi_v).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &dim_v).map_err(BenchError::from_vector)?,
            ],
            take,
        )
        .map_err(BenchError::from_vector)?;
        g_batches.push(batch);
        remaining -= take;
    }
    let goose_opts = GooseWriteOptions {
        page_rows: Some(4_096),
        stripe_rows: Some(row_group_size.max(4_096)),
        ..Default::default()
    };
    write_goose_file(
        &goose_dec_dict,
        &goose_schema,
        &g_batches,
        goose_opts.clone(),
        &[],
        SinkWriteMode::Overwrite,
    )
    .map_err(BenchError::from_io)?;

    // 3. Monotonically ordered `.goose` table for ordered-prefix window scans.
    let sorted_schema = Schema::new(vec![
        Field::new("seq_id", DataType::Int64, false),
        Field::new("qty", DataType::Int64, false),
    ]);
    let mut s_batches = Vec::with_capacity(rows.div_ceil(chunk_size));
    let mut remaining = rows;
    let mut s_idx = 0usize;
    while remaining > 0 {
        let take = remaining.min(chunk_size);
        let mut seq_v = Vec::with_capacity(take);
        let mut qty_v = Vec::with_capacity(take);
        for _ in 0..take {
            let r = rng.next_u64();
            seq_v.push(ScalarValue::Int64((s_idx as i64) + 1));
            qty_v.push(ScalarValue::Int64(((r % 32) + 1) as i64));
            s_idx += 1;
        }
        let batch = RowVector::new_with_rows(
            Arc::new(sorted_schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &seq_v).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &qty_v).map_err(BenchError::from_vector)?,
            ],
            take,
        )
        .map_err(BenchError::from_vector)?;
        s_batches.push(batch);
        remaining -= take;
    }
    write_goose_file(
        &goose_sorted_seq,
        &sorted_schema,
        &s_batches,
        goose_opts.clone(),
        &[GooseSortKey::asc("seq_id")],
        SinkWriteMode::Overwrite,
    )
    .map_err(BenchError::from_io)?;

    // 4. Dense unique integer dimension table (smaller than fact) for direct-lookup + direct-probe.
    let dim_schema = Schema::new(vec![
        Field::new("dim_key", DataType::Int64, false),
        Field::new("bucket", DataType::Int64, false),
    ]);
    let mut dd_batches = Vec::with_capacity(direct_rows.div_ceil(chunk_size));
    let mut remaining = direct_rows;
    let mut dd_idx = 0usize;
    while remaining > 0 {
        let take = remaining.min(chunk_size);
        let mut dk_v = Vec::with_capacity(take);
        let mut bk_v = Vec::with_capacity(take);
        for _ in 0..take {
            let r = rng.next_u64();
            dk_v.push(ScalarValue::Int64((dd_idx as i64) + 1));
            bk_v.push(ScalarValue::Int64((r % 16) as i64));
            dd_idx += 1;
        }
        let batch = RowVector::new_with_rows(
            Arc::new(dim_schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &dk_v).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &bk_v).map_err(BenchError::from_vector)?,
            ],
            take,
        )
        .map_err(BenchError::from_vector)?;
        dd_batches.push(batch);
        remaining -= take;
    }
    write_goose_file(
        &dim_direct,
        &dim_schema,
        &dd_batches,
        goose_opts.clone(),
        &[],
        SinkWriteMode::Overwrite,
    )
    .map_err(BenchError::from_io)?;

    // 5. Wide-domain sparse unique dimension table (> 131,072 rows at >= 100k scale) so build
    //    bypasses direct-array lookup and exercises parallel sharded salted build.
    let mut d_batches = Vec::with_capacity(sharded_rows.div_ceil(chunk_size));
    let mut remaining = sharded_rows;
    let mut d_idx = 0usize;
    while remaining > 0 {
        let take = remaining.min(chunk_size);
        let mut dk_v = Vec::with_capacity(take);
        let mut bk_v = Vec::with_capacity(take);
        for _ in 0..take {
            let r = rng.next_u64();
            dk_v.push(ScalarValue::Int64(((d_idx as i64) + 1) * 10_000));
            bk_v.push(ScalarValue::Int64((r % 16) as i64));
            d_idx += 1;
        }
        let batch = RowVector::new_with_rows(
            Arc::new(dim_schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &dk_v).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &bk_v).map_err(BenchError::from_vector)?,
            ],
            take,
        )
        .map_err(BenchError::from_vector)?;
        d_batches.push(batch);
        remaining -= take;
    }
    write_goose_file(
        &dim_sharded,
        &dim_schema,
        &d_batches,
        goose_opts.clone(),
        &[],
        SinkWriteMode::Overwrite,
    )
    .map_err(BenchError::from_io)?;

    // 6. Right-side integer set table (half overlapping, half disjoint, ~5% NULLs) for SetOpDedup.
    let right_rows = (rows / 2).max(1);
    let right_schema = Schema::new(vec![Field::new("dim_key", DataType::Int64, true)]);
    let mut r_batches = Vec::with_capacity(right_rows.div_ceil(chunk_size));
    let mut remaining = right_rows;
    while remaining > 0 {
        let take = remaining.min(chunk_size);
        let mut rk_v = Vec::with_capacity(take);
        for _ in 0..take {
            let r = rng.next_u64();
            if r.is_multiple_of(20) {
                rk_v.push(ScalarValue::Null(DataType::Int64));
            } else if r.is_multiple_of(2) {
                rk_v.push(ScalarValue::Int64(
                    (((r >> 8) % (direct_rows as u64)) + 1) as i64,
                ));
            } else {
                rk_v.push(ScalarValue::Int64(
                    (direct_rows as i64) + (((r >> 8) % (direct_rows as u64)) + 1) as i64,
                ));
            }
        }
        let batch = RowVector::new_with_rows(
            Arc::new(right_schema.clone()),
            vec![Vector::from_scalars(&DataType::Int64, &rk_v).map_err(BenchError::from_vector)?],
            take,
        )
        .map_err(BenchError::from_vector)?;
        r_batches.push(batch);
        remaining -= take;
    }
    write_goose_file(
        &set_right,
        &right_schema,
        &r_batches,
        goose_opts,
        &[],
        SinkWriteMode::Overwrite,
    )
    .map_err(BenchError::from_io)?;

    let total_bytes = save_manifest(
        &manifest_path,
        &files,
        FAST_PATHS_MANIFEST_VERSION,
        seed,
        rows,
        row_group_size,
    )?;

    Ok(FastKernelsDataset {
        parquet_multipage,
        goose_dec_dict,
        goose_sorted_seq,
        dim_direct,
        dim_sharded,
        set_right,
        total_bytes,
        cache_reused: false,
    })
}

pub(crate) fn build_fast_kernels_context(
    dataset: &FastKernelsDataset,
    threads: usize,
    spill_dir: Option<&Path>,
    disabled_fast_paths: FastPathSet,
) -> exn::Result<SessionContext, BenchError> {
    let cfg = ExecutionConfig::default()
        .with_disabled_fast_paths(disabled_fast_paths)
        .with_num_drivers(threads.max(1))
        .with_morsel_size(32_768)
        .with_batch_size(4_096);
    let mut ctx = SessionContext::with_config(cfg);
    if let Some(sd) = spill_dir {
        ctx = ctx.with_spill_dir(sd);
    }
    ctx.register_parquet("parquet_multipage", vec![dataset.parquet_multipage.clone()])
        .map_err(BenchError::from_dataframe)?;
    ctx.register_goose("goose_dec_dict", &dataset.goose_dec_dict)
        .map_err(BenchError::from_dataframe)?;
    ctx.register_goose("goose_sorted_seq", &dataset.goose_sorted_seq)
        .map_err(BenchError::from_dataframe)?;
    ctx.register_goose("dim_direct", &dataset.dim_direct)
        .map_err(BenchError::from_dataframe)?;
    ctx.register_goose("dim_sharded", &dataset.dim_sharded)
        .map_err(BenchError::from_dataframe)?;
    ctx.register_goose("set_right", &dataset.set_right)
        .map_err(BenchError::from_dataframe)?;
    Ok(ctx)
}

pub fn fast_kernels_workloads() -> &'static [WorkloadDef<'static>] {
    &[
        WorkloadDef {
            name: "fp01_parquet_multipage_decode",
            sql: "SELECT cat_dict, \
                         COUNT(*) AS cnt, \
                         COUNT(opt_i64) AS non_null_cnt, \
                         SUM(k_i64) AS sum_k, \
                         SUM(LENGTH(payload_plain)) AS sum_len, \
                         MIN(val_f64) AS min_v, \
                         MAX(val_f64) AS max_v \
                  FROM parquet_multipage \
                  WHERE k_i64 % 5 <> 0 \
                  GROUP BY cat_dict \
                  ORDER BY cat_dict",
            spill_workload: false,
        },
        WorkloadDef {
            name: "fp02_goose_decimal64_scan",
            sql: "SELECT region_code, \
                         SUM(amount) AS sum_amt, \
                         MIN(amount) AS min_amt, \
                         MAX(amount) AS max_amt, \
                         COUNT(*) AS cnt \
                  FROM goose_dec_dict \
                  GROUP BY region_code \
                  ORDER BY region_code",
            spill_workload: false,
        },
        WorkloadDef {
            name: "fp03_goose_dict_pair_agg",
            sql: "SELECT region_code, status_code, \
                         SUM(qty) AS sum_qty, \
                         COUNT(*) AS cnt \
                  FROM goose_dec_dict \
                  GROUP BY region_code, status_code \
                  ORDER BY region_code, status_code",
            spill_workload: false,
        },
        WorkloadDef {
            name: "fp04_hash_agg_radix_high_ndv",
            sql: "SELECT hi_key, COUNT(*) AS cnt, SUM(qty) AS sum_qty \
                  FROM goose_dec_dict \
                  GROUP BY hi_key \
                  ORDER BY sum_qty DESC, hi_key ASC \
                  LIMIT 50",
            spill_workload: false,
        },
        WorkloadDef {
            name: "fp05_hash_join_direct_probe",
            sql: "SELECT d.bucket, COUNT(*) AS cnt, SUM(f.qty) AS sum_qty \
                  FROM goose_dec_dict f \
                  JOIN dim_direct d ON f.dim_key = d.dim_key \
                  GROUP BY d.bucket \
                  ORDER BY d.bucket",
            spill_workload: false,
        },
        WorkloadDef {
            name: "fp06_hash_join_sharded_build",
            sql: "SELECT d.bucket, COUNT(*) AS cnt, SUM(f.qty) AS sum_qty \
                  FROM ( \
                    SELECT hi_key, qty FROM goose_dec_dict \
                    UNION ALL \
                    SELECT hi_key, qty FROM goose_dec_dict \
                  ) f \
                  JOIN dim_sharded d ON f.hi_key = d.dim_key \
                  GROUP BY d.bucket \
                  ORDER BY d.bucket",
            spill_workload: false,
        },
        WorkloadDef {
            name: "fp07_rollup_window_topn",
            sql: "SELECT region_code, category, subcat, rev, rn \
                  FROM ( \
                    SELECT region_code, category, subcat, SUM(qty) AS rev, \
                           ROW_NUMBER() OVER ( \
                             PARTITION BY region_code \
                             ORDER BY SUM(qty) DESC, category ASC NULLS LAST, subcat ASC NULLS LAST \
                           ) AS rn \
                    FROM goose_dec_dict \
                    GROUP BY ROLLUP(region_code, category, subcat) \
                  ) ranked \
                  WHERE rn <= 5 \
                  ORDER BY region_code NULLS LAST, rn",
            spill_workload: false,
        },
        WorkloadDef {
            name: "fp08_window_ordered_prefix",
            sql: "SELECT COUNT(*) AS cnt, \
                         SUM(running_qty) AS sum_running, \
                         MAX(running_cnt) AS max_cnt \
                  FROM ( \
                    SELECT seq_id, \
                           SUM(qty) OVER (ORDER BY seq_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_qty, \
                           COUNT(*) OVER (ORDER BY seq_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_cnt \
                    FROM goose_sorted_seq \
                  ) w",
            spill_workload: false,
        },
        WorkloadDef {
            name: "fp09_set_op_dedup_intersect",
            sql: "SELECT COUNT(*) AS cnt, SUM(k) AS sum_k \
                  FROM ( \
                    SELECT dim_key AS k FROM goose_dec_dict \
                    INTERSECT \
                    SELECT dim_key AS k FROM set_right \
                  ) t",
            spill_workload: false,
        },
        WorkloadDef {
            name: "fp10_set_op_dedup_except",
            sql: "SELECT COUNT(*) AS cnt, SUM(k) AS sum_k \
                  FROM ( \
                    SELECT dim_key AS k FROM goose_dec_dict \
                    EXCEPT \
                    SELECT dim_key AS k FROM set_right \
                  ) t",
            spill_workload: false,
        },
    ]
}

/// Fast paths that must be selected for `workload` at `(rows, drivers)` when no diagnostic
/// fast-path switch is disabled.
pub(crate) fn required_fast_paths(
    workload: &str,
    rows: usize,
    drivers: usize,
) -> &'static [FastPath] {
    match workload {
        "fp02_goose_decimal64_scan" => &[FastPath::AggNarrowDecimalScan],
        "fp03_goose_dict_pair_agg" => &[FastPath::AggPerfectHash],
        "fp04_hash_agg_radix_high_ndv" if drivers >= 2 && rows >= QUICK_BENCH_ROWS => {
            &[FastPath::AggRadix]
        }
        "fp05_hash_join_direct_probe" => &[FastPath::JoinDirectLookup, FastPath::JoinDirectProbe],
        "fp06_hash_join_sharded_build" if drivers >= 2 && sharded_dim_row_count(rows) > 131_072 => {
            &[FastPath::JoinShardedBuild]
        }
        "fp07_rollup_window_topn" => &[FastPath::AggRollupGroupedInput, FastPath::WindowRankCutoff],
        "fp08_window_ordered_prefix" => &[FastPath::WindowPrefixScan],
        "fp09_set_op_dedup_intersect" | "fp10_set_op_dedup_except" => &[FastPath::JoinSetOpDedup],
        _ => &[],
    }
}
