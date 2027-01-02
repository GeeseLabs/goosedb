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

//! Orthogonal 4D differential cross-fuzzer across:
//! 1. Driver concurrency (`1`, `4`, `8` drivers)
//! 2. Shared bounded `MemoryPool` + `DiskSpillRuntime` + `SpillGovernor` (`Unbounded`, `2 MiB`,
//!    `768 KiB`, `256 KiB`, `32 KiB`)
//! 3. Diagnostic `FastPathSet` disable masks (`Empty`, single targeted off, random subsets, `ALL`)
//! 4. Multi-format inputs (`.goose` narrow `Decimal(12,2)` / dictionary / >16B varlen `Utf8` /
//!    sorted keys, multi-page Parquet, unique & duplicate dimension tables, nullable set-op input)
//!    and multi-operator chained pipelines (`JOIN -> GROUP BY -> WINDOW -> ORDER BY`) plus
//!    mid-stream cancellation.
//!
//! Enforced invariants on every cell:
//! - Exact row-set parity against the 1-driver unbounded reference execution
//! - Switch honesty: no disabled [`FastPath`] may report a selection
//! - Zero `ErrorCode::Internal` / `ErrorCode::DataCorruption` / panics (tight bounded pools may
//!   only return clean `ErrorCode::MemoryLimitExceeded`; cancelled runs may return `Cancelled`)
//! - Strict conservation: `pool.reserved_bytes() == 0`, `spill_governor.reserved_bytes() == 0`, and
//!   `0` leftover spill files after drop.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_exec::ExecutionConfig;
use goose_exec::FastPath;
use goose_exec::FastPathSet;
use goose_io::AdaptiveEncoderConfig;
use goose_io::GooseSortKey;
use goose_io::GooseWriteOptions;
use goose_io::IoGlobalContext;
use goose_io::write_adaptive_parquet_file;
use goose_io::write_goose_file;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkWriteMode;
use goose_session::PlannedQuery;
use goose_session::SessionContext;
use goose_test_kit::comparison::ResultPolicy;
use goose_test_kit::comparison::compare_rows;
use goose_test_kit::fixtures::SplitMixRng;
use goose_test_utils::fixtures::TestDir;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::Vector;

const BASE_SEED: u64 = 0xFA57_5B11_0000_0001;
const FACT_ROWS: usize = 16_000;
const PARQUET_ROWS: usize = 4_000;
const SORTED_ROWS: usize = 12_000;
const DIM_UNIQUE_ROWS: usize = 2_400;
const DIM_DUP_ROWS: usize = 3_200;
const SET_RIGHT_ROWS: usize = 8_000;

struct CrossFuzzDataset {
    _dir: TestDir,
    fact_goose: PathBuf,
    fact_parquet: PathBuf,
    sorted_seq: PathBuf,
    dim_unique: PathBuf,
    dim_dup: PathBuf,
    set_right: PathBuf,
}

#[derive(Clone, Copy)]
struct QueryCase {
    name: &'static str,
    sql: &'static str,
    ordered: bool,
    spill_sensitive: bool,
}

#[derive(Clone, Copy, Debug)]
enum PoolBudget {
    Unbounded,
    Bytes(usize),
}

impl PoolBudget {
    fn label(self) -> String {
        match self {
            Self::Unbounded => "unbounded".to_owned(),
            Self::Bytes(b) => format!("{b}B"),
        }
    }

    fn limit_opt(self) -> Option<usize> {
        match self {
            Self::Unbounded => None,
            Self::Bytes(b) => Some(b),
        }
    }
}

#[derive(Clone, Copy)]
struct CellSpec {
    drivers: usize,
    budget: PoolBudget,
    disabled: FastPathSet,
}

type CellRowsResult = Result<(Vec<Vec<ScalarValue>>, u64), (ErrorCode, String)>;

struct ExecOutcome {
    rows: Option<Vec<Vec<ScalarValue>>>,
    observed_fast_paths: FastPathSet,
    spilled_bytes: u64,
    oom_clean: bool,
}

#[derive(Default, Debug)]
struct CrossMatrixTelemetry {
    cells_run: usize,
    parity_ok: usize,
    spilled_cells: usize,
    multi_driver_spilled_cells: usize,
    oom_clean_cells: usize,
    cancel_zero_leak_cells: usize,
    zero_leak_checks: usize,
    observed_paths: BTreeSet<FastPath>,
    disabled_paths_tested: BTreeSet<FastPath>,
}

fn count_regular_files(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| match entry.file_type() {
            Ok(ft) if ft.is_file() => 1,
            Ok(ft) if ft.is_dir() => count_regular_files(&entry.path()),
            _ => 0,
        })
        .sum()
}

fn build_dataset(seed: u64) -> CrossFuzzDataset {
    let dir = TestDir::new("fast-path-spill-cross-fuzz");
    let root = dir.path();
    let mut rng = SplitMixRng::new(seed);
    let goose_opts = GooseWriteOptions {
        page_rows: Some(512),
        stripe_rows: Some(1_024),
        ..Default::default()
    };

    // 1. fact_goose: Decimal(12,2), low-NDV dict strings, >16B high-NDV varlen strings, wide-domain
    //    integer keys, nullable join keys, and inequality residual column.
    let fact_goose = root.join("fact_goose.goose");
    let fact_schema = Schema::new(vec![
        Field::new("region_code", DataType::Utf8, false),
        Field::new("status_code", DataType::Utf8, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("subcat", DataType::Utf8, false),
        Field::new("wide_str", DataType::Utf8, true),
        Field::new("amount", DataType::Decimal(12, 2), true),
        Field::new("qty", DataType::Int64, false),
        Field::new("hi_key", DataType::Int64, true),
        Field::new("dim_key", DataType::Int64, true),
        Field::new("join_k2", DataType::Int64, true),
        Field::new("probe_val", DataType::Int64, false),
    ]);
    let regions = ["NA", "EU", "APAC", "LATAM"];
    let statuses = ["OPEN", "FILLED", "HOLD", "DONE"];
    let categories: Vec<String> = (0..12usize).map(|i| format!("cat_{i:02}")).collect();
    let subcats: Vec<String> = (0..24usize).map(|i| format!("sub_{i:02}")).collect();

    let mut reg_v = Vec::with_capacity(FACT_ROWS);
    let mut st_v = Vec::with_capacity(FACT_ROWS);
    let mut cat_v = Vec::with_capacity(FACT_ROWS);
    let mut sub_v = Vec::with_capacity(FACT_ROWS);
    let mut wide_v = Vec::with_capacity(FACT_ROWS);
    let mut amt_v = Vec::with_capacity(FACT_ROWS);
    let mut qty_v = Vec::with_capacity(FACT_ROWS);
    let mut hi_v = Vec::with_capacity(FACT_ROWS);
    let mut dim_v = Vec::with_capacity(FACT_ROWS);
    let mut k2_v = Vec::with_capacity(FACT_ROWS);
    let mut pv_v = Vec::with_capacity(FACT_ROWS);

    for i in 0..FACT_ROWS {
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
        if r1.is_multiple_of(13) {
            wide_v.push(ScalarValue::Null(DataType::Utf8));
        } else {
            // Mix unique >16B varlen strings with skewed repeats so spill + merge both work hard.
            let bucket = if r2 % 10 < 7 { i } else { i % 47 };
            wide_v.push(ScalarValue::Utf8(format!(
                "varlen_payload_key_{bucket:08}_{:04x}_tail_padding_xyz",
                bucket & 0xffff
            )));
        }
        if r1.is_multiple_of(19) {
            amt_v.push(ScalarValue::Null(DataType::Decimal(12, 2)));
        } else {
            let cents = ((r1 >> 32) % 250_000) as i128 - 25_000;
            amt_v.push(ScalarValue::Decimal128(cents, 12, 2));
        }
        qty_v.push(ScalarValue::Int64(((r2 % 64) as i64) + 1));
        if r2.is_multiple_of(23) {
            hi_v.push(ScalarValue::Null(DataType::Int64));
        } else {
            let hi = if r2 % 10 < 8 {
                ((i as i64) + 1) * 10_000
            } else {
                (((i % 61) as i64) + 1) * 10_000
            };
            hi_v.push(ScalarValue::Int64(hi));
        }
        if r2.is_multiple_of(17) {
            dim_v.push(ScalarValue::Null(DataType::Int64));
            k2_v.push(ScalarValue::Null(DataType::Int64));
        } else {
            let dk = (((r2 >> 16) % (DIM_UNIQUE_ROWS as u64 + 200)) + 1) as i64;
            dim_v.push(ScalarValue::Int64(dk));
            k2_v.push(ScalarValue::Int64(dk % 7));
        }
        pv_v.push(ScalarValue::Int64(((r2 >> 32) % 200) as i64));
    }

    let fact_batch = RowVector::new_with_rows(
        Arc::new(fact_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Utf8, &reg_v).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &st_v).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &cat_v).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &sub_v).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &wide_v).unwrap(),
            Vector::from_scalars(&DataType::Decimal(12, 2), &amt_v).unwrap(),
            Vector::from_scalars(&DataType::Int64, &qty_v).unwrap(),
            Vector::from_scalars(&DataType::Int64, &hi_v).unwrap(),
            Vector::from_scalars(&DataType::Int64, &dim_v).unwrap(),
            Vector::from_scalars(&DataType::Int64, &k2_v).unwrap(),
            Vector::from_scalars(&DataType::Int64, &pv_v).unwrap(),
        ],
        FACT_ROWS,
    )
    .unwrap();
    write_goose_file(
        &fact_goose,
        &fact_schema,
        &[fact_batch],
        goose_opts.clone(),
        &[],
        SinkWriteMode::Overwrite,
    )
    .unwrap();

    // 2. fact_parquet: multi-row-group Parquet with PLAIN & dictionary columns + NULLs.
    let fact_parquet = root.join("fact_parquet.parquet");
    let pq_schema = Schema::new(vec![
        Field::new("k_i64", DataType::Int64, false),
        Field::new("val_f64", DataType::Float64, false),
        Field::new("cat_dict", DataType::Utf8, false),
        Field::new("payload_plain", DataType::Utf8, false),
        Field::new("opt_i64", DataType::Int64, true),
    ]);
    let mut pk = Vec::with_capacity(PARQUET_ROWS);
    let mut pf = Vec::with_capacity(PARQUET_ROWS);
    let mut pc = Vec::with_capacity(PARQUET_ROWS);
    let mut pp = Vec::with_capacity(PARQUET_ROWS);
    let mut po = Vec::with_capacity(PARQUET_ROWS);
    for i in 0..PARQUET_ROWS {
        let r = rng.next_u64();
        pk.push(ScalarValue::Int64((i as i64) + 1));
        pf.push(ScalarValue::Float64(((r % 4_096) as f64) * 0.125));
        pc.push(ScalarValue::Utf8(
            categories[(r as usize) % categories.len()].clone(),
        ));
        pp.push(ScalarValue::Utf8(format!(
            "parquet_plain_record_{:08x}_{i:05}",
            r as u32
        )));
        if r.is_multiple_of(5) {
            po.push(ScalarValue::Null(DataType::Int64));
        } else {
            po.push(ScalarValue::Int64(((r >> 16) % 5_000) as i64));
        }
    }
    let pq_batch = RowVector::new_with_rows(
        Arc::new(pq_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &pk).unwrap(),
            Vector::from_scalars(&DataType::Float64, &pf).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &pc).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &pp).unwrap(),
            Vector::from_scalars(&DataType::Int64, &po).unwrap(),
        ],
        PARQUET_ROWS,
    )
    .unwrap();
    let pq_cfg = AdaptiveEncoderConfig {
        row_group_rows_override: Some(512),
        column_encodings: BTreeMap::from([
            ("k_i64".to_owned(), "plain".to_owned()),
            ("val_f64".to_owned(), "plain".to_owned()),
            ("cat_dict".to_owned(), "dictionary".to_owned()),
            ("payload_plain".to_owned(), "plain".to_owned()),
            ("opt_i64".to_owned(), "plain".to_owned()),
        ]),
        ..Default::default()
    };
    write_adaptive_parquet_file(&fact_parquet, &pq_schema, &[pq_batch], pq_cfg).unwrap();

    // 3. sorted_seq: monotonic `.goose` file sorted by `seq_id` for ordered-stream & prefix window.
    let sorted_seq = root.join("sorted_seq.goose");
    let sorted_schema = Schema::new(vec![
        Field::new("seq_id", DataType::Int64, false),
        Field::new("run_key", DataType::Int64, false),
        Field::new("part_k", DataType::Int64, false),
        Field::new("qty", DataType::Int64, false),
        Field::new("opt_qty", DataType::Int64, true),
    ]);
    let mut seq_v = Vec::with_capacity(SORTED_ROWS);
    let mut run_v = Vec::with_capacity(SORTED_ROWS);
    let mut part_v = Vec::with_capacity(SORTED_ROWS);
    let mut sq_v = Vec::with_capacity(SORTED_ROWS);
    let mut oq_v = Vec::with_capacity(SORTED_ROWS);
    for i in 0..SORTED_ROWS {
        let r = rng.next_u64();
        seq_v.push(ScalarValue::Int64((i as i64) + 1));
        run_v.push(ScalarValue::Int64(((i / 8) as i64) + 1));
        part_v.push(ScalarValue::Int64(((r % 16) as i64) + 1));
        let q = ((r >> 8) % 64) as i64 + 1;
        sq_v.push(ScalarValue::Int64(q));
        if r.is_multiple_of(7) {
            oq_v.push(ScalarValue::Null(DataType::Int64));
        } else {
            oq_v.push(ScalarValue::Int64(q));
        }
    }
    let sorted_batch = RowVector::new_with_rows(
        Arc::new(sorted_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &seq_v).unwrap(),
            Vector::from_scalars(&DataType::Int64, &run_v).unwrap(),
            Vector::from_scalars(&DataType::Int64, &part_v).unwrap(),
            Vector::from_scalars(&DataType::Int64, &sq_v).unwrap(),
            Vector::from_scalars(&DataType::Int64, &oq_v).unwrap(),
        ],
        SORTED_ROWS,
    )
    .unwrap();
    write_goose_file(
        &sorted_seq,
        &sorted_schema,
        &[sorted_batch],
        goose_opts.clone(),
        &[GooseSortKey::asc("seq_id")],
        SinkWriteMode::Overwrite,
    )
    .unwrap();

    // 4. dim_unique: unique integer key table with string labels and witness thresholds.
    let dim_unique = root.join("dim_unique.goose");
    let dim_u_schema = Schema::new(vec![
        Field::new("dim_key", DataType::Int64, false),
        Field::new("join_k2", DataType::Int64, false),
        Field::new("bucket", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
        Field::new("thresh", DataType::Int64, false),
    ]);
    let mut du_k = Vec::with_capacity(DIM_UNIQUE_ROWS);
    let mut du_k2 = Vec::with_capacity(DIM_UNIQUE_ROWS);
    let mut du_b = Vec::with_capacity(DIM_UNIQUE_ROWS);
    let mut du_l = Vec::with_capacity(DIM_UNIQUE_ROWS);
    let mut du_t = Vec::with_capacity(DIM_UNIQUE_ROWS);
    for i in 0..DIM_UNIQUE_ROWS {
        let dk = (i as i64) + 1;
        let r = rng.next_u64();
        du_k.push(ScalarValue::Int64(dk));
        du_k2.push(ScalarValue::Int64(dk % 7));
        du_b.push(ScalarValue::Int64(dk % 12));
        du_l.push(ScalarValue::Utf8(format!("dim_label_{dk:05}")));
        du_t.push(ScalarValue::Int64((r % 150) as i64));
    }
    let du_batch = RowVector::new_with_rows(
        Arc::new(dim_u_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &du_k).unwrap(),
            Vector::from_scalars(&DataType::Int64, &du_k2).unwrap(),
            Vector::from_scalars(&DataType::Int64, &du_b).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &du_l).unwrap(),
            Vector::from_scalars(&DataType::Int64, &du_t).unwrap(),
        ],
        DIM_UNIQUE_ROWS,
    )
    .unwrap();
    write_goose_file(
        &dim_unique,
        &dim_u_schema,
        &[du_batch],
        goose_opts.clone(),
        &[],
        SinkWriteMode::Overwrite,
    )
    .unwrap();

    // 5. dim_dup: non-unique join build table with duplicate keys and NULLs.
    let dim_dup = root.join("dim_dup.goose");
    let dim_d_schema = Schema::new(vec![
        Field::new("dim_key", DataType::Int64, true),
        Field::new("join_k2", DataType::Int64, true),
        Field::new("weight", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]);
    let mut dd_k = Vec::with_capacity(DIM_DUP_ROWS);
    let mut dd_k2 = Vec::with_capacity(DIM_DUP_ROWS);
    let mut dd_w = Vec::with_capacity(DIM_DUP_ROWS);
    let mut dd_t = Vec::with_capacity(DIM_DUP_ROWS);
    for i in 0..DIM_DUP_ROWS {
        let r = rng.next_u64();
        if r.is_multiple_of(16) {
            dd_k.push(ScalarValue::Null(DataType::Int64));
            dd_k2.push(ScalarValue::Null(DataType::Int64));
        } else {
            let dk = ((i % 700) as i64) + 1;
            dd_k.push(ScalarValue::Int64(dk));
            dd_k2.push(ScalarValue::Int64(dk % 7));
        }
        dd_w.push(ScalarValue::Int64(((r % 30) as i64) + 1));
        dd_t.push(ScalarValue::Utf8(format!(
            "tag_{:02}_padding_varlen_{:04}",
            r % 10,
            i % 97
        )));
    }
    let dd_batch = RowVector::new_with_rows(
        Arc::new(dim_d_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &dd_k).unwrap(),
            Vector::from_scalars(&DataType::Int64, &dd_k2).unwrap(),
            Vector::from_scalars(&DataType::Int64, &dd_w).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &dd_t).unwrap(),
        ],
        DIM_DUP_ROWS,
    )
    .unwrap();
    write_goose_file(
        &dim_dup,
        &dim_d_schema,
        &[dd_batch],
        goose_opts.clone(),
        &[],
        SinkWriteMode::Overwrite,
    )
    .unwrap();

    // 6. set_right: overlapping + disjoint + NULL integer keys for SetOpDedup.
    let set_right = root.join("set_right.goose");
    let sr_schema = Schema::new(vec![Field::new("dim_key", DataType::Int64, true)]);
    let mut sr_k = Vec::with_capacity(SET_RIGHT_ROWS);
    for _ in 0..SET_RIGHT_ROWS {
        let r = rng.next_u64();
        if r.is_multiple_of(15) {
            sr_k.push(ScalarValue::Null(DataType::Int64));
        } else if r.is_multiple_of(2) {
            sr_k.push(ScalarValue::Int64(
                (((r >> 8) % (DIM_UNIQUE_ROWS as u64)) + 1) as i64,
            ));
        } else {
            sr_k.push(ScalarValue::Int64(
                (DIM_UNIQUE_ROWS as i64) + (((r >> 8) % (DIM_UNIQUE_ROWS as u64)) + 1) as i64,
            ));
        }
    }
    let sr_batch = RowVector::new_with_rows(
        Arc::new(sr_schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &sr_k).unwrap()],
        SET_RIGHT_ROWS,
    )
    .unwrap();
    write_goose_file(
        &set_right,
        &sr_schema,
        &[sr_batch],
        goose_opts,
        &[],
        SinkWriteMode::Overwrite,
    )
    .unwrap();

    CrossFuzzDataset {
        _dir: dir,
        fact_goose,
        fact_parquet,
        sorted_seq,
        dim_unique,
        dim_dup,
        set_right,
    }
}

fn build_session(
    dataset: &CrossFuzzDataset,
    host: &Arc<GlobalContext>,
    spill_dir: &Path,
    spec: CellSpec,
) -> SessionContext {
    let cfg = ExecutionConfig::default()
        .with_num_drivers(spec.drivers)
        .with_morsel_size(512)
        .with_batch_size(256)
        .with_memory_limit_bytes(spec.budget.limit_opt())
        .with_disabled_fast_paths(spec.disabled);
    let mut ctx =
        SessionContext::with_config_for_host(cfg, Arc::clone(host)).with_spill_dir(spill_dir);
    ctx.register_goose("fact_goose", &dataset.fact_goose)
        .unwrap();
    ctx.register_parquet("fact_parquet", vec![dataset.fact_parquet.clone()])
        .unwrap();
    ctx.register_goose("sorted_seq", &dataset.sorted_seq)
        .unwrap();
    ctx.register_goose("dim_unique", &dataset.dim_unique)
        .unwrap();
    ctx.register_goose("dim_dup", &dataset.dim_dup).unwrap();
    ctx.register_goose("set_right", &dataset.set_right).unwrap();
    ctx
}

fn query_cases() -> &'static [QueryCase] {
    &[
        QueryCase {
            name: "agg_narrow_decimal_scan",
            sql: "SELECT region_code, SUM(amount) AS s, MIN(amount) AS mn, MAX(amount) AS mx, COUNT(amount) AS ca, COUNT(*) AS cnt \
                  FROM fact_goose \
                  GROUP BY region_code \
                  ORDER BY region_code",
            ordered: true,
            spill_sensitive: false,
        },
        QueryCase {
            name: "agg_dict_perfect_hash",
            sql: "SELECT region_code, status_code, SUM(qty) AS sq, COUNT(*) AS cnt \
                  FROM fact_goose \
                  GROUP BY region_code, status_code \
                  ORDER BY region_code, status_code",
            ordered: true,
            spill_sensitive: false,
        },
        QueryCase {
            name: "agg_varlen_high_ndv_spill",
            sql: "SELECT wide_str, COUNT(*) AS cnt, SUM(qty) AS sq, MIN(amount) AS mn, MAX(amount) AS mx \
                  FROM fact_goose \
                  GROUP BY wide_str",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "agg_high_ndv_i64_spill",
            sql: "SELECT hi_key, COUNT(*) AS cnt, SUM(qty) AS sq, SUM(amount) AS sa \
                  FROM fact_goose \
                  GROUP BY hi_key",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "agg_rollup_window_topn",
            sql: "SELECT region_code, category, subcat, rev, rn \
                  FROM ( \
                    SELECT region_code, category, subcat, SUM(qty) AS rev, \
                           ROW_NUMBER() OVER ( \
                             PARTITION BY region_code \
                             ORDER BY SUM(qty) DESC, category ASC NULLS LAST, subcat ASC NULLS LAST \
                           ) AS rn \
                    FROM fact_goose \
                    GROUP BY ROLLUP(region_code, category, subcat) \
                  ) t \
                  WHERE rn <= 4 \
                  ORDER BY region_code NULLS LAST, rn",
            ordered: true,
            spill_sensitive: true,
        },
        QueryCase {
            name: "agg_distinct_pair_count",
            sql: "SELECT region_code, COUNT(DISTINCT category) AS dc, COUNT(DISTINCT wide_str) AS dw, SUM(qty) AS sq \
                  FROM fact_goose \
                  GROUP BY region_code \
                  ORDER BY region_code",
            ordered: true,
            spill_sensitive: true,
        },
        QueryCase {
            name: "agg_ordered_stream_run_collapse",
            sql: "SELECT run_key, COUNT(*) AS cnt, SUM(qty) AS sq \
                  FROM sorted_seq \
                  GROUP BY run_key",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "join_direct_deferred_group_dict",
            sql: "SELECT d.label, d.bucket, SUM(f.qty) AS sq, COUNT(*) AS cnt \
                  FROM fact_goose f \
                  JOIN dim_unique d ON f.dim_key = d.dim_key \
                  GROUP BY d.dim_key, d.label, d.bucket",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "join_packed_keys_left_dup_spill",
            sql: "SELECT f.region_code, d.tag, COUNT(*) AS cnt, SUM(f.qty + COALESCE(d.weight, 0)) AS sw \
                  FROM fact_goose f \
                  LEFT JOIN dim_dup d ON f.dim_key = d.dim_key AND f.join_k2 = d.join_k2 \
                  GROUP BY f.region_code, d.tag",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "join_full_outer_dup_spill",
            sql: "SELECT f.region_code, d.tag, COUNT(*) AS cnt, SUM(COALESCE(f.qty, 0) + COALESCE(d.weight, 0)) AS sw \
                  FROM (SELECT region_code, dim_key, qty FROM fact_goose WHERE qty % 2 = 0) f \
                  FULL OUTER JOIN dim_dup d ON f.dim_key = d.dim_key \
                  GROUP BY f.region_code, d.tag",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "join_right_outer_residual_spill",
            sql: "SELECT d.tag, COUNT(*) AS cnt, SUM(COALESCE(f.qty, 0)) AS sq \
                  FROM (SELECT dim_key, qty, probe_val FROM fact_goose WHERE qty % 2 = 0) f \
                  RIGHT JOIN dim_dup d ON f.dim_key = d.dim_key AND f.probe_val > d.weight * 3 \
                  GROUP BY d.tag",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "join_semi_existence_bitset",
            sql: "SELECT COUNT(*) AS cnt, SUM(qty) AS sq \
                  FROM fact_goose f \
                  WHERE EXISTS (SELECT 1 FROM dim_unique d WHERE d.dim_key = f.dim_key)",
            ordered: false,
            spill_sensitive: false,
        },
        QueryCase {
            name: "join_witness_inequality_semi",
            sql: "SELECT COUNT(*) AS cnt, SUM(f.qty) AS sq \
                  FROM fact_goose f \
                  WHERE EXISTS ( \
                    SELECT 1 FROM dim_unique d \
                    WHERE d.dim_key = f.dim_key AND f.probe_val > d.thresh \
                  )",
            ordered: false,
            spill_sensitive: false,
        },
        QueryCase {
            name: "join_not_in_fused",
            sql: "SELECT COUNT(*) AS cnt, SUM(qty) AS sq \
                  FROM fact_goose \
                  WHERE dim_key IS NOT NULL \
                    AND dim_key NOT IN (SELECT dim_key FROM dim_unique WHERE bucket < 4)",
            ordered: false,
            spill_sensitive: false,
        },
        QueryCase {
            name: "join_cross_fanout",
            sql: "SELECT s.region_code, d.bucket, COUNT(*) AS cnt \
                  FROM (SELECT region_code, qty FROM fact_goose WHERE hi_key IS NOT NULL AND hi_key % 7 = 0) s \
                  CROSS JOIN (SELECT DISTINCT bucket FROM dim_unique WHERE bucket < 4) d \
                  GROUP BY s.region_code, d.bucket \
                  ORDER BY s.region_code, d.bucket",
            ordered: true,
            spill_sensitive: false,
        },
        QueryCase {
            name: "sort_external_varlen_multi_key_spill",
            sql: "SELECT wide_str, region_code, hi_key, amount, qty \
                  FROM fact_goose \
                  ORDER BY wide_str DESC NULLS FIRST, hi_key ASC NULLS LAST, qty DESC, region_code ASC, amount ASC NULLS LAST \
                  LIMIT 120",
            ordered: true,
            spill_sensitive: true,
        },
        QueryCase {
            name: "sort_full_external_varlen_spill",
            sql: "SELECT wide_str, hi_key, qty \
                  FROM fact_goose \
                  WHERE qty % 2 = 0 \
                  ORDER BY wide_str ASC NULLS LAST, hi_key DESC NULLS FIRST, qty ASC",
            ordered: true,
            spill_sensitive: true,
        },
        QueryCase {
            name: "window_ordered_prefix_scan",
            sql: "SELECT seq_id, \
                         SUM(qty) OVER (ORDER BY seq_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS rq, \
                         COUNT(opt_qty) OVER (ORDER BY seq_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS rc \
                  FROM sorted_seq \
                  WHERE seq_id <= 2500 \
                  ORDER BY seq_id",
            ordered: true,
            spill_sensitive: false,
        },
        QueryCase {
            name: "window_partition_dense_rank_cutoff",
            sql: "SELECT part_k, seq_id, qty, rnk \
                  FROM ( \
                    SELECT part_k, seq_id, qty, \
                           DENSE_RANK() OVER (PARTITION BY part_k ORDER BY qty DESC, seq_id ASC) AS rnk \
                    FROM sorted_seq \
                  ) w \
                  WHERE rnk <= 3 \
                  ORDER BY part_k, rnk, seq_id",
            ordered: true,
            spill_sensitive: true,
        },
        QueryCase {
            name: "window_varlen_decimal_partition_spill",
            sql: "SELECT region_code, category, wide_str, rs, rnk \
                  FROM ( \
                    SELECT region_code, category, wide_str, \
                           SUM(qty) OVER (PARTITION BY region_code ORDER BY wide_str ASC NULLS LAST, hi_key ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS rs, \
                           RANK() OVER (PARTITION BY category ORDER BY amount DESC NULLS LAST, qty ASC, wide_str ASC NULLS LAST) AS rnk \
                    FROM fact_goose \
                    WHERE qty % 3 = 0 \
                  ) w \
                  WHERE rnk <= 5 \
                  ORDER BY category, rnk, region_code, wide_str NULLS LAST, rs NULLS LAST",
            ordered: true,
            spill_sensitive: true,
        },
        QueryCase {
            name: "chained_join_agg_window_order_spill",
            sql: "SELECT region_code, d_tag, wide_str, grp_qty, rnk \
                  FROM ( \
                    SELECT f.region_code, COALESCE(d.tag, 'NONE') AS d_tag, f.wide_str, \
                           SUM(f.qty) AS grp_qty, \
                           ROW_NUMBER() OVER ( \
                             PARTITION BY f.region_code \
                             ORDER BY SUM(f.qty) DESC, f.wide_str ASC NULLS LAST, COALESCE(d.tag, 'NONE') ASC \
                           ) AS rnk \
                    FROM fact_goose f \
                    LEFT JOIN dim_dup d ON f.dim_key = d.dim_key \
                    GROUP BY f.region_code, COALESCE(d.tag, 'NONE'), f.wide_str \
                  ) t \
                  WHERE rnk <= 6 \
                  ORDER BY region_code, rnk",
            ordered: true,
            spill_sensitive: true,
        },
        QueryCase {
            name: "set_op_dedup_intersect",
            sql: "SELECT dim_key FROM fact_goose INTERSECT SELECT dim_key FROM set_right",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "set_op_dedup_except",
            sql: "SELECT dim_key FROM fact_goose EXCEPT SELECT dim_key FROM set_right",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "set_op_varlen_intersect_spill",
            sql: "SELECT wide_str FROM fact_goose WHERE qty % 2 = 0 \
                  INTERSECT \
                  SELECT wide_str FROM fact_goose WHERE qty % 3 = 0",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "set_op_varlen_except_spill",
            sql: "SELECT wide_str FROM fact_goose WHERE qty % 2 = 0 \
                  EXCEPT \
                  SELECT wide_str FROM fact_goose WHERE qty % 3 = 0",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "parquet_scan_pushdown_and_multipage_dict",
            sql: "SELECT cat_dict, COUNT(*) AS cnt, COUNT(opt_i64) AS non_null_cnt, SUM(LENGTH(payload_plain)) AS sum_len \
                  FROM fact_parquet \
                  WHERE k_i64 % 3 <> 0 \
                  GROUP BY cat_dict \
                  ORDER BY cat_dict",
            ordered: true,
            spill_sensitive: false,
        },
        QueryCase {
            name: "parquet_ungrouped_scan_pushdown",
            sql: "SELECT COUNT(*) AS cnt, MIN(k_i64) AS mn, MAX(k_i64) AS mx, SUM(k_i64) AS sm \
                  FROM fact_parquet",
            ordered: false,
            spill_sensitive: false,
        },
    ]
}

fn execute_cell(
    dataset: &CrossFuzzDataset,
    host: &Arc<GlobalContext>,
    case: &QueryCase,
    spec: CellSpec,
) -> Result<ExecOutcome, String> {
    let CellSpec {
        drivers,
        budget,
        disabled,
    } = spec;
    let spill_guard = TestDir::new("cross-fuzz-spill");
    let spill_dir = spill_guard.path();
    let session = build_session(dataset, host, spill_dir, spec);
    let cancel = Arc::new(AtomicBool::new(false));
    let execution = session.query_execution(cancel, ScanByteBudget::new(None));
    let pool = execution.query_pool.clone();
    let before = session.config().fast_paths.selections();

    let result = (|| -> CellRowsResult {
        let stmt_ctx = session.statement_context(execution);
        let statement = stmt_ctx
            .query_logical_plan(case.sql)
            .map_err(|e| (e.code, format!("plan error: {e:?}")))?;
        let schema = Arc::new(statement.schema());
        let mut stream = PlannedQuery {
            ctx: &stmt_ctx,
            plan: (*statement).clone(),
            sink: None,
        }
        .prepare_lazy_stream(|_| ())
        .map_err(|e| (e.code, format!("prepare error: {e:?}")))?;
        let mut batches = Vec::new();
        for batch in &mut stream {
            batches.push(batch.map_err(|e| (e.code, format!("stream error: {e:?}")))?);
        }
        let spilled_bytes = stream.profile().map_or(0, |p| p.aggregate_spilled_bytes());
        drop(stream);
        let rows = concat_batches_to_rows(schema, &batches)
            .map_err(|e| (ErrorCode::Internal, format!("row decode error: {e:?}")))?;
        Ok((rows, spilled_bytes))
    })();

    let observed = session.config().fast_paths.selections().since(&before);
    drop(session);

    // 1. Switch honesty: no disabled fast path may ever fire.
    for path in disabled.iter() {
        if observed.contains(path) {
            return Err(format!(
                "switch honesty violated on {} (drivers={drivers}, budget={}, disabled={disabled}): disabled fast path '{}' fired (observed={observed})",
                case.name,
                budget.label(),
                path.id()
            ));
        }
    }

    // 2. Strict memory, spill-governor & spill-file conservation after stream + session drop.
    if let Some(ref p) = pool {
        let leaked = p.reserved_bytes();
        if leaked != 0 {
            return Err(format!(
                "MemoryPool leak on {} (drivers={drivers}, budget={}, disabled={disabled}): reserved_bytes={leaked} != 0",
                case.name,
                budget.label()
            ));
        }
    }
    let io_ctx = IoGlobalContext::of(host);
    let gov = io_ctx.spill_governor();
    gov.drain_cleanup();
    let gov_leaked: u64 = gov
        .all_device_snapshots()
        .into_iter()
        .map(|s| s.committed_live_bytes + s.reserved_pending_bytes + s.cleanup_pending_bytes)
        .sum();
    if gov_leaked != 0 {
        return Err(format!(
            "SpillGovernor leak on {} (drivers={drivers}, budget={}, disabled={disabled}): governor active/pending bytes={gov_leaked} != 0",
            case.name,
            budget.label()
        ));
    }
    let leftover_files = count_regular_files(spill_dir);
    if leftover_files != 0 {
        return Err(format!(
            "spill file leak on {} (drivers={drivers}, budget={}, disabled={disabled}): {leftover_files} files left in {}",
            case.name,
            budget.label(),
            spill_dir.display()
        ));
    }

    match result {
        Ok((rows, spilled_bytes)) => Ok(ExecOutcome {
            rows: Some(rows),
            observed_fast_paths: observed,
            spilled_bytes,
            oom_clean: false,
        }),
        Err((ErrorCode::MemoryLimitExceeded, _)) if matches!(budget, PoolBudget::Bytes(_)) => {
            Ok(ExecOutcome {
                rows: None,
                observed_fast_paths: observed,
                spilled_bytes: 0,
                oom_clean: true,
            })
        }
        Err((code, msg)) => Err(format!(
            "unexpected execution error on {} (drivers={drivers}, budget={}, disabled={disabled}, observed={observed}, code={code}): {msg}",
            case.name,
            budget.label()
        )),
    }
}

fn check_midstream_cancel(
    dataset: &CrossFuzzDataset,
    host: &Arc<GlobalContext>,
    case: &QueryCase,
    spec: CellSpec,
) -> Result<(), String> {
    let spill_guard = TestDir::new("cross-fuzz-cancel");
    let spill_dir = spill_guard.path();
    let session = build_session(dataset, host, spill_dir, spec);
    let cancel = Arc::new(AtomicBool::new(false));
    let execution = session.query_execution(Arc::clone(&cancel), ScanByteBudget::new(None));
    let pool = execution.query_pool.clone();

    let res = (|| -> Result<(), (ErrorCode, String)> {
        let stmt_ctx = session.statement_context(execution);
        let statement = stmt_ctx
            .query_logical_plan(case.sql)
            .map_err(|e| (e.code, format!("plan error: {e:?}")))?;
        let mut stream = PlannedQuery {
            ctx: &stmt_ctx,
            plan: (*statement).clone(),
            sink: None,
        }
        .prepare_lazy_stream(|_| ())
        .map_err(|e| (e.code, format!("prepare error: {e:?}")))?;

        let mut seen = 0usize;
        for batch in &mut stream {
            batch.map_err(|e| (e.code, format!("stream error: {e:?}")))?;
            seen += 1;
            if seen == 1 {
                cancel.store(true, Ordering::Relaxed);
            }
        }
        Ok(())
    })();
    drop(session);

    if let Err((code, msg)) = res
        && !matches!(code, ErrorCode::Cancelled | ErrorCode::MemoryLimitExceeded)
    {
        return Err(format!(
            "mid-stream cancel returned unexpected error code={code} on {}: {msg}",
            case.name
        ));
    }

    if let Some(ref p) = pool {
        let leaked = p.reserved_bytes();
        if leaked != 0 {
            return Err(format!(
                "MemoryPool leak after mid-stream cancel on {}: reserved_bytes={leaked}",
                case.name
            ));
        }
    }
    let io_ctx = IoGlobalContext::of(host);
    let gov = io_ctx.spill_governor();
    gov.drain_cleanup();
    let gov_leaked: u64 = gov
        .all_device_snapshots()
        .into_iter()
        .map(|s| s.committed_live_bytes + s.reserved_pending_bytes + s.cleanup_pending_bytes)
        .sum();
    if gov_leaked != 0 {
        return Err(format!(
            "SpillGovernor leak after mid-stream cancel on {}: active/pending bytes={gov_leaked}",
            case.name
        ));
    }
    let leftover = count_regular_files(spill_dir);
    if leftover != 0 {
        return Err(format!(
            "spill file leak after mid-stream cancel on {}: {leftover} files left",
            case.name
        ));
    }
    Ok(())
}

fn check_cell_against_reference(
    dataset: &CrossFuzzDataset,
    host: &Arc<GlobalContext>,
    case: &QueryCase,
    reference: &[Vec<ScalarValue>],
    spec: CellSpec,
    telemetry: &mut CrossMatrixTelemetry,
) {
    let CellSpec {
        drivers,
        budget,
        disabled,
    } = spec;
    telemetry.cells_run += 1;
    for path in disabled.iter() {
        telemetry.disabled_paths_tested.insert(path);
    }
    let outcome = execute_cell(dataset, host, case, spec)
        .unwrap_or_else(|err| panic!("cross-fuzz cell failed:\n{err}\nSQL:\n{}", case.sql));
    telemetry.zero_leak_checks += 1;
    for path in outcome.observed_fast_paths.iter() {
        telemetry.observed_paths.insert(path);
    }
    if outcome.spilled_bytes > 0 {
        telemetry.spilled_cells += 1;
        if drivers > 1 {
            telemetry.multi_driver_spilled_cells += 1;
        }
    }
    if outcome.oom_clean {
        telemetry.oom_clean_cells += 1;
        return;
    }
    let actual = outcome.rows.expect("successful outcome must contain rows");
    let policy = if case.ordered {
        ResultPolicy::ordered()
    } else {
        ResultPolicy::unordered()
    };
    compare_rows(reference, &actual, &policy).unwrap_or_else(|err| {
        panic!(
            "parity mismatch on {} (drivers={drivers}, budget={}, disabled={disabled}, observed={}, spilled={}):\n{err}\nSQL:\n{}",
            case.name,
            budget.label(),
            outcome.observed_fast_paths,
            outcome.spilled_bytes,
            case.sql
        )
    });
    telemetry.parity_ok += 1;
}

fn all_fast_paths() -> FastPathSet {
    FastPath::ALL.iter().copied().collect()
}

fn random_fast_path_subset(rng: &mut SplitMixRng, candidates: &[FastPath]) -> FastPathSet {
    let mut set = FastPathSet::default();
    if candidates.is_empty() {
        let count = (rng.next_u64() as usize % 5) + 1;
        for _ in 0..count {
            let idx = rng.next_u64() as usize % FastPath::ALL.len();
            set = set.with(FastPath::ALL[idx]);
        }
        return set;
    }
    // Always toggle off at least one path that actually fired on this query, plus optional noise.
    let primary = candidates[rng.next_u64() as usize % candidates.len()];
    set = set.with(primary);
    for &path in candidates {
        if rng.next_u64().is_multiple_of(3) {
            set = set.with(path);
        }
    }
    let extra_idx = rng.next_u64() as usize % FastPath::ALL.len();
    set.with(FastPath::ALL[extra_idx])
}

#[test]
fn multi_driver_tight_memory_and_fast_path_cross_fuzz() {
    let dataset = build_dataset(BASE_SEED);
    let host = GlobalContext::builder_from_host().build();
    let cases = query_cases();
    let mut rng = SplitMixRng::new(BASE_SEED ^ 0xD15A_B1ED_u64);
    let mut telemetry = CrossMatrixTelemetry::default();

    let all_disabled = all_fast_paths();
    let mut references: Vec<(Vec<Vec<ScalarValue>>, Vec<FastPath>)> =
        Vec::with_capacity(cases.len());

    // Phase 1: Establish 1-driver unbounded reference AND verify 1-driver all-fast-paths-disabled
    // + 4-driver unbounded baseline match identically.
    for case in cases {
        let base = execute_cell(
            &dataset,
            &host,
            case,
            CellSpec {
                drivers: 1,
                budget: PoolBudget::Unbounded,
                disabled: FastPathSet::default(),
            },
        )
        .unwrap_or_else(|err| panic!("1-driver baseline failed on {}: {err}", case.name));
        let ref_rows = base.rows.expect("unbounded baseline must succeed");
        let mut fired: BTreeSet<FastPath> = base.observed_fast_paths.iter().collect();
        for &p in &fired {
            telemetry.observed_paths.insert(p);
        }

        // 4-driver unbounded with all fast paths enabled (also discovers multi-driver paths).
        let multi = execute_cell(
            &dataset,
            &host,
            case,
            CellSpec {
                drivers: 4,
                budget: PoolBudget::Unbounded,
                disabled: FastPathSet::default(),
            },
        )
        .unwrap_or_else(|err| panic!("4-driver baseline failed on {}: {err}", case.name));
        for p in multi.observed_fast_paths.iter() {
            fired.insert(p);
            telemetry.observed_paths.insert(p);
        }
        let policy = if case.ordered {
            ResultPolicy::ordered()
        } else {
            ResultPolicy::unordered()
        };
        compare_rows(
            &ref_rows,
            multi
                .rows
                .as_ref()
                .expect("4-driver unbounded must succeed"),
            &policy,
        )
        .unwrap_or_else(|err| {
            panic!(
                "4-driver vs 1-driver parity mismatch on {}: {err}",
                case.name
            )
        });
        telemetry.cells_run += 2;
        telemetry.parity_ok += 2;
        telemetry.zero_leak_checks += 2;

        // 1-driver unbounded with EVERY fast path disabled (generic baseline parity).
        check_cell_against_reference(
            &dataset,
            &host,
            case,
            &ref_rows,
            CellSpec {
                drivers: 1,
                budget: PoolBudget::Unbounded,
                disabled: all_disabled,
            },
            &mut telemetry,
        );

        let fired_vec: Vec<FastPath> = fired.into_iter().collect();
        // Phase 2: Targeted single-fast-path disable under 4 drivers for every path that fired.
        for &path in &fired_vec {
            check_cell_against_reference(
                &dataset,
                &host,
                case,
                &ref_rows,
                CellSpec {
                    drivers: 4,
                    budget: PoolBudget::Unbounded,
                    disabled: FastPathSet::default().with(path),
                },
                &mut telemetry,
            );
        }

        references.push((ref_rows, fired_vec));
    }

    // Phase 3: Multi-driver (1, 4, 8) x tight memory pools (2 MiB, 768 KiB, 256 KiB, 32 KiB) x
    // {Empty, random targeted disable, ALL disabled} on spill-sensitive workloads.
    for (idx, case) in cases.iter().enumerate() {
        let (ref_rows, fired) = &references[idx];
        if !case.spill_sensitive {
            continue;
        }
        for &drivers in &[1usize, 4, 8] {
            for &budget in &[
                PoolBudget::Bytes(2 * 1024 * 1024),
                PoolBudget::Bytes(768 * 1024),
                PoolBudget::Bytes(256 * 1024),
                PoolBudget::Bytes(32 * 1024),
            ] {
                check_cell_against_reference(
                    &dataset,
                    &host,
                    case,
                    ref_rows,
                    CellSpec {
                        drivers,
                        budget,
                        disabled: FastPathSet::default(),
                    },
                    &mut telemetry,
                );
                let mask = if drivers == 8 {
                    all_disabled
                } else {
                    random_fast_path_subset(&mut rng, fired)
                };
                check_cell_against_reference(
                    &dataset,
                    &host,
                    case,
                    ref_rows,
                    CellSpec {
                        drivers,
                        budget,
                        disabled: mask,
                    },
                    &mut telemetry,
                );
            }
        }
    }

    // Phase 4: 48 randomized cross-matrix rounds across all query families, driver counts,
    // memory pool regimes, and random FastPathSet disable subsets.
    let driver_choices = [1usize, 4, 8];
    let budget_choices = [
        PoolBudget::Unbounded,
        PoolBudget::Bytes(2 * 1024 * 1024),
        PoolBudget::Bytes(768 * 1024),
        PoolBudget::Bytes(256 * 1024),
        PoolBudget::Bytes(32 * 1024),
    ];
    for _round in 0..48 {
        let q_idx = rng.next_u64() as usize % cases.len();
        let drivers = driver_choices[rng.next_u64() as usize % driver_choices.len()];
        let budget = budget_choices[rng.next_u64() as usize % budget_choices.len()];
        let (ref_rows, fired) = &references[q_idx];
        let mask = match rng.next_u64() % 4 {
            0 => FastPathSet::default(),
            1 => all_disabled,
            _ => random_fast_path_subset(&mut rng, fired),
        };
        check_cell_against_reference(
            &dataset,
            &host,
            &cases[q_idx],
            ref_rows,
            CellSpec {
                drivers,
                budget,
                disabled: mask,
            },
            &mut telemetry,
        );
    }

    // Phase 5: Mid-stream cancellation under 8-driver tight memory pools + disabled fast paths.
    for case in cases.iter().filter(|c| c.spill_sensitive).take(6) {
        check_midstream_cancel(
            &dataset,
            &host,
            case,
            CellSpec {
                drivers: 8,
                budget: PoolBudget::Bytes(768 * 1024),
                disabled: all_disabled,
            },
        )
        .unwrap_or_else(|err| panic!("mid-stream cancel failed:\n{err}\nSQL:\n{}", case.sql));
        telemetry.cancel_zero_leak_cells += 1;
        telemetry.zero_leak_checks += 1;
    }

    // Coverage honesty assertions so the cross-matrix cannot silently degrade into a no-op.
    assert!(
        telemetry.observed_paths.len() >= 15,
        "expected >= 15 distinct FastPath variants exercised, observed {}: {:?}",
        telemetry.observed_paths.len(),
        telemetry.observed_paths
    );
    assert!(
        telemetry.spilled_cells >= 20 && telemetry.multi_driver_spilled_cells >= 12,
        "expected substantial single- and multi-driver spill hits under tight memory pools, got {telemetry:?}"
    );
    assert!(
        telemetry.oom_clean_cells > 0,
        "expected at least one clean MemoryLimitExceeded hit under 32 KiB pool, got {telemetry:?}"
    );
    assert!(
        telemetry.cancel_zero_leak_cells >= 6,
        "expected mid-stream cancellation conservation coverage, got {telemetry:?}"
    );
    eprintln!(
        "fast_path_spill_cross_fuzz passed: cells={}, parity_ok={}, spilled={} (multi_driver={}), oom_clean={}, cancel_zero_leak={}, zero_leaks={}, observed_fast_paths={}",
        telemetry.cells_run,
        telemetry.parity_ok,
        telemetry.spilled_cells,
        telemetry.multi_driver_spilled_cells,
        telemetry.oom_clean_cells,
        telemetry.cancel_zero_leak_cells,
        telemetry.zero_leak_checks,
        telemetry.observed_paths.len(),
    );
}

#[test]
fn special_types_and_complex_aggs_spill_fast_path_parity() {
    let dir = TestDir::new("special-types-spill-fuzz");
    let root = dir.path();
    let table_path = root.join("special_types.goose");
    let right_path = root.join("special_right.goose");
    let rows = 10_000usize;
    let right_rows = 2_000usize;
    let mut rng = SplitMixRng::new(BASE_SEED ^ 0x5DEC_F10A_u64);
    let goose_opts = GooseWriteOptions {
        page_rows: Some(512),
        stripe_rows: Some(1_024),
        ..Default::default()
    };

    let schema = Schema::new(vec![
        Field::new("ord_k", DataType::Int64, false),
        Field::new("grp_k", DataType::Int64, true),
        Field::new("region_code", DataType::Utf8, false),
        Field::new("status_code", DataType::Utf8, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("dec38", DataType::Decimal(38, 10), true),
        Field::new("flt", DataType::Float64, true),
        Field::new("wide_str", DataType::Utf8, true),
    ]);
    let regions = ["NA", "EU", "APAC", "LATAM"];
    let statuses = ["OPEN", "FILLED", "HOLD"];
    let categories = ["c0", "c1", "c2", "c3", "c4", "c5"];
    let edge_floats: [f64; 10] = [
        0.0,
        -0.0,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::MIN_POSITIVE,
        5e-324,
        -0.125,
        0.125,
        1024.5,
    ];

    let mut ord_v = Vec::with_capacity(rows);
    let mut grp_v = Vec::with_capacity(rows);
    let mut reg_v = Vec::with_capacity(rows);
    let mut st_v = Vec::with_capacity(rows);
    let mut cat_v = Vec::with_capacity(rows);
    let mut dec_v = Vec::with_capacity(rows);
    let mut flt_v = Vec::with_capacity(rows);
    let mut str_v = Vec::with_capacity(rows);

    for i in 0..rows {
        let r1 = rng.next_u64();
        let r2 = rng.next_u64();
        ord_v.push(ScalarValue::Int64((i as i64) + 1));
        if r1.is_multiple_of(17) {
            grp_v.push(ScalarValue::Null(DataType::Int64));
        } else {
            grp_v.push(ScalarValue::Int64((r1 % 350) as i64));
        }
        reg_v.push(ScalarValue::Utf8(
            regions[(r1 as usize) % regions.len()].into(),
        ));
        st_v.push(ScalarValue::Utf8(
            statuses[((r1 >> 8) as usize) % statuses.len()].into(),
        ));
        cat_v.push(ScalarValue::Utf8(
            categories[((r1 >> 16) as usize) % categories.len()].into(),
        ));
        if r1.is_multiple_of(13) {
            dec_v.push(ScalarValue::Null(DataType::Decimal(38, 10)));
        } else {
            // Mix large 128-bit values across positive & negative ranges with skewed repeats.
            let bucket = if r2.is_multiple_of(5) {
                (r2 % 31) as i128
            } else {
                (i as i128) + 1
            };
            let sign = if (r2 >> 4).is_multiple_of(2) { 1 } else { -1 };
            let scaled = sign * (bucket * 1_000_000_000_000_000_000_i128 + 123_456_789);
            dec_v.push(ScalarValue::Decimal128(scaled, 38, 10));
        }
        if r2.is_multiple_of(11) {
            flt_v.push(ScalarValue::Null(DataType::Float64));
        } else if r2 % 11 < 5 {
            flt_v.push(ScalarValue::Float64(
                edge_floats[((r2 >> 8) as usize) % edge_floats.len()],
            ));
        } else {
            let v = (((r2 >> 16) % 2_000) as f64 - 1_000.0) * 0.25;
            flt_v.push(ScalarValue::Float64(v));
        }
        if r2.is_multiple_of(19) {
            str_v.push(ScalarValue::Null(DataType::Utf8));
        } else {
            let k = if r1.is_multiple_of(4) { i % 64 } else { i };
            str_v.push(ScalarValue::Utf8(format!(
                "unicode_spill_key_🦆_{k:06}_payload_over_sixteen_bytes"
            )));
        }
    }

    let batch = RowVector::new_with_rows(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &ord_v).unwrap(),
            Vector::from_scalars(&DataType::Int64, &grp_v).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &reg_v).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &st_v).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &cat_v).unwrap(),
            Vector::from_scalars(&DataType::Decimal(38, 10), &dec_v).unwrap(),
            Vector::from_scalars(&DataType::Float64, &flt_v).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &str_v).unwrap(),
        ],
        rows,
    )
    .unwrap();
    write_goose_file(
        &table_path,
        &schema,
        &[batch],
        goose_opts.clone(),
        &[],
        SinkWriteMode::Overwrite,
    )
    .unwrap();

    let right_schema = Schema::new(vec![
        Field::new("dec38", DataType::Decimal(38, 10), true),
        Field::new("flt", DataType::Float64, true),
        Field::new("wide_str", DataType::Utf8, true),
    ]);
    let mut rd = Vec::with_capacity(right_rows);
    let mut rf = Vec::with_capacity(right_rows);
    let mut rs = Vec::with_capacity(right_rows);
    for i in 0..right_rows {
        let src = (i * 5) % rows;
        rd.push(dec_v[src].clone());
        rf.push(flt_v[src].clone());
        rs.push(str_v[src].clone());
    }
    let right_batch = RowVector::new_with_rows(
        Arc::new(right_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Decimal(38, 10), &rd).unwrap(),
            Vector::from_scalars(&DataType::Float64, &rf).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &rs).unwrap(),
        ],
        right_rows,
    )
    .unwrap();
    write_goose_file(
        &right_path,
        &right_schema,
        &[right_batch],
        goose_opts,
        &[],
        SinkWriteMode::Overwrite,
    )
    .unwrap();

    let host = GlobalContext::builder_from_host().build();
    let all_disabled = all_fast_paths();
    let cases = [
        QueryCase {
            name: "special_float_nan_neg_zero_group_spill",
            sql: "SELECT flt, COUNT(*) AS cnt, MIN(ord_k) AS mn, MAX(ord_k) AS mx \
                  FROM special_types \
                  GROUP BY flt",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "special_dec38_group_agg_spill",
            sql: "SELECT dec38, COUNT(*) AS cnt, SUM(dec38) AS s, MIN(dec38) AS mn, MAX(dec38) AS mx \
                  FROM special_types \
                  GROUP BY dec38",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "special_string_agg_ordered_and_distinct_spill",
            sql: "SELECT grp_k, \
                         COUNT(DISTINCT wide_str) AS dw, \
                         STRING_AGG(wide_str, '|' ORDER BY ord_k) AS agg_s \
                  FROM special_types \
                  WHERE ord_k <= 4000 \
                  GROUP BY grp_k",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "special_cube_dec38_distinct_spill",
            sql: "SELECT region_code, status_code, category, \
                         COUNT(*) AS cnt, \
                         COUNT(DISTINCT grp_k) AS dg, \
                         SUM(dec38) AS s \
                  FROM special_types \
                  GROUP BY CUBE(region_code, status_code, category)",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "special_sort_float_dec38_varlen_spill",
            sql: "SELECT flt, dec38, wide_str, ord_k \
                  FROM special_types \
                  WHERE ord_k <= 5000 \
                  ORDER BY flt ASC NULLS FIRST, dec38 DESC NULLS LAST, wide_str ASC NULLS LAST, ord_k ASC",
            ordered: true,
            spill_sensitive: true,
        },
        QueryCase {
            name: "special_set_op_intersect_dec38_flt_varlen",
            sql: "SELECT flt, dec38, wide_str FROM special_types \
                  INTERSECT \
                  SELECT flt, dec38, wide_str FROM special_right",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "special_set_op_except_dec38_flt_varlen",
            sql: "SELECT flt, dec38, wide_str FROM special_types \
                  EXCEPT \
                  SELECT flt, dec38, wide_str FROM special_right",
            ordered: false,
            spill_sensitive: true,
        },
        QueryCase {
            name: "special_join_dec38_and_flt_keys_spill",
            sql: "SELECT l.region_code, COUNT(*) AS cnt, SUM(l.ord_k) AS s \
                  FROM special_types l \
                  JOIN special_right r ON l.dec38 = r.dec38 AND l.flt = r.flt \
                  GROUP BY l.region_code \
                  ORDER BY l.region_code",
            ordered: true,
            spill_sensitive: true,
        },
    ];

    let run_special = |case: &QueryCase, spec: CellSpec| -> Result<ExecOutcome, String> {
        let spill_guard = TestDir::new("special-types-spill-run");
        let spill_dir = spill_guard.path();
        let cfg = ExecutionConfig::default()
            .with_num_drivers(spec.drivers)
            .with_morsel_size(512)
            .with_batch_size(256)
            .with_memory_limit_bytes(spec.budget.limit_opt())
            .with_disabled_fast_paths(spec.disabled);
        let mut session =
            SessionContext::with_config_for_host(cfg, Arc::clone(&host)).with_spill_dir(spill_dir);
        session
            .register_goose("special_types", &table_path)
            .unwrap();
        session
            .register_goose("special_right", &right_path)
            .unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let execution = session.query_execution(cancel, ScanByteBudget::new(None));
        let pool = execution.query_pool.clone();
        let before = session.config().fast_paths.selections();

        let result = (|| -> CellRowsResult {
            let stmt_ctx = session.statement_context(execution);
            let statement = stmt_ctx
                .query_logical_plan(case.sql)
                .map_err(|e| (e.code, format!("plan error: {e:?}")))?;
            let schema = Arc::new(statement.schema());
            let mut stream = PlannedQuery {
                ctx: &stmt_ctx,
                plan: (*statement).clone(),
                sink: None,
            }
            .prepare_lazy_stream(|_| ())
            .map_err(|e| (e.code, format!("prepare error: {e:?}")))?;
            let mut batches = Vec::new();
            for batch in &mut stream {
                batches.push(batch.map_err(|e| (e.code, format!("stream error: {e:?}")))?);
            }
            let spilled_bytes = stream.profile().map_or(0, |p| p.aggregate_spilled_bytes());
            drop(stream);
            let rows = concat_batches_to_rows(schema, &batches)
                .map_err(|e| (ErrorCode::Internal, format!("row decode error: {e:?}")))?;
            Ok((rows, spilled_bytes))
        })();

        let observed = session.config().fast_paths.selections().since(&before);
        drop(session);

        for path in spec.disabled.iter() {
            if observed.contains(path) {
                return Err(format!(
                    "switch honesty violated on {} (drivers={}, budget={}, disabled={}): '{}' fired",
                    case.name,
                    spec.drivers,
                    spec.budget.label(),
                    spec.disabled,
                    path.id()
                ));
            }
        }
        if let Some(ref p) = pool {
            let leaked = p.reserved_bytes();
            if leaked != 0 {
                return Err(format!(
                    "MemoryPool leak on {} (drivers={}, budget={}): reserved_bytes={leaked}",
                    case.name,
                    spec.drivers,
                    spec.budget.label()
                ));
            }
        }
        let io_ctx = IoGlobalContext::of(&host);
        let gov = io_ctx.spill_governor();
        gov.drain_cleanup();
        let gov_leaked: u64 = gov
            .all_device_snapshots()
            .into_iter()
            .map(|s| s.committed_live_bytes + s.reserved_pending_bytes + s.cleanup_pending_bytes)
            .sum();
        if gov_leaked != 0 {
            return Err(format!(
                "SpillGovernor leak on {} (drivers={}, budget={}): bytes={gov_leaked}",
                case.name,
                spec.drivers,
                spec.budget.label()
            ));
        }
        let leftover = count_regular_files(spill_dir);
        if leftover != 0 {
            return Err(format!(
                "spill file leak on {}: {leftover} files left",
                case.name
            ));
        }

        match result {
            Ok((rows, spilled_bytes)) => Ok(ExecOutcome {
                rows: Some(rows),
                observed_fast_paths: observed,
                spilled_bytes,
                oom_clean: false,
            }),
            Err((ErrorCode::MemoryLimitExceeded, _))
                if matches!(spec.budget, PoolBudget::Bytes(_)) =>
            {
                Ok(ExecOutcome {
                    rows: None,
                    observed_fast_paths: observed,
                    spilled_bytes: 0,
                    oom_clean: true,
                })
            }
            Err((code, msg)) => Err(format!(
                "unexpected error on {} (drivers={}, budget={}, disabled={}, code={code}): {msg}",
                case.name,
                spec.drivers,
                spec.budget.label(),
                spec.disabled
            )),
        }
    };

    let mut spilled_count = 0usize;
    let mut multi_driver_spilled = 0usize;
    let mut parity_count = 0usize;
    let mut oom_count = 0usize;

    for case in &cases {
        let base = run_special(
            case,
            CellSpec {
                drivers: 1,
                budget: PoolBudget::Unbounded,
                disabled: FastPathSet::default(),
            },
        )
        .unwrap_or_else(|e| panic!("special baseline failed on {}: {e}", case.name));
        let ref_rows = base.rows.expect("unbounded baseline must succeed");
        let policy = if case.ordered {
            ResultPolicy::ordered()
        } else {
            ResultPolicy::unordered()
        };

        for &(drivers, budget, disabled) in &[
            (1, PoolBudget::Unbounded, all_disabled),
            (4, PoolBudget::Unbounded, FastPathSet::default()),
            (4, PoolBudget::Unbounded, all_disabled),
            (1, PoolBudget::Bytes(512 * 1024), FastPathSet::default()),
            (
                4,
                PoolBudget::Bytes(2 * 1024 * 1024),
                FastPathSet::default(),
            ),
            (4, PoolBudget::Bytes(1536 * 1024), all_disabled),
            (4, PoolBudget::Bytes(768 * 1024), all_disabled),
            (
                8,
                PoolBudget::Bytes(2 * 1024 * 1024),
                FastPathSet::default(),
            ),
            (8, PoolBudget::Bytes(768 * 1024), all_disabled),
            (4, PoolBudget::Bytes(64 * 1024), FastPathSet::default()),
        ] {
            let out = run_special(
                case,
                CellSpec {
                    drivers,
                    budget,
                    disabled,
                },
            )
            .unwrap_or_else(|e| panic!("special cell failed:\n{e}\nSQL:\n{}", case.sql));
            if out.spilled_bytes > 0 {
                spilled_count += 1;
                if drivers > 1 {
                    multi_driver_spilled += 1;
                }
            }
            if out.oom_clean {
                oom_count += 1;
                continue;
            }
            compare_rows(
                &ref_rows,
                out.rows.as_ref().expect("rows present"),
                &policy,
            )
            .unwrap_or_else(|err| {
                panic!(
                    "special-types parity mismatch on {} (drivers={drivers}, budget={}, disabled={disabled}, spilled={}):\n{err}\nSQL:\n{}",
                    case.name,
                    budget.label(),
                    out.spilled_bytes,
                    case.sql
                )
            });
            parity_count += 1;
        }
    }

    assert!(
        spilled_count >= 6 && multi_driver_spilled >= 3,
        "expected special-types single & multi-driver spill coverage, got spilled={spilled_count}, multi={multi_driver_spilled}, oom={oom_count}"
    );
    eprintln!(
        "special_types_and_complex_aggs_spill_fast_path_parity passed: parity_ok={parity_count}, spilled={spilled_count} (multi_driver={multi_driver_spilled}), oom_clean={oom_count}"
    );
}
