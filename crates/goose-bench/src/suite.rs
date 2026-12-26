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

//! Deterministic fixed-seed 8-workload benchmark suite & baseline regression gate for
//! `cargo x bench`.

mod blindspot;
pub mod fast_paths;
mod input;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod test_utils;

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;

use fastant::Instant;
use goose_dataframe::Database;
use goose_dataframe::QueryStream;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionProfile;
use goose_exec::FastPathSet;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::VariantBuilder;
use goose_ir::VariantValue;
use goose_ir::hash::Xxh3_64;
use goose_ir::parse_date32;
use goose_ir::variant::parse_json_into;
use goose_test_utils::comparison::Comparison;
use goose_test_utils::comparison::FloatIdentity;
use goose_test_utils::comparison::compare_values;
use goose_test_utils::fixtures::SplitMixRng;
use goose_test_utils::fixtures::plan_is_ordered;
use goose_vector::RowVector;
use goose_vector::Vector;
pub use input::QuerySuite;
use serde::Deserialize;
use serde::Serialize;

use crate::BenchError;

pub const DEFAULT_BENCH_SEED: u64 = u64::from_be_bytes(*b"GOOSE001");
pub const DEFAULT_BENCH_ROWS: usize = 500_000;
pub const QUICK_BENCH_ROWS: usize = 100_000;
pub const DEFAULT_ROW_GROUP_SIZE: usize = 32_768;
pub const DEFAULT_WARMUP: usize = 1;
pub const DEFAULT_ITERATIONS: usize = 5;
pub const DEFAULT_MAX_REGRESSION_PCT: f64 = 10.0;
const MANIFEST_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum BenchSuiteKind {
    #[default]
    Core,
    Blindspot,
}

impl BenchSuiteKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Core => "core",
            Self::Blindspot => "blindspot",
        }
    }

    pub fn parse(s: &str) -> exn::Result<Self, BenchError> {
        match s {
            "core" => Ok(Self::Core),
            "blindspot" => Ok(Self::Blindspot),
            other => Err(BenchError::internal(format!(
                "Unknown --suite '{other}' (expected 'core' or 'blindspot')"
            ))
            .into()),
        }
    }
}

#[derive(Debug, Clone)]
pub struct BenchConfig {
    pub suite: BenchSuiteKind,
    pub seed: u64,
    pub rows: usize,
    pub row_group_size: usize,
    pub threads: usize,
    pub warmup: usize,
    pub iterations: usize,
    pub data_dir: Option<PathBuf>,
    pub query_suite: Option<PathBuf>,
    pub save_baseline: Option<PathBuf>,
    pub compare_baseline: Option<PathBuf>,
    pub allow_cross_config: bool,
    pub max_regression_pct: f64,
    /// Comma-separated substrings; a workload runs when its name contains any of them.
    pub filter: Option<String>,
    /// Diagnostic only: specialized execution paths to replace with their generic equivalents.
    pub disabled_fast_paths: FastPathSet,
}

impl Default for BenchConfig {
    fn default() -> Self {
        let threads = goose_ir::GlobalContext::current().available_parallelism();
        Self {
            suite: BenchSuiteKind::Core,
            seed: DEFAULT_BENCH_SEED,
            rows: DEFAULT_BENCH_ROWS,
            row_group_size: DEFAULT_ROW_GROUP_SIZE,
            threads,
            warmup: DEFAULT_WARMUP,
            iterations: DEFAULT_ITERATIONS,
            data_dir: None,
            query_suite: None,
            save_baseline: None,
            compare_baseline: None,
            allow_cross_config: false,
            max_regression_pct: DEFAULT_MAX_REGRESSION_PCT,
            filter: None,
            disabled_fast_paths: FastPathSet::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetManifest {
    pub version: u32,
    pub seed: u64,
    pub rows: usize,
    pub row_group_size: usize,
    pub total_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct BenchDataset {
    pub dir: PathBuf,
    pub fact_parquet: PathBuf,
    pub users_parquet: PathBuf,
    pub skus_parquet: PathBuf,
    pub blocked_parquet: PathBuf,
    pub total_bytes: u64,
    pub cache_reused: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkloadResult {
    pub name: String,
    /// Effective execution drivers. Older reports only recorded suite threads.
    #[serde(default)]
    pub drivers: usize,
    pub rows_out: usize,
    pub checksum: String,
    pub exact_checksum: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub float_values: Option<Vec<FloatCell>>,
    pub min_ms: f64,
    pub median_ms: f64,
    pub p95_ms: f64,
    pub mad_ms: f64,
    pub rows_per_sec: f64,
    pub mib_per_sec: f64,
    pub spilled_bytes: u64,
    pub pruned_row_groups: u64,
    pub samples_ms: Vec<f64>,
    /// Fast paths whose selection condition held during the first run of this workload.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fast_paths: Vec<String>,
}

/// Hash used for the canonical, length-delimited result cells in this report.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum ChecksumAlgorithm {
    #[serde(rename = "xxh3-64")]
    Xxh3_64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchReport {
    pub checksum_algorithm: ChecksumAlgorithm,
    pub version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suite_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_suite: Option<QuerySuite>,
    pub git_sha: String,
    pub os: String,
    pub arch: String,
    pub threads: usize,
    pub rows: usize,
    pub seed: u64,
    pub row_group_size: usize,
    pub warmup: usize,
    pub iterations: usize,
    pub dataset_bytes: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub disabled_fast_paths: String,
    pub workloads: Vec<WorkloadResult>,
}

fn matches_filter(name: &str, filter: &str) -> bool {
    filter
        .split(',')
        .map(str::trim)
        .any(|part| !part.is_empty() && name.contains(part))
}

impl BenchReport {
    /// Compare a requested subset against the same subset of a full baseline.
    pub fn retain_matching(&mut self, filter: &str) {
        self.workloads.retain(|w| matches_filter(&w.name, filter));
    }

    fn results_agree(&self, base: &WorkloadResult, current: &WorkloadResult) -> bool {
        let comparison =
            tolerance_for(&report_tolerances(self), &current.name).map(|t| t.comparison);
        reports_agree(base, current, comparison)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ComparisonVerdict {
    Ok,
    Faster,
    WithinNoise,
    Regression,
    ChecksumMismatch,
    MissingInBaseline,
}

impl ComparisonVerdict {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Ok => "OK",
            Self::Faster => "FASTER",
            Self::WithinNoise => "WITHIN_NOISE",
            Self::Regression => "REGRESSION",
            Self::ChecksumMismatch => "CHECKSUM_MISMATCH",
            Self::MissingInBaseline => "NEW",
        }
    }
}

#[derive(Debug, Clone)]
pub struct ComparisonRow {
    pub workload: String,
    pub base_median_ms: Option<f64>,
    pub curr_median_ms: f64,
    pub delta_pct: Option<f64>,
    pub verdict: ComparisonVerdict,
    /// MAD divided by median for the two reports, when a slowdown falls within the noise band.
    pub noise_pct: Option<(f64, f64)>,
}

#[derive(Debug, Clone)]
pub struct ComparisonSummary {
    pub config_mismatches: Vec<String>,
    pub workload_errors: Vec<String>,
    pub rows: Vec<ComparisonRow>,
    pub passed: bool,
    pub max_regression_pct: f64,
    pub checksum_enforced: bool,
}

impl ComparisonSummary {
    /// Identity and result failures are final. Only timing regressions get a second run.
    pub fn has_hard_failure(&self, allow_cross_config: bool) -> bool {
        !self.workload_errors.is_empty()
            || (!allow_cross_config && !self.config_mismatches.is_empty())
            || self.rows.iter().any(|r| {
                r.verdict == ComparisonVerdict::ChecksumMismatch
                    || (!allow_cross_config && r.verdict == ComparisonVerdict::MissingInBaseline)
            })
    }

    pub fn repeats_regression(&self, first: &Self) -> bool {
        self.rows.iter().any(|r| {
            r.verdict == ComparisonVerdict::Regression
                && first.rows.iter().any(|old| {
                    old.workload == r.workload && old.verdict == ComparisonVerdict::Regression
                })
        })
    }
}

struct TempDirGuard {
    path: Option<PathBuf>,
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        if let Some(ref p) = self.path {
            let _ = std::fs::remove_dir_all(p);
        }
    }
}

fn parse_variant_val(s: &str) -> exn::Result<VariantValue, BenchError> {
    let mut b = VariantBuilder::new();
    parse_json_into(s, &mut b)
        .map_err(|e| BenchError::internal(format!("Variant parse error: {e}")))?;
    b.finish()
        .map_err(|e| BenchError::internal(format!("Variant size error: {e}")).into())
}

/// Generates or loads a deterministic fixed-seed Parquet benchmark dataset in `dir`.
pub fn generate_or_load_dataset(
    dir: &Path,
    seed: u64,
    rows: usize,
    row_group_size: usize,
) -> exn::Result<BenchDataset, BenchError> {
    std::fs::create_dir_all(dir)
        .map_err(|e| BenchError::internal(format!("Failed to create {}: {e}", dir.display())))?;

    let fact_parquet = dir.join("fact_events.parquet");
    let users_parquet = dir.join("dim_users.parquet");
    let skus_parquet = dir.join("dim_skus.parquet");
    let blocked_parquet = dir.join("blocked_users.parquet");
    let manifest_path = dir.join("manifest.json");

    if manifest_path.exists()
        && fact_parquet.exists()
        && users_parquet.exists()
        && skus_parquet.exists()
        && blocked_parquet.exists()
        && let Ok(raw) = std::fs::read_to_string(&manifest_path)
        && let Ok(m) = serde_json::from_str::<DatasetManifest>(&raw)
        && m.version == MANIFEST_VERSION
        && m.seed == seed
        && m.rows == rows
        && m.row_group_size == row_group_size
    {
        return Ok(BenchDataset {
            dir: dir.to_path_buf(),
            fact_parquet,
            users_parquet,
            skus_parquet,
            blocked_parquet,
            total_bytes: m.total_bytes,
            cache_reused: true,
        });
    }

    let mut rng = SplitMixRng::from_raw_seed(seed);
    let user_count = (rows / 20).clamp(1_000, 50_000);
    let sku_count = (rows / 50).clamp(250, 10_000);

    // 1. dim_users
    let users_schema = Schema::new(vec![
        Field::new("user_id", DataType::Int64, false),
        Field::new("segment", DataType::Utf8, false),
        Field::new("country", DataType::Utf8, false),
        Field::new("is_blocked", DataType::Boolean, false),
    ]);
    let segments = ["ENTERPRISE", "MIDMARKET", "SMB", "CONSUMER", "STARTUP"];
    let countries = ["US", "DE", "JP", "SG", "GB", "FR", "CA", "AU", "BR", "IN"];
    let mut u_id = Vec::with_capacity(user_count);
    let mut u_seg = Vec::with_capacity(user_count);
    let mut u_ctry = Vec::with_capacity(user_count);
    let mut u_blk = Vec::with_capacity(user_count);
    let mut blocked_ids = Vec::with_capacity(user_count / 5 + 1);

    for idx in 0..user_count {
        let uid = (idx as i64) + 1;
        let r = rng.next_u64();
        let blocked = (r % 100) < 15;
        if blocked {
            blocked_ids.push(ScalarValue::Int64(uid));
        }
        u_id.push(ScalarValue::Int64(uid));
        u_seg.push(ScalarValue::Utf8(
            segments[((r >> 8) as usize) % segments.len()].into(),
        ));
        u_ctry.push(ScalarValue::Utf8(
            countries[((r >> 16) as usize) % countries.len()].into(),
        ));
        u_blk.push(ScalarValue::Boolean(blocked));
    }
    let users_batch = RowVector::new_with_rows(
        Arc::new(users_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &u_id).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Utf8, &u_seg).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Utf8, &u_ctry).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Boolean, &u_blk).map_err(BenchError::from_vector)?,
        ],
        user_count,
    )
    .map_err(BenchError::from_vector)?;
    write_parquet_file(
        &users_parquet,
        &users_schema,
        &[users_batch],
        row_group_size,
    )
    .map_err(BenchError::from_io)?;

    // 2. blocked_users
    let blocked_schema = Schema::new(vec![Field::new("user_id", DataType::Int64, false)]);
    let blocked_len = blocked_ids.len();
    let blocked_batch = RowVector::new_with_rows(
        Arc::new(blocked_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &blocked_ids)
                .map_err(BenchError::from_vector)?,
        ],
        blocked_len,
    )
    .map_err(BenchError::from_vector)?;
    write_parquet_file(
        &blocked_parquet,
        &blocked_schema,
        &[blocked_batch],
        row_group_size,
    )
    .map_err(BenchError::from_io)?;

    // 3. dim_skus
    let skus_schema = Schema::new(vec![
        Field::new("sku_id", DataType::Int64, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("unit_cost", DataType::Float64, false),
    ]);
    let categories = [
        "COMPUTE",
        "STORAGE",
        "NETWORK",
        "SECURITY",
        "ANALYTICS",
        "AI_ML",
        "DEVOPS",
        "EDGE",
    ];
    let mut s_id = Vec::with_capacity(sku_count);
    let mut s_cat = Vec::with_capacity(sku_count);
    let mut s_cost = Vec::with_capacity(sku_count);
    for idx in 0..sku_count {
        let r = rng.next_u64();
        s_id.push(ScalarValue::Int64((idx as i64) + 1));
        s_cat.push(ScalarValue::Utf8(
            categories[((r >> 4) as usize) % categories.len()].into(),
        ));
        let cost = ((r % 2000) as f64 + 100.0) / 10.0;
        s_cost.push(ScalarValue::Float64(cost));
    }
    let skus_batch = RowVector::new_with_rows(
        Arc::new(skus_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &s_id).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Utf8, &s_cat).map_err(BenchError::from_vector)?,
            Vector::from_scalars(&DataType::Float64, &s_cost).map_err(BenchError::from_vector)?,
        ],
        sku_count,
    )
    .map_err(BenchError::from_vector)?;
    write_parquet_file(&skus_parquet, &skus_schema, &[skus_batch], row_group_size)
        .map_err(BenchError::from_io)?;

    // 4. fact_events (pre-built Variant dictionary of 64 distinct docs for fast generation,
    //    monotonically ordered by event_date across row groups so ZoneMap pruning excels!)
    let fact_schema = Schema::new(vec![
        Field::new("event_id", DataType::Int64, false),
        Field::new("user_id", DataType::Int64, false),
        Field::new("sku_id", DataType::Int64, false),
        Field::new("region_code", DataType::Utf8, false),
        Field::new("status_code", DataType::Utf8, false),
        Field::new("merchant_key", DataType::Utf8, false),
        Field::new("event_date", DataType::Date32, false),
        Field::new("qty", DataType::Int64, false),
        Field::new("price", DataType::Float64, false),
        Field::new("discount", DataType::Float64, false),
        Field::new("tax", DataType::Float64, false),
        Field::new("payload", DataType::Variant, false),
    ]);
    let base_date = parse_date32("2022-01-01")
        .map_err(|e| BenchError::internal(format!("Date parse error: {e}")))?;
    let regions = ["NA", "EU", "APAC", "LATAM"];
    let statuses = ["O", "F"];
    let variant_pool: Vec<VariantValue> = (0..64usize)
        .map(|i| {
            let s = format!(
                r#"{{"cat":"cat_{}","tier":{},"score":{},"tags":["t{}","b{}"]}}"#,
                i % 8,
                (i % 4) + 1,
                (i * 7) % 100,
                i % 3,
                i % 5
            );
            parse_variant_val(&s)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let merchant_pool: Vec<String> = (0..2_048usize)
        .map(|i| format!("merchant_partner_{i:04}"))
        .collect();

    let chunk_size = row_group_size.max(1_024);
    let mut batches = Vec::with_capacity(rows.div_ceil(chunk_size));
    let mut remaining = rows;
    let mut global_idx = 0usize;

    while remaining > 0 {
        let take = remaining.min(chunk_size);
        let mut f_eid = Vec::with_capacity(take);
        let mut f_uid = Vec::with_capacity(take);
        let mut f_sid = Vec::with_capacity(take);
        let mut f_reg = Vec::with_capacity(take);
        let mut f_st = Vec::with_capacity(take);
        let mut f_merch = Vec::with_capacity(take);
        let mut f_dt = Vec::with_capacity(take);
        let mut f_qty = Vec::with_capacity(take);
        let mut f_price = Vec::with_capacity(take);
        let mut f_disc = Vec::with_capacity(take);
        let mut f_tax = Vec::with_capacity(take);
        let mut f_var = Vec::with_capacity(take);

        for _ in 0..take {
            let r1 = rng.next_u64();
            let r2 = rng.next_u64();
            let day_offset = ((global_idx as u64) * 1_460 / (rows.max(1) as u64)) as i32;
            f_eid.push(ScalarValue::Int64((global_idx as i64) + 1));
            f_uid.push(ScalarValue::Int64(((r1 % (user_count as u64)) + 1) as i64));
            f_sid.push(ScalarValue::Int64(
                (((r1 >> 20) % (sku_count as u64)) + 1) as i64,
            ));
            f_reg.push(ScalarValue::Utf8(
                regions[((r1 >> 40) as usize) % regions.len()].into(),
            ));
            f_st.push(ScalarValue::Utf8(
                statuses[((r1 >> 48) as usize) % statuses.len()].into(),
            ));
            f_merch.push(ScalarValue::Utf8(
                merchant_pool[(r2 as usize) % merchant_pool.len()].clone(),
            ));
            f_dt.push(ScalarValue::Date32(base_date + day_offset));
            f_qty.push(ScalarValue::Int64(((r2 >> 12) % 50 + 1) as i64));
            let price = (((r2 >> 20) % 4_900) as f64 + 100.0) / 10.0;
            f_price.push(ScalarValue::Float64(price));
            let disc = (((r2 >> 36) % 11) as f64) / 100.0;
            f_disc.push(ScalarValue::Float64(disc));
            let tax = (((r2 >> 44) % 9) as f64) / 100.0;
            f_tax.push(ScalarValue::Float64(tax));
            f_var.push(ScalarValue::Variant(
                variant_pool[((r2 >> 52) as usize) % variant_pool.len()].clone(),
            ));
            global_idx += 1;
        }

        let batch = RowVector::new_with_rows(
            Arc::new(fact_schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &f_eid).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &f_uid).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &f_sid).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Utf8, &f_reg).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Utf8, &f_st).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Utf8, &f_merch).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Date32, &f_dt).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Int64, &f_qty).map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Float64, &f_price)
                    .map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Float64, &f_disc)
                    .map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Float64, &f_tax)
                    .map_err(BenchError::from_vector)?,
                Vector::from_scalars(&DataType::Variant, &f_var)
                    .map_err(BenchError::from_vector)?,
            ],
            take,
        )
        .map_err(BenchError::from_vector)?;
        batches.push(batch);
        remaining -= take;
    }

    write_parquet_file(&fact_parquet, &fact_schema, &batches, row_group_size)
        .map_err(BenchError::from_io)?;

    let mut total_bytes = 0u64;
    for p in [
        &fact_parquet,
        &users_parquet,
        &skus_parquet,
        &blocked_parquet,
    ] {
        total_bytes = total_bytes.saturating_add(
            std::fs::metadata(p)
                .map_err(|e| BenchError::internal(format!("Metadata error {}: {e}", p.display())))?
                .len(),
        );
    }

    let manifest = DatasetManifest {
        version: MANIFEST_VERSION,
        seed,
        rows,
        row_group_size,
        total_bytes,
    };
    let manifest_json = serde_json::to_string_pretty(&manifest)
        .map_err(|e| BenchError::internal(format!("Manifest encode error: {e}")))?;
    std::fs::write(&manifest_path, manifest_json).map_err(|e| {
        BenchError::internal(format!("Failed to write {}: {e}", manifest_path.display()))
    })?;

    Ok(BenchDataset {
        dir: dir.to_path_buf(),
        fact_parquet,
        users_parquet,
        skus_parquet,
        blocked_parquet,
        total_bytes,
        cache_reused: false,
    })
}

pub struct WorkloadDef<'a> {
    pub name: &'a str,
    pub sql: &'a str,
    pub spill_workload: bool,
}

pub fn benchmark_workloads() -> &'static [WorkloadDef<'static>] {
    &[
        WorkloadDef {
            name: "q01_scan_filter_prune",
            sql: "SELECT SUM(price * discount) AS disc_rev, SUM(qty) AS tot_qty, COUNT(*) AS cnt \
                  FROM fact_events \
                  WHERE event_date >= DATE '2024-01-01' \
                    AND event_date < DATE '2024-07-01' \
                    AND discount BETWEEN 0.03 AND 0.07 \
                    AND qty < 25",
            spill_workload: false,
        },
        WorkloadDef {
            name: "q02_hash_agg_low_ndv",
            sql: "SELECT region_code, status_code, \
                         SUM(qty) AS sum_qty, \
                         SUM(price) AS sum_price, \
                         SUM(price * (1.0 - discount)) AS sum_disc_price, \
                         SUM(price * (1.0 - discount) * (1.0 + tax)) AS sum_charge, \
                         AVG(qty) AS avg_qty, \
                         AVG(price) AS avg_price, \
                         MIN(discount) AS min_disc, \
                         COUNT(*) AS cnt \
                  FROM fact_events \
                  GROUP BY region_code, status_code \
                  ORDER BY region_code, status_code",
            spill_workload: false,
        },
        WorkloadDef {
            name: "q03_hash_agg_high_ndv_utf8",
            sql: "SELECT sku_id, merchant_key, COUNT(*) AS cnt, SUM(qty) AS tot_qty \
                  FROM fact_events \
                  GROUP BY sku_id, merchant_key \
                  ORDER BY tot_qty DESC, sku_id ASC, merchant_key ASC \
                  LIMIT 50",
            spill_workload: false,
        },
        WorkloadDef {
            name: "q04_join_3way_bitset_topn",
            sql: "SELECT u.country, s.category, \
                         SUM(f.price * (1.0 - f.discount)) AS net_rev, \
                         COUNT(*) AS cnt \
                  FROM fact_events f \
                  JOIN dim_users u ON f.user_id = u.user_id \
                  JOIN dim_skus s ON f.sku_id = s.sku_id \
                  WHERE u.segment = 'ENTERPRISE' \
                    AND s.category IN ('COMPUTE', 'STORAGE', 'ANALYTICS') \
                    AND f.event_date >= DATE '2023-06-01' \
                  GROUP BY u.country, s.category \
                  ORDER BY net_rev DESC, u.country ASC, s.category ASC \
                  LIMIT 20",
            spill_workload: false,
        },
        WorkloadDef {
            name: "q05_join_anti_semi",
            sql: "SELECT f.region_code, COUNT(*) AS valid_cnt, SUM(f.qty) AS valid_qty \
                  FROM fact_events f \
                  LEFT SEMI JOIN dim_users u ON f.user_id = u.user_id AND u.segment IN ('ENTERPRISE', 'MIDMARKET') \
                  LEFT ANTI JOIN blocked_users b ON f.user_id = b.user_id \
                  GROUP BY f.region_code \
                  ORDER BY f.region_code",
            spill_workload: false,
        },
        WorkloadDef {
            name: "q06_variant_path_agg",
            sql: "SELECT CAST(payload['cat'] AS VARCHAR) AS vcat, \
                         COUNT(*) AS cnt, \
                         SUM(TRY_CAST(CAST(payload['score'] AS VARCHAR) AS BIGINT)) AS sum_score, \
                         AVG(ARRAY_LENGTH(payload['tags'])) AS avg_tags \
                  FROM fact_events \
                  WHERE TRY_CAST(CAST(payload['tier'] AS VARCHAR) AS BIGINT) >= 2 \
                  GROUP BY CAST(payload['cat'] AS VARCHAR) \
                  ORDER BY vcat",
            spill_workload: false,
        },
        WorkloadDef {
            name: "q07_window_partition_rank",
            sql: "SELECT region_code, COUNT(*) AS ranked_rows, SUM(rn) AS sum_rn \
                  FROM ( \
                    SELECT region_code, \
                           ROW_NUMBER() OVER (PARTITION BY region_code ORDER BY price DESC, event_id ASC) AS rn, \
                           SUM(qty) OVER (PARTITION BY region_code ORDER BY event_id ASC) AS running_qty \
                    FROM fact_events \
                    WHERE event_date >= DATE '2025-07-01' \
                  ) w \
                  WHERE rn <= 200 \
                  GROUP BY region_code \
                  ORDER BY region_code",
            spill_workload: false,
        },
        WorkloadDef {
            name: "q08_external_lz4_spill",
            sql: "SELECT f.event_id, f.merchant_key, u.country, f.price \
                  FROM fact_events f \
                  JOIN dim_users u ON f.user_id = u.user_id \
                  WHERE f.event_date >= DATE '2025-01-01' \
                  ORDER BY f.merchant_key DESC, f.event_id ASC",
            spill_workload: true,
        },
    ]
}

/// A bound on the floating-point result columns of one built-in workload whose values depend on
/// the order in which parallel drivers combine partial results. Every other result column, and
/// every column of a workload without an entry, must reproduce exactly across warmup runs,
/// measured iterations and baseline comparisons: integers, decimals, strings and temporal
/// values by their text, and floats bit for bit under SQL equality (all NaNs equal and
/// `-0.0 == 0.0`).
#[derive(Debug, Clone, Copy)]
pub struct FloatTolerance<'a> {
    pub workload: &'a str,
    /// Zero-based result columns that share the bound.
    pub columns: &'a [usize],
    pub comparison: Comparison,
}

/// SUM and AVG over DOUBLE inputs. For n terms, every summation order lies within
/// (n - 1) * 2^-53 * sum(|x|) of the exact sum, so two orders of same-signed terms differ by at
/// most 2 * (n - 1) * 2^-53 of the result: below 1e-9 up to 4.5 million input rows.
const PARALLEL_FLOAT_SUM: Comparison = Comparison::Relative {
    max: 1e-9,
    justification: "parallel drivers add DOUBLE partial sums in a nondeterministic order; two \
                    orders of n same-signed terms differ by at most 2(n-1)*2^-53 of the sum, \
                    below 1e-9 up to 4.5 million rows",
};

/// STDDEV_SAMP and CORR. Drivers merge partial counts, means and centered moments in a
/// nondeterministic order, and each merge rounds the shifted moments.
const PARALLEL_MOMENTS: Comparison = Comparison::Relative {
    max: 1e-9,
    justification: "parallel drivers merge DOUBLE partial moments in a nondeterministic order; \
                    each merge rounds the shifted mean and centered sums",
};

/// Sums of POWER, EXP and LOG10 results. The platform math library rounds each term, and
/// drivers add the partial sums in a nondeterministic order.
const PARALLEL_TRANSCENDENTAL_SUM: Comparison = Comparison::Relative {
    max: 1e-9,
    justification: "platform math library results are added by parallel drivers in a \
                    nondeterministic order; two orders of n positive terms differ by at most \
                    2(n-1)*2^-53 of the sum",
};

/// Bounded columns of [`benchmark_workloads`].
pub const CORE_FLOAT_TOLERANCES: &[FloatTolerance<'static>] = &[
    // disc_rev
    FloatTolerance {
        workload: "q01_scan_filter_prune",
        columns: &[0],
        comparison: PARALLEL_FLOAT_SUM,
    },
    // sum_price, sum_disc_price, sum_charge and avg_price
    FloatTolerance {
        workload: "q02_hash_agg_low_ndv",
        columns: &[3, 4, 5, 7],
        comparison: PARALLEL_FLOAT_SUM,
    },
    // net_rev
    FloatTolerance {
        workload: "q04_join_3way_bitset_topn",
        columns: &[2],
        comparison: PARALLEL_FLOAT_SUM,
    },
];

/// Bounded columns of the blindspot suite's workloads.
pub const BLINDSPOT_FLOAT_TOLERANCES: &[FloatTolerance<'static>] = &[
    sum_columns("z01_agg_uniform_control", &[2, 3]),
    sum_columns("z02_agg_zipf12", &[2, 3]),
    sum_columns("z03_agg_zipf20_extreme", &[2, 3]),
    sum_columns("z04_agg_null_heavy_50pct", &[2]),
    sum_columns("z05_agg_zipf_str_high_ndv", &[2]),
    sum_columns("z06_join_probe_uniform_control", &[2]),
    sum_columns("z07_join_probe_zipf15", &[2]),
    sum_columns("z08_join_probe_zipf20_left_residual", &[2]),
    sum_columns("z09_join_many_to_many_zipf", &[2]),
    sum_columns("z10_join_null_heavy_anti", &[1]),
    sum_columns("z12_window_zipf15_giant_part", &[1]),
    sum_columns("p01_asof_join_zipf_inner", &[1]),
    sum_columns("p02_asof_join_zipf_left", &[2]),
    sum_columns("p03_range_join_between", &[1]),
    sum_columns("p04_unnest_split_agg", &[2]),
    sum_columns("p05_grouping_sets_cube", &[4]),
    FloatTolerance {
        workload: "p08_approx_distinct_and_moments",
        columns: &[2, 3],
        comparison: PARALLEL_MOMENTS,
    },
    sum_columns("p09_qualify_topk_per_group", &[1]),
    sum_columns("p10_window_sliding_rows_frame", &[0]),
    sum_columns("p11_window_first_last_value", &[1]),
    sum_columns("p12_large_in_list_64", &[1]),
    sum_columns("p13_correlated_scalar_subquery", &[1]),
    sum_columns("p15_pivot_static", &[1, 2, 3, 4, 5, 6, 7, 8]),
    FloatTolerance {
        workload: "f08_math_transcendental_greatest",
        columns: &[0, 1, 2, 3],
        comparison: PARALLEL_TRANSCENDENTAL_SUM,
    },
];

const fn sum_columns(workload: &'static str, columns: &'static [usize]) -> FloatTolerance<'static> {
    FloatTolerance {
        workload,
        columns,
        comparison: PARALLEL_FLOAT_SUM,
    }
}

/// The tolerances of the suite a report ran: a built-in table, or those an external query
/// suite manifest declares.
fn report_tolerances(report: &BenchReport) -> Vec<FloatTolerance<'_>> {
    if let Some(suite) = &report.query_suite {
        suite.tolerances()
    } else if report.suite_kind.as_deref() == Some(BenchSuiteKind::Blindspot.as_str()) {
        BLINDSPOT_FLOAT_TOLERANCES.to_vec()
    } else {
        CORE_FLOAT_TOLERANCES.to_vec()
    }
}

fn tolerance_for<'a>(
    tolerances: &'a [FloatTolerance<'a>],
    workload: &str,
) -> Option<&'a FloatTolerance<'a>> {
    tolerances.iter().find(|t| t.workload == workload)
}

/// Rejects a tolerance that names an unknown or repeated workload, no column, or no bound.
fn validate_tolerances(
    workloads: &[WorkloadDef<'_>],
    tolerances: &[FloatTolerance<'_>],
) -> exn::Result<(), BenchError> {
    for (index, tolerance) in tolerances.iter().enumerate() {
        let name = tolerance.workload;
        if !workloads.iter().any(|w| w.name == name) {
            exn::bail!(BenchError::internal(format!(
                "Float tolerance names unknown workload {name}"
            )));
        }
        if tolerances[..index].iter().any(|t| t.workload == name) {
            exn::bail!(BenchError::internal(format!(
                "Workload {name} has more than one float tolerance"
            )));
        }
        if tolerance.columns.is_empty() || tolerance.comparison.is_exact() {
            exn::bail!(BenchError::internal(format!(
                "Float tolerance for {name} must name columns and a bound"
            )));
        }
        tolerance
            .comparison
            .validate()
            .map_err(|err| BenchError::internal(format!("Float tolerance for {name}: {err}")))?;
    }
    Ok(())
}

/// Marks the result columns a tolerance bounds, after checking that each holds floats.
fn bounded_columns(
    workload: &str,
    schema: &Schema,
    tolerance: Option<&FloatTolerance<'_>>,
) -> exn::Result<Vec<bool>, BenchError> {
    let mut bounded = vec![false; schema.fields.len()];
    for &column in tolerance.map_or(&[][..], |t| t.columns) {
        match schema.fields.get(column) {
            Some(field) if field.data_type.is_float() => bounded[column] = true,
            Some(field) => exn::bail!(BenchError::internal(format!(
                "Float tolerance for {workload} names column {column} ({}: {}), which is not \
                 floating-point",
                field.name, field.data_type
            ))),
            None => exn::bail!(BenchError::internal(format!(
                "Float tolerance for {workload} names column {column}, but the result has {} \
                 columns",
                schema.fields.len()
            ))),
        }
    }
    Ok(bounded)
}

const MAX_RESULT_FLOATS: usize = 65_536;
const MAX_REPORT_FLOATS: usize = 4_096;

/// A finite value of a bounded float column, kept outside the exact checksum.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(untagged)]
pub enum FloatCell {
    Float64 { f64: f64 },
    Float32 { f32: f32 },
}

impl FloatCell {
    fn scalar(self) -> ScalarValue {
        match self {
            Self::Float64 { f64 } => ScalarValue::Float64(f64),
            Self::Float32 { f32 } => ScalarValue::Float32(f32),
        }
    }
}

/// Pairs the bounded cells of two results in order. Both must have the same type and agree
/// under `comparison`.
fn float_cells_agree(a: &[FloatCell], b: &[FloatCell], comparison: Comparison) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(a, b)| {
            compare_values(&a.scalar(), &b.scalar(), comparison, FloatIdentity::Sql).is_ok()
        })
}

struct ResultSignature {
    rows_out: usize,
    /// Every cell, floats by their canonical bits.
    checksum: u64,
    /// Every cell except the finite values of bounded columns, which `float_cells` holds.
    exact_checksum: u64,
    /// `None` when no column is bounded, or when the cells cannot be paired exactly.
    float_cells: Option<Vec<FloatCell>>,
    report_floats: bool,
}

impl ResultSignature {
    /// Exact agreement, except that bounded cells may differ within `comparison`.
    fn agrees(&self, other: &Self, comparison: Option<Comparison>) -> bool {
        self.rows_out == other.rows_out
            && self.exact_checksum == other.exact_checksum
            && match (comparison, &self.float_cells, &other.float_cells) {
                (Some(comparison), Some(a), Some(b)) => float_cells_agree(a, b, comparison),
                _ => self.checksum == other.checksum,
            }
    }
}

#[derive(Default)]
struct EncodedResultRow {
    text: String,
    exact: Vec<u8>,
    floats: Vec<FloatCell>,
}

impl EncodedResultRow {
    /// Encodes one row. With `split`, the finite values of bounded columns move to `floats`
    /// and leave only a marker in `exact`.
    fn encode(&mut self, batch: &RowVector, row: usize, bounded: &[bool], split: bool) {
        self.exact.clear();
        self.floats.clear();
        for (column, values) in batch.columns.iter().enumerate() {
            let keep = split && bounded[column];
            match values.get_scalar(row) {
                ScalarValue::Float64(value) => {
                    let value = if value == 0.0 { 0.0 } else { value };
                    self.exact.push(1);
                    self.encode_float(FloatCell::Float64 { f64: value }, keep);
                }
                ScalarValue::Float32(value) => {
                    let value = if value == 0.0 { 0.0 } else { value };
                    self.exact.push(2);
                    self.encode_float(FloatCell::Float32 { f32: value }, keep);
                }
                ScalarValue::Null(_) => {
                    self.exact.push(3);
                }
                value => {
                    let exact = match &value {
                        ScalarValue::Variant(value) => value.as_bytes(),
                        ScalarValue::Binary(value) => value.as_slice(),
                        _ => {
                            self.text.clear();
                            write!(&mut self.text, "{value}").expect("write to String");
                            self.text.as_bytes()
                        }
                    };
                    self.exact.push(4);
                    self.exact
                        .extend_from_slice(&(exact.len() as u64).to_le_bytes());
                    self.exact.extend_from_slice(exact);
                }
            }
        }
    }

    /// Every NaN shares one marker and zeros arrive with a positive sign (SQL equality).
    fn encode_float(&mut self, cell: FloatCell, keep: bool) {
        let (nan, infinite, negative, bits) = match cell {
            FloatCell::Float64 { f64 } => (
                f64.is_nan(),
                f64.is_infinite(),
                f64.is_sign_negative(),
                f64.to_bits(),
            ),
            FloatCell::Float32 { f32 } => (
                f32.is_nan(),
                f32.is_infinite(),
                f32.is_sign_negative(),
                u64::from(f32.to_bits()),
            ),
        };
        if nan {
            self.exact.push(1);
        } else if infinite {
            self.exact.push(if negative { 2 } else { 3 });
        } else {
            self.exact.push(0);
            if keep {
                self.floats.push(cell);
            } else {
                self.exact.extend_from_slice(&bits.to_le_bytes());
            }
        }
    }

    fn hash_into(&self, hash: &mut Xxh3_64) {
        hash.update(&(self.exact.len() as u64).to_le_bytes());
        hash.update(&self.exact);
    }
}

fn hash_result_schema(schema: &Schema) -> Xxh3_64 {
    let mut checksum = Xxh3_64::new();
    for field in &schema.fields {
        let data_type = field.data_type.to_string();
        checksum.update(&(data_type.len() as u64).to_le_bytes());
        checksum.update(data_type.as_bytes());
    }
    checksum
}

struct OrderedResultSignature {
    rows_out: usize,
    bounded: Vec<bool>,
    bounded_columns: usize,
    full: Xxh3_64,
    split: Xxh3_64,
    float_cells: Option<Vec<FloatCell>>,
    scratch: EncodedResultRow,
}

impl OrderedResultSignature {
    fn new(schema: &Schema, bounded: &[bool]) -> Self {
        let hash = hash_result_schema(schema);
        let bounded_columns = bounded.iter().filter(|&&b| b).count();
        Self {
            rows_out: 0,
            bounded: bounded.to_vec(),
            bounded_columns,
            full: hash.clone(),
            split: hash,
            float_cells: (bounded_columns != 0).then(Vec::new),
            scratch: EncodedResultRow::default(),
        }
    }

    fn push(&mut self, batch: &RowVector) {
        self.rows_out += batch.active_rows();
        if self.rows_out.saturating_mul(self.bounded_columns) > MAX_RESULT_FLOATS {
            self.float_cells = None;
        }
        for row in 0..batch.num_rows {
            if batch
                .selection
                .as_ref()
                .is_some_and(|mask| !mask.is_selected(row))
            {
                continue;
            }
            self.scratch.encode(batch, row, &self.bounded, false);
            self.scratch.hash_into(&mut self.full);
            if let Some(cells) = &mut self.float_cells {
                self.scratch.encode(batch, row, &self.bounded, true);
                self.scratch.hash_into(&mut self.split);
                cells.extend_from_slice(&self.scratch.floats);
            }
        }
    }

    fn finish(self) -> ResultSignature {
        let checksum = self.full.digest();
        ResultSignature {
            rows_out: self.rows_out,
            checksum,
            exact_checksum: if self.float_cells.is_some() {
                self.split.digest()
            } else {
                checksum
            },
            report_floats: self.rows_out.saturating_mul(self.bounded_columns) <= MAX_REPORT_FLOATS,
            float_cells: self.float_cells,
        }
    }
}

fn consume_benchmark_result(
    mut stream: QueryStream,
    plan: &LogicalPlan,
    started: Instant,
    workload: &WorkloadDef<'_>,
    tolerance: Option<&FloatTolerance<'_>>,
) -> exn::Result<(ResultSignature, ExecutionProfile, f64), BenchError> {
    let schema = stream.schema().clone();
    let bounded = bounded_columns(workload.name, &schema, tolerance)?;
    if !workload.spill_workload || !plan_is_ordered(plan) {
        let (batches, profile) = stream
            .collect_with_profile()
            .map_err(BenchError::from_dataframe)?;
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        return Ok((
            compute_result_signature(plan, &schema, &batches, &bounded),
            profile,
            elapsed_ms,
        ));
    }

    // The spill budget cannot retain all batches. Pause timing while signing each one.
    let mut elapsed = started.elapsed();
    let mut signature = OrderedResultSignature::new(&schema, &bounded);
    let mut resumed = Instant::now();
    for batch in stream.by_ref() {
        let batch = batch.map_err(BenchError::from_dataframe)?;
        elapsed += resumed.elapsed();
        signature.push(&batch);
        drop(batch);
        resumed = Instant::now();
    }
    let elapsed_ms = (elapsed + resumed.elapsed()).as_secs_f64() * 1000.0;
    let profile = stream.profile().cloned().ok_or_else(|| {
        BenchError::internal("Ordered result stream finished without an execution profile")
    })?;
    Ok((signature.finish(), profile, elapsed_ms))
}

/// Signs a result. Ordered results hash rows in order. Unordered results hash rows sorted by
/// their exact encoding, so the order is a total order over exact values. Bounded cells are
/// paired by the rows' remaining exact cells; when two rows differ only in bounded columns the
/// pairing would depend on an approximate order, so the signature keeps no cells and the
/// result must match exactly.
fn compute_result_signature(
    plan: &LogicalPlan,
    schema: &Schema,
    batches: &[RowVector],
    bounded: &[bool],
) -> ResultSignature {
    if plan_is_ordered(plan) {
        let mut signature = OrderedResultSignature::new(schema, bounded);
        for batch in batches {
            signature.push(batch);
        }
        return signature.finish();
    }
    let rows: Vec<(&RowVector, usize)> = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows)
                .filter(move |&row| batch.selection.as_ref().is_none_or(|s| s.is_selected(row)))
                .map(move |row| (batch, row))
        })
        .collect();
    let rows_out = rows.len();
    let encode_sorted = |split: bool| {
        let mut encoded: Vec<EncodedResultRow> = rows
            .iter()
            .map(|&(batch, row)| {
                let mut result = EncodedResultRow::default();
                result.encode(batch, row, bounded, split);
                result
            })
            .collect();
        encoded.sort_unstable_by(|a, b| a.exact.cmp(&b.exact));
        encoded
    };
    let digest = |encoded: &[EncodedResultRow]| {
        let mut hash = hash_result_schema(schema);
        for row in encoded {
            row.hash_into(&mut hash);
        }
        hash.digest()
    };
    let checksum = digest(&encode_sorted(false));
    let float_count = rows_out.saturating_mul(bounded.iter().filter(|&&b| b).count());
    if float_count == 0 || float_count > MAX_RESULT_FLOATS {
        return ResultSignature {
            rows_out,
            checksum,
            exact_checksum: checksum,
            float_cells: None,
            report_floats: false,
        };
    }
    let split = encode_sorted(true);
    let paired = split.windows(2).all(|pair| pair[0].exact != pair[1].exact);
    ResultSignature {
        rows_out,
        checksum,
        exact_checksum: digest(&split),
        float_cells: paired.then(|| {
            split
                .iter()
                .flat_map(|row| row.floats.iter().copied())
                .collect()
        }),
        report_floats: paired && float_count <= MAX_REPORT_FLOATS,
    }
}

fn build_context(
    dataset: &BenchDataset,
    threads: usize,
    spill_dir: Option<&Path>,
    memory_limit_bytes: Option<usize>,
    disabled_fast_paths: FastPathSet,
) -> exn::Result<SessionContext, BenchError> {
    let mut cfg = ExecutionConfig::default()
        .with_disabled_fast_paths(disabled_fast_paths)
        .with_num_drivers(threads.max(1))
        .with_morsel_size(32_768)
        .with_batch_size(4_096);
    if let Some(lim) = memory_limit_bytes {
        cfg = cfg.with_memory_limit_bytes(Some(lim));
    }
    let mut ctx = SessionContext::with_config(cfg);
    if let Some(sd) = spill_dir {
        ctx = ctx.with_spill_dir(sd);
    }
    ctx.register_parquet("fact_events", vec![dataset.fact_parquet.clone()])
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("dim_users", vec![dataset.users_parquet.clone()])
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("dim_skus", vec![dataset.skus_parquet.clone()])
        .map_err(BenchError::from_dataframe)?;
    ctx.register_parquet("blocked_users", vec![dataset.blocked_parquet.clone()])
        .map_err(BenchError::from_dataframe)?;
    Ok(ctx)
}

fn percentile_sorted(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    if sorted.len() == 1 {
        return sorted[0];
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn median_sorted(sorted: &[f64]) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let mid = sorted.len() / 2;
    if sorted.len() % 2 == 1 {
        sorted[mid]
    } else {
        (sorted[mid - 1] + sorted[mid]) * 0.5
    }
}

fn detect_git_sha() -> String {
    Command::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".to_owned())
}

/// Runs the configured benchmark workloads and returns a structured [`BenchReport`].
pub fn run_benchmark(cfg: &BenchConfig) -> exn::Result<(BenchReport, bool), BenchError> {
    let spill_guard = TempDirGuard {
        path: Some(std::env::temp_dir().join(format!(
            "goose_bench_spill_{}_{}",
            std::process::id(),
            goose_io::new_run_id()
        ))),
    };
    let spill_dir = spill_guard.path.as_ref().expect("spill dir initialized");

    let external = cfg
        .query_suite
        .as_deref()
        .map(QuerySuite::load)
        .transpose()?;
    let mut external_workloads = Vec::new();
    let mut external_tolerances = Vec::new();
    let temp_guard;
    let (normal_ctx, spill_ctx, rows, total_bytes, cache_reused, workloads, tolerances) =
        if let Some((suite, root)) = &external {
            external_workloads.extend(suite.queries.iter().map(|(name, sql)| WorkloadDef {
                name,
                sql,
                spill_workload: false,
            }));
            external_tolerances.extend(suite.tolerances());
            let ctx = suite.context(root, spill_dir, cfg.threads, cfg.disabled_fast_paths)?;
            (
                ctx,
                None,
                suite.input_rows,
                suite.input_bytes,
                true,
                external_workloads.as_slice(),
                external_tolerances.as_slice(),
            )
        } else {
            temp_guard = if cfg.data_dir.is_none() {
                let p = std::env::temp_dir().join(format!(
                    "goose_bench_run_{}_{}",
                    std::process::id(),
                    goose_io::new_run_id()
                ));
                TempDirGuard { path: Some(p) }
            } else {
                TempDirGuard { path: None }
            };
            let data_root = cfg
                .data_dir
                .clone()
                .unwrap_or_else(|| temp_guard.path.clone().expect("temp dir initialized"));
            match cfg.suite {
                BenchSuiteKind::Core => {
                    let dataset = generate_or_load_dataset(
                        &data_root,
                        cfg.seed,
                        cfg.rows,
                        cfg.row_group_size,
                    )?;

                    let normal_ctx =
                        build_context(&dataset, cfg.threads, None, None, cfg.disabled_fast_paths)?;
                    // Scale spill memory cap so q08_external_lz4_spill reliably triggers
                    // DiskSpillRuntime across quick (100k), default (500k), and small test (4k)
                    // row counts!
                    let spill_mem_limit = if cfg.rows <= 10_000 {
                        48 * 1024
                    } else if cfg.rows <= 150_000 {
                        1024 * 1024
                    } else {
                        4 * 1024 * 1024
                    };
                    let spill_ctx = build_context(
                        &dataset,
                        cfg.threads.min(4),
                        Some(spill_dir),
                        Some(spill_mem_limit),
                        cfg.disabled_fast_paths,
                    )?;

                    (
                        normal_ctx,
                        Some(spill_ctx),
                        cfg.rows,
                        dataset.total_bytes,
                        dataset.cache_reused,
                        benchmark_workloads(),
                        CORE_FLOAT_TOLERANCES,
                    )
                }
                BenchSuiteKind::Blindspot => {
                    let dataset = blindspot::generate_or_load_blindspot_dataset(
                        &data_root,
                        cfg.seed,
                        cfg.rows,
                        cfg.row_group_size,
                    )?;
                    let normal_ctx = blindspot::build_blindspot_context(
                        &dataset,
                        cfg.threads,
                        Some(spill_dir),
                        cfg.disabled_fast_paths,
                    )?;
                    (
                        normal_ctx,
                        None,
                        cfg.rows,
                        dataset.total_bytes,
                        dataset.cache_reused,
                        blindspot::blindspot_workloads(),
                        BLINDSPOT_FLOAT_TOLERANCES,
                    )
                }
            }
        };
    validate_tolerances(workloads, tolerances)?;
    let mut results = Vec::new();
    let iterations = cfg.iterations.max(1);

    for wl in workloads {
        if let Some(ref f) = cfg.filter
            && !matches_filter(wl.name, f)
        {
            continue;
        }
        let ctx = if wl.spill_workload {
            spill_ctx
                .as_ref()
                .expect("built-in spill workload has a dedicated context")
        } else {
            &normal_ctx
        };

        let plan = ctx
            .query_logical_plan(wl.sql)
            .map_err(BenchError::from_dataframe)?;
        let session = Database::from_context(ctx.fork())
            .session(goose_dataframe::SessionOptions::new().with_read_only(external.is_some()))
            .map_err(BenchError::from_dataframe)?;
        let tolerance = tolerance_for(tolerances, wl.name);
        let comparison = tolerance.map(|t| t.comparison);
        let mut expected: Option<ResultSignature> = None;
        let selections = ctx.config().fast_paths.selections();
        let mut fast_paths = None;
        for _ in 0..cfg.warmup {
            let started = Instant::now();
            let stream = session
                .query(wl.sql, &[])
                .map_err(BenchError::from_dataframe)?;
            let (sig, _, _) = consume_benchmark_result(stream, &plan, started, wl, tolerance)?;
            fast_paths
                .get_or_insert_with(|| ctx.config().fast_paths.selections().since(&selections));
            if let Some(prev) = &expected {
                if !prev.agrees(&sig, comparison) {
                    exn::bail!(BenchError::internal(format!(
                        "Non-deterministic warmup result on {} ({} rows vs {}, checksums {:#018x} vs {:#018x})",
                        wl.name, prev.rows_out, sig.rows_out, prev.checksum, sig.checksum
                    )));
                }
            } else {
                expected = Some(sig);
            }
        }

        let mut samples_ms = Vec::with_capacity(iterations);
        let mut last_spilled = 0u64;
        let mut last_pruned = 0u64;
        for _ in 0..iterations {
            let t0 = Instant::now();
            let stream = session
                .query(wl.sql, &[])
                .map_err(BenchError::from_dataframe)?;
            let (sig, profile, elapsed_ms) =
                consume_benchmark_result(stream, &plan, t0, wl, tolerance)?;
            fast_paths
                .get_or_insert_with(|| ctx.config().fast_paths.selections().since(&selections));
            if let Some(prev) = &expected {
                if !prev.agrees(&sig, comparison) {
                    exn::bail!(BenchError::internal(format!(
                        "Checksum drift across iterations on {} ({} rows vs {}, checksums {:#018x} vs {:#018x})",
                        wl.name, prev.rows_out, sig.rows_out, prev.checksum, sig.checksum
                    )));
                }
            } else {
                expected = Some(sig);
            }
            last_spilled = profile.aggregate_spilled_bytes();
            last_pruned = profile.aggregate_pruned_row_groups();
            samples_ms.push(elapsed_ms);
        }

        if wl.spill_workload && last_spilled == 0 {
            exn::bail!(BenchError::internal(format!(
                "Workload {} expected spilled_bytes > 0 under its spill limit",
                wl.name
            )));
        }

        let signature = expected.expect("benchmark runs at least one measured iteration");
        let mut sorted = samples_ms.clone();
        sorted.sort_by(|a, b| a.total_cmp(b));
        let min_ms = sorted[0];
        let median_ms = median_sorted(&sorted);
        let p95_ms = percentile_sorted(&sorted, 0.95);
        let mut abs_devs: Vec<f64> = sorted.iter().map(|x| (x - median_ms).abs()).collect();
        abs_devs.sort_by(|a, b| a.total_cmp(b));
        let mad_ms = median_sorted(&abs_devs);
        let secs = (median_ms / 1000.0).max(1e-9);
        let rows_per_sec = (rows as f64) / secs;
        let mib_per_sec = (total_bytes as f64 / (1024.0 * 1024.0)) / secs;

        results.push(WorkloadResult {
            name: wl.name.to_owned(),
            drivers: ctx.config().num_drivers,
            rows_out: signature.rows_out,
            checksum: format!("{:#018x}", signature.checksum),
            exact_checksum: format!("{:#018x}", signature.exact_checksum),
            float_values: signature.float_cells.filter(|_| signature.report_floats),
            min_ms,
            median_ms,
            p95_ms,
            mad_ms,
            rows_per_sec,
            mib_per_sec,
            spilled_bytes: last_spilled,
            pruned_row_groups: last_pruned,
            samples_ms,
            fast_paths: fast_paths
                .unwrap_or_default()
                .iter()
                .map(|path| path.id().to_owned())
                .collect(),
        });
    }

    if results.is_empty() {
        exn::bail!(BenchError::internal(
            "No queries matched the requested filter"
        ));
    }
    let (seed, row_group_size) = if external.is_some() {
        (0, 0)
    } else {
        (cfg.seed, cfg.row_group_size)
    };
    let suite_kind = if external.is_some() || cfg.suite == BenchSuiteKind::Core {
        None
    } else {
        Some(cfg.suite.as_str().to_owned())
    };
    let report = BenchReport {
        checksum_algorithm: ChecksumAlgorithm::Xxh3_64,
        version: MANIFEST_VERSION,
        suite_kind,
        query_suite: external.map(|(suite, _)| suite),
        git_sha: detect_git_sha(),
        os: std::env::consts::OS.to_owned(),
        arch: std::env::consts::ARCH.to_owned(),
        threads: cfg.threads,
        rows,
        seed,
        row_group_size,
        warmup: cfg.warmup,
        iterations,
        dataset_bytes: total_bytes,
        disabled_fast_paths: cfg.disabled_fast_paths.to_string(),
        workloads: results,
    };

    Ok((report, cache_reused))
}

pub fn save_baseline(path: &Path, report: &BenchReport) -> exn::Result<(), BenchError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|e| {
            BenchError::internal(format!("Failed to create {}: {e}", parent.display()))
        })?;
    }
    let body = serde_json::to_string_pretty(report)
        .map_err(|e| BenchError::internal(format!("Failed to serialize baseline JSON: {e}")))?;
    std::fs::write(path, body)
        .map_err(|e| BenchError::internal(format!("Failed to write {}: {e}", path.display())))?;
    Ok(())
}

pub fn load_baseline(path: &Path) -> exn::Result<BenchReport, BenchError> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| BenchError::internal(format!("Failed to read {}: {e}", path.display())))?;
    let report: BenchReport = serde_json::from_str(&raw).map_err(|e| {
        BenchError::internal(format!("Invalid baseline JSON in {}: {e}. Regenerate the baseline with this version of goose-bench.", path.display()))
    })?;
    if report.version != MANIFEST_VERSION {
        exn::bail!(BenchError::internal(format!(
            "Unsupported benchmark report version {}",
            report.version
        )));
    }
    Ok(report)
}

pub fn compare_reports(
    baseline: &BenchReport,
    current: &BenchReport,
    max_regression_pct: f64,
) -> ComparisonSummary {
    compare_reports_with_options(baseline, current, max_regression_pct, false)
}

/// Exact agreement, except that the cells of a workload's bounded columns may differ within
/// its declared comparison.
fn reports_agree(
    base: &WorkloadResult,
    current: &WorkloadResult,
    comparison: Option<Comparison>,
) -> bool {
    base.rows_out == current.rows_out
        && base.exact_checksum == current.exact_checksum
        && match (comparison, &base.float_values, &current.float_values) {
            (Some(comparison), Some(a), Some(b)) => float_cells_agree(a, b, comparison),
            _ => base.checksum == current.checksum,
        }
}

pub fn compare_reports_with_options(
    baseline: &BenchReport,
    current: &BenchReport,
    max_regression_pct: f64,
    allow_cross_config: bool,
) -> ComparisonSummary {
    let mut config_mismatches = Vec::new();
    for (name, old, new) in [
        ("threads", baseline.threads as u64, current.threads as u64),
        ("rows", baseline.rows as u64, current.rows as u64),
        (
            "row_group_size",
            baseline.row_group_size as u64,
            current.row_group_size as u64,
        ),
        ("seed", baseline.seed, current.seed),
    ] {
        if old != new {
            config_mismatches.push(format!("{name} differs (baseline {old}, current {new})"));
        }
    }
    if baseline.disabled_fast_paths != current.disabled_fast_paths {
        config_mismatches.push(format!(
            "disabled fast paths differ (baseline '{}', current '{}')",
            baseline.disabled_fast_paths, current.disabled_fast_paths
        ));
    }
    let same_suite =
        baseline.query_suite == current.query_suite && baseline.suite_kind == current.suite_kind;
    if !same_suite {
        config_mismatches
            .push("input dataset, query definitions or memory budget differ".to_owned());
    }
    let checksum_enforced =
        same_suite && baseline.seed == current.seed && baseline.rows == current.rows;
    let mut rows = Vec::with_capacity(current.workloads.len());
    let mut workload_errors = Vec::new();
    for (label, report) in [("baseline", baseline), ("current", current)] {
        let mut names = BTreeSet::new();
        if report.workloads.is_empty() {
            workload_errors.push(format!("{label} has no workloads"));
        }
        for w in &report.workloads {
            if !names.insert(&w.name) {
                workload_errors.push(format!("{label} repeats workload {}", w.name));
            }
        }
    }
    for base in &baseline.workloads {
        if !current.workloads.iter().any(|w| w.name == base.name) {
            workload_errors.push(format!("Missing workload in current run: {}", base.name));
        }
    }
    let mut passed =
        workload_errors.is_empty() && (allow_cross_config || config_mismatches.is_empty());

    for curr in &current.workloads {
        let base_opt = baseline.workloads.iter().find(|b| b.name == curr.name);
        match base_opt {
            None => {
                passed &= allow_cross_config;
                rows.push(ComparisonRow {
                    workload: curr.name.clone(),
                    base_median_ms: None,
                    curr_median_ms: curr.median_ms,
                    delta_pct: None,
                    verdict: ComparisonVerdict::MissingInBaseline,
                    noise_pct: None,
                });
            }
            Some(base) => {
                let delta_pct = if base.median_ms > 0.0 {
                    ((curr.median_ms - base.median_ms) / base.median_ms) * 100.0
                } else {
                    0.0
                };
                let verdict = if checksum_enforced && !current.results_agree(base, curr) {
                    passed = false;
                    ComparisonVerdict::ChecksumMismatch
                } else if delta_pct > max_regression_pct {
                    if curr.median_ms - base.median_ms > 3.0 * (base.mad_ms + curr.mad_ms) {
                        passed = false;
                        ComparisonVerdict::Regression
                    } else {
                        ComparisonVerdict::WithinNoise
                    }
                } else if delta_pct < -5.0 {
                    ComparisonVerdict::Faster
                } else {
                    ComparisonVerdict::Ok
                };
                rows.push(ComparisonRow {
                    workload: curr.name.clone(),
                    base_median_ms: Some(base.median_ms),
                    curr_median_ms: curr.median_ms,
                    delta_pct: Some(delta_pct),
                    noise_pct: (verdict == ComparisonVerdict::WithinNoise).then_some((
                        100.0 * base.mad_ms / base.median_ms,
                        100.0 * curr.mad_ms / curr.median_ms,
                    )),
                    verdict,
                });
            }
        }
    }

    ComparisonSummary {
        config_mismatches,
        workload_errors,
        rows,
        passed,
        max_regression_pct,
        checksum_enforced,
    }
}

pub fn print_report_table(report: &BenchReport, cache_reused: bool) {
    let source = report.query_suite.as_ref().map_or_else(
        || {
            format!(
                "seed={:#x}, cache={}",
                report.seed,
                if cache_reused { "reused" } else { "generated" }
            )
        },
        |suite| format!("input={}", suite.dataset),
    );
    println!(
        "=== Goose Reproducible Benchmark (git={}, {}/{}, requested_threads={}, rows={}, {}, dataset={:.2} MiB) ===",
        report.git_sha,
        report.os,
        report.arch,
        report.threads,
        report.rows,
        source,
        report.dataset_bytes as f64 / (1024.0 * 1024.0)
    );
    if report.query_suite.is_some() {
        println!("Rows/s and MiB/s use the declared input rows and bytes.");
    }
    println!(
        "{:<28} | {:>7} | {:>8} | {:>8} | {:>8} | {:>7} | {:>10} | {:>8} | {:>18}",
        "Workload",
        "Drivers",
        "Min(ms)",
        "Med(ms)",
        "P95(ms)",
        "MAD",
        "Rows/s",
        "MiB/s",
        "Checksum"
    );
    println!(
        "{:-<28}-+-{:-<7}-+-{:-<8}-+-{:-<8}-+-{:-<8}-+-{:-<7}-+-{:-<10}-+-{:-<8}-+-{:-<18}",
        "", "", "", "", "", "", "", "", ""
    );
    for w in &report.workloads {
        println!(
            "{:<28} | {:>7} | {:>8.2} | {:>8.2} | {:>8.2} | {:>7.2} | {:>8.2} M | {:>8.1} | {:>18}",
            w.name,
            w.drivers,
            w.min_ms,
            w.median_ms,
            w.p95_ms,
            w.mad_ms,
            w.rows_per_sec / 1_000_000.0,
            w.mib_per_sec,
            w.checksum
        );
    }
}

pub fn print_comparison_table(summary: &ComparisonSummary) {
    for mismatch in summary
        .config_mismatches
        .iter()
        .chain(&summary.workload_errors)
    {
        println!("{mismatch}");
    }
    println!(
        "\n=== Baseline Comparison (max_regression_pct={:.1}%, checksum_check={}) ===",
        summary.max_regression_pct, summary.checksum_enforced
    );
    println!(
        "{:<28} | {:>14} | {:>14} | {:>10} | {:<18}",
        "Workload", "Base Med(ms)", "Curr Med(ms)", "Delta(%)", "Verdict"
    );
    println!(
        "{:-<28}-+-{:-<14}-+-{:-<14}-+-{:-<10}-+-{:-<18}",
        "", "", "", "", ""
    );
    for row in &summary.rows {
        let base_s = row
            .base_median_ms
            .map(|v| format!("{v:.2}"))
            .unwrap_or_else(|| "-".to_owned());
        let delta_s = row
            .delta_pct
            .map(|v| format!("{v:+.2}%"))
            .unwrap_or_else(|| "-".to_owned());
        println!(
            "{:<28} | {:>14} | {:>14.2} | {:>10} | {:<18}",
            row.workload,
            base_s,
            row.curr_median_ms,
            delta_s,
            row.verdict.as_str()
        );
    }
    let noisy: Vec<_> = summary
        .rows
        .iter()
        .filter_map(|r| r.noise_pct.map(|pct| (&r.workload, pct)))
        .collect();
    if !noisy.is_empty() {
        println!(
            "{} workloads within the timing noise band (baseline/current MAD as % of median):",
            noisy.len()
        );
        for (name, (base, current)) in noisy {
            let warning = if base.max(current) > 5.0 {
                " (high noise; timing gate inconclusive)"
            } else {
                ""
            };
            println!("  {name}: {base:.2}% / {current:.2}%{warning}");
        }
    }
}
