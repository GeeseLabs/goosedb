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
mod compare;
mod dataset;
pub mod fast_kernels;
pub mod fast_paths;
mod input;
mod signature;
/// Internal tolerance and signature helpers exposed for benchmark unit tests.
#[cfg(feature = "test-utils")]
pub mod test_utils;
mod workloads;

use std::path::PathBuf;
use std::process::Command;

pub use compare::ComparisonRow;
pub use compare::ComparisonSummary;
pub use compare::ComparisonVerdict;
pub use compare::compare_reports;
pub use compare::compare_reports_with_options;
pub use compare::load_baseline;
pub use compare::print_comparison_table;
pub use compare::print_report_table;
pub use compare::save_baseline;
pub use dataset::BenchDataset;
pub use dataset::DatasetManifest;
use dataset::build_context;
pub use dataset::generate_or_load_dataset;
use fastant::Instant;
use goose_dataframe::Database;
use goose_exec::FastPathSet;
use goose_test_utils::fixtures::TestDir;
pub use input::QuerySuite;
use serde::Deserialize;
use serde::Serialize;
pub use signature::ChecksumAlgorithm;
pub use signature::FloatCell;
use signature::ResultSignature;
use signature::consume_benchmark_result;
use signature::reports_agree;
pub use workloads::BLINDSPOT_FLOAT_TOLERANCES;
pub use workloads::CORE_FLOAT_TOLERANCES;
pub use workloads::FloatTolerance;
pub use workloads::WorkloadDef;
pub use workloads::benchmark_workloads;
use workloads::report_tolerances;
use workloads::tolerance_for;
use workloads::validate_tolerances;

use crate::BenchError;
use crate::stats::median_sorted_f64;
use crate::stats::percentile_sorted;

pub const DEFAULT_BENCH_SEED: u64 = u64::from_be_bytes(*b"GOOSE001");
pub const DEFAULT_BENCH_ROWS: usize = 500_000;
pub const QUICK_BENCH_ROWS: usize = 100_000;
pub const DEFAULT_ROW_GROUP_SIZE: usize = 32_768;
pub const DEFAULT_WARMUP: usize = 1;
pub const DEFAULT_ITERATIONS: usize = 5;
pub const DEFAULT_MAX_REGRESSION_PCT: f64 = 10.0;
pub(crate) const MANIFEST_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum BenchSuiteKind {
    #[default]
    Core,
    Blindspot,
    FastPaths,
}

impl BenchSuiteKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Core => "core",
            Self::Blindspot => "blindspot",
            Self::FastPaths => "fast-paths",
        }
    }

    pub fn parse(s: &str) -> exn::Result<Self, BenchError> {
        match s {
            "core" => Ok(Self::Core),
            "blindspot" => Ok(Self::Blindspot),
            "fast-paths" | "fast_paths" => Ok(Self::FastPaths),
            other => Err(BenchError::internal(format!(
                "Unknown --suite '{other}' (expected 'core', 'blindspot', or 'fast-paths')"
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

impl BenchConfig {
    /// Resolves default driver concurrency from `host`.
    pub fn for_host(host: &goose_ir::GlobalContext) -> Self {
        Self {
            threads: host.available_parallelism(),
            ..Self::default()
        }
    }
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self {
            suite: BenchSuiteKind::Core,
            seed: DEFAULT_BENCH_SEED,
            rows: DEFAULT_BENCH_ROWS,
            row_group_size: DEFAULT_ROW_GROUP_SIZE,
            threads: 1,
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
    #[serde(default)]
    pub ns_per_row: f64,
    pub mib_per_sec: f64,
    #[serde(default)]
    pub peak_memory_bytes: u64,
    pub spilled_bytes: u64,
    pub pruned_row_groups: u64,
    pub samples_ms: Vec<f64>,
    /// Fast paths whose selection condition held during the first run of this workload.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fast_paths: Vec<String>,
    /// Target fast paths required for this workload under the fast-paths regression suite.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_fast_paths: Vec<String>,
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

    pub(crate) fn results_agree(&self, base: &WorkloadResult, current: &WorkloadResult) -> bool {
        let comparison =
            tolerance_for(&report_tolerances(self), &current.name).map(|t| t.comparison);
        reports_agree(base, current, comparison)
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
    let spill_guard = TestDir::new("bench-spill");
    let spill_dir = spill_guard.path();

    let external = cfg
        .query_suite
        .as_deref()
        .map(QuerySuite::load)
        .transpose()?;
    let mut external_workloads = Vec::new();
    let mut external_tolerances = Vec::new();
    let _temp_guard;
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
            _temp_guard = cfg.data_dir.is_none().then(|| TestDir::new("bench-run"));
            let data_root = cfg.data_dir.clone().unwrap_or_else(|| {
                _temp_guard
                    .as_ref()
                    .expect("temp dir initialized")
                    .path()
                    .to_path_buf()
            });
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
                BenchSuiteKind::FastPaths => {
                    let dataset = fast_kernels::generate_or_load_fast_kernels_dataset(
                        &data_root,
                        cfg.seed,
                        cfg.rows,
                        cfg.row_group_size,
                    )?;
                    let normal_ctx = fast_kernels::build_fast_kernels_context(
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
                        fast_kernels::fast_kernels_workloads(),
                        &[][..],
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
        let mut peak_memory_bytes = 0u64;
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
            peak_memory_bytes = peak_memory_bytes.max(profile.peak_memory_bytes);
            samples_ms.push(elapsed_ms);
        }

        if wl.spill_workload && last_spilled == 0 {
            exn::bail!(BenchError::internal(format!(
                "Workload {} expected spilled_bytes > 0 under its spill limit",
                wl.name
            )));
        }

        let observed_fast_paths = fast_paths.unwrap_or_default();
        let required_paths: &[goose_exec::FastPath] = if external.is_none()
            && cfg.suite == BenchSuiteKind::FastPaths
            && cfg.disabled_fast_paths.is_empty()
        {
            fast_kernels::required_fast_paths(wl.name, rows, ctx.config().num_drivers)
        } else {
            &[]
        };
        for &required in required_paths {
            if !observed_fast_paths.contains(required) {
                exn::bail!(BenchError::internal(format!(
                    "Workload {} did not select required fast path '{}' (observed: {})",
                    wl.name,
                    required.id(),
                    observed_fast_paths
                )));
            }
        }

        let signature = expected.expect("benchmark runs at least one measured iteration");
        let mut sorted = samples_ms.clone();
        sorted.sort_by(f64::total_cmp);
        let min_ms = sorted[0];
        let median_ms = median_sorted_f64(&sorted);
        let p95_ms = percentile_sorted(&sorted, 0.95);
        let mut abs_devs: Vec<f64> = sorted.iter().map(|x| (x - median_ms).abs()).collect();
        abs_devs.sort_by(f64::total_cmp);
        let mad_ms = median_sorted_f64(&abs_devs);
        let secs = (median_ms / 1000.0).max(1e-9);
        let rows_per_sec = (rows as f64) / secs;
        let ns_per_row = (median_ms * 1_000_000.0) / (rows.max(1) as f64);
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
            ns_per_row,
            mib_per_sec,
            peak_memory_bytes,
            spilled_bytes: last_spilled,
            pruned_row_groups: last_pruned,
            samples_ms,
            fast_paths: observed_fast_paths
                .iter()
                .map(|path| path.id().to_owned())
                .collect(),
            required_fast_paths: required_paths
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
