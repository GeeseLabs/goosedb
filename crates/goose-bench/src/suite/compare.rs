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

use std::collections::BTreeSet;
use std::path::Path;

use crate::BenchError;
use crate::suite::BenchReport;
use crate::suite::BenchSuiteKind;
use crate::suite::MANIFEST_VERSION;
use crate::write_json_pretty;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ComparisonVerdict {
    Ok,
    Faster,
    WithinNoise,
    Regression,
    ChecksumMismatch,
    FastPathMissing,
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
            Self::FastPathMissing => "FAST_PATH_MISSING",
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
    /// Informational diff of non-required (incidental) fast-path hits between baseline and
    /// current.
    pub incidental_fast_path_diff: Option<String>,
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
                    || r.verdict == ComparisonVerdict::FastPathMissing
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

pub fn save_baseline(path: &Path, report: &BenchReport) -> exn::Result<(), BenchError> {
    write_json_pretty(path, report)
}

pub fn load_baseline(path: &Path) -> exn::Result<BenchReport, BenchError> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| BenchError::internal(format!("Failed to read {}: {e}", path.display())))?;
    let report: BenchReport = serde_json::from_str(&raw).map_err(|e| {
        BenchError::internal(format!(
            "Invalid baseline JSON in {}: {e}. Regenerate the baseline with this version of goose-bench.",
            path.display()
        ))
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
                    incidental_fast_path_diff: None,
                });
            }
            Some(base) => {
                let delta_pct = if base.median_ms > 0.0 {
                    ((curr.median_ms - base.median_ms) / base.median_ms) * 100.0
                } else {
                    0.0
                };
                let fast_paths_enforced = checksum_enforced
                    && baseline.threads == current.threads
                    && baseline.disabled_fast_paths == current.disabled_fast_paths
                    && current.suite_kind.as_deref() == Some(BenchSuiteKind::FastPaths.as_str());
                let required_targets: BTreeSet<&str> = base
                    .required_fast_paths
                    .iter()
                    .chain(&curr.required_fast_paths)
                    .map(String::as_str)
                    .collect();
                let missing_fast_path = fast_paths_enforced
                    && required_targets
                        .iter()
                        .any(|path| !curr.fast_paths.iter().any(|obs| obs == path));
                let incidental_fast_path_diff =
                    incidental_fast_path_delta(base, curr, &required_targets);
                let verdict = if checksum_enforced && !current.results_agree(base, curr) {
                    passed = false;
                    ComparisonVerdict::ChecksumMismatch
                } else if missing_fast_path {
                    passed = false;
                    ComparisonVerdict::FastPathMissing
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
                    incidental_fast_path_diff,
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
        "{:<30} | {:>7} | {:>8} | {:>8} | {:>8} | {:>7} | {:>8} | {:>8} | {:>8} | {:>18}",
        "Workload",
        "Drivers",
        "Min(ms)",
        "Med(ms)",
        "P95(ms)",
        "MAD",
        "ns/row",
        "PeakMiB",
        "MiB/s",
        "Checksum"
    );
    println!(
        "{:-<30}-+-{:-<7}-+-{:-<8}-+-{:-<8}-+-{:-<8}-+-{:-<7}-+-{:-<8}-+-{:-<8}-+-{:-<8}-+-{:-<18}",
        "", "", "", "", "", "", "", "", "", ""
    );
    for w in &report.workloads {
        let ns_per_row = if w.ns_per_row > 0.0 {
            w.ns_per_row
        } else {
            (w.median_ms * 1_000_000.0) / (report.rows.max(1) as f64)
        };
        println!(
            "{:<30} | {:>7} | {:>8.2} | {:>8.2} | {:>8.2} | {:>7.2} | {:>8.1} | {:>8.2} | {:>8.1} | {:>18}",
            w.name,
            w.drivers,
            w.min_ms,
            w.median_ms,
            w.p95_ms,
            w.mad_ms,
            ns_per_row,
            w.peak_memory_bytes as f64 / (1024.0 * 1024.0),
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
        "{:<30} | {:>14} | {:>14} | {:>10} | {:<18}",
        "Workload", "Base Med(ms)", "Curr Med(ms)", "Delta(%)", "Verdict"
    );
    println!(
        "{:-<30}-+-{:-<14}-+-{:-<14}-+-{:-<10}-+-{:-<18}",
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
            "{:<30} | {:>14} | {:>14.2} | {:>10} | {:<18}",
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
    let incidental: Vec<_> = summary
        .rows
        .iter()
        .filter_map(|r| {
            r.incidental_fast_path_diff
                .as_deref()
                .map(|diff| (&r.workload, diff))
        })
        .collect();
    if !incidental.is_empty() {
        println!(
            "Incidental fast-path differences (non-required paths recorded for visibility only):"
        );
        for (name, diff) in incidental {
            println!("  {name}: {diff}");
        }
    }
}

fn incidental_fast_path_delta(
    base: &crate::suite::WorkloadResult,
    curr: &crate::suite::WorkloadResult,
    required: &BTreeSet<&str>,
) -> Option<String> {
    let base_set: BTreeSet<&str> = base.fast_paths.iter().map(String::as_str).collect();
    let curr_set: BTreeSet<&str> = curr.fast_paths.iter().map(String::as_str).collect();
    let mut parts = Vec::new();
    for added in curr_set.difference(&base_set) {
        if !required.contains(added) {
            parts.push(format!("+{added}"));
        }
    }
    for removed in base_set.difference(&curr_set) {
        if !required.contains(removed) {
            parts.push(format!("-{removed}"));
        }
    }
    (!parts.is_empty()).then(|| parts.join(", "))
}
