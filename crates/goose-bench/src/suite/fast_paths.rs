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

//! Measures what each specialized execution path is worth. The matrix runs the selected
//! workloads with every path enabled, then reruns the workloads that selected a path with only
//! that path disabled, and compares median times and result checksums.

use goose_exec::FastPath;
use goose_exec::FastPathSet;

use crate::BenchError;
use crate::suite::BenchConfig;
use crate::suite::BenchReport;
use crate::suite::run_benchmark;

/// One workload that selected a fast path in the baseline run.
#[derive(Debug, Clone)]
pub struct FastPathQuery {
    pub name: String,
    pub baseline_ms: f64,
    pub disabled_ms: f64,
    pub results_match: bool,
}

#[derive(Debug, Clone)]
pub struct FastPathRow {
    pub path: FastPath,
    /// Empty when no workload selected the path; it was then not rerun.
    pub queries: Vec<FastPathQuery>,
}

impl FastPathRow {
    pub fn baseline_ms(&self) -> f64 {
        self.queries.iter().map(|q| q.baseline_ms).sum()
    }

    pub fn disabled_ms(&self) -> f64 {
        self.queries.iter().map(|q| q.disabled_ms).sum()
    }

    pub fn results_match(&self) -> bool {
        self.queries.iter().all(|q| q.results_match)
    }
}

#[derive(Debug, Clone)]
pub struct FastPathMatrix {
    pub baseline: BenchReport,
    pub rows: Vec<FastPathRow>,
}

impl FastPathMatrix {
    pub fn results_match(&self) -> bool {
        self.rows.iter().all(FastPathRow::results_match)
    }
}

/// Runs `cfg` once as the baseline, then once per path in `paths` with that path also disabled.
pub fn run_fast_path_matrix(
    cfg: &BenchConfig,
    paths: FastPathSet,
) -> exn::Result<FastPathMatrix, BenchError> {
    let (baseline, _) = run_benchmark(cfg)?;
    let mut rows = Vec::new();
    for path in paths.iter() {
        let hit: Vec<_> = baseline
            .workloads
            .iter()
            .filter(|w| w.fast_paths.iter().any(|id| id == path.id()))
            .collect();
        if hit.is_empty() {
            rows.push(FastPathRow {
                path,
                queries: Vec::new(),
            });
            continue;
        }
        let names: Vec<_> = hit.iter().map(|w| w.name.as_str()).collect();
        let (disabled, _) = run_benchmark(&BenchConfig {
            filter: Some(names.join(",")),
            disabled_fast_paths: cfg.disabled_fast_paths.with(path),
            save_baseline: None,
            compare_baseline: None,
            ..cfg.clone()
        })?;
        let queries = hit
            .into_iter()
            .map(|base| {
                let current = disabled
                    .workloads
                    .iter()
                    .find(|w| w.name == base.name)
                    .ok_or_else(|| {
                        BenchError::internal(format!(
                            "Workload {} did not run with {} disabled",
                            base.name,
                            path.id()
                        ))
                    })?;
                Ok(FastPathQuery {
                    name: base.name.clone(),
                    baseline_ms: base.median_ms,
                    disabled_ms: current.median_ms,
                    results_match: baseline.results_agree(base, current),
                })
            })
            .collect::<exn::Result<_, BenchError>>()?;
        rows.push(FastPathRow { path, queries });
    }
    Ok(FastPathMatrix { baseline, rows })
}

fn delta_pct(baseline_ms: f64, disabled_ms: f64) -> String {
    if baseline_ms > 0.0 {
        format!("{:+.1}%", (disabled_ms - baseline_ms) / baseline_ms * 100.0)
    } else {
        "n/a".to_owned()
    }
}

/// Prints one Markdown row per path and one per (path, workload) pair.
pub fn print_fast_path_matrix(matrix: &FastPathMatrix) {
    let base = &matrix.baseline;
    let input = base
        .query_suite
        .as_ref()
        .map_or("built-in suite", |suite| suite.dataset.as_str());
    println!(
        "\n### Fast path matrix (git={}, input={input}, threads={}, warmup={}, iterations={})\n",
        base.git_sha, base.threads, base.warmup, base.iterations
    );
    println!("Times are the sum of per-query medians over the queries that selected the path.\n");
    println!("| path | queries hit | baseline ms | disabled ms | delta % | results |");
    println!("| --- | --- | ---: | ---: | ---: | --- |");
    for row in &matrix.rows {
        if row.queries.is_empty() {
            println!("| {} | none | - | - | - | - |", row.path.id());
            continue;
        }
        let names: Vec<_> = row.queries.iter().map(|q| q.name.as_str()).collect();
        println!(
            "| {} | {} | {:.2} | {:.2} | {} | {} |",
            row.path.id(),
            names.join(" "),
            row.baseline_ms(),
            row.disabled_ms(),
            delta_pct(row.baseline_ms(), row.disabled_ms()),
            if row.results_match() {
                "match"
            } else {
                "MISMATCH"
            }
        );
    }
    println!("\n| path | query | baseline ms | disabled ms | delta % | results |");
    println!("| --- | --- | ---: | ---: | ---: | --- |");
    for row in &matrix.rows {
        for q in &row.queries {
            println!(
                "| {} | {} | {:.2} | {:.2} | {} | {} |",
                row.path.id(),
                q.name,
                q.baseline_ms,
                q.disabled_ms,
                delta_pct(q.baseline_ms, q.disabled_ms),
                if q.results_match { "match" } else { "MISMATCH" }
            );
        }
    }
}
