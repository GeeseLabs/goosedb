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

//! Pair adjacent processes, reversing their order on alternate rounds.

use std::error::Error;
use std::fs;
use std::process::Command;

use serde::Deserialize;
use serde::Serialize;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

const USAGE: &str = "cargo x bench-diff (--base PATH --cand PATH | --self-check)
    [--rounds N] [--quick] [--filter SUBSTR] [--report-only] [--json-out PATH]
    [--max-inst-regression-pct PCT] [--max-ratio-regression-pct PCT]";

#[derive(Deserialize)]
struct Run {
    pmu_available: bool,
    anchor_checksum: u64,
    cases: Vec<Case>,
}

#[derive(Deserialize)]
struct Case {
    id: String,
    regime: String,
    rows: u64,
    work: Work,
    retired_instructions: Option<u64>,
    median_ns: u64,
    anchor_normalized_cost: f64,
}

#[derive(Deserialize, PartialEq)]
struct Work {
    owned_arena_pages: u64,
    pool_peak_bytes: u64,
    output_groups: u64,
}

impl Case {
    fn key(&self) -> (&str, &str) {
        (&self.id, &self.regime)
    }
}

fn measure(path: &str, args: &[&str]) -> Result<Run> {
    let output = Command::new(path)
        .arg("--json")
        .args(args)
        .output()
        .map_err(|e| format!("{path}: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "{path}: {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    let mut run: Run = serde_json::from_slice(&output.stdout)
        .map_err(|e| format!("{path}: invalid benchmark JSON: {e}"))?;
    run.cases.sort_unstable_by(|a, b| a.key().cmp(&b.key()));
    if run.cases.is_empty() || run.cases.windows(2).any(|w| w[0].key() == w[1].key()) {
        return Err(format!("{path}: empty or duplicate cases").into());
    }
    for case in &run.cases {
        if case.median_ns == 0
            || case.anchor_normalized_cost <= 0.0
            || run.pmu_available && case.retired_instructions.unwrap_or(0) == 0
        {
            return Err(format!("{path}: invalid metrics for {:?}", case.key()).into());
        }
    }
    Ok(run)
}

#[derive(Serialize)]
struct Delta<'a> {
    id: &'a str,
    regime: &'a str,
    pages: i128,
    pool_bytes: i128,
    instructions_pct: Option<f64>,
    ratio_pct: f64,
    wall_pct: f64,
    regression: bool,
}

fn median(values: impl Iterator<Item = f64>) -> f64 {
    let mut values: Vec<_> = values.collect();
    values.sort_unstable_by(f64::total_cmp);
    values[(values.len() - 1) / 2].midpoint(values[values.len() / 2])
}

fn pct(a: f64, b: f64) -> f64 {
    (b - a) * 100.0 / a
}

// Decimal ratios such as 1.05 can round just above the inclusive limit.
fn exceeds(delta: f64, limit: f64) -> bool {
    delta - limit > 4.0 * f64::EPSILON * (100.0 + limit)
}

fn compare(pairs: &[(Run, Run)], inst_limit: f64, ratio_limit: f64) -> Result<Vec<Delta<'_>>> {
    let (base, cand) = &pairs[0];
    let pmu = pairs
        .iter()
        .all(|(a, b)| a.pmu_available && b.pmu_available);
    for run in pairs.iter().flat_map(|(a, b)| [a, b]) {
        if run.anchor_checksum != base.anchor_checksum || run.cases.len() != base.cases.len() {
            return Err("anchor or case set changed".into());
        }
    }

    let mut deltas = Vec::new();
    for (i, first) in base.cases.iter().enumerate() {
        let cases = pairs.iter().map(|(a, b)| (&a.cases[i], &b.cases[i]));
        for (a, b) in cases.clone() {
            for c in [a, b] {
                if c.key() != first.key()
                    || c.rows != first.rows
                    || c.work.output_groups != first.work.output_groups
                {
                    return Err(format!("mismatched workload for {:?}", first.key()).into());
                }
            }
            if a.work != first.work || b.work != cand.cases[i].work {
                return Err(format!("nonrepeatable work for {:?}", first.key()).into());
            }
        }
        let work = &cand.cases[i].work;
        let pages = i128::from(work.owned_arena_pages) - i128::from(first.work.owned_arena_pages);
        let pool_bytes = i128::from(work.pool_peak_bytes) - i128::from(first.work.pool_peak_bytes);
        let instructions_pct = pmu.then(|| {
            pct(
                median(
                    cases
                        .clone()
                        .map(|(a, _)| a.retired_instructions.unwrap() as f64),
                ),
                median(
                    cases
                        .clone()
                        .map(|(_, b)| b.retired_instructions.unwrap() as f64),
                ),
            )
        });
        let ratio_pct = median(
            cases
                .clone()
                .map(|(a, b)| pct(a.anchor_normalized_cost, b.anchor_normalized_cost)),
        );
        let wall_pct = median(cases.map(|(a, b)| pct(a.median_ns as f64, b.median_ns as f64)));
        let regression = pages > 0
            || pool_bytes > 0
            || instructions_pct.is_some_and(|p| exceeds(p, inst_limit))
            || exceeds(ratio_pct, ratio_limit);
        deltas.push(Delta {
            id: &first.id,
            regime: &first.regime,
            pages,
            pool_bytes,
            instructions_pct,
            ratio_pct,
            wall_pct,
            regression,
        });
    }
    Ok(deltas)
}

fn collect_pairs<T>(
    rounds: usize,
    mut run_base: impl FnMut() -> Result<T>,
    mut run_cand: impl FnMut() -> Result<T>,
) -> Result<Vec<(T, T)>> {
    let mut pairs = Vec::with_capacity(rounds);
    for round in 0..rounds {
        let pair = if round % 2 == 0 {
            let a = run_base()?;
            let b = run_cand()?;
            (a, b)
        } else {
            let b = run_cand()?;
            let a = run_base()?;
            (a, b)
        };
        pairs.push(pair);
    }
    Ok(pairs)
}

fn build() -> Result<String> {
    // Use Cargo's actual executable path, including target-dir and target triple.
    let output = Command::new("cargo")
        .args([
            "build",
            "--locked",
            "--release",
            "-p",
            "goose-bench",
            "--bin",
            "adaptive_bench",
            "--message-format=json-render-diagnostics",
        ])
        .stderr(std::process::Stdio::inherit())
        .output()?;
    if output.status.success() {
        for line in output
            .stdout
            .split(|&b| b == b'\n')
            .filter(|line| !line.is_empty())
        {
            let message: serde_json::Value = serde_json::from_slice(line)?;
            if message["target"]["name"] == "adaptive_bench"
                && let Some(path) = message["executable"].as_str()
            {
                return Ok(path.to_owned());
            }
        }
    }
    Err("failed to build adaptive_bench".into())
}

pub fn run(args: &[&str]) -> Result<()> {
    let (mut base, mut cand, mut out) = (None, None, None);
    let (mut rounds, mut inst, mut ratio) = (4_usize, 1.0_f64, 5.0_f64);
    let (mut report_only, mut self_check) = (false, false);
    let mut flags = Vec::new();
    let mut args = args.iter().copied();
    while let Some(flag) = args.next() {
        let mut value = || {
            args.next()
                .filter(|s| !s.starts_with("--"))
                .ok_or_else(|| format!("missing value for {flag}"))
        };
        match flag {
            "--base" => base = Some(value()?),
            "--cand" => cand = Some(value()?),
            "--rounds" => rounds = value()?.parse()?,
            "--quick" => flags.push(flag),
            "--filter" => flags.extend([flag, value()?]),
            "--max-inst-regression-pct" => inst = value()?.parse()?,
            "--max-ratio-regression-pct" => ratio = value()?.parse()?,
            "--json-out" => out = Some(value()?),
            "--report-only" => report_only = true,
            "--self-check" => self_check = true,
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(());
            }
            _ => return Err(format!("unknown flag {flag}\n{USAGE}").into()),
        }
    }
    if rounds < 2 || [inst, ratio].iter().any(|p| !p.is_finite() || *p < 0.0) {
        return Err("need at least two rounds and finite nonnegative thresholds".into());
    }
    let current;
    let (base, cand) = match (base, cand, self_check) {
        (Some(a), Some(b), false) => (a, b),
        (None, None, true) => {
            current = build()?;
            (current.as_str(), current.as_str())
        }
        _ => return Err(USAGE.into()),
    };
    let pairs = collect_pairs(rounds, || measure(base, &flags), || measure(cand, &flags))?;
    let deltas = compare(&pairs, inst, ratio)?;
    println!("| Case | Regime | Δ pages | Δ pool B | Inst % | Ratio % | Wall % | Gate |");
    println!("|---|---|---:|---:|---:|---:|---:|---|");
    for d in &deltas {
        let ins = d
            .instructions_pct
            .map_or_else(|| "n/a".into(), |p| format!("{p:+.2}"));
        let gate = if d.regression { "FAIL" } else { "pass" };
        println!(
            "| {} | {} | {:+} | {:+} | {ins} | {:+.2} | {:+.2} | {gate} |",
            d.id, d.regime, d.pages, d.pool_bytes, d.ratio_pct, d.wall_pct
        );
    }
    if let Some(path) = out {
        let report = serde_json::json!({
            "base": base, "cand": cand, "rounds": rounds,
            "pmu_available": deltas[0].instructions_pct.is_some(),
            "max_inst_regression_pct": inst, "max_ratio_regression_pct": ratio,
            "cases": deltas,
        });
        fs::write(path, serde_json::to_vec_pretty(&report)?)?;
    }
    if !report_only && deltas.iter().any(|d| d.regression) {
        return Err("benchmark regression".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run_with(ns: u64, instructions: u64, pages: u64) -> Run {
        Run {
            pmu_available: true,
            anchor_checksum: 7,
            cases: vec![Case {
                id: "test".into(),
                regime: "low".into(),
                rows: 10,
                work: Work {
                    owned_arena_pages: pages,
                    pool_peak_bytes: 4096,
                    output_groups: 1,
                },
                retired_instructions: Some(instructions),
                median_ns: ns,
                anchor_normalized_cost: ns as f64 / 100.0,
            }],
        }
    }

    #[test]
    fn self_comparison_and_gate_boundaries() {
        for (ns, inst, pages, fail) in [
            (100, 100, 1, false),
            (105, 101, 1, false),
            (106, 100, 1, true),
            (100, 102, 1, true),
            (100, 100, 2, true),
        ] {
            let pairs = [100, 200].map(|base| {
                (
                    run_with(base, 100, 1),
                    run_with(base * ns / 100, inst, pages),
                )
            });
            let d = &compare(&pairs, 1.0, 5.0).unwrap()[0];
            assert_eq!(d.regression, fail);
            assert!((d.ratio_pct - (ns as f64 - 100.0)).abs() < 1e-12);
            assert_eq!(d.instructions_pct, Some(inst as f64 - 100.0));
        }
    }

    #[test]
    fn pairs_before_median_without_pmu() {
        let mut pairs = [(100, 105), (500, 500), (200, 240)]
            .map(|(a, b)| (run_with(a, 100, 1), run_with(b, 200, 1)));
        pairs[0].0.pmu_available = false;
        let d = &compare(&pairs, 1.0, 5.0).unwrap()[0];
        assert_eq!(d.instructions_pct, None);
        assert!((d.ratio_pct - 5.0).abs() < 1e-12);
        assert!(!d.regression);
        pairs[1].1.cases.clear();
        assert!(compare(&pairs, 1.0, 5.0).is_err());
    }

    #[test]
    fn abba_schedule_balances_run_order() {
        let order = std::cell::RefCell::new(Vec::new());
        let pairs = collect_pairs(
            4,
            || {
                let mut log = order.borrow_mut();
                log.push('A');
                Ok(log.len())
            },
            || {
                let mut log = order.borrow_mut();
                log.push('B');
                Ok(log.len())
            },
        )
        .unwrap();
        assert_eq!(
            *order.borrow(),
            vec!['A', 'B', 'B', 'A', 'A', 'B', 'B', 'A']
        );
        assert_eq!(pairs, vec![(1, 2), (4, 3), (5, 6), (8, 7)]);
    }
}
