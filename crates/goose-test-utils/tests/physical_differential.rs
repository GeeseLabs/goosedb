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

//! Physical plan alternative differential suite.
//!
//! Runs the 22 TPC-H queries over the SF 0.01 sample on one local worker and on four
//! in-process workers. Each run forces one physical alternative through
//! `ExecutionConfig::plan_overrides`: broadcast the smaller join input, never broadcast,
//! reverse join build sides, single-phase aggregation or partial/final aggregation. Every
//! result must equal the cost-based plan's result on one worker exactly. Rows are sorted
//! only when the query has no ORDER BY. The sample stores money as DECIMAL, so sums and
//! averages are exact and no tolerance applies.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::OnceLock;
use std::thread;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::config::AggregatePhases;
use goose_exec::config::JoinDistribution;
use goose_exec::config::PlanOverrides;
use goose_ir::ScalarValue;
use goose_sample::lookup_sample_query;
use goose_test_utils::FixtureOutcomeExt;
use goose_test_utils::REFINEMENT_ERROR_QUERIES;
use goose_test_utils::check_refines;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::fixtures::plan_is_ordered;
use goose_test_utils::sql_fixture::SqlFixture;

const QUERIES: std::ops::RangeInclusive<i32> = 1..=22;
const WORKERS: [usize; 2] = [1, 4];
// Deeply nested decorrelated subqueries need more than the test harness stack.
const STACK_BYTES: usize = 16 * 1024 * 1024;

type Rows = Vec<Vec<ScalarValue>>;

struct Run {
    /// Operator shape per query, used to prove that an override changed some plans.
    shapes: Vec<String>,
    rows: Vec<Rows>,
}

fn config(workers: usize, overrides: PlanOverrides) -> ExecutionConfig {
    let mut config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(512)
        .with_hash_partitions(8)
        .with_execution_mode(if workers == 1 {
            ExecutionMode::Local
        } else {
            ExecutionMode::DistributedInProcess {
                num_workers: workers,
            }
        });
    config.plan_overrides = overrides;
    if overrides.join_distribution == JoinDistribution::Repartition {
        // Keep adaptive stage planning from replicating a small build at run time.
        config.aqe_broadcast_join_threshold_bytes = 0;
    }
    config
}

/// Keep operators, join types, aggregate modes, exchange kinds and scanned tables.
/// Expression details can name process-global column IDs.
fn shape(tree: &str) -> String {
    let mut out = String::new();
    for line in tree.lines() {
        let (op, detail) = line.split_once(':').unwrap_or((line, ""));
        let kind = match op.trim_start() {
            "ShuffleExchangeExec" | "MorselScanExec" => detail
                .trim_start()
                .split(|c: char| !c.is_alphanumeric() && c != '_')
                .next()
                .unwrap_or(""),
            _ => "",
        };
        writeln!(out, "{op} {kind}").unwrap();
    }
    out
}

fn run(workers: usize, overrides: PlanOverrides) -> Run {
    thread::Builder::new()
        .stack_size(STACK_BYTES)
        .spawn(move || {
            let mut ctx = SessionContext::with_config(config(workers, overrides));
            ctx.execute_etl_sql("CALL load_sample('tpch', sf = 0.01, temp = true)")
                .unwrap();
            let mut shapes = Vec::new();
            let mut rows = Vec::new();
            for n in QUERIES {
                let label = format!("Q{n:02} workers={workers} {overrides:?}");
                let sql = lookup_sample_query("tpch", n).unwrap();
                let query = ctx
                    .fixture_query(sql)
                    .unwrap_or_else(|e| panic!("{label} plan: {e}"));
                let physical = query
                    .physical_plan()
                    .unwrap_or_else(|e| panic!("{label} physical plan: {e}"));
                shapes.push(shape(&physical.display_tree()));
                let ordered = plan_is_ordered(query.logical_plan());
                let schema = Arc::new(query.schema());
                let batches = query
                    .collect()
                    .unwrap_or_else(|e| panic!("{label} execute: {e}"));
                let mut result = concat_batches_to_rows(schema, &batches).unwrap();
                if !ordered {
                    result.sort();
                }
                rows.push(result);
            }
            Run { shapes, rows }
        })
        .unwrap()
        .join()
        .unwrap()
}

/// The cost-based plans at each worker count.
fn defaults() -> &'static BTreeMap<usize, Run> {
    static DEFAULTS: OnceLock<BTreeMap<usize, Run>> = OnceLock::new();
    DEFAULTS.get_or_init(|| {
        WORKERS
            .into_iter()
            .map(|workers| (workers, run(workers, PlanOverrides::default())))
            .collect()
    })
}

fn describe_mismatch(out: &mut String, sql: &str, expected: &Rows, actual: &Rows) {
    writeln!(
        out,
        "{}\n---- rows: expected {}, actual {}",
        sql.trim(),
        expected.len(),
        actual.len()
    )
    .unwrap();
    match expected.iter().zip(actual).position(|(e, a)| e != a) {
        Some(row) => writeln!(
            out,
            "first difference at row {row}\n  expected {:?}\n  actual   {:?}",
            expected[row], actual[row]
        )
        .unwrap(),
        None => writeln!(out, "one result is a prefix of the other").unwrap(),
    }
}

/// Compare every query against the one-worker cost-based result and require that the
/// override changed at least one plan.
fn assert_matches_default(overrides: PlanOverrides) {
    let defaults = defaults();
    let reference = &defaults[&1];
    let mut changed = 0;
    let mut mismatches = String::new();
    for workers in WORKERS {
        let forced = if overrides == PlanOverrides::default() {
            None
        } else {
            Some(run(workers, overrides))
        };
        let actual = forced.as_ref().unwrap_or(&defaults[&workers]);
        for (i, n) in QUERIES.enumerate() {
            changed += usize::from(actual.shapes[i] != defaults[&workers].shapes[i]);
            if actual.rows[i] != reference.rows[i] {
                writeln!(mismatches, "== Q{n:02} workers={workers} {overrides:?}").unwrap();
                let sql = lookup_sample_query("tpch", n).unwrap();
                describe_mismatch(&mut mismatches, sql, &reference.rows[i], &actual.rows[i]);
            }
        }
    }
    assert!(mismatches.is_empty(), "result mismatches:\n{mismatches}");
    if overrides != PlanOverrides::default() {
        assert!(changed > 0, "{overrides:?} changed no TPC-H plan");
    }
}

#[test]
fn cost_based_plans_match_across_worker_counts() {
    assert_matches_default(PlanOverrides::default());
}

#[test]
fn broadcasting_the_smaller_join_input_preserves_results() {
    assert_matches_default(PlanOverrides {
        join_distribution: JoinDistribution::BroadcastSmaller,
        ..PlanOverrides::default()
    });
}

#[test]
fn repartitioning_every_hash_join_preserves_results() {
    assert_matches_default(PlanOverrides {
        join_distribution: JoinDistribution::Repartition,
        ..PlanOverrides::default()
    });
}

#[test]
fn reversed_join_build_sides_preserve_results() {
    assert_matches_default(PlanOverrides {
        flip_join_build: true,
        ..PlanOverrides::default()
    });
}

#[test]
fn single_phase_aggregation_preserves_results() {
    assert_matches_default(PlanOverrides {
        aggregate_phases: AggregatePhases::Single,
        ..PlanOverrides::default()
    });
}

#[test]
fn partial_final_aggregation_preserves_results() {
    assert_matches_default(PlanOverrides {
        aggregate_phases: AggregatePhases::Split,
        ..PlanOverrides::default()
    });
}

#[test]
fn physical_alternatives_preserve_runtime_errors() {
    let base = PlanOverrides::default();
    let baseline = SessionContext::with_config(config(1, base));
    let cases: Vec<_> = REFINEMENT_ERROR_QUERIES
        .iter()
        .map(|&(sql, code)| {
            let expected = baseline.fixture_query(sql).unwrap().execute_outcome();
            assert_eq!(
                expected.as_ref().unwrap_err().0,
                code,
                "{sql}: {expected:?}"
            );
            (sql, expected)
        })
        .collect();
    for workers in WORKERS {
        for overrides in [
            base,
            PlanOverrides {
                join_distribution: JoinDistribution::BroadcastSmaller,
                ..base
            },
            PlanOverrides {
                join_distribution: JoinDistribution::Repartition,
                ..base
            },
            PlanOverrides {
                flip_join_build: true,
                ..base
            },
            PlanOverrides {
                aggregate_phases: AggregatePhases::Single,
                ..base
            },
            PlanOverrides {
                aggregate_phases: AggregatePhases::Split,
                ..base
            },
        ] {
            let ctx = SessionContext::with_config(config(workers, overrides));
            for (sql, expected) in &cases {
                let query = ctx.fixture_query(sql).unwrap();
                query.physical_plan().unwrap();
                check_refines(expected, &query.execute_outcome(), false)
                    .unwrap_or_else(|e| panic!("{sql} workers={workers} {overrides:?}: {e}"));
            }
        }
    }
}
