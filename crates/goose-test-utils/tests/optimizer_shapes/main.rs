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

mod corpus;
mod generator;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt::Debug;
use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_exec::PhysicalPlanner;
use goose_ir::BinaryOp;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::GlobalContext;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::stats::cardinality::estimate_cardinality;
use goose_optimizer::Optimizer;
use goose_session::SessionContext;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::compare_with_oracle;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::fixtures::plan_is_ordered;
use goose_test_utils::sql_fixture::SqlFixture;

#[derive(Default)]
struct Coverage {
    rewrites: BTreeMap<&'static str, u64>,
    shapes: BTreeSet<u64>,
}

// Encode the ordered operator tree, join and set kinds, and window bounds.
// Literals, column IDs, estimates, aliases and generated table names are omitted.
fn shape_hash(plan: &LogicalPlan) -> u64 {
    fn visit(plan: &LogicalPlan, h: &mut DefaultHasher) {
        std::mem::discriminant(plan).hash(h);
        match plan {
            LogicalPlan::Join { kind, .. } => match kind {
                goose_ir::JoinKind::Regular(join_type) => (0u8, join_type).hash(h),
                goose_ir::JoinKind::MarkIn(_) => (0u8, goose_ir::JoinType::LeftMarkIn).hash(h),
                goose_ir::JoinKind::Asof(asof) => (1u8, asof.join_type, asof.match_op).hash(h),
            },
            LogicalPlan::Window {
                partition_limit, ..
            } => partition_limit.is_some().hash(h),
            _ => {}
        }
        let children = plan.children();
        children.len().hash(h);
        for child in children {
            visit(child, h);
        }
    }
    let mut h = DefaultHasher::new();
    visit(plan, &mut h);
    h.finish()
}

// The rows of a query, or the code of the error that ended it.
type Outcome = Result<Vec<Vec<ScalarValue>>, ErrorCode>;

#[derive(Debug, PartialEq, Eq)]
enum RowDifference {
    Missing(Vec<ScalarValue>),
    Extra(Vec<ScalarValue>),
    Order {
        expected: Vec<ScalarValue>,
        actual: Vec<ScalarValue>,
    },
    // A stage raised an error the bound plan does not, or the reverse, or a different one.
    Error {
        expected: Option<ErrorCode>,
        actual: Option<ErrorCode>,
    },
}

#[derive(Debug, PartialEq, Eq)]
struct Mismatch {
    stage: &'static str,
    difference: RowDifference,
}

impl Mismatch {
    fn check(stage: &'static str, expected: &Outcome, actual: &Outcome) -> Result<(), Self> {
        let (expected, actual) = match (expected, actual) {
            (Ok(expected), Ok(actual)) => (expected, actual),
            (Err(_), Ok(_)) => return Ok(()),
            (Err(a), Err(b)) if *a != ErrorCode::Internal && *b != ErrorCode::Internal => {
                return Ok(());
            }
            _ => {
                return Err(Self {
                    stage,
                    difference: RowDifference::Error {
                        expected: expected.as_ref().err().copied(),
                        actual: actual.as_ref().err().copied(),
                    },
                });
            }
        };
        if expected == actual {
            return Ok(());
        }
        let mut counts = BTreeMap::new();
        for row in expected {
            *counts.entry(row).or_insert(0i64) += 1;
        }
        for row in actual {
            *counts.entry(row).or_insert(0i64) -= 1;
        }
        let difference =
            if let Some((row, count)) = counts.into_iter().find(|(_, count)| *count != 0) {
                if count > 0 {
                    RowDifference::Missing(row.clone())
                } else {
                    RowDifference::Extra(row.clone())
                }
            } else {
                let (a, b) = expected
                    .iter()
                    .zip(actual)
                    .find(|(a, b)| a != b)
                    .expect("different permutation");
                RowDifference::Order {
                    expected: a.clone(),
                    actual: b.clone(),
                }
            };
        Err(Self { stage, difference })
    }
}

#[test]
fn matching_internal_errors_are_a_mismatch() {
    let internal = Err(ErrorCode::Internal);
    assert!(Mismatch::check("default rules", &internal, &internal).is_err());
    let overflow = Err(ErrorCode::Overflow);
    assert!(Mismatch::check("default rules", &overflow, &overflow).is_ok());
}

#[test]
fn empty_results_still_require_matching_schemas() {
    let context = |sql| {
        let mut ctx = SessionContext::new();
        let schema = ctx.fixture_query(sql).unwrap().schema();
        ctx.register_memory("t", schema, vec![]);
        ctx
    };
    let reference = context("SELECT 1 AS x");
    for sql in ["SELECT 'a' AS x", "SELECT 1 AS x, 2 AS y"] {
        let actual = context(sql);
        let err = compare_with_oracle(&reference, &[&actual], "SELECT * FROM t").unwrap_err();
        assert_eq!(err.code, ErrorCode::TypeMismatch);
    }
}

#[test]
fn only_the_cte_body_orders_the_result() {
    let ctx = SessionContext::new();
    let ordered = |sql| plan_is_ordered(ctx.fixture_query(sql).unwrap().logical_plan());
    assert!(ordered(
        "WITH c AS MATERIALIZED (SELECT 1 AS x) SELECT x FROM c ORDER BY x LIMIT 1"
    ));
    assert!(!ordered(
        "WITH c AS MATERIALIZED (SELECT 1 AS x ORDER BY x) SELECT x FROM c"
    ));
}

struct Input {
    direction: &'static str,
    seed: u64,
    setup: String,
}

impl Input {
    fn checked<T, E: Debug>(&self, r: Result<T, E>, sql: &str, mode: &str) -> T {
        r.unwrap_or_else(|e| {
            panic!(
                "{} seed {} {mode}: {e:?}\n{}\n{sql}",
                self.direction, self.seed, self.setup
            )
        })
    }

    fn physical_rows(
        &self,
        ctx: &SessionContext,
        plan: &LogicalPlan,
        sql: &str,
        mode: &str,
    ) -> Outcome {
        let catalog = self.checked(
            ctx.catalog_for_plan_tables(&plan.referenced_tables(), false),
            sql,
            mode,
        );
        let planner = PhysicalPlanner::new_with_stats(ctx.config(), &catalog, Some(ctx));
        let physical = planner.plan(plan).map_err(|e| e.code)?;
        let (batches, _) = ctx
            .execute_physical(goose_session::context::StatementPlan::standalone(&physical))
            .map_err(|e| e.code)?;
        Ok(self.checked(
            concat_batches_to_rows(Arc::new(plan.schema()), &batches),
            sql,
            mode,
        ))
    }

    fn compare(
        &self,
        ctx: &SessionContext,
        sql: &str,
        workers: usize,
        threshold: u64,
        coverage: &mut Coverage,
    ) -> Result<(), Mismatch> {
        let query = self.checked(ctx.fixture_query(sql), sql, "bind");
        let bound = query.logical_plan();
        let ordered = plan_is_ordered(bound);
        let normalize = |outcome: Outcome| {
            outcome.map(|mut rows| {
                if !ordered {
                    rows.sort();
                }
                rows
            })
        };
        let expected = normalize(eval_oracle(bound, ctx).map_err(|e| e.code));
        let optimizer = || Optimizer::for_worker_pool(workers, threshold);
        let optimized = match optimizer().optimize_with_trace_and_stats(bound.clone(), Some(ctx)) {
            Ok(optimized) => optimized,
            Err(error) => {
                return Mismatch::check("optimize", &expected, &Err(error.code()));
            }
        };
        if self.direction == "predicates" && sql.starts_with("SELECT a.id,b.id") {
            let mut scans = BTreeMap::new();
            collect_scans(&optimized.plan, &mut scans);
            let pushed = scans.get("t0").into_iter().flatten().any(|node| {
                matches!(node, LogicalPlan::TableScan(scan) if scan.filters.iter().any(positive_v))
            });
            assert!(
                pushed,
                "common disjunct predicate missing from t0 scan, seed {}\n{}\n{sql}\n{}",
                self.seed,
                self.setup,
                optimized.plan.display_tree()
            );
        }
        let actual = self.physical_rows(ctx, &optimized.plan, sql, "default rules");
        Mismatch::check("default rules", &expected, &normalize(actual))?;
        coverage.shapes.insert(shape_hash(&optimized.plan));
        for step in optimized.trace.iter().filter(|step| step.changed) {
            *coverage.rewrites.entry(step.rule_name).or_default() += 1;
        }
        for rule in optimizer().registered_rule_names() {
            let alternate = optimizer()
                .without_rule(rule)
                .optimize_with_stats(bound.clone(), Some(ctx));
            // Without mandatory subquery lowering a bound correlated expression can still
            // be present. The interpreter can execute this logical representation directly.
            let rows = match alternate {
                Err(error) => Err(error.code()),
                Ok(alternate)
                    if rule == "SubqueryDecorrelation"
                        && alternate.any_expr(&mut Expr::contains_subquery) =>
                {
                    eval_oracle(&alternate, ctx).map_err(|e| e.code)
                }
                Ok(alternate) => self.physical_rows(ctx, &alternate, sql, rule),
            };
            Mismatch::check(rule, &expected, &normalize(rows))?;
        }
        Ok(())
    }

    fn check_filter(&self, ctx: &SessionContext, source: &str, limit: u64) -> usize {
        let condition = format!("probe<{limit}");
        let filtered = format!("SELECT COUNT(*) FROM ({source}) q WHERE {condition}");
        let projected = format!("SELECT COUNT(CASE WHEN {condition} THEN 1 END) FROM ({source}) q");
        let result = |sql: &str| {
            let q = self.checked(ctx.fixture_query(sql), sql, "NoREC");
            let batches = self.checked(q.collect(), sql, "NoREC");
            self.checked(
                concat_batches_to_rows(Arc::new(q.schema()), &batches),
                sql,
                "NoREC",
            )
        };
        assert_eq!(
            result(&filtered),
            result(&projected),
            "NoREC {} seed {}\n{}\n{filtered}\n{projected}",
            self.direction,
            self.seed,
            self.setup
        );
        let unrestricted = format!("SELECT probe FROM ({source}) q");
        let restricted = format!("{unrestricted} WHERE {condition}");
        let optimized = |sql: &str| {
            let q = self.checked(ctx.fixture_query(sql), sql, "CERT");
            self.checked(q.optimized_plan(), sql, "CERT")
        };
        let before = optimized(&unrestricted);
        let after = optimized(&restricted);
        let mut violations = 0;
        let mut compare = |label: &str, a: &LogicalPlan, b: &LogicalPlan| {
            let baseline = estimate_cardinality(a, Some(ctx)).est_rows;
            let estimate = estimate_cardinality(b, Some(ctx)).est_rows;
            if estimate > baseline {
                violations += 1;
                if violations == 1 {
                    eprintln!(
                        "CERT {} seed {} at {label}: {baseline} -> {estimate}\n{}\n{unrestricted}\n{restricted}\n{}\n{}",
                        self.direction,
                        self.seed,
                        self.setup,
                        before.display_tree(),
                        after.display_tree()
                    );
                }
            }
        };
        compare("query result", &before, &after);
        // Only pair scans of a relation referenced exactly once on each side.
        // Predicate pushdown can move filters and change the depth of the scan.
        let mut left = BTreeMap::new();
        let mut right = BTreeMap::new();
        collect_scans(&before, &mut left);
        collect_scans(&after, &mut right);
        for (name, nodes) in left {
            if let ([a], Some([b])) = (nodes.as_slice(), right.get(name).map(Vec::as_slice)) {
                compare(name, a, b);
            }
        }
        compare_interior(&before, &after, &mut compare);
        violations
    }
}

// Compare corresponding aggregate and join operators only when their local
// metadata and input relations agree. A join reorder or aggregate rewrite can
// produce an unrelated intermediate even if the output schemas look alike.
fn compare_interior(
    before: &LogicalPlan,
    after: &LogicalPlan,
    compare: &mut impl FnMut(&str, &LogicalPlan, &LogicalPlan),
) {
    fn nodes<'a>(plan: &'a LogicalPlan, out: &mut Vec<&'a LogicalPlan>) {
        for child in plan.children() {
            if matches!(
                child,
                LogicalPlan::Aggregate { .. } | LogicalPlan::Join { .. }
            ) {
                out.push(child);
            }
            nodes(child, out);
        }
    }
    fn corresponding(a: &LogicalPlan, b: &LogicalPlan) -> bool {
        if std::mem::discriminant(a) != std::mem::discriminant(b) {
            return false;
        }
        let children = a.children();
        let others = b.children();
        children.len() == others.len()
            && children
                .iter()
                .zip(others)
                .all(|(l, r)| l.referenced_tables() == r.referenced_tables())
            && b.with_new_children(children.into_iter().cloned().collect())
                .is_ok_and(|p| p == *a)
    }
    let mut left = Vec::new();
    let mut right = Vec::new();
    nodes(before, &mut left);
    nodes(after, &mut right);
    for &a in &left {
        let mut candidates = right.iter().copied().filter(|b| corresponding(a, b));
        let Some(b) = candidates.next() else { continue };
        if candidates.next().is_none() && left.iter().filter(|n| corresponding(n, b)).count() == 1 {
            let label = if matches!(a, LogicalPlan::Aggregate { .. }) {
                "aggregate"
            } else {
                "join"
            };
            compare(label, a, b);
        }
    }
}

fn positive_v(expr: &Expr) -> bool {
    match expr {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => positive_v(left) || positive_v(right),
        Expr::BinaryExpr {
            left,
            op: BinaryOp::Gt,
            right,
            ..
        } => {
            matches!(&**left, Expr::Column { name, .. } if name == "v")
                && matches!(
                    &**right,
                    Expr::Literal(ScalarValue::Int64(0) | ScalarValue::Int32(0))
                )
        }
        _ => false,
    }
}

fn collect_scans<'a>(plan: &'a LogicalPlan, scans: &mut BTreeMap<&'a str, Vec<&'a LogicalPlan>>) {
    if let LogicalPlan::TableScan(scan) = plan {
        scans.entry(&scan.table_name).or_default().push(plan);
    }
    for child in plan.children() {
        collect_scans(child, scans);
    }
}

fn run(direction: &'static str, start: u64, count: u64, workers: usize, threshold: u64) {
    let host = GlobalContext::builder_from_host().build();
    let mut totals = BTreeMap::new();
    let mut combined = Coverage::default();
    let mut estimate_violations = 0;
    for offset in 0..count {
        let seed = start.wrapping_add(offset);
        let mut rng = generator::stream(direction, seed);
        let mut ctx = SessionContext::with_config_for_host(
            ExecutionConfig::default().with_num_drivers(1),
            Arc::clone(&host),
        );
        let mut input = Input {
            direction,
            seed,
            setup: String::new(),
        };
        for (name, select) in generator::tables(direction, &mut rng) {
            input
                .setup
                .push_str(&format!("CREATE TABLE {name} AS {select};\n"));
            let q = input.checked(ctx.fixture_query(&select), &select, "setup");
            let schema = q.schema();
            let batches = input.checked(q.collect(), &select, "setup");
            ctx.register_memory(name, schema, batches);
        }
        let mut coverage = Coverage::default();
        for sql in generator::queries(direction, &mut rng) {
            input.compare(&ctx, &sql, workers, threshold, &mut coverage)
                .unwrap_or_else(|diff| panic!("{direction} seed {seed} workers {workers} broadcast {threshold} {diff:?}\n{}\n{sql}",input.setup));
        }
        let probe = match direction {
            "joins" => "SELECT a.v AS probe FROM t0 a LEFT JOIN t1 b ON a.k=b.k",
            "subqueries" => "SELECT v AS probe FROM t0 WHERE k IN (SELECT k FROM t1)",
            "aggregate_window" => "SELECT COUNT(*) AS probe FROM t0 GROUP BY k",
            "sets_ctes" => {
                "WITH x AS (SELECT v FROM t0) SELECT v AS probe FROM x UNION ALL SELECT v FROM t1"
            }
            _ => "SELECT v AS probe FROM t0 WHERE k IS NOT NULL",
        };
        estimate_violations += input.check_filter(&ctx, probe, rng.gen_range(2, 6));
        combined.shapes.extend(coverage.shapes);
        for (rule, changes) in coverage.rewrites {
            *combined.rewrites.entry(rule).or_default() += changes;
            *totals.entry(rule).or_insert(0u64) += 1;
        }
    }
    eprintln!(
        "{direction} workers={workers} broadcast={threshold} shapes={} rewrites_per_seed={:.3}",
        combined.shapes.len(),
        combined.rewrites.values().sum::<u64>() as f64 / count as f64
    );
    for name in Optimizer::for_worker_pool(workers, threshold).registered_rule_names() {
        let hit_percent =
            100.0 * totals.get(name).copied().unwrap_or_default() as f64 / count as f64;
        let changes = combined.rewrites.get(name).copied().unwrap_or_default();
        eprintln!(
            "{direction} workers={workers} broadcast={threshold} {name} {}/{count} hits={hit_percent:.2}% rewrites_per_seed={:.3}",
            totals.get(name).unwrap_or(&0),
            changes as f64 / count as f64
        );
    }
    assert_eq!(
        estimate_violations, 0,
        "CERT {direction} start={start} workers={workers} threshold={threshold}"
    );
    for &(name, percent) in generator::thresholds(direction) {
        let hits = totals.get(name).copied().unwrap_or_default();
        assert!(
            u128::from(hits) * 100 >= u128::from(count) * u128::from(percent),
            "{direction} start={start} workers={workers} threshold={threshold}: {name} changed {hits}/{count}, minimum {percent}%"
        );
    }
}

#[test]
fn optimizer_rule_coverage_and_differential_results() {
    let env = GlobalContext::builder_from_host().build();
    let choice = env.env_var("GOOSE_SQL_DIRECTION");
    let start = env
        .env_var("GOOSE_SQL_TEST_SEED")
        .map_or(0, |s| s.parse().expect("invalid starting seed"));
    let count = env
        .env_var("GOOSE_SQL_TEST_CASES")
        .map_or(4, |s| s.parse().expect("invalid case count"));
    assert!(count > 0);
    assert!(
        choice
            .as_deref()
            .is_none_or(|d| generator::DIRECTIONS.contains(&d)),
        "unknown direction {choice:?}"
    );
    let default = ExecutionConfig::default().broadcast_threshold_bytes;
    for direction in generator::DIRECTIONS {
        if choice.as_deref().is_some_and(|d| d != direction) {
            continue;
        }
        if direction == "joins" {
            for workers in [1, 4] {
                for threshold in [0, default] {
                    run(direction, start, count, workers, threshold);
                }
            }
        } else {
            run(direction, start, count, 1, default);
        }
    }
}

#[test]
fn physical_join_changes_distribution_at_the_build_size_boundary() {
    use goose_exec::ExecutionMode;
    use goose_exec::PhysicalPlan;
    use goose_ir::Partitioning;

    // The four-row build side fits the higher broadcast budget. The probe
    // side is deliberately larger and has duplicate keys to expose lost rows.
    let probe = (0..128)
        .map(|id| format!("({id},{})", id % 7))
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!(
        "SELECT p.id,b.v FROM (VALUES {probe}) p(id,k) JOIN (VALUES (0,11),(1,12),(2,13),(2,14)) b(k,v) ON p.k=b.k"
    );
    for (budget, broadcast) in [(0, false), (256, true)] {
        let mut config = ExecutionConfig::default()
            .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
        config.broadcast_threshold_bytes = budget;
        let ctx = SessionContext::with_config(config);
        let q = ctx.fixture_query(&sql).unwrap();
        let mut expected = eval_oracle(q.logical_plan(), &ctx).unwrap();
        expected.sort();
        let plan = q.physical_plan().unwrap();
        let mut broadcast_exchanges = 0;
        let mut hash_exchanges = 0;
        plan.visit(&mut |node| {
            if let PhysicalPlan::Exchange { partitioning, .. } = node {
                match partitioning {
                    Partitioning::Broadcast => broadcast_exchanges += 1,
                    Partitioning::Hash(..) => hash_exchanges += 1,
                    _ => {}
                }
            }
        });
        assert_eq!(
            broadcast_exchanges > 0,
            broadcast,
            "budget={budget}\n{}",
            plan.display_tree()
        );
        if !broadcast {
            assert!(
                hash_exchanges >= 2,
                "budget={budget}\n{}",
                plan.display_tree()
            );
        }
        let (batches, _) = ctx.execute_physical(&plan).unwrap();
        let mut actual = concat_batches_to_rows(Arc::new(q.schema()), &batches).unwrap();
        actual.sort();
        assert_eq!(expected, actual, "budget={budget}");
    }
}
