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

use goose_ir::GlobalContext;
use goose_ir::LogicalPlan;
use goose_optimizer::Optimizer;
use goose_session::SessionContext;
use goose_test_utils::fixtures::SplitMixRng;
use goose_test_utils::sql_fixture::SqlFixture;

#[derive(Clone, Debug)]
enum Layer {
    Filter(i64),
    Rank(u64),
    Join(bool),
    Cte,
    SameTableAggregates,
    Exists,
    GroupedIn,
    Group {
        aggregate: &'static str,
        minimum: i64,
    },
    Top {
        count: u64,
        ascending: bool,
    },
    Shared {
        threshold: i64,
    },
    Distinct,
    Set(&'static str),
}

impl Layer {
    fn sample(rng: &mut SplitMixRng) -> Self {
        match rng.gen_range(0, 12) {
            0 => Self::Filter(rng.gen_range(0, 9) as i64 - 3),
            1 => Self::Rank(rng.gen_range(1, 5)),
            2 => Self::Join(rng.gen_range(0, 2) == 1),
            3 => Self::Cte,
            4 => Self::SameTableAggregates,
            5 => Self::Exists,
            6 => Self::GroupedIn,
            7 => Self::Distinct,
            8 => Self::Group {
                aggregate: ["COUNT", "MIN", "MAX", "SUM"][rng.gen_range(0, 4) as usize],
                minimum: rng.gen_range(0, 6) as i64 - 2,
            },
            9 => Self::Top {
                count: rng.gen_range(1, 8),
                ascending: rng.gen_range(0, 2) == 0,
            },
            10 => Self::Shared {
                threshold: rng.gen_range(0, 6) as i64,
            },
            _ => Self::Set(
                ["UNION", "UNION ALL", "INTERSECT", "EXCEPT"][rng.gen_range(0, 4) as usize],
            ),
        }
    }

    fn apply(&self, input: &str, depth: usize) -> String {
        match self {
            Self::Filter(v) => format!("SELECT k FROM ({input}) q WHERE k >= {v} OR k IS NULL"),
            Self::Rank(n) => format!(
                "SELECT k FROM (SELECT k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY k) AS rn FROM ({input}) q) w WHERE rn <= {n}"
            ),
            Self::Join(outer) => {
                let join = if *outer { "LEFT JOIN" } else { "JOIN" };
                format!("SELECT q.k FROM ({input}) q {join} t1 b ON q.k=b.k")
            }
            Self::Cte => format!("WITH c{depth} AS ({input}) SELECT k FROM c{depth}"),
            Self::SameTableAggregates => format!(
                "SELECT q.k FROM ({input}) q CROSS JOIN (SELECT SUM(v) AS s FROM t0 WHERE k>0) a CROSS JOIN (SELECT COUNT(*) AS n FROM t0 WHERE v<3) b WHERE q.k BETWEEN b.n-10 AND a.s"
            ),
            Self::Exists => format!(
                "SELECT k FROM ({input}) q WHERE k IN (SELECT DISTINCT a.k FROM t0 a JOIN t0 b ON a.k=b.k AND a.id<>b.id)"
            ),
            Self::GroupedIn => format!(
                "SELECT k FROM ({input}) q WHERE k IN (SELECT g.k FROM (SELECT d.k,SUM(f.v) AS s FROM t0 f JOIN t1 d ON f.k=d.k WHERE d.k IN (SELECT k FROM t0 GROUP BY k HAVING SUM(v)>1) GROUP BY d.k) g WHERE s>0)"
            ),
            Self::Group { aggregate, minimum } => {
                format!("SELECT k FROM ({input}) q GROUP BY k HAVING {aggregate}(k) >= {minimum}")
            }
            Self::Top { count, ascending } => {
                let order = if *ascending { "ASC" } else { "DESC" };
                format!("SELECT k FROM ({input}) q ORDER BY k {order} NULLS LAST LIMIT {count}")
            }
            Self::Shared { threshold } => format!(
                "WITH c{depth} AS MATERIALIZED ({input}) SELECT k FROM c{depth} WHERE k<{threshold} UNION ALL SELECT k FROM c{depth} WHERE k>={threshold}"
            ),
            Self::Distinct => format!("SELECT DISTINCT k FROM ({input}) q"),
            Self::Set(op) => format!("SELECT k FROM ({input}) q {op} SELECT k FROM t1"),
        }
    }
}

#[derive(Clone, Debug)]
struct Query {
    table: u64,
    layers: Vec<Layer>,
}

impl Query {
    fn sample(rng: &mut SplitMixRng) -> Self {
        let table = rng.gen_range(0, 2);
        let layers = (0..rng.gen_range(1, 5))
            .map(|_| Layer::sample(rng))
            .collect();
        Self { table, layers }
    }

    fn sql(&self) -> String {
        self.layers.iter().enumerate().fold(
            format!("SELECT k FROM t{}", self.table),
            |sql, (depth, layer)| layer.apply(&sql, depth),
        )
    }

    fn mutate(&mut self, rng: &mut SplitMixRng) {
        let n = self.layers.len();
        match rng.gen_range(0, 4) {
            0 if n > 1 => {
                self.layers.remove(rng.gen_range(0, n as u64) as usize);
            }
            1 if n < 6 => self
                .layers
                .insert(rng.gen_range(0, n as u64 + 1) as usize, Layer::sample(rng)),
            2 => self.table ^= 1,
            _ => self.layers[rng.gen_range(0, n as u64) as usize] = Layer::sample(rng),
        }
    }

    fn reduce(&mut self, mut reproduces: impl FnMut(&Self) -> bool) {
        let mut chunk = self.layers.len();
        while chunk > 0 {
            let mut start = 0;
            while start + chunk <= self.layers.len() {
                let mut candidate = self.clone();
                candidate.layers.drain(start..start + chunk);
                if reproduces(&candidate) {
                    *self = candidate;
                } else {
                    start += 1;
                }
            }
            chunk /= 2;
        }
    }
}

fn operator_name(plan: &LogicalPlan) -> &'static str {
    match plan {
        LogicalPlan::TableScan(_) => "TableScan",
        LogicalPlan::WithCtes { .. } => "WithCtes",
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(_) | goose_ir::JoinKind::MarkIn(_),
            ..
        } => "Join",
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Asof(_),
            ..
        } => "AsofJoin",
        LogicalPlan::Union { .. } => "Union",
        LogicalPlan::Filter { .. } => "Filter",
        LogicalPlan::Unnest { .. } => "Unnest",
        LogicalPlan::Window { .. } => "Window",
        LogicalPlan::Project { .. } => "Project",
        LogicalPlan::Aggregate { .. } => "Aggregate",
        LogicalPlan::Sort { .. } => "Sort",
        LogicalPlan::Limit { .. } => "Limit",
        LogicalPlan::CteRef { .. } => "CteRef",
        LogicalPlan::Values { .. } => "Values",
    }
}

#[derive(Default)]
struct Feedback {
    rules: BTreeSet<&'static str>,
    combinations: BTreeSet<BTreeSet<&'static str>>,
    edges: BTreeSet<(&'static str, &'static str)>,
}

impl Feedback {
    fn observe(&mut self, ctx: &SessionContext, sql: &str) -> bool {
        let bound = ctx
            .fixture_query(sql)
            .unwrap_or_else(|e| panic!("{e:?}\n{sql}"));
        let plan = Optimizer::for_worker_pool(4, 0)
            .optimize_with_trace_and_stats(bound.logical_plan().clone(), Some(ctx))
            .unwrap_or_else(|e| panic!("{e:?}\n{sql}"));
        let changed: BTreeSet<_> = plan
            .trace
            .iter()
            .filter(|step| step.changed)
            .map(|step| step.rule_name)
            .collect();
        let old = (self.rules.len(), self.edges.len(), self.combinations.len());
        self.rules.extend(&changed);
        self.combinations.insert(changed);
        self.edges(&plan.plan);
        old != (self.rules.len(), self.edges.len(), self.combinations.len())
    }

    fn edges(&mut self, p: &LogicalPlan) {
        for child in p.children() {
            self.edges.insert((operator_name(p), operator_name(child)));
            self.edges(child);
        }
    }
}

fn context() -> SessionContext {
    let mut ctx = SessionContext::new();
    for i in 0..6 {
        let mut rng = SplitMixRng::new(i);
        let sql = format!(
            "SELECT * FROM (VALUES {}) t(id,k,v)",
            super::generator::rows(&mut rng, i)
        );
        let q = ctx.fixture_query(&sql).unwrap();
        ctx.register_memory(format!("t{i}"), q.schema(), q.collect().unwrap());
    }
    for (name, sql) in super::generator::fallible_tables(&mut SplitMixRng::new(6)) {
        let q = ctx.fixture_query(&sql).unwrap();
        ctx.register_memory(name, q.schema(), q.collect().unwrap());
    }
    ctx
}

// The planning search runs on the calling thread. This compares its CPU time;
// executing the saved queries is measured separately from selection.
#[test]
#[ignore = "opt-in CPU-budgeted comparison"]
fn compare_random_and_coverage_guided_planning() {
    let host = GlobalContext::builder_from_host().build();
    let budget_ms: u64 = host
        .env_var("GOOSE_SQL_SEARCH_CPU_MS")
        .map_or(2000, |s| s.parse().unwrap());
    assert!(budget_ms > 0);
    let baseline = context();
    let mut coverage = Feedback::default();
    let cpu = || {
        host.thread_cpu_time_ns()
            .expect("thread CPU clock required")
    };
    let start = cpu();
    let initial_seed = host
        .env_var("GOOSE_SQL_TEST_SEED")
        .map_or(19u64, |s| s.parse().expect("invalid seed"));
    let mut seed = initial_seed;
    let mut counts = 0;
    'budget: loop {
        for direction in super::generator::DIRECTIONS {
            let mut rng = super::generator::stream(direction, seed);
            for sql in super::generator::queries(direction, &mut rng) {
                coverage.observe(&baseline, &sql);
                counts += 1;
                if cpu() - start >= budget_ms * 1_000_000 {
                    break 'budget;
                }
            }
        }
        seed += 1;
    }
    eprintln!(
        "v1 cpu_ns={} candidates={counts} rules={} combinations={} edges={}",
        cpu() - start,
        coverage.rules.len(),
        coverage.combinations.len(),
        coverage.edges.len()
    );
    for guided in [false, true] {
        let ctx = context();
        let mut rng = SplitMixRng::new(initial_seed);
        let mut feedback = Feedback::default();
        let mut corpus = Vec::<Query>::new();
        let mut count = 0u64;
        let cpu = || {
            host.thread_cpu_time_ns()
                .expect("thread CPU clock required")
        };
        let start = cpu();
        while cpu() - start < budget_ms * 1_000_000 {
            let query = if guided && !corpus.is_empty() && rng.gen_range(0, 4) != 0 {
                let mut q = corpus[rng.gen_range(0, corpus.len() as u64) as usize].clone();
                q.mutate(&mut rng);
                q
            } else {
                Query::sample(&mut rng)
            };
            if feedback.observe(&ctx, &query.sql()) {
                corpus.push(query);
            }
            count += 1;
        }
        eprintln!(
            "guided={guided} cpu_ns={} candidates={count} retained={} rules={} combinations={} edges={}",
            cpu() - start,
            corpus.len(),
            feedback.rules.len(),
            feedback.combinations.len(),
            feedback.edges.len()
        );
        for (parent, child) in coverage.edges.difference(&feedback.edges) {
            eprintln!("guided={guided} only_v1_edge={parent}->{child}");
        }
        for (parent, child) in feedback.edges.difference(&coverage.edges) {
            eprintln!("guided={guided} only_v2_edge={parent}->{child}");
        }
        for rule in [
            "InlineCte",
            "MergeSameTableAggregates",
            "ExistentialSelfJoin",
            "GroupedMembership",
        ] {
            let combinations = feedback
                .combinations
                .iter()
                .filter(|set| set.contains(rule))
                .count();
            eprintln!("guided={guided} rule={rule} distinct_combinations={combinations}");
        }
        let input = super::Input {
            direction: "corpus",
            seed: initial_seed,
            setup: (0..6)
                .map(|i| {
                    format!(
                        "CREATE TABLE t{i} AS SELECT * FROM (VALUES {}) t(id,k,v);\n",
                        super::generator::rows(&mut SplitMixRng::new(i), i)
                    )
                })
                .collect(),
        };
        for mut query in corpus {
            let compare = |query: &Query| {
                input.compare(&ctx, &query.sql(), 4, 0, &mut super::Coverage::default())
            };
            if let Err(failure) = compare(&query) {
                let original = query.sql();
                query.reduce(|q| matches!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| compare(q))), Ok(Err(ref diff)) if *diff == failure));
                panic!(
                    "guided={guided} {failure:?}\n{}\noriginal: {original}\nreduced: {}",
                    input.setup,
                    query.sql()
                );
            }
        }
    }
}

#[test]
fn reduction_preserves_duplicate_loss() {
    let ctx = context();
    // Simulate a faulty DISTINCT applied to the final output. Keep only
    // candidates whose bag loses duplicates but whose set of rows is equal.
    let duplicate_loss = |q: &Query| {
        let sql = q.sql();
        let Ok(bound) = ctx.fixture_query(&sql) else {
            return false;
        };
        let Ok(rows) = goose_test_utils::eval_oracle(bound.logical_plan(), &ctx) else {
            return false;
        };
        let distinct: BTreeSet<_> = rows.iter().collect();
        distinct.len() < rows.len()
    };
    let mut q = Query {
        table: 0,
        layers: vec![Layer::Filter(-2), Layer::Cte, Layer::Join(true)],
    };
    assert!(duplicate_loss(&q));
    q.reduce(duplicate_loss);
    assert_eq!(q.sql(), "SELECT k FROM t0");
    assert!(duplicate_loss(&q));
}
