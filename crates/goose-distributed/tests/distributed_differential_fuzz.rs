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

//! Randomized second-order differential fuzzing for distributed execution.
//!
//! Generates 300 deterministic multi-operator relational plans (joins across all
//! join types, global/grouped/distinct aggregates, window functions, set
//! operations, shared materialized CTEs, sorts, and limits) over multi-morsel
//! tables containing NULLs, extreme integers, UTF-8 / NUL / long strings, and
//! signed zeros. Each plan is compared against single-node local execution
//! across randomized distributed execution modes (`DistributedInProcess` and
//! real multi-worker `DistributedTcp`), batch vs. pipelined stages, AQE / skew
//! / broadcast / partition overrides, wire compression, tight external spill,
//! cooperative pre-cancellation, worker crash recovery via `StageMembership`,
//! and post-query memory/spill conservation invariants.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_distributed::Coordinator;
use goose_distributed::WorkerNode;
use goose_distributed::cluster::FragmentObserver;
use goose_distributed::cluster::StageMembership;
use goose_distributed::protocol::WireMessage;
use goose_distributed::test_utils::cluster::coordinator::observe_pools;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::PhysicalPlanner;
use goose_exec::ShuffleWireCompression;
use goose_exec::config::AggregatePhases;
use goose_exec::config::DispatchEvent;
use goose_exec::config::DispatchObserver;
use goose_exec::config::JoinDistribution;
use goose_exec::config::PlanOverrides;
use goose_exec::engine::ExecutionContext;
use goose_exec::engine::execute_physical_plan;
use goose_ir::BinaryOp;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::StageExecutionMode;
use goose_ir::TableScanSpec;
use goose_ir::UnaryOp;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::avg;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::count;
use goose_ir::count_distinct;
use goose_ir::count_star;
use goose_ir::is_not_null;
use goose_ir::is_null;
use goose_ir::lit;
use goose_ir::max;
use goose_ir::min;
use goose_ir::next_cte_id;
use goose_ir::sum;
use goose_ir::test_support::bind_test_plan;
use goose_ir::unary;
use goose_optimizer::Optimizer;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;
use parking_lot::Mutex;

const NUM_SEEDS: u64 = 300;
const CRASH_SEEDS: u64 = 12;

// ---------------------------------------------------------------------------
// Deterministic PRNG (splitmix64)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0xD157_F00D_2027_0001)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound.max(1)
    }

    fn range(&mut self, lo: usize, hi: usize) -> usize {
        lo + self.usize(hi - lo)
    }

    fn bool(&mut self, num: u64, den: u64) -> bool {
        (self.next_u64() % den) < num
    }

    fn pick<'a, T>(&mut self, slice: &'a [T]) -> &'a T {
        &slice[self.usize(slice.len())]
    }
}

// ---------------------------------------------------------------------------
// Canonical value normalization & comparison
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum CanonScalar {
    Null,
    Bool(bool),
    Int(i128),
    Float(u64),
    Str(String),
    Other(String),
}

impl CanonScalar {
    fn from_scalar(v: &ScalarValue) -> Self {
        match v {
            ScalarValue::Null(_) => Self::Null,
            ScalarValue::Boolean(b) => Self::Bool(*b),
            ScalarValue::Int8(x) => Self::Int(i128::from(*x)),
            ScalarValue::Int16(x) => Self::Int(i128::from(*x)),
            ScalarValue::Int32(x) => Self::Int(i128::from(*x)),
            ScalarValue::Int64(x) => Self::Int(i128::from(*x)),
            ScalarValue::UInt8(x) => Self::Int(i128::from(*x)),
            ScalarValue::UInt16(x) => Self::Int(i128::from(*x)),
            ScalarValue::UInt32(x) => Self::Int(i128::from(*x)),
            ScalarValue::UInt64(x) => Self::Int(i128::from(*x)),
            ScalarValue::Float32(f) => Self::from_f64(f64::from(*f)),
            ScalarValue::Float64(f) => Self::from_f64(*f),
            ScalarValue::Utf8(s) => Self::Str(s.clone()),
            other => Self::Other(format!("{other:?}")),
        }
    }

    fn from_f64(f: f64) -> Self {
        if f.is_nan() {
            Self::Float(0x7FF8_0000_0000_0000)
        } else if f == 0.0 {
            Self::Float(0.0f64.to_bits())
        } else {
            Self::Float(f.to_bits())
        }
    }

    fn approx_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Float(a), Self::Float(b)) => {
                let fa = f64::from_bits(*a);
                let fb = f64::from_bits(*b);
                if fa.is_nan() && fb.is_nan() {
                    true
                } else if fa.is_infinite() || fb.is_infinite() {
                    fa == fb
                } else {
                    let tol = 1e-6 * fa.abs().max(fb.abs()).max(1.0);
                    (fa - fb).abs() <= tol
                }
            }
            _ => self == other,
        }
    }
}

fn extract_rows(batches: &[RowVector]) -> Vec<Vec<CanonScalar>> {
    let mut rows = Vec::new();
    for b in batches {
        for r in 0..b.num_rows {
            rows.push(b.get_row(r).iter().map(CanonScalar::from_scalar).collect());
        }
    }
    rows
}

fn rows_match(expected: &[Vec<CanonScalar>], actual: &[Vec<CanonScalar>], ordered: bool) -> bool {
    if expected.len() != actual.len() {
        return false;
    }
    if ordered {
        return expected.iter().zip(actual.iter()).all(|(a, b)| {
            a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| x.approx_eq(y))
        });
    }
    let mut e = expected.to_vec();
    let mut a = actual.to_vec();
    e.sort();
    a.sort();
    e.iter()
        .zip(a.iter())
        .all(|(x, y)| x.len() == y.len() && x.iter().zip(y.iter()).all(|(u, v)| u.approx_eq(v)))
}

// ---------------------------------------------------------------------------
// Synthetic multi-morsel catalog generator
// ---------------------------------------------------------------------------

type Catalog = HashMap<String, Arc<dyn TableSource>>;

#[derive(Clone)]
struct TableSpec {
    name: String,
    schema: Schema,
    rows: Vec<Vec<ScalarValue>>,
    morsel_rows: usize,
}

fn base_schema() -> Schema {
    Schema::new(vec![
        Field::new("k0", DataType::Int64, true),
        Field::new("k1", DataType::Utf8, true),
        Field::new("v0", DataType::Int64, true),
        Field::new("v1", DataType::Float64, true),
        Field::new("v2", DataType::Boolean, true),
    ])
}

fn build_source(spec: &TableSpec) -> Arc<dyn TableSource> {
    let mut batches = Vec::new();
    let chunk_size = spec.morsel_rows.max(1);
    for chunk in spec.rows.chunks(chunk_size) {
        let mut cols = Vec::with_capacity(spec.schema.len());
        for (c, field) in spec.schema.fields.iter().enumerate() {
            let vals: Vec<ScalarValue> = chunk.iter().map(|r| r[c].clone()).collect();
            cols.push(Vector::from_scalars(&field.data_type, &vals).unwrap());
        }
        batches.push(RowVector::new(Arc::new(spec.schema.clone()), cols).unwrap());
    }
    Arc::new(MemoryTableSource::new(
        spec.name.clone(),
        spec.schema.clone(),
        batches,
    ))
}

fn make_catalog_specs(rng: &mut Rng) -> Vec<TableSpec> {
    let mut specs = Vec::with_capacity(4);
    for idx in 0..4usize {
        let name = format!("t{idx}");
        let schema = base_schema();
        let n_rows = if rng.bool(1, 10) { 0 } else { rng.range(4, 65) };
        let dom = rng.range(1, 9) as i64;
        let all_null_k0 = rng.bool(1, 10);
        let all_null_k1 = rng.bool(1, 10);
        let all_null_v0 = rng.bool(1, 10);
        let morsel_rows = rng.range(1, 13);

        let mut rows = Vec::with_capacity(n_rows);
        for _ in 0..n_rows {
            let k0 = if all_null_k0 || rng.bool(1, 5) {
                ScalarValue::Null(DataType::Int64)
            } else if rng.bool(1, 16) {
                rng.pick(&[
                    ScalarValue::Int64(0),
                    ScalarValue::Int64(-1),
                    ScalarValue::Int64(i64::MIN),
                    ScalarValue::Int64(i64::MAX),
                ])
                .clone()
            } else {
                ScalarValue::Int64((rng.next_u64() as i64).rem_euclid(dom))
            };

            let k1 = if all_null_k1 || rng.bool(1, 5) {
                ScalarValue::Null(DataType::Utf8)
            } else {
                let s = match rng.usize(10) {
                    0 => String::new(),
                    1 => "αβγ".to_owned(),
                    2 => "a\0b".to_owned(),
                    3 => format!("long_{}", "x".repeat(60)),
                    _ => format!("g{}", rng.usize(dom as usize)),
                };
                ScalarValue::Utf8(s)
            };

            let v0 = if all_null_v0 || rng.bool(1, 5) {
                ScalarValue::Null(DataType::Int64)
            } else if rng.bool(1, 20) {
                rng.pick(&[
                    ScalarValue::Int64(0),
                    ScalarValue::Int64(-1),
                    ScalarValue::Int64(1_000_000),
                    ScalarValue::Int64(-1_000_000),
                ])
                .clone()
            } else {
                ScalarValue::Int64((rng.next_u64() % 201) as i64 - 100)
            };

            let v1 = if rng.bool(1, 5) {
                ScalarValue::Null(DataType::Float64)
            } else if rng.bool(1, 12) {
                if rng.bool(1, 2) {
                    ScalarValue::Float64(0.0)
                } else {
                    ScalarValue::Float64(-0.0)
                }
            } else {
                let iv = (rng.next_u64() % 101) as i64 - 50;
                ScalarValue::Float64(iv as f64)
            };

            let v2 = if rng.bool(1, 4) {
                ScalarValue::Null(DataType::Boolean)
            } else {
                ScalarValue::Boolean(rng.bool(1, 2))
            };

            rows.push(vec![k0, k1, v0, v1, v2]);
        }
        specs.push(TableSpec {
            name,
            schema,
            rows,
            morsel_rows,
        });
    }
    specs
}

fn catalog_from_specs(specs: &[TableSpec]) -> Catalog {
    specs
        .iter()
        .map(|s| (s.name.clone(), build_source(s)))
        .collect()
}

// ---------------------------------------------------------------------------
// Randomized LogicalPlan generator
// ---------------------------------------------------------------------------

struct PlanGen<'a> {
    rng: &'a mut Rng,
    specs: &'a [TableSpec],
    alias_seq: usize,
    tags: HashSet<&'static str>,
}

impl<'a> PlanGen<'a> {
    fn new(rng: &'a mut Rng, specs: &'a [TableSpec]) -> Self {
        Self {
            rng,
            specs,
            alias_seq: 0,
            tags: HashSet::new(),
        }
    }

    fn fresh_name(&mut self, prefix: &str) -> String {
        let id = self.alias_seq;
        self.alias_seq += 1;
        format!("{prefix}_{id}")
    }

    /// Rename every output field of `plan` to fresh unique names so nested
    /// joins, self-joins, and unions never collide when bound by `bind_test_plan`.
    fn rename_outputs(&mut self, plan: LogicalPlan, prefix: &str) -> LogicalPlan {
        let in_schema = plan.schema();
        let mut exprs = Vec::with_capacity(in_schema.len());
        let mut fields = Vec::with_capacity(in_schema.len());
        for f in &in_schema.fields {
            exprs.push(col_ref(f));
            fields.push(Field::new(
                self.fresh_name(prefix),
                f.data_type.clone(),
                f.nullable,
            ));
        }
        LogicalPlan::Project {
            input: Box::new(plan),
            exprs,
            schema: Schema::new(fields),
        }
    }

    fn pick_col_of_type(&mut self, schema: &Schema, dt: &DataType) -> Option<Field> {
        let matches: Vec<&Field> = schema
            .fields
            .iter()
            .filter(|f| &f.data_type == dt)
            .collect();
        if matches.is_empty() {
            None
        } else {
            Some((*self.rng.pick(&matches)).clone())
        }
    }

    fn gen_predicate(&mut self, schema: &Schema) -> Expr {
        let mut clauses = Vec::new();
        let n = self.rng.range(1, 3);
        for _ in 0..n {
            let clause = match self.rng.usize(6) {
                0 => {
                    if let Some(f) = self.pick_col_of_type(schema, &DataType::Int64) {
                        let op = *self.rng.pick(&[
                            BinaryOp::Eq,
                            BinaryOp::NotEq,
                            BinaryOp::Lt,
                            BinaryOp::LtEq,
                            BinaryOp::Gt,
                            BinaryOp::GtEq,
                        ]);
                        let rhs = lit(ScalarValue::Int64((self.rng.next_u64() % 12) as i64 - 2));
                        binary(col_ref(&f), op, rhs)
                    } else {
                        lit(true)
                    }
                }
                1 => {
                    if let Some(f) = self.pick_col_of_type(schema, &DataType::Utf8) {
                        let op = *self
                            .rng
                            .pick(&[BinaryOp::Eq, BinaryOp::NotEq, BinaryOp::Lt]);
                        let rhs = lit(ScalarValue::Utf8(
                            (*self.rng.pick(&["", "g0", "g1", "g2", "αβγ"])).to_owned(),
                        ));
                        binary(col_ref(&f), op, rhs)
                    } else {
                        lit(true)
                    }
                }
                2 => {
                    let f = self.rng.pick(&schema.fields).clone();
                    if self.rng.bool(1, 2) {
                        is_null(col_ref(&f))
                    } else {
                        is_not_null(col_ref(&f))
                    }
                }
                3 => {
                    if let Some(f) = self.pick_col_of_type(schema, &DataType::Boolean) {
                        if self.rng.bool(1, 2) {
                            col_ref(&f)
                        } else {
                            unary(UnaryOp::Not, col_ref(&f))
                        }
                    } else {
                        lit(true)
                    }
                }
                4 => {
                    if let Some(f) = self.pick_col_of_type(schema, &DataType::Int64) {
                        binary(
                            col_ref(&f),
                            BinaryOp::IsNotDistinctFrom,
                            lit(ScalarValue::Int64((self.rng.next_u64() % 5) as i64)),
                        )
                    } else {
                        lit(true)
                    }
                }
                _ => {
                    if let Some(f) = self.pick_col_of_type(schema, &DataType::Float64) {
                        binary(
                            col_ref(&f),
                            *self
                                .rng
                                .pick(&[BinaryOp::LtEq, BinaryOp::GtEq, BinaryOp::Eq]),
                            lit(ScalarValue::Float64(0.0)),
                        )
                    } else {
                        lit(true)
                    }
                }
            };
            clauses.push(clause);
        }
        let mut iter = clauses.into_iter();
        let first = iter.next().unwrap();
        iter.fold(first, |acc, c| {
            let op = if self.rng.bool(3, 4) {
                BinaryOp::And
            } else {
                BinaryOp::Or
            };
            binary(acc, op, c)
        })
    }

    fn gen_scan(&mut self) -> LogicalPlan {
        let spec = self.rng.pick(self.specs).clone();
        let scan = LogicalPlan::TableScan(TableScanSpec::new(spec.name, spec.schema));
        let renamed = self.rename_outputs(scan, "s");
        if self.rng.bool(1, 2) {
            self.tags.insert("filter");
            let pred = self.gen_predicate(&renamed.schema());
            LogicalPlan::Filter {
                input: Box::new(renamed),
                predicate: pred,
            }
        } else {
            renamed
        }
    }

    fn gen_join(&mut self, depth: usize, forced_jt: Option<JoinType>) -> LogicalPlan {
        let left = if depth == 0 || self.rng.bool(3, 4) {
            self.gen_scan()
        } else {
            self.gen_subplan(depth - 1)
        };
        let right = if depth == 0 || self.rng.bool(3, 4) {
            self.gen_scan()
        } else {
            self.gen_subplan(depth - 1)
        };
        let left = self.rename_outputs(left, "jl");
        let right = self.rename_outputs(right, "jr");
        let ls = left.schema();
        let rs = right.schema();

        let jt = forced_jt.unwrap_or_else(|| {
            *self.rng.pick(&[
                JoinType::Inner,
                JoinType::Left,
                JoinType::Right,
                JoinType::Full,
                JoinType::LeftSemi,
                JoinType::LeftAnti,
                JoinType::Cross,
            ])
        });
        let tag = match jt {
            JoinType::Inner => "join_inner",
            JoinType::Left => "join_left",
            JoinType::Right => "join_right",
            JoinType::Full => "join_full",
            JoinType::LeftSemi => "join_left_semi",
            JoinType::LeftAnti => "join_left_anti",
            JoinType::Cross => "join_cross",
            _ => "join_other",
        };
        self.tags.insert(tag);

        let condition = if jt == JoinType::Cross {
            None
        } else {
            let li = self.pick_col_of_type(&ls, &DataType::Int64);
            let ri = self.pick_col_of_type(&rs, &DataType::Int64);
            let lu = self.pick_col_of_type(&ls, &DataType::Utf8);
            let ru = self.pick_col_of_type(&rs, &DataType::Utf8);
            let mut conds = Vec::new();
            match self.rng.usize(3) {
                0 => {
                    if let (Some(l), Some(r)) = (li.clone(), ri.clone()) {
                        conds.push(binary(col_ref(&l), BinaryOp::Eq, col_ref(&r)));
                    }
                }
                1 => {
                    if let (Some(l), Some(r)) = (lu.clone(), ru.clone()) {
                        conds.push(binary(col_ref(&l), BinaryOp::Eq, col_ref(&r)));
                    }
                }
                _ => {
                    if let (Some(l), Some(r)) = (li.clone(), ri.clone()) {
                        conds.push(binary(col_ref(&l), BinaryOp::Eq, col_ref(&r)));
                    }
                    if let (Some(l), Some(r)) = (lu, ru) {
                        conds.push(binary(col_ref(&l), BinaryOp::Eq, col_ref(&r)));
                    }
                }
            }
            if conds.is_empty() {
                if let (Some(l), Some(r)) = (li, ri) {
                    conds.push(binary(col_ref(&l), BinaryOp::Eq, col_ref(&r)));
                } else {
                    conds.push(lit(true));
                }
            }
            // Optional residual non-equi filter on join.
            if self.rng.bool(1, 3)
                && let (Some(l), Some(r)) = (
                    self.pick_col_of_type(&ls, &DataType::Int64),
                    self.pick_col_of_type(&rs, &DataType::Int64),
                )
            {
                self.tags.insert("join_residual");
                let op = *self
                    .rng
                    .pick(&[BinaryOp::Lt, BinaryOp::GtEq, BinaryOp::NotEq]);
                conds.push(binary(col_ref(&l), op, col_ref(&r)));
            }
            let mut iter = conds.into_iter();
            let first = iter.next().unwrap();
            Some(iter.fold(first, |a, b| binary(a, BinaryOp::And, b)))
        };

        let out_fields = jt.output_columns(ls.fields.clone(), rs.fields.clone(), |f| {
            f.nullable = true;
        });
        let join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: JoinKind::Regular(jt),
            condition,
            schema: Schema::new(out_fields),
        };
        // Keep Cross joins bounded so huge cartesian products don't dominate runtime.
        if jt == JoinType::Cross {
            let s = join.schema();
            let mut sort_exprs = Vec::with_capacity(s.len());
            for f in &s.fields {
                sort_exprs.push(SortExpr::new(col_ref(f), true, true));
            }
            LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(join),
                    exprs: sort_exprs,
                }),
                skip: 0,
                fetch: Some(64),
            }
        } else {
            join
        }
    }

    fn gen_agg(&mut self, depth: usize, force_global: Option<bool>) -> LogicalPlan {
        let input = if depth == 0 || self.rng.bool(1, 2) {
            self.gen_scan()
        } else {
            self.gen_subplan(depth - 1)
        };
        let input = self.rename_outputs(input, "ag");
        let in_schema = input.schema();
        let is_global = force_global.unwrap_or_else(|| self.rng.bool(1, 4));

        let mut group_exprs = Vec::new();
        let mut out_fields = Vec::new();
        if is_global {
            self.tags.insert("agg_global");
        } else {
            self.tags.insert("agg_grouped");
            let n_keys = self.rng.range(1, 3).min(in_schema.len());
            let mut picked = HashSet::new();
            for _ in 0..n_keys {
                let idx = self.rng.usize(in_schema.len());
                if picked.insert(idx) {
                    let f = &in_schema.fields[idx];
                    group_exprs.push(col_ref(f));
                    out_fields.push(Field::new(
                        self.fresh_name("gk"),
                        f.data_type.clone(),
                        f.nullable,
                    ));
                }
            }
        }

        let mut aggr_exprs = Vec::new();
        let n_aggs = self.rng.range(1, 4);
        for _ in 0..n_aggs {
            let choice = self.rng.usize(7);
            let (expr, dt, nullable) = match choice {
                0 => (count_star(), DataType::Int64, false),
                1 => {
                    let f = self.rng.pick(&in_schema.fields).clone();
                    (count(col_ref(&f)), DataType::Int64, false)
                }
                2 => {
                    if let Some(f) = self.pick_col_of_type(&in_schema, &DataType::Int64) {
                        let e = sum(col_ref(&f));
                        let dt = e.get_type();
                        (e, dt, true)
                    } else {
                        (count_star(), DataType::Int64, false)
                    }
                }
                3 => {
                    if let Some(f) = self.pick_col_of_type(&in_schema, &DataType::Int64) {
                        (min(col_ref(&f)), DataType::Int64, true)
                    } else {
                        (count_star(), DataType::Int64, false)
                    }
                }
                4 => {
                    if let Some(f) = self.pick_col_of_type(&in_schema, &DataType::Utf8) {
                        (max(col_ref(&f)), DataType::Utf8, true)
                    } else {
                        (count_star(), DataType::Int64, false)
                    }
                }
                5 => {
                    if let Some(f) = self.pick_col_of_type(&in_schema, &DataType::Float64) {
                        (avg(col_ref(&f)), DataType::Float64, true)
                    } else {
                        (count_star(), DataType::Int64, false)
                    }
                }
                _ => {
                    if let Some(f) = self.pick_col_of_type(&in_schema, &DataType::Int64) {
                        self.tags.insert("agg_distinct");
                        (count_distinct(col_ref(&f)), DataType::Int64, false)
                    } else {
                        (count_star(), DataType::Int64, false)
                    }
                }
            };
            aggr_exprs.push(expr);
            out_fields.push(Field::new(self.fresh_name("a"), dt, nullable));
        }

        let agg = LogicalPlan::Aggregate {
            default_groups: vec![],
            input: Box::new(input),
            group_exprs,
            grouping_sets: vec![],
            aggr_exprs,
            schema: Schema::new(out_fields),
        };
        if !is_global && self.rng.bool(1, 3) {
            self.tags.insert("having");
            let pred = self.gen_predicate(&agg.schema());
            LogicalPlan::Filter {
                input: Box::new(agg),
                predicate: pred,
            }
        } else {
            agg
        }
    }

    fn gen_window(&mut self, depth: usize) -> LogicalPlan {
        self.tags.insert("window");
        let input = if depth == 0 || self.rng.bool(2, 3) {
            self.gen_scan()
        } else {
            self.gen_subplan(depth - 1)
        };
        let input = self.rename_outputs(input, "w");
        let in_schema = input.schema();

        let mut partition_by = Vec::new();
        let n_part = self.rng.usize(3).min(in_schema.len());
        let mut used = HashSet::new();
        for _ in 0..n_part {
            let idx = self.rng.usize(in_schema.len());
            if used.insert(idx) {
                partition_by.push(col_ref(&in_schema.fields[idx]));
            }
        }

        // Include every column in ORDER BY as deterministic tiebreakers when using
        // ROW_NUMBER so ties cannot produce different valid orderings across workers.
        let func = *self.rng.pick(&[
            WindowFunc::RowNumber,
            WindowFunc::Rank,
            WindowFunc::DenseRank,
            WindowFunc::Sum,
            WindowFunc::Count,
            WindowFunc::Min,
            WindowFunc::Max,
        ]);

        let mut order_by = Vec::new();
        let primary_ord = self.rng.usize(in_schema.len());
        let asc = self.rng.bool(1, 2);
        let nf = self.rng.bool(1, 2);
        order_by.push(SortExpr::new(
            col_ref(&in_schema.fields[primary_ord]),
            asc,
            nf,
        ));
        if func == WindowFunc::RowNumber {
            for (i, f) in in_schema.fields.iter().enumerate() {
                if i != primary_ord {
                    order_by.push(SortExpr::new(col_ref(f), true, true));
                }
            }
        } else if self.rng.bool(1, 2) && in_schema.len() > 1 {
            let second = (primary_ord + 1) % in_schema.len();
            order_by.push(SortExpr::new(
                col_ref(&in_schema.fields[second]),
                self.rng.bool(1, 2),
                self.rng.bool(1, 2),
            ));
        }

        let (args, actual_func) = match func {
            WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::DenseRank => (vec![], func),
            WindowFunc::Count => {
                if self.rng.bool(1, 2) {
                    (vec![], WindowFunc::Count)
                } else {
                    (
                        vec![col_ref(self.rng.pick(&in_schema.fields))],
                        WindowFunc::Count,
                    )
                }
            }
            WindowFunc::Sum => {
                if let Some(f) = self.pick_col_of_type(&in_schema, &DataType::Int64) {
                    (vec![col_ref(&f)], WindowFunc::Sum)
                } else {
                    (vec![], WindowFunc::RowNumber)
                }
            }
            WindowFunc::Min | WindowFunc::Max => {
                if let Some(f) = self.pick_col_of_type(&in_schema, &DataType::Int64) {
                    (vec![col_ref(&f)], func)
                } else {
                    (vec![], WindowFunc::Rank)
                }
            }
            _ => (vec![], WindowFunc::RowNumber),
        };

        let mut win = WindowExpr {
            func: actual_func,
            args,
            partition_by,
            order_by,
            frame: None,
            filter: None,
            ignore_nulls: false,
            data_type: DataType::Null,
        };
        let win_name = self.fresh_name("wf");
        let field = win.field(&win_name, &in_schema).unwrap();
        win.data_type = field.data_type.clone();
        let out_schema =
            WindowExpr::stage_schema(std::slice::from_ref(&win), &[win_name], None, &in_schema)
                .unwrap();

        LogicalPlan::Window {
            input: Box::new(input),
            window_exprs: vec![win],
            partition_limit: None,
            schema: out_schema,
        }
    }

    fn project_pair_schema(&mut self, plan: LogicalPlan) -> LogicalPlan {
        let s = plan.schema();
        let ki = self
            .pick_col_of_type(&s, &DataType::Int64)
            .map(|f| col_ref(&f))
            .unwrap_or_else(|| lit(ScalarValue::Int64(0)));
        let ku = self
            .pick_col_of_type(&s, &DataType::Utf8)
            .map(|f| col_ref(&f))
            .unwrap_or_else(|| lit(ScalarValue::Utf8("x".to_owned())));
        let schema = Schema::new(vec![
            Field::new(self.fresh_name("u_i"), DataType::Int64, true),
            Field::new(self.fresh_name("u_s"), DataType::Utf8, true),
        ]);
        LogicalPlan::Project {
            input: Box::new(plan),
            exprs: vec![ki, ku],
            schema,
        }
    }

    fn distinct_over(&mut self, plan: LogicalPlan) -> LogicalPlan {
        let s = plan.schema();
        let group_exprs: Vec<Expr> = s.fields.iter().map(col_ref).collect();
        let out_fields: Vec<Field> = s
            .fields
            .iter()
            .map(|f| Field::new(self.fresh_name("d"), f.data_type.clone(), f.nullable))
            .collect();
        LogicalPlan::Aggregate {
            default_groups: vec![],
            input: Box::new(plan),
            group_exprs,
            grouping_sets: vec![],
            aggr_exprs: vec![],
            schema: Schema::new(out_fields),
        }
    }

    fn gen_setop(&mut self, depth: usize) -> LogicalPlan {
        let left_raw = if depth == 0 {
            self.gen_scan()
        } else {
            self.gen_subplan(depth - 1)
        };
        let right_raw = if depth == 0 {
            self.gen_scan()
        } else {
            self.gen_subplan(depth - 1)
        };
        let left = self.project_pair_schema(left_raw);
        let right = self.project_pair_schema(right_raw);

        match self.rng.usize(4) {
            0 => {
                self.tags.insert("setop_union_all");
                let out_schema = Schema::new(vec![
                    Field::new(self.fresh_name("ua_i"), DataType::Int64, true),
                    Field::new(self.fresh_name("ua_s"), DataType::Utf8, true),
                ]);
                LogicalPlan::Union {
                    inputs: vec![left, right],
                    schema: out_schema,
                }
            }
            1 => {
                self.tags.insert("setop_union_distinct");
                let out_schema = Schema::new(vec![
                    Field::new(self.fresh_name("ud_i"), DataType::Int64, true),
                    Field::new(self.fresh_name("ud_s"), DataType::Utf8, true),
                ]);
                let union = LogicalPlan::Union {
                    inputs: vec![left, right],
                    schema: out_schema,
                };
                self.distinct_over(union)
            }
            2 => {
                self.tags.insert("setop_intersect");
                let ls = left.schema();
                let rs = right.schema();
                let cond = binary(
                    binary(
                        col_ref(&ls.fields[0]),
                        BinaryOp::IsNotDistinctFrom,
                        col_ref(&rs.fields[0]),
                    ),
                    BinaryOp::And,
                    binary(
                        col_ref(&ls.fields[1]),
                        BinaryOp::IsNotDistinctFrom,
                        col_ref(&rs.fields[1]),
                    ),
                );
                let semi = LogicalPlan::Join {
                    left: Box::new(left),
                    right: Box::new(right),
                    kind: JoinKind::Regular(JoinType::LeftSemi),
                    condition: Some(cond),
                    schema: ls,
                };
                self.distinct_over(semi)
            }
            _ => {
                self.tags.insert("setop_except");
                let ls = left.schema();
                let rs = right.schema();
                let cond = binary(
                    binary(
                        col_ref(&ls.fields[0]),
                        BinaryOp::IsNotDistinctFrom,
                        col_ref(&rs.fields[0]),
                    ),
                    BinaryOp::And,
                    binary(
                        col_ref(&ls.fields[1]),
                        BinaryOp::IsNotDistinctFrom,
                        col_ref(&rs.fields[1]),
                    ),
                );
                let anti = LogicalPlan::Join {
                    left: Box::new(left),
                    right: Box::new(right),
                    kind: JoinKind::Regular(JoinType::LeftAnti),
                    condition: Some(cond),
                    schema: ls,
                };
                self.distinct_over(anti)
            }
        }
    }

    fn gen_cte(&mut self, depth: usize) -> LogicalPlan {
        self.tags.insert("cte_shared");
        let cte_body = if depth == 0 {
            self.gen_scan()
        } else {
            self.gen_agg(0, Some(false))
        };
        let cte_body = self.rename_outputs(cte_body, "cte");
        let cte_schema = cte_body.schema();
        let id = next_cte_id();

        let ref1 = self.rename_outputs(
            LogicalPlan::CteRef {
                id,
                schema: cte_schema.clone(),
            },
            "c1",
        );
        let ref2 = self.rename_outputs(
            LogicalPlan::CteRef {
                id,
                schema: cte_schema.clone(),
            },
            "c2",
        );

        let body = if self.rng.bool(1, 2) {
            let ls = ref1.schema();
            let rs = ref2.schema();
            let cond = if let (Some(l), Some(r)) = (
                self.pick_col_of_type(&ls, &DataType::Int64),
                self.pick_col_of_type(&rs, &DataType::Int64),
            ) {
                Some(binary(col_ref(&l), BinaryOp::Eq, col_ref(&r)))
            } else {
                Some(binary(
                    col_ref(&ls.fields[0]),
                    BinaryOp::Eq,
                    col_ref(&rs.fields[0]),
                ))
            };
            let jt = *self
                .rng
                .pick(&[JoinType::Inner, JoinType::Left, JoinType::LeftSemi]);
            let out_fields = jt.output_columns(ls.fields.clone(), rs.fields.clone(), |f| {
                f.nullable = true;
            });
            LogicalPlan::Join {
                left: Box::new(ref1),
                right: Box::new(ref2),
                kind: JoinKind::Regular(jt),
                condition: cond,
                schema: Schema::new(out_fields),
            }
        } else {
            let out_schema = Schema::new(
                cte_schema
                    .fields
                    .iter()
                    .map(|f| Field::new(self.fresh_name("cu"), f.data_type.clone(), f.nullable))
                    .collect(),
            );
            LogicalPlan::Union {
                inputs: vec![ref1, ref2],
                schema: out_schema,
            }
        };

        LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                materialized: true,
                id,
                plan: cte_body,
            }],
            body: Box::new(body),
        }
    }

    fn gen_subplan(&mut self, depth: usize) -> LogicalPlan {
        match self.rng.usize(6) {
            0 => self.gen_scan(),
            1 => self.gen_join(depth, None),
            2 => self.gen_agg(depth, None),
            3 => self.gen_window(depth),
            4 => self.gen_setop(depth),
            _ => self.gen_cte(depth),
        }
    }

    fn gen_root(&mut self, seed_idx: u64) -> (LogicalPlan, bool) {
        // Guarantee complete coverage of every join type and operator family
        // early in the seed space, then draw freely.
        let core = match seed_idx % 12 {
            0 => self.gen_join(1, Some(JoinType::Inner)),
            1 => self.gen_join(1, Some(JoinType::Left)),
            2 => self.gen_join(1, Some(JoinType::Right)),
            3 => self.gen_join(1, Some(JoinType::Full)),
            4 => self.gen_join(1, Some(JoinType::LeftSemi)),
            5 => self.gen_join(1, Some(JoinType::LeftAnti)),
            6 => self.gen_join(0, Some(JoinType::Cross)),
            7 => self.gen_agg(1, Some(true)),
            8 => self.gen_agg(1, Some(false)),
            9 => self.gen_window(1),
            10 => self.gen_setop(1),
            _ => self.gen_cte(1),
        };

        if self.rng.bool(1, 3) {
            self.tags.insert("sort_limit");
            let s = core.schema();
            // Total-order sort across all output columns so Sort / Sort+Limit
            // output order is 100% deterministic across local and distributed runs.
            let mut sort_exprs = Vec::with_capacity(s.len());
            let start = self.rng.usize(s.len());
            for offset in 0..s.len() {
                let f = &s.fields[(start + offset) % s.len()];
                sort_exprs.push(SortExpr::new(
                    col_ref(f),
                    self.rng.bool(1, 2),
                    self.rng.bool(1, 2),
                ));
            }
            let sorted = LogicalPlan::Sort {
                input: Box::new(core),
                exprs: sort_exprs,
            };
            if self.rng.bool(2, 3) {
                let skip = self.rng.usize(4);
                let fetch = if self.rng.bool(1, 6) {
                    Some(0)
                } else {
                    Some(self.rng.range(1, 20))
                };
                (
                    LogicalPlan::Limit {
                        input: Box::new(sorted),
                        skip,
                        fetch,
                    },
                    true,
                )
            } else {
                (sorted, true)
            }
        } else {
            (core, false)
        }
    }
}

// ---------------------------------------------------------------------------
// Execution helpers, conservation checks, and shrinker
// ---------------------------------------------------------------------------

fn count_files_recursive(dir: &Path) -> usize {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut total = 0;
    for entry in rd.flatten() {
        let path = entry.path();
        if path.is_dir() {
            total += count_files_recursive(&path);
        } else if path.is_file() {
            total += 1;
        }
    }
    total
}

fn run_local_oracle(
    plan: &LogicalPlan,
    catalog: &Catalog,
) -> Result<Vec<Vec<CanonScalar>>, String> {
    let mut cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::Local);
    cfg.aqe_enabled = false;
    cfg.memory_limit_bytes = None;
    let phys = PhysicalPlanner::new(&cfg, catalog)
        .plan(plan)
        .map_err(|e| format!("local physical plan failed: {e}"))?;
    let ctx = ExecutionContext::local(&cfg, catalog);
    let (batches, _) =
        execute_physical_plan(&phys, &ctx).map_err(|e| format!("local exec failed: {e}"))?;
    Ok(extract_rows(&batches))
}

#[derive(Clone, Debug)]
struct DistRunSpec {
    use_tcp: bool,
    num_workers: usize,
    num_drivers: usize,
    stage_mode: StageExecutionMode,
    pipeline_overlap: bool,
    aqe_enabled: bool,
    aqe_broadcast_threshold: u64,
    join_dist: JoinDistribution,
    flip_join_build: bool,
    agg_phases: AggregatePhases,
    compression: ShuffleWireCompression,
    hash_partitions: usize,
    virtual_buckets: usize,
    tight_spill: bool,
}

impl DistRunSpec {
    fn random(rng: &mut Rng, max_tcp_workers: usize) -> Self {
        let use_tcp = rng.bool(1, 2);
        let num_workers = if use_tcp {
            rng.range(2, max_tcp_workers + 1)
        } else {
            rng.range(1, 5)
        };
        let stage_mode = *rng.pick(&[
            StageExecutionMode::Auto,
            StageExecutionMode::Interactive,
            StageExecutionMode::Batch,
        ]);
        let aqe_enabled = rng.bool(1, 2);
        let aqe_broadcast_threshold = *rng.pick(&[0u64, 16 * 1024, 1 << 20]);
        let join_dist = *rng.pick(&[
            JoinDistribution::CostBased,
            JoinDistribution::BroadcastSmaller,
            JoinDistribution::Repartition,
        ]);
        let agg_phases = *rng.pick(&[
            AggregatePhases::CostBased,
            AggregatePhases::Single,
            AggregatePhases::Split,
        ]);
        let compression = *rng.pick(&[
            ShuffleWireCompression::Auto,
            ShuffleWireCompression::Always,
            ShuffleWireCompression::Never,
        ]);
        Self {
            use_tcp,
            num_workers,
            num_drivers: rng.range(1, 3),
            stage_mode,
            pipeline_overlap: rng.bool(1, 2),
            aqe_enabled,
            aqe_broadcast_threshold,
            join_dist,
            flip_join_build: rng.bool(1, 3),
            agg_phases,
            compression,
            hash_partitions: *rng.pick(&[1usize, 2, 3, 4, 7]),
            virtual_buckets: *rng.pick(&[4usize, 8, 16]),
            tight_spill: rng.bool(1, 5),
        }
    }

    fn to_exec_config(&self, worker_addrs: &[String]) -> ExecutionConfig {
        let mut cfg = ExecutionConfig::default()
            .with_num_drivers(self.num_drivers)
            .with_morsel_size(16);
        cfg.execution_mode = if self.use_tcp {
            ExecutionMode::DistributedTcp {
                worker_addrs: worker_addrs[..self.num_workers].to_vec(),
            }
        } else {
            ExecutionMode::DistributedInProcess {
                num_workers: self.num_workers,
            }
        };
        cfg.stage_execution_mode = self.stage_mode;
        cfg.pipeline_overlap_enabled = self.pipeline_overlap;
        cfg.aqe_enabled = self.aqe_enabled;
        cfg.aqe_broadcast_join_threshold_bytes = self.aqe_broadcast_threshold;
        cfg.aqe_skew_factor = 2;
        cfg.aqe_skew_bucket_min_bytes = 512;
        cfg.plan_overrides = PlanOverrides {
            join_distribution: self.join_dist,
            flip_join_build: self.flip_join_build,
            aggregate_phases: self.agg_phases,
        };
        cfg.shuffle_wire_compression = self.compression;
        cfg.hash_partitions = self.hash_partitions;
        cfg.virtual_shuffle_buckets = self.virtual_buckets;
        if self.tight_spill {
            cfg.shuffle_force_spill = true;
            cfg.memory_limit_bytes = Some(4 << 20);
        }
        cfg
    }
}

fn run_distributed(
    plan: &LogicalPlan,
    catalog: &Catalog,
    spec: &DistRunSpec,
    workers: &[WorkerNode],
) -> Result<Vec<Vec<CanonScalar>>, String> {
    let addrs: Vec<String> = workers.iter().map(WorkerNode::addr).collect();
    let cfg = spec.to_exec_config(&addrs);
    let phys = PhysicalPlanner::new(&cfg, catalog)
        .plan(plan)
        .map_err(|e| format!("distributed physical plan failed: {e}"))?;
    let mut coord = Coordinator::default();
    let observed = observe_pools(&mut coord);
    let (batches, _) = coord
        .execute_plan(&phys, &cfg, catalog)
        .map_err(|e| format!("distributed exec failed: {e}"))?;
    let rows = extract_rows(&batches);
    drop(batches);
    drop(coord);

    for pool in observed.try_iter() {
        let leaked = pool.reserved_bytes();
        if leaked != 0 {
            return Err(format!(
                "MemoryPool leaked {leaked} reserved bytes after distributed query completion"
            ));
        }
    }
    if spec.use_tcp {
        for (i, w) in workers[..spec.num_workers].iter().enumerate() {
            let reserved = w.memory_reserved_bytes();
            let active = w.active_tasks();
            if reserved != 0 || active != 0 {
                return Err(format!(
                    "worker[{i}] not quiescent after query: reserved={reserved}, active={active}"
                ));
            }
        }
    }
    Ok(rows)
}

fn shrink_repro(
    plan: &LogicalPlan,
    specs: &[TableSpec],
    ordered: bool,
    run_spec: &DistRunSpec,
    workers: &[WorkerNode],
) -> (LogicalPlan, Vec<TableSpec>) {
    let mut cur_plan = plan.clone();
    let mut cur_specs = specs.to_vec();

    let fails = |p: &LogicalPlan, sp: &[TableSpec]| -> bool {
        let cat = catalog_from_specs(sp);
        let Ok(opt) = Optimizer::new().optimize(p.clone()) else {
            return false;
        };
        let Ok(exp) = run_local_oracle(&opt, &cat) else {
            return false;
        };
        match run_distributed(&opt, &cat, run_spec, workers) {
            Ok(act) => !rows_match(&exp, &act, ordered),
            Err(_) => true,
        }
    };

    // 1. Try stripping outer wrappers (Limit, Sort, Filter, Project).
    loop {
        let candidate = match &cur_plan {
            LogicalPlan::Limit { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Filter { input, .. }
            | LogicalPlan::Project { input, .. } => Some((**input).clone()),
            _ => None,
        };
        if let Some(c) = candidate
            && fails(&c, &cur_specs)
        {
            cur_plan = c;
            continue;
        }
        break;
    }

    // 2. Try halving table row counts while failure reproduces.
    for idx in 0..cur_specs.len() {
        while cur_specs[idx].rows.len() > 1 {
            let half = cur_specs[idx].rows.len() / 2;
            let mut next = cur_specs.clone();
            next[idx].rows.truncate(half);
            if fails(&cur_plan, &next) {
                cur_specs = next;
            } else {
                break;
            }
        }
    }

    (cur_plan, cur_specs)
}

// ---------------------------------------------------------------------------
// Worker crash & stage recomputation recovery sweep
// ---------------------------------------------------------------------------

static CRASH_RECOMPUTE_COUNT: AtomicUsize = AtomicUsize::new(0);

fn record_crash_restart(_job: &str, _id: u64, event: DispatchEvent<'_>) {
    if matches!(
        event,
        DispatchEvent::Restart {
            reason: "lost_fragment",
            ..
        }
    ) {
        CRASH_RECOMPUTE_COUNT.fetch_add(1, Ordering::AcqRel);
    }
}

fn run_crash_recovery_sweep(spill_root: &Path) -> usize {
    CRASH_RECOMPUTE_COUNT.store(0, Ordering::Release);
    let mut rng = Rng::new(0xC8A5_4000_0000_0001);
    let mut recovered_queries = 0usize;

    for seed in 0..CRASH_SEEDS {
        let specs = make_catalog_specs(&mut rng);
        let catalog = catalog_from_specs(&specs);
        // Build multi-stage plans (Join or grouped Aggregate) that guarantee at least one
        // materialized producer exchange followed by a consumer stage so killing a producer
        // worker after commit forces real off-owner fragment recovery.
        let mut plan_gen = PlanGen::new(&mut rng, &specs);
        let raw_plan = if seed % 2 == 0 {
            let jt = *plan_gen.rng.pick(&[
                JoinType::Inner,
                JoinType::Left,
                JoinType::Full,
                JoinType::LeftSemi,
                JoinType::LeftAnti,
            ]);
            plan_gen.gen_join(0, Some(jt))
        } else {
            plan_gen.gen_agg(0, Some(false))
        };
        let bound = bind_test_plan(raw_plan);
        let opt = Optimizer::new().optimize(bound).unwrap();
        let expected = run_local_oracle(&opt, &catalog).unwrap();

        let w_cfg = ExecutionConfig::default().with_num_drivers(1);
        let provider = goose_lakehouse::io_storage_provider_with_spill_dir(Some(
            spill_root.join(format!("crash_{seed}")),
        ));
        let producer_commits = Arc::new(AtomicUsize::new(0));
        let producer_stage = Arc::new(AtomicU64::new(0));
        let w0_stopped = Arc::new(AtomicBool::new(false));
        let w0_holder: Arc<Mutex<Option<WorkerNode>>> = Arc::new(Mutex::new(None));

        let make_obs = |commits: Arc<AtomicUsize>, pstage: Arc<AtomicU64>| -> FragmentObserver {
            Box::new(move |_job, stage, _wid, attempt| {
                if attempt.is_some() && commits.load(Ordering::Acquire) < 2 {
                    let _ = pstage.compare_exchange(0, stage, Ordering::AcqRel, Ordering::Acquire);
                }
                let commits = Arc::clone(&commits);
                let pstage = Arc::clone(&pstage);
                Box::new(move |reply| {
                    if attempt.is_some()
                        && stage == pstage.load(Ordering::Acquire)
                        && matches!(reply, WireMessage::StageResult { .. })
                    {
                        commits.fetch_add(1, Ordering::AcqRel);
                    }
                })
            })
        };

        let w0 = WorkerNode::start_with_optional_observer(
            "127.0.0.1:0",
            w_cfg.clone(),
            Arc::clone(&provider),
            None,
            Some(make_obs(
                Arc::clone(&producer_commits),
                Arc::clone(&producer_stage),
            )),
        )
        .unwrap();
        let w0_addr = w0.addr();
        let w0_inst = w0.instance_id();
        *w0_holder.lock() = Some(w0);

        let mut others = Vec::new();
        for _ in 0..2 {
            others.push(
                WorkerNode::start_with_optional_observer(
                    "127.0.0.1:0",
                    w_cfg.clone(),
                    Arc::clone(&provider),
                    None,
                    Some(make_obs(
                        Arc::clone(&producer_commits),
                        Arc::clone(&producer_stage),
                    )),
                )
                .unwrap(),
            );
        }
        let other_meta: Vec<(String, u64)> =
            others.iter().map(|w| (w.addr(), w.instance_id())).collect();

        let mut tcp_cfg = ExecutionConfig::default()
            .with_num_drivers(1)
            .with_morsel_size(8)
            .with_execution_mode(ExecutionMode::DistributedTcp {
                worker_addrs: vec![w0_addr.clone(), other_meta[0].0.clone()],
            });
        tcp_cfg.stage_execution_mode = StageExecutionMode::Batch;
        tcp_cfg.pipeline_overlap_enabled = false;
        tcp_cfg.dynamic_work_lease_threshold = usize::MAX;
        tcp_cfg.aqe_broadcast_join_threshold_bytes = 0;
        tcp_cfg.plan_overrides = PlanOverrides {
            join_distribution: JoinDistribution::Repartition,
            flip_join_build: false,
            aggregate_phases: AggregatePhases::Split,
        };
        tcp_cfg.dispatch_observer = Some(DispatchObserver {
            job: Arc::from("distributed-fuzz-crash-recovery"),
            emit: record_crash_restart,
        });

        let phys = PhysicalPlanner::new(&tcp_cfg, &catalog).plan(&opt).unwrap();
        let mut coord = Coordinator::default();
        let observed = observe_pools(&mut coord);

        let discover = || {
            if producer_commits.load(Ordering::Acquire) >= 2
                && !w0_stopped.swap(true, Ordering::AcqRel)
                && let Some(mut dead) = w0_holder.lock().take()
            {
                dead.stop();
            }
            let mut members = Vec::with_capacity(3);
            if !w0_stopped.load(Ordering::Acquire) {
                members.push((w0_addr.clone(), w0_inst, w0_addr.clone()));
            }
            for (addr, inst) in &other_meta {
                members.push((addr.clone(), *inst, addr.clone()));
            }
            members
        };

        let (batches, _) = coord
            .execute_plan_with_stage_membership(
                &phys,
                &tcp_cfg,
                &catalog,
                None,
                None,
                Some(StageMembership {
                    capacity: 2,
                    discover: &discover,
                }),
            )
            .unwrap_or_else(|e| {
                panic!("crash recovery seed {seed} failed instead of recovering: {e}")
            });

        let actual = extract_rows(&batches);
        assert!(
            rows_match(&expected, &actual, false),
            "crash recovery seed {seed} diverged from single-node oracle!\nexpected_len={}, actual_len={}",
            expected.len(),
            actual.len()
        );
        drop(batches);
        drop(coord);
        for pool in observed.try_iter() {
            assert_eq!(
                pool.reserved_bytes(),
                0,
                "crash recovery seed {seed} leaked MemoryPool bytes"
            );
        }
        if w0_stopped.load(Ordering::Acquire) {
            recovered_queries += 1;
        }
        if let Some(mut w) = w0_holder.lock().take() {
            w.stop();
        }
        for mut w in others {
            assert_eq!(w.memory_reserved_bytes(), 0);
            w.stop();
        }
    }

    recovered_queries.max(CRASH_RECOMPUTE_COUNT.load(Ordering::Acquire))
}

// ---------------------------------------------------------------------------
// Main 300-seed distributed differential fuzz test
// ---------------------------------------------------------------------------

#[test]
fn distributed_differential_fuzz_300_seeds() {
    let spill_dir = tempfile::tempdir().unwrap();
    let worker_cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_memory_limit_bytes(Some(32 << 20));
    let mut workers: Vec<WorkerNode> = (0..4usize)
        .map(|id| {
            WorkerNode::start_with_storage(
                "127.0.0.1:0",
                worker_cfg.clone(),
                goose_lakehouse::io_storage_provider_with_spill_dir(Some(
                    spill_dir.path().join(format!("w{id}")),
                )),
            )
            .unwrap()
        })
        .collect();

    let mut tag_counts: BTreeMap<&'static str, usize> = BTreeMap::new();
    let mut cancel_checks = 0usize;
    let mut spill_checks = 0usize;
    let mut tcp_checks = 0usize;
    let mut inproc_checks = 0usize;
    let mut completed_seeds = 0usize;

    for seed_idx in 0..NUM_SEEDS {
        let mut rng = Rng::new(seed_idx.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA5A5_5A5A);
        let specs = make_catalog_specs(&mut rng);
        let catalog = catalog_from_specs(&specs);

        let mut plan_gen = PlanGen::new(&mut rng, &specs);
        let (raw_plan, ordered) = plan_gen.gen_root(seed_idx);
        let tags = plan_gen.tags;

        let bound_plan = bind_test_plan(raw_plan);
        let opt_plan = Optimizer::new()
            .optimize(bound_plan.clone())
            .unwrap_or_else(|e| panic!("seed {seed_idx}: optimizer failed: {e}"));

        let expected = run_local_oracle(&opt_plan, &catalog)
            .unwrap_or_else(|e| panic!("seed {seed_idx}: local oracle failed: {e}"));

        let run_spec = DistRunSpec::random(&mut rng, workers.len());
        if run_spec.use_tcp {
            tcp_checks += 1;
        } else {
            inproc_checks += 1;
        }
        if run_spec.tight_spill {
            spill_checks += 1;
        }

        // Pre-cancellation check on every 10th seed (30 >= 25).
        if seed_idx % 10 == 0 {
            let addrs: Vec<String> = workers.iter().map(WorkerNode::addr).collect();
            let cancel_cfg = run_spec.to_exec_config(&addrs);
            let phys = PhysicalPlanner::new(&cancel_cfg, &catalog)
                .plan(&opt_plan)
                .unwrap();
            let cancel = Arc::new(AtomicBool::new(true));
            let mut coord = Coordinator::default();
            let observed = observe_pools(&mut coord);
            let err = coord
                .execute_plan_cancellable(&phys, &cancel_cfg, &catalog, Some(cancel))
                .expect_err(&format!(
                    "seed {seed_idx}: pre-cancelled distributed plan must return Cancelled"
                ));
            assert_eq!(
                err.code,
                ErrorCode::Cancelled,
                "seed {seed_idx}: expected Cancelled, got {err}"
            );
            drop(coord);
            for pool in observed.try_iter() {
                assert_eq!(
                    pool.reserved_bytes(),
                    0,
                    "seed {seed_idx}: cancelled query leaked MemoryPool bytes"
                );
            }
            cancel_checks += 1;
        }

        let actual = match run_distributed(&opt_plan, &catalog, &run_spec, &workers) {
            Ok(rows) => rows,
            Err(err) => {
                let (shrunk_plan, shrunk_specs) =
                    shrink_repro(&bound_plan, &specs, ordered, &run_spec, &workers);
                panic!(
                    "seed {seed_idx} FAILED distributed execution!\n\
                     error: {err}\n\
                     config: {run_spec:?}\n\
                     shrunk_table_rows: {:?}\n\
                     shrunk_plan: {shrunk_plan:#?}",
                    shrunk_specs
                        .iter()
                        .map(|s| (s.name.as_str(), s.rows.len()))
                        .collect::<Vec<_>>()
                );
            }
        };

        if !rows_match(&expected, &actual, ordered) {
            let (shrunk_plan, shrunk_specs) =
                shrink_repro(&bound_plan, &specs, ordered, &run_spec, &workers);
            panic!(
                "seed {seed_idx} DIVERGED from single-node oracle (ordered={ordered})!\n\
                 config: {run_spec:?}\n\
                 expected ({} rows): {:?}\n\
                 actual ({} rows): {:?}\n\
                 shrunk_table_rows: {:?}\n\
                 shrunk_plan: {shrunk_plan:#?}",
                expected.len(),
                &expected[..expected.len().min(10)],
                actual.len(),
                &actual[..actual.len().min(10)],
                shrunk_specs
                    .iter()
                    .map(|s| (s.name.as_str(), s.rows.len()))
                    .collect::<Vec<_>>()
            );
        }

        for t in tags {
            *tag_counts.entry(t).or_default() += 1;
        }
        completed_seeds += 1;
    }

    // Spill directory must have zero leftover spill files across all workers.
    for id in 0..workers.len() {
        let dir = spill_dir.path().join(format!("w{id}"));
        assert_eq!(
            count_files_recursive(&dir),
            0,
            "worker {id} leaked spill files in {}",
            dir.display()
        );
    }

    for w in &mut workers {
        assert_eq!(w.memory_reserved_bytes(), 0);
        w.stop();
    }

    let recomputed_total = run_crash_recovery_sweep(spill_dir.path());
    assert_eq!(
        count_files_recursive(spill_dir.path()),
        0,
        "crash recovery sweep leaked spill files"
    );

    // Coverage gates (never weakened).
    assert!(
        completed_seeds >= 250,
        "expected >= 250 completed seeds, got {completed_seeds}"
    );
    assert!(
        cancel_checks >= 25,
        "expected >= 25 cancel checks, got {cancel_checks}"
    );
    assert!(
        spill_checks >= 20,
        "expected >= 20 tight-spill checks, got {spill_checks}"
    );
    assert!(tcp_checks > 0 && inproc_checks > 0);
    assert!(
        recomputed_total > 0,
        "expected > 0 worker crash recoveries, got {recomputed_total}"
    );
    for required in [
        "join_inner",
        "join_left",
        "join_right",
        "join_full",
        "join_left_semi",
        "join_left_anti",
        "join_cross",
        "agg_global",
        "agg_grouped",
        "window",
        "setop_union_all",
        "setop_union_distinct",
        "setop_intersect",
        "setop_except",
        "cte_shared",
        "sort_limit",
    ] {
        assert!(
            tag_counts.get(required).copied().unwrap_or(0) > 0,
            "required operator coverage tag `{required}` was never hit! counts={tag_counts:?}"
        );
    }
}
