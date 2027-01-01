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

//! End-to-end semantic oracle, memory-pool/spill, and `--release` benchmark suite for Wave 3 D2b:
//! 1. Interval-overlap / multi-inequality join (`IEJoin` / `PiecewiseMergeJoin`).
//! 2. Pre-ordered streaming two-cursor `SortMergeJoin`.
//! 3. `O(1)`-memory streaming `OrderedAgg`.
//! 4. Multi-column small-domain direct-indexed `PerfectHashAggregate` (with lossless upgrade).

use std::collections::HashMap;
use std::sync::Arc;

use fastant::Instant;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::ExecutionProfile;
use goose_exec::ExecutionProfileNode;
use goose_exec::HashAggMode;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::ProfileOperatorKind;
use goose_exec::execute_physical_plan;
use goose_exec::execute_physical_plan_stream;
use goose_exec::planner::BuildSide;
use goose_io::DiskSpillRuntime;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::count_star;
use goose_test_kit::comparison::Comparison;
use goose_test_kit::comparison::FloatIdentity;
use goose_test_kit::comparison::compare_values;
use goose_vector::Bitmap;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

/// Deterministic splitmix64 PRNG for reproducible tests and benchmarks.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

fn collect_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let mut out = Vec::new();
    for batch in batches {
        for r in batch.active_indices() {
            out.push(batch.get_row(r));
        }
    }
    out
}

fn execute_streaming_rows(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> (Vec<Vec<ScalarValue>>, ExecutionProfile) {
    let mut stream = execute_physical_plan_stream(plan, ctx).unwrap();
    let mut rows = Vec::new();
    for batch_res in stream.by_ref() {
        let batch = batch_res.unwrap();
        for r in batch.active_indices() {
            rows.push(batch.get_row(r));
        }
    }
    let profile = stream.profile().expect("stream profile").clone();
    (rows, profile)
}

fn profile_node_has_operator(node: &ExecutionProfileNode, needle: &str) -> bool {
    node.operator.contains(needle)
        || node
            .children
            .iter()
            .any(|child| profile_node_has_operator(child, needle))
}

fn profile_has_operator(root: &Option<ExecutionProfileNode>, needle: &str) -> bool {
    root.as_ref()
        .is_some_and(|node| profile_node_has_operator(node, needle))
}

fn profile_op_name(root: &Option<ExecutionProfileNode>) -> &str {
    root.as_ref().map_or("<none>", |n| n.operator.as_str())
}

fn profile_wall_ms(root: &Option<ExecutionProfileNode>) -> f64 {
    root.as_ref()
        .map_or(0.0, |n| n.metrics.wall_time_ns as f64 / 1e6)
}

fn scan_plan(name: &str, schema: &Schema) -> PhysicalPlan {
    PhysicalPlan::Scan {
        spec: TableScanSpec::new(name, schema.clone()),
    }
}

fn bin_op(left: Expr, op: BinaryOp, right: Expr) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(left),
        op,
        right: Box::new(right),
        data_type: DataType::Boolean,
    }
}

fn agg_expr(func: AggFunc, arg: Option<Expr>, data_type: DataType) -> Expr {
    Expr::Aggregate {
        func,
        args: arg.into_iter().collect(),
        order_by: vec![],
        distinct: false,
        ignore_nulls: false,
        limit: None,
        filter: None,
        data_type,
    }
}

fn sort_rows_canonical(rows: &mut [Vec<ScalarValue>]) {
    rows.sort();
}

fn assert_multiset_exact(actual: &[Vec<ScalarValue>], expected: &[Vec<ScalarValue>], label: &str) {
    let mut got = actual.to_vec();
    let mut exp = expected.to_vec();
    sort_rows_canonical(&mut got);
    sort_rows_canonical(&mut exp);
    assert_eq!(
        got.len(),
        exp.len(),
        "{label}: row count mismatch (got {} vs expected {})",
        got.len(),
        exp.len()
    );
    for (idx, (g_row, e_row)) in got.iter().zip(exp.iter()).enumerate() {
        assert_eq!(g_row.len(), e_row.len(), "{label}: col count at row {idx}");
        for (ci, (gv, ev)) in g_row.iter().zip(e_row.iter()).enumerate() {
            compare_values(ev, gv, Comparison::Exact, FloatIdentity::Sql)
                .unwrap_or_else(|err| panic!("{label}: mismatch at row {idx} col {ci}: {err}"));
        }
    }
}

fn assert_multiset_float_rel(
    actual: &[Vec<ScalarValue>],
    expected: &[Vec<ScalarValue>],
    label: &str,
) {
    let mut got = actual.to_vec();
    let mut exp = expected.to_vec();
    sort_rows_canonical(&mut got);
    sort_rows_canonical(&mut exp);
    assert_eq!(
        got.len(),
        exp.len(),
        "{label}: row count mismatch (got {} vs expected {})",
        got.len(),
        exp.len()
    );
    for (idx, (g_row, e_row)) in got.iter().zip(exp.iter()).enumerate() {
        assert_eq!(g_row.len(), e_row.len(), "{label}: col count at row {idx}");
        for (ci, (gv, ev)) in g_row.iter().zip(e_row.iter()).enumerate() {
            let cmp = if matches!(ev.data_type(), DataType::Float32 | DataType::Float64) {
                Comparison::Relative {
                    max: 1e-9,
                    justification: "streaming ordered/perfect aggregate float reduction differs in rounding order from parallel hash aggregation",
                }
            } else {
                Comparison::Exact
            };
            compare_values(ev, gv, cmp, FloatIdentity::Sql)
                .unwrap_or_else(|err| panic!("{label}: mismatch at row {idx} col {ci}: {err}"));
        }
    }
}

/// MemoryTableSource wrapper exposing configurable `integer_bounds` (including adversarial
/// out-of-range bounds to verify lossless `PerfectHashAggregate` -> `HashAgg` upgrades).
struct BoundedMemoryTable {
    inner: MemoryTableSource,
    bounds: HashMap<String, (i128, i128)>,
}

impl BoundedMemoryTable {
    fn new(
        name: &str,
        schema: Schema,
        batches: Vec<RowVector>,
        bounds: HashMap<String, (i128, i128)>,
    ) -> Self {
        Self {
            inner: MemoryTableSource::new(name, schema, batches),
            bounds,
        }
    }
}

impl TableSource for BoundedMemoryTable {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema(&self) -> &Schema {
        self.inner.schema()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        self.inner.estimated_row_count()
    }

    fn integer_bounds(&self, column: &str) -> Option<(i128, i128)> {
        self.bounds.get(column).copied()
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.inner.plan_morsels(req)
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        self.inner.read_morsel(morsel, batch_size)
    }
}

// =============================================================================
// 1. IEJoin / PiecewiseMergeJoin Semantic Oracle + Spill Verification
// =============================================================================

fn ref_join(
    left_rows: &[Vec<ScalarValue>],
    right_rows: &[Vec<ScalarValue>],
    right_types: &[DataType],
    join_type: JoinType,
    matches_fn: impl Fn(&[ScalarValue], &[ScalarValue]) -> bool,
) -> Vec<Vec<ScalarValue>> {
    let mut out = Vec::new();
    let mut right_matched = vec![false; right_rows.len()];
    let left_types: Vec<DataType> = if let Some(first) = left_rows.first() {
        first.iter().map(ScalarValue::data_type).collect()
    } else {
        Vec::new()
    };

    for l in left_rows {
        let mut any = false;
        for (ri, r) in right_rows.iter().enumerate() {
            if matches_fn(l, r) {
                any = true;
                right_matched[ri] = true;
                if matches!(
                    join_type,
                    JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
                ) {
                    let mut row = l.clone();
                    row.extend(r.iter().cloned());
                    out.push(row);
                }
            }
        }
        match join_type {
            JoinType::Left | JoinType::Full if !any => {
                let mut row = l.clone();
                row.extend(right_types.iter().cloned().map(ScalarValue::Null));
                out.push(row);
            }
            JoinType::LeftSemi if any => out.push(l.clone()),
            JoinType::LeftAnti if !any => out.push(l.clone()),
            _ => {}
        }
    }
    if matches!(join_type, JoinType::Right | JoinType::Full) {
        for (ri, r) in right_rows.iter().enumerate() {
            if !right_matched[ri] {
                let mut row: Vec<ScalarValue> =
                    left_types.iter().cloned().map(ScalarValue::Null).collect();
                row.extend(r.iter().cloned());
                out.push(row);
            }
        }
    }
    out
}

#[test]
fn ie_join_two_inequalities_all_types_nulls_floats_and_join_types() {
    let mut rng = Rng::new(0xD2B0_0001);
    let left_schema = Schema::new(vec![
        Field::new("l_id", DataType::Int64, false),
        Field::new("l_tenant", DataType::Int32, true),
        Field::new("l_ts", DataType::Int64, true),
        Field::new("l_end", DataType::Int64, true),
        Field::new("l_f1", DataType::Float64, true),
        Field::new("l_f2", DataType::Float64, true),
    ])
    .with_global_ids();
    let right_schema = Schema::new(vec![
        Field::new("r_id", DataType::Int64, false),
        Field::new("r_tenant", DataType::Int32, true),
        Field::new("r_start", DataType::Int64, true),
        Field::new("r_end", DataType::Int64, true),
        Field::new("r_f1", DataType::Float64, true),
        Field::new("r_f2", DataType::Float64, true),
    ])
    .with_global_ids();

    let float_sample = |v: u64| -> ScalarValue {
        match v % 13 {
            0 => ScalarValue::Null(DataType::Float64),
            1 => ScalarValue::Float64(-0.0),
            2 => ScalarValue::Float64(0.0),
            3 => ScalarValue::Float64(f64::NAN),
            4 => ScalarValue::Float64(f64::NEG_INFINITY),
            5 => ScalarValue::Float64(f64::INFINITY),
            _ => ScalarValue::Float64(((v % 20) as i64 - 10) as f64 * 0.5),
        }
    };

    let mut l_batches = Vec::new();
    let mut lid = 0i64;
    for _ in 0..4 {
        let n = 60usize;
        let mut ids = Vec::with_capacity(n);
        let mut tenants = Vec::with_capacity(n);
        let mut ts = Vec::with_capacity(n);
        let mut ends = Vec::with_capacity(n);
        let mut f1 = Vec::with_capacity(n);
        let mut f2 = Vec::with_capacity(n);
        for _ in 0..n {
            let r = rng.next_u64();
            ids.push(ScalarValue::Int64(lid));
            lid += 1;
            tenants.push(if r.is_multiple_of(11) {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32((r % 5) as i32)
            });
            let start = if (r >> 8).is_multiple_of(10) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(((r >> 12) % 40) as i64)
            };
            let end = if (r >> 16).is_multiple_of(10) {
                ScalarValue::Null(DataType::Int64)
            } else {
                let s = match start {
                    ScalarValue::Int64(v) => v,
                    _ => 10,
                };
                ScalarValue::Int64(s + ((r >> 20) % 12) as i64)
            };
            ts.push(start);
            ends.push(end);
            f1.push(float_sample(r >> 24));
            f2.push(float_sample(r >> 32));
        }
        l_batches.push(
            RowVector::new(
                Arc::new(left_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                    Vector::from_scalars(&DataType::Int32, &tenants).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &ts).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &ends).unwrap(),
                    Vector::from_scalars(&DataType::Float64, &f1).unwrap(),
                    Vector::from_scalars(&DataType::Float64, &f2).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    let mut r_batches = Vec::new();
    let mut rid = 0i64;
    for _ in 0..4 {
        let n = 55usize;
        let mut ids = Vec::with_capacity(n);
        let mut tenants = Vec::with_capacity(n);
        let mut starts = Vec::with_capacity(n);
        let mut ends = Vec::with_capacity(n);
        let mut f1 = Vec::with_capacity(n);
        let mut f2 = Vec::with_capacity(n);
        for _ in 0..n {
            let r = rng.next_u64();
            ids.push(ScalarValue::Int64(rid));
            rid += 1;
            tenants.push(if r.is_multiple_of(9) {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32((r % 6) as i32)
            });
            let st = if (r >> 8).is_multiple_of(10) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(((r >> 12) % 38) as i64)
            };
            let en = if (r >> 16).is_multiple_of(10) {
                ScalarValue::Null(DataType::Int64)
            } else {
                let s = match st {
                    ScalarValue::Int64(v) => v,
                    _ => 10,
                };
                ScalarValue::Int64(s + ((r >> 20) % 10) as i64)
            };
            starts.push(st);
            ends.push(en);
            f1.push(float_sample(r >> 24));
            f2.push(float_sample(r >> 32));
        }
        r_batches.push(
            RowVector::new(
                Arc::new(right_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                    Vector::from_scalars(&DataType::Int32, &tenants).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &starts).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &ends).unwrap(),
                    Vector::from_scalars(&DataType::Float64, &f1).unwrap(),
                    Vector::from_scalars(&DataType::Float64, &f2).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    let left_rows = collect_rows(&l_batches);
    let right_rows = collect_rows(&r_batches);
    let right_types: Vec<DataType> = right_schema
        .fields
        .iter()
        .map(|f| f.data_type.clone())
        .collect();
    let mut joined_fields = left_schema.fields.clone();
    joined_fields.extend(right_schema.fields.iter().cloned());
    let joined_schema = Schema::new(joined_fields.into_vec());

    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "left_t".to_owned(),
            Arc::new(MemoryTableSource::new(
                "left_t",
                left_schema.clone(),
                l_batches,
            )) as Arc<dyn TableSource>,
        ),
        (
            "right_t".to_owned(),
            Arc::new(MemoryTableSource::new(
                "right_t",
                right_schema.clone(),
                r_batches,
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(32);

    // Case A: `l_ts BETWEEN r_start AND r_end` across Inner / Left / LeftSemi / LeftAnti.
    let between_filter = Expr::Between {
        expr: Box::new(col_ref(left_schema.field(2))),
        negated: false,
        low: Box::new(col_ref(right_schema.field(2))),
        high: Box::new(col_ref(right_schema.field(3))),
    };
    for join_type in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ] {
        let out_schema = match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => left_schema.clone(),
            _ => joined_schema.clone(),
        };
        let plan = PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(scan_plan("left_t", &left_schema)),
            right: Box::new(scan_plan("right_t", &right_schema)),
            join_type,
            on: vec![],
            null_equals_null: vec![],
            filter: Some(between_filter.clone()),
            schema: out_schema,
            output_projection: None,
        };
        let (out, prof) =
            execute_physical_plan(&plan, &ExecutionContext::local(&cfg, &catalog)).unwrap();
        assert!(
            profile_has_operator(&prof.root, "RangeJoinExec"),
            "expected RangeJoinExec for BETWEEN {join_type}, got {:?}",
            profile_op_name(&prof.root)
        );
        let expected = ref_join(&left_rows, &right_rows, &right_types, join_type, |l, r| {
            l[2].sql_partial_cmp(&r[2]).is_some_and(|o| o.is_ge())
                && l[2].sql_partial_cmp(&r[3]).is_some_and(|o| o.is_le())
        });
        assert_multiset_exact(
            &collect_rows(&out),
            &expected,
            &format!("BETWEEN {join_type}"),
        );
    }

    // Case B: Float strict `<` AND `>` with `-0.0`, `NaN`, `inf`, NULLs + residual predicate.
    let float_filter = bin_op(
        bin_op(
            bin_op(
                col_ref(left_schema.field(4)),
                BinaryOp::Lt,
                col_ref(right_schema.field(4)),
            ),
            BinaryOp::And,
            bin_op(
                col_ref(left_schema.field(5)),
                BinaryOp::Gt,
                col_ref(right_schema.field(5)),
            ),
        ),
        BinaryOp::And,
        bin_op(
            col_ref(left_schema.field(0)),
            BinaryOp::NotEq,
            col_ref(right_schema.field(0)),
        ),
    );
    for join_type in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ] {
        let out_schema = match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => left_schema.clone(),
            _ => joined_schema.clone(),
        };
        let plan = PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(scan_plan("left_t", &left_schema)),
            right: Box::new(scan_plan("right_t", &right_schema)),
            join_type,
            on: vec![],
            null_equals_null: vec![],
            filter: Some(float_filter.clone()),
            schema: out_schema,
            output_projection: None,
        };
        let (out, prof) =
            execute_physical_plan(&plan, &ExecutionContext::local(&cfg, &catalog)).unwrap();
        assert!(profile_has_operator(&prof.root, "RangeJoinExec"));
        let expected = ref_join(&left_rows, &right_rows, &right_types, join_type, |l, r| {
            l[4].sql_partial_cmp(&r[4]).is_some_and(|o| o.is_lt())
                && l[5].sql_partial_cmp(&r[5]).is_some_and(|o| o.is_gt())
                && l[0] != r[0]
        });
        assert_multiset_exact(
            &collect_rows(&out),
            &expected,
            &format!("Float strict+residual {join_type}"),
        );
    }

    // Case C: Equi-partitioned interval overlap:
    // `l_tenant = r_tenant AND l_ts <= r_end AND l_end >= r_start`.
    let overlap_filter = bin_op(
        bin_op(
            col_ref(left_schema.field(2)),
            BinaryOp::LtEq,
            col_ref(right_schema.field(3)),
        ),
        BinaryOp::And,
        bin_op(
            col_ref(left_schema.field(3)),
            BinaryOp::GtEq,
            col_ref(right_schema.field(2)),
        ),
    );
    for join_type in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ] {
        let out_schema = match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => left_schema.clone(),
            _ => joined_schema.clone(),
        };
        let plan = PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(scan_plan("left_t", &left_schema)),
            right: Box::new(scan_plan("right_t", &right_schema)),
            join_type,
            on: vec![(
                col_ref(left_schema.field(1)),
                col_ref(right_schema.field(1)),
            )],
            null_equals_null: vec![false],
            filter: Some(overlap_filter.clone()),
            schema: out_schema,
            output_projection: None,
        };
        let (out, prof) =
            execute_physical_plan(&plan, &ExecutionContext::local(&cfg, &catalog)).unwrap();
        assert!(profile_has_operator(&prof.root, "IEJoinExec"));
        let expected = ref_join(&left_rows, &right_rows, &right_types, join_type, |l, r| {
            !l[1].is_null()
                && l[1] == r[1]
                && l[2].sql_partial_cmp(&r[3]).is_some_and(|o| o.is_le())
                && l[3].sql_partial_cmp(&r[2]).is_some_and(|o| o.is_ge())
        });
        assert_multiset_exact(
            &collect_rows(&out),
            &expected,
            &format!("Equi+Overlap {join_type}"),
        );
    }
}

#[test]
fn ie_join_tight_memory_pool_piecewise_and_spill_matches_exact() {
    let mut rng = Rng::new(0xD2B0_0002);
    let left_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("pad", DataType::Utf8, false),
    ])
    .with_global_ids();
    let right_schema = Schema::new(vec![
        Field::new("rid", DataType::Int64, false),
        Field::new("s", DataType::Int64, false),
        Field::new("e", DataType::Int64, false),
        Field::new("rpad", DataType::Utf8, false),
    ])
    .with_global_ids();

    let mut l_batches = Vec::new();
    let mut r_batches = Vec::new();
    for bi in 0..8 {
        let mut ids = Vec::with_capacity(64);
        let mut ts = Vec::with_capacity(64);
        let mut pads = Vec::with_capacity(64);
        let mut rids = Vec::with_capacity(64);
        let mut ss = Vec::with_capacity(64);
        let mut es = Vec::with_capacity(64);
        let mut rpads = Vec::with_capacity(64);
        for ri in 0..64 {
            let r = rng.next_u64();
            let id = (bi * 64 + ri) as i64;
            ids.push(ScalarValue::Int64(id));
            ts.push(ScalarValue::Int64((r % 1_000) as i64));
            pads.push(ScalarValue::Utf8(format!("l_{id:04}_{}", "a".repeat(256))));
            rids.push(ScalarValue::Int64(id));
            let s = ((r >> 16) % 980) as i64;
            ss.push(ScalarValue::Int64(s));
            es.push(ScalarValue::Int64(s + 8));
            rpads.push(ScalarValue::Utf8(format!("r_{id:04}_{}", "b".repeat(256))));
        }
        l_batches.push(
            RowVector::new(
                Arc::new(left_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &ts).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &pads).unwrap(),
                ],
            )
            .unwrap(),
        );
        r_batches.push(
            RowVector::new(
                Arc::new(right_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &rids).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &ss).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &es).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &rpads).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    let left_rows = collect_rows(&l_batches);
    let right_rows = collect_rows(&r_batches);
    let big_l = RowVector::concat(Arc::new(left_schema.clone()), &l_batches)
        .unwrap()
        .into_compact();
    let r_batches_for_big = r_batches[..2].to_vec();
    let right_rows_small = collect_rows(&r_batches_for_big);
    let right_types: Vec<DataType> = right_schema
        .fields
        .iter()
        .map(|f| f.data_type.clone())
        .collect();
    let mut joined_fields = left_schema.fields.clone();
    joined_fields.extend(right_schema.fields.iter().cloned());
    let joined_schema = Schema::new(joined_fields.into_vec());

    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "l_big".to_owned(),
            Arc::new(MemoryTableSource::new(
                "l_big",
                left_schema.clone(),
                l_batches,
            )) as Arc<dyn TableSource>,
        ),
        (
            "r_big".to_owned(),
            Arc::new(MemoryTableSource::new(
                "r_big",
                right_schema.clone(),
                r_batches,
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let filter = Expr::Between {
        expr: Box::new(col_ref(left_schema.field(1))),
        negated: false,
        low: Box::new(col_ref(right_schema.field(1))),
        high: Box::new(col_ref(right_schema.field(2))),
    };

    for join_type in [JoinType::Inner, JoinType::Left, JoinType::LeftAnti] {
        let dir = tempfile::tempdir().unwrap();
        let spill: Arc<dyn SpillRuntime> =
            Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));
        let pool = MemoryPool::new(512 * 1024);
        let cfg = ExecutionConfig::default()
            .with_num_drivers(1)
            .with_batch_size(64);
        let ctx = ExecutionContext::local(&cfg, &catalog)
            .with_memory_pool(Arc::clone(&pool))
            .with_spill_runtime(Arc::clone(&spill));
        let out_schema = match join_type {
            JoinType::LeftAnti => left_schema.clone(),
            _ => joined_schema.clone(),
        };
        let plan = PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(scan_plan("l_big", &left_schema)),
            right: Box::new(scan_plan("r_big", &right_schema)),
            join_type,
            on: vec![],
            null_equals_null: vec![],
            filter: Some(filter.clone()),
            schema: out_schema,
            output_projection: None,
        };
        let (actual_rows, prof) = execute_streaming_rows(&plan, &ctx);
        assert!(profile_has_operator(&prof.root, "IEJoinExec"));
        let expected = ref_join(&left_rows, &right_rows, &right_types, join_type, |l, r| {
            l[1] >= r[1] && l[1] <= r[2]
        });
        assert_multiset_exact(
            &actual_rows,
            &expected,
            &format!("Spill IEJoin {join_type}"),
        );
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        drop(spill);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    // Tighter pool (< total 2-side payload) proves PreparedSide + replay reservations force
    // piecewise spill while keeping peak <= limit and releasing 100% of reserved bytes.
    let dir = tempfile::tempdir().unwrap();
    let spill: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));
    let pool = MemoryPool::new(192 * 1024);
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(64);
    let ctx = ExecutionContext::local(&cfg, &catalog)
        .with_memory_pool(Arc::clone(&pool))
        .with_spill_runtime(Arc::clone(&spill));
    let plan = PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        left: Box::new(scan_plan("l_big", &left_schema)),
        right: Box::new(scan_plan("r_big", &right_schema)),
        join_type: JoinType::Inner,
        on: vec![],
        null_equals_null: vec![],
        filter: Some(filter),
        schema: joined_schema,
        output_projection: None,
    };
    let (actual_rows, prof) = execute_streaming_rows(&plan, &ctx);
    assert!(profile_has_operator(&prof.root, "IEJoinExec"));
    let expected = ref_join(
        &left_rows,
        &right_rows,
        &right_types,
        JoinType::Inner,
        |l, r| l[1] >= r[1] && l[1] <= r[2],
    );
    assert_multiset_exact(&actual_rows, &expected, "Tight 192KiB Spill IEJoin Inner");
    assert!(
        spill.bytes_spilled() > 0,
        "expected tight 192 KiB pool to trigger IEJoin spill"
    );
    assert!(pool.peak_bytes() <= pool.limit_bytes());
    drop(spill);
    assert_eq!(pool.reserved_bytes(), 0);

    // Single batch exceeding `pool_limit / 2` (~155 KiB batch in a 288 KiB pool):
    // SharedSlabs deduplicates parent slabs on slice so the first piece never double-charges
    // Two large left batches (> pool/2 each) paired with multi-piece right (`more_r == true`)
    // under a 256 KiB pool: proves `PreparedSide::into_batch` releases `l_first._charge` before
    // spilling/loading the next batch and avoids cross-batch concat OOM.
    let big_l_bytes = big_l.approx_memory_bytes();
    let big_l2 = big_l.clone();
    let mut two_big_left_rows = left_rows.clone();
    two_big_left_rows.extend(left_rows.iter().cloned());
    let two_big_catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "l_big".to_owned(),
            Arc::new(MemoryTableSource::new(
                "l_big",
                left_schema.clone(),
                vec![big_l, big_l2],
            )) as Arc<dyn TableSource>,
        ),
        (
            "r_big".to_owned(),
            Arc::new(MemoryTableSource::new(
                "r_big",
                right_schema.clone(),
                r_batches_for_big.clone(),
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let dir = tempfile::tempdir().unwrap();
    let spill: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));
    let pool = MemoryPool::new(256 * 1024);
    assert!(
        big_l_bytes > pool.limit_bytes() / 2,
        "test requires a single input batch ({big_l_bytes} B) exceeding pool_limit / 2 ({} B)",
        pool.limit_bytes() / 2
    );
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(64);
    let ctx = ExecutionContext::local(&cfg, &two_big_catalog)
        .with_memory_pool(Arc::clone(&pool))
        .with_spill_runtime(Arc::clone(&spill));
    let (actual_rows, prof) = execute_streaming_rows(&plan, &ctx);
    assert!(profile_has_operator(&prof.root, "IEJoinExec"));
    let expected_two_big = ref_join(
        &two_big_left_rows,
        &right_rows_small,
        &right_types,
        JoinType::Inner,
        |l, r| l[1] >= r[1] && l[1] <= r[2],
    );
    assert_multiset_exact(
        &actual_rows,
        &expected_two_big,
        "Two large-batch (>pool/2) + multi-piece right 256KiB Spill IEJoin Inner",
    );
    assert!(pool.peak_bytes() <= pool.limit_bytes());
    drop(spill);
    assert_eq!(pool.reserved_bytes(), 0);

    // Equi + inequality (`has_equi == true`) where one equi-group spans multiple batches under a
    // tight 192 KiB pool: proves zero lookahead / zero cross-batch concat OOM and exact Fast==Slow.
    let eq_left_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, true),
        Field::new("lts", DataType::Int64, false),
        Field::new("lpad", DataType::Utf8, false),
    ])
    .with_global_ids();
    let eq_right_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, true),
        Field::new("rs", DataType::Int64, false),
        Field::new("re", DataType::Int64, false),
        Field::new("rpad", DataType::Utf8, false),
    ])
    .with_global_ids();
    let mut eq_l_batches = Vec::new();
    let mut eq_r_batches = Vec::new();
    for bi in 0..5 {
        let mut lks = Vec::with_capacity(48);
        let mut lts = Vec::with_capacity(48);
        let mut lpads = Vec::with_capacity(48);
        let mut rks = Vec::with_capacity(48);
        let mut rss = Vec::with_capacity(48);
        let mut res = Vec::with_capacity(48);
        let mut rpads = Vec::with_capacity(48);
        for ri in 0..48 {
            let id = (bi * 48 + ri) as i64;
            // Put batches 0..3 into the SAME equi-group (k=1), batch 4 into k=2 + NULLs.
            let lk = if bi < 4 {
                ScalarValue::Int64(1)
            } else if ri % 5 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(2)
            };
            let rk = if bi < 3 {
                ScalarValue::Int64(1)
            } else if ri % 7 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(2)
            };
            lks.push(lk);
            lts.push(ScalarValue::Int64((id * 37) % 400));
            lpads.push(ScalarValue::Utf8(format!("el_{id:04}_{}", "x".repeat(320))));
            rks.push(rk);
            let s = (id * 29) % 390;
            rss.push(ScalarValue::Int64(s));
            res.push(ScalarValue::Int64(s + 10));
            rpads.push(ScalarValue::Utf8(format!("er_{id:04}_{}", "y".repeat(320))));
        }
        eq_l_batches.push(
            RowVector::new(
                Arc::new(eq_left_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &lks).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &lts).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &lpads).unwrap(),
                ],
            )
            .unwrap(),
        );
        eq_r_batches.push(
            RowVector::new(
                Arc::new(eq_right_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &rks).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &rss).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &res).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &rpads).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    let eq_l_rows = collect_rows(&eq_l_batches);
    let eq_r_rows = collect_rows(&eq_r_batches);
    let eq_r_types: Vec<DataType> = eq_right_schema
        .fields
        .iter()
        .map(|f| f.data_type.clone())
        .collect();
    let mut eq_joined_fields = eq_left_schema.fields.clone();
    eq_joined_fields.extend(eq_right_schema.fields.iter().cloned());
    let eq_joined_schema = Schema::new(eq_joined_fields.into_vec());
    let eq_catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "eq_l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "eq_l",
                eq_left_schema.clone(),
                eq_l_batches,
            )) as Arc<dyn TableSource>,
        ),
        (
            "eq_r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "eq_r",
                eq_right_schema.clone(),
                eq_r_batches,
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let eq_filter = Expr::Between {
        expr: Box::new(col_ref(eq_left_schema.field(1))),
        negated: false,
        low: Box::new(col_ref(eq_right_schema.field(1))),
        high: Box::new(col_ref(eq_right_schema.field(2))),
    };
    for join_type in [JoinType::Inner, JoinType::Left] {
        let dir = tempfile::tempdir().unwrap();
        let spill: Arc<dyn SpillRuntime> =
            Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));
        let pool = MemoryPool::new(192 * 1024);
        let cfg = ExecutionConfig::default()
            .with_num_drivers(1)
            .with_batch_size(48);
        let ctx = ExecutionContext::local(&cfg, &eq_catalog)
            .with_memory_pool(Arc::clone(&pool))
            .with_spill_runtime(Arc::clone(&spill));
        let eq_plan = PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(scan_plan("eq_l", &eq_left_schema)),
            right: Box::new(scan_plan("eq_r", &eq_right_schema)),
            join_type,
            on: vec![(
                col_ref(eq_left_schema.field(0)),
                col_ref(eq_right_schema.field(0)),
            )],
            null_equals_null: vec![false],
            filter: Some(eq_filter.clone()),
            schema: eq_joined_schema.clone(),
            output_projection: None,
        };
        let (actual_rows, prof) = execute_streaming_rows(&eq_plan, &ctx);
        assert!(profile_has_operator(&prof.root, "IEJoinExec"));
        let expected_eq = ref_join(&eq_l_rows, &eq_r_rows, &eq_r_types, join_type, |l, r| {
            !l[0].is_null() && l[0] == r[0] && l[1] >= r[1] && l[1] <= r[2]
        });
        assert_multiset_exact(
            &actual_rows,
            &expected_eq,
            &format!("Equi + Ineq multi-batch tight 192KiB Spill IEJoin {join_type}"),
        );
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        drop(spill);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

// =============================================================================
// 2. SortMergeJoin Semantic Oracle + Multi-Key Nulls + Many-to-Many Spill
// =============================================================================

#[test]
fn sort_merge_join_all_six_types_multi_col_nulls_and_many_to_many_spill() {
    let mut rng = Rng::new(0xD2B0_0003);
    let left_schema = Schema::new(vec![
        Field::new("lk0", DataType::Int64, true),
        Field::new("lk1", DataType::Utf8, true),
        Field::new("lval", DataType::Int64, false),
    ])
    .with_global_ids();
    let right_schema = Schema::new(vec![
        Field::new("rk0", DataType::Int64, true),
        Field::new("rk1", DataType::Utf8, true),
        Field::new("rval", DataType::Int64, false),
    ])
    .with_global_ids();

    let make_side = |schema: &Schema, rng: &mut Rng, n_batches: usize, per: usize| {
        let mut batches = Vec::with_capacity(n_batches);
        let mut val = 0i64;
        for _ in 0..n_batches {
            let mut k0 = Vec::with_capacity(per);
            let mut k1 = Vec::with_capacity(per);
            let mut vs = Vec::with_capacity(per);
            for _ in 0..per {
                let r = rng.next_u64();
                // Skew hot key (0, "hot") heavily to force cross-batch many-to-many groups!
                if r.is_multiple_of(7) {
                    k0.push(ScalarValue::Int64(0));
                    k1.push(ScalarValue::Utf8("hot".to_owned()));
                } else {
                    k0.push(if r.is_multiple_of(11) {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64(((r >> 4) % 15) as i64)
                    });
                    k1.push(if (r >> 8).is_multiple_of(9) {
                        ScalarValue::Null(DataType::Utf8)
                    } else {
                        ScalarValue::Utf8(format!("k{}", (r >> 12) % 4))
                    });
                }
                vs.push(ScalarValue::Int64(val));
                val += 1;
            }
            batches.push(
                RowVector::new(
                    Arc::new(schema.clone()),
                    vec![
                        Vector::from_scalars(&DataType::Int64, &k0).unwrap(),
                        Vector::from_scalars(&DataType::Utf8, &k1).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
                    ],
                )
                .unwrap(),
            );
        }
        batches
    };

    let l_batches = make_side(&left_schema, &mut rng, 4, 48);
    let r_batches = make_side(&right_schema, &mut rng, 4, 48);
    let left_rows = collect_rows(&l_batches);
    let right_rows = collect_rows(&r_batches);
    let right_types: Vec<DataType> = right_schema
        .fields
        .iter()
        .map(|f| f.data_type.clone())
        .collect();
    let mut joined_fields = left_schema.fields.clone();
    joined_fields.extend(right_schema.fields.iter().cloned());
    let joined_schema = Schema::new(joined_fields.into_vec());

    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "smj_l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "smj_l",
                left_schema.clone(),
                l_batches,
            )) as Arc<dyn TableSource>,
        ),
        (
            "smj_r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "smj_r",
                right_schema.clone(),
                r_batches,
            )) as Arc<dyn TableSource>,
        ),
    ]);

    // Test both standard `=` and `IS NOT DISTINCT FROM` (`null_equals_null = [true, false]`),
    // both without and with residual predicate, and with a permuted sort order `(k1 DESC NF, k0 ASC
    // NL)`.
    let order_l = vec![
        SortExpr::new(col_ref(left_schema.field(1)), false, true),
        SortExpr::new(col_ref(left_schema.field(0)), true, false),
    ];
    let order_r = vec![
        SortExpr::new(col_ref(right_schema.field(1)), false, true),
        SortExpr::new(col_ref(right_schema.field(0)), true, false),
    ];

    for (null_eq, with_residual) in [
        (vec![false, false], false),
        (vec![true, false], false),
        (vec![false, false], true),
    ] {
        let residual = with_residual.then(|| {
            bin_op(
                Expr::BinaryExpr {
                    left: Box::new(col_ref(left_schema.field(2))),
                    op: BinaryOp::Add,
                    right: Box::new(col_ref(right_schema.field(2))),
                    data_type: DataType::Int64,
                },
                BinaryOp::Gt,
                Expr::Literal(ScalarValue::Int64(150)),
            )
        });
        for join_type in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let spill: Arc<dyn SpillRuntime> =
                Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));
            let pool = MemoryPool::new(256 * 1024);
            let cfg = ExecutionConfig::default()
                .with_num_drivers(1)
                .with_batch_size(32);
            let ctx = ExecutionContext::local(&cfg, &catalog)
                .with_memory_pool(Arc::clone(&pool))
                .with_spill_runtime(Arc::clone(&spill));
            let out_schema = match join_type {
                JoinType::LeftSemi | JoinType::LeftAnti => left_schema.clone(),
                _ => joined_schema.clone(),
            };
            let plan = PhysicalPlan::HashJoin {
                build_side: BuildSide::Right,
                left: Box::new(PhysicalPlan::Sort {
                    input: Box::new(scan_plan("smj_l", &left_schema)),
                    exprs: order_l.clone(),
                }),
                right: Box::new(PhysicalPlan::Sort {
                    input: Box::new(scan_plan("smj_r", &right_schema)),
                    exprs: order_r.clone(),
                }),
                join_type,
                on: vec![
                    (
                        col_ref(left_schema.field(0)),
                        col_ref(right_schema.field(0)),
                    ),
                    (
                        col_ref(left_schema.field(1)),
                        col_ref(right_schema.field(1)),
                    ),
                ],
                null_equals_null: null_eq.clone(),
                filter: residual.clone(),
                schema: out_schema,
                output_projection: None,
            };
            let (actual_rows, prof) = execute_streaming_rows(&plan, &ctx);
            assert!(
                profile_has_operator(&prof.root, "SortMergeJoinExec"),
                "expected SortMergeJoinExec for {join_type}, got {:?}",
                profile_op_name(&prof.root)
            );
            let expected = ref_join(&left_rows, &right_rows, &right_types, join_type, |l, r| {
                let k0_ok = if null_eq[0] {
                    l[0] == r[0]
                } else {
                    !l[0].is_null() && l[0] == r[0]
                };
                let k1_ok = !l[1].is_null() && l[1] == r[1];
                let res_ok = if with_residual {
                    match (&l[2], &r[2]) {
                        (ScalarValue::Int64(lv), ScalarValue::Int64(rv)) => lv + rv > 150,
                        _ => false,
                    }
                } else {
                    true
                };
                k0_ok && k1_ok && res_ok
            });
            assert_multiset_exact(
                &actual_rows,
                &expected,
                &format!("SMJ {join_type} null_eq={null_eq:?} res={with_residual}"),
            );
            let limited = PhysicalPlan::Limit {
                input: Box::new(plan),
                skip: 0,
                fetch: Some(3),
            };
            let (prefix, profile) = execute_streaming_rows(&limited, &ctx);
            assert_eq!(prefix, actual_rows[..3]);
            let join = &profile.root.as_ref().unwrap().children[0];
            assert_eq!(join.kind, ProfileOperatorKind::SortMergeJoin);
            assert!(join.metrics.rows_in < prof.root.as_ref().unwrap().metrics.rows_in);
            assert!(join.metrics.rows_out <= 32);
            assert!(pool.peak_bytes() <= pool.limit_bytes());
            drop(spill);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }
}

#[test]
fn sort_merge_join_declines_incompatible_order_cleanly() {
    let l_schema = Schema::new(vec![Field::new("lk", DataType::Int64, true)]).with_global_ids();
    let r_schema = Schema::new(vec![Field::new("rk", DataType::Int64, true)]).with_global_ids();
    let l_batch = RowVector::new(
        Arc::new(l_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Null(DataType::Int64),
                    ScalarValue::Int64(2),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let r_batch = RowVector::new(
        Arc::new(r_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(2), ScalarValue::Int64(1)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "incompat_l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "incompat_l",
                l_schema.clone(),
                vec![l_batch],
            )) as Arc<dyn TableSource>,
        ),
        (
            "incompat_r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "incompat_r",
                r_schema.clone(),
                vec![r_batch],
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let mut fields = l_schema.fields.clone();
    fields.extend(r_schema.fields.iter().cloned());
    let out_schema = Schema::new(fields.into_vec());
    // Left is ASC NULLS LAST, Right is DESC NULLS LAST -> incompatible -> must stay on HashJoin!
    let plan = PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        left: Box::new(PhysicalPlan::Sort {
            input: Box::new(scan_plan("incompat_l", &l_schema)),
            exprs: vec![SortExpr::new(col_ref(l_schema.field(0)), true, false)],
        }),
        right: Box::new(PhysicalPlan::Sort {
            input: Box::new(scan_plan("incompat_r", &r_schema)),
            exprs: vec![SortExpr::new(col_ref(r_schema.field(0)), false, false)],
        }),
        join_type: JoinType::Inner,
        on: vec![(col_ref(l_schema.field(0)), col_ref(r_schema.field(0)))],
        null_equals_null: vec![false],
        filter: None,
        schema: out_schema,
        output_projection: None,
    };
    let cfg = ExecutionConfig::default().with_num_drivers(1);
    let (out, prof) =
        execute_physical_plan(&plan, &ExecutionContext::local(&cfg, &catalog)).unwrap();
    assert!(!profile_has_operator(&prof.root, "SortMergeJoinExec"));
    assert_multiset_exact(
        &collect_rows(&out),
        &[
            vec![ScalarValue::Int64(1), ScalarValue::Int64(1)],
            vec![ScalarValue::Int64(2), ScalarValue::Int64(2)],
        ],
        "incompatible order fallback",
    );
}

// =============================================================================
// 3. Streaming O(1)-Memory OrderedAgg Verification
// =============================================================================

#[test]
fn ordered_agg_accounts_for_wide_state_and_releases_on_denial() {
    let key = Field::new("k", DataType::Int64, false);
    let schema = Schema::new(vec![key.clone()]).with_global_ids();
    let group = col_ref(schema.field(0));
    let width = 128;
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Sort {
            input: Box::new(PhysicalPlan::Values {
                schema,
                rows: vec![vec![ScalarValue::Int64(1)]; 2],
            }),
            exprs: vec![SortExpr::new(group.clone(), true, false)],
        }),
        group_exprs: vec![group],
        aggr_exprs: vec![count_star(); width],
        mode: HashAggMode::Single,
        schema: Schema::new(
            std::iter::once(key)
                .chain((0..width).map(|i| Field::new(format!("n{i}"), DataType::Int64, false)))
                .collect(),
        ),
        default_groups: vec![],
        default_key_positions: vec![],
    };
    let catalog = HashMap::new();
    let cfg = ExecutionConfig::default().with_batch_size(128);
    for limit in [96 * 1024, 1 << 20] {
        let pool = MemoryPool::new(limit);
        let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(pool.clone());
        let result = execute_physical_plan(&plan, &ctx);
        assert_eq!(pool.reserved_bytes(), 0);
        if limit == 96 * 1024 {
            let error = result.expect_err("aggregate state must exceed the pool");
            assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
            assert!(error.to_string().contains("OrderedAggState"), "{error}");
        } else {
            let (rows, profile) = result.unwrap();
            assert!(profile_has_operator(&profile.root, "OrderedAggExec"));
            assert_eq!(collect_rows(&rows)[0][width], ScalarValue::Int64(2));
        }
    }
}

#[test]
fn ordered_agg_streaming_o1_memory_permutation_nulls_and_floats() {
    let mut rng = Rng::new(0xD2B0_0004);
    let schema = Schema::new(vec![
        Field::new("g_a", DataType::Int64, true),
        Field::new("g_b", DataType::Float64, true),
        Field::new("extra", DataType::Int32, false),
        Field::new("val", DataType::Float64, true),
    ])
    .with_global_ids();

    let mut batches = Vec::new();
    for _ in 0..8 {
        let n = 512usize;
        let mut ga = Vec::with_capacity(n);
        let mut gb = Vec::with_capacity(n);
        let mut extra = Vec::with_capacity(n);
        let mut val = Vec::with_capacity(n);
        for _ in 0..n {
            let r = rng.next_u64();
            ga.push(if r.is_multiple_of(23) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((r % 400) as i64)
            });
            gb.push(match (r >> 10) % 7 {
                0 => ScalarValue::Null(DataType::Float64),
                1 => ScalarValue::Float64(-0.0),
                2 => ScalarValue::Float64(0.0),
                3 => ScalarValue::Float64(f64::NAN),
                k => ScalarValue::Float64(k as f64),
            });
            extra.push(ScalarValue::Int32((r >> 20) as i32));
            val.push(if (r >> 30).is_multiple_of(13) {
                ScalarValue::Null(DataType::Float64)
            } else {
                ScalarValue::Float64(((r >> 32) % 1000) as f64 * 0.25)
            });
        }
        batches.push(
            RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ga).unwrap(),
                    Vector::from_scalars(&DataType::Float64, &gb).unwrap(),
                    Vector::from_scalars(&DataType::Int32, &extra).unwrap(),
                    Vector::from_scalars(&DataType::Float64, &val).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "ord_agg_t".to_owned(),
        Arc::new(MemoryTableSource::new("ord_agg_t", schema.clone(), batches))
            as Arc<dyn TableSource>,
    )]);
    let out_schema = Schema::new(vec![
        Field::new("g_a", DataType::Int64, true),
        Field::new("g_b", DataType::Float64, true),
        Field::new("cnt", DataType::Int64, false),
        Field::new("s", DataType::Float64, true),
        Field::new("mn", DataType::Float64, true),
        Field::new("mx", DataType::Float64, true),
    ]);
    let group_exprs = vec![col_ref(schema.field(0)), col_ref(schema.field(1))];
    let aggr_exprs = vec![
        count_star(),
        agg_expr(
            AggFunc::Sum,
            Some(col_ref(schema.field(3))),
            DataType::Float64,
        ),
        agg_expr(
            AggFunc::Min,
            Some(col_ref(schema.field(3))),
            DataType::Float64,
        ),
        agg_expr(
            AggFunc::Max,
            Some(col_ref(schema.field(3))),
            DataType::Float64,
        ),
    ];

    // Upstream sorted by permuted prefix `(g_b DESC, g_a ASC, extra ASC)` -> satisfies
    // `GROUP BY g_a, g_b` in O(1) memory with small `batch_size = 64`!
    let ordered_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(PhysicalPlan::Sort {
            input: Box::new(scan_plan("ord_agg_t", &schema)),
            exprs: vec![
                SortExpr::new(col_ref(schema.field(1)), false, true),
                SortExpr::new(col_ref(schema.field(0)), true, false),
                SortExpr::new(col_ref(schema.field(2)), true, false),
            ],
        }),
        group_exprs: group_exprs.clone(),
        aggr_exprs: aggr_exprs.clone(),
        mode: HashAggMode::Single,
        schema: out_schema.clone(),
    };
    let hash_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(scan_plan("ord_agg_t", &schema)),
        group_exprs,
        aggr_exprs,
        mode: HashAggMode::Single,
        schema: out_schema,
    };

    let cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(64);
    let (ord_out, ord_prof) =
        execute_physical_plan(&ordered_plan, &ExecutionContext::local(&cfg, &catalog)).unwrap();
    let (hash_out, hash_prof) =
        execute_physical_plan(&hash_plan, &ExecutionContext::local(&cfg, &catalog)).unwrap();

    assert!(
        profile_has_operator(&ord_prof.root, "OrderedAggExec"),
        "expected OrderedAggExec, got {:?}",
        profile_op_name(&ord_prof.root)
    );
    assert!(!profile_has_operator(&hash_prof.root, "OrderedAggExec"));
    assert_multiset_float_rel(
        &collect_rows(&ord_out),
        &collect_rows(&hash_out),
        "OrderedAgg vs HashAgg",
    );
}

// =============================================================================
// 4. Multi-Column PerfectHashAggregate (Static Bounds, Dict Pairs, Out-of-Range Upgrade)
// =============================================================================

fn make_dict_utf8(labels: &[&str], codes: &[u32], nulls: Option<&[bool]>) -> Vector {
    let vals = Vector::from_scalars(
        &DataType::Utf8,
        &labels
            .iter()
            .map(|s| ScalarValue::Utf8((*s).to_owned()))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let mut idx = MutableBuffer::<u32>::with_capacity(codes.len());
    for &c in codes {
        idx.push(c);
    }
    let bm: Option<Bitmap> = nulls.map(|mask| {
        let mut mb = MutableBitmap::with_capacity(mask.len());
        for &b in mask {
            mb.push(b);
        }
        mb.freeze()
    });
    Vector::from_dictionary(idx.freeze(), vals, bm).unwrap()
}

#[test]
fn perfect_hash_agg_static_bounds_and_dict_pairs_plus_out_of_range_upgrade() {
    let mut rng = Rng::new(0xD2B0_0005);

    // Part A: Static multi-column integer bounds `(year: 2020..=2025, month: 1..=12, status:
    // 0..=9)` -> joint domain = 7 * 13 * 11 = 1,001 <= 65,536 across 4 parallel drivers.
    let int_schema = Schema::new(vec![
        Field::new("yr", DataType::Int32, true),
        Field::new("mo", DataType::Int32, true),
        Field::new("st", DataType::Int16, true),
        Field::new("amt", DataType::Int64, false),
    ])
    .with_global_ids();
    let mut int_batches = Vec::new();
    for _ in 0..8 {
        let n = 512usize;
        let mut yr = Vec::with_capacity(n);
        let mut mo = Vec::with_capacity(n);
        let mut st = Vec::with_capacity(n);
        let mut amt = Vec::with_capacity(n);
        for _ in 0..n {
            let r = rng.next_u64();
            yr.push(if r.is_multiple_of(29) {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32(2020 + (r % 6) as i32)
            });
            mo.push(if (r >> 8).is_multiple_of(23) {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32(1 + ((r >> 12) % 12) as i32)
            });
            st.push(if (r >> 16).is_multiple_of(19) {
                ScalarValue::Null(DataType::Int16)
            } else {
                ScalarValue::Int16(((r >> 20) % 10) as i16)
            });
            amt.push(ScalarValue::Int64(((r >> 28) % 10_000) as i64));
        }
        int_batches.push(
            RowVector::new(
                Arc::new(int_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int32, &yr).unwrap(),
                    Vector::from_scalars(&DataType::Int32, &mo).unwrap(),
                    Vector::from_scalars(&DataType::Int16, &st).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &amt).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    let bounds = HashMap::from([
        ("yr".to_owned(), (2020i128, 2025i128)),
        ("mo".to_owned(), (1i128, 12i128)),
        ("st".to_owned(), (0i128, 9i128)),
    ]);
    let bounded_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "int_perf".to_owned(),
        Arc::new(BoundedMemoryTable::new(
            "int_perf",
            int_schema.clone(),
            int_batches.clone(),
            bounds.clone(),
        )) as Arc<dyn TableSource>,
    )]);
    let plain_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "int_perf".to_owned(),
        Arc::new(BoundedMemoryTable::new(
            "int_perf",
            int_schema.clone(),
            int_batches.clone(),
            HashMap::new(),
        )) as Arc<dyn TableSource>,
    )]);
    let int_out_schema = Schema::new(vec![
        Field::new("yr", DataType::Int32, true),
        Field::new("mo", DataType::Int32, true),
        Field::new("st", DataType::Int16, true),
        Field::new("cnt", DataType::Int64, false),
        Field::new("sum_amt", DataType::Int64, true),
    ]);
    let int_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(scan_plan("int_perf", &int_schema)),
        group_exprs: vec![
            col_ref(int_schema.field(0)),
            col_ref(int_schema.field(1)),
            col_ref(int_schema.field(2)),
        ],
        aggr_exprs: vec![
            count_star(),
            agg_expr(
                AggFunc::Sum,
                Some(col_ref(int_schema.field(3))),
                DataType::Int64,
            ),
        ],
        mode: HashAggMode::Single,
        schema: int_out_schema.clone(),
    };
    let cfg = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(64);
    let (perf_out, perf_prof) =
        execute_physical_plan(&int_plan, &ExecutionContext::local(&cfg, &bounded_cat)).unwrap();
    let (base_out, base_prof) =
        execute_physical_plan(&int_plan, &ExecutionContext::local(&cfg, &plain_cat)).unwrap();
    assert!(
        profile_has_operator(&perf_prof.root, "[perfect_hash]"),
        "expected [perfect_hash] in profile, got {:?}",
        profile_op_name(&perf_prof.root)
    );
    assert!(!profile_has_operator(&base_prof.root, "[perfect_hash]"));
    assert_multiset_exact(
        &collect_rows(&perf_out),
        &collect_rows(&base_out),
        "PerfectHash static bounds vs HashAgg",
    );

    // Part B: Out-of-range lossless upgrade! Keep the SAME static bounds `(2020..=2025, 1..=12,
    // 0..=9)` while injecting unexpected values `(2099, 99, 500)` and `(-50, 0, -3)` mid-stream
    // so some drivers upgrade from Perfect -> Row while sibling drivers stay in Perfect!
    let mut oob_batches = int_batches;
    oob_batches.push(
        RowVector::new(
            Arc::new(int_schema.clone()),
            vec![
                Vector::from_scalars(
                    &DataType::Int32,
                    &[
                        ScalarValue::Int32(2020),
                        ScalarValue::Int32(2099),
                        ScalarValue::Int32(-50),
                        ScalarValue::Null(DataType::Int32),
                    ],
                )
                .unwrap(),
                Vector::from_scalars(
                    &DataType::Int32,
                    &[
                        ScalarValue::Int32(1),
                        ScalarValue::Int32(99),
                        ScalarValue::Int32(0),
                        ScalarValue::Int32(12),
                    ],
                )
                .unwrap(),
                Vector::from_scalars(
                    &DataType::Int16,
                    &[
                        ScalarValue::Int16(0),
                        ScalarValue::Int16(500),
                        ScalarValue::Int16(-3),
                        ScalarValue::Int16(9),
                    ],
                )
                .unwrap(),
                Vector::from_scalars(
                    &DataType::Int64,
                    &[
                        ScalarValue::Int64(77),
                        ScalarValue::Int64(888),
                        ScalarValue::Int64(999),
                        ScalarValue::Int64(111),
                    ],
                )
                .unwrap(),
            ],
        )
        .unwrap(),
    );
    let oob_bounded_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "int_perf".to_owned(),
        Arc::new(BoundedMemoryTable::new(
            "int_perf",
            int_schema.clone(),
            oob_batches.clone(),
            bounds,
        )) as Arc<dyn TableSource>,
    )]);
    let oob_plain_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "int_perf".to_owned(),
        Arc::new(BoundedMemoryTable::new(
            "int_perf",
            int_schema.clone(),
            oob_batches,
            HashMap::new(),
        )) as Arc<dyn TableSource>,
    )]);
    let (oob_perf_out, oob_perf_prof) =
        execute_physical_plan(&int_plan, &ExecutionContext::local(&cfg, &oob_bounded_cat)).unwrap();
    let (oob_base_out, oob_base_prof) =
        execute_physical_plan(&int_plan, &ExecutionContext::local(&cfg, &oob_plain_cat)).unwrap();
    assert!(profile_has_operator(&oob_perf_prof.root, "[perfect_hash]"));
    assert!(!profile_has_operator(&oob_base_prof.root, "[perfect_hash]"));
    assert_multiset_exact(
        &collect_rows(&oob_perf_out),
        &collect_rows(&oob_base_out),
        "PerfectHash out-of-range lossless upgrade vs HashAgg",
    );

    // Part C: Dynamic dictionary multi-column `(returnflag, linestatus)` (TPC-H Q01 shape).
    let q1_schema = Schema::new(vec![
        Field::new("l_returnflag", DataType::Utf8, true),
        Field::new("l_linestatus", DataType::Utf8, true),
        Field::new("l_qty", DataType::Decimal(15, 2), false),
    ])
    .with_global_ids();
    let rf_labels = ["A", "N", "R"];
    let ls_labels = ["F", "O"];
    let mut dict_batches = Vec::new();
    let mut flat_batches = Vec::new();
    for _ in 0..6 {
        let n = 512usize;
        let mut rf_codes = Vec::with_capacity(n);
        let mut rf_nulls = Vec::with_capacity(n);
        let mut ls_codes = Vec::with_capacity(n);
        let mut ls_nulls = Vec::with_capacity(n);
        let mut qtys = Vec::with_capacity(n);
        for _ in 0..n {
            let r = rng.next_u64();
            rf_codes.push((r % 3) as u32);
            rf_nulls.push(!r.is_multiple_of(31));
            ls_codes.push(((r >> 8) % 2) as u32);
            ls_nulls.push(!(r >> 8).is_multiple_of(37));
            qtys.push(ScalarValue::Decimal128(
                (((r >> 16) % 5000) as i128) * 100,
                15,
                2,
            ));
        }
        let rf_dict = make_dict_utf8(&rf_labels, &rf_codes, Some(&rf_nulls));
        let ls_dict = make_dict_utf8(&ls_labels, &ls_codes, Some(&ls_nulls));
        let qty_vec = Vector::from_scalars(&DataType::Decimal(15, 2), &qtys).unwrap();
        let rf_flat = Vector::Flat(rf_dict.to_flat());
        let ls_flat = Vector::Flat(ls_dict.to_flat());
        dict_batches.push(
            RowVector::new(
                Arc::new(q1_schema.clone()),
                vec![rf_dict, ls_dict, qty_vec.clone()],
            )
            .unwrap(),
        );
        flat_batches.push(
            RowVector::new(Arc::new(q1_schema.clone()), vec![rf_flat, ls_flat, qty_vec]).unwrap(),
        );
    }
    let dict_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "q1_t".to_owned(),
        Arc::new(MemoryTableSource::new(
            "q1_t",
            q1_schema.clone(),
            dict_batches,
        )) as Arc<dyn TableSource>,
    )]);
    let flat_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "q1_t".to_owned(),
        Arc::new(MemoryTableSource::new(
            "q1_t",
            q1_schema.clone(),
            flat_batches,
        )) as Arc<dyn TableSource>,
    )]);
    let q1_out_schema = Schema::new(vec![
        Field::new("l_returnflag", DataType::Utf8, true),
        Field::new("l_linestatus", DataType::Utf8, true),
        Field::new("cnt", DataType::Int64, false),
        Field::new("sum_qty", DataType::Decimal(38, 2), true),
    ]);
    let q1_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(scan_plan("q1_t", &q1_schema)),
        group_exprs: vec![col_ref(q1_schema.field(0)), col_ref(q1_schema.field(1))],
        aggr_exprs: vec![
            count_star(),
            agg_expr(
                AggFunc::Sum,
                Some(col_ref(q1_schema.field(2))),
                DataType::Decimal(38, 2),
            ),
        ],
        mode: HashAggMode::Single,
        schema: q1_out_schema,
    };
    let (dict_out, dict_prof) =
        execute_physical_plan(&q1_plan, &ExecutionContext::local(&cfg, &dict_cat)).unwrap();
    let (flat_out, _) =
        execute_physical_plan(&q1_plan, &ExecutionContext::local(&cfg, &flat_cat)).unwrap();
    assert!(
        profile_has_operator(&dict_prof.root, "[perfect_hash]"),
        "expected dynamic [perfect_hash] on dictionary pairs, got {:?}",
        profile_op_name(&dict_prof.root)
    );
    assert_multiset_exact(
        &collect_rows(&dict_out),
        &collect_rows(&flat_out),
        "PerfectHash dynamic dict pairs vs flat HashAgg",
    );
}

// =============================================================================
// 4b. Audit R1 Regression Tests (P0-1, P0-2, P0-3, P1-1, P1-2)
// =============================================================================

#[test]
fn reg_p0_1_ie_join_multi_equi_non_leading_null_keeps_later_groups() {
    // Reproduces:
    // SELECT l.k1, l.k2, l.a, r.b
    // FROM (VALUES (2, 10, 1, 10)) l(k1, k2, a, c)
    // JOIN (VALUES (1, NULL, 5, 5), (2, 10, 5, 5)) r(k1, k2, b, d)
    //   ON l.k1 = r.k1 AND l.k2 = r.k2 AND l.a < r.b AND l.c > r.d
    let l_schema = Schema::new(vec![
        Field::new("lk1", DataType::Int64, true),
        Field::new("lk2", DataType::Int64, true),
        Field::new("la", DataType::Int64, true),
        Field::new("lc", DataType::Int64, true),
    ])
    .with_global_ids();
    let r_schema = Schema::new(vec![
        Field::new("rk1", DataType::Int64, true),
        Field::new("rk2", DataType::Int64, true),
        Field::new("rb", DataType::Int64, true),
        Field::new("rd", DataType::Int64, true),
    ])
    .with_global_ids();

    let l_rows_in = vec![
        vec![
            ScalarValue::Int64(1),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(1),
            ScalarValue::Int64(10),
        ],
        vec![
            ScalarValue::Int64(2),
            ScalarValue::Int64(10),
            ScalarValue::Int64(1),
            ScalarValue::Int64(10),
        ],
        vec![
            ScalarValue::Int64(3),
            ScalarValue::Int64(20),
            ScalarValue::Int64(2),
            ScalarValue::Int64(12),
        ],
        vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(10),
            ScalarValue::Int64(1),
            ScalarValue::Int64(10),
        ],
    ];
    let r_rows_in = vec![
        vec![
            ScalarValue::Int64(1),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(5),
            ScalarValue::Int64(5),
        ],
        vec![
            ScalarValue::Int64(2),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(5),
            ScalarValue::Int64(5),
        ],
        vec![
            ScalarValue::Int64(2),
            ScalarValue::Int64(10),
            ScalarValue::Int64(5),
            ScalarValue::Int64(5),
        ],
        vec![
            ScalarValue::Int64(3),
            ScalarValue::Int64(20),
            ScalarValue::Int64(6),
            ScalarValue::Int64(4),
        ],
        vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(10),
            ScalarValue::Int64(5),
            ScalarValue::Int64(5),
        ],
    ];
    let make_batch = |schema: &Schema, rows: &[Vec<ScalarValue>]| -> RowVector {
        let cols: Vec<Vector> = (0..schema.len())
            .map(|ci| {
                let vals: Vec<ScalarValue> = rows.iter().map(|r| r[ci].clone()).collect();
                Vector::from_scalars(&schema.field(ci).data_type, &vals).unwrap()
            })
            .collect();
        RowVector::new(Arc::new(schema.clone()), cols).unwrap()
    };
    let l_batch = make_batch(&l_schema, &l_rows_in);
    let r_batch = make_batch(&r_schema, &r_rows_in);
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "p0_l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "p0_l",
                l_schema.clone(),
                vec![l_batch],
            )) as Arc<dyn TableSource>,
        ),
        (
            "p0_r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "p0_r",
                r_schema.clone(),
                vec![r_batch],
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let right_types: Vec<DataType> = r_schema
        .fields
        .iter()
        .map(|f| f.data_type.clone())
        .collect();
    let mut joined_fields = l_schema.fields.clone();
    joined_fields.extend(r_schema.fields.iter().cloned());
    let joined_schema = Schema::new(joined_fields.into_vec());
    let filter = bin_op(
        bin_op(
            col_ref(l_schema.field(2)),
            BinaryOp::Lt,
            col_ref(r_schema.field(2)),
        ),
        BinaryOp::And,
        bin_op(
            col_ref(l_schema.field(3)),
            BinaryOp::Gt,
            col_ref(r_schema.field(3)),
        ),
    );
    let cfg = ExecutionConfig::default().with_num_drivers(2);
    for join_type in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ] {
        let out_schema = match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => l_schema.clone(),
            _ => joined_schema.clone(),
        };
        let plan = PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(scan_plan("p0_l", &l_schema)),
            right: Box::new(scan_plan("p0_r", &r_schema)),
            join_type,
            on: vec![
                (col_ref(l_schema.field(0)), col_ref(r_schema.field(0))),
                (col_ref(l_schema.field(1)), col_ref(r_schema.field(1))),
            ],
            null_equals_null: vec![false, false],
            filter: Some(filter.clone()),
            schema: out_schema,
            output_projection: None,
        };
        let (out, prof) =
            execute_physical_plan(&plan, &ExecutionContext::local(&cfg, &catalog)).unwrap();
        assert!(profile_has_operator(&prof.root, "IEJoinExec"));
        let expected = ref_join(&l_rows_in, &r_rows_in, &right_types, join_type, |l, r| {
            !l[0].is_null()
                && !l[1].is_null()
                && l[0] == r[0]
                && l[1] == r[1]
                && l[2].sql_partial_cmp(&r[2]).is_some_and(|o| o.is_lt())
                && l[3].sql_partial_cmp(&r[3]).is_some_and(|o| o.is_gt())
        });
        assert_multiset_exact(
            &collect_rows(&out),
            &expected,
            &format!("P0-1 multi-equi non-leading NULL {join_type}"),
        );
    }
}

#[test]
fn reg_p0_2_perfect_hash_dynamic_dict_under_memory_pool_no_slot_credit_panic() {
    // 8 x 4 = 32 dictionary combinations (>= 12 so `index_budget::admit` would borrow `SlotCredit`
    // if state were still `Row`) with a bounded `MemoryPool` attached.
    let schema = Schema::new(vec![
        Field::new("k1", DataType::Utf8, true),
        Field::new("k2", DataType::Utf8, true),
        Field::new("v", DataType::Int64, false),
    ])
    .with_global_ids();
    let d1_vals = Vector::from_scalars(
        &DataType::Utf8,
        &(0..8)
            .map(|i| ScalarValue::Utf8(format!("k1_{i}")))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let d2_vals = Vector::from_scalars(
        &DataType::Utf8,
        &(0..4)
            .map(|i| ScalarValue::Utf8(format!("k2_{i}")))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let mut dict_batches = Vec::new();
    let mut flat_batches = Vec::new();
    let mut rng = Rng::new(0xD2B0_00F2);
    for _ in 0..4 {
        let n = 512usize;
        let mut idx1 = MutableBuffer::<u32>::with_capacity(n);
        let mut idx2 = MutableBuffer::<u32>::with_capacity(n);
        let mut vals = Vec::with_capacity(n);
        for _ in 0..n {
            let r = rng.next_u64();
            idx1.push((r % 8) as u32);
            idx2.push(((r >> 8) % 4) as u32);
            vals.push(ScalarValue::Int64(((r >> 16) % 100) as i64));
        }
        let v1 = Vector::from_dictionary(idx1.freeze(), d1_vals.clone(), None).unwrap();
        let v2 = Vector::from_dictionary(idx2.freeze(), d2_vals.clone(), None).unwrap();
        let vv = Vector::from_scalars(&DataType::Int64, &vals).unwrap();
        let f1 = Vector::Flat(v1.to_flat());
        let f2 = Vector::Flat(v2.to_flat());
        dict_batches
            .push(RowVector::new(Arc::new(schema.clone()), vec![v1, v2, vv.clone()]).unwrap());
        flat_batches.push(RowVector::new(Arc::new(schema.clone()), vec![f1, f2, vv]).unwrap());
    }
    let dict_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "p02_t".to_owned(),
        Arc::new(MemoryTableSource::new(
            "p02_t",
            schema.clone(),
            dict_batches,
        )) as Arc<dyn TableSource>,
    )]);
    let flat_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "p02_t".to_owned(),
        Arc::new(MemoryTableSource::new(
            "p02_t",
            schema.clone(),
            flat_batches,
        )) as Arc<dyn TableSource>,
    )]);
    let out_schema = Schema::new(vec![
        Field::new("k1", DataType::Utf8, true),
        Field::new("k2", DataType::Utf8, true),
        Field::new("cnt", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
    ]);
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(scan_plan("p02_t", &schema)),
        group_exprs: vec![col_ref(schema.field(0)), col_ref(schema.field(1))],
        aggr_exprs: vec![
            count_star(),
            agg_expr(
                AggFunc::Sum,
                Some(col_ref(schema.field(2))),
                DataType::Int64,
            ),
        ],
        mode: HashAggMode::Single,
        schema: out_schema,
    };
    let pool = MemoryPool::new(4 * 1024 * 1024);
    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let ctx = ExecutionContext::local(&cfg, &dict_cat).with_memory_pool(Arc::clone(&pool));
    let (dict_out, dict_prof) = execute_physical_plan(&plan, &ctx).unwrap();
    let (flat_out, _) =
        execute_physical_plan(&plan, &ExecutionContext::local(&cfg, &flat_cat)).unwrap();
    assert!(
        profile_has_operator(&dict_prof.root, "[perfect_hash]"),
        "expected [perfect_hash] under bounded MemoryPool, got {:?}",
        profile_op_name(&dict_prof.root)
    );
    assert_multiset_exact(
        &collect_rows(&dict_out),
        &collect_rows(&flat_out),
        "P0-2 dynamic dict under MemoryPool",
    );
    drop(dict_out);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn reg_p0_3_perfect_hash_duplicate_dict_values_and_signed_zero_no_duplicate_groups() {
    // 1. Dictionary with duplicate integer values `[1, 1, 2]` (e.g. `k / 10` on `[10, 11, 20]`).
    let schema = Schema::new(vec![
        Field::new("bucket", DataType::Int64, true),
        Field::new("flag", DataType::Utf8, true),
        Field::new("fdict", DataType::Float64, true),
        Field::new("v", DataType::Int64, false),
    ])
    .with_global_ids();
    let dup_int_vals = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(1),
            ScalarValue::Int64(1),
            ScalarValue::Int64(2),
        ],
    )
    .unwrap();
    let dup_utf8_vals = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("A".into()),
            ScalarValue::Utf8("A".into()),
            ScalarValue::Utf8("B".into()),
        ],
    )
    .unwrap();
    let float_dup_vals = Vector::from_scalars(
        &DataType::Float64,
        &[
            ScalarValue::Float64(-0.0),
            ScalarValue::Float64(0.0),
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Float64(f64::NAN),
        ],
    )
    .unwrap();
    let n = 120usize;
    let mut b_idx = MutableBuffer::<u32>::with_capacity(n);
    let mut f_idx = MutableBuffer::<u32>::with_capacity(n);
    let mut fl_idx = MutableBuffer::<u32>::with_capacity(n);
    let mut vs = Vec::with_capacity(n);
    for i in 0..n {
        b_idx.push((i % 3) as u32);
        f_idx.push(((i / 3) % 3) as u32);
        fl_idx.push((i % 4) as u32);
        vs.push(ScalarValue::Int64((i as i64) + 1));
    }
    let v_b = Vector::from_dictionary(b_idx.freeze(), dup_int_vals, None).unwrap();
    let v_f = Vector::from_dictionary(f_idx.freeze(), dup_utf8_vals, None).unwrap();
    let v_fl = Vector::from_dictionary(fl_idx.freeze(), float_dup_vals, None).unwrap();
    let v_v = Vector::from_scalars(&DataType::Int64, &vs).unwrap();

    let dict_batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![v_b.clone(), v_f.clone(), v_fl.clone(), v_v.clone()],
    )
    .unwrap();
    let flat_batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::Flat(v_b.to_flat()),
            Vector::Flat(v_f.to_flat()),
            Vector::Flat(v_fl.to_flat()),
            v_v,
        ],
    )
    .unwrap();
    let dict_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "p03_t".to_owned(),
        Arc::new(BoundedMemoryTable::new(
            "p03_t",
            schema.clone(),
            vec![dict_batch],
            HashMap::new(),
        )) as Arc<dyn TableSource>,
    )]);
    let flat_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "p03_t".to_owned(),
        Arc::new(BoundedMemoryTable::new(
            "p03_t",
            schema.clone(),
            vec![flat_batch],
            HashMap::new(),
        )) as Arc<dyn TableSource>,
    )]);
    let cfg = ExecutionConfig::default().with_num_drivers(2);

    // Case A: duplicate int + duplicate utf8 dict keys -> must NOT produce duplicate `(1, "A")`.
    let out_a = Schema::new(vec![
        Field::new("bucket", DataType::Int64, true),
        Field::new("flag", DataType::Utf8, true),
        Field::new("cnt", DataType::Int64, false),
        Field::new("s", DataType::Int64, true),
    ]);
    let plan_a = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(scan_plan("p03_t", &schema)),
        group_exprs: vec![col_ref(schema.field(0)), col_ref(schema.field(1))],
        aggr_exprs: vec![
            count_star(),
            agg_expr(
                AggFunc::Sum,
                Some(col_ref(schema.field(3))),
                DataType::Int64,
            ),
        ],
        mode: HashAggMode::Single,
        schema: out_a,
    };
    let (da, da_prof) =
        execute_physical_plan(&plan_a, &ExecutionContext::local(&cfg, &dict_cat)).unwrap();
    let (fa, _) =
        execute_physical_plan(&plan_a, &ExecutionContext::local(&cfg, &flat_cat)).unwrap();
    assert!(!profile_has_operator(&da_prof.root, "[perfect_hash]"));
    assert_eq!(collect_rows(&da).len(), 4);
    assert_multiset_exact(
        &collect_rows(&da),
        &collect_rows(&fa),
        "P0-3 duplicate int/utf8 dict values",
    );

    // Case B: float dictionary with `-0.0` / `+0.0` / duplicate `NaN` + utf8 dict.
    let out_b = Schema::new(vec![
        Field::new("fdict", DataType::Float64, true),
        Field::new("flag", DataType::Utf8, true),
        Field::new("cnt", DataType::Int64, false),
    ]);
    let plan_b = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(scan_plan("p03_t", &schema)),
        group_exprs: vec![col_ref(schema.field(2)), col_ref(schema.field(1))],
        aggr_exprs: vec![count_star()],
        mode: HashAggMode::Single,
        schema: out_b,
    };
    let (db, db_prof) =
        execute_physical_plan(&plan_b, &ExecutionContext::local(&cfg, &dict_cat)).unwrap();
    let (fb, _) =
        execute_physical_plan(&plan_b, &ExecutionContext::local(&cfg, &flat_cat)).unwrap();
    assert!(!profile_has_operator(&db_prof.root, "[perfect_hash]"));
    assert_eq!(collect_rows(&db).len(), 4);
    assert_multiset_exact(
        &collect_rows(&db),
        &collect_rows(&fb),
        "P0-3 signed-zero/NaN float dict values",
    );
}

#[test]
fn reg_p1_1_perfect_to_row_oob_upgrade_under_tight_memory_pool_spills_without_losing_groups() {
    // Tiny static bounds `(0..=15, 0..=15)` -> domain_size = 289 (1,156 B) easily fits inside
    // a 96 KiB MemoryPool so `PerfectAggState` activates on batch 0, accumulates in-range groups,
    // then hits many distinct out-of-range keys that force `Perfect -> Row` upgrade + spill!
    let schema = Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Int32, false),
        Field::new("v", DataType::Int64, false),
    ])
    .with_global_ids();

    let mut batches = Vec::new();
    // Batch 0..2: in-range keys `(0..16, 0..16)` -> 256 in-range groups accumulated in Perfect.
    for rep in 0..2 {
        let mut a = Vec::with_capacity(256);
        let mut b = Vec::with_capacity(256);
        let mut v = Vec::with_capacity(256);
        for x in 0..16i32 {
            for y in 0..16i32 {
                a.push(ScalarValue::Int32(x));
                b.push(ScalarValue::Int32(y));
                v.push(ScalarValue::Int64((x * 16 + y + rep * 100) as i64));
            }
        }
        batches.push(
            RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int32, &a).unwrap(),
                    Vector::from_scalars(&DataType::Int32, &b).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &v).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    // Batch 2..8: 3,072 distinct out-of-range keys forcing Perfect -> Row upgrade AND spill!
    for blk in 0..6i32 {
        let mut a = Vec::with_capacity(512);
        let mut b = Vec::with_capacity(512);
        let mut v = Vec::with_capacity(512);
        for i in 0..512i32 {
            a.push(ScalarValue::Int32(1000 + blk * 512 + i));
            b.push(ScalarValue::Int32(2000 + i));
            v.push(ScalarValue::Int64(1));
        }
        batches.push(
            RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int32, &a).unwrap(),
                    Vector::from_scalars(&DataType::Int32, &b).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &v).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    let bounds = HashMap::from([
        ("a".to_owned(), (0i128, 15i128)),
        ("b".to_owned(), (0i128, 15i128)),
    ]);
    let bounded_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "p11_t".to_owned(),
        Arc::new(BoundedMemoryTable::new(
            "p11_t",
            schema.clone(),
            batches.clone(),
            bounds,
        )) as Arc<dyn TableSource>,
    )]);
    let plain_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "p11_t".to_owned(),
        Arc::new(BoundedMemoryTable::new(
            "p11_t",
            schema.clone(),
            batches,
            HashMap::new(),
        )) as Arc<dyn TableSource>,
    )]);
    let out_schema = Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Int32, false),
        Field::new("cnt", DataType::Int64, false),
        Field::new("s", DataType::Int64, true),
    ]);
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(scan_plan("p11_t", &schema)),
        group_exprs: vec![col_ref(schema.field(0)), col_ref(schema.field(1))],
        aggr_exprs: vec![
            count_star(),
            agg_expr(
                AggFunc::Sum,
                Some(col_ref(schema.field(2))),
                DataType::Int64,
            ),
        ],
        mode: HashAggMode::Single,
        schema: out_schema,
    };

    let dir = tempfile::tempdir().unwrap();
    let spill: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));
    let pool = MemoryPool::new(96 * 1024);
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(128);
    let ctx = ExecutionContext::local(&cfg, &bounded_cat)
        .with_memory_pool(Arc::clone(&pool))
        .with_spill_runtime(Arc::clone(&spill));
    let (actual_rows, prof) = execute_streaming_rows(&plan, &ctx);
    let (expected_out, _) =
        execute_physical_plan(&plan, &ExecutionContext::local(&cfg, &plain_cat)).unwrap();
    assert!(profile_has_operator(&prof.root, "[perfect_hash]"));
    assert_eq!(actual_rows.len(), 256 + 6 * 512);
    assert_multiset_exact(
        &actual_rows,
        &collect_rows(&expected_out),
        "P1-1 Perfect -> Row OOB upgrade under tight MemoryPool spill",
    );
    drop(spill);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn reg_p1_2_sort_merge_join_multicore_gating_and_delivered_ordering_propagation() {
    let l_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false),
        Field::new("lv", DataType::Int64, false),
    ])
    .with_global_ids();
    let r_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false),
        Field::new("rv", DataType::Int64, false),
    ])
    .with_global_ids();
    let n = 400usize;
    let l_batch = RowVector::new(
        Arc::new(l_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..n)
                    .map(|i| ScalarValue::Int64((i / 2) as i64))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(0..n)
                    .map(|i| ScalarValue::Int64(i as i64))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let r_batch = RowVector::new(
        Arc::new(r_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..n)
                    .map(|i| ScalarValue::Int64((i / 2) as i64))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(0..n)
                    .map(|i| ScalarValue::Int64((i * 10) as i64))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "p12_l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "p12_l",
                l_schema.clone(),
                vec![l_batch],
            )) as Arc<dyn TableSource>,
        ),
        (
            "p12_r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "p12_r",
                r_schema.clone(),
                vec![r_batch],
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let mut joined_fields = l_schema.fields.clone();
    joined_fields.extend(r_schema.fields.iter().cloned());
    let joined_schema = Schema::new(joined_fields.into_vec());
    let presorted_join = PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        left: Box::new(PhysicalPlan::Sort {
            input: Box::new(scan_plan("p12_l", &l_schema)),
            exprs: vec![SortExpr::new(col_ref(l_schema.field(0)), true, false)],
        }),
        right: Box::new(PhysicalPlan::Sort {
            input: Box::new(scan_plan("p12_r", &r_schema)),
            exprs: vec![SortExpr::new(col_ref(r_schema.field(0)), true, false)],
        }),
        join_type: JoinType::Inner,
        on: vec![(col_ref(l_schema.field(0)), col_ref(r_schema.field(0)))],
        null_equals_null: vec![false],
        filter: None,
        schema: joined_schema.clone(),
        output_projection: None,
    };

    // 1. Multi-driver + unbounded memory + NO downstream order consumer -> stays on HashJoin!
    let cfg4 = ExecutionConfig::default().with_num_drivers(4);
    let (hj_out, hj_prof) =
        execute_physical_plan(&presorted_join, &ExecutionContext::local(&cfg4, &catalog)).unwrap();
    assert!(
        !profile_has_operator(&hj_prof.root, "SortMergeJoinExec"),
        "bare multi-driver join with unbounded memory should stay on HashJoin, got {:?}",
        profile_op_name(&hj_prof.root)
    );

    // 2. Single-driver -> activates SortMergeJoinExec.
    let cfg1 = ExecutionConfig::default().with_num_drivers(1);
    let (smj1_out, smj1_prof) =
        execute_physical_plan(&presorted_join, &ExecutionContext::local(&cfg1, &catalog)).unwrap();
    assert!(profile_has_operator(&smj1_prof.root, "SortMergeJoinExec"));
    assert_multiset_exact(
        &collect_rows(&smj1_out),
        &collect_rows(&hj_out),
        "P1-2 1-driver SMJ",
    );

    // 3. Downstream `Sort(rk ASC)` over Inner Join on 4 drivers -> bypasses outer SortExec AND
    //    activates SortMergeJoinExec via right-equivalent key order propagation!
    let ordered_by_right_plan = PhysicalPlan::Sort {
        input: Box::new(presorted_join.clone()),
        exprs: vec![SortExpr::new(col_ref(r_schema.field(0)), true, false)],
    };
    let (ord_out, ord_prof) = execute_physical_plan(
        &ordered_by_right_plan,
        &ExecutionContext::local(&cfg4, &catalog),
    )
    .unwrap();
    assert!(profile_has_operator(&ord_prof.root, "SortMergeJoinExec"));
    assert_eq!(
        profile_op_name(&ord_prof.root),
        "SortMergeJoinExec (Inner)",
        "outer Sort should be bypassed directly to SortMergeJoinExec"
    );
    let ord_rows = collect_rows(&ord_out);
    for w in ord_rows.windows(2) {
        assert!(w[0][2] <= w[1][2], "output must be sorted by rk ASC");
    }
    assert_multiset_exact(&ord_rows, &collect_rows(&hj_out), "P1-2 Sort(rk) bypass");

    // 4. Downstream `HashAgg(GROUP BY rk)` on 4 drivers -> propagates order from SortMergeJoin
    //    directly into streaming `OrderedAggExec`!
    let agg_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false),
        Field::new("cnt", DataType::Int64, false),
        Field::new("sum_lv", DataType::Int64, true),
    ]);
    let ordered_agg_over_smj = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(presorted_join.clone()),
        group_exprs: vec![col_ref(r_schema.field(0))],
        aggr_exprs: vec![
            count_star(),
            agg_expr(
                AggFunc::Sum,
                Some(col_ref(l_schema.field(1))),
                DataType::Int64,
            ),
        ],
        mode: HashAggMode::Single,
        schema: agg_schema.clone(),
    };
    let hash_agg_over_hj = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(scan_plan("p12_l", &l_schema)),
            right: Box::new(scan_plan("p12_r", &r_schema)),
            join_type: JoinType::Inner,
            on: vec![(col_ref(l_schema.field(0)), col_ref(r_schema.field(0)))],
            null_equals_null: vec![false],
            filter: None,
            schema: joined_schema,
            output_projection: None,
        }),
        group_exprs: vec![col_ref(r_schema.field(0))],
        aggr_exprs: vec![
            count_star(),
            agg_expr(
                AggFunc::Sum,
                Some(col_ref(l_schema.field(1))),
                DataType::Int64,
            ),
        ],
        mode: HashAggMode::Single,
        schema: agg_schema,
    };
    let (oa_out, oa_prof) = execute_physical_plan(
        &ordered_agg_over_smj,
        &ExecutionContext::local(&cfg4, &catalog),
    )
    .unwrap();
    let (ha_out, _) =
        execute_physical_plan(&hash_agg_over_hj, &ExecutionContext::local(&cfg4, &catalog))
            .unwrap();
    assert!(profile_has_operator(&oa_prof.root, "OrderedAggExec"));
    assert!(profile_has_operator(&oa_prof.root, "SortMergeJoinExec"));
    assert_multiset_exact(
        &collect_rows(&oa_out),
        &collect_rows(&ha_out),
        "P1-2 OrderedAgg over SortMergeJoin",
    );

    // 5. Downstream `Limit(10)` on 4 drivers -> activates SortMergeJoinExec and returns the first
    //    10 sorted rows.
    let limited_plan = PhysicalPlan::Limit {
        input: Box::new(presorted_join.clone()),
        skip: 0,
        fetch: Some(10),
    };
    let (lim_out, lim_prof) =
        execute_physical_plan(&limited_plan, &ExecutionContext::local(&cfg4, &catalog)).unwrap();
    assert!(profile_has_operator(&lim_prof.root, "SortMergeJoinExec"));
    let lim_rows = collect_rows(&lim_out);
    assert_eq!(lim_rows.len(), 10);
    for w in lim_rows.windows(2) {
        assert!(w[0][0] <= w[1][0], "limited SMJ output must stay sorted");
    }

    // 6. Tight `MemoryPool` on 4 drivers -> activates SortMergeJoinExec to avoid hash-build spill.
    let tight_pool = MemoryPool::new(512 * 1024);
    let tight_ctx =
        ExecutionContext::local(&cfg4, &catalog).with_memory_pool(Arc::clone(&tight_pool));
    let (tight_rows, tight_prof) = execute_streaming_rows(&presorted_join, &tight_ctx);
    assert!(profile_has_operator(&tight_prof.root, "SortMergeJoinExec"));
    assert_multiset_exact(
        &tight_rows,
        &collect_rows(&hj_out),
        "P1-2 tight-pool 4-driver SMJ",
    );
    assert_eq!(tight_pool.reserved_bytes(), 0);
}

// =============================================================================
// 4c. Audit R2 Regression Tests (R2 P0-1, R2 P0-2, R2 P0-3, R2 P1-1)
// =============================================================================

#[test]
fn reg_r2_p0_1_merge_join_left_fast_path_preserves_key_order_for_sort_and_ordered_agg() {
    let l_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false),
        Field::new("lv", DataType::Int64, false),
    ])
    .with_global_ids();
    let r_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false),
        Field::new("rv", DataType::Int64, false),
    ])
    .with_global_ids();

    // Repro: `l = [1, 2, 3] LEFT JOIN r = [1, 3]` + interleaved matches/misses across 1..=64.
    let l_keys: Vec<ScalarValue> = (1..=64i64).map(ScalarValue::Int64).collect();
    let l_vals: Vec<ScalarValue> = (1..=64i64).map(|k| ScalarValue::Int64(k * 10)).collect();
    let r_keys: Vec<ScalarValue> = (1..=64i64)
        .filter(|k| k % 2 == 1)
        .map(ScalarValue::Int64)
        .collect();
    let r_vals: Vec<ScalarValue> = (1..=64i64)
        .filter(|k| k % 2 == 1)
        .map(|k| ScalarValue::Int64(k * 100))
        .collect();
    let l_batch = RowVector::new(
        Arc::new(l_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &l_keys).unwrap(),
            Vector::from_scalars(&DataType::Int64, &l_vals).unwrap(),
        ],
    )
    .unwrap();
    let r_batch = RowVector::new(
        Arc::new(r_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &r_keys).unwrap(),
            Vector::from_scalars(&DataType::Int64, &r_vals).unwrap(),
        ],
    )
    .unwrap();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "r2p01_l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "r2p01_l",
                l_schema.clone(),
                vec![l_batch],
            )) as Arc<dyn TableSource>,
        ),
        (
            "r2p01_r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "r2p01_r",
                r_schema.clone(),
                vec![r_batch],
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let mut joined_fields = l_schema.fields.clone();
    joined_fields.extend(r_schema.fields.iter().cloned());
    let joined_schema = Schema::new(joined_fields.into_vec());
    let left_smj = PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        left: Box::new(PhysicalPlan::Sort {
            input: Box::new(scan_plan("r2p01_l", &l_schema)),
            exprs: vec![SortExpr::new(col_ref(l_schema.field(0)), true, false)],
        }),
        right: Box::new(PhysicalPlan::Sort {
            input: Box::new(scan_plan("r2p01_r", &r_schema)),
            exprs: vec![SortExpr::new(col_ref(r_schema.field(0)), true, false)],
        }),
        join_type: JoinType::Left,
        on: vec![(col_ref(l_schema.field(0)), col_ref(r_schema.field(0)))],
        null_equals_null: vec![false],
        filter: None,
        schema: joined_schema,
        output_projection: None,
    };

    // 1. `LEFT JOIN ... ORDER BY l.lk` bypasses outer Sort and MUST emit `[1, 2, 3, ..., 64]`,
    //    never `[1, 3, ..., 2, 4, ...]`.
    let sort_over_left = PhysicalPlan::Sort {
        input: Box::new(left_smj.clone()),
        exprs: vec![SortExpr::new(col_ref(l_schema.field(0)), true, false)],
    };
    let cfg = ExecutionConfig::default().with_num_drivers(4);
    let (out, prof) =
        execute_physical_plan(&sort_over_left, &ExecutionContext::local(&cfg, &catalog)).unwrap();
    assert_eq!(profile_op_name(&prof.root), "SortMergeJoinExec (Left)");
    let rows = collect_rows(&out);
    assert_eq!(rows.len(), 64);
    for (idx, row) in rows.iter().enumerate() {
        let expected_k = (idx + 1) as i64;
        assert_eq!(
            row[0],
            ScalarValue::Int64(expected_k),
            "LEFT JOIN fast path broke key order at pos {idx}: got {:?}",
            row[0]
        );
        if expected_k % 2 == 1 {
            assert_eq!(row[3], ScalarValue::Int64(expected_k * 100));
        } else {
            assert!(row[3].is_null());
        }
    }

    // 2. `OrderedAgg(GROUP BY l.lk)` over `LEFT JOIN` MUST produce 64 unique groups with no
    //    split/duplicate groups.
    let agg_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false),
        Field::new("cnt", DataType::Int64, false),
    ]);
    let agg_over_left = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(left_smj),
        group_exprs: vec![col_ref(l_schema.field(0))],
        aggr_exprs: vec![count_star()],
        mode: HashAggMode::Single,
        schema: agg_schema,
    };
    let (agg_out, agg_prof) =
        execute_physical_plan(&agg_over_left, &ExecutionContext::local(&cfg, &catalog)).unwrap();
    assert!(profile_has_operator(&agg_prof.root, "OrderedAggExec"));
    assert!(profile_has_operator(&agg_prof.root, "SortMergeJoinExec"));
    let agg_rows = collect_rows(&agg_out);
    assert_eq!(agg_rows.len(), 64);
    for (idx, row) in agg_rows.iter().enumerate() {
        assert_eq!(row[0], ScalarValue::Int64((idx + 1) as i64));
        assert_eq!(row[1], ScalarValue::Int64(1));
    }
}

#[test]
fn reg_r2_p0_2_merge_join_inner_left_does_not_claim_trailing_sort_columns() {
    // Left sorted by `(k, x)`: `[(1, 10), (1, 20)]`.
    // Right has multi-batch duplicate key `k = 1` across 2 batches -> inner/left multi-batch
    // replay iterates right batches outside left rows, producing `x = [10, 20, 10, 20]` unless
    // outer `Sort(k, x)` actually runs!
    let l_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false),
        Field::new("lx", DataType::Int64, false),
    ])
    .with_global_ids();
    let r_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false),
        Field::new("rv", DataType::Int64, false),
    ])
    .with_global_ids();

    let l_batch = RowVector::new(
        Arc::new(l_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(1), ScalarValue::Int64(1)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(10), ScalarValue::Int64(20)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let r_b1 = RowVector::new(
        Arc::new(r_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(1), ScalarValue::Int64(1)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(100), ScalarValue::Int64(101)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let r_b2 = RowVector::new(
        Arc::new(r_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(1), ScalarValue::Int64(1)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(200), ScalarValue::Int64(201)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "r2p02_l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "r2p02_l",
                l_schema.clone(),
                vec![l_batch],
            )) as Arc<dyn TableSource>,
        ),
        (
            "r2p02_r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "r2p02_r",
                r_schema.clone(),
                vec![r_b1, r_b2],
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let mut joined_fields = l_schema.fields.clone();
    joined_fields.extend(r_schema.fields.iter().cloned());
    let joined_schema = Schema::new(joined_fields.into_vec());

    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(2);
    for join_type in [JoinType::Inner, JoinType::Left] {
        let join_plan = PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(PhysicalPlan::Sort {
                input: Box::new(scan_plan("r2p02_l", &l_schema)),
                exprs: vec![
                    SortExpr::new(col_ref(l_schema.field(0)), true, false),
                    SortExpr::new(col_ref(l_schema.field(1)), true, false),
                ],
            }),
            right: Box::new(PhysicalPlan::Sort {
                input: Box::new(scan_plan("r2p02_r", &r_schema)),
                exprs: vec![SortExpr::new(col_ref(r_schema.field(0)), true, false)],
            }),
            join_type,
            on: vec![(col_ref(l_schema.field(0)), col_ref(r_schema.field(0)))],
            null_equals_null: vec![false],
            filter: None,
            schema: joined_schema.clone(),
            output_projection: None,
        };
        let sort_kx = PhysicalPlan::Sort {
            input: Box::new(join_plan.clone()),
            exprs: vec![
                SortExpr::new(col_ref(l_schema.field(0)), true, false),
                SortExpr::new(col_ref(l_schema.field(1)), true, false),
            ],
        };
        let (out, prof) =
            execute_physical_plan(&sort_kx, &ExecutionContext::local(&cfg, &catalog)).unwrap();
        assert_eq!(
            profile_op_name(&prof.root),
            "SortExec",
            "{join_type}: outer Sort(k, x) must NOT be bypassed beyond join key prefix"
        );
        let xs: Vec<ScalarValue> = collect_rows(&out)
            .into_iter()
            .map(|r| r[1].clone())
            .collect();
        assert_eq!(
            xs,
            vec![
                ScalarValue::Int64(10),
                ScalarValue::Int64(10),
                ScalarValue::Int64(10),
                ScalarValue::Int64(10),
                ScalarValue::Int64(20),
                ScalarValue::Int64(20),
                ScalarValue::Int64(20),
                ScalarValue::Int64(20),
            ],
            "{join_type}: output must be strictly ordered by (k, x)"
        );

        // `GROUP BY k, x` must NOT falsely use `OrderedAggExec` on Inner/Left.
        let agg_schema = Schema::new(vec![
            Field::new("lk", DataType::Int64, false),
            Field::new("lx", DataType::Int64, false),
            Field::new("cnt", DataType::Int64, false),
        ]);
        let agg_kx = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            default_key_positions: vec![],
            default_groups: vec![],
            input: Box::new(join_plan),
            group_exprs: vec![col_ref(l_schema.field(0)), col_ref(l_schema.field(1))],
            aggr_exprs: vec![count_star()],
            mode: HashAggMode::Single,
            schema: agg_schema,
        };
        let (a_out, a_prof) =
            execute_physical_plan(&agg_kx, &ExecutionContext::local(&cfg, &catalog)).unwrap();
        assert!(!profile_has_operator(&a_prof.root, "OrderedAggExec"));
        assert_multiset_exact(
            &collect_rows(&a_out),
            &[
                vec![
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(4),
                ],
                vec![
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(20),
                    ScalarValue::Int64(4),
                ],
            ],
            &format!("R2 P0-2 {join_type} GROUP BY k, x"),
        );
    }

    // `LeftSemi` DOES preserve full `(k, x)` left ordering, so `Sort(k, x)` IS bypassed cleanly.
    let semi_plan = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(PhysicalPlan::Sort {
                input: Box::new(scan_plan("r2p02_l", &l_schema)),
                exprs: vec![
                    SortExpr::new(col_ref(l_schema.field(0)), true, false),
                    SortExpr::new(col_ref(l_schema.field(1)), true, false),
                ],
            }),
            right: Box::new(PhysicalPlan::Sort {
                input: Box::new(scan_plan("r2p02_r", &r_schema)),
                exprs: vec![SortExpr::new(col_ref(r_schema.field(0)), true, false)],
            }),
            join_type: JoinType::LeftSemi,
            on: vec![(col_ref(l_schema.field(0)), col_ref(r_schema.field(0)))],
            null_equals_null: vec![false],
            filter: None,
            schema: l_schema.clone(),
            output_projection: None,
        }),
        exprs: vec![
            SortExpr::new(col_ref(l_schema.field(0)), true, false),
            SortExpr::new(col_ref(l_schema.field(1)), true, false),
        ],
    };
    let (s_out, s_prof) =
        execute_physical_plan(&semi_plan, &ExecutionContext::local(&cfg, &catalog)).unwrap();
    assert_eq!(
        profile_op_name(&s_prof.root),
        "SortMergeJoinExec (LeftSemi)"
    );
    assert_eq!(
        collect_rows(&s_out),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Int64(10)],
            vec![ScalarValue::Int64(1), ScalarValue::Int64(20)],
        ]
    );
}

#[test]
fn reg_r2_p0_3_ie_join_priority_blocks_merge_join_desc_order_propagation() {
    // Inputs sorted `k DESC` with `l.k = r.k AND l.a < r.b AND l.c > r.d` -> runtime dispatches
    // to `IEJoinExec` (which re-sorts ASC NULLS LAST), so `merge_join` MUST NOT claim `k DESC`
    // ordering or bypass outer `Sort(l.k DESC)`!
    let l_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false),
        Field::new("la", DataType::Int64, false),
        Field::new("lc", DataType::Int64, false),
    ])
    .with_global_ids();
    let r_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false),
        Field::new("rb", DataType::Int64, false),
        Field::new("rd", DataType::Int64, false),
    ])
    .with_global_ids();
    let l_batch = RowVector::new(
        Arc::new(l_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(3),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(1),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(10),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let r_batch = RowVector::new(
        Arc::new(r_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(3),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(5),
                    ScalarValue::Int64(5),
                    ScalarValue::Int64(5),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(5),
                    ScalarValue::Int64(5),
                    ScalarValue::Int64(5),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "r2p03_l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "r2p03_l",
                l_schema.clone(),
                vec![l_batch],
            )) as Arc<dyn TableSource>,
        ),
        (
            "r2p03_r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "r2p03_r",
                r_schema.clone(),
                vec![r_batch],
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let mut joined_fields = l_schema.fields.clone();
    joined_fields.extend(r_schema.fields.iter().cloned());
    let joined_schema = Schema::new(joined_fields.into_vec());
    let filter = bin_op(
        bin_op(
            col_ref(l_schema.field(1)),
            BinaryOp::Lt,
            col_ref(r_schema.field(1)),
        ),
        BinaryOp::And,
        bin_op(
            col_ref(l_schema.field(2)),
            BinaryOp::Gt,
            col_ref(r_schema.field(2)),
        ),
    );
    let plan = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(PhysicalPlan::Sort {
                input: Box::new(scan_plan("r2p03_l", &l_schema)),
                exprs: vec![SortExpr::new(col_ref(l_schema.field(0)), false, false)],
            }),
            right: Box::new(PhysicalPlan::Sort {
                input: Box::new(scan_plan("r2p03_r", &r_schema)),
                exprs: vec![SortExpr::new(col_ref(r_schema.field(0)), false, false)],
            }),
            join_type: JoinType::Inner,
            on: vec![(col_ref(l_schema.field(0)), col_ref(r_schema.field(0)))],
            null_equals_null: vec![false],
            filter: Some(filter),
            schema: joined_schema,
            output_projection: None,
        }),
        exprs: vec![SortExpr::new(col_ref(l_schema.field(0)), false, false)],
    };
    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let (out, prof) =
        execute_physical_plan(&plan, &ExecutionContext::local(&cfg, &catalog)).unwrap();
    assert_eq!(
        profile_op_name(&prof.root),
        "SortExec",
        "outer Sort(k DESC) must NOT be bypassed when IEJoinExec takes dispatch priority"
    );
    assert!(profile_has_operator(&prof.root, "IEJoinExec"));
    let ks: Vec<ScalarValue> = collect_rows(&out)
        .into_iter()
        .map(|r| r[0].clone())
        .collect();
    assert_eq!(
        ks,
        vec![
            ScalarValue::Int64(3),
            ScalarValue::Int64(2),
            ScalarValue::Int64(1),
        ],
        "IEJoin + ORDER BY k DESC must output descending order"
    );
}

#[test]
fn reg_r2_p1_1_multicore_declined_merge_join_runs_parallel_hash_join_drivers() {
    use std::sync::atomic::AtomicBool;

    use goose_distributed::test_utils::protocol::wire::OutgoingExchange;
    use goose_distributed::test_utils::shuffle::transport;
    use goose_distributed::test_utils::shuffle::with_streaming_shuffle_with_transport;
    use goose_exec::test_utils::engine::execute_streaming_stage;

    let l_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false),
        Field::new("lv", DataType::Int64, false),
    ])
    .with_global_ids();
    let r_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false),
        Field::new("rv", DataType::Int64, false),
    ])
    .with_global_ids();
    let mut l_batches = Vec::new();
    let mut r_batches = Vec::new();
    for bi in 0..8usize {
        let ks: Vec<ScalarValue> = (0..64)
            .map(|i| ScalarValue::Int64((bi * 64 + i) as i64))
            .collect();
        let vs: Vec<ScalarValue> = (0..64)
            .map(|i| ScalarValue::Int64((bi * 64 + i) as i64 * 3))
            .collect();
        l_batches.push(
            RowVector::new(
                Arc::new(l_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
                ],
            )
            .unwrap(),
        );
        r_batches.push(
            RowVector::new(
                Arc::new(r_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "r2p11_l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "r2p11_l",
                l_schema.clone(),
                l_batches,
            )) as Arc<dyn TableSource>,
        ),
        (
            "r2p11_r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "r2p11_r",
                r_schema.clone(),
                r_batches,
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let mut joined_fields = l_schema.fields.clone();
    joined_fields.extend(r_schema.fields.iter().cloned());
    let joined_schema = Schema::new(joined_fields.into_vec());
    let presorted_join = PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        left: Box::new(PhysicalPlan::Sort {
            input: Box::new(scan_plan("r2p11_l", &l_schema)),
            exprs: vec![SortExpr::new(col_ref(l_schema.field(0)), true, false)],
        }),
        right: Box::new(PhysicalPlan::Sort {
            input: Box::new(scan_plan("r2p11_r", &r_schema)),
            exprs: vec![SortExpr::new(col_ref(r_schema.field(0)), true, false)],
        }),
        join_type: JoinType::Inner,
        on: vec![(col_ref(l_schema.field(0)), col_ref(r_schema.field(0)))],
        null_equals_null: vec![false],
        filter: None,
        schema: joined_schema,
        output_projection: None,
    };

    let mut out = OutgoingExchange::for_targets(
        1,
        goose_ir::Partitioning::Hash(vec![col_ref(l_schema.field(0))], 4),
        vec!["127.0.0.1:9001".into(), "127.0.0.1:9002".into()],
        4,
        None,
        goose_exec::ShuffleWireCompression::Never,
    );
    out.attempt = Some(1);
    let cfg = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(64);
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let cancelled = AtomicBool::new(false);
    let pool = MemoryPool::unbounded();
    let (profile, stats, _) = with_streaming_shuffle_with_transport(
        &out,
        99,
        &cancelled,
        transport(usize::MAX, &pool, None, Some(&|_, _, _| Ok(()))),
        |stream| execute_streaming_stage(&presorted_join, &ctx, stream),
    )
    .unwrap();
    assert!(
        !profile_node_has_operator(&profile, "SortMergeJoinExec"),
        "bare multi-driver join with wide memory must stay on parallel HashJoin, got {}",
        profile.operator
    );
    let schedule = profile
        .metrics
        .output_schedule
        .as_ref()
        .expect("streaming stage records output_schedule");
    assert_eq!(
        schedule.ordered_runs, 0,
        "declined SortMergeJoin must NOT lock pipeline to ordered=true"
    );
    assert!(
        schedule.requested > 1,
        "declined SortMergeJoin must run with parallel drivers > 1 (got requested={})",
        schedule.requested
    );
    let total_rows: u64 = stats.iter().map(|s| s.rows).sum();
    assert_eq!(total_rows, 512);
}

// =============================================================================
// 4d. Audit R3 Regression Tests (BuildSide::Left exclusion + Limit ordered_input)
// =============================================================================

#[test]
fn reg_r3_1_build_side_left_declines_merge_join_order_and_keeps_outer_sort() {
    use goose_exec::planner::LeftBuild;

    let l_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false),
        Field::new("lv", DataType::Int64, false),
    ])
    .with_global_ids();
    let r_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false),
        Field::new("rv", DataType::Int64, false),
    ])
    .with_global_ids();
    let l_batch = RowVector::new(
        Arc::new(l_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(1..=16i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(1..=16i64)
                    .map(|k| ScalarValue::Int64(k * 10))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let r_batch = RowVector::new(
        Arc::new(r_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(1..=16i64)
                    .filter(|k| k % 2 == 0)
                    .map(ScalarValue::Int64)
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(1..=16i64)
                    .filter(|k| k % 2 == 0)
                    .map(|k| ScalarValue::Int64(k * 100))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "r3_l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "r3_l",
                l_schema.clone(),
                vec![l_batch],
            )) as Arc<dyn TableSource>,
        ),
        (
            "r3_r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "r3_r",
                r_schema.clone(),
                vec![r_batch],
            )) as Arc<dyn TableSource>,
        ),
    ]);

    // `BuildSide::Left(LeftBuild::Membership)` intercepts in `decompose.rs` as a reversed semi
    // join, so `compatible_merge_join_order()` MUST decline it and keep outer `Sort(lk DESC)`!
    let plan = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::HashJoin {
            build_side: BuildSide::Left(LeftBuild::Membership {
                keys: vec![(0, "lk".to_owned())],
                base: 16,
                replay_bytes: 512,
            }),
            left: Box::new(PhysicalPlan::Sort {
                input: Box::new(scan_plan("r3_l", &l_schema)),
                exprs: vec![SortExpr::new(col_ref(l_schema.field(0)), false, false)],
            }),
            right: Box::new(PhysicalPlan::Sort {
                input: Box::new(scan_plan("r3_r", &r_schema)),
                exprs: vec![SortExpr::new(col_ref(r_schema.field(0)), false, false)],
            }),
            join_type: JoinType::LeftSemi,
            on: vec![(col_ref(l_schema.field(0)), col_ref(r_schema.field(0)))],
            null_equals_null: vec![false],
            filter: None,
            schema: l_schema.clone(),
            output_projection: None,
        }),
        exprs: vec![SortExpr::new(col_ref(l_schema.field(0)), false, false)],
    };
    let cfg = ExecutionConfig::default().with_num_drivers(4);
    let (out, prof) =
        execute_physical_plan(&plan, &ExecutionContext::local(&cfg, &catalog)).unwrap();
    assert_eq!(
        profile_op_name(&prof.root),
        "SortExec",
        "BuildSide::Left must NOT claim SortMergeJoin order or bypass outer Sort"
    );
    assert!(!profile_has_operator(&prof.root, "SortMergeJoinExec"));
    let ks: Vec<ScalarValue> = collect_rows(&out)
        .into_iter()
        .map(|r| r[0].clone())
        .collect();
    let expected: Vec<ScalarValue> = (1..=16i64)
        .rev()
        .filter(|k| k % 2 == 0)
        .map(ScalarValue::Int64)
        .collect();
    assert_eq!(ks, expected);
}

#[test]
fn reg_r3_2_unordered_limit_over_hash_join_probe_clears_ordered_input_and_stays_parallel() {
    use std::sync::atomic::AtomicBool;

    use goose_distributed::test_utils::protocol::wire::OutgoingExchange;
    use goose_distributed::test_utils::shuffle::transport;
    use goose_distributed::test_utils::shuffle::with_streaming_shuffle_with_transport;
    use goose_exec::test_utils::engine::execute_streaming_stage;

    let l_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false),
        Field::new("lv", DataType::Int64, false),
    ])
    .with_global_ids();
    let r_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false),
        Field::new("rv", DataType::Int64, false),
    ])
    .with_global_ids();
    let mut l_batches = Vec::new();
    let mut r_batches = Vec::new();
    for bi in 0..8usize {
        let ks: Vec<ScalarValue> = (0..64)
            .map(|i| ScalarValue::Int64((bi * 64 + i) as i64))
            .collect();
        let vs: Vec<ScalarValue> = (0..64)
            .map(|i| ScalarValue::Int64((bi * 64 + i) as i64 * 5))
            .collect();
        l_batches.push(
            RowVector::new(
                Arc::new(l_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
                ],
            )
            .unwrap(),
        );
        r_batches.push(
            RowVector::new(
                Arc::new(r_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "r3l_l".to_owned(),
            Arc::new(MemoryTableSource::new("r3l_l", l_schema.clone(), l_batches))
                as Arc<dyn TableSource>,
        ),
        (
            "r3l_r".to_owned(),
            Arc::new(MemoryTableSource::new("r3l_r", r_schema.clone(), r_batches))
                as Arc<dyn TableSource>,
        ),
    ]);
    let mut joined_fields = l_schema.fields.clone();
    joined_fields.extend(r_schema.fields.iter().cloned());
    let joined_schema = Schema::new(joined_fields.into_vec());

    // `Limit` over a `HashJoin` whose left is sorted ASC and right is unsorted -> stays on
    // parallel `HashJoinProbe`, so `Limit.ordered_input` MUST be cleared and drivers > 1!
    let plan = PhysicalPlan::Limit {
        input: Box::new(PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(PhysicalPlan::Sort {
                input: Box::new(scan_plan("r3l_l", &l_schema)),
                exprs: vec![SortExpr::new(col_ref(l_schema.field(0)), true, false)],
            }),
            right: Box::new(scan_plan("r3l_r", &r_schema)),
            join_type: JoinType::Inner,
            on: vec![(col_ref(l_schema.field(0)), col_ref(r_schema.field(0)))],
            null_equals_null: vec![false],
            filter: None,
            schema: joined_schema,
            output_projection: None,
        }),
        skip: 0,
        fetch: Some(256),
    };

    let mut out = OutgoingExchange::for_targets(
        1,
        goose_ir::Partitioning::Hash(vec![col_ref(l_schema.field(0))], 4),
        vec!["127.0.0.1:9001".into(), "127.0.0.1:9002".into()],
        4,
        None,
        goose_exec::ShuffleWireCompression::Never,
    );
    out.attempt = Some(1);
    let cfg = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(64);
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let cancelled = AtomicBool::new(false);
    let pool = MemoryPool::unbounded();
    let (profile, stats, _) = with_streaming_shuffle_with_transport(
        &out,
        100,
        &cancelled,
        transport(usize::MAX, &pool, None, Some(&|_, _, _| Ok(()))),
        |stream| execute_streaming_stage(&plan, &ctx, stream),
    )
    .unwrap();
    assert!(!profile_node_has_operator(&profile, "SortMergeJoinExec"));
    let schedule = profile
        .metrics
        .output_schedule
        .as_ref()
        .expect("streaming stage records output_schedule");
    assert_eq!(
        schedule.ordered_runs, 0,
        "unordered Limit over HashJoinProbe must NOT lock pipeline to ordered=true"
    );
    assert!(
        schedule.requested > 1,
        "unordered Limit over HashJoinProbe must keep parallel drivers > 1 (got requested={})",
        schedule.requested
    );
    let total_rows: u64 = stats.iter().map(|s| s.rows).sum();
    assert_eq!(total_rows, 256);
}

// =============================================================================
// 5. Release Performance Benchmarks (`cargo test --release -- --ignored --nocapture`)
// =============================================================================

#[test]
#[ignore = "Release performance benchmark; run with --release --ignored --nocapture"]
fn bench_d2b_release_suite() {
    let mut rng = Rng::new(0xD2B0_9999);
    let cfg = ExecutionConfig::default().with_num_drivers(4);

    // -------------------------------------------------------------------------
    // 1. 100K x 100K Interval-Overlap RangeJoin (`a.ts BETWEEN b.start AND b.end`)
    // -------------------------------------------------------------------------
    let n_ie = 100_000usize;
    let chunk = 4096usize;
    let l_ie_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
    ])
    .with_global_ids();
    let r_ie_schema = Schema::new(vec![
        Field::new("rid", DataType::Int64, false),
        Field::new("s", DataType::Int64, false),
        Field::new("e", DataType::Int64, false),
    ])
    .with_global_ids();

    let mut l_ie_batches = Vec::new();
    let mut r_ie_batches = Vec::new();
    let mut l_ts_raw = Vec::with_capacity(n_ie);
    let mut r_s_raw = Vec::with_capacity(n_ie);
    let mut r_e_raw = Vec::with_capacity(n_ie);
    let mut pos = 0usize;
    while pos < n_ie {
        let len = (n_ie - pos).min(chunk);
        let mut ids = Vec::with_capacity(len);
        let mut ts = Vec::with_capacity(len);
        let mut rids = Vec::with_capacity(len);
        let mut ss = Vec::with_capacity(len);
        let mut es = Vec::with_capacity(len);
        for i in 0..len {
            let r = rng.next_u64();
            let id = (pos + i) as i64;
            let t = (r % 2_000_000) as i64;
            let s = ((r >> 16) % 2_000_000) as i64;
            let e = s + 100; // ~5 matches per left row -> ~500k output pairs
            ids.push(ScalarValue::Int64(id));
            ts.push(ScalarValue::Int64(t));
            l_ts_raw.push(t);
            rids.push(ScalarValue::Int64(id));
            ss.push(ScalarValue::Int64(s));
            es.push(ScalarValue::Int64(e));
            r_s_raw.push(s);
            r_e_raw.push(e);
        }
        l_ie_batches.push(
            RowVector::new(
                Arc::new(l_ie_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &ts).unwrap(),
                ],
            )
            .unwrap(),
        );
        r_ie_batches.push(
            RowVector::new(
                Arc::new(r_ie_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &rids).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &ss).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &es).unwrap(),
                ],
            )
            .unwrap(),
        );
        pos += len;
    }
    let ie_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "ie_l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "ie_l",
                l_ie_schema.clone(),
                l_ie_batches,
            )) as Arc<dyn TableSource>,
        ),
        (
            "ie_r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "ie_r",
                r_ie_schema.clone(),
                r_ie_batches,
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let mut ie_out_fields = l_ie_schema.fields.clone();
    ie_out_fields.extend(r_ie_schema.fields.iter().cloned());
    let ie_plan = PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        left: Box::new(scan_plan("ie_l", &l_ie_schema)),
        right: Box::new(scan_plan("ie_r", &r_ie_schema)),
        join_type: JoinType::Inner,
        on: vec![],
        null_equals_null: vec![],
        filter: Some(Expr::Between {
            expr: Box::new(col_ref(l_ie_schema.field(1))),
            negated: false,
            low: Box::new(col_ref(r_ie_schema.field(1))),
            high: Box::new(col_ref(r_ie_schema.field(2))),
        }),
        schema: Schema::new(ie_out_fields.into_vec()),
        output_projection: None,
    };
    let t0 = Instant::now();
    let (ie_out, ie_prof) =
        execute_physical_plan(&ie_plan, &ExecutionContext::local(&cfg, &ie_cat)).unwrap();
    let ie_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let ie_matches: usize = ie_out.iter().map(RowVector::active_rows).sum();
    assert!(profile_has_operator(&ie_prof.root, "RangeJoinExec"));

    // Baseline nested-loop on 2,000 x 100,000 (scaled x50 to 100K x 100K to keep bench fast).
    let sample_l = 2_000usize;
    let t0b = Instant::now();
    let mut nl_hits = 0usize;
    for &t in &l_ts_raw[..sample_l] {
        for (&s, &e) in r_s_raw.iter().zip(r_e_raw.iter()) {
            if t >= s && t <= e {
                nl_hits += 1;
            }
        }
    }
    let nl_scaled_ms = t0b.elapsed().as_secs_f64() * 1000.0 * (n_ie as f64 / sample_l as f64);
    assert!(nl_hits > 0 && ie_matches > 0);
    eprintln!(
        "[D2B-BENCH] 1. 100K x 100K Interval-Overlap RangeJoin ({ie_matches} matches): range_join={ie_ms:.2} ms vs nested_loop_est={nl_scaled_ms:.2} ms ({:.1}x)",
        nl_scaled_ms / ie_ms
    );

    // -------------------------------------------------------------------------
    // 2. Pre-Sorted 200K x 200K SortMergeJoin vs HashJoin
    // -------------------------------------------------------------------------
    let n_smj = 200_000usize;
    let smj_l_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false),
        Field::new("lv", DataType::Int64, false),
    ])
    .with_global_ids();
    let smj_r_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false),
        Field::new("rv", DataType::Int64, false),
    ])
    .with_global_ids();
    let mut smj_l_batches = Vec::new();
    let mut smj_r_batches = Vec::new();
    let mut p = 0usize;
    while p < n_smj {
        let len = (n_smj - p).min(chunk);
        let mut lk = Vec::with_capacity(len);
        let mut lv = Vec::with_capacity(len);
        let mut rk = Vec::with_capacity(len);
        let mut rv = Vec::with_capacity(len);
        for i in 0..len {
            let k = (p + i) as i64;
            lk.push(ScalarValue::Int64(k));
            lv.push(ScalarValue::Int64(k * 3));
            rk.push(ScalarValue::Int64(k));
            rv.push(ScalarValue::Int64(k * 7));
        }
        smj_l_batches.push(
            RowVector::new(
                Arc::new(smj_l_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &lk).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &lv).unwrap(),
                ],
            )
            .unwrap(),
        );
        smj_r_batches.push(
            RowVector::new(
                Arc::new(smj_r_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &rk).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &rv).unwrap(),
                ],
            )
            .unwrap(),
        );
        p += len;
    }
    let smj_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "smj_bl".to_owned(),
            Arc::new(MemoryTableSource::new(
                "smj_bl",
                smj_l_schema.clone(),
                smj_l_batches,
            )) as Arc<dyn TableSource>,
        ),
        (
            "smj_br".to_owned(),
            Arc::new(MemoryTableSource::new(
                "smj_br",
                smj_r_schema.clone(),
                smj_r_batches,
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let mut smj_out_fields = smj_l_schema.fields.clone();
    smj_out_fields.extend(smj_r_schema.fields.iter().cloned());
    let smj_out_schema = Schema::new(smj_out_fields.into_vec());
    let smj_plan = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(PhysicalPlan::Sort {
                input: Box::new(scan_plan("smj_bl", &smj_l_schema)),
                exprs: vec![SortExpr::new(col_ref(smj_l_schema.field(0)), true, false)],
            }),
            right: Box::new(PhysicalPlan::Sort {
                input: Box::new(scan_plan("smj_br", &smj_r_schema)),
                exprs: vec![SortExpr::new(col_ref(smj_r_schema.field(0)), true, false)],
            }),
            join_type: JoinType::Inner,
            on: vec![(
                col_ref(smj_l_schema.field(0)),
                col_ref(smj_r_schema.field(0)),
            )],
            null_equals_null: vec![false],
            filter: None,
            schema: smj_out_schema.clone(),
            output_projection: None,
        }),
        exprs: vec![SortExpr::new(col_ref(smj_l_schema.field(0)), true, false)],
    };
    let hj_sort_plan = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(scan_plan("smj_bl", &smj_l_schema)),
            right: Box::new(scan_plan("smj_br", &smj_r_schema)),
            join_type: JoinType::Inner,
            on: vec![(
                col_ref(smj_l_schema.field(0)),
                col_ref(smj_r_schema.field(0)),
            )],
            null_equals_null: vec![false],
            filter: None,
            schema: smj_out_schema,
            output_projection: None,
        }),
        exprs: vec![SortExpr::new(col_ref(smj_l_schema.field(0)), true, false)],
    };
    let t1 = Instant::now();
    let (smj_out, smj_prof) =
        execute_physical_plan(&smj_plan, &ExecutionContext::local(&cfg, &smj_cat)).unwrap();
    let smj_ms = t1.elapsed().as_secs_f64() * 1000.0;
    assert!(profile_has_operator(&smj_prof.root, "SortMergeJoinExec"));
    assert_eq!(profile_op_name(&smj_prof.root), "SortMergeJoinExec (Inner)");
    let t1b = Instant::now();
    let (hj_out, hj_prof) =
        execute_physical_plan(&hj_sort_plan, &ExecutionContext::local(&cfg, &smj_cat)).unwrap();
    let hj_ms = t1b.elapsed().as_secs_f64() * 1000.0;
    let smj_op_ms = profile_wall_ms(&smj_prof.root);
    let hj_sort_op_ms = profile_wall_ms(&hj_prof.root);
    assert_eq!(
        smj_out.iter().map(RowVector::active_rows).sum::<usize>(),
        hj_out.iter().map(RowVector::active_rows).sum::<usize>()
    );
    eprintln!(
        "[D2B-BENCH] 2. Pre-sorted 200K x 200K Join + ORDER BY lk (outer Sort bypassed): smj_op={smj_op_ms:.2} ms vs hj_then_sort_e2e={hj_ms:.2} ms (outer_sort_only={hj_sort_op_ms:.2} ms, e2e_with_input_sorts={smj_ms:.2} ms)"
    );

    // -------------------------------------------------------------------------
    // 3. Pre-Sorted 512K-Row High-Cardinality (128K groups) OrderedAgg vs HashAgg
    // -------------------------------------------------------------------------
    let n_ord = 512_000usize;
    let ord_schema = Schema::new(vec![
        Field::new("g", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ])
    .with_global_ids();
    let mut ord_batches = Vec::new();
    let mut op = 0usize;
    while op < n_ord {
        let len = (n_ord - op).min(chunk);
        let mut gs = Vec::with_capacity(len);
        let mut vs = Vec::with_capacity(len);
        for i in 0..len {
            let row = (op + i) as i64;
            gs.push(ScalarValue::Int64(row / 4));
            vs.push(ScalarValue::Int64(row & 255));
        }
        ord_batches.push(
            RowVector::new(
                Arc::new(ord_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &gs).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
                ],
            )
            .unwrap(),
        );
        op += len;
    }
    let ord_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "ord_b".to_owned(),
        Arc::new(MemoryTableSource::new(
            "ord_b",
            ord_schema.clone(),
            ord_batches,
        )) as Arc<dyn TableSource>,
    )]);
    let ord_out_schema = Schema::new(vec![
        Field::new("g", DataType::Int64, false),
        Field::new("cnt", DataType::Int64, false),
        Field::new("s", DataType::Int64, true),
    ]);
    let ord_agg_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(PhysicalPlan::Sort {
            input: Box::new(scan_plan("ord_b", &ord_schema)),
            exprs: vec![SortExpr::new(col_ref(ord_schema.field(0)), true, false)],
        }),
        group_exprs: vec![col_ref(ord_schema.field(0))],
        aggr_exprs: vec![
            count_star(),
            agg_expr(
                AggFunc::Sum,
                Some(col_ref(ord_schema.field(1))),
                DataType::Int64,
            ),
        ],
        mode: HashAggMode::Single,
        schema: ord_out_schema.clone(),
    };
    let hash_agg_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(scan_plan("ord_b", &ord_schema)),
        group_exprs: vec![col_ref(ord_schema.field(0))],
        aggr_exprs: vec![
            count_star(),
            agg_expr(
                AggFunc::Sum,
                Some(col_ref(ord_schema.field(1))),
                DataType::Int64,
            ),
        ],
        mode: HashAggMode::Single,
        schema: ord_out_schema,
    };
    let t2 = Instant::now();
    let (oa_out, oa_prof) =
        execute_physical_plan(&ord_agg_plan, &ExecutionContext::local(&cfg, &ord_cat)).unwrap();
    let oa_ms = t2.elapsed().as_secs_f64() * 1000.0;
    assert!(profile_has_operator(&oa_prof.root, "OrderedAggExec"));
    let t2b = Instant::now();
    let (ha_out, ha_prof) =
        execute_physical_plan(&hash_agg_plan, &ExecutionContext::local(&cfg, &ord_cat)).unwrap();
    let ha_ms = t2b.elapsed().as_secs_f64() * 1000.0;
    let oa_op_ms = profile_wall_ms(&oa_prof.root);
    let ha_op_ms = profile_wall_ms(&ha_prof.root);
    assert_eq!(
        oa_out.iter().map(RowVector::active_rows).sum::<usize>(),
        ha_out.iter().map(RowVector::active_rows).sum::<usize>()
    );
    eprintln!(
        "[D2B-BENCH] 3. Pre-sorted 512K rows / 128K groups Agg: ordered_agg_op={oa_op_ms:.2} ms vs hash_agg_op={ha_op_ms:.2} ms ({:.2}x) | e2e_with_sort={oa_ms:.2} ms vs ha_e2e={ha_ms:.2} ms",
        ha_op_ms / oa_op_ms.max(0.001)
    );

    // -------------------------------------------------------------------------
    // 4. Multi-Column Small-Domain PerfectHashAggregate (1M rows, 3-col integer)
    // -------------------------------------------------------------------------
    let n_ph = 1_048_576usize;
    let ph_schema = Schema::new(vec![
        Field::new("yr", DataType::Int32, false),
        Field::new("mo", DataType::Int32, false),
        Field::new("st", DataType::Int32, false),
        Field::new("amt", DataType::Int64, false),
    ])
    .with_global_ids();
    let mut ph_batches = Vec::new();
    let mut pp = 0usize;
    while pp < n_ph {
        let len = (n_ph - pp).min(chunk);
        let mut yr = Vec::with_capacity(len);
        let mut mo = Vec::with_capacity(len);
        let mut st = Vec::with_capacity(len);
        let mut amt = Vec::with_capacity(len);
        for _ in 0..len {
            let r = rng.next_u64();
            yr.push(ScalarValue::Int32(2020 + (r % 6) as i32));
            mo.push(ScalarValue::Int32(1 + ((r >> 8) % 12) as i32));
            st.push(ScalarValue::Int32(((r >> 16) % 10) as i32));
            amt.push(ScalarValue::Int64(((r >> 24) % 10_000) as i64));
        }
        ph_batches.push(
            RowVector::new(
                Arc::new(ph_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int32, &yr).unwrap(),
                    Vector::from_scalars(&DataType::Int32, &mo).unwrap(),
                    Vector::from_scalars(&DataType::Int32, &st).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &amt).unwrap(),
                ],
            )
            .unwrap(),
        );
        pp += len;
    }
    let ph_bounds = HashMap::from([
        ("yr".to_owned(), (2020i128, 2025i128)),
        ("mo".to_owned(), (1i128, 12i128)),
        ("st".to_owned(), (0i128, 9i128)),
    ]);
    let ph_bounded: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "ph_t".to_owned(),
        Arc::new(BoundedMemoryTable::new(
            "ph_t",
            ph_schema.clone(),
            ph_batches.clone(),
            ph_bounds,
        )) as Arc<dyn TableSource>,
    )]);
    let ph_plain: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "ph_t".to_owned(),
        Arc::new(BoundedMemoryTable::new(
            "ph_t",
            ph_schema.clone(),
            ph_batches,
            HashMap::new(),
        )) as Arc<dyn TableSource>,
    )]);
    let ph_out_schema = Schema::new(vec![
        Field::new("yr", DataType::Int32, false),
        Field::new("mo", DataType::Int32, false),
        Field::new("st", DataType::Int32, false),
        Field::new("cnt", DataType::Int64, false),
        Field::new("s", DataType::Int64, true),
    ]);
    let ph_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(scan_plan("ph_t", &ph_schema)),
        group_exprs: vec![
            col_ref(ph_schema.field(0)),
            col_ref(ph_schema.field(1)),
            col_ref(ph_schema.field(2)),
        ],
        aggr_exprs: vec![
            count_star(),
            agg_expr(
                AggFunc::Sum,
                Some(col_ref(ph_schema.field(3))),
                DataType::Int64,
            ),
        ],
        mode: HashAggMode::Single,
        schema: ph_out_schema,
    };
    let t3 = Instant::now();
    let (ph_out, ph_prof) =
        execute_physical_plan(&ph_plan, &ExecutionContext::local(&cfg, &ph_bounded)).unwrap();
    let ph_ms = t3.elapsed().as_secs_f64() * 1000.0;
    assert!(profile_has_operator(&ph_prof.root, "[perfect_hash]"));
    let t3b = Instant::now();
    let (plain_out, plain_prof) =
        execute_physical_plan(&ph_plan, &ExecutionContext::local(&cfg, &ph_plain)).unwrap();
    let plain_ms = t3b.elapsed().as_secs_f64() * 1000.0;
    assert!(!profile_has_operator(&plain_prof.root, "[perfect_hash]"));
    assert_eq!(
        ph_out.iter().map(RowVector::active_rows).sum::<usize>(),
        plain_out.iter().map(RowVector::active_rows).sum::<usize>()
    );
    eprintln!(
        "[D2B-BENCH] 4. Multi-col Small-Domain (1M rows, yr/mo/st, 720 groups): perfect_hash={ph_ms:.2} ms vs row_hash_agg={plain_ms:.2} ms ({:.2}x)",
        plain_ms / ph_ms
    );
}
