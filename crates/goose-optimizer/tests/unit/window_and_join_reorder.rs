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

use std::collections::HashMap;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::TableStatistics;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::col_ref;
use goose_ir::join_condition;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::stats::ColumnStatistics;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_optimizer::Optimizer;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::ReorderWindows;
use goose_optimizer::verify::Phase;
use goose_optimizer::verify::verify_plan;

fn bound_field(table: &str, name: &str, dt: DataType, nullable: bool) -> Field {
    Field::new(name, dt, nullable)
        .with_qualifier(table)
        .with_id(next_column_id())
}

fn eq(l: Expr, r: Expr) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(l),
        op: BinaryOp::Eq,
        right: Box::new(r),
        data_type: DataType::Boolean,
    }
}

fn lt(l: Expr, r: Expr) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(l),
        op: BinaryOp::Lt,
        right: Box::new(r),
        data_type: DataType::Boolean,
    }
}

fn or_expr(l: Expr, r: Expr) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(l),
        op: BinaryOp::Or,
        right: Box::new(r),
        data_type: DataType::Boolean,
    }
}

fn window_stage(
    input: LogicalPlan,
    exprs: Vec<WindowExpr>,
    names: &[&str],
    partition_limit: Option<usize>,
) -> LogicalPlan {
    let base_len = input.schema().len();
    let mut schema =
        WindowExpr::stage_schema(&exprs, names, partition_limit, &input.schema()).unwrap();
    for f in &mut schema.fields[base_len..] {
        f.id = next_column_id();
    }
    LogicalPlan::Window {
        input: Box::new(input),
        window_exprs: exprs,
        partition_limit,
        schema,
    }
}

fn win_expr(
    func: WindowFunc,
    args: Vec<Expr>,
    partition_by: Vec<Expr>,
    order_by: Vec<SortExpr>,
    data_type: DataType,
) -> WindowExpr {
    WindowExpr {
        func,
        args,
        partition_by,
        order_by,
        frame: None,
        filter: None,
        ignore_nulls: false,
        data_type,
    }
}

fn count_windows(plan: &LogicalPlan) -> Vec<(Vec<Expr>, Vec<SortExpr>, usize)> {
    let mut out = Vec::new();
    let mut cur = plan;
    loop {
        match cur {
            LogicalPlan::Project { input, .. } => cur = input,
            LogicalPlan::Window {
                input,
                window_exprs,
                ..
            } => {
                out.push((
                    window_exprs[0].partition_by.clone(),
                    window_exprs[0].order_by.clone(),
                    window_exprs.len(),
                ));
                cur = input;
            }
            _ => break,
        }
    }
    out.reverse();
    out
}

#[test]
fn reorder_windows_absorbs_order_free_agg_and_orders_prefix_chains_finest_first() {
    let a = bound_field("t", "a", DataType::Int64, false);
    let b = bound_field("t", "b", DataType::Int64, false);
    let c = bound_field("t", "c", DataType::Int64, false);
    let x = bound_field("t", "x", DataType::Int64, false);
    let v = bound_field("t", "v", DataType::Int64, false);
    let scan = LogicalPlan::TableScan(TableScanSpec::new(
        "t",
        Schema::new(vec![a.clone(), b.clone(), c.clone(), x.clone(), v.clone()]),
    ));

    // Original stack (bottom -> top):
    // 0: SUM(v) OVER (PARTITION BY a)
    // 1: ROW_NUMBER() OVER (PARTITION BY x ORDER BY c)
    // 2: SUM(v) OVER (PARTITION BY a ORDER BY b)
    // 3: ROW_NUMBER() OVER (PARTITION BY a ORDER BY b, c)
    let w0 = window_stage(
        scan,
        vec![win_expr(
            WindowFunc::Sum,
            vec![col_ref(&v)],
            vec![col_ref(&a)],
            vec![],
            DataType::Int64,
        )],
        &["sum_a"],
        None,
    );
    let w1 = window_stage(
        w0,
        vec![win_expr(
            WindowFunc::RowNumber,
            vec![],
            vec![col_ref(&x)],
            vec![SortExpr::new(col_ref(&c), true, false)],
            DataType::Int64,
        )],
        &["rn_x"],
        None,
    );
    let w2 = window_stage(
        w1,
        vec![win_expr(
            WindowFunc::Sum,
            vec![col_ref(&v)],
            vec![col_ref(&a)],
            vec![SortExpr::new(col_ref(&b), true, false)],
            DataType::Int64,
        )],
        &["sum_ab"],
        None,
    );
    let w3 = window_stage(
        w2,
        vec![win_expr(
            WindowFunc::RowNumber,
            vec![],
            vec![col_ref(&a)],
            vec![
                SortExpr::new(col_ref(&b), true, false),
                SortExpr::new(col_ref(&c), true, false),
            ],
            DataType::Int64,
        )],
        &["rn_abc"],
        None,
    );

    let (rewritten, changed) = ReorderWindows.optimize(w3).unwrap();
    assert!(
        changed,
        "ReorderWindows must merge & reorder prefix-compatible windows"
    );
    verify_plan(&rewritten, Phase::Bound).unwrap();

    // Must drop from 4 stages to 3 stages (`sum_a` folded into `(a; b, c)` stage).
    let stages = count_windows(&rewritten);
    assert_eq!(
        stages.len(),
        3,
        "expected 3 merged/reordered stages, got {stages:?}"
    );
    // Bottom stage: PARTITION BY a ORDER BY b, c (2 window exprs: rn_abc + absorbed sum_a).
    assert_eq!(stages[0].0, vec![col_ref(&a)]);
    assert_eq!(stages[0].1.len(), 2);
    assert_eq!(stages[0].2, 2);
    // Middle stage: PARTITION BY a ORDER BY b (prefix of bottom stage!).
    assert_eq!(stages[1].0, vec![col_ref(&a)]);
    assert_eq!(stages[1].1.len(), 1);
    // Top stage: PARTITION BY x ORDER BY c.
    assert_eq!(stages[2].0, vec![col_ref(&x)]);

    // Must be strictly idempotent.
    let (_, changed_again) = ReorderWindows.optimize(rewritten).unwrap();
    assert!(!changed_again, "ReorderWindows must be idempotent");
}

#[test]
fn reorder_windows_respects_data_dependency_partition_limit_and_sort_direction() {
    let a = bound_field("t", "a", DataType::Int64, false);
    let b = bound_field("t", "b", DataType::Int64, false);
    let c = bound_field("t", "c", DataType::Int64, false);
    let scan = LogicalPlan::TableScan(TableScanSpec::new(
        "t",
        Schema::new(vec![a.clone(), b.clone(), c.clone()]),
    ));

    // 1. Data dependency: upper window depends on lower window's output column.
    let lower = window_stage(
        scan.clone(),
        vec![win_expr(
            WindowFunc::Sum,
            vec![col_ref(&b)],
            vec![col_ref(&a)],
            vec![],
            DataType::Int64,
        )],
        &["s1"],
        None,
    );
    let s1_field = lower.schema().fields.last().unwrap().clone();
    let upper = window_stage(
        lower,
        vec![win_expr(
            WindowFunc::RowNumber,
            vec![],
            vec![col_ref(&a)],
            vec![SortExpr::new(col_ref(&s1_field), true, false)],
            DataType::Int64,
        )],
        &["rn"],
        None,
    );
    let (_, changed) = ReorderWindows.optimize(upper).unwrap();
    assert!(
        !changed,
        "dependent windows must never be merged or reordered"
    );

    // 2. Partition limit barrier must not be crossed.
    let limited = window_stage(
        scan.clone(),
        vec![win_expr(
            WindowFunc::RowNumber,
            vec![],
            vec![col_ref(&a)],
            vec![SortExpr::new(col_ref(&b), true, false)],
            DataType::Int64,
        )],
        &["rn_lim"],
        Some(5),
    );
    let above_limit = window_stage(
        limited,
        vec![win_expr(
            WindowFunc::RowNumber,
            vec![],
            vec![col_ref(&a)],
            vec![
                SortExpr::new(col_ref(&b), true, false),
                SortExpr::new(col_ref(&c), true, false),
            ],
            DataType::Int64,
        )],
        &["rn_after"],
        None,
    );
    let (_, changed) = ReorderWindows.optimize(above_limit).unwrap();
    assert!(!changed, "must not reorder across partition_limit");

    // 3. Opposite sort direction (`ASC` vs `DESC`) must never merge as identical.
    let asc_stage = window_stage(
        scan,
        vec![win_expr(
            WindowFunc::RowNumber,
            vec![],
            vec![col_ref(&a)],
            vec![SortExpr::new(col_ref(&b), true, false)],
            DataType::Int64,
        )],
        &["rn_asc"],
        None,
    );
    let desc_stage = window_stage(
        asc_stage,
        vec![win_expr(
            WindowFunc::Rank,
            vec![],
            vec![col_ref(&a)],
            vec![SortExpr::new(col_ref(&b), false, false)],
            DataType::Int64,
        )],
        &["rk_desc"],
        None,
    );
    let (out, _) = ReorderWindows.optimize(desc_stage).unwrap();
    assert_eq!(
        count_windows(&out).len(),
        2,
        "ASC vs DESC stages must stay separate"
    );
}

struct MapStats {
    rows: HashMap<String, u64>,
    ndvs: HashMap<(String, String), u64>,
}

impl MapStats {
    fn new() -> Self {
        Self {
            rows: HashMap::new(),
            ndvs: HashMap::new(),
        }
    }

    fn with_table(mut self, name: &str, rows: u64) -> Self {
        self.rows.insert(name.to_owned(), rows);
        self
    }

    fn with_ndv(mut self, table: &str, col: &str, ndv: u64) -> Self {
        self.ndvs.insert((table.to_owned(), col.to_owned()), ndv);
        self
    }
}

impl StatisticsProvider for MapStats {
    fn table_stats(&self, table: &str) -> Option<TableStatistics> {
        let n = *self.rows.get(table)?;
        Some(TableStatistics {
            num_rows: Some(Estimate::Exact {
                value: n,
                source: Provenance::Catalog,
            }),
            total_byte_size: None,
        })
    }

    fn column_stats(&self, table: &str, col: &str) -> Option<ColumnStatistics> {
        let ndv = *self.ndvs.get(&(table.to_owned(), col.to_owned()))?;
        Some(ColumnStatistics {
            distinct_count: Some(Estimate::Exact {
                value: ndv,
                source: Provenance::Catalog,
            }),
            null_count: Some(0),
            ..Default::default()
        })
    }
}

fn make_join(
    left: LogicalPlan,
    right: LogicalPlan,
    jt: JoinType,
    cond: Option<Expr>,
) -> LogicalPlan {
    let schema = Schema::new(jt.output_columns(
        left.schema().fields,
        right.schema().fields.iter().cloned(),
        |f| f.nullable = true,
    ));
    LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: JoinKind::Regular(jt),
        condition: cond,
        schema,
    }
}

fn join_types_preorder(plan: &LogicalPlan) -> Vec<JoinType> {
    let mut out = Vec::new();
    fn walk(plan: &LogicalPlan, out: &mut Vec<JoinType>) {
        if let LogicalPlan::Join {
            kind: JoinKind::Regular(jt),
            ..
        } = plan
        {
            out.push(*jt);
        }
        for child in plan.children() {
            walk(child, out);
        }
    }
    walk(plan, &mut out);
    out
}

fn leaf_tables(plan: &LogicalPlan) -> Vec<String> {
    let mut out = Vec::new();
    fn walk(plan: &LogicalPlan, out: &mut Vec<String>) {
        if let LogicalPlan::TableScan(spec) = plan {
            out.push(spec.table_name.clone());
        }
        for child in plan.children() {
            walk(child, out);
        }
    }
    walk(plan, &mut out);
    out.sort();
    out
}

fn first_join(plan: &LogicalPlan) -> Option<(&LogicalPlan, &LogicalPlan, JoinType)> {
    match plan {
        LogicalPlan::Join {
            left,
            right,
            kind: JoinKind::Regular(jt),
            ..
        } => Some((left.as_ref(), right.as_ref(), *jt)),
        _ => plan.children().into_iter().find_map(first_join),
    }
}

#[test]
fn hypergraph_reorders_selective_inner_and_semi_below_left_join_and_guards_conflicts() {
    let fk1 = bound_field("fact", "k1", DataType::Int64, false);
    let fk2 = bound_field("fact", "k2", DataType::Int64, false);
    let fact = LogicalPlan::TableScan(TableScanSpec::new(
        "fact",
        Schema::new(vec![fk1.clone(), fk2.clone()]),
    ));

    let bk1 = bound_field("big_dim", "k1", DataType::Int64, false);
    let bv = bound_field("big_dim", "v", DataType::Int64, false);
    let big_dim = LogicalPlan::TableScan(TableScanSpec::new(
        "big_dim",
        Schema::new(vec![bk1.clone(), bv.clone()]),
    ));

    let tk2 = bound_field("tiny", "k2", DataType::Int64, false);
    let tflag = bound_field("tiny", "flag", DataType::Int64, false);
    let tiny = LogicalPlan::TableScan(TableScanSpec::new(
        "tiny",
        Schema::new(vec![tk2.clone(), tflag.clone()]),
    ));

    let stats = MapStats::new()
        .with_table("fact", 100_000)
        .with_table("big_dim", 50_000)
        .with_table("tiny", 50)
        .with_ndv("fact", "k1", 50_000)
        .with_ndv("big_dim", "k1", 50_000)
        .with_ndv("fact", "k2", 10_000)
        .with_ndv("tiny", "k2", 50);

    // 1. Positive L-Asscom: `(fact LEFT JOIN big_dim) INNER JOIN tiny` -> `(fact INNER JOIN tiny)
    //    LEFT JOIN big_dim`.
    let left_big = make_join(
        fact.clone(),
        big_dim.clone(),
        JoinType::Left,
        join_condition(vec![(col_ref(&fk1), col_ref(&bk1))], None),
    );
    let top_inner = make_join(
        left_big.clone(),
        tiny.clone(),
        JoinType::Inner,
        join_condition(vec![(col_ref(&fk2), col_ref(&tk2))], None),
    );
    let opt = Optimizer::new()
        .optimize_with_stats(top_inner, Some(&stats))
        .unwrap();
    verify_plan(&opt, Phase::Bound).unwrap();
    let tree = opt.display_tree();
    let jts = join_types_preorder(&opt);
    assert_eq!(
        jts,
        vec![JoinType::Left, JoinType::Inner],
        "expected outer Join(Left) ABOVE pushed Join(Inner) with tiny:\n{tree}"
    );
    let (top_l, top_r, _) = first_join(&opt).unwrap();
    assert_eq!(
        leaf_tables(top_l),
        vec!["fact".to_owned(), "tiny".to_owned()],
        "expected (fact INNER tiny) on left of outer Left join:\n{tree}"
    );
    assert_eq!(leaf_tables(top_r), vec!["big_dim".to_owned()]);

    // 2. Positive L-Asscom: `(fact LEFT JOIN big_dim) LEFT SEMI JOIN tiny` -> `(fact LEFT SEMI JOIN
    //    tiny) LEFT JOIN big_dim`.
    let top_semi = make_join(
        left_big.clone(),
        tiny.clone(),
        JoinType::LeftSemi,
        join_condition(vec![(col_ref(&fk2), col_ref(&tk2))], None),
    );
    let opt_semi = Optimizer::new()
        .optimize_with_stats(top_semi, Some(&stats))
        .unwrap();
    verify_plan(&opt_semi, Phase::Bound).unwrap();
    let semi_tree = opt_semi.display_tree();
    assert_eq!(
        join_types_preorder(&opt_semi),
        vec![JoinType::Left, JoinType::LeftSemi],
        "expected Join(Left) above pushed Join(LeftSemi):\n{semi_tree}"
    );

    // 3. Negative conflict guard: `(fact LEFT JOIN big_dim) LEFT SEMI JOIN tiny` where semi
    //    references `big_dim`. Reordering into `fact LEFT JOIN (big_dim LEFT SEMI JOIN tiny)` is
    //    ILLEGAL!
    let illegal_semi = make_join(
        left_big.clone(),
        tiny.clone(),
        JoinType::LeftSemi,
        join_condition(vec![(col_ref(&bv), col_ref(&tk2))], None),
    );
    let guard_semi = Optimizer::new()
        .optimize_with_stats(illegal_semi, Some(&stats))
        .unwrap();
    let gs_tree = guard_semi.display_tree();
    assert_eq!(
        join_types_preorder(&guard_semi),
        vec![JoinType::LeftSemi, JoinType::Left],
        "conflict rule must block pushing LeftSemi referencing nullable side below Left:\n{gs_tree}"
    );

    // 4. Negative conflict guard: `(fact LEFT JOIN big_dim) LEFT JOIN tiny ON big_dim.v = tiny.k2
    //    OR tiny.flag = 1` Predicate does NOT reject NULLs on `big_dim`, so L-Assoc is ILLEGAL!
    let non_rejecting_left = make_join(
        left_big,
        tiny.clone(),
        JoinType::Left,
        Some(or_expr(
            eq(col_ref(&bv), col_ref(&tk2)),
            eq(col_ref(&tflag), lit(ScalarValue::Int64(1))),
        )),
    );
    let guard_left = Optimizer::new()
        .optimize_with_stats(non_rejecting_left, Some(&stats))
        .unwrap();
    let gl_tree = guard_left.display_tree();
    assert_eq!(
        join_types_preorder(&guard_left),
        vec![JoinType::Left, JoinType::Left],
        "non-null-rejecting Left+Left must keep both Left joins:\n{gl_tree}"
    );
    let (gl_l, gl_r, _) = first_join(&guard_left).unwrap();
    assert_eq!(
        leaf_tables(gl_l),
        vec!["big_dim".to_owned(), "fact".to_owned()],
        "non-null-rejecting Left+Left must not reassociate (fact LEFT big_dim) with tiny:\n{gl_tree}"
    );
    assert_eq!(leaf_tables(gl_r), vec!["tiny".to_owned()]);

    // 5. Negative right-subtree guard: `fact LEFT JOIN (big_dim INNER JOIN tiny ON big_dim.v =
    //    tiny.k2)`. Must NEVER turn into `(fact LEFT JOIN big_dim) INNER JOIN tiny`!
    let inner_right = make_join(
        big_dim,
        tiny,
        JoinType::Inner,
        join_condition(vec![(col_ref(&bv), col_ref(&tk2))], None),
    );
    let left_over_inner = make_join(
        fact,
        inner_right,
        JoinType::Left,
        join_condition(vec![(col_ref(&fk1), col_ref(&bk1))], None),
    );
    let guard_right = Optimizer::new()
        .optimize_with_stats(left_over_inner, Some(&stats))
        .unwrap();
    let gr_tree = guard_right.display_tree();
    assert_eq!(
        join_types_preorder(&guard_right),
        vec![JoinType::Left, JoinType::Inner],
        "right-subtree TES must keep Join(Left) above Join(Inner):\n{gr_tree}"
    );
    let (gr_l, gr_r, _) = first_join(&guard_right).unwrap();
    assert_eq!(leaf_tables(gr_l), vec!["fact".to_owned()]);
    assert_eq!(
        leaf_tables(gr_r),
        vec!["big_dim".to_owned(), "tiny".to_owned()],
        "right-subtree TES must keep (big_dim INNER tiny) on right of Left join:\n{gr_tree}"
    );
}

#[test]
fn idp_handles_15_table_join_with_bushy_shape_and_distributed_awareness() {
    // 15 tables: 1 huge fact (`f`, 1M rows) + 14 dimensions (two selective 3-table chains + 8 small
    // dims).
    let mut stats = MapStats::new().with_table("t0", 1_000_000);
    let mut scans = Vec::with_capacity(15);
    let mut key_fields = Vec::with_capacity(15);

    let mut f_cols = Vec::new();
    for i in 1..15 {
        let f = bound_field("t0", &format!("k{i}"), DataType::Int64, false);
        stats = stats.with_ndv("t0", &format!("k{i}"), 10_000);
        f_cols.push(f);
    }
    scans.push(LogicalPlan::TableScan(TableScanSpec::new(
        "t0",
        Schema::new(f_cols.clone()),
    )));
    key_fields.push(f_cols);

    for i in 1..15 {
        let rows = if i <= 4 {
            50 + (i as u64) * 10
        } else {
            5_000 + (i as u64) * 500
        };
        let tname = format!("t{i}");
        let pk = bound_field(&tname, "id", DataType::Int64, false);
        let link = bound_field(&tname, "link", DataType::Int64, false);
        stats = stats
            .with_table(&tname, rows)
            .with_ndv(&tname, "id", rows)
            .with_ndv(&tname, "link", rows.min(100));
        scans.push(LogicalPlan::TableScan(TableScanSpec::new(
            tname,
            Schema::new(vec![pk.clone(), link.clone()]),
        )));
        key_fields.push(vec![pk, link]);
    }

    // Build initial suboptimal left-deep chain `t0 ⋈ t14 ⋈ t13 ⋈ ... ⋈ t1` with extra dim-dim
    // edges.
    let mut plan = scans[0].clone();
    for i in (1..15).rev() {
        let mut on = vec![(col_ref(&key_fields[0][i - 1]), col_ref(&key_fields[i][0]))];
        // Connect dim cluster (t1-t2-t3-t4) so IDP can form a bushy sub-cluster.
        if i < 4 {
            on.push((col_ref(&key_fields[i + 1][1]), col_ref(&key_fields[i][1])));
        }
        plan = make_join(
            plan,
            scans[i].clone(),
            JoinType::Inner,
            join_condition(on, None),
        );
    }

    for (workers, bcast) in [(1usize, 0u64), (4usize, 4 * 1024 * 1024)] {
        let reordered = Optimizer::for_worker_pool(workers, bcast)
            .optimize_with_stats(plan.clone(), Some(&stats))
            .unwrap();
        assert_ne!(
            reordered.display_tree(),
            plan.display_tree(),
            "15-table IDP must improve suboptimal join order (workers={workers})"
        );
        verify_plan(&reordered, Phase::Bound).unwrap();
    }
}

#[test]
fn cross_table_residual_selectivity_guides_join_order_without_disabling_equivalents() {
    let ak = bound_field("a", "k", DataType::Int64, false);
    let ax = bound_field("a", "x", DataType::Int64, false);
    let a = LogicalPlan::TableScan(TableScanSpec::new(
        "a",
        Schema::new(vec![ak.clone(), ax.clone()]),
    ));

    let bk = bound_field("b", "k", DataType::Int64, false);
    let by = bound_field("b", "y", DataType::Int64, false);
    let b = LogicalPlan::TableScan(TableScanSpec::new(
        "b",
        Schema::new(vec![bk.clone(), by.clone()]),
    ));

    let ck = bound_field("c", "k", DataType::Int64, false);
    let c = LogicalPlan::TableScan(TableScanSpec::new("c", Schema::new(vec![ck.clone()])));

    // Identical base/est rows on a, b, c; selective non-equi residual `a.x < b.y` must favor
    // joining (a, b) first!
    let stats = MapStats::new()
        .with_table("a", 10_000)
        .with_table("b", 10_000)
        .with_table("c", 10_000)
        .with_ndv("a", "k", 1_000)
        .with_ndv("b", "k", 1_000)
        .with_ndv("c", "k", 1_000);

    // Original order: `(a INNER JOIN c ON a.k = c.k) INNER JOIN b ON c.k = b.k AND a.x < b.y`
    // Notice `a.k = b.k` is ONLY reachable via equivalent basis enumeration (`a.k = c.k AND c.k =
    // b.k`)! Previously `filters.is_empty()` disabled equivalent bases AND ignored `a.x < b.y`
    // selectivity!
    let ac = make_join(
        a,
        c,
        JoinType::Inner,
        join_condition(vec![(col_ref(&ak), col_ref(&ck))], None),
    );
    let acb = make_join(
        ac,
        b,
        JoinType::Inner,
        join_condition(
            vec![(col_ref(&ck), col_ref(&bk))],
            Some(lt(col_ref(&ax), col_ref(&by))),
        ),
    );

    let reordered = Optimizer::new()
        .optimize_with_stats(acb.clone(), Some(&stats))
        .unwrap();
    assert_ne!(
        reordered.display_tree(),
        acb.display_tree(),
        "cross-table non-equi residual + equivalent bases must reorder (a, b) together first:\n{}",
        reordered.display_tree()
    );
    verify_plan(&reordered, Phase::Bound).unwrap();
    // Verify `a` and `b` are joined beneath the top join with `c`.
    let tree = reordered.display_tree();
    let (top_l, top_r, _) = first_join(&reordered).expect("top join must exist");
    let lt = leaf_tables(top_l);
    let rt = leaf_tables(top_r);
    let ab = vec!["a".to_owned(), "b".to_owned()];
    let c_only = vec!["c".to_owned()];
    assert!(
        (lt == ab && rt == c_only) || (lt == c_only && rt == ab),
        "expected (a, b) joined in inner subtree due to residual `a.x < b.y`:\n{tree}"
    );
}

#[test]
fn reorder_windows_never_merges_or_reorders_volatile_stages() {
    let a = bound_field("t", "a", DataType::Int64, false);
    let b = bound_field("t", "b", DataType::Int64, false);
    let v = bound_field("t", "v", DataType::Int64, false);
    let scan = LogicalPlan::TableScan(TableScanSpec::new(
        "t",
        Schema::new(vec![a.clone(), b.clone(), v.clone()]),
    ));
    let rand_expr = || Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::Random,
        args: vec![],
        data_type: DataType::Float64,
    };

    // 1. Two independent `ROW_NUMBER() OVER (ORDER BY RANDOM())` stages must never merge.
    let rn_rand_1 = window_stage(
        scan.clone(),
        vec![win_expr(
            WindowFunc::RowNumber,
            vec![],
            vec![],
            vec![SortExpr::new(rand_expr(), true, false)],
            DataType::Int64,
        )],
        &["rn1"],
        None,
    );
    let rn_rand_2 = window_stage(
        rn_rand_1,
        vec![win_expr(
            WindowFunc::RowNumber,
            vec![],
            vec![],
            vec![SortExpr::new(rand_expr(), true, false)],
            DataType::Int64,
        )],
        &["rn2"],
        None,
    );
    let (out, changed) = ReorderWindows.optimize(rn_rand_2).unwrap();
    assert!(
        !changed,
        "independent ORDER BY RANDOM() window stages must stay separate"
    );
    assert_eq!(count_windows(&out).len(), 2);
    verify_plan(&out, Phase::Bound).unwrap();

    // 2. Order-free whole-partition aggregate must NOT fold into a stage ordered by RANDOM().
    let sum_part_a = window_stage(
        scan.clone(),
        vec![win_expr(
            WindowFunc::Sum,
            vec![col_ref(&v)],
            vec![col_ref(&a)],
            vec![],
            DataType::Int64,
        )],
        &["sum_a"],
        None,
    );
    let rn_part_a_rand = window_stage(
        sum_part_a,
        vec![win_expr(
            WindowFunc::RowNumber,
            vec![],
            vec![col_ref(&a)],
            vec![SortExpr::new(rand_expr(), true, false)],
            DataType::Int64,
        )],
        &["rn_a_rand"],
        None,
    );
    let (out, changed) = ReorderWindows.optimize(rn_part_a_rand).unwrap();
    assert!(
        !changed,
        "whole-partition aggregate must not fold into ORDER BY RANDOM() stage"
    );
    assert_eq!(count_windows(&out).len(), 2);

    // 3. Volatile aggregate argument `SUM(RANDOM()) OVER (PARTITION BY a)` must NOT fold into a
    //    deterministic ordered stage `ROW_NUMBER() OVER (PARTITION BY a ORDER BY b)`.
    let sum_rand_a = window_stage(
        scan.clone(),
        vec![win_expr(
            WindowFunc::Sum,
            vec![rand_expr()],
            vec![col_ref(&a)],
            vec![],
            DataType::Float64,
        )],
        &["sum_rand"],
        None,
    );
    let rn_ab = window_stage(
        sum_rand_a,
        vec![win_expr(
            WindowFunc::RowNumber,
            vec![],
            vec![col_ref(&a)],
            vec![SortExpr::new(col_ref(&b), true, false)],
            DataType::Int64,
        )],
        &["rn_ab"],
        None,
    );
    let (out, changed) = ReorderWindows.optimize(rn_ab).unwrap();
    assert!(
        !changed,
        "volatile window argument must not fold into peer stage"
    );
    assert_eq!(count_windows(&out).len(), 2);

    // 4. Deterministic stages separated by an independent volatile stage still merge cleanly
    //    without touching the volatile stage.
    let det_0 = window_stage(
        scan,
        vec![win_expr(
            WindowFunc::Sum,
            vec![col_ref(&v)],
            vec![col_ref(&a)],
            vec![],
            DataType::Int64,
        )],
        &["sum_a"],
        None,
    );
    let vol_mid = window_stage(
        det_0,
        vec![win_expr(
            WindowFunc::RowNumber,
            vec![],
            vec![],
            vec![SortExpr::new(rand_expr(), true, false)],
            DataType::Int64,
        )],
        &["rn_rand"],
        None,
    );
    let det_2 = window_stage(
        vol_mid,
        vec![win_expr(
            WindowFunc::RowNumber,
            vec![],
            vec![col_ref(&a)],
            vec![SortExpr::new(col_ref(&b), true, false)],
            DataType::Int64,
        )],
        &["rn_ab"],
        None,
    );
    let (out, changed) = ReorderWindows.optimize(det_2).unwrap();
    assert!(changed);
    verify_plan(&out, Phase::Bound).unwrap();
    assert_eq!(count_windows(&out).len(), 2);
    let (_, changed_again) = ReorderWindows.optimize(out).unwrap();
    assert!(!changed_again);
}
