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

use std::sync::Arc;

use goose_ir::ColumnId;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::PlanId;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::TableStatistics;
use goose_ir::Transformed;
use goose_ir::UnnestMode;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_ir::variant::VariantValue;

fn scan_t(table: &str, fields: Vec<Field>) -> LogicalPlan {
    LogicalPlan::TableScan(TableScanSpec::new(table, Schema::new(fields)))
}

fn filter_lit(input: LogicalPlan, val: ScalarValue) -> LogicalPlan {
    LogicalPlan::Filter {
        input: Box::new(input),
        predicate: Expr::Literal(val),
    }
}

#[test]
fn plan_ids_round_trip_across_the_memo_and_archive() {
    let mut memo = PlanMemo::new();
    let scan = scan_t("t", vec![Field::non_null("v", DataType::Int64)]);
    let parent = memo.intern(&filter_lit(scan.clone(), ScalarValue::Boolean(true)));
    let child: goose_ir::memo::PlanId = memo.intern(&scan);
    assert_eq!(memo.child_ids_of(parent), &[child]);
    assert_ne!(child, parent);

    for id in [child, parent, PlanId::new(0), PlanId::new(u32::MAX)] {
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&id).unwrap();
        let restored = rkyv::from_bytes::<PlanId, rkyv::rancor::Error>(&bytes).unwrap();
        assert_eq!(id, restored);
        assert_eq!(id.as_usize(), id.as_u32() as usize);
        assert_eq!(id.to_string(), id.as_u32().to_string());
    }
}

#[test]
fn interner_preserves_physical_float_decimal_variant_and_qualifier_identity() {
    let mut memo = PlanMemo::new();
    let base = scan_t(
        "t",
        vec![Field::new("a", DataType::Int64, false).with_id(ColumnId(1))],
    );

    // -0.0 vs +0.0 for both Float64 and Float32 must receive distinct PlanIds.
    let pos_zero_f64 = filter_lit(base.clone(), ScalarValue::Float64(0.0));
    let neg_zero_f64 = filter_lit(base.clone(), ScalarValue::Float64(-0.0));
    assert_ne!(memo.intern(&pos_zero_f64), memo.intern(&neg_zero_f64));
    assert_eq!(
        memo.intern(&neg_zero_f64),
        memo.intern(&neg_zero_f64.clone())
    );

    let pos_zero_f32 = filter_lit(base.clone(), ScalarValue::Float32(0.0));
    let neg_zero_f32 = filter_lit(base.clone(), ScalarValue::Float32(-0.0));
    assert_ne!(memo.intern(&pos_zero_f32), memo.intern(&neg_zero_f32));

    // Distinct NaN payloads must stay distinct; identical NaN payloads share a PlanId.
    let nan_a = f64::from_bits(0x7ff8_0000_0000_0001);
    let nan_b = f64::from_bits(0x7ff8_0000_0000_0002);
    let plan_nan_a = filter_lit(base.clone(), ScalarValue::Float64(nan_a));
    let plan_nan_b = filter_lit(base.clone(), ScalarValue::Float64(nan_b));
    assert_ne!(memo.intern(&plan_nan_a), memo.intern(&plan_nan_b));
    assert_eq!(memo.intern(&plan_nan_a), memo.intern(&plan_nan_a.clone()));

    // Decimal128 with distinct (precision, scale) must stay distinct even with same raw value.
    let dec_a = filter_lit(base.clone(), ScalarValue::Decimal128(100, 10, 2));
    let dec_b = filter_lit(base.clone(), ScalarValue::Decimal128(100, 10, 3));
    assert_ne!(memo.intern(&dec_a), memo.intern(&dec_b));

    // Variant payloads must be compared byte-for-byte.
    let var_a = filter_lit(base.clone(), ScalarValue::Variant(VariantValue::int(1)));
    let var_b = filter_lit(base.clone(), ScalarValue::Variant(VariantValue::int(2)));
    assert_ne!(memo.intern(&var_a), memo.intern(&var_b));
    assert_eq!(memo.intern(&var_a), memo.intern(&var_a.clone()));

    // Field qualifiers are ignored by Schema::PartialEq, so the physical interner must distinguish
    // them.
    let scan_q1 = scan_t(
        "t",
        vec![
            Field::new("a", DataType::Int64, false)
                .with_id(ColumnId(1))
                .with_qualifier("q1"),
        ],
    );
    let scan_q2 = scan_t(
        "t",
        vec![
            Field::new("a", DataType::Int64, false)
                .with_id(ColumnId(1))
                .with_qualifier("q2"),
        ],
    );
    assert_eq!(scan_q1.schema(), scan_q2.schema());
    let id_q1 = memo.intern(&scan_q1);
    let id_q2 = memo.intern(&scan_q2);
    assert_ne!(id_q1, id_q2);
    assert_eq!(
        memo.schema_of(id_q1).field(0).qualifier.as_deref(),
        Some("q1")
    );
    assert_eq!(
        memo.schema_of(id_q2).field(0).qualifier.as_deref(),
        Some("q2")
    );

    // Distinct UnnestMode values must intern to distinct PlanIds.
    let unnest_field = Field::new("v", DataType::Variant, true).with_id(ColumnId(2));
    let unnest_std = LogicalPlan::Unnest {
        input: Box::new(base.clone()),
        mode: UnnestMode::Unnest,
        outer_on: None,
        exprs: vec![Expr::Literal(ScalarValue::Variant(VariantValue::int(1)))],
        fields: vec![unnest_field.clone()],
    };
    let unnest_flatten = LogicalPlan::Unnest {
        input: Box::new(base),
        mode: UnnestMode::Flatten,
        outer_on: None,
        exprs: vec![Expr::Literal(ScalarValue::Variant(VariantValue::int(1)))],
        fields: vec![unnest_field],
    };
    assert_ne!(memo.intern(&unnest_std), memo.intern(&unnest_flatten));
}

#[test]
fn scope_masking_and_shadowing_match_direct_properties() {
    let mut memo = PlanMemo::new();
    let f1 = Field::new("x", DataType::Int64, false).with_id(ColumnId(10));
    let outer_def = LogicalPlan::Values {
        rows: vec![vec![ScalarValue::Int64(1)]],
        schema: Schema::new(vec![f1.clone()]),
    };
    let scan_def = scan_t("big", vec![f1.clone()]);
    let cte_ref = LogicalPlan::CteRef {
        id: 7,
        schema: Schema::new(vec![f1.clone()]),
    };

    // Inner CTE re-defines id 7 using a self-referencing CteRef(7) — must NOT see outer 1-row
    // max_rows.
    let nested = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 7,
            plan: outer_def,
            materialized: false,
        }],
        body: Box::new(LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: 7,
                plan: LogicalPlan::Union {
                    inputs: vec![scan_def, cte_ref.clone()],
                    schema: Schema::new(vec![f1.clone()]),
                },
                materialized: false,
            }],
            body: Box::new(cte_ref),
        }),
    };

    let direct = LogicalProperties::derive(&nested);
    let memo_props = memo.properties(&nested, ScopeId::EMPTY);
    assert_eq!(memo_props.max_rows, direct.max_rows);
    assert_eq!(memo_props.min_rows, direct.min_rows);
    assert_eq!(memo_props.infallible, direct.infallible);
    assert_eq!(memo_props.max_rows, None);

    // Second query on same plan hits both interner and property cache.
    let before = memo.stats();
    let second = memo.properties(&nested, ScopeId::EMPTY);
    assert!(Arc::ptr_eq(&memo_props, &second));
    let after = memo.stats();
    assert_eq!(after.prop_hits, before.prop_hits + 1);
    assert_eq!(after.prop_misses, before.prop_misses);
}

struct StubStats(u64);

impl StatisticsProvider for StubStats {
    fn table_stats(&self, _table: &str) -> Option<TableStatistics> {
        Some(TableStatistics {
            num_rows: Some(Estimate::Exact {
                value: self.0,
                source: Provenance::ParquetFooter,
            }),
            total_byte_size: Some(self.0 * 8),
        })
    }
}

#[test]
fn properties_and_statistics_remain_strictly_separated() {
    let mut memo = PlanMemo::new();
    let scan = scan_t(
        "t",
        vec![Field::new("a", DataType::Int64, false).with_id(ColumnId(1))],
    );
    let stats_small = StubStats(1);
    let est_small = memo.row_estimate(&scan, ScopeId::EMPTY, Some(&stats_small));
    assert_eq!(est_small.cardinality().est_rows, 1.0);

    // Even when statistics claim 1 row, proven LogicalProperties must stay unbounded (`max_rows =
    // None`).
    let props = memo.properties(&scan, ScopeId::EMPTY);
    assert_eq!(props.max_rows, None);
    assert_eq!(memo.stats().prop_misses, 1);

    // Clearing statistics cache drops row estimates while keeping proven properties intact.
    memo.clear_stats_and_rule_fixpoints();
    let props_after = memo.properties(&scan, ScopeId::EMPTY);
    assert!(Arc::ptr_eq(&props, &props_after));
    let stats_big = StubStats(1_000_000);
    let est_big = memo.row_estimate(&scan, ScopeId::EMPTY, Some(&stats_big));
    assert_eq!(est_big.cardinality().est_rows, 1_000_000.0);
}

#[test]
fn rewrite_lazy_skips_fixed_subtrees_and_invalidates_on_scope_change() {
    let mut memo = PlanMemo::new();
    let f = Field::new("a", DataType::Int64, false).with_id(ColumnId(1));
    let plan = LogicalPlan::Filter {
        input: Box::new(scan_t("t", vec![f.clone()])),
        predicate: Expr::Literal(ScalarValue::Boolean(true)),
    };

    const TAG: u8 = 42;
    let mut visits = 0usize;
    let root_id = memo.intern(&plan);
    let (res1, id1) = memo
        .rewrite_lazy_with_id_opt(
            plan,
            root_id,
            ScopeId::EMPTY,
            Some((TAG, false)),
            PlanFeatures::EMPTY,
            &mut |n, _, _, _, _, _| {
                visits += 1;
                Ok((Transformed::no(n), None))
            },
        )
        .unwrap();
    assert!(!res1.transformed);
    assert_eq!(visits, 2);

    // Second pass with same PlanId + ScopeId + TAG must skip the entire root in O(1).
    let (res2, id2) = memo
        .rewrite_lazy_with_id_opt(
            res1.data,
            id1,
            ScopeId::EMPTY,
            Some((TAG, false)),
            PlanFeatures::EMPTY,
            &mut |n, _, _, _, _, _| {
                visits += 1;
                Ok((Transformed::no(n), None))
            },
        )
        .unwrap();
    assert!(!res2.transformed);
    assert_eq!(id1, id2);
    assert_eq!(visits, 2);
    assert_eq!(memo.stats().subtree_skips, 1);

    // Changing ScopeId must NOT reuse the fixed mark from ScopeId::EMPTY.
    let def_id = memo.intern(&LogicalPlan::one_row());
    let new_scope = memo.extend_scope(ScopeId::EMPTY, 99, def_id, ScopeId::EMPTY);
    let _ = memo
        .rewrite_lazy_with_id_opt(
            res2.data,
            id2,
            new_scope,
            Some((TAG, false)),
            PlanFeatures::EMPTY,
            &mut |n, _, _, _, _, _| {
                visits += 1;
                Ok((Transformed::no(n), None))
            },
        )
        .unwrap();
    assert_eq!(visits, 4);
}

#[test]
fn parent_is_not_marked_fixed_when_child_synthesizes_unvisited_replacement() {
    let mut memo = PlanMemo::new();
    let f = Field::new("a", DataType::Int64, false).with_id(ColumnId(1));
    let scan = scan_t("t", vec![f]);
    // Root = Limit(Filter(true, Scan)).
    // Pass 1 rewrites Filter(true, Scan) -> Filter(false, Scan) (newly synthesized child!),
    // while Limit itself returns Transformed::no. Limit must NOT be marked fixed, so pass 2
    // visits Filter(false, Scan) and rewrites it to Scan.
    let root = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(scan),
            predicate: Expr::Literal(ScalarValue::Boolean(true)),
        }),
        skip: 0,
        fetch: Some(10),
    };

    const TAG: u8 = 77;
    let step = |mut n: LogicalPlan| -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
        match &mut n {
            LogicalPlan::Filter {
                input,
                predicate: Expr::Literal(ScalarValue::Boolean(true)),
            } => Ok(Transformed::yes(LogicalPlan::Filter {
                input: Box::new(input.take()),
                predicate: Expr::Literal(ScalarValue::Boolean(false)),
            })),
            LogicalPlan::Filter {
                input,
                predicate: Expr::Literal(ScalarValue::Boolean(false)),
            } => Ok(Transformed::yes(input.take())),
            _ => Ok(Transformed::no(n)),
        }
    };

    let root_id = memo.intern(&root);
    let (r1, id1) = memo
        .rewrite_lazy_with_id_opt(
            root,
            root_id,
            ScopeId::EMPTY,
            Some((TAG, false)),
            PlanFeatures::EMPTY,
            &mut |n, _, _, _, _, _| Ok((step(n)?, None)),
        )
        .unwrap();
    assert!(r1.transformed);

    let (r2, _) = memo
        .rewrite_lazy_with_id_opt(
            r1.data,
            id1,
            ScopeId::EMPTY,
            Some((TAG, false)),
            PlanFeatures::EMPTY,
            &mut |n, _, _, _, _, _| Ok((step(n)?, None)),
        )
        .unwrap();
    assert!(
        r2.transformed,
        "pass 2 must visit newly synthesized child instead of skipping Limit"
    );
    assert!(matches!(
        &r2.data,
        LogicalPlan::Limit { input, .. } if matches!(input.as_ref(), LogicalPlan::TableScan(_))
    ));
}

#[test]
fn diamond_cte_20_stays_linear_in_memo() {
    let mut memo = PlanMemo::new();
    let f = Field::new("k", DataType::Int64, false).with_id(ColumnId(1));
    let schema = Schema::new(vec![f.clone()]);
    let mut ctes = vec![CteDef {
        id: 0,
        plan: scan_t("t", vec![f]),
        materialized: true,
    }];
    for i in 1..=20u64 {
        let prev = LogicalPlan::CteRef {
            id: i - 1,
            schema: schema.clone(),
        };
        ctes.push(CteDef {
            id: i,
            plan: LogicalPlan::Union {
                inputs: vec![prev.clone(), prev],
                schema: schema.clone(),
            },
            materialized: true,
        });
    }
    let root = LogicalPlan::WithCtes {
        ctes,
        body: Box::new(LogicalPlan::CteRef { id: 20, schema }),
    };

    let props = memo.properties(&root, ScopeId::EMPTY);
    let direct = LogicalProperties::derive(&root);
    assert_eq!(props.infallible, direct.infallible);
    assert_eq!(props.max_rows, direct.max_rows);
    assert_eq!(props.non_null, direct.non_null);
    let s1 = memo.stats();
    // 20-layer diamond has 2^20 expanded paths, yet linear interning & property derivation:
    // each CteRef(i) is interned once and reused for the sibling branch!
    assert!(
        memo.interned_node_count() < 100,
        "expected linear interned nodes, got {}",
        memo.interned_node_count()
    );
    assert!(
        s1.prop_misses < 100,
        "expected linear property misses, got {}",
        s1.prop_misses
    );
    assert!(
        s1.prop_hits >= 20,
        "expected sibling CteRef property hits, got {}",
        s1.prop_hits
    );
}

#[test]
fn borrowed_and_shared_property_accessors_preserve_arc_identity() {
    let f = Field::non_null("k", DataType::Int64).with_id(ColumnId(1));
    let schema = Schema::new(vec![f.clone()]);
    let scan = LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone()));
    let filter = LogicalPlan::Filter {
        input: Box::new(scan.clone()),
        predicate: goose_ir::col_ref(&f).eq(goose_ir::lit(7_i64)),
    };

    let mut memo = PlanMemo::new();
    let scan_id = memo.intern(&scan);
    assert!(
        memo.cached_properties_ref(scan_id, ScopeId::EMPTY)
            .is_none()
    );

    let seeded = Arc::new(LogicalProperties::derive(&scan));
    memo.cache_properties_if_absent(scan_id, ScopeId::EMPTY, &seeded);
    let cached_arc = memo.cached_properties(scan_id, ScopeId::EMPTY).unwrap();
    assert!(Arc::ptr_eq(&seeded, &cached_arc));
    assert!(std::ptr::eq(
        memo.cached_properties_ref(scan_id, ScopeId::EMPTY).unwrap(),
        seeded.as_ref()
    ));

    let filter_ref = memo.properties_ref(&filter, ScopeId::EMPTY);
    assert_eq!(filter_ref.constants.get(&0), Some(&ScalarValue::Int64(7)));
    let filter_ptr = std::ptr::from_ref(filter_ref);
    let filter_arc = memo.properties(&filter, ScopeId::EMPTY);
    assert!(std::ptr::eq(filter_ptr, filter_arc.as_ref()));

    let proj = LogicalPlan::Project {
        input: Box::new(filter),
        exprs: vec![goose_ir::col_ref(&f)],
        schema,
    };
    let shared_derived = LogicalProperties::from_shared(&proj, std::slice::from_ref(&filter_arc));
    let owned_derived = LogicalProperties::from_children(&proj, vec![(*filter_arc).clone()]);
    assert_eq!(shared_derived.constants, owned_derived.constants);
    assert_eq!(shared_derived.infallible, owned_derived.infallible);
}

#[test]
fn physical_expr_and_memo_distinguish_subquery_window_rows_and_wide_children() {
    use std::hash::DefaultHasher;
    use std::hash::Hasher;

    use goose_ir::AggFunc;
    use goose_ir::AsofJoinType;
    use goose_ir::AsofMatchOp;
    use goose_ir::BinaryOp;
    use goose_ir::FrameBound;
    use goose_ir::JoinKind;
    use goose_ir::RangeOffset;
    use goose_ir::ScalarFunc;
    use goose_ir::SortExpr;
    use goose_ir::UnaryOp;
    use goose_ir::WindowExpr;
    use goose_ir::WindowFrame;
    use goose_ir::WindowFunc;
    use goose_ir::memo::physical_expr_eq;
    use goose_ir::memo::physical_expr_hash;
    use goose_ir::types::OrderedF64;

    let hash_expr = |e: &Expr| {
        let mut h = DefaultHasher::new();
        physical_expr_hash(e, &mut h);
        h.finish()
    };

    // Bound columns with the same ColumnId compare equal via Expr::PartialEq,
    // yet must remain distinct under physical_expr_eq when qualifier/name/data_type differ.
    let col_base = goose_ir::col_with_id(ColumnId(7), Some("t1".into()), "a", DataType::Int64);
    let col_q2 = goose_ir::col_with_id(ColumnId(7), Some("t2".into()), "a", DataType::Int64);
    let col_name2 = goose_ir::col_with_id(ColumnId(7), Some("t1".into()), "b", DataType::Int64);
    let col_type2 = goose_ir::col_with_id(ColumnId(7), Some("t1".into()), "a", DataType::Int32);
    for other in [&col_q2, &col_name2, &col_type2] {
        assert_eq!(&col_base, other);
        assert!(!physical_expr_eq(&col_base, other));
    }
    assert!(physical_expr_eq(&col_base, &col_base.clone()));
    assert_eq!(hash_expr(&col_base), hash_expr(&col_base.clone()));

    // Operators differing only in cached data_type stay distinct physically.
    let bin_i64 = Expr::BinaryExpr {
        left: Box::new(col_base.clone()),
        op: BinaryOp::Add,
        right: Box::new(goose_ir::lit(1_i64)),
        data_type: DataType::Int64,
    };
    let bin_f64 = Expr::BinaryExpr {
        left: Box::new(col_base.clone()),
        op: BinaryOp::Add,
        right: Box::new(goose_ir::lit(1_i64)),
        data_type: DataType::Float64,
    };
    assert_eq!(bin_i64, bin_f64);
    assert!(!physical_expr_eq(&bin_i64, &bin_f64));

    let unary_i64 = Expr::UnaryExpr {
        op: UnaryOp::Neg,
        expr: Box::new(col_base.clone()),
        data_type: DataType::Int64,
    };
    let unary_i32 = Expr::UnaryExpr {
        op: UnaryOp::Neg,
        expr: Box::new(col_base.clone()),
        data_type: DataType::Int32,
    };
    assert_eq!(unary_i64, unary_i32);
    assert!(!physical_expr_eq(&unary_i64, &unary_i32));

    let agg_expr = |data_type| Expr::Aggregate {
        func: AggFunc::Sum,
        args: vec![col_base.clone()],
        order_by: vec![],
        distinct: false,
        ignore_nulls: false,
        limit: None,
        filter: None,
        data_type,
    };
    let agg_i64 = agg_expr(DataType::Int64);
    let agg_dec = agg_expr(DataType::Decimal(38, 0));
    assert_eq!(agg_i64, agg_dec);
    assert!(!physical_expr_eq(&agg_i64, &agg_dec));

    // Wide child lists (> 4 children) exercise lockstep overflow handling in physical_expr_eq.
    let wide_a = Expr::ScalarFunction {
        func: ScalarFunc::Concat,
        args: vec![
            col_base.clone(),
            col_base.clone(),
            col_base.clone(),
            col_base.clone(),
            col_base.clone(),
            col_base.clone(),
        ],
        data_type: DataType::Utf8,
    };
    let wide_b = Expr::ScalarFunction {
        func: ScalarFunc::Concat,
        args: vec![
            col_base.clone(),
            col_base.clone(),
            col_base.clone(),
            col_base.clone(),
            col_base.clone(),
            col_q2.clone(),
        ],
        data_type: DataType::Utf8,
    };
    assert_eq!(wide_a, wide_b);
    assert!(!physical_expr_eq(&wide_a, &wide_b));
    assert!(physical_expr_eq(&wide_a, &wide_a.clone()));
    assert_eq!(hash_expr(&wide_a), hash_expr(&wide_a.clone()));

    let mk_case = |else_leaf: Expr| Expr::Case {
        operand: None,
        when_then: vec![
            (goose_ir::lit(true), col_base.clone()),
            (goose_ir::lit(false), col_base.clone()),
            (goose_ir::lit(true), col_base.clone()),
        ],
        else_expr: Some(Box::new(else_leaf)),
        data_type: DataType::Int64,
    };
    let case_a = mk_case(col_base.clone());
    let case_b = mk_case(col_name2.clone());
    assert_eq!(case_a, case_b);
    assert!(!physical_expr_eq(&case_a, &case_b));

    // Nested subquery plans differing only in Values float sign, field qualifiers,
    // Aggregate default_groups, or Window RangeOffset float sign / cached type.
    let f_q1 = Field::new("v", DataType::Float64, false)
        .with_id(ColumnId(1))
        .with_qualifier("q1");
    let f_q2 = Field::new("v", DataType::Float64, false)
        .with_id(ColumnId(1))
        .with_qualifier("q2");
    let vals_pos = LogicalPlan::Values {
        schema: Schema::new(vec![f_q1.clone()]),
        rows: vec![vec![ScalarValue::Float64(0.0)]],
    };
    let vals_neg = LogicalPlan::Values {
        schema: Schema::new(vec![f_q1.clone()]),
        rows: vec![vec![ScalarValue::Float64(-0.0)]],
    };
    let vals_q2 = LogicalPlan::Values {
        schema: Schema::new(vec![f_q2.clone()]),
        rows: vec![vec![ScalarValue::Float64(0.0)]],
    };
    assert_eq!(vals_pos, vals_neg);
    assert_eq!(vals_pos, vals_q2);

    let sub_pos = Expr::ScalarSubquery(Box::new(vals_pos.clone()));
    let sub_neg = Expr::ScalarSubquery(Box::new(vals_neg.clone()));
    let sub_q2 = Expr::ScalarSubquery(Box::new(vals_q2.clone()));
    assert_eq!(sub_pos, sub_neg);
    assert_eq!(sub_pos, sub_q2);
    assert!(!physical_expr_eq(&sub_pos, &sub_neg));
    assert!(!physical_expr_eq(&sub_pos, &sub_q2));
    assert!(physical_expr_eq(&sub_neg, &sub_neg.clone()));
    assert_eq!(hash_expr(&sub_neg), hash_expr(&sub_neg.clone()));

    let exists_pos = Expr::Exists {
        subquery: Box::new(vals_pos.clone()),
        negated: false,
    };
    let exists_neg = Expr::Exists {
        subquery: Box::new(vals_neg.clone()),
        negated: false,
    };
    assert!(!physical_expr_eq(&exists_pos, &exists_neg));

    let in_sub_pos = Expr::InSubquery {
        comparison: BinaryOp::Eq,
        expr: Box::new(col_base.clone()),
        subquery: Box::new(vals_pos.clone()),
        negated: false,
    };
    let in_sub_neg = Expr::InSubquery {
        comparison: BinaryOp::Eq,
        expr: Box::new(col_base.clone()),
        subquery: Box::new(vals_neg.clone()),
        negated: false,
    };
    assert!(!physical_expr_eq(&in_sub_pos, &in_sub_neg));

    // PlanMemo interning distinguishes Values(-0.0/+0.0), Aggregate default_groups(-0.0/+0.0),
    // Window RangeOffset(-0.0/+0.0) & data_type, JoinKind operand types, Sort operand types,
    // and Unnest field qualifiers.
    let mut memo = PlanMemo::new();
    assert_ne!(memo.intern(&vals_pos), memo.intern(&vals_neg));
    assert_ne!(memo.intern(&vals_pos), memo.intern(&vals_q2));

    let agg_plan = |val: ScalarValue| LogicalPlan::Aggregate {
        default_groups: vec![vec![val]],
        input: Box::new(vals_pos.clone()),
        group_exprs: vec![],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        schema: Schema::new(vec![f_q1.clone()]),
    };
    let agg_pos = agg_plan(ScalarValue::Float64(0.0));
    let agg_neg = agg_plan(ScalarValue::Float64(-0.0));
    assert_eq!(agg_pos, agg_neg);
    assert_ne!(memo.intern(&agg_pos), memo.intern(&agg_neg));
    assert!(!physical_expr_eq(
        &Expr::ScalarSubquery(Box::new(agg_pos)),
        &Expr::ScalarSubquery(Box::new(agg_neg)),
    ));

    let mk_window = |offset: f64, dt: DataType| LogicalPlan::Window {
        input: Box::new(vals_pos.clone()),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::Sum,
            args: vec![goose_ir::col_ref(&f_q1)],
            partition_by: vec![],
            order_by: vec![SortExpr::new(goose_ir::col_ref(&f_q1), true, false)],
            frame: Some(WindowFrame::Range {
                start: FrameBound::Preceding(RangeOffset::Float(OrderedF64(offset))),
                end: FrameBound::CurrentRow,
            }),
            filter: None,
            ignore_nulls: false,
            data_type: dt,
        }],
        partition_limit: None,
        schema: Schema::new(vec![f_q1.clone()]),
    };
    let win_pos = mk_window(0.0, DataType::Float64);
    let win_neg = mk_window(-0.0, DataType::Float64);
    let win_dt = mk_window(0.0, DataType::Float32);
    assert_eq!(win_pos, win_neg);
    assert_eq!(win_pos, win_dt);
    assert_ne!(memo.intern(&win_pos), memo.intern(&win_neg));
    assert_ne!(memo.intern(&win_pos), memo.intern(&win_dt));
    assert!(!physical_expr_eq(
        &Expr::ScalarSubquery(Box::new(win_pos.clone())),
        &Expr::ScalarSubquery(Box::new(win_neg)),
    ));
    assert!(!physical_expr_eq(
        &Expr::ScalarSubquery(Box::new(win_pos)),
        &Expr::ScalarSubquery(Box::new(win_dt)),
    ));

    let mk_asof = |rhs: Expr| LogicalPlan::Join {
        left: Box::new(vals_pos.clone()),
        right: Box::new(vals_pos.clone()),
        kind: JoinKind::asof(AsofJoinType::Left, col_base.clone(), rhs, AsofMatchOp::GtEq),
        condition: None,
        schema: Schema::new(vec![f_q1.clone()]),
    };
    assert_ne!(
        memo.intern(&mk_asof(col_base.clone())),
        memo.intern(&mk_asof(col_q2.clone()))
    );

    let mk_mark = |rhs: Expr| LogicalPlan::Join {
        left: Box::new(vals_pos.clone()),
        right: Box::new(vals_pos.clone()),
        kind: JoinKind::mark_in(col_base.clone(), rhs),
        condition: None,
        schema: Schema::new(vec![f_q1.clone()]),
    };
    assert_ne!(
        memo.intern(&mk_mark(col_base.clone())),
        memo.intern(&mk_mark(col_type2.clone()))
    );

    let mk_unnest = |field: Field| LogicalPlan::Unnest {
        mode: UnnestMode::Unnest,
        outer_on: None,
        input: Box::new(vals_pos.clone()),
        exprs: vec![col_base.clone()],
        fields: vec![field],
    };
    assert_ne!(memo.intern(&mk_unnest(f_q1)), memo.intern(&mk_unnest(f_q2)));
}
