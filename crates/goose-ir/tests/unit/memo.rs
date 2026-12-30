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
