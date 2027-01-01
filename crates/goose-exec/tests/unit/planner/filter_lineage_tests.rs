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

use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::TableScanSpec;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::*;
#[test]
fn integer_group_sums_use_the_full_source_bound() {
    for (input, out, rows) in [
        (DataType::Int32, DataType::Int64, 1 << 32),
        (DataType::Int64, DataType::Int64, 1),
        (DataType::UInt32, DataType::UInt64, 1 + (1 << 32)),
        (DataType::UInt64, DataType::UInt64, 1),
    ] {
        assert!(sum_bound(&input, &out, rows).is_some());
        assert!(sum_bound(&input, &out, rows + 1).is_none());
    }
}

#[test]
fn grouped_decimal_projections_preserve_intermediate_overflow() {
    let ty = DataType::Decimal(38, 2);
    let schema = Schema::new(vec![Field::new("quantity", ty.clone(), true)]).with_global_ids();
    let sum = goose_ir::col_ref(schema.field(0));
    let half = Expr::Literal(ScalarValue::Decimal128(-5, 1, 1));
    let times_half = sum.clone() * half;
    let bound = sum_bound(&DataType::Decimal(15, 2), &ty, 6_000_000).unwrap();
    let NumericBound::Decimal(max_abs, _) = bound else {
        unreachable!()
    };
    let decimal_expr_bound = |expr: &Expr,
                              schema: &Schema,
                              bounds: &HashMap<usize, NumericBound>| {
        goose_ir::properties::expr_numeric_bound(expr, schema, true, &|i| bounds.get(&i).copied())
    };
    let bounds = HashMap::from([(0, bound)]);
    assert_eq!(
        decimal_expr_bound(&times_half, &schema, &bounds),
        Some(NumericBound::Decimal(max_abs * 5, 3))
    );
    assert!(decimal_expr_bound(&times_half, &schema, &HashMap::new()).is_none());

    let almost_full = sum_bound(&ty, &ty, 1).unwrap();
    assert!(sum_bound(&ty, &ty, 2).is_none());
    let compare = sum.gt(times_half.clone());
    let groups = |bound| GroupedColumns {
        names: HashMap::new(),
        targets: HashMap::new(),
        decimal_bounds: HashMap::from([(0, bound)]),
    };
    assert!(safe_group_expr(&compare, &schema, Some(&groups(bound))));
    assert!(!safe_group_expr(
        &compare,
        &schema,
        Some(&groups(almost_full))
    ));
    assert!(!safe_group_expr(&compare, &schema, None));
    // A zero result is no guarantee: the inner product can overflow first.
    let times_zero = times_half * Expr::Literal(ScalarValue::Decimal128(0, 1, 0));
    assert!(decimal_expr_bound(&times_zero, &schema, &HashMap::from([(0, almost_full)])).is_none());
}

#[test]
fn grouped_decimal_sum_uses_scan_bound_through_total_filters_and_projections() {
    let ty = DataType::Decimal(15, 2);
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int32, true),
        Field::new("q", ty.clone(), true),
    ])
    .with_global_ids();
    let key = goose_ir::col_ref(schema.field(0));
    let measure = goose_ir::col_ref(schema.field(1));
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::new_constant(ScalarValue::Int32(1), 2),
            Vector::new_constant(ScalarValue::Decimal128(77, 15, 2), 2),
        ],
    )
    .unwrap();
    let table: Arc<dyn TableSource> = Arc::new(goose_vector::MemoryTableSource::new(
        "fact",
        schema.clone(),
        vec![batch],
    ));
    let catalog = HashMap::from([("fact".into(), table)]);
    let scan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("fact", schema.clone()),
    };
    let filter = PhysicalPlan::Filter {
        input: Box::new(scan.clone()),
        predicate: goose_ir::is_not_null(key.clone()),
    };
    let project = |measure| PhysicalPlan::Project {
        input: Box::new(filter.clone()),
        schema: schema.clone(),
        exprs: vec![key.clone(), measure],
    };
    let agg = |input| {
        grouped_columns(
            &PhysicalPlan::HashAgg {
                grouping_plan: Default::default(),
                input: Box::new(input),
                mode: HashAggMode::Single,
                group_exprs: vec![key.clone()],
                aggr_exprs: vec![goose_ir::sum(measure.clone())],
                schema: Schema::new(vec![
                    schema.field(0).clone(),
                    Field::new("sum", DataType::Decimal(38, 2), true),
                ]),
                default_key_positions: vec![],
                default_groups: vec![],
            },
            &catalog,
        )
    };
    let grouped_schema = Schema::new(vec![
        Field::new("bucket", DataType::Int32, true),
        Field::new("total", DataType::Decimal(38, 2), true),
    ])
    .with_global_ids();
    let bucket_col = goose_ir::col_ref(grouped_schema.field(0));
    let grouped = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(project(measure.clone())),
        mode: HashAggMode::Single,
        group_exprs: vec![key.clone()],
        aggr_exprs: vec![goose_ir::sum(measure.clone())],
        schema: grouped_schema,
        default_key_positions: vec![],
        default_groups: vec![],
    };
    let mut renamed = PhysicalPlan::Project {
        schema: Schema::new(vec![Field::new("alias", DataType::Int32, true)]).with_global_ids(),
        input: Box::new(grouped.clone()),
        exprs: vec![bucket_col],
    };
    assert_eq!(
        sibling_column(&renamed, 0, &catalog).as_deref(),
        Some("bucket")
    );
    assert!(sibling_column(&grouped, 1, &catalog).is_none());
    let published =
        crate::planner::filter_lineage::probe_columns(&mut renamed, 0, true, false, &catalog);
    assert_eq!(published.len(), 1);
    assert_eq!((&*published[0].0.table_name, published[0].1), ("fact", 0));
    assert!(
        crate::planner::filter_lineage::probe_columns(&mut renamed, 0, true, true, &catalog)
            .is_empty()
    );

    let proven = agg(project(measure.clone())).unwrap();
    assert_eq!(
        proven.decimal_bounds[&1],
        sum_bound(&DataType::Decimal(15, 2), &DataType::Decimal(38, 2), 2).unwrap()
    );
    let invalid = goose_ir::cast(goose_ir::lit(ScalarValue::Utf8("invalid".into())), ty);
    assert!(agg(project(invalid)).is_none());
    let fanout = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(filter),
        right: Box::new(scan),
        join_type: JoinType::Inner,
        on: vec![(key.clone(), key.clone())],
        filter: None,
        null_equals_null: vec![],
        output_projection: Some((vec![0, 1], vec![])),
        schema: schema.clone(),
    };
    let proven = agg(fanout).unwrap();
    assert_eq!(
        proven.decimal_bounds[&1],
        sum_bound(&DataType::Decimal(15, 2), &DataType::Decimal(38, 2), 4).unwrap()
    );
}

#[test]
fn membership_target_crosses_only_equal_inner_keys_to_the_probe_spine() {
    let fact = Schema::new(vec![
        Field::new("f_key", DataType::Int64, true),
        Field::new("f_narrow", DataType::Int32, true),
    ])
    .with_global_ids();
    let dim = Schema::new(vec![
        Field::new("d_key", DataType::Int64, true),
        Field::new("d_wide", DataType::Int64, true),
    ])
    .with_global_ids();
    let f_key = goose_ir::col_ref(fact.field(0));
    let f_narrow = goose_ir::col_ref(fact.field(1));
    let d_key = goose_ir::col_ref(dim.field(0));
    let d_wide = goose_ir::col_ref(dim.field(1));
    let scan = |name: &str, schema: &Schema| {
        Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new(name, schema.clone()),
        })
    };
    let mut both = fact.fields.clone();
    both.extend(dim.fields.iter().cloned());
    let join = |join_type, on: Vec<(Expr, Expr)>, filter| PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: scan("fact", &fact),
        right: scan("dim", &dim),
        null_equals_null: vec![false; on.len()],
        on,
        join_type,
        filter,
        output_projection: None,
        schema: Schema::new(both.to_vec()),
    };
    let catalog = HashMap::new();
    let target = |plan: &PhysicalPlan, slot| membership_target_column(plan, slot, &catalog);
    let keyed = join(JoinType::Inner, vec![(f_key.clone(), d_key.clone())], None);
    // A build key maps to its probe peer; another build column has no peer.
    assert_eq!(target(&keyed, 2).as_deref(), Some("f_key"));
    assert_eq!(target(&keyed, 0).as_deref(), Some("f_key"));
    assert!(target(&keyed, 3).is_none());
    // Unequal key types, a preserved build side, or a fallible residual stop the walk.
    let widened = join(JoinType::Inner, vec![(f_narrow, d_wide.clone())], None);
    assert!(target(&widened, 3).is_none());
    let full = join(JoinType::Full, vec![(f_key.clone(), d_key.clone())], None);
    assert!(target(&full, 0).is_none() && target(&full, 2).is_none());
    let fallible = join(
        JoinType::Inner,
        vec![(f_key.clone(), d_key)],
        Some(f_key.div(d_wide).gt(goose_ir::lit(ScalarValue::Int64(0)))),
    );
    assert!(target(&fallible, 2).is_none());
    let limited = PhysicalPlan::Limit {
        input: Box::new(keyed),
        skip: 0,
        fetch: Some(1),
    };
    assert!(target(&limited, 2).is_none());
}

#[test]
fn union_routes_only_passthrough_keys_and_stops_at_membership_barriers() {
    let schema = Schema::new(vec![Field::new("raw", DataType::Int32, true)]).with_global_ids();
    let raw = goose_ir::col_ref(schema.field(0));
    let scan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("t", schema.clone()),
    };
    let output = Schema::new(vec![Field::new("alias", DataType::Int32, true)]).with_global_ids();
    let project = |e| PhysicalPlan::Project {
        input: Box::new(scan.clone()),
        exprs: vec![e],
        schema: output.clone(),
    };
    assert_eq!(
        destination(&project(raw.clone()), 0).as_deref(),
        Some("raw")
    );
    assert!(destination(&project(goose_ir::cast(raw.clone(), DataType::Int64)), 0).is_none());
    assert_eq!(
        equality_column(&goose_ir::cast(raw.clone(), DataType::Int64), &schema),
        Some(0)
    );
    for ty in [DataType::Int16, DataType::UInt64, DataType::Float64] {
        assert_eq!(
            equality_column(&goose_ir::cast(raw.clone(), ty), &schema),
            None
        );
    }
    let join = |ty| PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(scan.clone()),
        right: Box::new(scan.clone()),
        schema: schema.clone(),
        on: vec![(raw.clone(), raw.clone())],
        join_type: ty,
        filter: None,
        null_equals_null: Vec::new(),
        output_projection: Some((vec![0], vec![])),
    };
    assert_eq!(
        destination(&join(JoinType::Left), 0).as_deref(),
        Some("raw")
    );
    assert!(destination(&join(JoinType::Full), 0).is_none());
    let limited = PhysicalPlan::Limit {
        input: Box::new(scan),
        skip: 0,
        fetch: Some(2),
    };
    assert!(destination(&limited, 0).is_none());
}

#[test]
fn grouped_columns_disambiguates_colliding_bare_names_by_column_id() {
    let f_a = Field::new("k_a", DataType::Int32, false).with_id(goose_ir::ColumnId(101));
    let f_b = Field::new("k_b", DataType::Int32, false).with_id(goose_ir::ColumnId(102));
    let f_v = Field::new("v", DataType::Int32, false).with_id(goose_ir::ColumnId(103));
    let scan_schema = Schema::new(vec![f_a.clone(), f_b.clone(), f_v.clone()]);
    let batch = RowVector::new(
        Arc::new(scan_schema.clone()),
        vec![
            Vector::new_constant(ScalarValue::Int32(1), 2),
            Vector::new_constant(ScalarValue::Int32(2), 2),
            Vector::new_constant(ScalarValue::Int32(10), 2),
        ],
    )
    .unwrap();
    let table: Arc<dyn TableSource> = Arc::new(goose_vector::MemoryTableSource::new(
        "fact",
        scan_schema.clone(),
        vec![batch],
    ));
    let catalog = HashMap::from([("fact".into(), table)]);
    let scan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("fact", scan_schema),
    };

    // Output schema gives BOTH group keys the colliding bare name "k" with distinct ColumnIds.
    let out_k1 = Field::new("k", DataType::Int32, false).with_id(goose_ir::ColumnId(201));
    let out_k2 = Field::new("k", DataType::Int32, false).with_id(goose_ir::ColumnId(202));
    let out_cnt = Field::new("cnt", DataType::Int64, false).with_id(goose_ir::ColumnId(203));
    let agg = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(scan),
        mode: HashAggMode::Single,
        group_exprs: vec![goose_ir::col_ref(&f_a), goose_ir::col_ref(&f_b)],
        aggr_exprs: vec![goose_ir::count(goose_ir::col_ref(&f_v))],
        schema: Schema::new(vec![out_k1.clone(), out_k2.clone(), out_cnt]),
        default_key_positions: vec![],
        default_groups: vec![],
    };

    let groups = grouped_columns(&agg, &catalog).expect("bound group keys retain ColumnId lineage");
    assert_eq!(groups.target_for_field(&out_k1), Some("k_a"));
    assert_eq!(groups.target_for_field(&out_k2), Some("k_b"));
    // Ambiguous bare name "k" is excluded from bare-name map so name-only filters cannot misroute.
    assert!(!groups.names.contains_key("k"));
    // `published_group_key` still resolves both slots accurately via ColumnId!
    assert_eq!(published_group_key(&agg, 0, &catalog), Some(0));
    assert_eq!(published_group_key(&agg, 1, &catalog), Some(1));
}
