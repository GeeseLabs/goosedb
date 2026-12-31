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

use std::collections::HashSet;

use goose_ir::*;

fn sample_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("price", DataType::Float64, true),
        Field::new("qty", DataType::Int32, false),
        Field::new("shipdate", DataType::Date32, false),
    ])
}

#[test]
fn mixed_numeric_between_keeps_fallible_operands() {
    let decimal = col_typed(None, "price", DataType::Decimal(9, 2));
    let between = |low| Expr::Between {
        expr: Box::new(decimal.clone()),
        negated: false,
        low: Box::new(low),
        high: Box::new(lit(74_i64)),
    };
    assert!(between(lit(65_i64)).is_infallible());
    let bad = lit(ScalarValue::Utf8("invalid".into()));
    assert!(!between(bad.clone()).is_infallible());
    assert!(!between(cast(bad, DataType::Int64)).is_infallible());
}

#[test]
fn test_schema_projection_and_merge() {
    let s = sample_schema();
    assert_eq!(s.index_of("price"), Some(1));
    let proj = s.project(&[0, 2]).unwrap();
    assert_eq!(proj.len(), 2);
    assert_eq!(proj.field(0).name, "id");
    assert_eq!(proj.field(1).name, "qty");

    let merged = proj.merge(&Schema::new(vec![Field::new(
        "extra",
        DataType::Utf8,
        true,
    )]));
    assert_eq!(merged.len(), 3);
    assert_eq!(merged.index_of("extra"), Some(2));
}

#[test]
fn test_date32_round_trip() {
    let days = parse_date32("1998-12-01").unwrap();
    assert_eq!(format_date32(days), "1998-12-01");
    let epoch = parse_date32("1970-01-01").unwrap();
    assert_eq!(epoch, 0);
    let leap = parse_date32("2024-02-29").unwrap();
    assert_eq!(format_date32(leap), "2024-02-29");
}

#[test]
fn test_scalar_eq_hash_ord_consistency() {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::Hash;
    use std::hash::Hasher;

    let neg_zero = ScalarValue::Float64(-0.0);
    let pos_zero = ScalarValue::Float64(0.0);
    assert_eq!(neg_zero, pos_zero);
    assert_eq!(neg_zero.cmp(&pos_zero), std::cmp::Ordering::Equal);

    let mut h1 = DefaultHasher::new();
    let mut h2 = DefaultHasher::new();
    neg_zero.hash(&mut h1);
    pos_zero.hash(&mut h2);
    assert_eq!(h1.finish(), h2.finish());
}

#[test]
fn decimal_literal_identity_preserves_type_while_sql_values_compare_by_value() {
    let a = ScalarValue::Decimal128(10, 2, 1);
    let b = ScalarValue::Decimal128(100, 3, 2);
    let c = ScalarValue::Decimal128(10, 3, 1);
    assert_eq!(HashSet::from([a.clone(), b.clone(), c.clone()]).len(), 1);
    assert_eq!(HashSet::from([lit(a), lit(b), lit(c)]).len(), 3);
}

#[test]
fn expression_identity_uses_bound_columns_and_ignores_cached_result_types() {
    let id = next_column_id();
    let original = col_with_id(id, None, "key", DataType::Int64).eq(lit(1_i64));
    let mut renamed =
        col_with_id(id, Some("alias".into()), "other", DataType::Int64).eq(lit(1_i64));
    let Expr::BinaryExpr { data_type, .. } = &mut renamed else {
        unreachable!()
    };
    *data_type = DataType::Null;
    let set = HashSet::from([original.clone()]);
    assert!(set.contains(&renamed));
    assert!(matches!(
        renamed.clone(),
        Expr::BinaryExpr {
            data_type: DataType::Null,
            ..
        }
    ));
    assert!(!set.contains(&col("key").eq(lit(1_i64))));
    assert!(!set.contains(&cast(original, DataType::Boolean)));
    assert_ne!(
        col_with_id(next_column_id(), Some("a".into()), "k", DataType::Int64),
        col_with_id(next_column_id(), Some("b".into()), "k", DataType::Int64)
    );
}

#[test]
fn test_expr_types_and_tree_rewrite() {
    let s = sample_schema();
    let e = col("price") * lit(2_i32);
    assert_eq!(e.data_type(&s).unwrap(), DataType::Float64);
    assert_eq!(e.output_name(), "(price * 2)");

    let mut refs = HashSet::new();
    e.referenced_columns(&mut refs);
    assert_eq!(refs, HashSet::from(["price".to_string()]));

    // Rewrite column name via transform_expr_up
    let rewritten = transform_expr_up(e, &mut |mut node| match &mut node {
        Expr::Column { name, .. } if name == "price" => {
            *name = "unit_price".to_string();
            Ok(Transformed::yes(node))
        }
        _ => Ok(Transformed::no(node)),
    })
    .unwrap();
    assert!(rewritten.transformed);
    assert_eq!(rewritten.data.to_string(), "(unit_price * 2)");
}

#[test]
fn deep_plan_identity_reaches_the_leaf() {
    let nested = |name| {
        let scan = LogicalPlan::TableScan(TableScanSpec::new(name, sample_schema()));
        (0..4096).fold(scan, |input, _| LogicalPlan::distinct(input))
    };
    let mut plans = HashSet::new();
    let plan = nested("a");
    assert!(plans.insert(plan.clone()));
    assert!(plans.contains(&plan));
    let other = nested("b");
    assert!(plan != other);
    assert!(plans.insert(other));
}

#[test]
fn test_logical_plan_display() {
    let s = sample_schema();
    let scan = LogicalPlan::TableScan(TableScanSpec::new("lineitem", s));
    let filter = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: col("qty").gt(lit(10_i32)),
    };
    let tree = filter.display_tree();
    assert!(tree.contains("Filter: (qty > 10)"));
    assert!(tree.contains("TableScan: lineitem"));
}

#[test]
fn test_logical_plan_sink_schema_tree_and_display() {
    let s = sample_schema();
    let scan = LogicalPlan::TableScan(TableScanSpec::new("lineitem", s));
    let mut spec = SinkSpec::new(
        "/tmp/out.parquet",
        SinkFormat::Parquet,
        SinkWriteMode::Overwrite,
    );
    spec.table_name = Some("enriched".into());
    spec.partition_by = vec!["shipdate".into()];
    spec.options = SinkOptions::new()
        .with_profile(ParquetEncoderProfile::CompactArchive)
        .with_compression("zstd");

    let summary = SinkSpec::output_schema();
    assert_eq!(summary.len(), 4);
    assert_eq!(summary.field(0).name, "rows_written");
    assert_eq!(summary.field(3).name, "target");

    let filtered = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: col("qty").gt(lit(5_i32)),
    };

    let rewritten = transform_plan_up(filtered, &mut |mut node| match &mut node {
        LogicalPlan::TableScan(ts) => {
            ts.limit = Some(100);
            Ok(Transformed::yes(node))
        }
        _ => Ok(Transformed::no(node)),
    })
    .unwrap();
    assert!(rewritten.transformed);
    let tree = spec.display_tree(&rewritten.data);
    assert!(tree.contains(
        "Sink: target='/tmp/out.parquet', format=Parquet, mode=Overwrite, profile=CompactArchive"
    ));
    assert!(tree.contains("table=enriched"));
    assert!(tree.contains("partition_by=[shipdate]"));
    assert!(tree.contains("limit=100"));
}
