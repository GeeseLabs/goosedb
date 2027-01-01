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

//! Table changes, partition transforms, plan validation and certified bounds.

use std::collections::HashMap;

use goose_ir::domain::NumericBound;
use goose_ir::plan::validate_default_groups;
use goose_ir::plan::validate_default_groups_with_sets;
use goose_ir::properties::BoundLookup;
use goose_ir::stats::scan_bounds;
use goose_ir::*;

fn int(name: &str) -> Field {
    Field::new(name, DataType::Int64, false)
}

fn names(schema: &Schema) -> Vec<&str> {
    schema.fields.iter().map(|f| f.name.as_str()).collect()
}

fn column(name: &str, quoted: bool) -> ColumnName {
    ColumnName {
        name: name.into(),
        quoted,
    }
}

#[test]
fn table_changes_the_catalog_rejects_leave_the_schema_alone() {
    let columns = ["a", "B", "Cc", "cC"];
    let apply = |change: TableChange| {
        let mut schema = Schema::new(columns.iter().map(|n| int(n)).collect());
        change.apply_to_schema(&mut schema);
        schema
    };
    let rename = |from: &str, to: &str| {
        apply(TableChange::RenameColumn {
            name: column(from, false),
            new_name: column(to, false),
        })
    };
    // The target is taken, in the same or another case.
    for (from, to) in [("a", "B"), ("a", "b"), ("B", "a"), ("Cc", "CC")] {
        assert_eq!(names(&rename(from, to)), columns, "{from} -> {to}");
    }
    assert_eq!(names(&rename("a", "A")), ["A", "B", "Cc", "cC"]);
    assert_eq!(names(&rename("b", "d")), ["a", "d", "Cc", "cC"]);
    assert_eq!(names(&rename("Cc", "d")), ["a", "B", "d", "cC"]);
    // An unquoted name matching two columns is ambiguous unless one is exact.
    let drop = |name| {
        apply(TableChange::DropColumn {
            name: column(name, false),
            if_exists: false,
        })
    };
    assert_eq!(names(&drop("CC")), columns);
    assert_eq!(names(&drop("cC")), ["a", "B", "Cc"]);
    assert_eq!(names(&drop("missing")), columns);

    let add = |name, quoted| {
        apply(TableChange::AddColumn {
            name: column(name, quoted),
            ty: ColumnType {
                data_type: DataType::Utf8,
                temporal: None,
            },
            comment: None,
            if_not_exists: false,
        })
    };
    for name in ["a", "b", "cc"] {
        assert_eq!(names(&add(name, false)), columns, "{name}");
    }
    assert_eq!(names(&add("A", true)), ["a", "B", "Cc", "cC", "A"]);
    assert!(add("z", false).fields[4].nullable);

    let alter = |name, change| {
        apply(TableChange::AlterColumn {
            name: column(name, false),
            change,
        })
    };
    let utf8 = ColumnChange::Type(ColumnType {
        data_type: DataType::Utf8,
        temporal: None,
    });
    assert_eq!(alter("A", utf8).fields[0].data_type, DataType::Utf8);
    assert!(alter("b", ColumnChange::DropNotNull).fields[1].nullable);
    assert!(!alter("cc", ColumnChange::DropNotNull).fields[2].nullable);
    assert_eq!(
        names(&alter("x", ColumnChange::Comment("c".into()))),
        columns
    );
    assert_eq!(
        names(&apply(TableChange::SetProperties(Default::default()))),
        columns
    );
}

#[test]
fn partition_transforms_parse_and_type_at_width_limits() {
    use PartitionTransform::*;
    for (text, transform) in [
        ("IDENTITY", Identity),
        ("Year", Year),
        ("month", Month),
        ("day", Day),
        ("hour", Hour),
        ("bucket[1]", Bucket(1)),
        ("TRUNCATE[2147483647]", Truncate(i32::MAX as u32)),
    ] {
        assert_eq!(PartitionTransform::parse(text), Some(transform));
        assert_eq!(
            PartitionTransform::parse(&transform.to_string()),
            Some(transform)
        );
    }
    for text in [
        "",
        "bucket",
        "bucket[0]",
        "bucket[2147483648]",
        "bucket[-1]",
        "bucket[x]",
        "bucket[1",
        "shard[1]",
        "bucket]",
    ] {
        assert_eq!(PartitionTransform::parse(text), None, "{text}");
    }
    assert_eq!(Identity.default_field_name("c"), "c");
    assert_eq!(Bucket(4).default_field_name("c"), "c_bucket_4");
    assert_eq!(Truncate(4).default_field_name("c"), "c_trunc_4");
    assert_eq!(Hour.default_field_name("c"), "c_hour");

    use DataType as T;
    use goose_ir::PartitionTransformExt;
    assert_eq!(Identity.result_type(&T::Utf8), Ok(T::Utf8));
    assert_eq!(Year.result_type(&T::Date32), Ok(T::Int32));
    assert_eq!(Day.result_type(&T::TimestampMicros), Ok(T::Date32));
    assert_eq!(Hour.result_type(&T::TimestampMicros), Ok(T::Int32));
    assert_eq!(Bucket(1).result_type(&T::Binary), Ok(T::Int32));
    assert_eq!(Truncate(1).result_type(&T::Int64), Ok(T::Int64));
    for (transform, source) in [
        (Identity, T::Variant),
        (Hour, T::Date32),
        (Month, T::Int64),
        (Bucket(1), T::Float64),
        (Truncate(1), T::Date32),
        (Bucket(0), T::Int64),
        (Truncate(u32::MAX), T::Int64),
    ] {
        assert!(
            transform.result_type(&source).is_err(),
            "{transform} {source}"
        );
    }
}

#[test]
fn default_grouping_rows_must_match_keys() {
    let input = Schema::new(vec![int("k")]);
    let keys = [col("k")];
    let output = Schema::new(vec![int("k"), int("n")]);
    let one = || ScalarValue::Int64(1);
    let check = |rows: &[Vec<ScalarValue>]| validate_default_groups(rows, &keys, &input, &output);
    assert_eq!(check(&[]), Ok(()));
    assert_eq!(check(&[vec![one()]]), Ok(()));
    for rows in [
        vec![vec![]],
        vec![vec![one(), one()]],
        vec![vec![ScalarValue::Utf8("a".into())]],
        vec![vec![ScalarValue::Null(DataType::Int64)]],
        vec![vec![one()], vec![one()]],
    ] {
        assert!(check(&rows).is_err(), "{rows:?}");
    }
    let wrong = Schema::new(vec![Field::new("k", DataType::Utf8, false)]);
    assert!(validate_default_groups(&[vec![one()]], &keys, &input, &wrong).is_err());
    assert!(validate_default_groups(&[vec![]], &[], &input, &Schema::empty()).is_err());
}

#[test]
fn grouping_sets_require_a_typed_id_and_nullable_rollups() {
    let input = Schema::new(vec![int("k")]);
    let keys = [col("k")];
    let rolled = Field::new("k", DataType::Int64, true);
    let output = Schema::new(vec![rolled.clone(), int("gid")]);
    let set = |id, keys: &[usize]| GroupingSet {
        id,
        keys: keys.to_vec(),
    };
    let check = |sets: &[GroupingSet], output: &Schema, rows: &[Vec<ScalarValue>]| {
        validate_default_groups_with_sets(rows, &keys, sets, &input, output)
    };
    let sets = [set(0, &[0]), set(1, &[])];
    assert_eq!(check(&sets, &output, &[]), Ok(()));
    let row = vec![ScalarValue::Null(DataType::Int64), ScalarValue::Int64(1)];
    assert_eq!(check(&sets, &output, &[row]), Ok(()));
    for bad in [
        vec![set(0, &[0]), set(0, &[])],
        vec![set(0, &[1])],
        vec![set(0, &[0, 0])],
    ] {
        assert!(check(&bad, &output, &[]).is_err(), "{bad:?}");
    }
    for schema in [
        Schema::new(vec![rolled.clone()]),
        Schema::new(vec![
            rolled.clone(),
            Field::new("gid", DataType::Int64, true),
        ]),
        Schema::new(vec![
            rolled.clone(),
            Field::new("gid", DataType::Int32, false),
        ]),
        Schema::new(vec![int("k"), int("gid")]),
        Schema::new(vec![Field::new("k", DataType::Utf8, true), int("gid")]),
    ] {
        assert!(check(&sets, &schema, &[]).is_err(), "{:?}", names(&schema));
    }
}

#[test]
fn expand_and_unnest_validate_output_fields() {
    use goose_ir::plan::expand_schema;
    use goose_ir::plan::validate_expand_schema;
    use goose_ir::plan::validate_unnest;
    let input = Schema::new(vec![int("i"), Field::new("v", DataType::Variant, false)]);
    let projections = vec![
        vec![col("i")],
        vec![lit(ScalarValue::Null(DataType::Int64))],
    ];
    let names = ["x".to_owned()];
    let schema = expand_schema(&input, &projections, &names).expect("expand");
    assert!(schema.field(0).nullable);
    assert_eq!(
        validate_expand_schema(&input, &projections, &schema),
        Ok(())
    );
    let strict = Schema::new(vec![int("x")]);
    assert!(validate_expand_schema(&input, &projections, &strict).is_err());
    assert!(expand_schema(&input, &[], &names).is_err());
    assert!(expand_schema(&input, &[vec![]], &names).is_err());
    assert!(expand_schema(&input, &[vec![col("i")], vec![lit("a")]], &names).is_err());

    let element = |name: &str| Field::new(name, DataType::Variant, true);
    let ordinal = Field::new("n", DataType::Int64, false);
    let check = |exprs: &[Expr], fields: &[Field], on: Option<&Expr>, mode| {
        validate_unnest(&input, exprs, fields, on, mode)
    };
    let v = [col("v")];
    let unnest = UnnestMode::Unnest;
    assert_eq!(check(&v, &[element("e")], None, unnest), Ok(()));
    assert_eq!(
        check(&v, &[element("e"), ordinal.clone()], None, unnest),
        Ok(())
    );
    // LEFT UNNEST pads unmatched rows, so its ordinality must be nullable.
    let on = lit(true);
    assert!(check(&v, &[element("e"), ordinal.clone()], Some(&on), unnest).is_err());
    assert!(check(&v, &[element("e")], Some(&lit(1_i64)), unnest).is_err());
    assert!(check(&[], &[], None, unnest).is_err());
    assert!(check(&v, &[], None, unnest).is_err());
    assert!(check(&[col("i")], &[element("e")], None, unnest).is_err());
    assert!(check(&v, &[int("e")], None, unnest).is_err());
    assert!(check(&v, &[element("e"), element("n")], None, unnest).is_err());
    let twice = [
        element("a").with_id(ColumnId(9)),
        element("b").with_id(ColumnId(9)),
    ];
    assert!(check(&[col("v"), col("v")], &twice, None, unnest).is_err());

    let flatten = UnnestMode::Flatten;
    let outputs = [
        Field::new("key", DataType::Utf8, true),
        Field::new("index", DataType::Int64, true),
        element("value"),
    ];
    assert_eq!(check(&v, &outputs, None, flatten), Ok(()));
    assert!(check(&v, &outputs[..2], None, flatten).is_err());
    assert!(check(&[col("i")], &outputs, None, flatten).is_err());
    let mut required = outputs.clone();
    required[0].nullable = false;
    assert!(check(&v, &required, None, flatten).is_err());
}

#[test]
fn rebuilding_nodes_checks_child_counts() {
    let leaf = || LogicalPlan::empty(Schema::new(vec![int("a")]));
    let filter = LogicalPlan::Filter {
        input: Box::new(leaf()),
        predicate: lit(true),
    };
    let limit = LogicalPlan::Limit {
        input: Box::new(leaf()),
        skip: 1,
        fetch: None,
    };
    let sort = LogicalPlan::Sort {
        input: Box::new(leaf()),
        exprs: vec![],
    };
    let join = LogicalPlan::Join {
        left: Box::new(leaf()),
        right: Box::new(leaf()),
        kind: JoinType::Cross.into(),
        condition: None,
        schema: Schema::new(vec![int("a"), int("a")]),
    };
    let with_ctes = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            materialized: true,
            id: 1,
            plan: leaf(),
        }],
        body: Box::new(leaf()),
    };
    for plan in [filter, limit, sort, join, with_ctes] {
        let children: Vec<_> = plan.children().into_iter().cloned().collect();
        let expected = children.len();
        assert_eq!(plan.with_new_children(children).as_ref(), Ok(&plan));
        for count in [0, expected + 1] {
            let wrong = std::iter::repeat_with(leaf).take(count).collect();
            assert!(
                matches!(plan.with_new_children(wrong), Err(IrError::InvalidPlan(_))),
                "{count}"
            );
        }
    }
    assert!(leaf().with_new_children(vec![leaf()]).is_err());
}

#[test]
fn distinct_of_no_columns_keeps_an_empty_input_empty() {
    let distinct = LogicalPlan::distinct(LogicalPlan::one_row());
    assert!(matches!(
        distinct,
        LogicalPlan::Limit {
            skip: 0,
            fetch: Some(1),
            ..
        }
    ));
    assert!(!distinct.is_distinct_aggregate());
    let input = LogicalPlan::empty(Schema::new(vec![int("a").with_id(ColumnId(1))]));
    let distinct = LogicalPlan::distinct(input.clone());
    assert_eq!(distinct.as_distinct_input(), Some(&input));
    assert!(input.is_empty_values() && !LogicalPlan::one_row().is_empty_values());

    let mut scan = TableScanSpec::new("t", Schema::new(vec![int("a").with_id(ColumnId(1))]));
    assert_eq!(
        scan.projected_schema().field(0).qualifier.as_deref(),
        Some("t")
    );
    scan.projection = Some(vec![1]);
    assert!(scan.try_projected_schema().is_err());
    assert!(scan.projected_schema().is_empty());
}

#[test]
fn scan_bounds_hold_for_every_arm() {
    let af = int("a").with_id(ColumnId(1));
    let ff = Field::new("f", DataType::Float64, false).with_id(ColumnId(2));
    let schema = Schema::new(vec![af.clone(), ff.clone()]);
    let a = col_ref(&af);
    let f = col_ref(&ff);
    let text = |e: Expr| -> Vec<String> {
        scan_bounds(&e, &schema)
            .iter()
            .map(ToString::to_string)
            .collect()
    };
    let gt = |n: i64| a.clone().gt(lit(n));
    let eq = |n: i64| a.clone().eq(lit(n));
    assert_eq!(text(gt(5).or(eq(2))), ["(a >= 2)"]);
    assert_eq!(text(eq(3).or(eq(7))), ["(a >= 3)", "(a <= 7)"]);
    assert!(text(gt(5)).is_empty());
    assert!(text(eq(1).or(f.clone().eq(lit(1.0_f64)))).is_empty());
    assert!(text(eq(1).or(is_null(a.clone()))).is_empty());
    // NaN sorts above every number, so no upper bound may be added.
    assert_eq!(
        text(f.clone().eq(lit(2.0_f64)).or(f.eq(lit(f64::NAN)))),
        ["(f >= 2)"]
    );
}

#[test]
fn certified_bounds_follow_column_lineage() {
    let a_field = Field::new("a", DataType::Int64, true).with_id(ColumnId(1));
    let values = |rows: &[Option<i64>]| LogicalPlan::Values {
        schema: Schema::new(vec![a_field.clone()]),
        rows: rows
            .iter()
            .map(|v| vec![v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)])
            .collect(),
    };
    let ctes = HashMap::new();
    let lookup = BoundLookup::new(None, &ctes);
    let bound = |plan: &LogicalPlan, slot| lookup.column(plan, slot);
    let integer = |lo, hi| Some(NumericBound::Integer(lo, hi));

    let base = values(&[Some(3), None, Some(-2)]);
    assert_eq!(bound(&base, 0), integer(-2, 3));
    assert_eq!(bound(&base, 1), None);
    let all_null = values(&[None]);
    assert_eq!(bound(&all_null, 0), None);

    let filtered = LogicalPlan::Filter {
        input: Box::new(base.clone()),
        predicate: col_ref(&a_field).gte(lit(0_i64)),
    };
    assert_eq!(bound(&filtered, 0), integer(0, 3));

    let union = LogicalPlan::Union {
        inputs: vec![base.clone(), values(&[Some(10)])],
        schema: base.schema(),
    };
    assert_eq!(bound(&union, 0), integer(-2, 10));
    let unbounded = LogicalPlan::Union {
        inputs: vec![base.clone(), all_null],
        schema: base.schema(),
    };
    assert_eq!(bound(&unbounded, 0), None);

    let ca = col_ref(&a_field);
    let counts = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(base.clone()),
        group_exprs: vec![ca.clone()],
        grouping_sets: vec![],
        aggr_exprs: vec![count_star(), min(ca.clone()), sum(ca)],
        schema: Schema::new(vec![int("a"), int("n"), int("m"), int("s")]),
    };
    assert_eq!(bound(&counts, 0), integer(-2, 3));
    assert_eq!(bound(&counts, 1), integer(0, 3));
    assert_eq!(bound(&counts, 2), integer(-2, 3));
    assert_eq!(bound(&counts, 3), None);

    let joined = |kind| LogicalPlan::Join {
        left: Box::new(base.clone()),
        right: Box::new(values(&[Some(100)])),
        kind: JoinKind::Regular(kind),
        condition: None,
        schema: Schema::new(vec![int("a"), int("b")]),
    };
    let inner = joined(JoinType::Inner);
    assert_eq!(bound(&inner, 1), integer(100, 100));
    let anti = joined(JoinType::LeftAnti);
    assert_eq!(bound(&anti, 0), integer(-2, 3));
    assert_eq!(bound(&anti, 1), None);
    let right_semi = joined(JoinType::RightSemi);
    assert_eq!(bound(&right_semi, 0), integer(100, 100));

    let windowed = |func, limit| LogicalPlan::Window {
        input: Box::new(base.clone()),
        window_exprs: vec![WindowExpr {
            func,
            args: vec![],
            partition_by: vec![],
            order_by: vec![],
            frame: None,
            filter: None,
            ignore_nulls: false,
            data_type: DataType::Int64,
        }],
        partition_limit: limit,
        schema: Schema::new(vec![int("a"), int("w")]),
    };
    let ranked = windowed(WindowFunc::RowNumber, None);
    assert_eq!(bound(&ranked, 1), integer(1, 3));
    let limited = windowed(WindowFunc::Rank, Some(2));
    assert_eq!(bound(&limited, 1), integer(1, 2));
    let counted = windowed(WindowFunc::Count, None);
    assert_eq!(bound(&counted, 1), integer(0, 3));
    let distribution = windowed(WindowFunc::CumeDist, None);
    assert_eq!(bound(&distribution, 1), None);

    let replay = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            materialized: true,
            id: 1,
            plan: base.clone(),
        }],
        body: Box::new(LogicalPlan::CteRef {
            id: 1,
            schema: base.schema(),
        }),
    };
    assert_eq!(bound(&replay, 0), integer(-2, 3));
    let dangling = LogicalPlan::CteRef {
        id: 2,
        schema: base.schema(),
    };
    assert_eq!(bound(&dangling, 0), None);
}

#[test]
fn sum_bounds_certifies_bounded_and_rejects_overflowing_sums() {
    use goose_ir::memo::PlanMemo;
    use goose_ir::properties::sum_bounds;

    let ctes = HashMap::new();
    let mut memo = PlanMemo::new();

    // Bounded Int64 values: [-2, 3] across at most 3 rows -> [-6, 9] fits in Int64.
    let i64_field = Field::new("a", DataType::Int64, true).with_id(ColumnId(1));
    let bounded_i64 = LogicalPlan::Values {
        schema: Schema::new(vec![i64_field.clone()]),
        rows: vec![
            vec![ScalarValue::Int64(3)],
            vec![ScalarValue::Null(DataType::Int64)],
            vec![ScalarValue::Int64(-2)],
        ],
    };
    assert_eq!(
        sum_bounds(
            &col_ref(&i64_field),
            &DataType::Int64,
            &bounded_i64,
            &ctes,
            None,
            &mut memo,
        ),
        Some(NumericBound::Integer(-6, 9))
    );

    // Strictly positive [10, 20] across up to 3 rows must still admit 1-row group lo = 10.
    let positive_i64 = LogicalPlan::Values {
        schema: Schema::new(vec![i64_field.clone()]),
        rows: vec![
            vec![ScalarValue::Int64(10)],
            vec![ScalarValue::Int64(15)],
            vec![ScalarValue::Int64(20)],
        ],
    };
    assert_eq!(
        sum_bounds(
            &col_ref(&i64_field),
            &DataType::Int64,
            &positive_i64,
            &ctes,
            None,
            &mut memo,
        ),
        Some(NumericBound::Integer(10, 60))
    );

    // Overflowing Int64 values: [1, i64::MAX] across 3 rows overflows Int64 -> None.
    let overflowing_i64 = LogicalPlan::Values {
        schema: Schema::new(vec![i64_field.clone()]),
        rows: vec![
            vec![ScalarValue::Int64(1)],
            vec![ScalarValue::Int64(i64::MAX)],
            vec![ScalarValue::Int64(1)],
        ],
    };
    assert_eq!(
        sum_bounds(
            &col_ref(&i64_field),
            &DataType::Int64,
            &overflowing_i64,
            &ctes,
            None,
            &mut memo,
        ),
        None
    );

    // Narrow Int32 scan under Limit(100): i32 bounds * 100 fit inside Int64 output.
    let i32_field = Field::new("n", DataType::Int32, false).with_id(ColumnId(2));
    let scan = LogicalPlan::TableScan(TableScanSpec::new(
        "t",
        Schema::new(vec![i32_field.clone()]),
    ));
    assert_eq!(
        sum_bounds(
            &col_ref(&i32_field),
            &DataType::Int64,
            &scan,
            &ctes,
            None,
            &mut memo,
        ),
        None
    );
    let limited = LogicalPlan::Limit {
        input: Box::new(scan),
        skip: 0,
        fetch: Some(100),
    };
    assert_eq!(
        sum_bounds(
            &col_ref(&i32_field),
            &DataType::Int64,
            &limited,
            &ctes,
            None,
            &mut memo,
        ),
        Some(NumericBound::Integer(
            i128::from(i32::MIN) * 100,
            i128::from(i32::MAX) * 100
        ))
    );

    // Decimal(12, 2) on unbounded scan sums safely into Decimal(38, 2); Decimal(38, 2) does not.
    let narrow_dec = Field::new("d", DataType::Decimal(12, 2), false).with_id(ColumnId(3));
    let wide_dec = Field::new("w", DataType::Decimal(38, 2), false).with_id(ColumnId(4));
    let dec_scan = LogicalPlan::TableScan(TableScanSpec::new(
        "d",
        Schema::new(vec![narrow_dec.clone(), wide_dec.clone()]),
    ));
    assert!(
        sum_bounds(
            &col_ref(&narrow_dec),
            &DataType::Decimal(38, 2),
            &dec_scan,
            &ctes,
            None,
            &mut memo,
        )
        .is_some()
    );
    assert_eq!(
        sum_bounds(
            &col_ref(&wide_dec),
            &DataType::Decimal(38, 2),
            &dec_scan,
            &ctes,
            None,
            &mut memo,
        ),
        None
    );
}
