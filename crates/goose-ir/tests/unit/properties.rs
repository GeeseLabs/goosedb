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

#[path = "multiplicity.rs"]
mod multiplicity;

mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use goose_ir::domain::ProvenDomain;
    use goose_ir::properties::test_utils::*;
    use goose_ir::properties::*;
    use goose_ir::*;

    fn integers(names: &[&str]) -> Schema {
        Schema::new(
            names
                .iter()
                .map(|&n| Field::new(n, DataType::Int64, true).with_id(next_column_id()))
                .collect(),
        )
    }

    fn c(schema: &Schema, name: &str) -> Expr {
        col_ref(schema.field(schema.index_of(name).expect("column in schema")))
    }

    fn bounds(p: &LogicalProperties, i: usize, lo: i128, hi: i128) {
        assert_eq!(
            p.domain(i).unwrap().to_numeric_bound(),
            Some(NumericBound::Integer(lo, hi))
        );
    }

    #[test]
    fn indexed_slot_resolution_matches_schema_scans() {
        use goose_ir::ColumnId;
        let mut schema = integers(&["x", "x", "a.x", "a.b.x", "y", "y", "z"]);
        schema.fields[0].qualifier = Some("a".into());
        schema.fields[1].qualifier = Some("b".into());
        schema.fields[1].id = ColumnId::UNBOUND;
        schema.fields[4].id = ColumnId(7);
        schema.fields[5].id = ColumnId(7);
        schema.fields[6].id = ColumnId(8);
        let index = SchemaSlotIndex::new(&schema);
        for id in [ColumnId::UNBOUND, ColumnId(7), ColumnId(8), ColumnId(99)] {
            assert_eq!(index.first_by_id(id), schema.index_of_id(id));
            for q in [None, Some("a"), Some("b"), Some("a.b")] {
                for name in ["x", "b.x", "a.x", "y", "z", "missing"] {
                    let e = goose_ir::col_with_id(id, q.map(str::to_owned), name, DataType::Int64);
                    assert_eq!(index.unique_slot(&e), column_slot(&e, &schema), "{e:?}");
                }
            }
        }
        for i in 0..=schema.len() {
            assert_eq!(index.resolved_col_ref(i), resolved_col_ref(&schema, i));
        }
    }

    #[test]
    fn consecutive_wide_projections_index_equivalence_classes_once() {
        const CLASSES: usize = 2048;
        let schema = |width| {
            Schema::new(
                (0..width)
                    .map(|i| {
                        Field::new(format!("v{i}"), DataType::Int64, false)
                            .with_id(next_column_id())
                    })
                    .collect(),
            )
        };
        let input = schema(CLASSES);
        let output = schema(2 * CLASSES);
        let props = LogicalProperties {
            non_null: (0..CLASSES).collect(),
            ..Default::default()
        };
        let repeated: Vec<_> = (0..output.len())
            .map(|i| goose_ir::col_ref(input.field(i / 2)))
            .collect();
        let pairs = project(&props, &repeated, &input, &output);
        assert_eq!(pairs.equivalences.len(), CLASSES);
        let reversed: Vec<_> = output.fields.iter().rev().map(goose_ir::col_ref).collect();
        TEST_EQUIVALENCE_PROBES.set(0);
        let projected = project(&pairs, &reversed, &output, &output);
        assert_eq!(projected.equivalences, pairs.equivalences);
        let probes = TEST_EQUIVALENCE_PROBES.get();
        assert!(
            (output.len()..=2 * output.len()).contains(&probes),
            "{probes} probes"
        );
    }

    #[test]
    fn deriving_narrowed_values_properties_indexes_the_input_once() {
        const WIDTH: usize = 4096;
        let input = Schema::new(
            (0..WIDTH)
                .map(|i| {
                    Field::new(format!("v{i}"), DataType::Int64, false).with_id(next_column_id())
                })
                .collect(),
        );
        let schema = input
            .project(&(0..WIDTH).step_by(2).collect::<Vec<_>>())
            .unwrap();
        let projection = LogicalPlan::Project {
            exprs: schema.fields.iter().map(goose_ir::col_ref).collect(),
            schema,
            input: Box::new(LogicalPlan::Values {
                schema: input,
                rows: vec![(0..WIDTH as i64).map(ScalarValue::Int64).collect()],
            }),
        };
        TEST_SLOT_FIELDS.set(0);
        let props = LogicalProperties::derive(&projection);
        assert_eq!(props.constants.len(), WIDTH / 2);
        // One index build and at most three probes per retained field for
        // constants, domains and equivalence classes.
        let fields = TEST_SLOT_FIELDS.get();
        assert!(
            (WIDTH..=WIDTH + 3 * WIDTH / 2).contains(&fields),
            "{fields} fields"
        );
    }

    #[test]
    fn cte_replay_remaps_only_unambiguous_typed_facts() {
        let producer = integers(&["k", "n", "m"]);
        let mut facts = LogicalProperties::derive(&LogicalPlan::Values {
            schema: producer.clone(),
            rows: [[7, 1, 1], [7, 2, 2]]
                .map(|r| r.map(ScalarValue::Int64).to_vec())
                .to_vec(),
        });
        facts.unique_keys = UniqueKeySet::one(vec![1]);
        facts.equivalences = vec![vec![1, 2]];
        facts.ordering = vec![OrderKey {
            slot: 1,
            ascending: true,
            nulls_first: false,
        }];
        let mut consumer = producer.project(&[2, 0, 1]).unwrap();
        let p = facts.for_cte_consumer(&consumer);
        assert!(p.infallible && p.ordering.is_empty());
        assert_eq!(p.constants.get(&1), Some(&ScalarValue::Int64(7)));
        assert_eq!(p.non_null, BTreeSet::from([0, 1, 2]));
        assert_eq!(p.equivalences, [vec![0, 2]]);
        assert!(p.unique_on(&[2]) && !p.unique_on(&[1]));
        bounds(&p, 0, 1, 2);
        assert_eq!(p.schema.as_deref(), Some(&consumer));
        // An unrecognized fresh ID on a reordered consumer drops that slot's facts.
        consumer.fields[0].id = next_column_id();
        assert!(facts.for_cte_consumer(&consumer).domain(0).is_none());

        let dup_id = producer.project(&[1, 1]).unwrap();
        let mut wrong_type = producer.project(&[1]).unwrap();
        wrong_type.fields[0].data_type = DataType::Utf8;
        for invalid in [dup_id, integers(&["missing"]), wrong_type] {
            let p = facts.for_cte_consumer(&invalid);
            assert!(!p.infallible && p.domains.is_empty() && !p.unique_on(&[0, 1]));
        }
        let dup_producer = producer.project(&[0, 1, 1]).unwrap();
        facts.schema = Some(Arc::new(dup_producer));
        assert!(
            !facts
                .for_cte_consumer(&producer.project(&[1]).unwrap())
                .infallible
        );
        facts.schema = None;
        let unknown = facts.for_cte_consumer(&consumer);
        assert_eq!((unknown.min_rows, unknown.max_rows), (2, Some(2)));
        assert!(!unknown.infallible && unknown.constants.is_empty() && unknown.non_null.is_empty());
        assert!(unknown.domains.is_empty() && unknown.equivalences.is_empty());
        assert!(unknown.ordering.is_empty() && unknown.candidate_keys().next().is_none());
    }

    #[test]
    fn scan_and_filter_intersect_equal_columns() {
        let mut schema = integers(&["a", "b", "c"]);
        schema.fields[2].nullable = false;
        let (ca, cb, cc) = (c(&schema, "a"), c(&schema, "b"), c(&schema, "c"));
        let mut scan = TableScanSpec::new("t", schema);
        let eq = ca.clone().eq(cb.clone());
        let range = eq
            .clone()
            .and(ca.clone().gte(lit(5_i64)))
            .and(cb.clone().lte(lit(10_i64)));
        let filter = |predicate| {
            LogicalProperties::derive(&LogicalPlan::Filter {
                input: Box::new(LogicalPlan::TableScan(scan.clone())),
                predicate,
            })
        };
        let p = filter(range.clone());
        bounds(&p, 0, 5, 10);
        assert_eq!(p.domain(0), p.domain(1));
        assert!(
            filter(
                eq.and(ca.clone().gt(lit(10_i64)))
                    .and(cb.clone().lt(lit(5_i64)))
            )
            .is_contradictory()
        );
        // Advisory scan filters and schema nullable=false flags are NOT proven constraints.
        scan.filters.push(range.clone());
        let scan_props = LogicalProperties::derive(&LogicalPlan::TableScan(scan.clone()));
        assert!(scan_props.non_null.is_empty());
        assert!(scan_props.domains.is_empty());
        assert!(scan_props.constants.is_empty());
        assert!(scan_props.equivalences.is_empty());

        // Enforcing Filter establishes proofs that propagate into Aggregate.
        let enforced = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::TableScan(scan.clone())),
            predicate: range.and(goose_ir::is_not_null(cc.clone())),
        };
        let grouped = LogicalProperties::derive(&LogicalPlan::Aggregate {
            input: Box::new(enforced.clone()),
            group_exprs: vec![cb.clone(), cc, ca.clone()],
            grouping_sets: vec![],
            aggr_exprs: vec![goose_ir::count_star()],
            default_groups: vec![],
            schema: integers(&["b", "c", "a", "n"]),
        });
        assert_eq!(grouped.equivalences, vec![vec![0, 2]]);
        bounds(&grouped, 2, 5, 10);
        assert!(grouped.is_non_null(1));
        assert!(grouped.is_non_null(3));
        // Unbounded COUNT(*) proves non-null without assuming <= i64::MAX sign safety.
        assert_eq!(
            grouped.domain(3).unwrap().to_numeric_bound(),
            Some(NumericBound::Integer(
                i128::from(i64::MIN),
                i128::from(i64::MAX)
            ))
        );

        let const_filter = LogicalPlan::Filter {
            input: Box::new(enforced),
            predicate: cb.eq(lit(7_i64)),
        };
        let p = LogicalProperties::derive(&const_filter);
        assert_eq!(p.constants[&0], ScalarValue::Int64(7));
        let impossible = LogicalPlan::Filter {
            input: Box::new(const_filter),
            predicate: goose_ir::is_null(ca),
        };
        assert!(LogicalProperties::derive(&impossible).is_contradictory());
    }

    #[test]
    fn doubling_cte_union_widens_ranges_within_budget_and_preserves_null_nan() {
        let schema = integers(&["x"]);
        let cx = c(&schema, "x");
        let mut ctes = vec![goose_ir::CteDef {
            materialized: false,
            id: 0,
            plan: LogicalPlan::Values {
                schema: schema.clone(),
                rows: vec![vec![0_i64.into()]],
            },
        }];
        for k in 1..=25u64 {
            let prev = LogicalPlan::CteRef {
                id: k - 1,
                schema: schema.clone(),
            };
            let shifted = LogicalPlan::Project {
                input: Box::new(prev.clone()),
                exprs: vec![cx.clone() + lit(1_i64 << k)],
                schema: schema.clone(),
            };
            ctes.push(goose_ir::CteDef {
                materialized: false,
                id: k,
                plan: LogicalPlan::Union {
                    inputs: vec![prev, shifted],
                    schema: schema.clone(),
                },
            });
        }
        let body = LogicalPlan::CteRef {
            id: 25,
            schema: schema.clone(),
        };
        let p = LogicalProperties::derive(&LogicalPlan::WithCtes {
            ctes,
            body: Box::new(body),
        });
        assert!(p.is_non_null(0));
        let d = p.domain(0).unwrap();
        assert!(d.ranges().len() <= MAX_DOMAIN_RANGES);
        assert_eq!(
            d.to_numeric_bound(),
            Some(NumericBound::Integer(0, (1_i128 << 26) - 2))
        );

        // Widening a >MAX_DOMAIN_RANGES float domain preserves NULL and NaN membership.
        let f_schema = Schema::new(vec![Field::new("f", DataType::Float64, true)]);
        let mut rows: Vec<Vec<ScalarValue>> = (0..=(MAX_DOMAIN_RANGES as i64 + 10))
            .map(|i| vec![ScalarValue::Float64((i * 2) as f64)])
            .collect();
        rows.push(vec![ScalarValue::Null(DataType::Float64)]);
        rows.push(vec![ScalarValue::Float64(f64::NAN)]);
        let fp = LogicalProperties::derive(&LogicalPlan::Values {
            schema: f_schema,
            rows,
        });
        let fd = fp.domain(0).unwrap();
        assert_eq!(fd.ranges().len(), 1);
        assert!(fd.may_be_null());
        assert!(fd.may_be_nan());
    }

    #[test]
    fn malformed_values_row_widths_fail_conservatively_without_panicking() {
        let p = LogicalProperties::derive(&LogicalPlan::Values {
            schema: integers(&["a", "b"]),
            rows: vec![vec![1_i64.into()], vec![]],
        });
        assert_eq!((p.min_rows, p.max_rows), (2, Some(2)));
        assert!(p.domains.is_empty());
        assert!(p.non_null.is_empty());
    }

    #[test]
    fn float_equality_never_substitutes_representations() {
        let schema = Schema::new(
            ["a", "b"]
                .map(|n| Field::new(n, DataType::Float64, true).with_id(next_column_id()))
                .into(),
        );
        let (ca, cb) = (c(&schema, "a"), c(&schema, "b"));
        for (a, b) in [(-0.0, 0.0), (f64::NAN, f64::NAN)] {
            let p = LogicalProperties::derive(&LogicalPlan::Filter {
                input: Box::new(LogicalPlan::Values {
                    schema: schema.clone(),
                    rows: vec![vec![a.into(), b.into()]],
                }),
                predicate: ca.clone().eq(cb.clone()).and(ca.clone().eq(lit(a))),
            });
            assert!(!p.is_contradictory());
            assert!(p.is_non_null(1));
            assert_eq!(p.domain(0).unwrap().may_be_nan(), a.is_nan());
            assert!(p.constants.is_empty() && p.equivalences.is_empty());
        }
    }

    #[test]
    fn projected_domains_preserve_gaps_and_check_each_endpoint() {
        let mut schema = integers(&["x", "big", "small", "missing"]);
        schema.fields[2].data_type = DataType::Int32;
        let (cx, cbig, csmall, cmissing) = (
            c(&schema, "x"),
            c(&schema, "big"),
            c(&schema, "small"),
            c(&schema, "missing"),
        );
        let input = LogicalPlan::Values {
            schema,
            rows: [1_i32, 4]
                .map(|n| {
                    vec![
                        i64::from(n).into(),
                        i64::MAX.into(),
                        n.into(),
                        ScalarValue::Null(DataType::Int64),
                    ]
                })
                .into(),
        };
        let shift = cx.clone() + lit(5_i64);
        assert_eq!(
            expr_proven_numeric_bound(
                &shift,
                &input.schema(),
                &LogicalProperties::derive(&input),
                false
            ),
            Some(NumericBound::Integer(6, 9))
        );
        let p = LogicalProperties::derive(&LogicalPlan::Project {
            input: Box::new(input),
            exprs: vec![
                cx.clone(),
                cx.clone(),
                lit(3_i64),
                shift,
                cbig + lit(5_i64),
                goose_ir::cast(csmall, DataType::Int64),
                Expr::Case {
                    operand: None,
                    when_then: vec![(cx.gt(lit(2_i64)), lit(8_i64))],
                    else_expr: Some(Box::new(lit(2_i64))),
                    data_type: DataType::Int64,
                },
                goose_ir::scalar_fn(
                    goose_ir::ScalarFunc::Coalesce,
                    vec![cmissing.clone(), lit(6_i64), lit(9_i64)],
                ),
                cmissing.clone(),
                cmissing,
            ],
            schema: integers(&[
                "x", "y", "lit", "shift", "overflow", "wide", "case", "coalesce", "m", "n",
            ]),
        });
        assert_eq!(p.equivalences, vec![vec![0, 1]]);
        assert_eq!(p.constants[&2], ScalarValue::Int64(3));
        bounds(&p, 3, 6, 9);
        assert_eq!(p.domain(3).unwrap().ranges().len(), 2);
        assert!(p.domain(4).is_none() && p.is_non_null(4));
        bounds(&p, 5, 1, 4);
        bounds(&p, 6, 2, 8);
        assert!(p.is_non_null(6) && p.is_non_null(7));
        assert_eq!(p.constants[&7], ScalarValue::Int64(6));
        assert!(!p.is_non_null(8));
        assert_eq!(p.min_rows, 2);
    }

    #[test]
    fn aggregate_and_window_domains_use_input_cardinality() {
        let in_schema = integers(&["x"]);
        let cx = c(&in_schema, "x");
        let input = LogicalPlan::Values {
            schema: in_schema,
            rows: vec![vec![3_i64.into()], vec![8_i64.into()]],
        };
        let aggregate = |input| {
            LogicalProperties::derive(&LogicalPlan::Aggregate {
                input: Box::new(input),
                group_exprs: vec![],
                grouping_sets: vec![],
                default_groups: vec![],
                aggr_exprs: vec![
                    goose_ir::count_star(),
                    goose_ir::min(cx.clone()),
                    goose_ir::max(cx.clone()),
                ],
                schema: integers(&["n", "lo", "hi"]),
            })
        };
        let p = aggregate(input.clone());
        assert_eq!((p.min_rows, p.max_rows), (1, Some(1)));
        bounds(&p, 0, 0, 2);
        assert!(p.is_non_null(0) && p.is_non_null(1) && p.is_non_null(2));
        bounds(&p, 1, 3, 8);
        let p = aggregate(LogicalPlan::Filter {
            input: Box::new(input.clone()),
            predicate: cx.clone().gt(lit(0_i64)),
        });
        bounds(&p, 2, 3, 8);
        assert!(!p.is_non_null(1) && !p.is_non_null(2));
        let p = aggregate(LogicalPlan::empty(input.schema()));
        assert_eq!(p.min_rows, 1);
        assert_eq!(p.constants[&0], ScalarValue::Int64(0));
        assert_eq!(p.domain(1), Some(&ProvenDomain::null_only(DataType::Int64)));
        let window_exprs = [WindowFunc::RowNumber, WindowFunc::Rank, WindowFunc::Count]
            .map(|func| goose_ir::WindowExpr {
                func,
                args: vec![],
                partition_by: vec![],
                order_by: vec![],
                frame: None,
                filter: None,
                data_type: DataType::Int64,
                ignore_nulls: false,
            })
            .into();
        let p = LogicalProperties::derive(&LogicalPlan::Window {
            input: Box::new(input),
            window_exprs,
            partition_limit: Some(1),
            schema: integers(&["x", "rn", "rank", "n"]),
        });
        assert_eq!(p.non_null.len(), 4);
        bounds(&p, 1, 1, 2);
        bounds(&p, 2, 1, 1);
        bounds(&p, 3, 0, 2);
    }

    #[test]
    fn bounds_keys_and_null_order_survive_only_proven_operators() {
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int64, true).with_id(next_column_id()),
        ]);
        let ck = c(&schema, "k");
        let mut scan = TableScanSpec::new("t", schema.clone());
        scan.limit = Some(1);
        assert!(!LogicalProperties::derive(&LogicalPlan::TableScan(scan)).unique_on(&[]));
        let values = LogicalPlan::Values {
            rows: vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]],
            schema: schema.clone(),
        };
        let one = LogicalPlan::Limit {
            input: Box::new(values.clone()),
            skip: 1,
            fetch: Some(1),
        };
        let p = LogicalProperties::derive(&one);
        assert_eq!((p.min_rows, p.max_rows), (1, Some(1)));
        let distinct = LogicalPlan::distinct(values);
        let sort = LogicalPlan::Sort {
            input: Box::new(distinct),
            exprs: vec![SortExpr::new(ck.clone(), false, true)],
        };
        let name = Schema::new(vec![
            Field::new("v", DataType::Int64, true).with_id(next_column_id()),
        ]);
        let cv = c(&name, "v");
        let copy = LogicalPlan::Project {
            input: Box::new(sort.clone()),
            exprs: vec![ck.clone()],
            schema: name.clone(),
        };
        let p = LogicalProperties::derive(&copy);
        assert!(p.unique_on(&[0]));
        assert!(p.ordered_on(&[SortExpr::new(cv.clone(), false, true)], &name));
        assert!(!p.ordered_on(&[SortExpr::new(cv, false, false)], &name));
        let duplicate = LogicalPlan::Project {
            input: Box::new(sort.clone()),
            exprs: vec![lit(3_i64), ck.clone(), ck],
            schema: Schema::new(
                ["literal", "first", "second"]
                    .map(|name| Field::new(name, DataType::Int64, true).with_id(next_column_id()))
                    .into(),
            ),
        };
        let facts = LogicalProperties::derive(&duplicate);
        assert_eq!(facts.candidate_keys().next(), Some([1].as_slice()));
        assert_eq!(facts.ordering[0].slot, 1);
        assert_eq!(facts.constants.get(&0), Some(&ScalarValue::Int64(3)));
        let replaced = LogicalPlan::Project {
            input: Box::new(sort),
            exprs: vec![lit(1i64)],
            schema: name,
        };
        let p = LogicalProperties::derive(&replaced);
        assert!(!p.unique_on(&[0]));
        assert!(p.ordering.is_empty());
    }

    #[test]
    fn checked_integer_arithmetic_intervals() {
        use BinaryOp::Div;
        use BinaryOp::IntDiv;
        use BinaryOp::Mod;
        use BinaryOp::Mul;
        use NumericBound::Integer;
        let schema = integers(&["x", "y"]);
        let (cx, cy) = (c(&schema, "x"), c(&schema, "y"));
        let bound = |a, op, b| {
            let expr = goose_ir::binary(cx.clone(), op, cy.clone());
            expr_numeric_bound(&expr, &schema, false, &|i| Some([a, b][i]))
        };
        let pos = Integer(3, 8);
        let neg = Integer(-9, -2);
        let mixed = Integer(-7, 13);
        for (a, op, b, expected) in [
            (pos, Mul, pos, Integer(9, 64)),
            (neg, Mul, neg, Integer(4, 81)),
            (pos, Mul, neg, Integer(-72, -6)),
            (mixed, Mul, neg, Integer(-117, 63)),
            (mixed, Mul, mixed, Integer(-91, 169)),
            (pos, Mod, neg, Integer(0, 8)),
            (neg, Mod, pos, Integer(-7, 0)),
            (mixed, Mod, neg, Integer(-7, 8)),
            (mixed, Mod, Integer(1, 1), Integer(0, 0)),
            (pos, IntDiv, pos, Integer(0, 2)),
            (neg, IntDiv, neg, Integer(0, 4)),
            (neg, IntDiv, pos, Integer(-3, 0)),
            (mixed, IntDiv, neg, Integer(-6, 3)),
            (mixed, IntDiv, pos, Integer(-2, 4)),
        ] {
            assert_eq!(bound(a, op, b), Some(expected));
        }
        // SQL / returns Float64 even for integer inputs.
        assert_eq!(bound(pos, Div, pos), None);
        let min = i128::from(i64::MIN);
        let max = i128::from(i64::MAX);
        assert_eq!(bound(Integer(0, max), Mul, Integer(2, 2)), None);
        for op in [Mod, IntDiv] {
            for divisor in [Integer(0, 0), Integer(-1, 1), Integer(-3, 0), Integer(0, 3)] {
                assert_eq!(bound(pos, op, divisor), None);
            }
            assert_eq!(bound(Integer(min, 0), op, Integer(-1, -1)), None);
        }
        let negate = |a| {
            expr_numeric_bound(
                &goose_ir::unary(UnaryOp::Neg, cx.clone()),
                &schema,
                false,
                &|_| Some(a),
            )
        };
        assert_eq!(negate(pos), Some(Integer(-8, -3)));
        assert_eq!(negate(neg), Some(Integer(2, 9)));
        assert_eq!(negate(mixed), Some(Integer(-13, 7)));
        assert_eq!(negate(Integer(min, max)), None);
        assert_eq!(
            expr_numeric_bound(
                &goose_ir::unary(UnaryOp::Neg, lit(0_u64)),
                &schema,
                false,
                &|_| None
            ),
            None
        );
    }

    #[test]
    fn unsupported_arithmetic_skips_operand_domains() {
        let schema = Schema::new(vec![
            Field::new("x", DataType::Int64, false).with_id(next_column_id()),
            Field::new("y", DataType::Int32, false).with_id(next_column_id()),
            Field::new("d", DataType::Decimal(12, 2), false).with_id(next_column_id()),
            Field::new("f", DataType::Float32, false).with_id(next_column_id()),
        ]);
        let (cx, cy, cd, cf) = (
            c(&schema, "x"),
            c(&schema, "y"),
            c(&schema, "d"),
            c(&schema, "f"),
        );
        let widened = cd.clone() * cd.clone();
        assert_eq!(
            expr_numeric_bound(&widened, &schema, false, &|_| panic!("unexpected lookup")),
            None
        );
        assert_eq!(
            expr_numeric_bound(&widened, &schema, true, &|_| None),
            Some(NumericBound::Decimal((10_i128.pow(12) - 1).pow(2), 4))
        );
        for expr in [
            goose_ir::binary(cx.clone(), BinaryOp::Div, cx.clone()),
            cx.clone()
                + goose_ir::cast(
                    goose_ir::binary(cx.clone(), BinaryOp::Div, cx.clone()),
                    DataType::Int64,
                ),
            cx.clone() + cy,
            cf.clone() * cf.clone(),
            goose_ir::unary(UnaryOp::Neg, cf),
            goose_ir::binary(cd.clone(), BinaryOp::Mod, cd.clone()),
            cd + cx,
        ] {
            assert_eq!(
                expr_numeric_bound(&expr, &schema, true, &|_| panic!(
                    "unexpected lookup for {expr}"
                )),
                None
            );
        }
    }

    #[test]
    fn integer_intervals_respect_operand_widths() {
        use BinaryOp::IntDiv;
        use BinaryOp::Mod;
        use BinaryOp::Mul;
        use NumericBound::Integer;
        for ty in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
        ] {
            let min = -(1_i128 << (ty.integer_bits().unwrap() - 1));
            let schema = Schema::new(vec![
                Field::new("a", ty.clone(), true).with_id(next_column_id()),
            ]);
            let neg = goose_ir::unary(UnaryOp::Neg, c(&schema, "a"));
            for lo in [min - 1, min] {
                assert_eq!(
                    expr_numeric_bound(&neg, &schema, false, &|_| Some(Integer(lo, 0))),
                    None
                );
                for op in [IntDiv, Mod, Mul] {
                    assert_eq!(integer_arithmetic_bound((lo, 0), op, (-2, -1), &ty), None);
                    assert_eq!(integer_arithmetic_bound((lo, 0), op, (-1, -1), &ty), None);
                }
            }
            assert_eq!(
                integer_arithmetic_bound((min, -min - 1), IntDiv, (min, min), &ty),
                Some(Integer(0, 1))
            );
            assert_eq!(
                integer_arithmetic_bound((min, -min - 1), Mod, (min, min), &ty),
                Some(Integer(min + 1, -min - 1))
            );
        }
        for ty in [
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
        ] {
            let max = (1_i128 << ty.integer_bits().unwrap()) - 1;
            assert_eq!(integer_arithmetic_bound((0, max), Mul, (1, 2), &ty), None);
            assert_eq!(
                integer_arithmetic_bound((max, max), Mul, (max, max), &ty),
                None
            );
            assert_eq!(
                integer_arithmetic_bound((0, max), Mul, (1, 1), &ty),
                Some(Integer(0, max))
            );
        }
    }

    #[test]
    fn int8_interval_proofs_cover_every_checked_scalar_result() {
        use BinaryOp::IntDiv;
        use BinaryOp::Mod;
        use BinaryOp::Mul;
        use NumericBound::Integer;
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int8, true).with_id(next_column_id()),
        ]);
        let neg = goose_ir::unary(UnaryOp::Neg, c(&schema, "a"));
        // Cover every scalar pair and every pair inside blocks spanning both signs,
        // zero and the signed endpoints.
        let intervals = (i8::MIN..=i8::MAX)
            .map(|v| (v, v))
            .chain([
                (i8::MIN, -1),
                (-127, -2),
                (-7, 9),
                (0, 127),
                (1, 127),
                (i8::MIN, i8::MAX),
            ])
            .collect::<Vec<_>>();
        let wide = |(l, h): (i8, i8)| (i128::from(l), i128::from(h));
        for &a in &intervals {
            let (lo, hi) = wide(a);
            let bound = expr_numeric_bound(&neg, &schema, false, &|_| Some(Integer(lo, hi)));
            if let Some(Integer(l, h)) = bound {
                for x in a.0..=a.1 {
                    assert!((l..=h).contains(&i128::from(x.checked_neg().unwrap())));
                }
            } else {
                assert_eq!(a.0, i8::MIN);
            }
            for &b in &intervals {
                for op in [Mul, IntDiv, Mod] {
                    let bound = integer_arithmetic_bound(wide(a), op, wide(b), &DataType::Int8);
                    let mut total = true;
                    for x in a.0..=a.1 {
                        for y in b.0..=b.1 {
                            let value = match op {
                                Mul => x.checked_mul(y),
                                IntDiv => x.checked_div(y),
                                Mod => x.checked_rem(y),
                                _ => unreachable!(),
                            };
                            total &= value.is_some();
                            if let Some(Integer(l, h)) = bound {
                                assert!((l..=h).contains(&i128::from(value.unwrap())));
                            }
                        }
                    }
                    assert_eq!(bound.is_some(), total, "{a:?} {op:?} {b:?}");
                }
            }
        }
    }

    #[test]
    fn numeric_bounds_prove_fitting_and_reject_overflow() {
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int32, false).with_id(next_column_id()),
            Field::new("u", DataType::UInt16, false).with_id(next_column_id()),
            Field::new("d", DataType::Decimal(38, 2), true).with_id(next_column_id()),
        ]);
        let a = c(&schema, "a");
        let u = c(&schema, "u");
        let d = c(&schema, "d");
        let bound_a = |lo, hi| move |slot| (slot == 0).then_some(NumericBound::Integer(lo, hi));

        let expr = (a.clone() + Expr::Literal(ScalarValue::Int32(10)))
            - Expr::Literal(ScalarValue::Int32(3));
        assert_eq!(
            expr_numeric_bound(&expr, &schema, false, &bound_a(-5, 20)),
            Some(NumericBound::Integer(2, 27))
        );
        assert_eq!(
            expr_numeric_bound(
                &(a.clone() + Expr::Literal(ScalarValue::Int32(1))),
                &schema,
                false,
                &bound_a(0, i128::from(i32::MAX)),
            ),
            None
        );
        assert_eq!(
            expr_numeric_bound(
                &(u - Expr::Literal(ScalarValue::UInt16(5))),
                &schema,
                false,
                &|slot| (slot == 1).then_some(NumericBound::Integer(3, 10)),
            ),
            None
        );
        let narrowed = Expr::Cast {
            expr: Box::new(a),
            data_type: DataType::Int16,
        };
        assert_eq!(
            expr_numeric_bound(&narrowed, &schema, false, &bound_a(-100, 100)),
            Some(NumericBound::Integer(-100, 100))
        );
        assert_eq!(
            expr_numeric_bound(
                &narrowed,
                &schema,
                false,
                &bound_a(0, i128::from(i16::MAX) + 1)
            ),
            None
        );

        let scaled = d.clone() * Expr::Literal(ScalarValue::Int32(-5));
        assert_eq!(
            expr_numeric_bound(&scaled, &schema, true, &|slot| {
                (slot == 2).then_some(NumericBound::Decimal(1000, 2))
            }),
            Some(NumericBound::Decimal(5000, 2))
        );
        assert_eq!(expr_numeric_bound(&scaled, &schema, true, &|_| None), None);

        let half = d * Expr::Literal(ScalarValue::Decimal128(5, 1, 1));
        let lookup = |slot: usize| (slot == 2).then_some(NumericBound::Decimal(1_000_000, 2));
        assert!(half.is_infallible_with(
            Some(&schema),
            false,
            &|_| false,
            Some((true, Some(&lookup))),
        ));
        assert!(!half.is_infallible_with(Some(&schema), false, &|_| false, None));

        assert_eq!(
            sum_bound(
                &DataType::Decimal(15, 2),
                &DataType::Decimal(38, 2),
                6_000_000
            ),
            Some(NumericBound::Decimal(5_999_999_999_999_994_000_000, 2))
        );
        assert_eq!(
            sum_bound(&DataType::Decimal(38, 2), &DataType::Decimal(38, 2), 2),
            None
        );
        assert_eq!(
            sum_bound(&DataType::Int32, &DataType::Int64, 0),
            Some(NumericBound::Integer(0, 0))
        );
        assert_eq!(
            sum_bound(&DataType::Int32, &DataType::Int64, 1),
            Some(NumericBound::Integer(
                i128::from(i32::MIN),
                i128::from(i32::MAX)
            ))
        );
        assert_eq!(
            sum_bound(&DataType::Int32, &DataType::Int64, 1_u64 << 32),
            Some(NumericBound::Integer(
                i128::from(i64::MIN),
                i128::from(i32::MAX) * (1_i128 << 32)
            ))
        );
        assert_eq!(
            sum_bound(&DataType::Int32, &DataType::Int64, (1_u64 << 32) + 1),
            None
        );
        assert_eq!(
            sum_bound(&DataType::Int64, &DataType::Int64, 1),
            Some(NumericBound::Integer(
                i128::from(i64::MIN),
                i128::from(i64::MAX)
            ))
        );
        assert_eq!(sum_bound(&DataType::Int64, &DataType::Int64, 2), None);
        assert_eq!(
            sum_bound(&DataType::UInt32, &DataType::UInt64, 0),
            Some(NumericBound::Integer(0, 0))
        );
        assert_eq!(
            sum_bound(&DataType::UInt32, &DataType::UInt64, 1),
            Some(NumericBound::Integer(0, i128::from(u32::MAX)))
        );
        assert_eq!(
            sum_bound(&DataType::UInt32, &DataType::UInt64, 1 + (1_u64 << 32)),
            Some(NumericBound::Integer(0, i128::from(u64::MAX)))
        );
        assert_eq!(
            sum_bound(&DataType::UInt32, &DataType::UInt64, 2 + (1_u64 << 32)),
            None
        );
        assert_eq!(
            sum_bound(&DataType::UInt64, &DataType::UInt64, 1),
            Some(NumericBound::Integer(0, i128::from(u64::MAX)))
        );
        assert_eq!(sum_bound(&DataType::UInt64, &DataType::UInt64, 2), None);
        assert_eq!(sum_bound(&DataType::Int32, &DataType::UInt64, 1), None);
        assert_eq!(sum_bound(&DataType::UInt32, &DataType::Int64, 1), None);
        assert_eq!(
            sum_bound(&DataType::Int32, &DataType::Decimal(38, 0), 1_000_000_000),
            Some(NumericBound::Decimal(2_147_483_648_000_000_000, 0))
        );
        assert_eq!(
            sum_bound(&DataType::Float64, &DataType::Decimal(38, 0), 1),
            None
        );
    }

    #[test]
    fn project_functional_deps_respect_determinism_and_substitutable_types() {
        let base_schema = Schema::new(vec![
            Field::new("x", DataType::Int64, true).with_id(next_column_id()),
            Field::new("f", DataType::Float64, true).with_id(next_column_id()),
        ]);
        let scan = LogicalPlan::TableScan(TableScanSpec::new("t", base_schema.clone()));
        let proj_schema = Schema::new(vec![
            Field::new("x", DataType::Int64, true).with_id(next_column_id()),
            Field::new("x_plus_1", DataType::Int64, true).with_id(next_column_id()),
            Field::new("x_copy", DataType::Int64, true).with_id(next_column_id()),
            Field::new("f", DataType::Float64, true).with_id(next_column_id()),
            Field::new("f_text", DataType::Utf8, true).with_id(next_column_id()),
            Field::new("sampled", DataType::Int64, true).with_id(next_column_id()),
        ]);
        let proj = LogicalPlan::Project {
            input: Box::new(scan),
            exprs: vec![
                col_ref(base_schema.field(0)),
                col_ref(base_schema.field(0)).add(lit(1i64)),
                col_ref(base_schema.field(0)),
                col_ref(base_schema.field(1)),
                cast(col_ref(base_schema.field(1)), DataType::Utf8),
                scalar_fn(
                    ScalarFunc::SamplePriority,
                    vec![col_ref(base_schema.field(0)), lit(1i64), lit(42i64)],
                ),
            ],
            schema: proj_schema,
        };
        let props = LogicalProperties::derive(&proj);
        // Deterministic integer expression and duplicate direct column copy produce FDs.
        assert!(props.functionally_determines(&[0], 1));
        assert!(props.functionally_determines(&[0], 2));
        assert!(props.functionally_determines(&[2], 1));
        // Float input (-0.0 vs +0.0) must NOT derive computed expression FD `f -> CAST(f AS
        // VARCHAR)`.
        assert!(!props.functionally_determines(&[3], 4));
        // Non-deterministic scalar function (`SamplePriority`) must NOT derive an FD.
        assert!(!props.functionally_determines(&[0], 5));
    }

    #[test]
    fn aggregate_tightens_unique_keys_via_functional_deps() {
        let base_schema = integers(&["k", "v"]);
        let scan = LogicalPlan::TableScan(TableScanSpec::new("t", base_schema.clone()));
        let proj_schema = integers(&["k", "k1", "v"]);
        let proj = LogicalPlan::Project {
            input: Box::new(scan),
            exprs: vec![
                col_ref(base_schema.field(0)),
                col_ref(base_schema.field(0)).add(lit(1i64)),
                col_ref(base_schema.field(1)),
            ],
            schema: proj_schema.clone(),
        };
        let agg_schema = integers(&["k", "k1", "cnt"]);
        let agg = LogicalPlan::Aggregate {
            input: Box::new(proj),
            group_exprs: vec![col_ref(proj_schema.field(0)), col_ref(proj_schema.field(1))],
            grouping_sets: Vec::new(),
            aggr_exprs: vec![count_star()],
            default_groups: Vec::new(),
            schema: agg_schema,
        };
        let props = LogicalProperties::derive(&agg);
        // `{k} -> {k1}` shrinks candidate key `[k, k1]` down to `[k]`.
        assert!(props.unique_on(&[0]));
        assert!(props.functionally_determines(&[0], 1));
        assert!(props.functionally_determines(&[0], 2));
    }

    #[test]
    fn outer_join_null_padded_side_functional_dep_soundness() {
        // Left table: (lk, lv)
        let left_schema = integers(&["lk", "lv"]);
        let left = LogicalPlan::TableScan(TableScanSpec::new("l", left_schema.clone()));

        // Right table: (rk, r_const, r_nn_k, r_nn_val, r_null_k, r_null_val)
        // - r_const = 42 (constant: empty determinant `{} -> r_const`)
        // - r_nn_k IS NOT NULL and `{r_nn_k} -> {r_nn_val}` (non-null determinant)
        // - r_null_k is nullable and `{r_null_k} -> {r_null_val}` (nullable determinant)
        let r_base_schema = integers(&["rk", "r_nn_k", "r_null_k"]);
        let r_scan = LogicalPlan::TableScan(TableScanSpec::new("r", r_base_schema.clone()));
        let r_filtered = LogicalPlan::Filter {
            input: Box::new(r_scan),
            predicate: is_not_null(col_ref(r_base_schema.field(1))),
        };
        let r_proj_schema = integers(&[
            "rk",
            "r_const",
            "r_nn_k",
            "r_nn_val",
            "r_null_k",
            "r_null_val",
        ]);
        let right = LogicalPlan::Project {
            input: Box::new(r_filtered),
            exprs: vec![
                col_ref(r_base_schema.field(0)),
                lit(42i64),
                col_ref(r_base_schema.field(1)),
                col_ref(r_base_schema.field(1)).add(lit(10i64)),
                col_ref(r_base_schema.field(2)),
                col_ref(r_base_schema.field(2)).add(lit(20i64)),
            ],
            schema: r_proj_schema.clone(),
        };
        // Verify all three FDs hold on `right` itself before the outer join.
        let r_props = LogicalProperties::derive(&right);
        assert!(r_props.functionally_determines(&[], 1));
        assert!(r_props.functionally_determines(&[2], 3));
        assert!(r_props.functionally_determines(&[4], 5));

        let join_schema = left_schema.merge(&r_proj_schema);
        let left_join = LogicalPlan::Join {
            left: Box::new(left.clone()),
            right: Box::new(right.clone()),
            kind: JoinKind::Regular(JoinType::Left),
            condition: Some(col_ref(left_schema.field(0)).eq(col_ref(r_proj_schema.field(0)))),
            schema: join_schema.clone(),
        };
        let props = LogicalProperties::derive(&left_join);
        // Offset of right columns is 2:
        // slot 3 = r_const, slot 4 = r_nn_k, slot 5 = r_nn_val, slot 6 = r_null_k, slot 7 =
        // r_null_val.
        // 1. Constant FD `{} -> r_const` MUST NOT survive NULL-padding (42 vs NULL).
        assert!(!props.functionally_determines(&[], 3));
        // 2. Nullable-determinant FD `{r_null_k} -> {r_null_val}` MUST NOT survive NULL-padding.
        assert!(!props.functionally_determines(&[6], 7));
        // 3. Non-null-determinant FD `{r_nn_k} -> {r_nn_val}` DOES survive NULL-padding.
        assert!(props.functionally_determines(&[4], 5));

        // Now test unique right key (`GROUP BY rk`) with and without residual predicate on LEFT
        // JOIN.
        let r_agg_schema = integers(&["rk", "cnt"]);
        let r_unique = LogicalPlan::Aggregate {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "r",
                r_base_schema.clone(),
            ))),
            group_exprs: vec![col_ref(r_base_schema.field(0))],
            grouping_sets: Vec::new(),
            aggr_exprs: vec![count_star()],
            default_groups: Vec::new(),
            schema: r_agg_schema.clone(),
        };
        let lj_schema = left_schema.merge(&r_agg_schema);
        let lj_pure = LogicalPlan::Join {
            left: Box::new(left.clone()),
            right: Box::new(r_unique.clone()),
            kind: JoinKind::Regular(JoinType::Left),
            condition: Some(col_ref(left_schema.field(0)).eq(col_ref(r_agg_schema.field(0)))),
            schema: lj_schema.clone(),
        };
        let lj_pure_props = LogicalProperties::derive(&lj_pure);
        assert!(lj_pure_props.functionally_determines(&[0], 2));
        assert!(lj_pure_props.functionally_determines(&[0], 3));

        // Adding a residual referencing `lv` breaks `lk -> r.cnt` on LEFT JOIN.
        let lj_residual = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(r_unique),
            kind: JoinKind::Regular(JoinType::Left),
            condition: Some(
                col_ref(left_schema.field(0))
                    .eq(col_ref(r_agg_schema.field(0)))
                    .and(col_ref(left_schema.field(1)).gt(col_ref(r_agg_schema.field(1)))),
            ),
            schema: lj_schema,
        };
        let lj_res_props = LogicalProperties::derive(&lj_residual);
        assert!(!lj_res_props.functionally_determines(&[0], 3));
    }

    #[test]
    fn union_functional_deps_drop_overlapping_and_preserve_disjoint_or_shared_eq() {
        let schema = integers(&["k", "v"]);

        // 1. Overlapping branches: (1, 10) UNION ALL (1, 20) MUST NOT claim `{k} -> {v}`.
        let overlap = LogicalPlan::Union {
            inputs: vec![
                LogicalPlan::Values {
                    schema: schema.clone(),
                    rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(10)]],
                },
                LogicalPlan::Values {
                    schema: schema.clone(),
                    rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(20)]],
                },
            ],
            schema: schema.clone(),
        };
        let overlap_props = LogicalProperties::derive(&overlap);
        assert!(!overlap_props.functionally_determines(&[0], 1));

        // 2. Domain-disjoint branches: (1, 10) UNION ALL (2, 20) preserves `{k} -> {v}`.
        let disjoint = LogicalPlan::Union {
            inputs: vec![
                LogicalPlan::Values {
                    schema: schema.clone(),
                    rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(10)]],
                },
                LogicalPlan::Values {
                    schema: schema.clone(),
                    rows: vec![vec![ScalarValue::Int64(2), ScalarValue::Int64(20)]],
                },
            ],
            schema: schema.clone(),
        };
        let disjoint_props = LogicalProperties::derive(&disjoint);
        assert!(disjoint_props.functionally_determines(&[0], 1));

        // 3. Common column equivalence (`k = v` in every branch) survives UNION ALL.
        let scan1 = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "t1",
                schema.clone(),
            ))),
            predicate: col_ref(schema.field(0)).eq(col_ref(schema.field(1))),
        };
        let scan2 = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "t2",
                schema.clone(),
            ))),
            predicate: col_ref(schema.field(0)).eq(col_ref(schema.field(1))),
        };
        let eq_union = LogicalPlan::Union {
            inputs: vec![scan1, scan2],
            schema: schema.clone(),
        };
        let eq_props = LogicalProperties::derive(&eq_union);
        assert!(eq_props.functionally_determines(&[0], 1));
        assert!(eq_props.functionally_determines(&[1], 0));

        // 4. Single live branch (second branch contradictory) preserves FDs verbatim.
        let k_schema = integers(&["k"]);
        let ck = c(&k_schema, "k");
        let single_live = LogicalPlan::Union {
            inputs: vec![
                LogicalPlan::Project {
                    input: Box::new(LogicalPlan::TableScan(TableScanSpec::new("t1", k_schema))),
                    exprs: vec![ck.clone(), ck.add(lit(5i64))],
                    schema: schema.clone(),
                },
                LogicalPlan::empty(schema.clone()),
            ],
            schema,
        };
        let single_props = LogicalProperties::derive(&single_live);
        assert!(single_props.functionally_determines(&[0], 1));
    }

    #[test]
    fn diamond_cte_with_ctes_scales_linearly_not_exponentially() {
        use std::collections::HashMap;

        let schema = integers(&["k", "v"]);
        let mut ctes: HashMap<u64, LogicalPlan> = HashMap::new();
        ctes.insert(
            0,
            LogicalPlan::Filter {
                input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "base",
                    schema.clone(),
                ))),
                predicate: col_ref(schema.field(0)).eq(col_ref(schema.field(1))),
            },
        );
        for level in 1..=20u64 {
            let prev = LogicalPlan::CteRef {
                id: level - 1,
                schema: schema.clone(),
            };
            ctes.insert(
                level,
                LogicalPlan::Union {
                    inputs: vec![prev.clone(), prev],
                    schema: schema.clone(),
                },
            );
        }
        let root = LogicalPlan::CteRef {
            id: 20,
            schema: schema.clone(),
        };

        TEST_DERIVE_NODES.set(0);
        let props = LogicalProperties::with_ctes(&root, &ctes);
        let visits = TEST_DERIVE_NODES.get();
        // Without caching, a 20-layer diamond visits > 2^20 (> 1,000,000) nodes.
        assert!(
            visits < 120,
            "expected O(D) derivation on 20-layer diamond CTE, got {visits} visits"
        );
        assert!(props.functionally_determines(&[0], 1));
        assert!(props.functionally_determines(&[1], 0));
    }

    fn scan(name: &str, names: &[&str]) -> LogicalPlan {
        LogicalPlan::TableScan(TableScanSpec::new(name, integers(names)))
    }

    fn filter(input: LogicalPlan, predicate: Expr) -> LogicalPlan {
        LogicalPlan::Filter {
            input: Box::new(input),
            predicate,
        }
    }

    fn implies(plan: &LogicalPlan, predicate: &Expr) -> bool {
        let schema = plan.schema_ref();
        LogicalProperties::derive(plan).implies(predicate, &SchemaSlotIndex::new(&schema))
    }

    #[test]
    fn filters_imply_weaker_domains_and_the_same_multi_column_predicates() {
        let base = scan("t", &["x", "y"]);
        let s = base.schema();
        let (cx, cy) = (c(&s, "x"), c(&s, "y"));
        let ordered = cx.clone().lt(cy.clone());
        let evens = |n: i64| Expr::InList {
            expr: Box::new(cx.clone()),
            list: (0..n).map(|v| lit(2 * v)).collect(),
            negated: false,
        };
        let plan = filter(
            base.clone(),
            ordered
                .clone()
                .and(evens(200))
                .and(cy.clone().lt(lit(9_i64))),
        );
        assert!(implies(&plan, &ordered));
        assert!(implies(&plan, &cy.clone().gt(cx.clone())));
        assert!(implies(&plan, &cy.clone().lt(lit(10_i64)).and(evens(201))));
        assert!(implies(
            &plan,
            &cx.clone().eq(lit(1_i64)).or(ordered.clone())
        ));
        // More values than `domains` keeps apart, so only the exact set can refuse this.
        assert!(!implies(&plan, &evens(199)));
        assert!(!implies(
            &plan,
            &cx.clone().lte(cy.clone()).and(cx.eq(lit(2_i64)))
        ));
        assert!(!implies(&plan, &cy.lt(lit(8_i64))));
        // A scan filter is advisory until a Filter enforces it.
        assert!(!implies(&base, &ordered));
    }

    #[test]
    fn unions_keep_only_the_predicates_of_every_live_branch() {
        let a_scan = scan("a", &["x", "y"]);
        let b_scan = scan("b", &["x", "y"]);
        let out_schema = integers(&["x", "y"]);
        let (ax, ay) = (c(&a_scan.schema(), "x"), c(&a_scan.schema(), "y"));
        let (bx, by) = (c(&b_scan.schema(), "x"), c(&b_scan.schema(), "y"));
        let (ox, oy) = (c(&out_schema, "x"), c(&out_schema, "y"));
        let ordered_a = ax.lt(ay);
        let ordered_b = bx.clone().lt(by);
        let ordered_out = ox.lt(oy);
        let union = |second: Expr| LogicalPlan::Union {
            inputs: vec![
                filter(a_scan.clone(), ordered_a.clone()),
                filter(b_scan.clone(), second),
            ],
            schema: out_schema.clone(),
        };
        assert!(implies(
            &union(ordered_b.and(bx.clone().gt(lit(3_i64)))),
            &ordered_out
        ));
        assert!(!implies(&union(bx.clone().gt(lit(3_i64))), &ordered_out));
        let empty = bx.clone().eq(lit(1_i64)).and(bx.eq(lit(2_i64)));
        assert!(implies(&union(empty), &ordered_out));
    }

    #[test]
    fn computed_flags_keep_facts_about_dropped_inputs() {
        let flag = Schema::new(vec![
            Field::new("flag", DataType::Boolean, true).with_id(next_column_id()),
        ]);
        let base = scan("t", &["x"]);
        let cx = c(&base.schema(), "x");
        let weaker = cx.clone().lt(lit(10_i64));
        let project = |input: LogicalPlan| LogicalPlan::Project {
            input: Box::new(input),
            exprs: vec![weaker.clone()],
            schema: flag.clone(),
        };
        let enforced = |plan: &LogicalPlan| {
            let p = LogicalProperties::derive(plan);
            let (e, inputs) = p
                .expand(&c(&flag, "flag"), &SchemaSlotIndex::new(&flag))
                .expect("the flag has a definition");
            p.implies_expanded(&e, &inputs)
        };
        assert!(enforced(&project(filter(
            base.clone(),
            cx.clone().lt(lit(5_i64))
        ))));
        assert!(!enforced(&project(filter(
            base.clone(),
            cx.lt(lit(50_i64))
        ))));
        assert!(!enforced(&project(base)));
    }

    #[test]
    fn unique_on_closes_over_functional_deps_and_equivalences() {
        let mut props = LogicalProperties {
            unique_keys: UniqueKeySet::one(vec![1]),
            ..Default::default()
        };
        assert!(!props.unique_on(&[0]));
        assert!(props.unique_on(&[1]));

        // FD 0 -> 1 implies [0] determines unique key [1].
        props.functional_deps.insert(vec![0], vec![1]);
        assert!(props.unique_on(&[0]));
        assert!(!props.unique_on(&[2]));

        // Equivalence 2 = 0 transitively closes [2] -> {2, 0, 1}, covering [1].
        props.equivalences.push(vec![0, 2]);
        assert!(props.unique_on(&[2]));
        assert!(!props.unique_on(&[3]));

        // Constant slot 4 + composite unique key [1, 4] is covered by [0] alone.
        props.unique_keys = UniqueKeySet::one(vec![1, 4]);
        assert!(!props.unique_on(&[0]));
        props.constants.insert(4, ScalarValue::Int64(42));
        assert!(props.unique_on(&[0]));
    }

    #[test]
    fn bounded_int_equality_certifies_bounded_offset_keys() {
        use std::collections::HashMap;

        struct BoundedStats;
        impl StatisticsProvider for BoundedStats {
            fn table_stats(&self, _table: &str) -> Option<TableStatistics> {
                None
            }

            fn integer_bounds(&self, table: &str, col: &str) -> Option<(i128, i128)> {
                match (table, col) {
                    ("l", "x") => Some((0, 1_000)),
                    _ => None,
                }
            }
        }

        let ls = integers(&["x", "u"]);
        let rs = integers(&["y"]);
        let left = LogicalPlan::TableScan(TableScanSpec::new("l", ls.clone()));
        let right = LogicalPlan::TableScan(TableScanSpec::new("r", rs.clone()));
        let ctes = HashMap::new();
        let lookup = BoundLookup::new(Some(&BoundedStats), &ctes);

        // l.x + 1 = r.y is certified because l.x is bounded in [0, 1000].
        let bounded_eq = binary(
            binary(c(&ls, "x"), BinaryOp::Add, lit(1_i64)),
            BinaryOp::Eq,
            c(&rs, "y"),
        );
        assert!(is_bounded_int_equality(
            &bounded_eq,
            &left,
            &ls,
            &right,
            &rs,
            &lookup
        ));

        // l.u + 1 = r.y is rejected because l.u has no integer bounds.
        let unbounded_eq = binary(
            binary(c(&ls, "u"), BinaryOp::Add, lit(1_i64)),
            BinaryOp::Eq,
            c(&rs, "y"),
        );
        assert!(!is_bounded_int_equality(
            &unbounded_eq,
            &left,
            &ls,
            &right,
            &rs,
            &lookup
        ));
    }
}
