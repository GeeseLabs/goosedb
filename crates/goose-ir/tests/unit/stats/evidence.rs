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

mod tests {
    use goose_ir::stats::*;

    #[test]
    fn costing_preserves_certificates_beyond_the_exact_float_range() {
        let n = (1_u64 << 53) + 1;
        let estimate = Estimate::Upper {
            limit: n,
            source: Provenance::IcebergSummary,
        }
        .as_rows();
        assert!(matches!(estimate, Estimate::Upper { .. }));
        assert_eq!(estimate.upper_bound().unwrap() as u64, n + 1);
        let estimate = Estimate::Exact {
            value: n,
            source: Provenance::Catalog,
        }
        .as_rows();
        assert_eq!(estimate.costing_value() as u64, n - 1);
        assert_eq!(estimate.upper_bound().unwrap() as u64, n + 1);
        let lo = (1_u64 << 53) + 3;
        let sketch = Estimate::Sketch {
            point: lo,
            interval: Some((lo, lo + 2)),
            source: Provenance::Catalog,
        }
        .as_rows();
        assert!(
            matches!(sketch, Estimate::Sketch { interval: Some((lower, upper)), .. }
            if lower as u64 == lo - 1 && upper as u64 == lo + 3)
        );
    }
    #[test]
    fn confidence_intervals_do_not_prove_cardinality_bounds() {
        let sketch = Estimate::Sketch {
            point: 8,
            interval: Some((6, 10)),
            source: Provenance::IcebergTheta { snapshot: 17 },
        };
        assert_eq!(sketch.upper_bound(), None);
        let filtered = sketch.restricted_to(20, Provenance::LiteralDomain);
        assert_eq!(filtered.costing_value(), 8);
        assert_eq!(filtered.upper_bound(), Some(20));
        assert_eq!(
            filtered.to_string(),
            "derived:point=8(iceberg-theta,snapshot=17):hi=20(literal-domain)"
        );
        assert_eq!(filtered.restricted_to(100, Provenance::Catalog), filtered);
        let smaller = filtered.restricted_to(3, Provenance::LiteralDomain);
        assert_eq!(smaller.costing_value(), 3);
        assert_eq!(smaller.upper_bound(), Some(3));
    }

    #[test]
    fn case_expr_ndv_upper_bound_dedups_branches_and_traces_projections() {
        use std::collections::HashMap;

        use goose_ir::ColumnStatistics;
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
        use goose_ir::col_ref;
        use goose_ir::lit;
        use goose_ir::next_column_id;
        use goose_ir::stats::cardinality::key_ndv_expr_with_ctes;

        struct StubStats;
        impl StatisticsProvider for StubStats {
            fn table_stats(&self, table: &str) -> Option<TableStatistics> {
                (table == "sales").then_some(TableStatistics {
                    num_rows: Some(Estimate::Exact {
                        value: 1_000_000,
                        source: Provenance::Catalog,
                    }),
                    total_byte_size: Some(64_000_000),
                })
            }

            fn column_stats(&self, table: &str, col: &str) -> Option<ColumnStatistics> {
                if table != "sales" {
                    return None;
                }
                let ndv = match col {
                    "price" => Some(Estimate::Upper {
                        limit: 20_000,
                        source: Provenance::Catalog,
                    }),
                    "cat" => Some(Estimate::Exact {
                        value: 50,
                        source: Provenance::Catalog,
                    }),
                    _ => None,
                };
                ndv.map(|d| ColumnStatistics {
                    distinct_count: Some(d),
                    ..Default::default()
                })
            }
        }

        let qty = Field::new("qty", DataType::Int32, true).with_id(next_column_id());
        let cost = Field::new("cost", DataType::Int32, true).with_id(next_column_id());
        let price = Field::new("price", DataType::Decimal(7, 2), true).with_id(next_column_id());
        let cat = Field::new("cat", DataType::Int32, true).with_id(next_column_id());
        let unknown = Field::new("unknown_col", DataType::Utf8, true).with_id(next_column_id());
        let scan_schema = Schema::new(vec![
            qty.clone(),
            cost.clone(),
            price.clone(),
            cat.clone(),
            unknown.clone(),
        ]);
        let scan = LogicalPlan::TableScan(TableScanSpec::new("sales", scan_schema));
        let multi_col_pred = col_ref(&qty)
            .gt(lit(0i32))
            .and(col_ref(&cost).lt(lit(100i32)));

        // 1. Multi-column WHEN predicate with single branch + implicit ELSE NULL (`DS28` shape).
        let fused_case = Expr::Case {
            operand: None,
            when_then: vec![(multi_col_pred.clone(), col_ref(&price))],
            else_expr: None,
            data_type: DataType::Decimal(7, 2),
        };
        let fused_field =
            Field::new("__fused_arg_0", DataType::Decimal(7, 2), true).with_id(next_column_id());
        let proj = LogicalPlan::Project {
            input: Box::new(scan.clone()),
            exprs: vec![fused_case.clone()],
            schema: Schema::new(vec![fused_field.clone()]),
        };
        let cte_id = 42;
        let with_cte = LogicalPlan::WithCtes {
            ctes: vec![CteDef {
                id: cte_id,
                plan: proj.clone(),
                materialized: false,
            }],
            body: Box::new(LogicalPlan::CteRef {
                id: cte_id,
                schema: Schema::new(vec![fused_field.clone()]),
            }),
        };
        let empty = HashMap::new();
        assert_eq!(
            key_ndv_expr_with_ctes(&scan, &fused_case, &StubStats, &empty),
            Some(20_001)
        );
        assert_eq!(
            key_ndv_expr_with_ctes(&proj, &col_ref(&fused_field), &StubStats, &empty),
            Some(20_001)
        );
        assert_eq!(
            key_ndv_expr_with_ctes(&with_cte, &col_ref(&fused_field), &StubStats, &empty),
            Some(20_001)
        );

        // 2. Repeated constants + NULL branch deduplicate cleanly (+1 for NULL group soundness).
        let const_case = Expr::Case {
            operand: None,
            when_then: vec![
                (col_ref(&qty).eq(lit(1i32)), lit("a")),
                (col_ref(&cost).eq(lit(2i32)), lit("b")),
                (col_ref(&qty).eq(lit(3i32)), lit("a")),
            ],
            else_expr: Some(Box::new(Expr::Literal(ScalarValue::Null(DataType::Utf8)))),
            data_type: DataType::Utf8,
        };
        assert_eq!(
            key_ndv_expr_with_ctes(&scan, &const_case, &StubStats, &empty),
            Some(3)
        );

        // 3. Repeated same column across multiple WHEN/ELSE branches counts its domain once.
        let dedup_col_case = Expr::Case {
            operand: None,
            when_then: vec![
                (col_ref(&qty).eq(lit(1i32)), col_ref(&cat)),
                (col_ref(&cost).eq(lit(2i32)), col_ref(&cat)),
            ],
            else_expr: Some(Box::new(col_ref(&cat))),
            data_type: DataType::Int32,
        };
        assert_eq!(
            key_ndv_expr_with_ctes(&scan, &dedup_col_case, &StubStats, &empty),
            Some(50)
        );

        // 4. Multiple distinct bounded columns sum cleanly.
        let sum_cols_case = Expr::Case {
            operand: None,
            when_then: vec![(multi_col_pred, col_ref(&price))],
            else_expr: Some(Box::new(col_ref(&cat))),
            data_type: DataType::Decimal(7, 2),
        };
        assert_eq!(
            key_ndv_expr_with_ctes(&scan, &sum_cols_case, &StubStats, &empty),
            Some(20_050)
        );

        // 5. Any unbounded non-null branch fails closed to None.
        let unbounded_case = Expr::Case {
            operand: None,
            when_then: vec![(col_ref(&qty).eq(lit(1i32)), col_ref(&unknown))],
            else_expr: Some(Box::new(lit("fallback"))),
            data_type: DataType::Utf8,
        };
        assert_eq!(
            key_ndv_expr_with_ctes(&scan, &unbounded_case, &StubStats, &empty),
            None
        );

        // 6. Self-join with differently filtered occurrences of the same base column sums branch
        //    domains and caps at the unfiltered base-column domain (never drops the wider branch or
        //    underestimates disjoint literal domains).
        let t1_price = Field::new("price", DataType::Decimal(7, 2), true)
            .with_qualifier("t1")
            .with_id(next_column_id());
        let t1_cat = Field::new("cat", DataType::Int32, true)
            .with_qualifier("t1")
            .with_id(next_column_id());
        let t2_price = Field::new("price", DataType::Decimal(7, 2), true)
            .with_qualifier("t2")
            .with_id(next_column_id());
        let t2_cat = Field::new("cat", DataType::Int32, true)
            .with_qualifier("t2")
            .with_id(next_column_id());
        let t1_scan = LogicalPlan::TableScan(TableScanSpec::new(
            "sales",
            Schema::new(vec![t1_price.clone(), t1_cat.clone()]),
        ));
        let t2_scan = LogicalPlan::TableScan(TableScanSpec::new(
            "sales",
            Schema::new(vec![t2_price.clone(), t2_cat.clone()]),
        ));
        let t1_filtered = LogicalPlan::Filter {
            input: Box::new(t1_scan),
            predicate: col_ref(&t1_price)
                .eq(Expr::Literal(ScalarValue::Decimal128(1000, 7, 2)))
                .and(Expr::InList {
                    expr: Box::new(col_ref(&t1_cat)),
                    list: vec![lit(1i32), lit(2i32)],
                    negated: false,
                }),
        };
        let t2_filtered = LogicalPlan::Filter {
            input: Box::new(t2_scan),
            predicate: Expr::InList {
                expr: Box::new(col_ref(&t2_cat)),
                list: vec![lit(3i32), lit(4i32)],
                negated: false,
            },
        };
        let self_join = LogicalPlan::Join {
            left: Box::new(t1_filtered),
            right: Box::new(t2_filtered),
            kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
            condition: None,
            schema: Schema::new(vec![
                t1_price.clone(),
                t1_cat.clone(),
                t2_price.clone(),
                t2_cat.clone(),
            ]),
        };
        let price_self_case = Expr::Case {
            operand: None,
            when_then: vec![(col_ref(&t1_cat).eq(lit(1i32)), col_ref(&t1_price))],
            else_expr: Some(Box::new(col_ref(&t2_price))),
            data_type: DataType::Decimal(7, 2),
        };
        assert_eq!(
            key_ndv_expr_with_ctes(&self_join, &price_self_case, &StubStats, &empty),
            Some(20_000)
        );
        let disjoint_cat_case = Expr::Case {
            operand: None,
            when_then: vec![(col_ref(&t1_cat).eq(lit(1i32)), col_ref(&t1_cat))],
            else_expr: Some(Box::new(col_ref(&t2_cat))),
            data_type: DataType::Int32,
        };
        assert_eq!(
            key_ndv_expr_with_ctes(&self_join, &disjoint_cat_case, &StubStats, &empty),
            Some(4)
        );
    }
}
