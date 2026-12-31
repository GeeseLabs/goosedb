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
    use std::collections::BTreeSet;

    use goose_ir::domain::ProvenDomain;
    use goose_ir::properties::LogicalProperties as Facts;
    use goose_ir::*;

    fn values(name: &str, keys: &[Option<i64>], distinct: bool) -> LogicalPlan {
        let input = LogicalPlan::Values {
            schema: Schema::new(vec![
                Field::new(name, DataType::Int64, true).with_id(next_column_id()),
            ]),
            rows: keys
                .iter()
                .map(|key| vec![key.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)])
                .collect(),
        };
        if distinct {
            LogicalPlan::distinct(input)
        } else {
            input
        }
    }

    #[test]
    fn join_domains_follow_matching_and_null_extension() {
        use JoinType::*;
        let left = values("l", &[Some(1), Some(2)], false);
        let join = |join_type, keys: &[Option<i64>], on: bool| {
            let right = values("r", keys, false);
            let ls = left.schema();
            let rs = right.schema();
            let schema = match join_type {
                LeftSemi | LeftAnti => ls.clone(),
                RightSemi => rs.clone(),
                _ => ls.merge(&rs),
            };
            Facts::derive(&LogicalPlan::Join {
                left: Box::new(left.clone()),
                right: Box::new(right),
                kind: join_type.into(),
                schema,
                condition: on.then(|| col_ref(ls.field(0)).eq(col_ref(rs.field(0)))),
            })
        };
        let keys = &[Some(2), Some(3)];
        let inner = join(Inner, keys, true);
        assert_eq!(inner.equivalences, vec![vec![0, 1]]);
        for i in 0..2 {
            assert!(inner.is_non_null(i));
            assert_eq!(inner.constants[&i], ScalarValue::Int64(2));
        }
        assert!(join(Inner, &[Some(3)], true).is_contradictory());
        for kind in [Left, Right, Full] {
            let p = join(kind, keys, true);
            for (i, preserved) in [kind == Left, kind == Right].into_iter().enumerate() {
                assert_eq!(p.is_non_null(i), preserved);
                assert_eq!(p.domain(i).unwrap().may_be_null(), !preserved);
            }
            assert!(p.equivalences.is_empty());
        }
        for kind in [LeftSemi, RightSemi] {
            assert_eq!(join(kind, keys, true).constants[&0], ScalarValue::Int64(2));
        }
        assert_eq!(
            join(LeftAnti, keys, true).domains,
            Facts::derive(&left).domains
        );
        assert!(join(Single, &[Some(1)], false).is_non_null(1));
        assert!(!join(Single, &[Some(1)], true).is_non_null(1));
        assert_eq!(
            join(Single, &[], false).domain(1),
            Some(&ProvenDomain::null_only(DataType::Int64))
        );
    }

    #[test]
    fn set_domains_ignore_dead_union_inputs_and_match_nulls() {
        let a = values("x", &[Some(1), Some(2)], true);
        let b = values("x", &[Some(2), Some(4), None], false);
        let schema = a.schema();
        let dead = LogicalPlan::Limit {
            input: Box::new(b.clone()),
            skip: 0,
            fetch: Some(0),
        };
        let union = |inputs| {
            Facts::derive(&LogicalPlan::Union {
                inputs,
                schema: schema.clone(),
            })
        };
        let p = union(vec![a.clone(), dead.clone()]);
        assert!(p.is_non_null(0));
        assert_eq!(p.domains, Facts::derive(&a).domains);
        assert!(union(vec![dead]).domain(0).unwrap().is_empty());
        let p = union(vec![a.clone(), b.clone()]);
        assert!(!p.is_non_null(0));
        assert_eq!(p.domain(0).unwrap().ranges().len(), 2);
        let null_safe_join = |join_type: JoinType, left: LogicalPlan, right: LogicalPlan| {
            let ls = left.schema();
            let rs = right.schema();
            Facts::derive(&LogicalPlan::Join {
                left: Box::new(left),
                right: Box::new(right),
                kind: join_type.into(),
                condition: Some(goose_ir::binary(
                    goose_ir::col_ref(ls.field(0)),
                    BinaryOp::IsNotDistinctFrom,
                    goose_ir::col_ref(rs.field(0)),
                )),
                schema: ls,
            })
        };
        let p = null_safe_join(JoinType::LeftSemi, a.clone(), b.clone());
        assert_eq!(p.constants[&0], ScalarValue::Int64(2));
        assert_eq!(
            null_safe_join(JoinType::LeftAnti, a.clone(), b.clone()).domains,
            Facts::derive(&a).domains
        );
        let p = null_safe_join(JoinType::LeftSemi, b, values("x", &[None], false));
        assert!(!p.is_non_null(0) && !p.is_contradictory());
    }

    #[test]
    fn join_bounds_and_uniqueness_hold_on_null_and_duplicate_bags() {
        let bags: &[&[Option<i64>]] = &[
            &[],
            &[None],
            &[Some(1)],
            &[Some(0), Some(0)],
            &[None, None, Some(0), Some(1)],
        ];
        for (unique_left, unique_right) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            for &a in bags {
                for &b in bags {
                    let left = values("l", a, unique_left);
                    let right = values("r", b, unique_right);
                    let schema = left.schema().merge(&right.schema());
                    let effective = |list: &[Option<i64>], distinct| {
                        let mut keys = list.to_vec();
                        if distinct {
                            keys.sort();
                            keys.dedup();
                        }
                        keys
                    };
                    let a = effective(a, unique_left);
                    let b = effective(b, unique_right);
                    for kind in [
                        JoinType::Inner,
                        JoinType::Left,
                        JoinType::Right,
                        JoinType::Full,
                    ] {
                        let plan = LogicalPlan::Join {
                            left: Box::new(left.clone()),
                            right: Box::new(right.clone()),
                            kind: kind.into(),
                            condition: Some(
                                col_ref(left.schema().field(0))
                                    .eq(col_ref(right.schema().field(0))),
                            ),
                            schema: schema.clone(),
                        };
                        let mut rows = vec![];
                        for &x in &a {
                            let mut matched = false;
                            for &y in &b {
                                if x.is_some() && x == y {
                                    matched = true;
                                    rows.push([x, y]);
                                }
                            }
                            if !matched && matches!(kind, JoinType::Left | JoinType::Full) {
                                rows.push([x, None]);
                            }
                        }
                        if matches!(kind, JoinType::Right | JoinType::Full) {
                            for &y in &b {
                                if y.is_none() || !a.contains(&y) {
                                    rows.push([None, y]);
                                }
                            }
                        }
                        let p = Facts::derive(&plan);
                        assert!(
                            p.min_rows <= rows.len() && p.max_rows.is_none_or(|n| rows.len() <= n)
                        );
                        for key in p.candidate_keys() {
                            let projected: BTreeSet<_> = rows
                                .iter()
                                .map(|r| key.iter().map(|&i| r[i]).collect::<Vec<_>>())
                                .collect();
                            assert_eq!(projected.len(), rows.len());
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn set_multiplicity_and_materialization_across_scoped_ctes() {
        let v = values("v", &[Some(1), Some(1), Some(1)], false);
        let u = values("v", &[Some(2)], false);
        let schema = v.schema();
        let plans = vec![v.clone(), u.clone()];
        let union_all = LogicalPlan::Union {
            inputs: plans.clone(),
            schema: schema.clone(),
        };
        let p_all = Facts::derive(&union_all);
        assert_eq!(
            (p_all.min_rows, p_all.max_rows, p_all.unique_on(&[0])),
            (4, Some(4), false)
        );
        let p_distinct = Facts::derive(&LogicalPlan::distinct(union_all));
        assert_eq!(
            (
                p_distinct.min_rows,
                p_distinct.max_rows,
                p_distinct.unique_on(&[0])
            ),
            (1, Some(4), true)
        );
        let v_col = col_ref(v.schema().field(0));
        let u_col = col_ref(u.schema().field(0));
        let null_safe_semi = LogicalPlan::Join {
            left: Box::new(v.clone()),
            right: Box::new(u.clone()),
            kind: JoinType::LeftSemi.into(),
            condition: Some(goose_ir::binary(
                v_col.clone(),
                BinaryOp::IsNotDistinctFrom,
                u_col.clone(),
            )),
            schema: schema.clone(),
        };
        let p_semi = Facts::derive(&null_safe_semi);
        assert_eq!(
            (p_semi.min_rows, p_semi.max_rows, p_semi.unique_on(&[0])),
            (0, Some(0), true)
        );
        let p_anti_distinct = Facts::derive(&LogicalPlan::distinct(LogicalPlan::Join {
            left: Box::new(v.clone()),
            right: Box::new(u),
            kind: JoinType::LeftAnti.into(),
            condition: Some(goose_ir::binary(v_col, BinaryOp::IsNotDistinctFrom, u_col)),
            schema: schema.clone(),
        }));
        assert_eq!(
            (
                p_anti_distinct.min_rows,
                p_anti_distinct.max_rows,
                p_anti_distinct.unique_on(&[0])
            ),
            (0, Some(3), true)
        );
        let reference = |id| LogicalPlan::CteRef {
            id,
            schema: schema.clone(),
        };
        let sort = LogicalPlan::Sort {
            input: Box::new(v),
            exprs: vec![SortExpr::new(col("v"), true, false)],
        };
        let plan = LogicalPlan::WithCtes {
            ctes: vec![
                CteDef {
                    materialized: false,
                    id: 1,
                    plan: sort,
                },
                CteDef {
                    materialized: false,
                    id: 2,
                    plan: reference(1),
                },
            ],
            body: Box::new(reference(2)),
        };
        let p = Facts::derive(&plan);
        assert_eq!((p.min_rows, p.max_rows), (3, Some(3)));
        assert!(p.ordering.is_empty());
        assert!(p.is_non_null(0));
        assert_eq!(
            p.domain(0).unwrap().singleton_literal(),
            Some(ScalarValue::Int64(1))
        );
        assert!(p.infallible);
        let cyclic = std::collections::HashMap::from([(1, reference(2)), (2, reference(1))]);
        assert!(!goose_ir::properties::evaluation_is_infallible(
            &reference(1),
            &cyclic
        ));
        assert_eq!(Facts::with_ctes(&reference(1), &cyclic).max_rows, None);
    }
}
