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

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::execute_physical_plan;
use goose_ir::ScalarValue;

use super::*;

#[test]
fn witness_extrema_merge_across_shards_and_preserve_duplicate_candidates() {
    let required = Field::new("k", DataType::Int32, false);
    for nullable in [true, false] {
        let schema = Schema::new(vec![
            required.clone(),
            Field::new("v", DataType::Int32, nullable),
        ]);
        let null = ScalarValue::Null(DataType::Int32);
        let row = |k, v: Option<i32>| {
            vec![
                ScalarValue::Int32(k),
                v.map_or_else(|| null.clone(), ScalarValue::Int32),
            ]
        };
        let mut shards = [
            vec![row(1, Some(7)), row(2, Some(5)), row(4, Some(6))],
            vec![row(1, Some(9)), row(2, Some(5)), row(4, Some(2))],
        ];
        if nullable {
            shards[0].extend([row(3, None), row(1, None)]);
        }
        for op in [
            BinaryOp::NotEq,
            BinaryOp::Lt,
            BinaryOp::LtEq,
            BinaryOp::Gt,
            BinaryOp::GtEq,
        ] {
            let spec = goose_exec::test_utils::planner::WitnessFixture {
                left_key: 0,
                right_key: 0,
                left_value: 1,
                right_value: 1,
                comparison: op,
                witness_rows: 0,
                candidate_rows: None,
                candidate_width: 0,
                can_filter_scan: true,
            }
            .build();
            let left = Schema::new(vec![
                Field::new("p", DataType::Int32, true),
                Field::new("x", DataType::Int32, true),
            ]);
            let candidates = PhysicalPlan::Values {
                schema: left.clone(),
                rows: vec![
                    row(1, Some(7)),
                    row(1, Some(7)),
                    row(2, Some(5)),
                    row(3, Some(1)),
                    row(4, None),
                    row(5, Some(3)),
                    vec![null.clone(), ScalarValue::Int32(7)],
                ],
            };
            let plan = |summarize, join_type| PhysicalPlan::HashJoin {
                left: Box::new(candidates.clone()),
                right: Box::new(PhysicalPlan::Union {
                    schema: schema.clone(),
                    inputs: shards
                        .iter()
                        .map(|rows| {
                            let input = PhysicalPlan::Values {
                                schema: schema.clone(),
                                rows: rows.clone(),
                            };
                            if summarize {
                                spec.summarize(input).unwrap()
                            } else {
                                input
                            }
                        })
                        .collect(),
                }),
                join_type,
                build_side: BuildSide::Right,
                on: vec![(col("p"), col("k"))],
                null_equals_null: vec![],
                filter: Some(goose_ir::binary(col("x"), op, col("v"))),
                schema: left.clone(),
                output_projection: None,
            };
            let execute = |plan: PhysicalPlan| {
                let wire = goose_exec::wire_buf::encode_rkyv_bytes(&plan);
                let mut decoded: PhysicalPlan =
                    goose_exec::wire_buf::decode_rkyv_bytes(&wire).unwrap();
                let empty_cat = HashMap::new();
                let cfg = ExecutionConfig::default();
                goose_exec::planner::build_side::prepare(&mut decoded, &empty_cat);
                let (batches, _) =
                    execute_physical_plan(&decoded, &ExecutionContext::local(&cfg, &empty_cat))
                        .unwrap();
                let mut rows: Vec<_> = batches
                    .iter()
                    .flat_map(|batch| (0..batch.num_rows).map(|i| batch.get_row(i)))
                    .collect();
                rows.sort_by_key(|row| format!("{row:?}"));
                rows
            };
            for kind in [JoinType::LeftSemi, JoinType::LeftAnti] {
                let expected = execute(plan(false, kind));
                assert_eq!(execute(plan(true, kind)), expected);
                if kind == JoinType::LeftSemi && op == BinaryOp::NotEq {
                    assert_eq!(expected, [row(1, Some(7)), row(1, Some(7))]);
                }
            }
        }
    }
}
