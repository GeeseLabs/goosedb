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

use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::col;
use goose_ir::count;
use goose_ir::is_not_null;
use proptest::prelude::*;

use super::P;
use super::Row;
use crate::layout_gen;
use crate::layout_gen::Case;
use crate::layout_gen::Operator;
use crate::layout_gen::columns;
use crate::operators::hash_agg::HashAggMode;

#[derive(Debug)]
pub(super) struct Table {
    pub(super) schema: Schema,
    pub(super) rows: Vec<Row>,
}

fn scalar(field: &Field, code: i8) -> ScalarValue {
    if field.nullable && code == 0 {
        return ScalarValue::Null(field.data_type.clone());
    }
    match field.data_type {
        DataType::Int32 => ScalarValue::Int32(i32::from(code)),
        DataType::Int64 => ScalarValue::Int64(i64::from(code)),
        DataType::Date32 => ScalarValue::Date32(i32::from(code)),
        DataType::Decimal(p, s) => {
            ScalarValue::Decimal128(i128::from(code) * 10i128.pow(s as u32), p, s)
        }
        DataType::Utf8 => ScalarValue::Utf8(code.to_string()),
        _ => unreachable!("unexpected generator type"),
    }
}

pub(super) fn arb_tables(case: Case) -> impl Strategy<Value = (Case, Vec<Table>)> {
    let width = case.schema.len();
    let row = prop::collection::vec(-2i8..=2, width);
    let input = prop::collection::vec(row, 0..=64);
    prop::collection::vec(input, case.inputs.len()).prop_map(move |inputs| {
        let tables = inputs
            .into_iter()
            .enumerate()
            .map(|(i, codes)| {
                let join = matches!(case.op, Operator::Join(_) | Operator::Asof);
                let mut schema = if join && i == 1 {
                    layout_gen::compatible_schema(&case.schema)
                } else {
                    case.schema.clone()
                };
                if join && i == 1 {
                    for f in &mut schema.fields {
                        f.name = format!("r_{}", f.name);
                    }
                }
                let mut rows: Vec<Row> = codes
                    .into_iter()
                    .map(|row| {
                        schema
                            .fields
                            .iter()
                            .zip(row)
                            .map(|(f, v)| scalar(f, v))
                            .collect()
                    })
                    .collect();
                if matches!(case.op, Operator::Asof) {
                    // A unique build time makes the winning row independent of arrival order.
                    schema
                        .fields
                        .push(Field::new(format!("time{i}"), DataType::Int64, false));
                    for (index, row) in rows.iter_mut().enumerate() {
                        row.push(ScalarValue::Int64(index as i64));
                    }
                }
                Table { schema, rows }
            })
            .collect();
        (case.clone(), tables)
    })
}

fn ordered(input: P) -> P {
    let exprs = input
        .schema_ref()
        .fields
        .iter()
        .map(|f| SortExpr::new(col(&f.name), true, true))
        .collect();
    P::Sort {
        input: Box::new(input),
        exprs,
    }
}

pub(super) fn operation(case: &Case, inputs: Vec<P>, distributed: bool) -> P {
    let mut it = inputs.into_iter();
    let first = it.next().unwrap();
    let schema = first.schema();
    let keys = columns(&schema, &case.keys);
    match &case.op {
        Operator::Filter => P::Filter {
            input: Box::new(first),
            predicate: is_not_null(keys[0].clone()),
        },
        Operator::Project => {
            let fields = case
                .keys
                .iter()
                .enumerate()
                .map(|(j, &i)| {
                    Field::new(
                        format!("a{j}"),
                        schema.field(i).data_type.clone(),
                        schema.field(i).nullable,
                    )
                })
                .collect();
            P::Project {
                input: Box::new(first),
                exprs: keys,
                schema: Schema::new(fields),
            }
        }
        Operator::Distinct => P::Distinct {
            input: Box::new(first),
            partial: false,
        },
        Operator::Sort | Operator::Limit => {
            let input = if distributed {
                P::Exchange {
                    partitioning: Partitioning::Single,
                    input: Box::new(first),
                }
            } else {
                first
            };
            let sorted = ordered(input);
            if matches!(case.op, Operator::Limit) {
                P::Limit {
                    input: Box::new(sorted),
                    skip: 1,
                    fetch: Some(9),
                }
            } else {
                sorted
            }
        }
        Operator::Window => {
            let order_by = schema
                .fields
                .iter()
                .map(|f| SortExpr::new(col(&f.name), true, true))
                .collect();
            let rank = WindowExpr {
                func: WindowFunc::Rank,
                args: vec![],
                partition_by: keys,
                order_by,
                frame: None,
                filter: None,
                data_type: DataType::Int64,
                ignore_nulls: false,
            };
            P::Window {
                input: Box::new(first),
                window_exprs: vec![rank],
                partition_limit: None,
                partial: false,
                schema: schema.merge(&Schema::new(vec![Field::new(
                    "rank",
                    DataType::Int64,
                    false,
                )])),
            }
        }
        Operator::Final => {
            let groups = schema.project(&case.keys).unwrap();
            let out = groups.merge(&Schema::new(vec![Field::new("n", DataType::Int64, false)]));
            let expr = count(col(&schema.field(0).name));
            let agg = |input: P, mode, expr: Expr| P::HashAgg {
                input: Box::new(input),
                group_exprs: keys.clone(),
                aggr_exprs: vec![expr],
                mode,
                default_groups: vec![],
                default_key_positions: vec![],
                schema: out.clone(),
            };
            if distributed {
                agg(
                    agg(first, HashAggMode::Partial, expr),
                    HashAggMode::Final,
                    count(col("n")),
                )
            } else {
                agg(first, HashAggMode::Single, expr)
            }
        }
        Operator::Join(_) | Operator::Asof => {
            let right = it.next().unwrap();
            let rs = right.schema();
            let on = keys.into_iter().zip(columns(&rs, &case.keys)).collect();
            match case.op {
                Operator::Join(join_type) => {
                    let out = Schema::new(join_type.output_columns(
                        schema.fields.clone(),
                        rs.fields.clone(),
                        |field| field.nullable = true,
                    ));
                    P::HashJoin {
                        left: Box::new(first),
                        right: Box::new(right),
                        join_type,
                        on: if join_type == JoinType::Cross {
                            vec![]
                        } else {
                            on
                        },
                        filter: None,
                        null_equals_null: vec![],
                        output_projection: None,
                        build_side: Default::default(),
                        schema: out,
                    }
                }
                _ => P::AsofJoin {
                    left: Box::new(first),
                    right: Box::new(right),
                    on,
                    left_time: col("time0"),
                    right_time: col("time1"),
                    match_op: AsofMatchOp::GtEq,
                    join_type: AsofJoinType::Left,
                    schema: Schema::new(JoinType::Left.output_columns(
                        schema.fields,
                        rs.fields,
                        |field| field.nullable = true,
                    )),
                    output_projection: None,
                },
            }
        }
        Operator::Union | Operator::Set(..) => {
            let inputs = std::iter::once(first).chain(it).collect();
            if let Operator::Set(op, all) = case.op {
                P::SetOperation {
                    inputs,
                    op,
                    all,
                    schema,
                }
            } else {
                P::Union { inputs, schema }
            }
        }
    }
}
