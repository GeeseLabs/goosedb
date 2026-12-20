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

//! Resolve all branch types before constructing the binary set operations.

use std::collections::HashSet;

use goose_function::common_type::TypeInput;
use goose_function::common_type::common_type;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::next_column_id;

use super::OutputSite;
use super::OutputSites;
use super::SqlBinder;
use crate::error::SqlError;
use crate::syntax::ast::QueryModifiers;
use crate::syntax::ast::SetExpr;
use crate::syntax::ast::SetOperator;
use crate::syntax::ast::SetQuantifier;

enum Step<'a> {
    Input(&'a SetExpr),
    Combine(SetOperator, bool),
}

#[stacksafe::stacksafe]
fn steps<'a>(tree: &'a SetExpr, out: &mut Vec<Step<'a>>) -> exn::Result<(), SqlError> {
    match tree {
        SetExpr::SetOperation {
            left,
            right,
            op,
            set_quantifier,
        } => {
            let all = match set_quantifier {
                SetQuantifier::All => true,
                SetQuantifier::Distinct | SetQuantifier::None => false,
                _ => exn::bail!(SqlError::invalid_sql(format!(
                    "Unsupported UNION quantifier: {set_quantifier:?}"
                ))),
            };
            steps(left, out)?;
            steps(right, out)?;
            out.push(Step::Combine(*op, all));
        }
        SetExpr::Query(q) if q.with.is_none() && q.modifiers == QueryModifiers::default() => {
            steps(&q.body, out)?
        }
        _ => out.push(Step::Input(tree)),
    }
    Ok(())
}

impl SqlBinder<'_> {
    pub(super) fn bind_set_operation(
        &mut self,
        tree: &SetExpr,
        output_sites: OutputSites<'_>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let mut order = Vec::new();
        steps(tree, &mut order)?;
        let mut leaves = Vec::new();
        for step in &order {
            if let Step::Input(branch) = step {
                let mut sites = Vec::new();
                let plan = self.bind_set_expr(branch, Some(&mut sites))?;
                let schema = plan.schema();
                leaves.push((plan, schema, sites));
            }
        }
        let count = leaves[0].1.len();
        for (_, schema, _) in &leaves {
            if schema.len() != count {
                exn::bail!(SqlError::invalid_sql(format!(
                    "UNION column count mismatch: {count} vs {}",
                    schema.len()
                )));
            }
        }
        if let Some(sites) = output_sites {
            sites.extend(leaves[0].2.iter().map(|s| OutputSite {
                span: s.span,
                literal: None,
            }));
        }
        let types = (0..count)
            .map(|i| {
                let inputs = leaves
                    .iter()
                    .map(|(_, schema, sites)| {
                        let site = &sites[i];
                        match &site.literal {
                            Some(value) => TypeInput::literal(value, site.span),
                            None => TypeInput::typed(schema.fields[i].data_type.clone(), site.span),
                        }
                    })
                    .collect::<Vec<_>>();
                common_type(&inputs, "set operation").map_err(SqlError::from_function)
            })
            .collect::<Result<Vec<_>, _>>()?;

        let mut leaves = leaves.into_iter();
        let mut stack = Vec::new();
        for step in order {
            match step {
                Step::Input(_) => {
                    let (plan, schema, sites) = leaves.next().expect("one plan per set input");
                    stack.push(align(plan, schema, &types, &sites));
                }
                Step::Combine(op, all) => {
                    let right = stack.pop().expect("right set input");
                    let left = stack.pop().expect("left set input");
                    stack.push(combine_set_operation(left, right, op, all));
                }
            }
        }
        Ok(stack.pop().expect("nonempty set expression"))
    }
}

fn align(
    plan: LogicalPlan,
    schema: Schema,
    types: &[DataType],
    sites: &[OutputSite],
) -> LogicalPlan {
    if schema
        .fields
        .iter()
        .zip(types)
        .all(|(field, ty)| field.data_type == *ty)
    {
        return plan;
    }
    let exprs = schema
        .fields
        .iter()
        .zip(types)
        .enumerate()
        .map(|(i, (field, ty))| {
            if field.data_type == *ty {
                col_ref(field)
            } else if let Some(value) = sites[i]
                .literal
                .as_ref()
                .and_then(|v| goose_function::common_type::coerce_literal(v, ty))
            {
                Expr::Literal(value)
            } else {
                goose_function::coerce_to(col_ref(field), ty)
            }
        })
        .collect();
    let fields = schema
        .fields
        .into_iter()
        .zip(types)
        .map(|(field, ty)| {
            Field::new(field.name, ty.clone(), field.nullable).with_id(next_column_id())
        })
        .collect();
    LogicalPlan::Project {
        input: Box::new(plan),
        exprs,
        schema: Schema::new(fields),
    }
}

fn combine_set_operation(
    left: LogicalPlan,
    right: LogicalPlan,
    op: SetOperator,
    all: bool,
) -> LogicalPlan {
    let l_schema = left.schema();
    if op == SetOperator::Union {
        let r_schema = right.schema();
        let schema = Schema::new(
            l_schema
                .fields
                .into_iter()
                .zip(r_schema.fields)
                .map(|(l, r)| {
                    Field::new(l.name, l.data_type, l.nullable || r.nullable)
                        .with_id(next_column_id())
                })
                .collect(),
        );
        let mut inputs = Vec::new();
        let mut push_union_branch = |mut branch: LogicalPlan| {
            if !all
                && branch.is_distinct_aggregate()
                && let LogicalPlan::Aggregate { input, .. } = &mut branch
            {
                branch = input.take();
            }
            match &mut branch {
                LogicalPlan::Union {
                    inputs: children, ..
                } => inputs.extend(std::mem::take(children)),
                _ => inputs.push(branch),
            }
        };
        push_union_branch(left);
        push_union_branch(right);
        let union = LogicalPlan::Union { inputs, schema };
        return if all {
            union
        } else {
            LogicalPlan::distinct(union)
        };
    }

    let right = ensure_disjoint_ids(right, &l_schema);
    let r_schema = right.schema();
    let join_type = match op {
        SetOperator::Intersect => JoinType::LeftSemi,
        SetOperator::Except => JoinType::LeftAnti,
        SetOperator::Union => unreachable!(),
    };
    let out_schema = Schema::new(
        l_schema
            .fields
            .iter()
            .map(|l| {
                Field::new(l.name.clone(), l.data_type.clone(), l.nullable)
                    .with_id(next_column_id())
            })
            .collect(),
    );
    let key_filter = combine_conjunction(
        l_schema
            .fields
            .iter()
            .zip(&r_schema.fields)
            .map(|(l, r)| binary(col_ref(l), BinaryOp::IsNotDistinctFrom, col_ref(r)))
            .collect(),
    );

    if !all {
        let join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: JoinKind::Regular(join_type),
            condition: key_filter,
            schema: l_schema.clone(),
        };
        if l_schema.is_empty() {
            return LogicalPlan::Limit {
                input: Box::new(join),
                skip: 0,
                fetch: Some(1),
            };
        }
        return LogicalPlan::Aggregate {
            default_groups: Vec::new(),
            input: Box::new(join),
            group_exprs: l_schema.fields.iter().map(col_ref).collect(),
            grouping_sets: Vec::new(),
            aggr_exprs: Vec::new(),
            schema: out_schema,
        };
    }

    // Bag semantics (INTERSECT ALL / EXCEPT ALL): number duplicates per tuple with
    // ROW_NUMBER() OVER (PARTITION BY all_cols) and match equal (tuple, rn) pairs.
    let rn_name = unique_synthetic_name("__setop_rn", &l_schema, &r_schema);
    let wrap_row_number = |plan: LogicalPlan, schema: &Schema| -> (LogicalPlan, Field, Schema) {
        let rn_field = Field::new(&rn_name, DataType::Int64, false).with_id(next_column_id());
        let mut win_schema = schema.clone();
        win_schema.fields.push(rn_field.clone());
        let window = WindowExpr {
            func: WindowFunc::RowNumber,
            args: Vec::new(),
            partition_by: schema.fields.iter().map(col_ref).collect(),
            order_by: Vec::new(),
            frame: None,
            filter: None,
            ignore_nulls: false,
            data_type: DataType::Int64,
        };
        let win = LogicalPlan::Window {
            input: Box::new(plan),
            window_exprs: vec![window],
            partition_limit: None,
            schema: win_schema.clone(),
        };
        (win, rn_field, win_schema)
    };
    let (left_win, l_rn, l_win_schema) = wrap_row_number(left, &l_schema);
    let (right_win, r_rn, _) = wrap_row_number(right, &r_schema);
    let join = LogicalPlan::Join {
        left: Box::new(left_win),
        right: Box::new(right_win),
        kind: JoinKind::Regular(join_type),
        condition: goose_ir::join_condition(vec![(col_ref(&l_rn), col_ref(&r_rn))], key_filter),
        schema: l_win_schema,
    };
    LogicalPlan::Project {
        input: Box::new(join),
        exprs: l_schema.fields.iter().map(col_ref).collect(),
        schema: out_schema,
    }
}

fn ensure_disjoint_ids(plan: LogicalPlan, other: &Schema) -> LogicalPlan {
    let other_ids: HashSet<_> = other.fields.iter().map(Field::column_id).collect();
    let schema = plan.schema();
    if schema
        .fields
        .iter()
        .all(|f| !f.column_id().is_bound() || !other_ids.contains(&f.column_id()))
    {
        return plan;
    }
    let exprs = schema.fields.iter().map(col_ref).collect();
    let fresh = Schema::new(
        schema
            .fields
            .into_iter()
            .map(|f| f.with_id(next_column_id()))
            .collect(),
    );
    LogicalPlan::Project {
        input: Box::new(plan),
        exprs,
        schema: fresh,
    }
}

fn unique_synthetic_name(base: &str, left: &Schema, right: &Schema) -> String {
    if left.index_of(base).is_none() && right.index_of(base).is_none() {
        return base.to_owned();
    }
    let mut n = 0usize;
    loop {
        let candidate = format!("{base}_{n}");
        if left.index_of(&candidate).is_none() && right.index_of(&candidate).is_none() {
            return candidate;
        }
        n += 1;
    }
}
