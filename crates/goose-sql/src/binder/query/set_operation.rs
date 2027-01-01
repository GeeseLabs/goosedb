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

use std::collections::HashMap;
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
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::next_column_id;

use crate::binder::query::OutputSite;
use crate::binder::query::OutputSites;
use crate::binder::query::SqlBinder;
use crate::error::SqlError;
use crate::syntax::ast::QueryModifiers;
use crate::syntax::ast::SetExpr;
use crate::syntax::ast::SetOperator;

enum Step<'a> {
    Input(&'a SetExpr),
    Combine(SetOperator, bool),
}

enum SetOpStep {
    Input,
    Combine(SetOperator, bool),
}

struct BoundBranch {
    plan: LogicalPlan,
    schema: Schema,
    sites: Vec<OutputSite>,
}

#[stacksafe::stacksafe]
fn collect_steps<'a>(
    tree: &'a SetExpr,
    expected_by_name: bool,
    union_only: bool,
    out: &mut Vec<Step<'a>>,
) {
    match tree {
        SetExpr::SetOperation {
            left,
            right,
            op,
            set_quantifier,
        } => {
            if set_quantifier.by_name == expected_by_name
                && (!union_only || *op == SetOperator::Union)
            {
                collect_steps(left, expected_by_name, union_only, out);
                collect_steps(right, expected_by_name, union_only, out);
                out.push(Step::Combine(*op, set_quantifier.all));
            } else {
                out.push(Step::Input(tree));
            }
        }
        SetExpr::Query(q) if q.with.is_none() && q.modifiers == QueryModifiers::default() => {
            collect_steps(&q.body, expected_by_name, union_only, out);
        }
        _ => out.push(Step::Input(tree)),
    }
}

fn op_label(op: SetOperator) -> &'static str {
    match op {
        SetOperator::Union => "UNION",
        SetOperator::Intersect => "INTERSECT",
        SetOperator::Except => "EXCEPT",
    }
}

fn index_columns_by_name(
    schema: &Schema,
    op_label: &str,
) -> exn::Result<HashMap<String, usize>, SqlError> {
    let mut map = HashMap::with_capacity(schema.len());
    for (idx, field) in schema.fields.iter().enumerate() {
        let key = field.name.to_ascii_lowercase();
        if map.insert(key, idx).is_some() {
            exn::bail!(SqlError::invalid_sql(format!(
                "Duplicate column name '{}' in {op_label} BY NAME",
                field.name
            )));
        }
    }
    Ok(map)
}

fn fold_set_steps(
    steps: &[SetOpStep],
    aligned: impl IntoIterator<Item = LogicalPlan>,
) -> LogicalPlan {
    let mut inputs = aligned.into_iter();
    let mut stack = Vec::new();
    for step in steps {
        match *step {
            SetOpStep::Input => {
                stack.push(inputs.next().expect("one aligned plan per set input"));
            }
            SetOpStep::Combine(op, all) => {
                let right = stack.pop().expect("right set input");
                let left = stack.pop().expect("left set input");
                stack.push(combine_set_operation(left, right, op, all));
            }
        }
    }
    stack.pop().expect("nonempty set expression")
}

fn combine_bound_set_branches(
    steps: &[SetOpStep],
    branches: Vec<BoundBranch>,
    op: SetOperator,
    by_name: bool,
    output_sites: OutputSites<'_>,
) -> exn::Result<LogicalPlan, SqlError> {
    if !by_name {
        let count = branches[0].schema.len();
        for branch in &branches {
            if branch.schema.len() != count {
                exn::bail!(SqlError::invalid_sql(format!(
                    "{} column count mismatch: {count} vs {}",
                    op_label(op),
                    branch.schema.len()
                )));
            }
        }
        if let Some(sites) = output_sites {
            sites.extend(branches[0].sites.iter().map(|s| OutputSite {
                span: s.span,
                literal: None,
            }));
        }
        let types = common_types(
            count,
            branches.iter().map(|b| (&b.schema, b.sites.as_slice())),
        )?;
        return Ok(fold_set_steps(
            steps,
            branches
                .into_iter()
                .map(|b| align(b.plan, b.schema, &types, &b.sites)),
        ));
    }

    let label = op_label(op);
    let branch_maps: Vec<HashMap<String, usize>> = branches
        .iter()
        .map(|b| index_columns_by_name(&b.schema, label))
        .collect::<Result<_, _>>()?;

    if op == SetOperator::Union {
        let mut col_names: Vec<String> = Vec::new();
        let mut col_lookup: HashMap<String, usize> = HashMap::new();
        for branch in &branches {
            for field in &branch.schema.fields {
                let key = field.name.to_ascii_lowercase();
                if let std::collections::hash_map::Entry::Vacant(entry) = col_lookup.entry(key) {
                    let pos = col_names.len();
                    entry.insert(pos);
                    col_names.push(field.name.clone());
                }
            }
        }
        if let Some(sites) = output_sites {
            sites.resize(col_names.len(), OutputSite::default());
        }
        let types = col_names
            .iter()
            .map(|name| {
                let key = name.to_ascii_lowercase();
                let inputs = branches
                    .iter()
                    .zip(&branch_maps)
                    .map(|(branch, map)| match map.get(&key) {
                        Some(&idx) => {
                            branch.sites[idx].to_type_input(&branch.schema.fields[idx].data_type)
                        }
                        None => TypeInput::typed(DataType::Null, None),
                    })
                    .collect::<Vec<_>>();
                common_type(&inputs, "UNION BY NAME").map_err(SqlError::from_function)
            })
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(fold_set_steps(
            steps,
            branches.into_iter().zip(branch_maps).map(|(b, map)| {
                align_by_name(b.plan, &b.schema, &b.sites, &map, &col_names, &types)
            }),
        ));
    }

    debug_assert_eq!(branches.len(), 2);
    let (left, right) = (&branches[0], &branches[1]);
    let (left_map, right_map) = (&branch_maps[0], &branch_maps[1]);
    for field in &left.schema.fields {
        if !right_map.contains_key(&field.name.to_ascii_lowercase()) {
            exn::bail!(SqlError::invalid_sql(format!(
                "{label} BY NAME column '{}' is missing from the right input",
                field.name
            )));
        }
    }
    for field in &right.schema.fields {
        if !left_map.contains_key(&field.name.to_ascii_lowercase()) {
            exn::bail!(SqlError::invalid_sql(format!(
                "{label} BY NAME column '{}' is missing from the left input",
                field.name
            )));
        }
    }
    let col_names: Vec<String> = left.schema.fields.iter().map(|f| f.name.clone()).collect();
    if let Some(sites) = output_sites {
        sites.extend(left.sites.iter().map(|s| OutputSite {
            span: s.span,
            literal: None,
        }));
    }
    let context = format!("{label} BY NAME");
    let types = col_names
        .iter()
        .enumerate()
        .map(|(l_idx, name)| {
            let r_idx = right_map[&name.to_ascii_lowercase()];
            let l_in = left.sites[l_idx].to_type_input(&left.schema.fields[l_idx].data_type);
            let r_in = right.sites[r_idx].to_type_input(&right.schema.fields[r_idx].data_type);
            common_type(&[l_in, r_in], &context).map_err(SqlError::from_function)
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(fold_set_steps(
        steps,
        branches
            .into_iter()
            .zip(branch_maps)
            .map(|(b, map)| align_by_name(b.plan, &b.schema, &b.sites, &map, &col_names, &types)),
    ))
}

impl SqlBinder<'_> {
    pub(crate) fn bind_set_operation(
        &mut self,
        tree: &SetExpr,
        output_sites: OutputSites<'_>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let SetExpr::SetOperation {
            left,
            right,
            op,
            set_quantifier,
        } = tree
        else {
            unreachable!("bind_set_operation expects SetOperation");
        };
        let mut raw_steps = Vec::new();
        if set_quantifier.by_name && *op != SetOperator::Union {
            raw_steps.push(Step::Input(left));
            raw_steps.push(Step::Input(right));
            raw_steps.push(Step::Combine(*op, set_quantifier.all));
        } else {
            collect_steps(
                tree,
                set_quantifier.by_name,
                set_quantifier.by_name,
                &mut raw_steps,
            );
        }
        let mut steps = Vec::with_capacity(raw_steps.len());
        let mut branches = Vec::new();
        for step in raw_steps {
            match step {
                Step::Input(branch) => {
                    let mut sites = Vec::new();
                    let plan = self.bind_set_expr(branch, Some(&mut sites))?;
                    let schema = plan.schema();
                    sites.resize(schema.len(), OutputSite::default());
                    branches.push(BoundBranch {
                        plan,
                        schema,
                        sites,
                    });
                    steps.push(SetOpStep::Input);
                }
                Step::Combine(step_op, all) => steps.push(SetOpStep::Combine(step_op, all)),
            }
        }
        combine_bound_set_branches(&steps, branches, *op, set_quantifier.by_name, output_sites)
    }

    pub(crate) fn bind_pipe_set_operation(
        &mut self,
        left_plan: LogicalPlan,
        mut left_sites: Vec<OutputSite>,
        op: SetOperator,
        set_quantifier: crate::syntax::ast::SetQuantifier,
        right: &crate::syntax::ast::Query,
        output_sites: OutputSites<'_>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let left_schema = left_plan.schema();
        left_sites.resize(left_schema.len(), OutputSite::default());
        let mut right_sites = Vec::new();
        let right_plan = self.bind_query_with_sites(right, Some(&mut right_sites))?;
        let right_schema = right_plan.schema();
        right_sites.resize(right_schema.len(), OutputSite::default());
        let steps = [
            SetOpStep::Input,
            SetOpStep::Input,
            SetOpStep::Combine(op, set_quantifier.all),
        ];
        let branches = vec![
            BoundBranch {
                plan: left_plan,
                schema: left_schema,
                sites: left_sites,
            },
            BoundBranch {
                plan: right_plan,
                schema: right_schema,
                sites: right_sites,
            },
        ];
        combine_bound_set_branches(&steps, branches, op, set_quantifier.by_name, output_sites)
    }
}

fn coerce_branch_col(field: &Field, ty: &DataType, site: &OutputSite) -> Expr {
    if field.data_type == *ty {
        col_ref(field)
    } else if let Some(value) = site
        .literal
        .as_ref()
        // A grouping set or outer join can nullify the original projection.
        .filter(|_| !field.nullable)
        .and_then(|v| goose_function::common_type::coerce_literal(v, ty))
    {
        Expr::Literal(value)
    } else {
        goose_function::coerce_to(col_ref(field), ty)
    }
}

fn align_by_name(
    plan: LogicalPlan,
    schema: &Schema,
    sites: &[OutputSite],
    map: &HashMap<String, usize>,
    col_names: &[String],
    types: &[DataType],
) -> LogicalPlan {
    let mut exprs = Vec::with_capacity(col_names.len());
    let mut fields = Vec::with_capacity(col_names.len());
    let mut identity = schema.len() == col_names.len();
    for (out_idx, (name, ty)) in col_names.iter().zip(types).enumerate() {
        let key = name.to_ascii_lowercase();
        if let Some(&src_idx) = map.get(&key) {
            let field = &schema.fields[src_idx];
            if src_idx != out_idx || field.data_type != *ty || field.name != *name {
                identity = false;
            }
            exprs.push(coerce_branch_col(field, ty, &sites[src_idx]));
            fields.push(
                Field::new(name.clone(), ty.clone(), field.nullable).with_id(next_column_id()),
            );
        } else {
            identity = false;
            exprs.push(Expr::Literal(ScalarValue::Null(ty.clone())));
            fields.push(Field::new(name.clone(), ty.clone(), true).with_id(next_column_id()));
        }
    }
    if identity {
        return plan;
    }
    LogicalPlan::Project {
        input: Box::new(plan),
        exprs,
        schema: Schema::new(fields),
    }
}

/// Output types of a positional set operation over `branches` of `width` columns.
pub(crate) fn common_types<'a>(
    width: usize,
    branches: impl Iterator<Item = (&'a Schema, &'a [OutputSite])> + Clone,
) -> exn::Result<Vec<DataType>, SqlError> {
    (0..width)
        .map(|i| {
            let inputs = branches
                .clone()
                .map(|(schema, sites)| sites[i].to_type_input(&schema.fields[i].data_type))
                .collect::<Vec<_>>();
            common_type(&inputs, "set operation").map_err(SqlError::from_function)
        })
        .collect()
}

pub(crate) fn align(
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
        .map(|(i, (field, ty))| coerce_branch_col(field, ty, &sites[i]))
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
        let union_inputs = |mut branch: LogicalPlan| {
            if !all
                && branch.is_distinct_aggregate()
                && let LogicalPlan::Aggregate { input, .. } = &mut branch
            {
                branch = input.take();
            }
            match &mut branch {
                LogicalPlan::Union { inputs, .. } => std::mem::take(inputs),
                _ => vec![branch],
            }
        };
        // Append to the left branch's own vector. Chains are left-deep, so collecting into a
        // new vector would move every earlier input again at each operator.
        let mut inputs = union_inputs(left);
        inputs.extend(union_inputs(right));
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
