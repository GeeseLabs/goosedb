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

impl SqlBinder<'_> {
    pub(crate) fn bind_set_operation(
        &mut self,
        tree: &SetExpr,
        output_sites: OutputSites<'_>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let SetExpr::SetOperation {
            op, set_quantifier, ..
        } = tree
        else {
            unreachable!("bind_set_operation expects SetOperation");
        };
        if !set_quantifier.by_name {
            return self.bind_positional_set_operation(tree, output_sites);
        }
        if *op == SetOperator::Union {
            return self.bind_union_by_name(tree, output_sites);
        }
        self.bind_binary_by_name(tree, output_sites)
    }

    fn bind_positional_set_operation(
        &mut self,
        tree: &SetExpr,
        output_sites: OutputSites<'_>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let SetExpr::SetOperation { op, .. } = tree else {
            unreachable!("bind_positional_set_operation expects SetOperation");
        };
        let mut order = Vec::new();
        collect_steps(tree, false, false, &mut order);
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
                    "{} column count mismatch: {count} vs {}",
                    op_label(*op),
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
        let branches = leaves
            .iter()
            .map(|(_, schema, sites)| (schema, sites.as_slice()));
        let types = common_types(count, branches)?;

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

    fn bind_union_by_name(
        &mut self,
        tree: &SetExpr,
        output_sites: OutputSites<'_>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let mut order = Vec::new();
        collect_steps(tree, true, true, &mut order);
        let mut leaves = Vec::new();
        let mut col_names: Vec<String> = Vec::new();
        let mut col_lookup: HashMap<String, usize> = HashMap::new();
        let mut branch_maps: Vec<HashMap<String, usize>> = Vec::new();

        for step in &order {
            if let Step::Input(branch) = step {
                let mut sites = Vec::new();
                let plan = self.bind_set_expr(branch, Some(&mut sites))?;
                let schema = plan.schema();
                let map = index_columns_by_name(&schema, "UNION")?;
                for field in &schema.fields {
                    let key = field.name.to_ascii_lowercase();
                    if let std::collections::hash_map::Entry::Vacant(entry) = col_lookup.entry(key)
                    {
                        let pos = col_names.len();
                        entry.insert(pos);
                        col_names.push(field.name.clone());
                    }
                }
                branch_maps.push(map);
                leaves.push((plan, schema, sites));
            }
        }

        if let Some(sites) = output_sites {
            sites.resize(col_names.len(), OutputSite::default());
        }

        let types = col_names
            .iter()
            .map(|name| {
                let key = name.to_ascii_lowercase();
                let inputs = leaves
                    .iter()
                    .zip(&branch_maps)
                    .map(|((_, schema, sites), map)| match map.get(&key) {
                        Some(&idx) => sites[idx].to_type_input(&schema.fields[idx].data_type),
                        None => TypeInput::typed(DataType::Null, None),
                    })
                    .collect::<Vec<_>>();
                common_type(&inputs, "UNION BY NAME").map_err(SqlError::from_function)
            })
            .collect::<Result<Vec<_>, _>>()?;

        let mut leaves = leaves.into_iter().zip(branch_maps);
        let mut stack = Vec::new();
        for step in order {
            match step {
                Step::Input(_) => {
                    let ((plan, schema, sites), map) =
                        leaves.next().expect("one plan per UNION BY NAME input");
                    stack.push(align_by_name(
                        plan, &schema, &sites, &map, &col_names, &types,
                    ));
                }
                Step::Combine(op, all) => {
                    let right = stack.pop().expect("right set input");
                    let left = stack.pop().expect("left set input");
                    stack.push(combine_set_operation(left, right, op, all));
                }
            }
        }
        Ok(stack.pop().expect("nonempty UNION BY NAME expression"))
    }

    fn bind_binary_by_name(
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
            unreachable!("bind_binary_by_name expects SetOperation");
        };
        let all = set_quantifier.all;
        let op_label = op_label(*op);
        let mut left_sites = Vec::new();
        let left_plan = self.bind_set_expr(left, Some(&mut left_sites))?;
        let left_schema = left_plan.schema();
        let left_map = index_columns_by_name(&left_schema, op_label)?;

        let mut right_sites = Vec::new();
        let right_plan = self.bind_set_expr(right, Some(&mut right_sites))?;
        let right_schema = right_plan.schema();
        let right_map = index_columns_by_name(&right_schema, op_label)?;

        for field in &left_schema.fields {
            if !right_map.contains_key(&field.name.to_ascii_lowercase()) {
                exn::bail!(SqlError::invalid_sql(format!(
                    "{op_label} BY NAME column '{}' is missing from the right input",
                    field.name
                )));
            }
        }
        for field in &right_schema.fields {
            if !left_map.contains_key(&field.name.to_ascii_lowercase()) {
                exn::bail!(SqlError::invalid_sql(format!(
                    "{op_label} BY NAME column '{}' is missing from the left input",
                    field.name
                )));
            }
        }

        let col_names: Vec<String> = left_schema.fields.iter().map(|f| f.name.clone()).collect();
        if let Some(sites) = output_sites {
            sites.extend(left_sites.iter().map(|s| OutputSite {
                span: s.span,
                literal: None,
            }));
        }

        let types = col_names
            .iter()
            .enumerate()
            .map(|(l_idx, name)| {
                let r_idx = right_map[&name.to_ascii_lowercase()];
                let l_in = left_sites[l_idx].to_type_input(&left_schema.fields[l_idx].data_type);
                let r_in = right_sites[r_idx].to_type_input(&right_schema.fields[r_idx].data_type);
                common_type(&[l_in, r_in], &format!("{op_label} BY NAME"))
                    .map_err(SqlError::from_function)
            })
            .collect::<Result<Vec<_>, _>>()?;

        let left_aligned = align_by_name(
            left_plan,
            &left_schema,
            &left_sites,
            &left_map,
            &col_names,
            &types,
        );
        let right_aligned = align_by_name(
            right_plan,
            &right_schema,
            &right_sites,
            &right_map,
            &col_names,
            &types,
        );
        Ok(combine_set_operation(left_aligned, right_aligned, *op, all))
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

        if !set_quantifier.by_name {
            let count = left_schema.len();
            if right_schema.len() != count {
                exn::bail!(SqlError::invalid_sql(format!(
                    "{} column count mismatch: {count} vs {}",
                    op_label(op),
                    right_schema.len()
                )));
            }
            if let Some(sites) = output_sites {
                sites.extend(left_sites.iter().map(|s| OutputSite {
                    span: s.span,
                    literal: None,
                }));
            }
            let branches = [
                (&left_schema, left_sites.as_slice()),
                (&right_schema, right_sites.as_slice()),
            ];
            let types = common_types(count, branches.into_iter())?;
            let left_aligned = align(left_plan, left_schema, &types, &left_sites);
            let right_aligned = align(right_plan, right_schema, &types, &right_sites);
            return Ok(combine_set_operation(
                left_aligned,
                right_aligned,
                op,
                set_quantifier.all,
            ));
        }

        let op_label = op_label(op);
        let left_map = index_columns_by_name(&left_schema, op_label)?;
        let right_map = index_columns_by_name(&right_schema, op_label)?;

        if op == SetOperator::Union {
            let mut col_names = Vec::new();
            let mut col_lookup = HashMap::new();
            for field in left_schema.fields.iter().chain(&right_schema.fields) {
                let key = field.name.to_ascii_lowercase();
                if let std::collections::hash_map::Entry::Vacant(entry) = col_lookup.entry(key) {
                    let pos = col_names.len();
                    entry.insert(pos);
                    col_names.push(field.name.clone());
                }
            }
            if let Some(sites) = output_sites {
                sites.resize(col_names.len(), OutputSite::default());
            }
            let types = col_names
                .iter()
                .map(|name| {
                    let key = name.to_ascii_lowercase();
                    let l_in = match left_map.get(&key) {
                        Some(&idx) => {
                            left_sites[idx].to_type_input(&left_schema.fields[idx].data_type)
                        }
                        None => TypeInput::typed(DataType::Null, None),
                    };
                    let r_in = match right_map.get(&key) {
                        Some(&idx) => {
                            right_sites[idx].to_type_input(&right_schema.fields[idx].data_type)
                        }
                        None => TypeInput::typed(DataType::Null, None),
                    };
                    common_type(&[l_in, r_in], "UNION BY NAME").map_err(SqlError::from_function)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let left_aligned = align_by_name(
                left_plan,
                &left_schema,
                &left_sites,
                &left_map,
                &col_names,
                &types,
            );
            let right_aligned = align_by_name(
                right_plan,
                &right_schema,
                &right_sites,
                &right_map,
                &col_names,
                &types,
            );
            return Ok(combine_set_operation(
                left_aligned,
                right_aligned,
                op,
                set_quantifier.all,
            ));
        }

        for field in &left_schema.fields {
            if !right_map.contains_key(&field.name.to_ascii_lowercase()) {
                exn::bail!(SqlError::invalid_sql(format!(
                    "{op_label} BY NAME column '{}' is missing from the right input",
                    field.name
                )));
            }
        }
        for field in &right_schema.fields {
            if !left_map.contains_key(&field.name.to_ascii_lowercase()) {
                exn::bail!(SqlError::invalid_sql(format!(
                    "{op_label} BY NAME column '{}' is missing from the left input",
                    field.name
                )));
            }
        }
        let col_names: Vec<String> = left_schema.fields.iter().map(|f| f.name.clone()).collect();
        if let Some(sites) = output_sites {
            sites.extend(left_sites.iter().map(|s| OutputSite {
                span: s.span,
                literal: None,
            }));
        }
        let types = col_names
            .iter()
            .enumerate()
            .map(|(l_idx, name)| {
                let r_idx = right_map[&name.to_ascii_lowercase()];
                let l_in = left_sites[l_idx].to_type_input(&left_schema.fields[l_idx].data_type);
                let r_in = right_sites[r_idx].to_type_input(&right_schema.fields[r_idx].data_type);
                common_type(&[l_in, r_in], &format!("{op_label} BY NAME"))
                    .map_err(SqlError::from_function)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let left_aligned = align_by_name(
            left_plan,
            &left_schema,
            &left_sites,
            &left_map,
            &col_names,
            &types,
        );
        let right_aligned = align_by_name(
            right_plan,
            &right_schema,
            &right_sites,
            &right_map,
            &col_names,
            &types,
        );
        Ok(combine_set_operation(
            left_aligned,
            right_aligned,
            op,
            set_quantifier.all,
        ))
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
