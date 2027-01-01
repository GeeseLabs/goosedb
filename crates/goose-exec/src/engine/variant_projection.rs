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

//! Restrict Variant object decoding when the pipeline observes a root only by literal key.
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_ir::tree::Transformed;
use goose_ir::tree::transform_expr_down_infallible;
use goose_vector::IoMorsel;

use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::filter_lineage::column_index;

#[derive(Clone, Default)]
struct Uses {
    whole: bool,
    null_check: bool,
    paths: Vec<(Vec<String>, bool)>,
}

#[stacksafe::stacksafe]
fn record(expr: &Expr, schema: &Schema, uses: &mut [Uses]) -> bool {
    if let Some((root @ Expr::Column { .. }, path, text)) = expr.exact_variant_path() {
        if let Some(index) = column_index(root, schema) {
            let usage = &mut uses[index];
            if schema.field(index).data_type == DataType::Variant
                && !usage.whole
                && !usage
                    .paths
                    .iter()
                    .any(|(old, t)| old == &path && *t == text)
            {
                usage.paths.push((path, text));
            }
            return true;
        }
        return false;
    }
    match expr {
        Expr::IsNull(inner) | Expr::IsNotNull(inner)
            if matches!(inner.as_ref(), Expr::Column { .. }) =>
        {
            let Some(index) = column_index(inner, schema) else {
                return false;
            };
            if schema.field(index).data_type == DataType::Variant {
                uses[index].null_check = true;
            }
            true
        }
        Expr::Column { .. } => {
            let Some(index) = column_index(expr, schema) else {
                return false;
            };
            uses[index].whole = true;
            true
        }
        Expr::ScalarSubquery(_)
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::OuterColumn { .. } => false,
        _ => !expr.any_child(|child| !record(child, schema, uses)),
    }
}

pub(crate) fn apply(
    source: &mut PipelineSource,
    steps: &mut [StreamStep],
    sink: &mut PipelineSinkKind<'_>,
) {
    let PipelineSource::Table {
        output_schema,
        name,
        morsels,
        ..
    } = source
    else {
        return;
    };
    if !output_schema
        .fields
        .iter()
        .any(|f| f.data_type == DataType::Variant)
    {
        return;
    }
    let mut uses = vec![Uses::default(); output_schema.len()];
    let mut projected = false;
    for step in steps.iter() {
        let exprs = match step {
            StreamStep::RuntimeFilter { col_slots, .. } => {
                for slot in col_slots.iter().flatten() {
                    if let Some(usage) = uses.get_mut(*slot) {
                        usage.whole = true;
                    }
                }
                continue;
            }
            StreamStep::Filter { op, .. } if record(&op.predicate, output_schema, &mut uses) => {
                continue;
            }
            StreamStep::Limit { .. } => continue,
            StreamStep::Project { op, .. } => &op.exprs,
            StreamStep::AggregateInputs(op) => &op.exprs,
            _ => return,
        };
        if !exprs
            .iter()
            .all(|expr| record(expr, output_schema, &mut uses))
        {
            return;
        }
        projected = true;
        break;
    }
    if !projected {
        // A compiled aggregate tail is already bound to the incoming columns.
        let (PipelineSinkKind::HashAgg {
            exec: agg,
            lanes: None,
            ..
        }
        | PipelineSinkKind::HashAggStreamingPartial(agg, _, _)) = sink.target()
        else {
            return;
        };
        if agg.positional_groups || !matches!(agg.mode, HashAggMode::Single | HashAggMode::Partial)
        {
            return;
        }
        let mut expressions = agg
            .group_exprs
            .iter()
            .chain(agg.agg_specs.iter().flat_map(|spec| {
                spec.arg_expr
                    .iter()
                    .chain(&spec.extra_arg)
                    .chain(&spec.filter_expr)
                    .chain(spec.order_by.iter().map(|sort| &sort.expr))
            }));
        if !expressions.all(|expr| record(expr, output_schema, &mut uses)) {
            return;
        }
    }
    let leaves: Vec<_> = uses
        .iter()
        .enumerate()
        .filter(|(_, u)| !u.whole && !u.null_check)
        .flat_map(|(output, u)| {
            u.paths
                .iter()
                .map(move |(path, text)| goose_vector::VariantLeaf {
                    output,
                    path: path.clone().into(),
                    text: *text,
                })
        })
        .collect();
    let siblings = leaves.windows(2).any(|p| p[0].output == p[1].output);
    let Some((schema, slots)) =
        goose_vector::VariantLeaf::projected_schema(&leaves, (**output_schema).clone())
    else {
        return;
    };
    // Raw spill replay and dynamically assigned splits keep the original scan ABI.
    let can_fuse = projected
        || matches!(
            sink,
            PipelineSinkKind::HashAgg {
                lanes: None,
                spill: None,
                ..
            } | PipelineSinkKind::HashAggStreamingPartial(..)
        );
    let fused = can_fuse
        && !leaves.is_empty()
        && match morsels {
            goose_vector::ScanMorsels::Fixed(splits) => {
                let replacements = splits
                    .iter()
                    .map(|split| match split {
                        IoMorsel::Custom(m) if !siblings || m.supports_sibling_variant_leaves() => {
                            m.with_variant_leaves(&leaves).map(IoMorsel::Custom)
                        }
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>();
                if let Some(replacements) = replacements {
                    *splits = replacements;
                    true
                } else {
                    false
                }
            }
            goose_vector::ScanMorsels::Deferred(cursor) => {
                (!siblings || cursor.supports_sibling_variant_leaves())
                    && cursor.project_variant_leaves(&leaves)
            }
        };
    if fused {
        if siblings {
            name.push_str(&format!(" [projected {} Variant leaves]", leaves.len()));
        }
        let mut rewrite = |expr: &mut Expr| {
            *expr = transform_expr_down_infallible(expr.take(), &mut |e| {
                if let Some((root @ Expr::Column { .. }, path, text)) = e.exact_variant_path()
                    && let Some(i) = column_index(root, output_schema)
                    && let Some(n) = leaves.iter().position(|l| {
                        l.output == i && l.text == text && l.path.as_ref() == path.as_slice()
                    })
                {
                    return Transformed::yes(goose_ir::col_ref(schema.field(slots[n])));
                }
                Transformed::no(e)
            })
            .data;
        };
        for step in steps {
            match step {
                StreamStep::Filter { op, .. } => {
                    rewrite(&mut op.predicate);
                    op.recompile(&schema);
                }
                StreamStep::Project { op, .. } => {
                    op.exprs.iter_mut().for_each(&mut rewrite);
                    op.recompile(&schema);
                    break;
                }
                StreamStep::AggregateInputs(op) => {
                    op.exprs.iter_mut().for_each(&mut rewrite);
                    op.recompile(&schema);
                    break;
                }
                _ => {}
            }
        }
        if !projected
            && let PipelineSinkKind::HashAgg {
                exec: agg,
                lanes: None,
                ..
            }
            | PipelineSinkKind::HashAggStreamingPartial(agg, _, _) = sink
        {
            let agg = Arc::make_mut(agg);
            agg.rewrite_inputs(rewrite);
            agg.recompile_inputs(&schema);
        }
        *output_schema = Arc::new(schema);
    }
    let fields: Vec<_> = uses
        .into_iter()
        .enumerate()
        .filter(|(i, u)| {
            !u.whole
                && (!u.paths.is_empty() || u.null_check)
                && (!fused || !leaves.iter().any(|l| l.output == *i))
        })
        .map(|(i, u)| {
            (
                i,
                Arc::from(
                    u.paths
                        .into_iter()
                        .map(|(path, _)| path)
                        .collect::<Vec<_>>(),
                ),
            )
        })
        .collect();
    if fields.is_empty() {
        return;
    }
    match morsels {
        goose_vector::ScanMorsels::Fixed(morsels) => {
            for morsel in morsels {
                if let IoMorsel::Custom(split) = morsel {
                    if let Some(owned) = Arc::get_mut(split) {
                        owned.project_variant_paths(&fields);
                    } else if let Some(updated) = split.with_variant_paths(&fields) {
                        *split = updated;
                    }
                }
            }
        }
        goose_vector::ScanMorsels::Deferred(cursor) => cursor.project_variant_paths(&fields),
    }
}
