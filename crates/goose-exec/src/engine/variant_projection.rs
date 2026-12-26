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

use super::pipeline::PipelineSinkKind;
use super::steps::PipelineSource;
use super::steps::StreamStep;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::filter_lineage::column_index;

#[derive(Clone, Default)]
struct Uses {
    whole: bool,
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

pub(super) fn apply(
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
    let mut observe = |expr: &Expr| record(expr, output_schema, &mut uses);
    let mut projected = false;
    for step in steps.iter() {
        match step {
            StreamStep::Filter { op, .. } if observe(&op.predicate) => {}
            StreamStep::Limit { .. } => {}
            StreamStep::Project { op, .. } if op.exprs.iter().all(&mut observe) => {
                projected = true;
                break;
            }
            _ => return,
        }
    }
    if !projected {
        let (PipelineSinkKind::HashAgg(agg, _) | PipelineSinkKind::HashAggStreamingPartial(agg, _)) =
            sink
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
        if !expressions.all(observe) {
            return;
        }
    }
    let leaves: Vec<_> = uses
        .iter()
        .enumerate()
        .filter(|(_, u)| !u.whole)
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
            PipelineSinkKind::HashAgg(_, None) | PipelineSinkKind::HashAggStreamingPartial(..)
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
                _ => {}
            }
        }
        if !projected
            && let PipelineSinkKind::HashAgg(agg, _)
            | PipelineSinkKind::HashAggStreamingPartial(agg, _) = sink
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
            !u.whole && !u.paths.is_empty() && (!fused || !leaves.iter().any(|l| l.output == *i))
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
                if let IoMorsel::Custom(split) = morsel
                    && let Some(owned) = Arc::get_mut(split)
                {
                    owned.project_variant_paths(&fields);
                }
            }
        }
        goose_vector::ScanMorsels::Deferred(cursor) => cursor.project_variant_paths(&fields),
    }
}
