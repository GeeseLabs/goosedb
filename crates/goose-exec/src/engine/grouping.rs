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

//! Grouping stages: execute a planner-prepared `HashAgg` or `Distinct` pipeline into
//! grouped state and return either complete batches or a pipeline source for the parent.
//!
//! - [`execute`] drives grouping execution using planner-prepared [`GroupingPlan`] metadata.
//! - [`inputs`] binds raw rows for replayable aggregates.
//! - [`standard`] runs the hash grouping path, including spill and parallel group sizing.
//! - [`unique_bypass`] verifies runtime build-column uniqueness for final-agg bypass.
//! - [`deferred_keys`] applies planned FD key deferral and recovers deferred payloads.
//! - [`dictionary`] encodes/decodes planned unique-join Utf8 dictionaries.

pub(crate) mod deferred_keys;
pub(crate) mod dictionary;
pub(crate) mod execute;
pub(crate) mod inputs;
pub(crate) mod partial;
pub(crate) mod sink;
pub(crate) mod standard;
pub(crate) mod unique_bypass;

use std::collections::HashSet;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;

pub(crate) use self::execute::execute_grouping_filtered;
use self::execute::execute_grouping_filtered_inner;
pub(crate) use self::partial::try_execute_partial_for_shuffle;
use crate::engine::ExecutionContext;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::run_decomposed_pipeline;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::metrics::ExecutionProfileNode;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_join::HashJoinTable;
use crate::planner::GroupingPlan;
use crate::planner::PhysicalPlan;
pub(crate) use crate::planner::grouping::unique_bypass::partial_agg_group_count;
use crate::spill_buffer::BatchStream;

pub struct GroupingRequest<'plan, 'a> {
    pub plan: Option<&'plan PhysicalPlan>,
    pub input: &'plan PhysicalPlan,
    pub grouping_plan: Option<&'plan GroupingPlan>,
    pub group_exprs: Vec<Expr>,
    pub aggr_exprs: &'a [Expr],
    pub mode: HashAggMode,
    pub schema: &'a Schema,
    pub default_groups: &'a [Vec<ScalarValue>],
    pub default_key_positions: &'a [usize],
    pub operator: String,
    pub needed_output_cols: Option<&'a [bool]>,
    pub positional_input: Option<&'a Schema>,
}

pub(crate) fn compute_step_needed_cols(
    steps: &[StreamStep],
    source_schema: &Schema,
) -> Option<Vec<bool>> {
    let mut needed = vec![false; source_schema.len()];
    let mut mark_expr = |expr: &Expr| {
        let mut keys = HashSet::new();
        expr.referenced_ids_in(source_schema, &mut keys);
        for k in keys {
            if let Some(idx) = source_schema.index_of_id(k) {
                needed[idx] = true;
            }
        }
    };
    for step in steps {
        match step {
            StreamStep::Filter { op, .. } => mark_expr(&op.predicate),
            StreamStep::Project { op, .. } => {
                for e in &op.exprs {
                    mark_expr(e);
                }
                return Some(needed);
            }
            _ => return None,
        }
    }
    None
}

pub(crate) use goose_ir::properties::column_slot as bare_column_index;

/// O(1) runtime check for a single-integer inner join table whose build key matches
/// a losslessly comparable bare probe column.
pub(crate) fn single_integer_inner_keys(
    table: &HashJoinTable,
    probe_keys: &[Expr],
    probe_schema: &Schema,
) -> Option<(usize, Option<usize>)> {
    let [probe] = probe_keys else { return None };
    if table.join_type != JoinType::Inner {
        return None;
    }
    let (build, build_type) = table.single_integer_key_col()?;
    Some((
        build,
        crate::planner::grouping::lineage::integer_probe_slot(probe, probe_schema, &build_type),
    ))
}

pub(crate) enum GroupingOutput<'plan> {
    Complete(BatchStream, ExecutionProfileNode),
    Pipeline(PipelineSource<'plan>, Vec<StreamStep>),
}

pub(crate) fn execute_grouping(
    req: GroupingRequest<'_, '_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let (rows, profile, _) = execute_grouping_with_dict_sink(req, ctx, None)?;
    Ok((rows, profile))
}

/// Runs a grouping stage while allowing the caller (such as `CascadingRollupExec`) to
/// retain dictionary-encoded group keys across downstream grouping before decoding once.
pub(crate) fn execute_grouping_keep_dicts(
    req: GroupingRequest<'_, '_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<
    (
        BatchStream,
        ExecutionProfileNode,
        Vec<dictionary::GroupDictionary>,
    ),
    ExecError,
> {
    let mut dicts = Vec::new();
    let (rows, profile, _) = execute_grouping_with_dict_sink(req, ctx, Some(&mut dicts))?;
    Ok((rows, profile, dicts))
}

fn execute_grouping_with_dict_sink(
    req: GroupingRequest<'_, '_>,
    ctx: &ExecutionContext<'_>,
    keep_dictionaries: Option<&mut Vec<dictionary::GroupDictionary>>,
) -> exn::Result<(BatchStream, ExecutionProfileNode, ()), ExecError> {
    match execute_grouping_filtered_inner(
        req,
        ctx,
        execute::GroupingOptions {
            keep_dictionaries,
            ..execute::GroupingOptions::default()
        },
    )? {
        GroupingOutput::Complete(rows, profile) => Ok((rows, profile, ())),
        GroupingOutput::Pipeline(source, steps) => {
            let result =
                run_decomposed_pipeline(source, steps, false, PipelineSinkKind::Collect, ctx)?;
            let GlobalSinkResult::Batches(rows) = result.sink_result else {
                unreachable!()
            };
            Ok((rows, result.profile, ()))
        }
    }
}
