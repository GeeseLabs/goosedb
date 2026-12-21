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

//! Grouping stages: run a `HashAgg` or `Distinct` input pipeline into grouped state and
//! return either complete batches or a pipeline source for the parent.
//!
//! - [`execute`] chooses a grouping strategy for one request.
//! - [`standard`] runs the hash grouping path, including spill and parallel group sizing.
//! - [`unique_bypass`] skips final hashing when the input group key is proven unique.
//! - [`deferred_keys`] defers functionally dependent join keys until after grouping.
//! - [`extrema`] answers an ungrouped MIN/MAX from endpoints the scanned table proves.
//! - [`semi_filter`] inserts a group-key semi-filter when it cannot hide an error.

pub(crate) mod deferred_keys;
pub(crate) mod dictionary;
mod execute;
pub(crate) mod extrema;
pub(crate) mod partial;
pub(crate) mod ranges;
mod semi_filter;
pub(crate) mod sink;
pub(crate) mod standard;

pub(crate) mod unique;
mod unique_bypass;

use std::collections::HashSet;

use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;

pub(super) use self::execute::execute_grouping_filtered;
use self::execute::execute_grouping_filtered_inner;
pub(super) use self::partial::try_execute_partial_for_shuffle;
pub(super) use self::standard::aggregate_spill_coordinator;
pub(super) use self::standard::configure_parallel_groups;
pub(super) use self::standard::finalize_standard_grouping_states;
pub(super) use self::unique_bypass::partial_agg_group_count;
use super::ExecutionContext;
use super::pipeline::PipelineSinkKind;
use super::pipeline::run_decomposed_pipeline;
use super::steps::GlobalSinkResult;
use super::steps::PipelineSource;
use super::steps::StreamStep;
use crate::error::ExecError;
use crate::metrics::ExecutionProfileNode;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;
use crate::spill_buffer::BatchStream;

pub struct GroupingRequest<'plan, 'a> {
    pub plan: Option<&'plan PhysicalPlan>,
    pub input: &'plan PhysicalPlan,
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

pub(super) fn compute_step_needed_cols(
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

pub(super) use goose_ir::properties::direct_slot as bare_column_index;

pub(super) enum GroupingOutput<'plan> {
    Complete(BatchStream, ExecutionProfileNode),
    Pipeline(PipelineSource<'plan>, Vec<StreamStep>),
}

pub(super) fn execute_grouping(
    req: GroupingRequest<'_, '_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let (rows, profile, _) = execute_grouping_with_dict_sink(req, ctx, None)?;
    Ok((rows, profile))
}

/// Runs a grouping stage while allowing the caller (such as `CascadingRollupExec`) to
/// retain dictionary-encoded group keys across downstream grouping before decoding once.
pub(super) fn execute_grouping_keep_dicts(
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
        vec![],
        &mut Vec::new(),
        None,
        None,
        keep_dictionaries,
        None,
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
