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

//! Runtime dictionary encoding and post-grouping decoding for planner-prepared
//! [`DictJoinPlan`] candidates.

pub(crate) mod encode;
pub(crate) mod rollup;
pub(crate) mod table;

use std::collections::HashSet;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::Vector;

use self::encode::EncodedColumn;
use self::encode::encode;
use self::encode::encode_with_drivers;
pub(crate) use self::rollup::drain_and_unify_rollup_input;
use crate::ExecError;
use crate::ExecutionContext;
use crate::engine::StreamStep;
use crate::engine::bare_column_index;
use crate::engine::grouping::deferred_keys::map_group_output;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::planner::grouping::DictJoinPlan;
use crate::planner::grouping::DictSuffixStep;
use crate::planner::grouping::dictionary::MAX_UNIQUE_BUILD_DICT_ROWS;
use crate::planner::grouping::dictionary::MIN_BUILD_ROWS_PER_LABEL;
use crate::planner::grouping::dictionary::MIN_INLINE_PROBE_ROWS_PER_BUILD_ROW;
use crate::planner::grouping::dictionary::MIN_PROBE_ROWS_PER_BUILD_ROW;
use crate::planner::grouping::dictionary::MIN_PROBE_ROWS_PER_LABEL;
use crate::planner::grouping::dictionary::MIN_PROBE_ROWS_PER_UNIQUE_BUILD_ROW;
use crate::planner::grouping::dictionary::SMALL_BUILD_LABEL_CAP;
use crate::spill_buffer::BatchStream;

pub const PARALLEL_ENCODE_MIN_ROWS: usize = 65_536;
const PARALLEL_ENCODE_MIN_CHUNK_ROWS: usize = 16_384;
// Packed keys already encode strings of 3 bytes or fewer directly without a dictionary.
pub const PACKED_INLINE_STR_MAX: u32 = 3;

// For long strings, merging chunk-local dictionaries hashes labels a second time.
// Prefer independent columns when they already provide enough parallel work.
// Inline strings have cheap merges and benefit from splitting rows earlier.
pub fn split_dictionary_rows<'a>(
    rows: usize,
    drivers: usize,
    columns: impl ExactSizeIterator<Item = &'a Vector>,
) -> bool {
    if drivers <= 1 || rows < PARALLEL_ENCODE_MIN_ROWS {
        return false;
    }
    let workers = drivers.min(columns.len());
    let mut any_flat_utf8 = false;
    let mut any_out_of_line = false;
    for column in columns {
        if let Vector::Flat(goose_vector::FlatVector::Utf8 { buffers, .. }) = column {
            any_flat_utf8 = true;
            if !buffers.is_empty() {
                any_out_of_line = true;
            }
        }
    }
    if !any_flat_utf8 {
        return false;
    }
    workers <= 1 || rows / workers >= PARALLEL_ENCODE_MIN_ROWS || !any_out_of_line
}

pub struct GroupDictionary {
    pub input_slot: usize,
    pub group_slot: usize,
    pub code_type: DataType,
    pub description: String,
    pub labels: Vector,
    pub _reservation: MemoryReservation,
}

impl GroupDictionary {
    pub(crate) fn labels(&self) -> &Vector {
        &self.labels
    }
}

pub fn decode_all(
    dictionaries: &mut [GroupDictionary],
    batches: BatchStream,
    schema: &Schema,
    ctx: &ExecutionContext<'_>,
    metrics: &Arc<OperatorMetrics>,
) -> exn::Result<BatchStream, ExecError> {
    let schema = Arc::new(schema.clone());
    let start = Instant::now();
    // Encoding reservations stay live through recovery. The output buffer also
    // charges shared label slabs once while it holds any resident decoded batches.
    let result = map_group_output(batches, ctx, metrics, |mut batch| {
        for dict in dictionaries.iter() {
            batch.columns[dict.group_slot] = crate::operators::hash_agg::decode_dict_column(
                &batch.columns[dict.group_slot],
                &dict.labels,
            )?;
        }
        batch.schema = schema.clone();
        Ok(batch)
    })?;
    let decode_us = start.elapsed().as_micros();
    if let Some(last) = dictionaries.last_mut() {
        last.description
            .push_str(&format!(", decode us={decode_us}"));
    }
    Ok(result)
}

/// Whether every step prior to the candidate join is non-expanding, so a
/// materialized pipeline source's row count is a hard upper bound on probe rows.
fn prefix_is_non_expanding(prefix_before_join: &[StreamStep]) -> bool {
    prefix_before_join.iter().all(|step| match step {
        StreamStep::Filter { .. }
        | StreamStep::Project { .. }
        | StreamStep::Limit { .. }
        | StreamStep::NotIn(_)
        | StreamStep::ElidedJoinProject { .. } => true,
        StreamStep::HashJoinProbe { table, .. } => {
            matches!(
                table.join_type,
                JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMarkIn
            ) || table.unique_integer_key_col().is_some()
        }
        _ => false,
    })
}

fn dict_schema_compatible(actual: &Schema, expected: &Schema) -> bool {
    actual.fields.len() == expected.fields.len()
        && actual.fields.iter().zip(&expected.fields).all(|(a, e)| {
            a.name == e.name
                && a.qualifier == e.qualifier
                && a.id == e.id
                && a.nullable == e.nullable
                && (a.data_type == e.data_type
                    || (e.data_type == DataType::Utf8
                        && matches!(
                            a.data_type,
                            DataType::UInt8 | DataType::UInt16 | DataType::UInt32
                        )))
        })
}

fn dict_suffix_matches(suffix: &[StreamStep], expected: &[DictSuffixStep]) -> bool {
    if suffix.len() != expected.len() {
        return false;
    }
    suffix
        .iter()
        .zip(expected)
        .all(|(step, spec)| match (step, spec) {
            (StreamStep::Filter { .. }, DictSuffixStep::Filter) => true,
            (
                StreamStep::NotIn(membership),
                DictSuffixStep::NotIn {
                    probe_slot,
                    output_len,
                },
            ) => {
                membership.probe_slot() == *probe_slot
                    && membership.output_schema().len() == *output_len
            }
            (StreamStep::Project { op, .. }, DictSuffixStep::Project { output_schema }) => {
                dict_schema_compatible(op.output_schema.as_ref(), output_schema)
            }
            (
                StreamStep::HashJoinProbe {
                    table,
                    residual_filter: None,
                    probe_schema,
                    output_schema,
                    ..
                },
                DictSuffixStep::HashJoinProbe {
                    probe_schema: exp_probe,
                    output_schema: exp_out,
                },
            ) => {
                table.join_type == JoinType::Inner
                    && table.single_integer_key_col().is_some()
                    && dict_schema_compatible(probe_schema, exp_probe)
                    && dict_schema_compatible(output_schema.as_ref(), exp_out)
            }
            _ => false,
        })
}

/// Applies planner-prepared [`DictJoinPlan`] entries against the live join tables in `steps`,
/// verifying runtime uniqueness and build-to-probe reuse ratios before encoding build strings.
pub fn apply_dictionary_plans(
    steps: &mut [StreamStep],
    materialized_source_rows: Option<usize>,
    plans: &[DictJoinPlan],
    ctx: &ExecutionContext<'_>,
) -> Vec<GroupDictionary> {
    if plans.is_empty() {
        return Vec::new();
    }
    let mut encoded_dicts = Vec::new();
    let mut encoded_groups = HashSet::new();
    for join_plan in plans {
        let Some(step_idx) = steps.len().checked_sub(join_plan.suffix_len) else {
            continue;
        };
        let (prefix, suffix) = steps.split_at_mut(step_idx + 1);
        let (prefix_before_join, join_step) = prefix.split_at_mut(step_idx);
        let Some(StreamStep::HashJoinProbe {
            table,
            residual_filter: None,
            probe_schema,
            output_schema,
            output_projection,
            ..
        }) = join_step.first_mut()
        else {
            continue;
        };
        if table.join_type != JoinType::Inner
            || table.single_integer_key_col().is_none()
            || !dict_schema_compatible(probe_schema, &join_plan.probe_schema)
            || !dict_schema_compatible(output_schema.as_ref(), &join_plan.join_output_schema)
            || output_projection.is_some() != join_plan.has_output_projection
            || !dict_suffix_matches(suffix, &join_plan.suffix_steps)
        {
            continue;
        }
        let build_rows = table.build_batch.num_rows;
        // A shared or cached build may still serve a consumer requiring the original SQL type.
        let Some(table) = Arc::get_mut(table) else {
            continue;
        };
        struct EncodeCandidate<'a> {
            join_slot: usize,
            input_slot: usize,
            group_slot: usize,
            packed: usize,
            max_labels: usize,
            allow_inline: bool,
            route: &'a [usize],
            estimate: usize,
        }
        let mut verified_unique = false;
        let mut prefix_non_expanding: Option<bool> = None;
        let mut candidates = Vec::new();
        let mut planned_groups = HashSet::new();
        let mut planned_packed = HashSet::new();
        for col_plan in &join_plan.candidates {
            if encoded_groups.contains(&col_plan.group_slot)
                || planned_groups.contains(&col_plan.group_slot)
            {
                continue;
            }
            let mut estimate = col_plan.estimate;
            let mut inline_estimate = col_plan.inline_estimate;
            if let Some(source_rows) = materialized_source_rows
                && source_rows < estimate
                && *prefix_non_expanding
                    .get_or_insert_with(|| prefix_is_non_expanding(prefix_before_join))
            {
                estimate = source_rows;
                inline_estimate = inline_estimate.min(source_rows);
            }
            if build_rows == 0 || build_rows > estimate / MIN_PROBE_ROWS_PER_BUILD_ROW {
                continue;
            }
            let high_reuse_build = build_rows <= MAX_UNIQUE_BUILD_DICT_ROWS
                && estimate / build_rows >= MIN_PROBE_ROWS_PER_UNIQUE_BUILD_ROW;
            let build_cap = if build_rows <= SMALL_BUILD_LABEL_CAP || high_reuse_build {
                build_rows
            } else {
                (build_rows / MIN_BUILD_ROWS_PER_LABEL).max(SMALL_BUILD_LABEL_CAP)
            };
            let probe_label_div = if high_reuse_build {
                MIN_PROBE_ROWS_PER_UNIQUE_BUILD_ROW
            } else {
                MIN_PROBE_ROWS_PER_LABEL
            };
            let max_labels = (estimate / probe_label_div)
                .min(build_cap)
                .min(u32::MAX as usize);
            let allow_inline = build_rows <= inline_estimate / MIN_INLINE_PROBE_ROWS_PER_BUILD_ROW;
            let packed = if output_projection.is_some() {
                table
                    .right_col_map
                    .as_ref()
                    .map_or(col_plan.right_col, |m| m[col_plan.right_col])
            } else {
                col_plan.right_col
            };
            if planned_packed.contains(&packed)
                || output_schema.field(col_plan.join_slot).data_type != DataType::Utf8
                || table.build_batch.schema.field(packed).data_type != DataType::Utf8
            {
                continue;
            }
            if !verified_unique {
                if table.unique_integer_key_col().is_none() {
                    break;
                }
                verified_unique = true;
            }
            if !col_plan.suffix_join_offsets.is_empty() {
                let mut suffix_tables: Vec<_> = col_plan
                    .suffix_join_offsets
                    .iter()
                    .filter_map(|&idx| match &suffix[idx] {
                        StreamStep::HashJoinProbe { table: t, .. } => {
                            Some((t.build_batch.num_rows, t.as_ref()))
                        }
                        _ => None,
                    })
                    .collect();
                suffix_tables.sort_unstable_by_key(|(rows, _)| *rows);
                if suffix_tables
                    .into_iter()
                    .any(|(_, t)| t.unique_integer_key_col().is_none())
                {
                    break;
                }
            }
            planned_groups.insert(col_plan.group_slot);
            planned_packed.insert(packed);
            candidates.push(EncodeCandidate {
                join_slot: col_plan.join_slot,
                input_slot: col_plan.input_slot,
                group_slot: col_plan.group_slot,
                packed,
                max_labels,
                allow_inline,
                route: &col_plan.route,
                estimate,
            });
        }
        if candidates.is_empty() {
            continue;
        }
        if table.has_tuple_store()
            && (build_rows > MAX_UNIQUE_BUILD_DICT_ROWS
                || !table.materialize_tuple_store_to_batch())
        {
            continue;
        }
        let encoded_results: Vec<(Option<EncodedColumn>, u128)> = if split_dictionary_rows(
            build_rows,
            ctx.config.num_drivers,
            candidates
                .iter()
                .map(|c| &table.build_batch.columns[c.packed]),
        ) {
            candidates
                .iter()
                .map(|cand| {
                    let start = Instant::now();
                    let encoded = encode_with_drivers(
                        &table.build_batch.columns[cand.packed],
                        cand.max_labels,
                        cand.allow_inline,
                        ctx.memory_pool.clone(),
                        ctx.config.num_drivers,
                    );
                    (encoded, start.elapsed().as_micros())
                })
                .collect()
        } else if candidates.len() >= 2 && build_rows >= 4096 && ctx.config.num_drivers > 1 {
            let workers = ctx.config.num_drivers.min(candidates.len());
            let columns = &table.build_batch.columns;
            let pool = &ctx.memory_pool;
            crate::pool::MorselThreadPool::current().map(candidates.len(), workers, |i| {
                let cand = &candidates[i];
                let start = Instant::now();
                let encoded = encode(
                    &columns[cand.packed],
                    cand.max_labels,
                    cand.allow_inline,
                    pool.clone(),
                );
                (encoded, start.elapsed().as_micros())
            })
        } else {
            candidates
                .iter()
                .map(|cand| {
                    let start = Instant::now();
                    let encoded = encode(
                        &table.build_batch.columns[cand.packed],
                        cand.max_labels,
                        cand.allow_inline,
                        ctx.memory_pool.clone(),
                    );
                    (encoded, start.elapsed().as_micros())
                })
                .collect()
        };
        for (cand, (encoded, encode_us)) in candidates.into_iter().zip(encoded_results) {
            let Some(encoded) = encoded else {
                continue;
            };
            let code_type = encoded.code_type;
            table.build_batch.columns[cand.packed] = encoded.codes;
            Arc::make_mut(&mut table.build_batch.schema).fields[cand.packed].data_type =
                code_type.clone();
            Arc::make_mut(output_schema).fields[cand.join_slot].data_type = code_type.clone();
            let mut field = output_schema.field(cand.join_slot).clone();
            for (op, path) in suffix.iter_mut().zip(cand.route.windows(2)) {
                let schema = match op {
                    StreamStep::HashJoinProbe {
                        probe_schema,
                        output_schema,
                        ..
                    } => {
                        probe_schema.fields[path[0]].data_type = code_type.clone();
                        output_schema
                    }
                    StreamStep::Project { op, .. } => {
                        op.exprs[path[1]] = goose_ir::col_ref(&field);
                        &mut op.output_schema
                    }
                    StreamStep::NotIn(membership) => membership.output_schema_mut(),
                    StreamStep::Filter { .. } => continue,
                    _ => unreachable!("verified payload path"),
                };
                let out = &mut Arc::make_mut(schema).fields[path[1]];
                out.data_type = code_type.clone();
                field = out.clone();
            }
            encoded_groups.insert(cand.group_slot);
            encoded_dicts.push(GroupDictionary {
                input_slot: cand.input_slot,
                group_slot: cand.group_slot,
                code_type,
                description: format!(
                    "dictionary group key={}, distinct={}, build rows={build_rows}, estimated probe rows={}, encode us={encode_us}",
                    field.name,
                    encoded.labels.len(),
                    cand.estimate,
                ),
                labels: encoded.labels,
                _reservation: encoded.reservation,
            });
        }
    }
    encoded_dicts
}
