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

//! Single-partition Grace hash-join execution, recursive repartitioning, and chunked fallback.

use std::sync::Arc;
#[cfg(feature = "test-utils")]
use std::sync::atomic::Ordering;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::exchange::KeyPrograms;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::hash_join::JoinKeys;
use crate::operators::hash_join::JoinProbeScratch;
use crate::operators::hash_join::ProbeSpec;
use crate::operators::hash_join::assemble::projected_batch;
use crate::operators::hash_join::spill::Emit;
use crate::operators::hash_join::spill::GraceJoinParams;
use crate::operators::hash_join::spill::GracePartitionWriters;
use crate::operators::hash_join::spill::JoinPartition;
use crate::operators::hash_join::spill::check_cancelled;
use crate::operators::hash_join::spill::chunked_subquery_join;
use crate::operators::hash_join::spill::grace_partition_keys;
use crate::operators::hash_join::spill::is_subquery_join;
use crate::operators::hash_join::spill::partition_scratch;
/// Fallback input bytes packed into one chunked-join table when neither a memory pool nor host
/// memory capacity is available.
use crate::operators::hash_join::spill::subquery::execute_subquery_partition;
use crate::operators::hash_join::spill::unpooled_chunk_bytes;
use crate::operators::subquery_join::BuildDomainFacts;
use crate::primitives::radix_scatter::MAX_RADIX_DEPTH;
use crate::primitives::radix_scatter::SkewDecision;
use crate::primitives::radix_scatter::SkewDetector;
use crate::primitives::radix_scatter::SkewReport;
use crate::spill_buffer::spill_decode_scratch;

fn emit_unmatched_build_only(
    build_reader: Box<dyn SpillFileReader>,
    params: &GraceJoinParams<'_>,
    out_batches: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    let t0 = Instant::now();
    params.read_batches(build_reader.as_ref(), 0, |build_batch| {
        let n = build_batch.num_rows;
        if n == 0 {
            return Ok(());
        }
        let combined = projected_batch(
            &params.output_schema,
            n,
            params.output_projection.as_ref(),
            params.probe_schema.len(),
            Some(build_batch.columns.len()),
            |i| Vector::new_null(params.probe_schema.field(i).data_type.clone(), n),
            |i| build_batch.columns[i].clone(),
        )?;
        params.metrics.add_rows_in(n as u64);
        params.metrics.add_rows_out(n as u64);
        params.metrics.add_batches_out(1);
        out_batches(combined)
    })?;
    params.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
    Ok(())
}

#[cfg(feature = "test-utils")]
pub fn execute_single_partition(
    build_opt: Option<Box<dyn SpillFileReader>>,
    probe_opt: Option<Box<dyn SpillFileReader>>,
    depth: u8,
    parallel: bool,
    params: &GraceJoinParams<'_>,
    out_batches: &mut Emit<'_>,
) -> exn::Result<Option<JoinPartition>, ExecError> {
    execute_single_partition_with_facts(
        build_opt,
        probe_opt,
        depth,
        parallel,
        params,
        None,
        out_batches,
    )
}

/// Sample only charged input. If the build consumed it or scratch is unavailable,
/// the repartition writer will still detect skew while hashing the replay.
pub(crate) fn sample_build_skew(batches: &[RowVector], params: &GraceJoinParams<'_>) -> SkewReport {
    // Enough observations for both skew tests. Allow for hashes, the reservoir,
    // and four frequency-table slots per distinct hash including spare capacity.
    const ROWS: usize = 256;
    const SCRATCH: usize = ROWS * (2 * size_of::<u64>() + 4 * size_of::<(u64, u32)>());
    let mut detector = SkewDetector::new();
    let keys = grace_partition_keys(params.join_type, &params.build_keys);
    let pool = params.memory_pool.as_ref();
    let mut scratch = MemoryReservation::new(pool.cloned(), "GraceJoinSkew");
    let descriptors = keys
        .len()
        .saturating_add(params.build_schema.len())
        .saturating_mul(size_of::<Vector>());
    if batches.is_empty()
        || keys.is_empty()
        || scratch
            .try_grow(SCRATCH.saturating_add(descriptors))
            .is_err()
    {
        return detector.report();
    }
    let programs = KeyPrograms::new(keys, &params.build_schema).with_pool(pool);
    let mut hashes = vec![0; ROWS];
    for batch in batches {
        let n = batch.num_rows.min(ROWS - detector.total_rows());
        if n == 0 {
            break;
        }
        let _scope = pool.and_then(MemoryPool::enter_eval_memory_scope);
        let Ok(columns) = programs.eval(keys, &batch.slice(0, n)) else {
            break;
        };
        for (i, column) in columns.iter().enumerate() {
            goose_function::hash_key_column(column, &mut hashes[..n], i, columns.len());
        }
        detector.observe_slice(&hashes[..n]);
    }
    detector.report()
}

pub fn execute_single_partition_with_facts(
    build_opt: Option<Box<dyn SpillFileReader>>,
    probe_opt: Option<Box<dyn SpillFileReader>>,
    depth: u8,
    parallel: bool,
    params: &GraceJoinParams<'_>,
    facts: Option<BuildDomainFacts>,
    out_batches: &mut Emit<'_>,
) -> exn::Result<Option<JoinPartition>, ExecError> {
    if is_subquery_join(params.join_type) {
        return execute_subquery_partition(
            build_opt,
            probe_opt,
            depth,
            parallel,
            params,
            facts,
            out_batches,
        );
    }
    let right_output_indices = if params.residual_filter.is_none() {
        if matches!(params.join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
            Some(&[][..])
        } else {
            params.output_projection.as_ref().map(|(_, r)| r.as_slice())
        }
    } else {
        None
    };

    // Each driver owns at most one live reader decode while probing its table.
    let mut decode = MemoryReservation::new(params.memory_pool.clone(), "GraceJoinDecode");
    if parallel {
        let scratch = [build_opt.as_deref(), probe_opt.as_deref()]
            .into_iter()
            .flatten()
            .filter_map(spill_decode_scratch)
            .max()
            .unwrap_or(0);
        if decode.try_grow(scratch).is_err() {
            return Ok(Some((build_opt, probe_opt)));
        }
    }
    match (build_opt, probe_opt) {
        (None, None) => Ok(None),
        (None, Some(probe_reader)) => {
            if !matches!(
                params.join_type,
                JoinType::Left | JoinType::Full | JoinType::LeftAnti
            ) {
                return Ok(None);
            }
            let empty_table = HashJoinTable::build_with_spec(
                Vec::new(),
                crate::operators::hash_join::HashJoinBuildSpec {
                    build_schema: Arc::clone(&params.build_schema),
                    build_key_exprs: &params.build_keys,
                    join_type: params.join_type,
                    right_output_indices,
                    metrics: Arc::clone(&params.metrics),
                    drivers: 1,
                    memory_pool: None,
                    null_equals_null: &params.null_equals_null,
                    fast_paths: params.fast_paths,
                },
                None,
            )?;
            drop(decode);
            params.probe_partition(&empty_table, probe_reader, out_batches)?;
            Ok(None)
        }
        (Some(build_reader), None) => {
            drop(decode);
            if matches!(params.join_type, JoinType::Right | JoinType::Full) {
                emit_unmatched_build_only(build_reader, params, out_batches)?;
            }
            Ok(None)
        }
        (Some(build_reader), Some(probe_reader)) => {
            let mut part_build = Vec::new();
            let mut load_res =
                MemoryReservation::new(params.memory_pool.clone(), "GraceJoinLoadPartition");
            let mut overflow_next_idx: Option<usize> = None;

            let num_build_batches = build_reader.num_batches();
            for idx in 0..num_build_batches {
                check_cancelled(params.cancelled, params.parent_cancelled)?;
                let batch = build_reader.read_batch(idx).map_err(ExecError::from_io)?;
                if batch.num_rows == 0 {
                    continue;
                }
                let bytes = batch.approx_memory_bytes();
                match load_res.try_grow(bytes) {
                    Ok(()) => part_build.push(batch),
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                        // Replay the refused frame without retaining it uncharged.
                        overflow_next_idx = Some(idx);
                        break;
                    }
                    Err(err) => return Err(err),
                }
            }
            // Avoid consuming and discarding already-decoded `part_build` batches in a
            // doomed build attempt when the loaded payload plus hash index overhead clearly
            // exceeds a bounded query pool on serial replay.
            let likely_overflow = !parallel
                && params.memory_pool.as_deref().is_some_and(|pool| {
                    pool.is_bounded() && load_res.bytes().saturating_mul(2) > pool.limit_bytes()
                });
            let table = if overflow_next_idx.is_none() && !likely_overflow {
                match HashJoinTable::build_with_spec(
                    std::mem::take(&mut part_build),
                    crate::operators::hash_join::HashJoinBuildSpec {
                        build_schema: Arc::clone(&params.build_schema),
                        build_key_exprs: &params.build_keys,
                        join_type: params.join_type,
                        right_output_indices,
                        metrics: Arc::clone(&params.metrics),
                        drivers: params.drivers,
                        memory_pool: params.memory_pool.clone(),
                        null_equals_null: &params.null_equals_null,
                        fast_paths: params.fast_paths,
                    },
                    Some(crate::operators::hash_join::InputCharge {
                        reservation: &mut load_res,
                        retained: false,
                    }),
                ) {
                    Ok(table) => Some(table),
                    // A partition beyond the row-ID range repartitions like one
                    // beyond memory; a chunked join bounds each table's rows.
                    Err(err)
                        if matches!(
                            err.code,
                            ErrorCode::MemoryLimitExceeded | ErrorCode::Overflow
                        ) =>
                    {
                        // The build consumed the buffered batches, so repartitioning
                        // replays the whole partition from its spill file.
                        overflow_next_idx = Some(0);
                        None
                    }
                    Err(err) => return Err(err),
                }
            } else {
                None
            };
            drop(decode);
            let Some(table) = table else {
                if parallel {
                    return Ok(Some((Some(build_reader), Some(probe_reader))));
                }
                let observed = crate::memory_pool::estimate_batches_bytes(&part_build);
                let skew_report = sample_build_skew(&part_build, params);
                match skew_report.decide(depth, observed, params.memory_pool.as_deref(), None) {
                    SkewDecision::ChunkedFallback(_) => {
                        part_build.clear();
                        drop(load_res);
                        chunked_join(&*build_reader, &*probe_reader, params, out_batches)?;
                        return Ok(None);
                    }
                    SkewDecision::Repartition { next_depth, fanout } => {
                        // A full partition loan may leave no room even for one
                        // radix slice. Release it and replay the original file.
                        if let Some(pool) = &params.memory_pool
                            && pool.available_bytes() < partition_scratch(1, fanout)
                        {
                            part_build.clear();
                            load_res.clear();
                            overflow_next_idx = Some(0);
                        }
                        let remaining = overflow_next_idx.map(|next| (build_reader, next));
                        repartition_partition_with_facts(
                            RepartitionInput {
                                buffered_build: part_build,
                                remaining_build: remaining,
                                probe_reader,
                                next_depth,
                                parts: fanout,
                                facts,
                                input_charge: load_res,
                            },
                            params,
                            out_batches,
                        )?;
                        return Ok(None);
                    }
                }
            };
            drop(load_res);
            drop(build_reader);
            #[cfg(feature = "test-utils")]
            if depth >= 1
                && let Some(host) = params.host.as_deref()
            {
                crate::ExecGlobalContext::of(host)
                    .level2_in_memory_joins
                    .fetch_add(1, Ordering::Relaxed);
            }
            params.probe_partition(&table, probe_reader, out_batches)?;
            Ok(None)
        }
    }
}

pub(crate) struct RepartitionInput {
    pub(crate) buffered_build: Vec<RowVector>,
    pub(crate) remaining_build: Option<(Box<dyn SpillFileReader>, usize)>,
    pub(crate) probe_reader: Box<dyn SpillFileReader>,
    pub(crate) next_depth: u8,
    pub(crate) parts: usize,
    pub(crate) facts: Option<BuildDomainFacts>,
    pub(crate) input_charge: MemoryReservation,
}

pub(crate) fn repartition_partition_with_facts(
    input: RepartitionInput,
    params: &GraceJoinParams<'_>,
    out_batches: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    let RepartitionInput {
        buffered_build,
        remaining_build,
        probe_reader,
        next_depth,
        parts,
        facts,
        mut input_charge,
    } = input;
    let seed = next_depth as u64;
    let build_part_keys: JoinKeys = grace_partition_keys(params.join_type, &params.build_keys)
        .to_vec()
        .into();
    let probe_part_keys: JoinKeys = grace_partition_keys(params.join_type, &params.probe_keys)
        .to_vec()
        .into();
    let writers = |label, keys: JoinKeys| {
        GracePartitionWriters::new(
            label,
            keys,
            Arc::clone(&params.spill_runtime),
            Arc::clone(&params.metrics),
            seed,
            parts,
        )
        .with_memory_pool(params.memory_pool.clone())
    };
    let sub_build = writers("grace_build", build_part_keys);
    let sub_probe = writers("grace_probe", probe_part_keys);

    let check = || check_cancelled(params.cancelled, params.parent_cancelled);
    for batch in buffered_build {
        check()?;
        let released = batch.approx_memory_bytes().min(input_charge.bytes());
        sub_build.write_batch_checking(batch, &check)?;
        input_charge.shrink(released);
    }
    drop(input_charge);
    if let Some((reader, start_idx)) = remaining_build {
        params.read_batches(reader.as_ref(), start_idx, |batch| {
            sub_build.write_batch_checking(batch, &check)
        })?;
    }
    params.read_batches(probe_reader.as_ref(), 0, |batch| {
        sub_probe.write_batch_checking(batch, &check)
    })?;
    drop(probe_reader);

    let build_skew = sub_build.skew_report();
    let build_readers = sub_build.finish_counted()?;
    let probe_readers = sub_probe.finish()?;
    let total_rows = build_readers.iter().map(|(_, rows)| rows).sum::<usize>();
    let no_progress = build_readers.iter().filter(|(r, _)| r.is_some()).count() <= 1
        || next_depth >= MAX_RADIX_DEPTH;
    // Do not call `build_skew.decide(next_depth, ...)` here: at `next_depth == 1`, `decide`
    // checks whether *another* split (`next_depth + 1 >= MAX_RADIX_DEPTH`) is allowed, which
    // would skip in-memory execution of newly split Level-2 sub-partitions! Only force
    // `chunked_join` upfront when this split itself made no progress or detected extreme skew;
    // otherwise try the in-memory hash join first and fall back to chunked only on overflow.
    let sample_skewed = (build_skew.sample_rows >= 64 && build_skew.max_key_freq >= 0.50)
        || (build_skew.sample_rows >= 256
            && build_skew.chao1_distinct <= 2.0
            && build_skew.max_key_freq >= 0.35);
    for ((b_opt, rows), p_opt) in build_readers.into_iter().zip(probe_readers) {
        check_cancelled(params.cancelled, params.parent_cancelled)?;
        let share = if total_rows > 1 {
            Some(rows as f64 / total_rows as f64)
        } else {
            None
        };
        let force_chunked = no_progress || sample_skewed || share.is_some_and(|s| s >= 0.85);
        match (b_opt, p_opt) {
            (Some(build), Some(probe)) if force_chunked => {
                if is_subquery_join(params.join_type) {
                    chunked_subquery_join(&*build, &*probe, params, facts, out_batches)?;
                } else {
                    chunked_join(&*build, &*probe, params, out_batches)?;
                }
            }
            (b, p) => {
                execute_single_partition_with_facts(
                    b,
                    p,
                    next_depth,
                    false,
                    params,
                    facts,
                    out_batches,
                )?;
            }
        }
    }
    Ok(())
}

/// Replay one probe frame at a time against each bounded build chunk. A chunk
/// packs consecutive build frames up to a third of the pool headroom and at most
/// `EMPTY_BUCKET` rows, halving its rows when the table does not fit. Probe
/// matches survive between passes in a one-bit-per-row spill stream. Right-side
/// matches live only as long as the current build table.
pub fn chunked_join(
    build: &dyn SpillFileReader,
    probe: &dyn SpillFileReader,
    params: &GraceJoinParams<'_>,
    out: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    let left_only = matches!(params.join_type, JoinType::LeftSemi | JoinType::LeftAnti);
    let track = left_only || matches!(params.join_type, JoinType::Left | JoinType::Full);
    // A right semi join marks build rows of the current chunk and emits them before the next.
    let kind = if left_only {
        JoinType::LeftSemi
    } else if matches!(params.join_type, JoinType::Right | JoinType::Full) {
        JoinType::Right
    } else if params.join_type == JoinType::RightSemi {
        JoinType::RightSemi
    } else {
        JoinType::Inner
    };
    let probe_width = params.probe_schema.len();
    let mut tagged = (*params.probe_schema).clone();
    let mut row_name = String::from("probe row");
    while (tagged.fields.iter())
        .chain(&params.build_schema.fields)
        .any(|f| f.name == row_name)
    {
        row_name.push('_');
    }
    tagged
        .fields
        .push(Field::new(row_name, DataType::Int64, false).with_id(goose_ir::next_column_id()));
    let tagged = Arc::new(tagged);
    let joined = if left_only {
        tagged.clone()
    } else {
        Arc::new(tagged.merge(&params.build_schema))
    };
    let flag_schema = Arc::new(Schema::new(vec![Field::new(
        "matched",
        DataType::Boolean,
        false,
    )]));
    let mut flags: Option<Box<dyn SpillFileReader>> = None;
    let mut built = false;
    // Reserve room for the largest probe frame and its row tags/flags before any
    // output is emitted, so tight pools halve the build chunk instead of failing
    // mid-probe.
    let probe_view_cols = params
        .probe_schema
        .fields
        .iter()
        .filter(|f| {
            matches!(
                f.data_type,
                DataType::Utf8 | DataType::Binary | DataType::Variant
            )
        })
        .count();
    let probe_align_slack = params.probe_schema.len().saturating_mul(64);
    let probe_reserve = (0..probe.num_batches())
        .filter_map(|pi| {
            let frame = probe.decoded_batch_bytes(pi)?;
            let rows = probe.batch_rows(pi).unwrap_or(0);
            let views = rows
                .saturating_mul(probe_view_cols)
                .saturating_mul(size_of::<[u64; 2]>());
            let row_meta = rows.saturating_mul(size_of::<i64>() + size_of::<bool>());
            Some(
                frame
                    .saturating_add(probe_align_slack)
                    .saturating_add(views)
                    .saturating_add(row_meta),
            )
        })
        .max()
        .unwrap_or(0);
    // The next build row to join, as a frame index and a row offset within it.
    let mut cursor = (0, 0);
    let mut row_limit = crate::operators::hash_join::EMPTY_BUCKET as usize;
    loop {
        check_cancelled(params.cancelled, params.parent_cancelled)?;
        // Pack consecutive frames into one table so each probe pass covers as
        // many build rows as the pool admits, leaving room for the hash index
        // and the probe pass.
        let budget = params
            .memory_pool
            .as_deref()
            .filter(|pool| pool.is_bounded())
            .map_or_else(
                || unpooled_chunk_bytes(params.host.as_deref()),
                |pool| pool.available_bytes().saturating_sub(probe_reserve) / 3,
            );
        let start = cursor;
        let mut charge = MemoryReservation::new(params.memory_pool.clone(), "GraceChunkBuild");
        let mut probe_charge =
            MemoryReservation::new(params.memory_pool.clone(), "GraceChunkProbe");
        let mut rows = 0;
        let table = pack_build_chunk(
            build,
            params,
            &mut cursor,
            row_limit,
            budget,
            &mut charge,
            &mut rows,
        )
        .and_then(|pieces| {
            if pieces.is_empty() {
                return Ok(None);
            }
            let table = HashJoinTable::build_with_spec(
                pieces,
                crate::operators::hash_join::HashJoinBuildSpec {
                    build_schema: params.build_schema.clone(),
                    build_key_exprs: &params.build_keys,
                    join_type: kind,
                    right_output_indices: None,
                    metrics: params.metrics.clone(),
                    drivers: 1,
                    memory_pool: params.memory_pool.clone(),
                    null_equals_null: &params.null_equals_null,
                    fast_paths: params.fast_paths,
                },
                Some(crate::operators::hash_join::InputCharge {
                    reservation: &mut charge,
                    retained: false,
                }),
            )?;
            charge.shrink(charge.bytes());
            probe_charge.try_grow(probe_reserve)?;
            Ok(Some(table))
        });
        let table = match table {
            Ok(Some(table)) => table,
            Ok(None) => break,
            Err(e) if e.code == ErrorCode::MemoryLimitExceeded && rows > 1 => {
                row_limit = rows.div_ceil(2);
                cursor = start;
                continue;
            }
            Err(e) => return Err(e),
        };
        drop(charge);
        let last = cursor.0 == build.num_batches();
        let mut next = if track && !last {
            params.metrics.add_spill_files(1);
            Some(
                params
                    .spill_runtime
                    .create_spill_file("grace_probe_matches")
                    .map_err(ExecError::from_io)?,
            )
        } else {
            None
        };
        let mut scratch = JoinProbeScratch::default();
        let mut cached_row_ids: Option<goose_vector::AlignedBuffer<i64>> = None;
        let mut matches_buf: Vec<bool> = Vec::new();
        for pi in 0..probe.num_batches() {
            check_cancelled(params.cancelled, params.parent_cancelled)?;
            let p = probe.read_batch(pi).map_err(ExecError::from_io)?;
            let n = p.num_rows;
            // The decoded frame, its row tags and match flags live for this pass only.
            let needed = p.approx_memory_bytes().saturating_add(if track {
                n.saturating_mul(size_of::<i64>() + size_of::<bool>())
            } else {
                0
            });
            let mut extra_probe_charge =
                MemoryReservation::new(params.memory_pool.clone(), "GraceChunkProbe");
            if needed > probe_charge.bytes() {
                extra_probe_charge.try_grow(needed - probe_charge.bytes())?;
            }
            if !track {
                let spec = ProbeSpec {
                    probe_keys: &params.probe_keys,
                    residual_filter: params.residual_filter.as_ref(),
                    output_schema: &params.output_schema,
                    output_projection: params.output_projection.as_ref(),
                    batch_size: params.batch_size,
                };
                table.probe_with_scratch(&p, &spec, &mut scratch, &mut *out)?;
                continue;
            }
            if let Some(previous) = &flags {
                let stored = previous.read_batch(pi).map_err(ExecError::from_io)?;
                let FlatVector::Boolean { values, .. } = stored.column(0).to_flat() else {
                    unreachable!()
                };
                matches_buf.clear();
                matches_buf.extend((0..n).map(|i| values.is_set(i)));
            } else {
                matches_buf.clear();
                matches_buf.resize(n, false);
            }
            let row_ids = match cached_row_ids.as_ref() {
                Some(buf) if buf.len() >= n => buf.slice(0, n),
                _ => {
                    let built_ids =
                        goose_vector::AlignedBuffer::from((0..n as i64).collect::<Vec<_>>());
                    let sliced = built_ids.slice(0, n);
                    cached_row_ids = Some(built_ids);
                    sliced
                }
            };
            let mut cols = p.columns.clone();
            cols.push(Vector::Flat(FlatVector::Int64 {
                values: row_ids,
                nulls: None,
            }));
            let tagged_batch = RowVector::new_with_rows(tagged.clone(), cols, n)
                .map_err(ExecError::from_vector)?;
            let spec = ProbeSpec {
                probe_keys: &params.probe_keys,
                residual_filter: params.residual_filter.as_ref(),
                output_schema: &joined,
                output_projection: None,
                batch_size: params.batch_size,
            };
            table.probe_with_scratch(&tagged_batch, &spec, &mut scratch, |result| {
                // A semi chunk returns its whole probe batch with only the
                // matched rows selected, so only active rows record a match.
                for r in result.active_indices() {
                    let ScalarValue::Int64(index) = result.column(probe_width).get_scalar(r) else {
                        unreachable!()
                    };
                    matches_buf[index as usize] = true;
                }
                if !left_only {
                    out(projected_batch(
                        &params.output_schema,
                        result.num_rows,
                        params.output_projection.as_ref(),
                        probe_width,
                        Some(params.build_schema.len()),
                        |i| result.columns[i].clone(),
                        |i| result.columns[probe_width + 1 + i].clone(),
                    )?)?;
                }
                Ok(())
            })?;
            if let Some(writer) = next.as_mut() {
                let bits = Vector::Flat(FlatVector::Boolean {
                    values: Bitmap::from_bools(&matches_buf),
                    nulls: None,
                });
                let b = RowVector::new(flag_schema.clone(), vec![bits])
                    .map_err(ExecError::from_vector)?;
                params
                    .metrics
                    .add_spilled_bytes(writer.write_batch(&b).map_err(ExecError::from_io)?);
            } else if track {
                emit_probe_outcome(&p, &matches_buf, params, out)?;
            }
        }
        flags = next
            .map(|w| w.finish().map_err(ExecError::from_io))
            .transpose()?;
        built = true;
        params.emit_unmatched(&table, out)?;
    }
    // Trailing empty build batches leave the last chunk's flags pending, and an
    // empty build never probes at all; settle every probe row either way.
    if track && (flags.is_some() || !built) {
        for pi in 0..probe.num_batches() {
            check_cancelled(params.cancelled, params.parent_cancelled)?;
            let p = probe.read_batch(pi).map_err(ExecError::from_io)?;
            let matches = match &flags {
                Some(previous) => {
                    let stored = previous.read_batch(pi).map_err(ExecError::from_io)?;
                    let FlatVector::Boolean { values, .. } = stored.column(0).to_flat() else {
                        unreachable!()
                    };
                    (0..p.num_rows).map(|i| values.is_set(i)).collect()
                }
                None => vec![false; p.num_rows],
            };
            emit_probe_outcome(&p, &matches, params, out)?;
        }
    }
    Ok(())
}

/// Copies build rows from `cursor` into compact batches charged to `charge`, up to
/// `row_limit` rows and `budget` bytes after the first batch. A frame is decoded
/// under its own transient charge, so rows left for a later chunk never pin its
/// buffers. `rows` also counts a batch whose charge failed.
pub(crate) fn pack_build_chunk(
    build: &dyn SpillFileReader,
    params: &GraceJoinParams<'_>,
    cursor: &mut (usize, usize),
    row_limit: usize,
    budget: usize,
    charge: &mut MemoryReservation,
    rows: &mut usize,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let mut pieces = Vec::new();
    let mut bytes = 0usize;
    while *rows < row_limit && cursor.0 < build.num_batches() {
        check_cancelled(params.cancelled, params.parent_cancelled)?;
        let (frame, offset) = *cursor;
        let batch = build.read_batch(frame).map_err(ExecError::from_io)?;
        let len = batch.num_rows;
        if len == 0 {
            *cursor = (frame + 1, 0);
            continue;
        }
        let mut decode = MemoryReservation::new(params.memory_pool.clone(), "GraceChunkDecode");
        if let Err(err) = decode.try_grow(batch.approx_memory_bytes()) {
            if err.code == ErrorCode::MemoryLimitExceeded && !pieces.is_empty() {
                break;
            }
            return Err(err);
        }
        let take = (len - offset).min(row_limit - *rows);
        let piece = if take == len {
            batch
        } else {
            batch.take(&(offset as u32..(offset + take) as u32).collect::<Vec<_>>())
        };
        let size = piece.approx_memory_bytes();
        if !pieces.is_empty() && bytes.saturating_add(size) > budget {
            break;
        }
        let charge_res = if take == len {
            charge.take_charge(&mut decode, size)
        } else {
            charge.try_grow(size)
        };
        if let Err(err) = charge_res {
            if err.code == ErrorCode::MemoryLimitExceeded && !pieces.is_empty() {
                break;
            }
            *rows += take;
            return Err(err);
        }
        *rows += take;
        bytes = bytes.saturating_add(size);
        *cursor = if offset + take == len {
            (frame + 1, 0)
        } else {
            (frame, offset + take)
        };
        pieces.push(piece);
    }
    Ok(pieces)
}

/// Emits the probe rows whose final match state selects them: matched rows for a
/// semi join, unmatched rows (padded with NULL build columns) otherwise.
fn emit_probe_outcome(
    p: &RowVector,
    matches: &[bool],
    params: &GraceJoinParams<'_>,
    out: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    let left_only = matches!(params.join_type, JoinType::LeftSemi | JoinType::LeftAnti);
    let rows: Vec<_> = matches
        .iter()
        .enumerate()
        .filter(|(_, m)| **m == (params.join_type == JoinType::LeftSemi))
        .map(|(i, _)| i as u32)
        .collect();
    if rows.is_empty() {
        return Ok(());
    }
    let selected = p.take(&rows);
    out(projected_batch(
        &params.output_schema,
        rows.len(),
        params.output_projection.as_ref(),
        params.probe_schema.len(),
        (!left_only).then_some(params.build_schema.len()),
        |i| selected.columns[i].clone(),
        |i| Vector::new_null(params.build_schema.field(i).data_type.clone(), rows.len()),
    )?)
}
