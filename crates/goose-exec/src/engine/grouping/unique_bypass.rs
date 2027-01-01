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

//! Runtime uniqueness verification for planner-approved `HashAgg(Final)` unique bypass.

use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering;

use fastant::Instant;
use goose_vector::Vector;

use crate::ProfileHashAggMode as AggProfile;
use crate::ProfileOperatorKind as Kind;
use crate::engine::ExecutionContext;
use crate::engine::grouping::single_integer_inner_keys;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_join::HashJoinTable;
use crate::planner::grouping::lineage::Hop;
use crate::planner::grouping::lineage::trace;
use crate::planner::grouping::unique_bypass::KeyOrigin;

#[derive(Clone, Copy)]
struct BuildColumn<'a> {
    table: &'a HashJoinTable,
    phys_col: usize,
    name: &'a str,
}

pub(crate) enum FinalAggUniqueBypass {
    Direct,
    BuildColProved {
        cols: Vec<(String, usize)>,
        check_ms: f64,
    },
    BuildColFallback {
        reason: &'static str,
        check_ms: f64,
    },
    NotEligible,
}

/// Verifies runtime key uniqueness along the pipeline feeding a planner-approved
/// `HashAgg(Final)` whose source is a local `HashAgg(Partial)` with `partial_k` keys.
pub(crate) fn check_unique_final_agg_pipeline(
    partial_k: usize,
    source: &PipelineSource,
    steps: &[StreamStep],
    final_group_len: usize,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<FinalAggUniqueBypass, ExecError> {
    let PipelineSource::Materialized {
        profile_kind,
        schema,
        ..
    } = source
    else {
        return Ok(FinalAggUniqueBypass::NotEligible);
    };
    if *profile_kind != Kind::HashAgg(AggProfile::Partial) || schema.len() < partial_k {
        return Ok(FinalAggUniqueBypass::NotEligible);
    }
    // Track every alias for each partial group key. A verified one-to-one inner join exposes
    // the build join key directly and any other build column as a runtime-verifiable key.
    let mut join_tables: Vec<&HashJoinTable> = Vec::new();
    let traced = trace(
        steps,
        schema,
        KeyOrigin::partial_keys(schema, partial_k),
        |step, _, origins| match step {
            StreamStep::Filter { .. } | StreamStep::RuntimeFilter { .. } => Some(Hop::Keep),
            StreamStep::Project { op, .. } => Some(Hop::Project {
                exprs: &op.exprs,
                output: &op.output_schema,
                allow_computed: true,
            }),
            StreamStep::HashJoinProbe {
                table,
                probe_keys,
                residual_filter: None,
                probe_schema,
                output_schema,
                output_projection,
                ..
            } => {
                let (key, probe) = single_integer_inner_keys(table, probe_keys, probe_schema)?;
                if output_projection.is_none() && table.right_col_map.is_some() {
                    return None;
                }
                join_tables.push(table);
                let batch = &table.build_batch;
                let map = table.right_col_map.as_deref();
                let build = KeyOrigin::build_columns(
                    probe.and_then(|slot| origins[slot]),
                    key,
                    map.map_or(batch.schema.len(), <[usize]>::len),
                    |slot| {
                        let phys_col = map.map_or(slot, |map| map[slot]);
                        let field = batch.schema.fields.get(phys_col)?;
                        batch.columns.get(phys_col)?;
                        batch.selection.is_none().then_some(BuildColumn {
                            table,
                            phys_col,
                            name: &field.name,
                        })
                    },
                );
                Some(Hop::Probe {
                    probe: probe_schema,
                    projection: output_projection.as_ref(),
                    output: output_schema,
                    build,
                })
            }
            _ => None,
        },
    );
    let Some((_, origins)) = traced else {
        return Ok(FinalAggUniqueBypass::NotEligible);
    };
    let mut seen = vec![false; partial_k];
    let mut build_candidates: Vec<Vec<BuildColumn<'_>>> = vec![Vec::new(); partial_k];
    for origin in origins.into_iter().take(final_group_len).flatten() {
        match origin {
            KeyOrigin::Direct(o) => seen[o] = true,
            KeyOrigin::Build(o, column) => {
                let list = &mut build_candidates[o];
                if !list
                    .iter()
                    .any(|c| std::ptr::eq(c.table, column.table) && c.phys_col == column.phys_col)
                {
                    list.push(column);
                }
            }
        }
    }
    for o in 0..partial_k {
        if !seen[o] && build_candidates[o].is_empty() {
            return Ok(FinalAggUniqueBypass::NotEligible);
        }
    }
    // Verify integer join-key uniqueness only after confirming output lineage covers all keys.
    join_tables.sort_unstable_by_key(|t| t.build_batch.num_rows);
    for t in join_tables {
        if t.unique_integer_key_col().is_none() {
            return Ok(FinalAggUniqueBypass::NotEligible);
        }
    }
    if seen.iter().all(|&present| present) {
        return Ok(FinalAggUniqueBypass::Direct);
    }
    let t0 = Instant::now();
    let mut proved_cols = Vec::new();
    let mut checked_any = false;
    let mut last_fail = BuildColUniqueCheck::Unsupported;
    for o in 0..partial_k {
        if seen[o] {
            continue;
        }
        let mut proved = false;
        for &BuildColumn {
            table,
            phys_col,
            name,
        } in &build_candidates[o]
        {
            let gathered;
            let col = if table.has_tuple_store() {
                let within_budget = ctx.memory_pool.as_ref().is_none_or(|p| {
                    !p.is_bounded()
                        || table.build_batch.num_rows.saturating_mul(16) <= p.available_bytes() / 2
                });
                let Some(v) = within_budget
                    .then(|| table.gather_tuple_store_column(phys_col))
                    .flatten()
                else {
                    continue;
                };
                gathered = v;
                &gathered
            } else {
                &table.build_batch.columns[phys_col]
            };
            let status = verify_build_column_unique(col, table.build_batch.num_rows, ctx)?;
            checked_any = true;
            if status == BuildColUniqueCheck::Unique {
                proved_cols.push((name.to_string(), table.build_batch.num_rows));
                proved = true;
                break;
            }
            if status != BuildColUniqueCheck::Unsupported
                || last_fail == BuildColUniqueCheck::Unsupported
            {
                last_fail = status;
            }
        }
        if !proved {
            let check_ms = t0.elapsed().as_secs_f64() * 1000.0;
            if !checked_any {
                return Ok(FinalAggUniqueBypass::NotEligible);
            }
            return Ok(FinalAggUniqueBypass::BuildColFallback {
                reason: last_fail.fallback_reason(),
                check_ms,
            });
        }
    }
    let check_ms = t0.elapsed().as_secs_f64() * 1000.0;
    Ok(FinalAggUniqueBypass::BuildColProved {
        cols: proved_cols,
        check_ms,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BuildColUniqueCheck {
    Unique,
    Duplicate,
    MultipleNulls,
    Unsupported,
}

impl BuildColUniqueCheck {
    fn fallback_reason(self) -> &'static str {
        match self {
            Self::Unique => "proved",
            Self::Duplicate => "duplicate",
            Self::MultipleNulls => "nulls>1",
            Self::Unsupported => "unsupported",
        }
    }
}

const BUILD_UNIQUE_PREFIX_ROWS: usize = 4096;
const ABORT_NONE: u8 = 0;
const ABORT_DUP: u8 = 1;
const ABORT_NULLS: u8 = 2;
const ABORT_CANCEL: u8 = 3;

#[inline(always)]
fn mix_u64(x: u64) -> u64 {
    goose_ir::hash::hash_u64(x)
}

/// Verifies whether every active row in a materialized build column (`0..num_rows`) has a
/// distinct SQL value (with at most one NULL). Uses a cheap prefix check to reject
/// low-cardinality columns in microseconds, then a parallel two-phase partitioned hash check
/// bounded by `ctx.memory_pool`.
pub fn verify_build_column_unique(
    col: &Vector,
    num_rows: usize,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BuildColUniqueCheck, ExecError> {
    if !goose_ir::properties::is_substitutable_eq_type(&col.data_type()) {
        return Ok(BuildColUniqueCheck::Unsupported);
    }
    if num_rows <= 1 {
        return Ok(BuildColUniqueCheck::Unique);
    }
    match col {
        Vector::Constant(cv) => {
            if cv.value().is_null() {
                Ok(BuildColUniqueCheck::MultipleNulls)
            } else {
                Ok(BuildColUniqueCheck::Duplicate)
            }
        }
        Vector::Dictionary(dict) => verify_dictionary_unique(col, dict, num_rows, ctx),
        Vector::Flat(flat) => verify_flat_unique(flat, num_rows, ctx),
    }
}

fn verify_dictionary_unique(
    col: &Vector,
    dict: &goose_vector::DictionaryVector,
    num_rows: usize,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BuildColUniqueCheck, ExecError> {
    let dict_len = dict.values.len();
    if dict_len == 0 {
        return Ok(BuildColUniqueCheck::MultipleNulls);
    }
    let words = dict_len.div_ceil(64);
    let mut reservation = MemoryReservation::new(ctx.memory_pool.clone(), "UniqueBuildColCheck");
    if reservation
        .try_grow(words.saturating_mul(size_of::<u64>()))
        .is_err()
    {
        return Ok(BuildColUniqueCheck::Unsupported);
    }
    let mut seen = vec![0u64; words];
    let mut nulls = 0usize;
    let indices = dict.indices.as_slice();
    for (row, &idx) in indices.iter().take(num_rows).enumerate() {
        if row & 4095 == 0 {
            ctx.check_cancelled()?;
        }
        let is_null = dict.nulls.as_ref().is_some_and(|bm| !bm.is_set(row))
            || dict.values.is_null(idx as usize);
        if is_null {
            nulls += 1;
            if nulls > 1 {
                return Ok(BuildColUniqueCheck::MultipleNulls);
            }
            continue;
        }
        let i = idx as usize;
        let mask = 1u64 << (i & 63);
        let word = &mut seen[i >> 6];
        if *word & mask != 0 {
            return Ok(BuildColUniqueCheck::Duplicate);
        }
        *word |= mask;
    }
    drop(seen);
    drop(reservation);
    // All dictionary indices are unique, but distinct dictionary entries may hold equal values.
    // Materialize flat and verify values directly.
    let flat = col.to_flat();
    verify_flat_unique(&flat, num_rows, ctx)
}

fn verify_flat_unique(
    flat: &goose_vector::FlatVector,
    num_rows: usize,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BuildColUniqueCheck, ExecError> {
    use goose_vector::FlatVector::*;
    match flat {
        Utf8 {
            views,
            buffers,
            nulls,
            ..
        } => verify_view_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| goose_ir::hash::hash_bytes(views[r].as_bytes(buffers)),
            |a, b| views[a].eq_view(&views[b], buffers, buffers),
            ctx,
        ),
        Binary {
            views,
            buffers,
            nulls,
        } => verify_view_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| goose_ir::hash::hash_bytes(views[r].0.as_bytes(buffers)),
            |a, b| views[a].0.eq_view(&views[b].0, buffers, buffers),
            ctx,
        ),
        Int32 { values, nulls } | Date32 { values, nulls } => verify_int_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| values.as_slice()[r] as i64 as u64,
            ctx,
        ),
        Int64 { values, nulls } | TimestampMicros { values, nulls } => verify_int_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| values.as_slice()[r] as u64,
            ctx,
        ),
        UInt32 { values, nulls } => verify_int_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| u64::from(values.as_slice()[r]),
            ctx,
        ),
        UInt64 { values, nulls } => {
            verify_int_slice_unique(num_rows, nulls.as_ref(), |r| values.as_slice()[r], ctx)
        }
        Int16 { values, nulls } => verify_int_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| values.as_slice()[r] as i64 as u64,
            ctx,
        ),
        UInt16 { values, nulls } => verify_int_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| u64::from(values.as_slice()[r]),
            ctx,
        ),
        Int8 { values, nulls } => verify_int_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| values.as_slice()[r] as i64 as u64,
            ctx,
        ),
        UInt8 { values, nulls } => verify_int_slice_unique(
            num_rows,
            nulls.as_ref(),
            |r| u64::from(values.as_slice()[r]),
            ctx,
        ),
        _ => Ok(BuildColUniqueCheck::Unsupported),
    }
}

pub fn verify_view_slice_unique<HashRow, EqRow>(
    num_rows: usize,
    nulls: Option<&goose_vector::Bitmap>,
    hash_row: HashRow,
    eq_rows: EqRow,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BuildColUniqueCheck, ExecError>
where
    HashRow: Fn(usize) -> u64 + Sync,
    EqRow: Fn(usize, usize) -> bool + Sync,
{
    // Row IDs are stored as `u32` and `row + 1` marks an occupied slot, so every
    // row and its successor must fit without wrapping to the empty marker.
    if num_rows >= u32::MAX as usize {
        return Ok(BuildColUniqueCheck::Unsupported);
    }

    // 1. Cheap single-thread prefix check rejects non-unique columns in microseconds.
    let prefix = num_rows.min(BUILD_UNIQUE_PREFIX_ROWS);
    let prefix_cap = (prefix * 2).next_power_of_two().max(64);
    let prefix_mask = prefix_cap - 1;
    let mut prefix_table: Vec<(u64, u32)> = vec![(0, 0); prefix_cap];
    let mut prefix_nulls = 0usize;
    for r in 0..prefix {
        if nulls.is_some_and(|bm| !bm.is_set(r)) {
            prefix_nulls += 1;
            if prefix_nulls > 1 {
                return Ok(BuildColUniqueCheck::MultipleNulls);
            }
            continue;
        }
        let h = hash_row(r);
        let mut slot = (h as usize) & prefix_mask;
        loop {
            let (sh, sr) = prefix_table[slot];
            if sr == 0 {
                prefix_table[slot] = (h, (r + 1) as u32);
                break;
            }
            if sh == h && eq_rows(r, (sr - 1) as usize) {
                return Ok(BuildColUniqueCheck::Duplicate);
            }
            slot = (slot + 1) & prefix_mask;
        }
    }
    if num_rows <= BUILD_UNIQUE_PREFIX_ROWS {
        return Ok(BuildColUniqueCheck::Unique);
    }
    drop(prefix_table);

    // 2. Parallel two-phase partitioned hash check (L2-resident per partition).
    let drivers = crate::pool::MorselThreadPool::effective_workers(
        num_rows,
        64 * 1024,
        ctx.config.num_drivers,
    );
    let num_parts = (drivers * 4).next_power_of_two().clamp(16, 128);
    let part_shift = 64 - num_parts.trailing_zeros();

    let est_part_cap = ((num_rows / num_parts).saturating_add(64) * 2).next_power_of_two();
    let needed_bytes = num_rows
        .saturating_mul(size_of::<(u64, u32)>())
        .saturating_add(
            drivers
                .saturating_mul(est_part_cap)
                .saturating_mul(size_of::<(u64, u32)>()),
        );
    let mut reservation = MemoryReservation::new(ctx.memory_pool.clone(), "UniqueBuildColCheck");
    if reservation.try_grow(needed_bytes).is_err() {
        return Ok(BuildColUniqueCheck::Unsupported);
    }

    let abort = AtomicU8::new(ABORT_NONE);
    let pool = crate::pool::MorselThreadPool::current();
    let chunk = num_rows.div_ceil(drivers);
    type ViewBuckets = Vec<Vec<(u64, u32)>>;
    let phase1: Vec<(ViewBuckets, usize)> = pool.map(drivers, drivers, |w| {
        let start = w * chunk;
        let end = (start + chunk).min(num_rows);
        let per_part = (end.saturating_sub(start) / num_parts).saturating_add(8);
        let mut buckets: Vec<Vec<(u64, u32)>> = (0..num_parts)
            .map(|_| Vec::with_capacity(per_part))
            .collect();
        let mut local_nulls = 0usize;
        for r in start..end {
            if r & 4095 == 0 {
                if abort.load(Ordering::Relaxed) != ABORT_NONE {
                    break;
                }
                if ctx.check_cancelled().is_err() {
                    abort.store(ABORT_CANCEL, Ordering::Relaxed);
                    break;
                }
            }
            if nulls.is_some_and(|bm| !bm.is_set(r)) {
                local_nulls += 1;
                if local_nulls > 1 {
                    abort.store(ABORT_NULLS, Ordering::Relaxed);
                    break;
                }
                continue;
            }
            let h = hash_row(r);
            let p = (h >> part_shift) as usize;
            buckets[p].push((h, r as u32));
        }
        (buckets, local_nulls)
    });
    ctx.check_cancelled()?;
    let total_nulls: usize = phase1.iter().map(|(_, n)| *n).sum();
    if abort.load(Ordering::Relaxed) == ABORT_NULLS || total_nulls > 1 {
        return Ok(BuildColUniqueCheck::MultipleNulls);
    }

    pool.map(num_parts, drivers, |p| {
        if abort.load(Ordering::Relaxed) != ABORT_NONE {
            return;
        }
        let count: usize = phase1.iter().map(|(b, _)| b[p].len()).sum();
        if count <= 1 {
            return;
        }
        let cap = (count * 2).next_power_of_two().max(64);
        let mask = cap - 1;
        let mut table: Vec<(u64, u32)> = vec![(0, 0); cap];
        let mut checked = 0usize;
        for (buckets, _) in &phase1 {
            for &(h, r) in &buckets[p] {
                if checked & 4095 == 0 {
                    if abort.load(Ordering::Relaxed) != ABORT_NONE {
                        return;
                    }
                    if ctx.check_cancelled().is_err() {
                        abort.store(ABORT_CANCEL, Ordering::Relaxed);
                        return;
                    }
                }
                checked += 1;
                let mut slot = (h as usize) & mask;
                loop {
                    let (sh, sr) = table[slot];
                    if sr == 0 {
                        table[slot] = (h, r + 1);
                        break;
                    }
                    if sh == h && eq_rows(r as usize, (sr - 1) as usize) {
                        abort.store(ABORT_DUP, Ordering::Relaxed);
                        return;
                    }
                    slot = (slot + 1) & mask;
                }
            }
        }
    });
    ctx.check_cancelled()?;
    match abort.load(Ordering::Relaxed) {
        ABORT_DUP => Ok(BuildColUniqueCheck::Duplicate),
        ABORT_NULLS => Ok(BuildColUniqueCheck::MultipleNulls),
        _ => Ok(BuildColUniqueCheck::Unique),
    }
}

fn verify_int_slice_unique<Val>(
    num_rows: usize,
    nulls: Option<&goose_vector::Bitmap>,
    val_at: Val,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BuildColUniqueCheck, ExecError>
where
    Val: Fn(usize) -> u64 + Sync,
{
    // 1. Cheap single-thread prefix check.
    let prefix = num_rows.min(BUILD_UNIQUE_PREFIX_ROWS);
    let prefix_cap = (prefix * 2).next_power_of_two().max(64);
    let prefix_mask = prefix_cap - 1;
    let mut prefix_vals = vec![0u64; prefix_cap];
    let mut prefix_used = vec![0u8; prefix_cap];
    let mut prefix_nulls = 0usize;
    for r in 0..prefix {
        if nulls.is_some_and(|bm| !bm.is_set(r)) {
            prefix_nulls += 1;
            if prefix_nulls > 1 {
                return Ok(BuildColUniqueCheck::MultipleNulls);
            }
            continue;
        }
        let v = val_at(r);
        let mut slot = (mix_u64(v) as usize) & prefix_mask;
        loop {
            if prefix_used[slot] == 0 {
                prefix_used[slot] = 1;
                prefix_vals[slot] = v;
                break;
            }
            if prefix_vals[slot] == v {
                return Ok(BuildColUniqueCheck::Duplicate);
            }
            slot = (slot + 1) & prefix_mask;
        }
    }
    if num_rows <= BUILD_UNIQUE_PREFIX_ROWS {
        return Ok(BuildColUniqueCheck::Unique);
    }
    drop(prefix_vals);
    drop(prefix_used);

    // 2. Parallel two-phase partitioned hash check.
    let drivers = crate::pool::MorselThreadPool::effective_workers(
        num_rows,
        64 * 1024,
        ctx.config.num_drivers,
    );
    let num_parts = (drivers * 4).next_power_of_two().clamp(16, 128);
    let part_shift = 64 - num_parts.trailing_zeros();

    let est_part_cap = ((num_rows / num_parts).saturating_add(64) * 2).next_power_of_two();
    let needed_bytes = num_rows
        .saturating_mul(size_of::<u64>())
        .saturating_add(drivers.saturating_mul(est_part_cap).saturating_mul(9));
    let mut reservation = MemoryReservation::new(ctx.memory_pool.clone(), "UniqueBuildColCheck");
    if reservation.try_grow(needed_bytes).is_err() {
        return Ok(BuildColUniqueCheck::Unsupported);
    }

    let abort = AtomicU8::new(ABORT_NONE);
    let pool = crate::pool::MorselThreadPool::current();
    let chunk = num_rows.div_ceil(drivers);
    let phase1: Vec<(Vec<Vec<u64>>, usize)> = pool.map(drivers, drivers, |w| {
        let start = w * chunk;
        let end = (start + chunk).min(num_rows);
        let per_part = (end.saturating_sub(start) / num_parts).saturating_add(8);
        let mut buckets: Vec<Vec<u64>> = (0..num_parts)
            .map(|_| Vec::with_capacity(per_part))
            .collect();
        let mut local_nulls = 0usize;
        for r in start..end {
            if r & 4095 == 0 {
                if abort.load(Ordering::Relaxed) != ABORT_NONE {
                    break;
                }
                if ctx.check_cancelled().is_err() {
                    abort.store(ABORT_CANCEL, Ordering::Relaxed);
                    break;
                }
            }
            if nulls.is_some_and(|bm| !bm.is_set(r)) {
                local_nulls += 1;
                if local_nulls > 1 {
                    abort.store(ABORT_NULLS, Ordering::Relaxed);
                    break;
                }
                continue;
            }
            let v = val_at(r);
            let p = (mix_u64(v) >> part_shift) as usize;
            buckets[p].push(v);
        }
        (buckets, local_nulls)
    });
    ctx.check_cancelled()?;
    let total_nulls: usize = phase1.iter().map(|(_, n)| *n).sum();
    if abort.load(Ordering::Relaxed) == ABORT_NULLS || total_nulls > 1 {
        return Ok(BuildColUniqueCheck::MultipleNulls);
    }

    pool.map(num_parts, drivers, |p| {
        if abort.load(Ordering::Relaxed) != ABORT_NONE {
            return;
        }
        let count: usize = phase1.iter().map(|(b, _)| b[p].len()).sum();
        if count <= 1 {
            return;
        }
        let cap = (count * 2).next_power_of_two().max(64);
        let mask = cap - 1;
        let mut vals = vec![0u64; cap];
        let mut used = vec![0u8; cap];
        let mut checked = 0usize;
        for (buckets, _) in &phase1 {
            for &v in &buckets[p] {
                if checked & 4095 == 0 {
                    if abort.load(Ordering::Relaxed) != ABORT_NONE {
                        return;
                    }
                    if ctx.check_cancelled().is_err() {
                        abort.store(ABORT_CANCEL, Ordering::Relaxed);
                        return;
                    }
                }
                checked += 1;
                let mut slot = (mix_u64(v) as usize) & mask;
                loop {
                    if used[slot] == 0 {
                        used[slot] = 1;
                        vals[slot] = v;
                        break;
                    }
                    if vals[slot] == v {
                        abort.store(ABORT_DUP, Ordering::Relaxed);
                        return;
                    }
                    slot = (slot + 1) & mask;
                }
            }
        }
    });
    ctx.check_cancelled()?;
    match abort.load(Ordering::Relaxed) {
        ABORT_DUP => Ok(BuildColUniqueCheck::Duplicate),
        ABORT_NULLS => Ok(BuildColUniqueCheck::MultipleNulls),
        _ => Ok(BuildColUniqueCheck::Unique),
    }
}
