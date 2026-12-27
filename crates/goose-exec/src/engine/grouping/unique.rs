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

//! Bypass grouped hashing only after checking a whole local join result.
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_ir::JoinType;
use goose_vector::Vector;

use crate::ExecError;
use crate::ExecutionContext;
use crate::HashAggMode;
use crate::PhysicalPlan;
use crate::engine::Expr;
use crate::engine::Schema;
use crate::engine::StreamStep;
use crate::engine::bare_column_index;
use crate::engine::grouping::ScalarValue;
use crate::engine::steps::PipelineSource;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::project::ProjectOp;
use crate::planner::cardinality::key_ndv;
use crate::planner::cardinality::plan_base_rows;
use crate::spill_buffer::BatchStream;

/// A grouped build creates an opportunity for singleton groups, never a uniqueness proof.
fn grouped_build_key(plan: &PhysicalPlan) -> Option<(&PhysicalPlan, String)> {
    fn strip(mut p: &PhysicalPlan) -> &PhysicalPlan {
        while let PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } = p {
            p = input;
        }
        p
    }
    let mut p = strip(plan);
    while let PhysicalPlan::HashJoin {
        left,
        right,
        join_type: JoinType::Inner | JoinType::Left,
        on,
        ..
    } = p
    {
        if let [(probe, _)] = on.as_slice()
            && matches!(strip(right), PhysicalPlan::HashAgg { group_exprs, .. } if !group_exprs.is_empty())
        {
            let slot = bare_column_index(probe, &left.schema())?;
            return crate::planner::filter_lineage::origin(left, slot);
        }
        p = strip(left);
    }
    None
}

pub enum Candidate {
    /// Actual key values must be checked before singleton finalization.
    Check {
        key: usize,
        project: Option<ProjectOp>,
    },
}

/// Cost the optional proof only after identifying a usable group key. For a
/// bounded local final, require spillable collection and a probe pipeline that
/// cannot multiply scan rows. Estimates never establish uniqueness.
pub(super) fn can_collect(
    source: &PipelineSource<'_>,
    steps: &[StreamStep],
    schema: &Schema,
    final_unique_eligible: bool,
    ctx: &ExecutionContext<'_>,
) -> bool {
    let Some(pool) = ctx.memory_pool.as_ref().filter(|p| p.is_bounded()) else {
        return true;
    };
    if !final_unique_eligible || ctx.spill_runtime.is_none() {
        return false;
    }
    let PipelineSource::Table {
        morsels: goose_vector::ScanMorsels::Fixed(ms),
        ..
    } = source
    else {
        return false;
    };
    let rows = ms
        .iter()
        .map(|m| m.estimated_rows().max(1))
        .fold(0usize, usize::saturating_add);
    // Cost all scan rows, including the key copy and optional bitmap,
    // against current headroom. Keep half free for readers and fallback.
    let width = schema.nominal_row_bytes();
    if rows.saturating_mul(width.saturating_add(2 * size_of::<i64>())) > pool.available_bytes() / 2
    {
        return false;
    }
    // The candidate key is an inner probe key of a grouped build. If the
    // proof succeeds, its distinct matches cannot outnumber that build.
    // Use the largest build so aliases need no second lineage walk. Repeated
    // probe keys may exceed this estimate: the collector can spill and the
    // proof then declines. Never use these counts to skip a key check.
    let mut largest = 0;
    for step in steps {
        match step {
            StreamStep::Filter { .. }
            | StreamStep::Project { .. }
            | StreamStep::RuntimeFilter { .. } => {}
            StreamStep::HashJoinProbe { table, .. }
                if table.join_type == JoinType::Inner
                    && table.unique_integer_key_col().is_some() =>
            {
                largest = largest.max(table.build_batch.num_rows);
            }
            _ => return false,
        }
    }
    largest > 0
        && crate::spill_buffer::SpillableBatchBuffer::collection_budget(pool)
            .is_some_and(|limit| rows.min(largest).saturating_mul(width) <= limit)
}

impl Candidate {
    pub(super) fn new(
        plan: &PhysicalPlan,
        aggregates: &[Expr],
        agg: &HashAggExec,
        schema: &Schema,
        ctx: &ExecutionContext<'_>,
    ) -> Option<Self> {
        if ctx.worker_shard.is_some() {
            return None;
        }
        let groups: Vec<_> = agg
            .group_exprs
            .iter()
            .map(|e| bare_column_index(e, schema))
            .collect::<Option<_>>()?;
        if groups
            .iter()
            .any(|&i| !goose_ir::properties::is_substitutable_eq_type(&schema.field(i).data_type))
        {
            return None;
        }
        let (probe_source, column) = grouped_build_key(plan)?;
        // With a hard budget, avoid collecting a dimension that already
        // looks repetitive. An optimistic estimate only enables a full check.
        if ctx
            .memory_pool
            .as_ref()
            .is_some_and(|pool| pool.is_bounded())
            && key_ndv(probe_source, &column, ctx.catalog)?
                < plan_base_rows(probe_source, ctx.catalog)?
        {
            return None;
        }
        let key = groups.into_iter().find(|&i| {
            matches!(schema.field(i).data_type, DataType::Int32 | DataType::Int64)
                && crate::planner::filter_lineage::origin(plan, i).is_some_and(|(source, name)| {
                    std::ptr::eq(probe_source, source) && name == column
                })
        })?;
        let project = match agg.mode {
            HashAggMode::Final
                if agg.can_finalize_unique_partial(schema)
                    && agg.agg_specs.iter().all(|spec| {
                        goose_ir::properties::is_substitutable_eq_type(&spec.output_type)
                    }) =>
            {
                None
            }
            HashAggMode::Single => {
                let mut exprs = agg.group_exprs.clone();
                for a in aggregates {
                    exprs.push(goose_ir::properties::singleton_aggregate_expr(a, schema)?);
                }
                Some(ProjectOp::new_compiled(
                    exprs,
                    schema,
                    agg.output_schema.clone(),
                    OperatorMetrics::new_arc(),
                ))
            }
            _ => return None,
        };
        Some(Self::Check { key, project })
    }

    pub fn proven(
        &self,
        stream: &BatchStream,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<bool, ExecError> {
        let Self::Check { key, .. } = self;
        if stream.has_disk_segments() {
            return Ok(false);
        }
        let n = stream.num_rows();
        let mut reservation =
            MemoryReservation::new(ctx.memory_pool.clone(), "Singleton group proof");
        if reservation
            .try_grow(n.saturating_mul(size_of::<i64>()))
            .is_err()
        {
            return Ok(false);
        }
        let mut values = Vec::with_capacity(n);
        let mut nulls = 0usize;
        stream.visit_batches(ctx.memory_pool.as_ref(), |batch| {
            ctx.check_cancelled()?;
            let col = batch.column(*key);
            if batch.selection.is_none() {
                match col {
                    Vector::Flat(goose_vector::FlatVector::Int64 {
                        values: v,
                        nulls: None,
                    }) => {
                        values.extend_from_slice(v.as_slice());
                        return Ok(());
                    }
                    Vector::Flat(goose_vector::FlatVector::Int32 {
                        values: v,
                        nulls: None,
                    }) => {
                        values.extend(v.as_slice().iter().map(|&v| i64::from(v)));
                        return Ok(());
                    }
                    _ => {}
                }
            }
            for row in batch.active_indices() {
                match col.get_scalar(row) {
                    ScalarValue::Int64(v) => values.push(v),
                    ScalarValue::Int32(v) => values.push(i64::from(v)),
                    ScalarValue::Null(_) => nulls += 1,
                    _ => {}
                }
            }
            Ok(())
        })?;
        ctx.check_cancelled()?;
        if nulls > 1 || values.len() + nulls != n {
            return Ok(false);
        }
        let Some(&first) = values.first() else {
            return Ok(true);
        };
        let (min, max) = values
            .iter()
            .fold((first, first), |(lo, hi), &v| (lo.min(v), hi.max(v)));
        let words = min.abs_diff(max) / 64 + 1;
        // Use at most one word per observed key. Sparse key domains fall back
        // to sorting the existing fixed-width array without extra storage.
        if words <= values.len() as u64
            && reservation
                .try_grow((words as usize).saturating_mul(size_of::<u64>()))
                .is_ok()
        {
            let words = words as usize;
            let mut seen = vec![0u64; words];
            for chunk in values.chunks(4096) {
                ctx.check_cancelled()?;
                for &v in chunk {
                    let bit = min.abs_diff(v);
                    let word = &mut seen[(bit / 64) as usize];
                    let mask = 1u64 << (bit % 64);
                    if *word & mask != 0 {
                        return Ok(false);
                    }
                    *word |= mask;
                }
            }
            return Ok(true);
        }
        values.sort_unstable();
        Ok(values.windows(2).all(|pair| pair[0] != pair[1]))
    }

    pub(super) fn into_project(self) -> Option<ProjectOp> {
        let Self::Check { project, .. } = self;
        project
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BuildColUniqueCheck {
    Unique,
    Duplicate,
    MultipleNulls,
    Unsupported,
}

impl BuildColUniqueCheck {
    pub(super) fn fallback_reason(self) -> &'static str {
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
    let pool = crate::pool::MorselThreadPool::global();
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
    let pool = crate::pool::MorselThreadPool::global();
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
