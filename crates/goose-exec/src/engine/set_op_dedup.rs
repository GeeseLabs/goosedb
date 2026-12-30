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

//! Fused deduplicating probe step for SQL `INTERSECT` and `EXCEPT` (`DISTINCT`).
//!
//! Recognizes `HashAgg(Single, group_by = all join keys, aggs = [])` directly over a
//! residual-free null-safe `LeftSemi` or `LeftAnti` `HashJoin` and deduplicates surviving
//! probe rows inline during the parallel probe phase, avoiding a separate global
//! deduplicating hash aggregate and intermediate materialization.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_ir::GlobalContext;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use parking_lot::Mutex;

use crate::ProfileHashAggMode as AggProfile;
use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;
use crate::config::FastPath;
use crate::engine::ExecutionContext;
use crate::engine::grouping::bare_column_index;
use crate::engine::pipeline::decompose::plan_is_volatile_or_oneshot;
use crate::engine::pipeline::join_build::BuiltJoin;
use crate::engine::pipeline::join_build::build_one_join;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::hash_join::JoinProbeScratch;
use crate::planner::BuildSide;
use crate::planner::PhysicalPlan;
use crate::planner::cardinality::plan_base_rows;
use crate::primitives::open_addr::LoadFactor;
use crate::primitives::open_addr::grow_slots;
use crate::primitives::open_addr::mix_key;
use crate::primitives::open_addr::probe_slot;

const OVERFLOW_SHARDS: usize = 256;

fn is_exact_setop_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date32
            | DataType::TimestampMicros
            | DataType::Boolean
            | DataType::Utf8
            | DataType::Binary
            | DataType::Decimal(..)
    )
}

fn is_existence_int_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int32 | DataType::Date32 | DataType::Int64 | DataType::TimestampMicros
    )
}

#[derive(Default)]
struct OverflowShard {
    slots: Vec<i64>,
    len: usize,
    // Zero marks a vacancy, but is also a valid EXCEPT key.
    has_zero: bool,
}

impl OverflowShard {
    #[inline(always)]
    fn insert(
        &mut self,
        key: i64,
        reservation: &Mutex<MemoryReservation>,
    ) -> exn::Result<bool, ExecError> {
        if key == 0 {
            return Ok(!std::mem::replace(&mut self.has_zero, true));
        }
        let hash = mix_key(key as u64);
        let mut pos = 0;
        if !self.slots.is_empty() {
            pos = probe_slot(&self.slots, hash, |v| v == 0 || v == key);
            if self.slots[pos] == key {
                return Ok(false);
            }
        }
        if self.len >= LoadFactor::SevenEighths.limit(self.slots.len()) {
            grow_slots(
                &mut self.slots,
                4,
                0,
                |v| v == 0,
                |v| mix_key(v as u64),
                Some(&mut reservation.lock()),
            )?;
            pos = probe_slot(&self.slots, hash, |v| v == 0);
        }
        self.slots[pos] = key;
        self.len += 1;
        Ok(true)
    }
}

struct ShardedI64Set {
    shards: Box<[Mutex<OverflowShard>]>,
    reservation: Mutex<MemoryReservation>,
}

impl ShardedI64Set {
    fn new(pool: Option<Arc<MemoryPool>>) -> Self {
        let shards = (0..OVERFLOW_SHARDS)
            .map(|_| Mutex::new(OverflowShard::default()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            shards,
            reservation: Mutex::new(MemoryReservation::new(pool, "SetOpDedupOverflow")),
        }
    }

    fn insert_batch(
        &self,
        candidates: &[(u32, i64)],
        out_bits: &mut MutableBitmap,
    ) -> exn::Result<usize, ExecError> {
        let mut buckets: [Vec<(u32, i64)>; OVERFLOW_SHARDS] = std::array::from_fn(|_| Vec::new());
        for &(row, val) in candidates {
            // Leave the low bits independent for probing within each shard.
            let shard = (mix_key(val as u64) >> (64 - OVERFLOW_SHARDS.ilog2())) as usize;
            buckets[shard].push((row, val));
        }
        let mut kept = 0usize;
        for (shard_idx, entries) in buckets.iter().enumerate() {
            if entries.is_empty() {
                continue;
            }
            let mut shard = self.shards[shard_idx].lock();
            for &(row, val) in entries {
                if shard.insert(val, &self.reservation)? {
                    out_bits.set(row as usize);
                    kept += 1;
                }
            }
        }
        Ok(kept)
    }
}

pub(crate) struct MatchedPlan<'a> {
    agg_plan: &'a PhysicalPlan,
    join_plan: &'a PhysicalPlan,
    pub(crate) left: &'a PhysicalPlan,
    join_type: JoinType,
    key_slots: Vec<usize>,
    out_left_slots: Vec<usize>,
    identity_output: bool,
    agg_schema: Arc<Schema>,
}

impl<'a> MatchedPlan<'a> {
    pub(crate) fn match_plan(plan: &'a PhysicalPlan, ctx: &ExecutionContext<'_>) -> Option<Self> {
        let PhysicalPlan::HashAgg {
            input,
            group_exprs,
            aggr_exprs,
            mode: HashAggMode::Single,
            default_groups,
            schema: agg_schema,
            ..
        } = plan
        else {
            return None;
        };
        if !aggr_exprs.is_empty() || !default_groups.is_empty() || group_exprs.is_empty() {
            return None;
        }
        let PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left,
            right,
            join_type: join_type @ (JoinType::LeftSemi | JoinType::LeftAnti),
            on,
            null_equals_null,
            filter: None,
            schema: join_schema,
            output_projection,
        } = input.as_ref()
        else {
            return None;
        };
        if on.is_empty()
            || null_equals_null.len() != on.len()
            || !null_equals_null.iter().all(|&flag| flag)
        {
            return None;
        }
        if let Some((_, r_idxs)) = output_projection
            && !r_idxs.is_empty()
        {
            return None;
        }

        let left_schema = left.schema();
        let mut out_left_slots = Vec::with_capacity(group_exprs.len());
        let mut out_seen = HashSet::with_capacity(group_exprs.len());
        for expr in group_exprs {
            let join_slot = bare_column_index(expr, join_schema)?;
            let left_slot = match output_projection {
                Some((l_idxs, _)) => *l_idxs.get(join_slot)?,
                None => join_slot,
            };
            if left_slot >= left_schema.len() || !out_seen.insert(left_slot) {
                return None;
            }
            if !is_exact_setop_type(&left_schema.field(left_slot).data_type) {
                return None;
            }
            out_left_slots.push(left_slot);
        }

        let mut key_slots = Vec::with_capacity(on.len());
        let mut key_seen = HashSet::with_capacity(on.len());
        for (l_key, _) in on {
            let slot = bare_column_index(l_key, &left_schema)?;
            if !key_seen.insert(slot) {
                return None;
            }
            key_slots.push(slot);
        }
        if key_slots.len() != out_left_slots.len()
            || !out_left_slots.iter().all(|slot| key_seen.contains(slot))
        {
            return None;
        }

        if *join_type == JoinType::LeftAnti && key_slots.len() != 1 {
            return None;
        }
        if key_slots.len() == 1 {
            // A single integer build key becomes an existence bitset whose layout follows the
            // build key type; the fused probe reads the left key as the same integer domain.
            let l_dt = &left_schema.field(key_slots[0]).data_type;
            let r_dt = on[0].1.data_type(&right.schema()).ok()?;
            let int_key = is_existence_int_type(l_dt)
                && (r_dt == *l_dt
                    || matches!(
                        (l_dt, &r_dt),
                        (DataType::Int32, DataType::Int64) | (DataType::Int64, DataType::Int32)
                    ));
            if !int_key && (*join_type == JoinType::LeftAnti || is_existence_int_type(&r_dt)) {
                return None;
            }
        }

        // Guard against tight bounded memory pools when Grace spill is armed so we
        // never scan the build side twice or risk unrecoverable overflow OOM.
        if ctx.spill_runtime.is_some()
            && let Some(pool) = ctx.memory_pool.as_ref().filter(|p| p.is_bounded())
        {
            let avail = pool.available_bytes();
            let right_schema = right.schema();
            let right_est = plan_base_rows(right, ctx.catalog).map(|rows| {
                (rows as usize).saturating_mul(right_schema.nominal_row_bytes().max(8))
            });
            // A build that spills runs twice, so it needs an estimate and a repeatable input.
            if right_est.is_none_or(|bytes| bytes > avail / 2) || plan_is_volatile_or_oneshot(right)
            {
                return None;
            }
            // The anti overflow set cannot spill, so it must fit every distinct left key.
            if *join_type == JoinType::LeftAnti
                && plan_base_rows(left, ctx.catalog)
                    .is_none_or(|rows| (rows as usize).saturating_mul(16) > avail / 4)
            {
                return None;
            }
        }

        let identity_output = out_left_slots.len() == left_schema.len()
            && out_left_slots
                .iter()
                .enumerate()
                .all(|(i, &slot)| slot == i);

        Some(Self {
            agg_plan: plan,
            join_plan: input.as_ref(),
            left: left.as_ref(),
            join_type: *join_type,
            key_slots,
            out_left_slots,
            identity_output,
            agg_schema: Arc::new(agg_schema.clone()),
        })
    }
}

enum State {
    Empty,
    /// Exact integer domain of the build keys. A semi join claims a set bit by clearing it; an
    /// anti join claims a clear bit by setting it and sends keys outside the domain to
    /// `overflow`.
    Bitset {
        key_slot: usize,
        min: i64,
        span: u64,
        words: Vec<AtomicU64>,
        null_pending: AtomicBool,
        overflow: OnceLock<ShardedI64Set>,
        _reservation: MemoryReservation,
    },
    SemiLookup {
        table: Arc<HashJoinTable>,
        key_slots: Vec<usize>,
        claimed_build: Vec<AtomicU64>,
        _reservation: MemoryReservation,
    },
    AntiLookupInt {
        table: Arc<HashJoinTable>,
        key_slot: usize,
        null_pending: AtomicBool,
        overflow: ShardedI64Set,
    },
}

pub struct SetOpDedup {
    state: State,
    join_type: JoinType,
    out_left_slots: Vec<usize>,
    identity_output: bool,
    agg_schema: Arc<Schema>,
    host: Arc<GlobalContext>,
    pool: Option<Arc<MemoryPool>>,
    pub(crate) join_metrics: Arc<OperatorMetrics>,
    pub(crate) agg_metrics: Arc<OperatorMetrics>,
    right_profile: ExecutionProfileNode,
}

impl SetOpDedup {
    pub(crate) fn try_build<'a>(
        plan: &'a PhysicalPlan,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<Option<(&'a PhysicalPlan, Self)>, ExecError> {
        if !ctx.config.fast_paths.enabled(FastPath::JoinSetOpDedup) {
            return Ok(None);
        }
        let Some(matched) = MatchedPlan::match_plan(plan, ctx) else {
            return Ok(None);
        };
        let built = build_one_join(
            matched.join_plan,
            &Default::default(),
            None,
            None,
            Vec::new(),
            true,
            ctx,
        )?;
        let BuiltJoin::Full {
            table,
            right_profile,
            ..
        } = built
        else {
            return Ok(None);
        };

        let join_metrics = Arc::clone(&table.metrics);
        let agg_metrics = OperatorMetrics::new_arc();
        ctx.register_flow_plan(matched.agg_plan, &agg_metrics);

        let key_slot = matched.key_slots[0];
        let index = table.index.as_ref();
        let state = if index.is_none_or(|index| index.is_empty_storage()) {
            if matched.join_type == JoinType::LeftSemi {
                State::Empty
            } else {
                // Nothing to subtract: dedup every left key through an empty domain.
                State::Bitset {
                    key_slot,
                    min: 0,
                    span: 0,
                    words: vec![AtomicU64::new(0)],
                    null_pending: AtomicBool::new(true),
                    overflow: OnceLock::new(),
                    _reservation: MemoryReservation::new(None, "SetOpDedupBitset"),
                }
            }
        } else if let Some(index) = index
            && (index.is_null_only() || index.int_bitset_words().is_some())
        {
            // A NULL row survives a semi join only when the build holds NULL, and an anti
            // join only when it does not.
            let (min, span, words, null_matches) = match index.int_bitset_words() {
                Some(view) => (
                    view.min,
                    view.span,
                    Some(Arc::clone(view.words)),
                    view.null_matches,
                ),
                None => (0, 0, None, true),
            };
            drop(table);
            let words: Vec<AtomicU64> = match words.map(Arc::try_unwrap) {
                Some(Ok(vec)) => vec.into_iter().map(AtomicU64::new).collect(),
                Some(Err(arc)) => arc.iter().map(|&w| AtomicU64::new(w)).collect(),
                None => vec![AtomicU64::new(0)],
            };
            let mut reservation =
                MemoryReservation::new(ctx.memory_pool.clone(), "SetOpDedupBitset");
            reservation.try_grow(words.len().saturating_mul(std::mem::size_of::<u64>()))?;
            State::Bitset {
                key_slot,
                min,
                span,
                words,
                null_pending: AtomicBool::new(
                    null_matches == (matched.join_type == JoinType::LeftSemi),
                ),
                overflow: OnceLock::new(),
                _reservation: reservation,
            }
        } else if matched.join_type == JoinType::LeftSemi {
            let word_count = index.map_or(0, |index| index.rows()).div_ceil(64);
            let mut reservation =
                MemoryReservation::new(ctx.memory_pool.clone(), "SetOpDedupClaimed");
            reservation.try_grow(word_count.saturating_mul(std::mem::size_of::<u64>()))?;
            State::SemiLookup {
                table,
                key_slots: matched.key_slots,
                claimed_build: (0..word_count).map(|_| AtomicU64::new(0)).collect(),
                _reservation: reservation,
            }
        } else {
            // The flags stay null-safe only when the build key column holds a NULL.
            let build_has_null = index.is_some_and(|index| index.is_null_safe_key(0));
            State::AntiLookupInt {
                table,
                key_slot,
                null_pending: AtomicBool::new(!build_has_null),
                overflow: ShardedI64Set::new(ctx.memory_pool.clone()),
            }
        };

        let host = MemoryPool::resolve_host(ctx.memory_pool.as_ref());
        ctx.config.fast_paths.record(FastPath::JoinSetOpDedup);
        Ok(Some((
            matched.left,
            Self {
                state,
                join_type: matched.join_type,
                out_left_slots: matched.out_left_slots,
                identity_output: matched.identity_output,
                agg_schema: matched.agg_schema,
                host,
                pool: ctx.memory_pool.clone(),
                join_metrics,
                agg_metrics,
                right_profile,
            },
        )))
    }

    pub(crate) fn process_batch(
        &self,
        batch: RowVector,
        scratch: &mut JoinProbeScratch,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        let active_in = batch.active_rows();
        self.join_metrics.add_rows_in(active_in as u64);
        self.join_metrics.add_batches_in(1);
        if active_in == 0 {
            return Ok(None);
        }
        let start_ns = self.host.monotonic_ns();
        let mut out_bits = MutableBitmap::new_all_unset(batch.num_rows);
        let kept = match &self.state {
            State::Empty => 0,
            State::Bitset {
                key_slot,
                min,
                span,
                words,
                null_pending,
                overflow,
                ..
            } => {
                let (min, span) = (*min, *span);
                let mut candidates = Vec::new();
                let mut kept = if self.join_type == JoinType::LeftSemi {
                    scan_int_keys(&batch, *key_slot, null_pending, &mut out_bits, |_, v| {
                        claim_semi_bit(v, min, span, words)
                    })
                } else {
                    scan_int_keys(&batch, *key_slot, null_pending, &mut out_bits, |row, v| {
                        claim_anti_bit(row, v, min, span, words, &mut candidates)
                    })
                };
                if !candidates.is_empty() {
                    let set = overflow.get_or_init(|| ShardedI64Set::new(self.pool.clone()));
                    kept += set.insert_batch(&candidates, &mut out_bits)?;
                }
                kept
            }
            State::SemiLookup {
                table,
                key_slots,
                claimed_build,
                ..
            } => probe_semi_lookup_dedup(
                table,
                &batch,
                key_slots,
                claimed_build,
                scratch,
                &mut out_bits,
            ),
            State::AntiLookupInt {
                table,
                key_slot,
                null_pending,
                overflow,
            } => probe_anti_lookup_int_dedup(
                table,
                &batch,
                *key_slot,
                null_pending,
                overflow,
                scratch,
                &mut out_bits,
            )?,
        };
        let elapsed_ns = self.host.monotonic_ns().saturating_sub(start_ns);
        self.join_metrics.add_wall_ns(elapsed_ns);
        if kept == 0 {
            return Ok(None);
        }
        self.join_metrics.add_rows_out(kept as u64);
        self.join_metrics.add_batches_out(1);
        self.agg_metrics.add_rows_in(kept as u64);
        self.agg_metrics.add_batches_in(1);
        self.agg_metrics.add_rows_out(kept as u64);
        self.agg_metrics.add_batches_out(1);

        let num_rows = batch.num_rows;
        let had_sel = batch.selection.is_some();
        let columns = if self.identity_output {
            batch.columns
        } else {
            self.out_left_slots
                .iter()
                .map(|&slot| batch.columns[slot].clone())
                .collect()
        };
        let mut out = RowVector::new(Arc::clone(&self.agg_schema), columns)
            .map_err(ExecError::from_vector)?;
        if kept < num_rows || had_sel {
            out = out.with_selection(SelectivityVector::from_bitmap(out_bits.freeze()));
        }
        Ok(Some(out))
    }

    pub(crate) fn profile(&self, child: ExecutionProfileNode) -> ExecutionProfileNode {
        let join_node = ExecutionProfileNode {
            kind: Kind::HashJoin,
            rf_meta: RfMeta {
                join_id: self.join_metrics.join_id,
                ..Default::default()
            },
            operator: format!("HashJoinExec ({}, dedup)", self.join_type),
            metrics: self.join_metrics.snapshot(),
            children: vec![child, self.right_profile.clone()],
        };
        ExecutionProfileNode {
            kind: Kind::HashAgg(AggProfile::Single),
            rf_meta: Default::default(),
            operator: "HashAggExec (Single, fused set-op dedup)".into(),
            metrics: self.agg_metrics.snapshot(),
            children: vec![join_node],
        }
    }
}

/// Visits the active rows of the integer key column `key_slot`. A NULL key keeps its row only
/// while `null_pending` is set, so at most one NULL row survives across all drivers; `claim`
/// decides every other row from its row index and key.
fn scan_int_keys(
    batch: &RowVector,
    key_slot: usize,
    null_pending: &AtomicBool,
    out_bits: &mut MutableBitmap,
    mut claim: impl FnMut(usize, i64) -> bool,
) -> usize {
    fn scan<T: Copy + Into<i64>>(
        values: &[T],
        valid: Option<&Bitmap>,
        sel: Option<&SelectivityVector>,
        null_pending: &AtomicBool,
        out_bits: &mut MutableBitmap,
        claim: &mut impl FnMut(usize, i64) -> bool,
    ) -> usize {
        let mut kept = 0usize;
        let mut visit = |row: usize| {
            let keep = if valid.is_none_or(|valid| valid.is_set(row)) {
                claim(row, values[row].into())
            } else {
                null_pending.load(Ordering::Relaxed) && null_pending.swap(false, Ordering::Relaxed)
            };
            if keep {
                out_bits.set(row);
                kept += 1;
            }
        };
        match sel {
            Some(rows) => rows.iter_selected().for_each(&mut visit),
            None => (0..values.len()).for_each(&mut visit),
        }
        kept
    }
    let owned;
    let flat = match &batch.columns[key_slot] {
        Vector::Flat(flat) => flat,
        other => {
            owned = other.to_flat();
            &owned
        }
    };
    let sel = batch.selection.as_ref();
    match flat {
        FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => scan(
            values.as_slice(),
            nulls.as_ref(),
            sel,
            null_pending,
            out_bits,
            &mut claim,
        ),
        FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
            scan(
                values.as_slice(),
                nulls.as_ref(),
                sel,
                null_pending,
                out_bits,
                &mut claim,
            )
        }
        _ => unreachable!("match_plan admits only integer keys for the bitset domain"),
    }
}

#[inline(always)]
fn claim_semi_bit(v: i64, min: i64, span: u64, words: &[AtomicU64]) -> bool {
    let offset = (v as u64).wrapping_sub(min as u64);
    if offset > span {
        return false;
    }
    let word = &words[(offset >> 6) as usize];
    let mask = 1u64 << (offset & 63);
    (word.load(Ordering::Relaxed) & mask) != 0
        && (word.fetch_and(!mask, Ordering::Relaxed) & mask) != 0
}

#[inline(always)]
fn claim_anti_bit(
    row: usize,
    v: i64,
    min: i64,
    span: u64,
    words: &[AtomicU64],
    overflow: &mut Vec<(u32, i64)>,
) -> bool {
    let offset = (v as u64).wrapping_sub(min as u64);
    if offset <= span {
        let word = &words[(offset >> 6) as usize];
        let mask = 1u64 << (offset & 63);
        (word.load(Ordering::Relaxed) & mask) == 0
            && (word.fetch_or(mask, Ordering::Relaxed) & mask) == 0
    } else {
        overflow.push((row as u32, v));
        false
    }
}

#[inline(always)]
fn claim_build_row(br: u32, claimed_build: &[AtomicU64]) -> bool {
    let word = &claimed_build[(br as usize) >> 6];
    let mask = 1u64 << (br & 63);
    (word.load(Ordering::Relaxed) & mask) == 0
        && (word.fetch_or(mask, Ordering::Relaxed) & mask) == 0
}

fn probe_semi_lookup_dedup(
    table: &HashJoinTable,
    batch: &RowVector,
    key_slots: &[usize],
    claimed_build: &[AtomicU64],
    scratch: &mut JoinProbeScratch,
    out_bits: &mut MutableBitmap,
) -> usize {
    let Some(index) = table.index.as_ref() else {
        return 0;
    };
    let flat: Vec<FlatVector> = key_slots
        .iter()
        .map(|&slot| batch.columns[slot].to_flat())
        .collect();
    let probe = index.probe(
        &flat,
        batch.num_rows,
        (&mut scratch.probe_hashes, &mut scratch.packed_wide),
    );
    let mut kept = 0usize;
    let sel = batch.selection.as_ref();
    if let (Some((entries, directory, overflow)), Some((probe_vals, valid))) =
        (index.salted_u64_info(), probe.hashed_u64_slices())
    {
        let mut check_row = |row: usize| {
            if valid.is_some_and(|v| !v.is_set(row)) {
                return;
            }
            if let Some(hit) = crate::operators::hash_join::lookup::find_salted_u64_first(
                probe_vals[row],
                entries,
                directory,
                overflow,
            ) && claim_build_row(hit, claimed_build)
            {
                out_bits.set(row);
                kept += 1;
            }
        };
        match sel {
            Some(rows) => {
                for row in rows.iter_selected() {
                    check_row(row);
                }
            }
            None => {
                for row in 0..batch.num_rows {
                    check_row(row);
                }
            }
        }
        return kept;
    }

    let mut check_row = |row: usize| {
        let mut first_match = None;
        probe.visit(row, |br| {
            first_match = Some(br);
            false
        });
        if let Some(br) = first_match
            && claim_build_row(br, claimed_build)
        {
            out_bits.set(row);
            kept += 1;
        }
    };
    match sel {
        Some(rows) => {
            for row in rows.iter_selected() {
                check_row(row);
            }
        }
        None => {
            for row in 0..batch.num_rows {
                check_row(row);
            }
        }
    }
    kept
}

fn probe_anti_lookup_int_dedup(
    table: &HashJoinTable,
    batch: &RowVector,
    key_slot: usize,
    null_pending: &AtomicBool,
    overflow: &ShardedI64Set,
    scratch: &mut JoinProbeScratch,
    out_bits: &mut MutableBitmap,
) -> exn::Result<usize, ExecError> {
    let flat = batch.columns[key_slot].to_flat();
    let probe = table.index.as_ref().map(|index| {
        index.probe(
            std::slice::from_ref(&flat),
            batch.num_rows,
            (&mut scratch.probe_hashes, &mut scratch.packed_wide),
        )
    });
    let salted_u64 = table.index.as_ref().and_then(|index| {
        let (entries, directory, overflow) = index.salted_u64_info()?;
        let (probe_vals, valid) = probe.as_ref()?.hashed_u64_slices()?;
        Some((entries, directory, overflow, probe_vals, valid))
    });
    let matched = |row: usize| match salted_u64 {
        Some((entries, directory, overflow, probe_vals, probe_valid)) => {
            if probe_valid.is_some_and(|valid| !valid.is_set(row)) {
                return false;
            }
            crate::operators::hash_join::lookup::find_salted_u64_first(
                probe_vals[row],
                entries,
                directory,
                overflow,
            )
            .is_some()
        }
        None => probe.as_ref().is_some_and(|probe| probe.contains(row)),
    };
    // Unmatched keys are deduplicated in the shared overflow set below.
    let mut candidates = Vec::new();
    let mut kept = scan_int_keys(batch, key_slot, null_pending, out_bits, |row, v| {
        if !matched(row) {
            candidates.push((row as u32, v));
        }
        false
    });
    if !candidates.is_empty() {
        kept += overflow.insert_batch(&candidates, out_bits)?;
    }
    Ok(kept)
}
