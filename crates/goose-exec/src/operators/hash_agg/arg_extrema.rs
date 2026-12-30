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

//! Windowed ARG_MIN / ARG_MAX ranking and filtered aggregate update loops.

use std::ops::Range;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::types::OrderedF32;
use goose_ir::types::OrderedF64;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::operators::hash_agg::AggSlot;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::ColumnarAccs;
use crate::operators::hash_agg::filtered::Argument;
use crate::operators::hash_agg::filtered::Value;
#[cfg(feature = "test-utils")]
use crate::operators::hash_agg::filtered::arg_stats;
use crate::operators::hash_agg::filtered::update_decimal_pairs;
use crate::operators::hash_agg::filtered::update_global_value;
use crate::operators::hash_agg::slot::TypedAccCol;

/// Rows ranked per window. Every ARG_MIN / ARG_MAX scratch buffer holds at most
/// one entry per window row, so the scratch has a fixed bound for any batch size
/// and any number of groups. Callers reserve [`arg_scratch_bytes`] for it.
pub const ARG_WINDOW: usize = 1024;

/// Probe steps a window may spend mapping its group IDs before it falls back
/// to row-at-a-time updates. Half-full linear probing averages under two steps.
pub const ARG_PROBE_BUDGET: usize = 8;

/// Whether [`update_with`] ranks `spec` with typed keys when it may allocate
/// ranking scratch.
pub fn ranks(spec: &AggSpec) -> bool {
    matches!(spec.func, AggFunc::ArgMin | AggFunc::ArgMax) && !spec.distinct
}

/// The bytes [`update_with`] allocates to rank the ARG_MIN / ARG_MAX
/// accumulators among `specs` over `rows` input rows: one entry per ranked
/// accumulator, plus the window buffers of [`BatchGroups`] and one winner per
/// window row when `grouped`. A global aggregate keeps its single winner on the
/// stack. Callers that cannot reserve these bytes pass `rank_args = false`,
/// which updates the same accumulators row at a time without any scratch.
pub fn arg_scratch_bytes(specs: &[AggSpec], rows: usize, grouped: bool) -> usize {
    let count = specs.iter().filter(|s| ranks(s)).count();
    if count == 0 || rows == 0 {
        return 0;
    }
    let inputs = count * size_of::<ArgInput<'static>>();
    if !grouped {
        return inputs;
    }
    let window = rows.min(ARG_WINDOW);
    inputs + BatchGroups::bytes(window) + window * size_of::<Option<(usize, usize)>>()
}

/// Input positions of one batch and the table group of each.
#[derive(Clone, Copy)]
pub struct BatchRows<'a> {
    pub n: usize,
    pub gids: Option<&'a [u32]>,
    pub rows: &'a [usize],
}

impl BatchRows<'_> {
    fn row(&self, position: usize) -> usize {
        if self.rows.is_empty() {
            position
        } else {
            self.rows[position]
        }
    }

    pub fn group(&self, position: usize) -> usize {
        self.gids.map_or(0, |gids| gids[position] as usize)
    }
}

/// Dense window-local indexes of the groups one window touches. The buffers
/// are sized once per batch for its largest window and reused by every window.
pub struct BatchGroups {
    /// Open-addressing slots holding window-local groups; u32::MAX when empty.
    probe: Vec<u32>,
    /// Window-local group of each window position.
    pub local: Vec<u32>,
    /// Table group of each window-local group, unless indexed directly.
    pub groups: Vec<u32>,
    /// A table with no more groups than the window indexes them directly.
    pub direct: bool,
    /// The number of window-local groups.
    pub width: usize,
}

impl BatchGroups {
    /// Probe slots for a window of `rows` rows, at load factor <= 1/2.
    fn slots(rows: usize) -> usize {
        (rows * 2).next_power_of_two().max(2)
    }

    /// The bytes [`Self::with_window`] allocates.
    pub fn bytes(window: usize) -> usize {
        (Self::slots(window) + 2 * window) * size_of::<u32>()
    }

    pub fn with_window(window: usize) -> Self {
        Self {
            probe: Vec::with_capacity(Self::slots(window)),
            local: Vec::with_capacity(window),
            groups: Vec::with_capacity(window),
            direct: true,
            width: 0,
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn allocated(&self) -> usize {
        (self.probe.capacity() + self.local.capacity() + self.groups.capacity()) * size_of::<u32>()
    }

    /// The table group of window-local group `local`.
    pub fn group(&self, local: usize) -> usize {
        if self.direct {
            local
        } else {
            self.groups[local] as usize
        }
    }

    /// Maps the group IDs of one window in first-seen order. Returns false
    /// when colliding IDs exhaust the probe budget.
    pub fn map(&mut self, gids: &[u32], table_groups: usize) -> bool {
        self.local.clear();
        self.direct = table_groups <= gids.len();
        if self.direct {
            self.local.extend_from_slice(gids);
            self.width = table_groups;
            return true;
        }
        let slots = Self::slots(gids.len());
        let bits = slots.trailing_zeros();
        self.probe.clear();
        self.probe.resize(slots, u32::MAX);
        self.groups.clear();
        let budget = gids.len() * ARG_PROBE_BUDGET;
        let mut spent = 0;
        for &gid in gids {
            let hash = u64::from(gid).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut at = (hash >> (64 - bits)) as usize;
            loop {
                if spent == budget {
                    #[cfg(feature = "test-utils")]
                    arg_stats::record(|s| s.probes += spent as u64);
                    return false;
                }
                spent += 1;
                match self.probe[at] {
                    u32::MAX => {
                        let index = self.groups.len() as u32;
                        self.probe[at] = index;
                        self.local.push(index);
                        self.groups.push(gid);
                        break;
                    }
                    index if self.groups[index as usize] == gid => {
                        self.local.push(index);
                        break;
                    }
                    _ => at = (at + 1) & (slots - 1),
                }
            }
        }
        #[cfg(feature = "test-utils")]
        arg_stats::record(|s| s.probes += spent as u64);
        self.width = self.groups.len();
        true
    }
}

/// The rows of one window whose ordering key is non-NULL.
pub struct Candidates<'a> {
    batch: BatchRows<'a>,
    window: std::ops::Range<usize>,
    selected: Option<&'a SelectivityVector>,
    /// A NULL literal ordering key admits no row.
    none: bool,
    /// None for a literal key; otherwise the key vector and compacted offsets.
    order: Option<(&'a Vector, Option<&'a [usize]>)>,
    flat_valid: Option<Option<&'a Bitmap>>,
}

impl<'a> Candidates<'a> {
    pub fn new(input: &ArgInput<'a>, batch: BatchRows<'a>, window: std::ops::Range<usize>) -> Self {
        let source = |value: &'a Value| match value {
            Value::Literal(_) => None,
            Value::Column(v) => Some((v, None)),
            Value::Compact { vector, offsets } => Some((vector, Some(offsets.as_slice()))),
        };
        let literal_null = |value: &Value| matches!(value, Value::Literal(v) if v.is_null());
        let order = source(input.order);
        Self {
            batch,
            window,
            selected: input.selected,
            none: literal_null(input.order),
            order,
            flat_valid: match order {
                Some((Vector::Flat(flat), _)) => Some(flat.nulls()),
                _ => None,
            },
        }
    }

    /// The key index of `position`, or None when the row does not qualify.
    /// Dictionary keys index their values.
    #[inline]
    fn index(&self, position: usize) -> Option<usize> {
        let row = self.batch.row(position);
        if self.selected.is_some_and(|mask| !mask.is_selected(row)) {
            return None;
        }
        let Some((order, offsets)) = self.order else {
            return Some(0);
        };
        let at = offsets.map_or(row, |offsets| offsets[row]);
        match self.flat_valid {
            Some(valid) => valid.is_none_or(|bits| bits.is_set(at)).then_some(at),
            None => order.decoded_row(at).map(|row| match row {
                goose_vector::DecodedRow::Flat(_, index) => index,
                goose_vector::DecodedRow::Constant(_) => 0,
            }),
        }
    }
}

/// ARG_MIN / ARG_MAX ordering keys borrowed from one batch. Comparisons agree
/// with `ScalarValue` order, so they match the per-row scalar path exactly.
pub trait RankKeys {
    /// Keeps the first strictly best `(position, key index)` of each
    /// window-local group.
    fn rank(
        &self,
        candidates: &Candidates<'_>,
        groups: Option<&BatchGroups>,
        min: bool,
        best: &mut [Option<(usize, usize)>],
    );

    /// Whether key `index` strictly beats a group's current key. None when the
    /// state holds a different kind of scalar.
    fn beats(&self, index: usize, current: &ScalarValue, min: bool) -> Option<bool>;

    fn scalar(&self, index: usize) -> ScalarValue;

    /// Whether every row has the same key, so a global aggregate keeps the
    /// first candidate of a batch.
    fn is_constant(&self) -> bool;
}

pub struct Keys<T, K, C, M> {
    key: K,
    cmp: C,
    make: M,
    constant: bool,
    _key: std::marker::PhantomData<fn() -> T>,
}

impl<T, K, C, M> RankKeys for Keys<T, K, C, M>
where
    T: Ord,
    K: Fn(usize) -> T,
    C: Fn(usize, &ScalarValue) -> Option<std::cmp::Ordering>,
    M: Fn(usize) -> ScalarValue,
{
    fn rank(
        &self,
        candidates: &Candidates<'_>,
        groups: Option<&BatchGroups>,
        min: bool,
        best: &mut [Option<(usize, usize)>],
    ) {
        if candidates.none {
            return;
        }
        let start = candidates.window.start;
        for position in candidates.window.clone() {
            let Some(index) = candidates.index(position) else {
                continue;
            };
            #[cfg(feature = "test-utils")]
            arg_stats::record(|s| s.ranked_rows += 1);
            let local = groups.map_or(0, |g| g.local[position - start] as usize);
            let slot = &mut best[local];
            let next = (self.key)(index);
            // Strict comparisons keep the first row on ties in both directions.
            if slot.is_none_or(|(_, prev)| {
                let prev = (self.key)(prev);
                if min { next < prev } else { next > prev }
            }) {
                *slot = Some((position, index));
            }
            // A later row ties a constant key, so a global ranking stops here.
            if self.constant && groups.is_none() {
                break;
            }
        }
    }

    fn beats(&self, index: usize, current: &ScalarValue, min: bool) -> Option<bool> {
        (self.cmp)(index, current).map(|order| if min { order.is_lt() } else { order.is_gt() })
    }

    fn scalar(&self, index: usize) -> ScalarValue {
        (self.make)(index)
    }

    fn is_constant(&self) -> bool {
        self.constant
    }
}

/// Passes typed keys to `visit` without boxing them.
pub fn keys<T: Ord, R>(
    key: impl Fn(usize) -> T,
    cmp: impl Fn(usize, &ScalarValue) -> Option<std::cmp::Ordering>,
    make: impl Fn(usize) -> ScalarValue,
    visit: impl FnOnce(&dyn RankKeys) -> R,
) -> R {
    visit(&Keys {
        key,
        cmp,
        make,
        constant: false,
        _key: std::marker::PhantomData,
    })
}

fn constant_keys<R>(value: &ScalarValue, visit: impl FnOnce(&dyn RankKeys) -> R) -> R {
    visit(&Keys {
        key: move |_: usize| value,
        cmp: move |_: usize, s: &ScalarValue| Some(value.cmp(s)),
        make: move |_: usize| value.clone(),
        constant: true,
        _key: std::marker::PhantomData,
    })
}

/// Passes the keys of the base vector of a (possibly dictionary-encoded)
/// ordering key to `visit`. The keys borrow the batch and allocate nothing.
pub fn with_order_keys<R>(order: &Value, visit: impl FnOnce(&dyn RankKeys) -> R) -> R {
    let base = match order {
        Value::Literal(value) => return constant_keys(value, visit),
        Value::Column(vector) | Value::Compact { vector, .. } => vector,
    };
    let flat = match base {
        Vector::Flat(flat) => flat,
        Vector::Dictionary(dict) => dict.values.as_ref(),
        Vector::Constant(c) => return constant_keys(c.value(), visit),
    };
    let make = move |i| flat.get_scalar(i);
    goose_vector::macroweave::splice!(Kind in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Date32, TimestampMicros] {
        match flat {
            #(FlatVector::Kind { values, .. } => keys(
                move |i| values[i],
                move |i, s| match s {
                    ScalarValue::Kind(v) => Some(values[i].cmp(v)),
                    _ => None,
                },
                make,
                visit,
            ),)*
            FlatVector::Decimal128 { values, scale, .. } => keys(
                move |i| values[i],
                move |i, s| match s {
                    ScalarValue::Decimal128(v, _, t) => {
                        Some(goose_ir::decimal::compare(values[i], *scale, *v, *t))
                    }
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Boolean { values, .. } => keys(
                move |i| values.is_set(i),
                move |i, s| match s {
                    ScalarValue::Boolean(v) => Some(values.is_set(i).cmp(v)),
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Float32 { values, .. } => keys(
                move |i| OrderedF32(values[i]),
                move |i, s| match s {
                    ScalarValue::Float32(v) => Some(OrderedF32(values[i]).cmp(&OrderedF32(*v))),
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Float64 { values, .. } => keys(
                move |i| OrderedF64(values[i]),
                move |i, s| match s {
                    ScalarValue::Float64(v) => Some(OrderedF64(values[i]).cmp(&OrderedF64(*v))),
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Utf8 { views, buffers, .. } => keys(
                move |i| views[i].as_str(buffers),
                move |i, s| match s {
                    ScalarValue::Utf8(v) => Some(views[i].as_str(buffers).cmp(v.as_str())),
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Binary { views, buffers, .. } => keys(
                move |i| views[i].0.as_bytes(buffers),
                move |i, s| match s {
                    ScalarValue::Binary(v) => Some(views[i].0.as_bytes(buffers).cmp(v.as_slice())),
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Variant { slices, arena, .. } => keys(
                move |i| slices[i].as_variant(arena.as_slice()),
                move |i, s| match s {
                    ScalarValue::Variant(v) => {
                        Some(slices[i].as_variant(arena.as_slice()).cmp(&v.as_ref()))
                    }
                    _ => None,
                },
                make,
                visit,
            ),
        }
    })
}

/// One ARG_MIN / ARG_MAX accumulator of a batch.
pub struct ArgInput<'a> {
    pub column: usize,
    pub min: bool,
    pub input_type: &'a DataType,
    pub value: &'a Value,
    pub order: &'a Value,
    pub selected: Option<&'a SelectivityVector>,
    /// Accumulators with the same key rank the batch once together.
    pub share: Option<(goose_vector::VectorIdentity, bool)>,
}

impl<'a> ArgInput<'a> {
    pub fn new(
        column: usize,
        spec: &'a AggSpec,
        value: &'a Value,
        order: &'a Value,
        selected: Option<&'a SelectivityVector>,
    ) -> Self {
        let min = spec.func == AggFunc::ArgMin;
        // Accumulators without a filter share one ranking whenever they use
        // the same ordering key vector and direction, because NULL payloads
        // do not disqualify a row.
        let share = match order {
            Value::Column(order) if selected.is_none() => {
                order.storage_identity().map(|id| (id, min))
            }
            _ => None,
        };
        Self {
            column,
            min,
            input_type: &spec.input_type,
            value,
            order,
            selected,
            share,
        }
    }

    /// Orders the accumulators that share a ranking next to each other. Every
    /// other accumulator has a key of its own.
    fn cluster_key(&self) -> (bool, Option<goose_vector::VectorIdentity>, bool, usize) {
        match self.share {
            Some((key, min)) => (false, Some(key), min, 0),
            None => (true, None, false, self.column),
        }
    }

    /// Replaces the state of `group` when the row at `position` strictly beats
    /// it. Only a winner materializes its payload and key, and only a changed
    /// state adjusts the tracked memory.
    fn apply(
        &self,
        col: &mut TypedAccCol,
        keys: &dyn RankKeys,
        group: usize,
        (position, index): (usize, usize),
        batch: BatchRows<'_>,
    ) {
        let TypedAccCol::Fallback(slots) = col else {
            unreachable!("ARG_MIN and ARG_MAX keep row states")
        };
        let typed = match &(**slots)[group] {
            AggSlot::Extended(state) => match state.arg_order() {
                Some(None) => Some(true),
                Some(Some(current)) => keys.beats(index, current, self.min),
                None => None,
            },
            _ => None,
        };
        let row = batch.row(position);
        match typed {
            Some(false) => {}
            Some(true) => slots.update(group, |slot| {
                let AggSlot::Extended(state) = slot else {
                    unreachable!("checked above")
                };
                #[cfg(feature = "test-utils")]
                arg_stats::record(|s| {
                    s.updates += 1;
                    s.scalar_at += 1;
                    s.key_scalars += 1;
                });
                state.set_arg_winner(self.value.scalar_at(row), keys.scalar(index));
            }),
            None => self.add_row(col, group, row),
        }
    }

    /// The scalar path for a state of another scalar kind.
    fn add_row(&self, col: &mut TypedAccCol, group: usize, row: usize) {
        let TypedAccCol::Fallback(slots) = col else {
            unreachable!("ARG_MIN and ARG_MAX keep row states")
        };
        slots.update(group, |slot| match slot {
            AggSlot::Extended(state) => {
                state.add_input(self.value, Some(self.order), row, self.input_type)
            }
            other => other.add_row(
                self.value.scalar_at(row),
                Some(self.order.scalar_at(row)),
                Vec::new(),
            ),
        });
    }

    /// Offers each candidate row in `positions` to its group's state, one at
    /// a time and without scratch. Rows outside the filter are skipped before
    /// their compacted payload or key is read, keys are compared borrowed, and
    /// only a row that beats the state materializes its payload and key.
    fn update_rows(&self, col: &mut TypedAccCol, batch: BatchRows<'_>, positions: Range<usize>) {
        with_order_keys(self.order, |keys| {
            let candidates = Candidates::new(self, batch, positions.clone());
            if candidates.none {
                return;
            }
            for position in positions {
                let Some(index) = candidates.index(position) else {
                    continue;
                };
                #[cfg(feature = "test-utils")]
                arg_stats::record(|s| s.unranked_rows += 1);
                self.apply(col, keys, batch.group(position), (position, index), batch);
                // A later row ties a constant key, so a global state is settled.
                if keys.is_constant() && batch.gids.is_none() {
                    break;
                }
            }
        });
    }
}

/// The runs of sorted `inputs` that share one ranking.
fn clusters<'s>(inputs: &'s [ArgInput<'_>]) -> impl Iterator<Item = Range<usize>> + 's {
    let mut start = 0;
    std::iter::from_fn(move || {
        let lead = inputs.get(start)?;
        let len = match lead.share {
            Some(_) => inputs[start..]
                .iter()
                .take_while(|input| input.share == lead.share)
                .count(),
            None => 1,
        };
        start += len;
        Some(start - len..start)
    })
}

/// Ranks `window` once for the accumulators `members` and offers each
/// window-local group's winner to every member. `best` starts empty.
fn rank_cluster(
    cols: &mut [TypedAccCol],
    members: &[ArgInput<'_>],
    batch: BatchRows<'_>,
    window: Range<usize>,
    groups: Option<&BatchGroups>,
    best: &mut [Option<(usize, usize)>],
) {
    let lead = &members[0];
    with_order_keys(lead.order, |keys| {
        keys.rank(
            &Candidates::new(lead, batch, window),
            groups,
            lead.min,
            best,
        );
        #[cfg(feature = "test-utils")]
        arg_stats::record(|s| {
            s.scans += 1;
            s.shared_scans += (members.len() - 1) as u64;
        });
        for input in members {
            let col = &mut cols[input.column];
            for (local, winner) in best.iter().enumerate() {
                if let Some(winner) = *winner {
                    let group = groups.map_or(0, |g| g.group(local));
                    input.apply(col, keys, group, winner, batch);
                }
            }
        }
    });
}

/// Updates every ARG_MIN / ARG_MAX accumulator of one batch. A global
/// aggregate ranks the batch into one winner on the stack. A grouped one ranks
/// window by window into buffers that [`arg_scratch_bytes`] accounts for.
fn update_arg_extrema(
    cols: &mut [TypedAccCol],
    mut inputs: Vec<ArgInput<'_>>,
    batch: BatchRows<'_>,
) {
    if inputs.is_empty() || batch.n == 0 {
        return;
    }
    // An unstable sort allocates nothing; only shared rankings have equal keys.
    inputs.sort_unstable_by_key(ArgInput::cluster_key);
    #[cfg(feature = "test-utils")]
    let inputs_bytes = inputs.capacity() * size_of::<ArgInput<'_>>();
    let Some(gids) = batch.gids else {
        #[cfg(feature = "test-utils")]
        arg_stats::record(|s| s.scratch_bytes = s.scratch_bytes.max(inputs_bytes as u64));
        for members in clusters(&inputs) {
            rank_cluster(cols, &inputs[members], batch, 0..batch.n, None, &mut [None]);
        }
        return;
    };
    let table_groups = match &cols[inputs[0].column] {
        TypedAccCol::Fallback(slots) => slots.len(),
        _ => unreachable!("ARG_MIN and ARG_MAX keep row states"),
    };
    let window_rows = batch.n.min(ARG_WINDOW);
    let mut groups = BatchGroups::with_window(window_rows);
    let mut best = Vec::with_capacity(window_rows);
    #[cfg(feature = "test-utils")]
    arg_stats::record(|s| {
        let winners = best.capacity() * size_of::<Option<(usize, usize)>>();
        let bytes = (inputs_bytes + groups.allocated() + winners) as u64;
        s.scratch_bytes = s.scratch_bytes.max(bytes);
    });
    for start in (0..batch.n).step_by(ARG_WINDOW) {
        let window = start..(start + ARG_WINDOW).min(batch.n);
        if !groups.map(&gids[window.clone()], table_groups) {
            #[cfg(feature = "test-utils")]
            arg_stats::record(|s| s.probe_fallbacks += 1);
            for input in inputs.iter() {
                input.update_rows(&mut cols[input.column], batch, window.clone());
            }
            continue;
        }
        for members in clusters(&inputs) {
            best.clear();
            best.resize(groups.width, None);
            let members = &inputs[members];
            rank_cluster(
                cols,
                members,
                batch,
                window.clone(),
                Some(&groups),
                &mut best,
            );
        }
    }
}

/// [`update_with`] ranking without a memory pool, as tests do.
#[cfg(feature = "test-utils")]
pub fn update(
    accs: &mut ColumnarAccs,
    n: usize,
    gids: Option<&[u32]>,
    rows: &[usize],
    args: &[Argument],
) {
    update_with(accs, n, gids, rows, args, true);
}

/// Updates the accumulators with one batch. ARG_MIN / ARG_MAX rank the batch
/// with typed keys only when `rank_args` says the caller reserved
/// [`arg_scratch_bytes`]. Otherwise each
/// candidate row is offered to its group's state with borrowed keys, which
/// needs no scratch and materializes only winners.
pub fn update_with(
    accs: &mut ColumnarAccs,
    n: usize,
    gids: Option<&[u32]>,
    rows: &[usize],
    args: &[Argument],
    rank_args: bool,
) {
    let mut matched = Vec::new();
    let mut groups = Vec::new();
    // An empty batch ranks nothing, so it allocates nothing either.
    let rank_args = rank_args && n > 0;
    let mut arg_inputs = if rank_args {
        Vec::with_capacity(accs.specs.iter().filter(|s| ranks(s)).count())
    } else {
        Vec::new()
    };
    let (handled, group_counts) = if let Some(gids) = gids.filter(|_| n >= 512) {
        update_decimal_pairs(accs, gids, rows, args)
    } else {
        (Vec::new(), None)
    };
    for (i, arg) in args.iter().enumerate() {
        if handled.get(i) == Some(&true) {
            continue;
        }
        let col = &mut accs.cols[i];
        let spec = &accs.specs[i];
        let (selected, value, zero) = match arg {
            Argument::GlobalSum(subtotal) => {
                debug_assert!(gids.is_none());
                let TypedAccCol::SumI64 { sums, has_val } = col else {
                    unreachable!("signed SUM state")
                };
                if let Some(value) = subtotal {
                    sums[0] = sums[0].saturating_add(*value);
                    has_val[0] = 1;
                }
                continue;
            }
            Argument::Filtered {
                selected,
                value,
                zero,
            } => (selected, value, zero),
            Argument::Extended {
                order_keys,
                selected,
                value,
                extra,
            } => {
                let TypedAccCol::Fallback(slots) = col else {
                    unreachable!()
                };
                // New groups already have an empty slot. For small group sets,
                // checking all states once can avoid visiting every input row.
                if gids.is_some()
                    && slots.len() < n
                    && matches!(
                        spec.func,
                        AggFunc::AnyValue | AggFunc::BoolAnd | AggFunc::BoolOr
                    )
                    && slots
                        .iter()
                        .all(|slot| matches!(slot, AggSlot::Extended(state) if state.is_decided()))
                {
                    continue;
                }
                if gids.is_none()
                    && order_keys.is_empty()
                    && matches!(
                        spec.func,
                        AggFunc::AnyValue | AggFunc::BoolAnd | AggFunc::BoolOr
                    )
                    && let [AggSlot::Extended(state)] = slots.as_mut_slice()
                {
                    update_global_value(state, spec.func, value, selected.as_ref(), n, rows);
                    continue;
                }
                if ranks(spec)
                    && order_keys.is_empty()
                    && let Some(order) = extra
                {
                    let input = ArgInput::new(i, spec, value, order, selected.as_ref());
                    if rank_args {
                        arg_inputs.push(input);
                    } else {
                        input.update_rows(col, BatchRows { n, gids, rows }, 0..n);
                    }
                    continue;
                }
                for i in 0..n {
                    let row = if rows.is_empty() { i } else { rows[i] };
                    if selected.as_ref().is_some_and(|mask| !mask.is_selected(row)) {
                        continue;
                    }
                    let group = gids.map_or(0, |g| g[i] as usize);
                    if let AggSlot::Extended(state) = &mut slots[group]
                        && (order_keys.is_empty() || !state.needs_order_keys())
                    {
                        state.add_input(value, extra.as_ref(), row, &spec.input_type);
                        continue;
                    }
                    slots[group].add_row(
                        value.scalar_at(row),
                        extra.as_ref().map(|v| v.scalar_at(row)),
                        order_keys.iter().map(|k| k.scalar_at(row)).collect(),
                    );
                }
                continue;
            }
            Argument::Ordinary(v) => {
                match (gids, v, &group_counts, col) {
                    (Some(_), None, Some(seen), TypedAccCol::Count(counts))
                        if spec.arg_expr.is_none() =>
                    {
                        for (count, n) in counts.iter_mut().zip(seen) {
                            *count += n;
                        }
                    }
                    (Some(g), _, _, col) => col.update_grouped(spec, g, rows, v.as_ref()),
                    (None, _, _, col) => col.update_global(spec, n, rows, v.as_ref()),
                }
                continue;
            }
        };
        if let TypedAccCol::SumI64 { sums, has_val } = &mut *col {
            if let Some(groups) = gids {
                if selected.is_empty_selection() && zero.is_some() {
                    for &g in groups {
                        has_val[g as usize] = 1;
                    }
                    continue;
                }
                if matches!(
                    value,
                    Value::Literal(ScalarValue::Int64(1) | ScalarValue::Int32(1))
                ) {
                    if zero.is_some() {
                        for &g in groups {
                            has_val[g as usize] = 1;
                        }
                    }
                    if rows.is_empty() {
                        for r in selected.iter_selected() {
                            let g = groups[r] as usize;
                            sums[g] = sums[g].saturating_add(1);
                            has_val[g] = 1;
                        }
                    } else {
                        for (i, &g) in groups.iter().enumerate() {
                            if selected.is_selected(rows[i]) {
                                let g = g as usize;
                                sums[g] = sums[g].saturating_add(1);
                                has_val[g] = 1;
                            }
                        }
                    }
                    continue;
                }
            } else if matches!(
                value,
                Value::Literal(ScalarValue::Int64(1) | ScalarValue::Int32(1))
            ) || (selected.is_empty_selection() && zero.is_some())
            {
                let hits = selected.active_count();
                sums[0] = sums[0].saturating_add(hits as i128);
                has_val[0] |= u8::from(hits > 0 || (n > 0 && zero.is_some()));
                continue;
            }
        }
        matched.clear();
        groups.clear();
        // Exact SUM needs one zero to mark a nonempty ELSE branch. Floating point
        // retains its input order, including signed zero.
        let single_zero = rows.is_empty()
            && gids.is_none()
            && n == selected.len()
            && matches!(
                zero,
                Some(
                    ScalarValue::Int32(0) | ScalarValue::Int64(0) | ScalarValue::Decimal128(0, ..)
                )
            );
        if let Some(zero) = zero
            .as_ref()
            .filter(|_| single_zero && selected.active_count() < n)
        {
            col.add_scalar_at(0, zero);
        }
        let mut visit = |r: usize, g: u32, hit: bool| {
            if !hit {
                if let Some(zero) = zero {
                    col.add_scalar_at(g as usize, zero);
                }
                return;
            }
            match value {
                Value::Literal(v) => {
                    if let (
                        TypedAccCol::SumI64 { sums, has_val },
                        ScalarValue::Int64(1) | ScalarValue::Int32(1),
                    ) = (&mut *col, v)
                    {
                        sums[g as usize] = sums[g as usize].saturating_add(1);
                        has_val[g as usize] = 1;
                    } else {
                        col.add_scalar_at(g as usize, v);
                    }
                }
                Value::Column(_) => {
                    matched.push(r);
                    if gids.is_some() {
                        groups.push(g);
                    }
                }
                Value::Compact { offsets, .. } => {
                    matched.push(offsets[r]);
                    if gids.is_some() {
                        groups.push(g);
                    }
                }
            }
        };
        if rows.is_empty() && (zero.is_none() || single_zero) {
            for r in selected.iter_selected() {
                visit(r, gids.map_or(0, |g| g[r]), true);
            }
        } else {
            for i in 0..n {
                let r = if rows.is_empty() { i } else { rows[i] };
                visit(r, gids.map_or(0, |g| g[i]), selected.is_selected(r));
            }
        }
        if !matched.is_empty() {
            let (Value::Column(vector) | Value::Compact { vector, .. }) = value else {
                unreachable!()
            };
            if gids.is_some() {
                col.update_grouped(spec, &groups, &matched, Some(vector));
            } else {
                col.update_global(spec, matched.len(), &matched, Some(vector));
            }
        }
    }
    update_arg_extrema(&mut accs.cols, arg_inputs, BatchRows { n, gids, rows });
}

/// Combining a whole batch must not hide saturation of an intermediate prefix,
/// including when execution resumes from an already populated accumulator.
pub(crate) fn has_headroom(accs: &ColumnarAccs, rows: usize) -> bool {
    let max_prefix = (rows as u128) << 63;
    accs.cols.iter().all(|col| match col {
        TypedAccCol::SumI64 { sums, .. } => {
            sums[0].unsigned_abs() <= i128::MAX as u128 - max_prefix
        }
        _ => true,
    })
}
