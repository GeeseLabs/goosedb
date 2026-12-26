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

//! Multi-column small-domain direct-indexed perfect hash aggregation (`PerfectHashAggregate`).
//!
//! When a multi-column `GROUP BY` key tuple has a known joint domain product `<= 65,536` (from
//! column `min/max` statistics, narrow integer/boolean domains, or dictionary cardinalities,
//! reserving one explicit `NULL` slot per column), each row maps directly to a compact index
//! `0..domain_size` via mixed-radix packing with zero hashing and zero probe collisions.
//!
//! If any incoming row carries an out-of-range value or a different dictionary instance, the
//! state validates the entire batch before mutating accumulators and upgrades losslessly into a
//! standard [`AdaptiveState<RowKeyStore>`] without dropping or miscalculating a single row.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::adaptive::AdaptiveState;
use super::packed;
use super::slot::AggSpec;
use super::slot::ColumnarAccs;
use super::slot::HashAggMode;
use super::table::KeyColReader;
use super::table::ResolvedKeyVec;
use super::table::RowKeyStore;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

/// Maximum joint domain size (including per-column NULL slots) eligible for direct-indexed
/// perfect hash aggregation (`65,536 * 4 B = 256 KiB` L2-resident slot map).
pub const PERFECT_HASH_MAX_DOMAIN: usize = 65_536;

/// Domain descriptor for a single key column inside [`PerfectDomainSpec`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PerfectKeyCol {
    /// Integral/boolean/temporal range `[min, min + span - 1]` with `NULL` at slot `span`.
    IntRange {
        min: i128,
        span: u32,
        data_type: DataType,
    },
    /// Dictionary-encoded column with `0..dict_len` codes and `NULL` at slot `dict_len`.
    Dict { dict_len: u32, data_type: DataType },
}

impl PerfectKeyCol {
    /// Total cardinality of this column including its dedicated `NULL` slot.
    #[inline]
    pub fn cardinality(&self) -> usize {
        match *self {
            Self::IntRange { span, .. } => span as usize + 1,
            Self::Dict { dict_len, .. } => dict_len as usize + 1,
        }
    }

    #[inline]
    pub fn null_slot(&self) -> u32 {
        match *self {
            Self::IntRange { span, .. } => span,
            Self::Dict { dict_len, .. } => dict_len,
        }
    }

    #[inline]
    pub fn data_type(&self) -> &DataType {
        match self {
            Self::IntRange { data_type, .. } | Self::Dict { data_type, .. } => data_type,
        }
    }
}

/// Multi-column direct-index packing layout with mixed-radix strides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PerfectDomainSpec {
    pub cols: Vec<PerfectKeyCol>,
    pub strides: Vec<u32>,
    pub domain_size: usize,
}

impl PerfectDomainSpec {
    /// Builds a [`PerfectDomainSpec`] from a list of per-column domains if their joint product
    /// fits within [`PERFECT_HASH_MAX_DOMAIN`].
    pub fn from_cols(cols: Vec<PerfectKeyCol>) -> Option<Self> {
        if cols.len() < 2 {
            return None;
        }
        let mut domain_size = 1usize;
        let mut strides = vec![0u32; cols.len()];
        for (i, col) in cols.iter().enumerate().rev() {
            let card = col.cardinality();
            if card == 0 {
                return None;
            }
            strides[i] = u32::try_from(domain_size).ok()?;
            domain_size = domain_size.checked_mul(card)?;
            if domain_size > PERFECT_HASH_MAX_DOMAIN {
                return None;
            }
        }
        Some(Self {
            cols,
            strides,
            domain_size,
        })
    }

    /// Plans a static multi-column perfect-hash domain from key types and optional certified
    /// `TableSource::integer_bounds`.
    pub fn from_static_bounds(
        key_types: &[DataType],
        int_bounds: &[Option<(i128, i128)>],
    ) -> Option<Self> {
        if key_types.len() < 2 || key_types.len() != int_bounds.len() {
            return None;
        }
        let mut cols = Vec::with_capacity(key_types.len());
        for (dt, bound) in key_types.iter().zip(int_bounds.iter()) {
            let col = static_int_col(dt, *bound)?;
            cols.push(col);
        }
        Self::from_cols(cols)
    }

    /// Dynamically discovers a multi-column perfect-hash domain from the first batch when at
    /// least one key column is dictionary-encoded and the remaining columns have small static
    /// domains (e.g. TPC-H Q01 `GROUP BY returnflag, linestatus`).
    pub fn try_from_batch_dictionaries(
        key_types: &[DataType],
        int_bounds: &[Option<(i128, i128)>],
        key_vecs: &[Vector],
    ) -> Option<(Self, Vec<Option<Arc<FlatVector>>>)> {
        if key_types.len() < 2 || key_types.len() != key_vecs.len() {
            return None;
        }
        let mut cols = Vec::with_capacity(key_types.len());
        let mut bound_dicts = Vec::with_capacity(key_types.len());
        let mut has_dict = false;
        for (i, (dt, vec)) in key_types.iter().zip(key_vecs.iter()).enumerate() {
            let bound = int_bounds.get(i).copied().flatten();
            if let Some(col) = static_int_col(dt, bound) {
                cols.push(col);
                bound_dicts.push(None);
            } else if let Vector::Dictionary(d) = vec {
                if d.values.may_have_nulls() {
                    return None;
                }
                let dict_len = u32::try_from(d.values.len()).ok()?;
                if dict_len == 0 || (dict_len as usize) > 4_096 {
                    return None;
                }
                if !dict_values_strictly_unique(&d.values) {
                    return None;
                }
                has_dict = true;
                cols.push(PerfectKeyCol::Dict {
                    dict_len,
                    data_type: dt.clone(),
                });
                bound_dicts.push(Some(Arc::clone(&d.values)));
            } else {
                return None;
            }
        }
        if !has_dict {
            return None;
        }
        let spec = Self::from_cols(cols)?;
        Some((spec, bound_dicts))
    }
}

fn static_int_col(dt: &DataType, bound: Option<(i128, i128)>) -> Option<PerfectKeyCol> {
    if *dt == DataType::Boolean {
        return Some(PerfectKeyCol::IntRange {
            min: 0,
            span: 2,
            data_type: DataType::Boolean,
        });
    }
    let is_int_like = matches!(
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
    );
    if !is_int_like {
        return None;
    }
    if let Some((lo, hi)) = bound
        && hi >= lo
    {
        let diff = hi.checked_sub(lo)?;
        let span = u32::try_from(diff.checked_add(1)?).ok()?;
        if (span as usize) < PERFECT_HASH_MAX_DOMAIN {
            return Some(PerfectKeyCol::IntRange {
                min: lo,
                span,
                data_type: dt.clone(),
            });
        }
    }
    match dt {
        DataType::Int8 => Some(PerfectKeyCol::IntRange {
            min: i128::from(i8::MIN),
            span: 256,
            data_type: DataType::Int8,
        }),
        DataType::UInt8 => Some(PerfectKeyCol::IntRange {
            min: 0,
            span: 256,
            data_type: DataType::UInt8,
        }),
        _ => None,
    }
}

/// Sentinel returned when a batch contains an out-of-range value or incompatible dictionary,
/// signaling a lossless upgrade to `AdaptiveState<RowKeyStore>`.
#[derive(Debug, Clone, Copy)]
pub(super) struct OutOfRange;

/// Per-driver direct-indexed perfect hash aggregation state.
pub struct PerfectAggState {
    pub spec: PerfectDomainSpec,
    pub bound_dicts: Vec<Option<Arc<FlatVector>>>,
    slot_to_gid: Vec<u32>,
    present_slots: Vec<u32>,
    pub accs: ColumnarAccs,
    slots_buf: Vec<u32>,
    pub gids_buf: Vec<u32>,
    pub rows_seen: usize,
}

impl PerfectAggState {
    pub fn new(
        spec: PerfectDomainSpec,
        bound_dicts: Vec<Option<Arc<FlatVector>>>,
        agg_specs: Arc<Vec<AggSpec>>,
    ) -> Self {
        Self {
            spec,
            bound_dicts,
            slot_to_gid: Vec::new(),
            present_slots: Vec::new(),
            accs: ColumnarAccs::new(agg_specs),
            slots_buf: Vec::new(),
            gids_buf: Vec::new(),
            rows_seen: 0,
        }
    }

    pub fn num_groups(&self) -> usize {
        self.present_slots.len()
    }

    pub fn has_groups(&self) -> bool {
        !self.present_slots.is_empty()
    }

    pub fn release_probe_scratch(&mut self) {
        self.slots_buf = Vec::new();
        self.gids_buf = Vec::new();
    }

    pub fn approx_memory_bytes(&self) -> usize {
        // Include the domain in admission before the first probe allocates it.
        self.spec
            .domain_size
            .saturating_mul(size_of::<u32>())
            .saturating_add(
                self.present_slots
                    .capacity()
                    .saturating_mul(size_of::<u32>()),
            )
            .saturating_add(self.slots_buf.capacity().saturating_mul(size_of::<u32>()))
            .saturating_add(self.gids_buf.capacity().saturating_mul(size_of::<u32>()))
            .saturating_add(self.accs.approx_memory_bytes())
    }

    /// Both arrays stay live through the update, even for a single repeated key.
    pub(super) fn reserve_probe(
        &mut self,
        rows: usize,
        retained: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        let growth = rows
            .saturating_sub(self.slots_buf.capacity())
            .saturating_add(rows.saturating_sub(self.gids_buf.capacity()));
        retained.try_resize(
            self.approx_memory_bytes()
                .saturating_add(growth.saturating_mul(size_of::<u32>())),
        )?;
        for buf in [&mut self.slots_buf, &mut self.gids_buf] {
            buf.clear();
            buf.reserve_exact(rows);
        }
        Ok(())
    }

    /// Release probe scratch buffers and shrink `retained` back to the persistent state footprint
    /// so a denied batch does not starve smaller binary-split retries.
    pub(super) fn release_probe(&mut self, retained: &mut MemoryReservation) {
        self.slots_buf = Vec::new();
        self.gids_buf = Vec::new();
        let target = self.approx_memory_bytes();
        if retained.bytes() > target {
            retained.shrink(retained.bytes() - target);
        }
        retained.flush_slack();
    }

    /// Phase 1: validates all active rows in `key_vecs` and fills `self.slots_buf` with packed
    /// mixed-radix slot indices `0..domain_size`. Does not commit groups or update
    /// accumulators, so callers can safely upgrade to `RowKeyStore` or deny the batch
    /// under memory pressure before any state change.
    pub(super) fn try_pack_slots(
        &mut self,
        key_vecs: &[Vector],
        active_indices: &[usize],
        num_rows: usize,
    ) -> Result<(), OutOfRange> {
        let active_n = if active_indices.is_empty() {
            num_rows
        } else {
            active_indices.len()
        };
        self.slots_buf.clear();
        if active_n == 0 {
            self.gids_buf.clear();
            return Ok(());
        }
        self.slot_to_gid.resize(self.spec.domain_size, u32::MAX);
        self.slots_buf.resize(active_n, 0);

        for (col_idx, (col_spec, vec)) in self.spec.cols.iter().zip(key_vecs.iter()).enumerate() {
            let stride = self.spec.strides[col_idx];
            match col_spec {
                PerfectKeyCol::IntRange { min, span, .. } => {
                    accumulate_int_col(
                        vec,
                        *min,
                        *span,
                        stride,
                        active_indices,
                        num_rows,
                        &mut self.slots_buf,
                    )?;
                }
                PerfectKeyCol::Dict { dict_len, .. } => {
                    let bound = self.bound_dicts[col_idx].as_ref().ok_or(OutOfRange)?;
                    accumulate_dict_col(
                        vec,
                        bound,
                        *dict_len,
                        stride,
                        active_indices,
                        num_rows,
                        &mut self.slots_buf,
                    )?;
                }
            }
        }
        Ok(())
    }

    /// Upper bound on total retained bytes after committing the currently packed `slots_buf`.
    pub(super) fn estimated_bytes_after_packed_slots(&self, est_entry_bytes: usize) -> usize {
        let remaining_cap = self
            .spec
            .domain_size
            .saturating_sub(self.present_slots.len());
        let new_hits = self
            .slots_buf
            .iter()
            .filter(|&&slot| self.slot_to_gid[slot as usize] == u32::MAX)
            .count()
            .min(remaining_cap);
        self.approx_memory_bytes()
            .saturating_add(new_hits.saturating_mul(est_entry_bytes.max(size_of::<u32>())))
    }

    /// Phase 2: commits previously packed `self.slots_buf` into `slot_to_gid`, `present_slots`,
    /// `accs`, and `gids_buf`.
    pub(super) fn commit_packed_slots(&mut self) {
        let active_n = self.slots_buf.len();
        self.gids_buf.clear();
        if active_n == 0 {
            return;
        }
        self.gids_buf.reserve(active_n);
        for &slot in &self.slots_buf {
            let entry = &mut self.slot_to_gid[slot as usize];
            if *entry == u32::MAX {
                let gid = self.present_slots.len() as u32;
                *entry = gid;
                self.present_slots.push(slot);
                self.accs.push_group();
            }
            self.gids_buf.push(*entry);
        }
        self.rows_seen += active_n;
    }

    /// Validates all active rows in `key_vecs`, packing each row into `0..domain_size` in
    /// `self.slots_buf` and committing slot-to-gid mappings. If any value falls outside static
    /// bounds or carries a different dictionary instance, returns `Err(OutOfRange)` before
    /// mutating `slot_to_gid`, `present_slots`, or `accs`.
    pub(super) fn try_probe_batch(
        &mut self,
        key_vecs: &[Vector],
        active_indices: &[usize],
        num_rows: usize,
    ) -> Result<(), OutOfRange> {
        self.try_pack_slots(key_vecs, active_indices, num_rows)?;
        self.commit_packed_slots();
        Ok(())
    }

    /// Checks whether `other` can merge directly by perfect-hash slot without decoding keys.
    pub fn compatible_with(&self, other: &Self) -> bool {
        if self.spec != other.spec || self.bound_dicts.len() != other.bound_dicts.len() {
            return false;
        }
        self.bound_dicts
            .iter()
            .zip(other.bound_dicts.iter())
            .all(|(a, b)| match (a, b) {
                (None, None) => true,
                (Some(va), Some(vb)) => Arc::ptr_eq(va, vb),
                _ => false,
            })
    }

    /// Direct `O(other.num_groups())` merge across driver states sharing the same domain layout.
    pub fn merge_from(&mut self, other: &Self) -> bool {
        if !self.compatible_with(other) {
            return false;
        }
        self.slot_to_gid.resize(self.spec.domain_size, u32::MAX);
        for (src_gid, &slot) in other.present_slots.iter().enumerate() {
            let entry = &mut self.slot_to_gid[slot as usize];
            let dst_gid = if *entry == u32::MAX {
                let gid = self.present_slots.len() as u32;
                *entry = gid;
                self.present_slots.push(slot);
                self.accs.push_group();
                gid as usize
            } else {
                *entry as usize
            };
            self.accs.merge_group_from(dst_gid, &other.accs, src_gid);
        }
        self.rows_seen += other.rows_seen;
        true
    }

    /// Decodes `self.present_slots[start..end]` back into typed group key columns.
    pub fn decode_key_columns(
        &self,
        start: usize,
        end: usize,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        let len = end - start;
        let slots = &self.present_slots[start..end];
        let mut cols = Vec::with_capacity(self.spec.cols.len());
        for (ci, col_spec) in self.spec.cols.iter().enumerate() {
            let stride = self.spec.strides[ci];
            let card = col_spec.cardinality() as u32;
            let null_slot = col_spec.null_slot();
            let digit = |packed: u32| (packed / stride) % card;
            match col_spec {
                PerfectKeyCol::IntRange { min, data_type, .. } => {
                    let vec = decode_int_range_col(slots, digit, *min, null_slot, data_type, len)?;
                    cols.push(vec);
                }
                PerfectKeyCol::Dict { .. } => {
                    let dict_vals = self.bound_dicts[ci]
                        .as_ref()
                        .expect("Dict perfect column has bound dictionary");
                    let mut indices = MutableBuffer::<u32>::with_capacity(len);
                    let mut nulls = MutableBitmap::with_capacity(len);
                    let mut has_null = false;
                    for &s in slots {
                        let d = digit(s);
                        if d == null_slot {
                            indices.push(0);
                            nulls.push(false);
                            has_null = true;
                        } else {
                            indices.push(d);
                            nulls.push(true);
                        }
                    }
                    let dict = Vector::Dictionary(DictionaryVector {
                        indices: indices.freeze(),
                        values: Arc::clone(dict_vals),
                        nulls: has_null.then(|| nulls.freeze()),
                    });
                    cols.push(dict);
                }
            }
        }
        Ok(cols)
    }

    /// Emits final or partial output batches directly from the compact perfect-hash state.
    pub fn emit_batches(
        &self,
        output_schema: &Arc<Schema>,
        mode: &HashAggMode,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        self.emit_final_batches(output_schema, mode, batch_size, None)
    }

    pub(super) fn emit_final_batches(
        &self,
        output_schema: &Arc<Schema>,
        mode: &HashAggMode,
        batch_size: usize,
        sink: Option<super::FinalGroupSink<'_>>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let total = self.present_slots.len();
        if total == 0 {
            return Ok(Vec::new());
        }
        let step = batch_size.max(1);
        let mut out = Vec::new();
        let mut start = 0;
        while start < total {
            let end = (start + step).min(total);
            let len = end - start;
            let mut cols = self.decode_key_columns(start, end)?;
            let agg_cols = self.accs.emit_columns(start, len, mode.clone())?;
            cols.extend(agg_cols);
            let batch = RowVector::new_with_rows(Arc::clone(output_schema), cols, len)
                .map_err(ExecError::from_vector)?;
            if let Some(consume) = sink {
                out.extend(consume(batch)?);
            } else {
                out.push(batch);
            }
            start = end;
        }
        Ok(out)
    }

    /// Losslessly migrates all accumulated groups into a standard [`AdaptiveState<RowKeyStore>`].
    pub fn into_row_state(
        self,
        memory_pool: Option<&MemoryPool>,
    ) -> exn::Result<AdaptiveState<RowKeyStore>, ExecError> {
        let key_types: Vec<DataType> = self
            .spec
            .cols
            .iter()
            .map(|c| c.data_type().clone())
            .collect();
        let mut adaptive =
            AdaptiveState::<RowKeyStore>::new_local(&key_types, Arc::clone(&self.accs.specs));
        let num_groups = self.present_slots.len();
        if num_groups == 0 {
            return Ok(adaptive);
        }
        let key_vecs = self.decode_key_columns(0, num_groups)?;
        let AdaptiveState::Local {
            table,
            hash_buf,
            gids_buf,
            rows_seen,
        } = &mut adaptive
        else {
            unreachable!()
        };
        let resolved: Vec<ResolvedKeyVec<'_>> =
            key_vecs.iter().map(ResolvedKeyVec::from_vector).collect();
        let readers: Vec<KeyColReader<'_>> =
            resolved.iter().map(ResolvedKeyVec::as_reader).collect();
        let static_layout = packed::Layout::static_fixed(&key_types);
        let packed_batch = if let Some(layout) = static_layout {
            let batch = packed::Packed::batch_static(layout, &readers, num_groups, None);
            batch.fill_hashes(hash_buf);
            Some(batch)
        } else {
            hash_buf.resize(num_groups, 0);
            for (ki, kv) in key_vecs.iter().enumerate() {
                goose_function::hash_key_column(kv, hash_buf, ki, key_vecs.len());
            }
            packed::Packed::batch(std::slice::from_ref(table), &readers, num_groups, None)
        };
        table
            .keys
            .prepare_batch_readers(&readers, super::table::StringArena::headroom(memory_pool));
        gids_buf.clear();
        gids_buf.reserve(num_groups);
        table.probe_batch(packed_batch.as_ref(), &readers, hash_buf, &[], gids_buf);
        table.keys.batch_scratch = packed_batch;
        for (src_gid, &dst_gid) in gids_buf.iter().enumerate() {
            table
                .accs
                .merge_group_from(dst_gid as usize, &self.accs, src_gid);
        }
        *rows_seen = self.rows_seen;
        Ok(adaptive)
    }
}

fn accumulate_int_col(
    vec: &Vector,
    min: i128,
    span: u32,
    stride: u32,
    active_indices: &[usize],
    num_rows: usize,
    out_slots: &mut [u32],
) -> Result<(), OutOfRange> {
    let span_i128 = i128::from(span);
    if let Vector::Constant(c) = vec {
        let digit = match c.value() {
            ScalarValue::Null(_) => span,
            ScalarValue::Boolean(b) => u32::from(*b),
            v => {
                let n = scalar_to_i128(v).ok_or(OutOfRange)?;
                let delta = n.checked_sub(min).ok_or(OutOfRange)?;
                if delta < 0 || delta >= span_i128 {
                    return Err(OutOfRange);
                }
                delta as u32
            }
        };
        let add = digit.wrapping_mul(stride);
        if add != 0 {
            for s in out_slots.iter_mut() {
                *s += add;
            }
        }
        return Ok(());
    }
    let flat_holder;
    let flat = match vec {
        Vector::Flat(f) => f,
        _ => {
            flat_holder = vec.to_flat();
            &flat_holder
        }
    };
    let nulls = flat.nulls();
    let null_add = span.wrapping_mul(stride);

    macro_rules! scan_int_slice {
        ($slice:expr) => {{
            let slice = $slice;
            if active_indices.is_empty() {
                if let Some(bm) = nulls {
                    for (r, out) in out_slots.iter_mut().enumerate().take(num_rows) {
                        if !bm.is_set(r) {
                            *out += null_add;
                        } else {
                            let d = i128::from(slice[r]).checked_sub(min).ok_or(OutOfRange)?;
                            if d < 0 || d >= span_i128 {
                                return Err(OutOfRange);
                            }
                            *out += (d as u32) * stride;
                        }
                    }
                } else {
                    for (r, out) in out_slots.iter_mut().enumerate().take(num_rows) {
                        let d = i128::from(slice[r]).checked_sub(min).ok_or(OutOfRange)?;
                        if d < 0 || d >= span_i128 {
                            return Err(OutOfRange);
                        }
                        *out += (d as u32) * stride;
                    }
                }
            } else if let Some(bm) = nulls {
                for (&r, out) in active_indices.iter().zip(out_slots.iter_mut()) {
                    if !bm.is_set(r) {
                        *out += null_add;
                    } else {
                        let d = i128::from(slice[r]).checked_sub(min).ok_or(OutOfRange)?;
                        if d < 0 || d >= span_i128 {
                            return Err(OutOfRange);
                        }
                        *out += (d as u32) * stride;
                    }
                }
            } else {
                for (&r, out) in active_indices.iter().zip(out_slots.iter_mut()) {
                    let d = i128::from(slice[r]).checked_sub(min).ok_or(OutOfRange)?;
                    if d < 0 || d >= span_i128 {
                        return Err(OutOfRange);
                    }
                    *out += (d as u32) * stride;
                }
            }
            Ok(())
        }};
    }

    match flat {
        FlatVector::Boolean { values, .. } => {
            if active_indices.is_empty() {
                for (r, out) in out_slots.iter_mut().enumerate().take(num_rows) {
                    if nulls.is_some_and(|bm| !bm.is_set(r)) {
                        *out += null_add;
                    } else {
                        *out += u32::from(values.is_set(r)) * stride;
                    }
                }
            } else {
                for (&r, out) in active_indices.iter().zip(out_slots.iter_mut()) {
                    if nulls.is_some_and(|bm| !bm.is_set(r)) {
                        *out += null_add;
                    } else {
                        *out += u32::from(values.is_set(r)) * stride;
                    }
                }
            }
            Ok(())
        }
        FlatVector::Int8 { values, .. } => scan_int_slice!(values.as_slice()),
        FlatVector::Int16 { values, .. } => scan_int_slice!(values.as_slice()),
        FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
            scan_int_slice!(values.as_slice())
        }
        FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
            scan_int_slice!(values.as_slice())
        }
        FlatVector::UInt8 { values, .. } => scan_int_slice!(values.as_slice()),
        FlatVector::UInt16 { values, .. } => scan_int_slice!(values.as_slice()),
        FlatVector::UInt32 { values, .. } => scan_int_slice!(values.as_slice()),
        FlatVector::UInt64 { values, .. } => scan_int_slice!(values.as_slice()),
        _ => Err(OutOfRange),
    }
}

/// Verifies that every entry in a dictionary's value table has a distinct canonical SQL key so
/// raw dictionary codes correspond 1-to-1 with SQL `GROUP BY` identities. Returns `false` when
/// duplicate values (e.g. after dictionary-preserving scalar evaluation like `k / 10` or `CAST`),
/// `-0.0` (which SQL merges with `+0.0`), duplicate `NaN`s, or unsupported value types appear.
fn dict_values_strictly_unique(values: &FlatVector) -> bool {
    let n = values.len();
    if n == 0 {
        return false;
    }
    macro_rules! check_unique_slice {
        ($slice:expr) => {{
            let mut seen = std::collections::HashSet::with_capacity(n);
            $slice.iter().all(|&v| seen.insert(v))
        }};
    }
    match values {
        FlatVector::Boolean { values, .. } => {
            if n == 1 {
                true
            } else if n == 2 {
                values.is_set(0) != values.is_set(1)
            } else {
                false
            }
        }
        FlatVector::Int8 { values, .. } => check_unique_slice!(values.as_slice()),
        FlatVector::Int16 { values, .. } => check_unique_slice!(values.as_slice()),
        FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
            check_unique_slice!(values.as_slice())
        }
        FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
            check_unique_slice!(values.as_slice())
        }
        FlatVector::UInt8 { values, .. } => check_unique_slice!(values.as_slice()),
        FlatVector::UInt16 { values, .. } => check_unique_slice!(values.as_slice()),
        FlatVector::UInt32 { values, .. } => check_unique_slice!(values.as_slice()),
        FlatVector::UInt64 { values, .. } => check_unique_slice!(values.as_slice()),
        FlatVector::Decimal128 { values, .. } => check_unique_slice!(values.as_slice()),
        FlatVector::Float32 { values, .. } => {
            let mut seen = std::collections::HashSet::with_capacity(n);
            for &v in values.as_slice() {
                if v == 0.0 && v.is_sign_negative() {
                    return false;
                }
                let bits = if v.is_nan() {
                    f32::NAN.to_bits()
                } else if v == 0.0 {
                    0.0f32.to_bits()
                } else {
                    v.to_bits()
                };
                if !seen.insert(bits) {
                    return false;
                }
            }
            true
        }
        FlatVector::Float64 { values, .. } => {
            let mut seen = std::collections::HashSet::with_capacity(n);
            for &v in values.as_slice() {
                if v == 0.0 && v.is_sign_negative() {
                    return false;
                }
                let bits = if v.is_nan() {
                    f64::NAN.to_bits()
                } else if v == 0.0 {
                    0.0f64.to_bits()
                } else {
                    v.to_bits()
                };
                if !seen.insert(bits) {
                    return false;
                }
            }
            true
        }
        FlatVector::Utf8 { views, buffers, .. } => {
            let mut seen = std::collections::HashSet::with_capacity(n);
            views.iter().all(|v| seen.insert(v.as_bytes(buffers)))
        }
        FlatVector::Binary { views, buffers, .. } => {
            let mut seen = std::collections::HashSet::with_capacity(n);
            views.iter().all(|v| seen.insert(v.0.as_bytes(buffers)))
        }
        _ => false,
    }
}

fn scalar_to_i128(v: &ScalarValue) -> Option<i128> {
    match *v {
        ScalarValue::Int8(x) => Some(i128::from(x)),
        ScalarValue::Int16(x) => Some(i128::from(x)),
        ScalarValue::Int32(x) | ScalarValue::Date32(x) => Some(i128::from(x)),
        ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => Some(i128::from(x)),
        ScalarValue::UInt8(x) => Some(i128::from(x)),
        ScalarValue::UInt16(x) => Some(i128::from(x)),
        ScalarValue::UInt32(x) => Some(i128::from(x)),
        ScalarValue::UInt64(x) => Some(i128::from(x)),
        _ => None,
    }
}

fn accumulate_dict_col(
    vec: &Vector,
    bound: &Arc<FlatVector>,
    dict_len: u32,
    stride: u32,
    active_indices: &[usize],
    num_rows: usize,
    out_slots: &mut [u32],
) -> Result<(), OutOfRange> {
    let null_add = dict_len.wrapping_mul(stride);
    if let Vector::Constant(c) = vec {
        if c.value().is_null() {
            for out in out_slots.iter_mut() {
                *out += null_add;
            }
            return Ok(());
        }
        return Err(OutOfRange);
    }
    let Vector::Dictionary(d) = vec else {
        return Err(OutOfRange);
    };
    if !Arc::ptr_eq(&d.values, bound) {
        return Err(OutOfRange);
    }
    let codes = d.indices.as_slice();
    let nulls = d.nulls.as_ref();
    if active_indices.is_empty() {
        if let Some(bm) = nulls {
            for (r, out) in out_slots.iter_mut().enumerate().take(num_rows) {
                if !bm.is_set(r) {
                    *out += null_add;
                } else {
                    let c = codes[r];
                    if c >= dict_len {
                        return Err(OutOfRange);
                    }
                    *out += c * stride;
                }
            }
        } else {
            for (r, out) in out_slots.iter_mut().enumerate().take(num_rows) {
                let c = codes[r];
                if c >= dict_len {
                    return Err(OutOfRange);
                }
                *out += c * stride;
            }
        }
    } else if let Some(bm) = nulls {
        for (&r, out) in active_indices.iter().zip(out_slots.iter_mut()) {
            if !bm.is_set(r) {
                *out += null_add;
            } else {
                let c = codes[r];
                if c >= dict_len {
                    return Err(OutOfRange);
                }
                *out += c * stride;
            }
        }
    } else {
        for (&r, out) in active_indices.iter().zip(out_slots.iter_mut()) {
            let c = codes[r];
            if c >= dict_len {
                return Err(OutOfRange);
            }
            *out += c * stride;
        }
    }
    Ok(())
}

fn decode_int_range_col(
    slots: &[u32],
    digit: impl Fn(u32) -> u32,
    min: i128,
    null_slot: u32,
    dt: &DataType,
    len: usize,
) -> exn::Result<Vector, ExecError> {
    let mut nulls = MutableBitmap::with_capacity(len);
    let mut has_null = false;

    macro_rules! decode_prim {
        ($variant:ident, $ty:ty) => {{
            let mut buf = MutableBuffer::<$ty>::with_capacity(len);
            for &s in slots {
                let d = digit(s);
                if d == null_slot {
                    buf.push(0 as $ty);
                    nulls.push(false);
                    has_null = true;
                } else {
                    buf.push((min + i128::from(d)) as $ty);
                    nulls.push(true);
                }
            }
            Ok(Vector::Flat(FlatVector::$variant {
                values: buf.freeze(),
                nulls: has_null.then(|| nulls.freeze()),
            }))
        }};
    }

    match dt {
        DataType::Boolean => {
            let mut vals = MutableBitmap::with_capacity(len);
            for &s in slots {
                let d = digit(s);
                if d == null_slot {
                    vals.push(false);
                    nulls.push(false);
                    has_null = true;
                } else {
                    vals.push(d != 0);
                    nulls.push(true);
                }
            }
            Ok(Vector::Flat(FlatVector::Boolean {
                values: vals.freeze(),
                nulls: has_null.then(|| nulls.freeze()),
            }))
        }
        DataType::Int8 => decode_prim!(Int8, i8),
        DataType::Int16 => decode_prim!(Int16, i16),
        DataType::Int32 => decode_prim!(Int32, i32),
        DataType::Date32 => decode_prim!(Date32, i32),
        DataType::Int64 => decode_prim!(Int64, i64),
        DataType::TimestampMicros => decode_prim!(TimestampMicros, i64),
        DataType::UInt8 => decode_prim!(UInt8, u8),
        DataType::UInt16 => decode_prim!(UInt16, u16),
        DataType::UInt32 => decode_prim!(UInt32, u32),
        DataType::UInt64 => decode_prim!(UInt64, u64),
        _ => exn::bail!(ExecError::internal(format!(
            "unsupported PerfectHashAggregate integer key type: {dt:?}"
        ))),
    }
}
