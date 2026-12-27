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

//! Per-driver lock-free radix partition staging buffers and columnar scatter kernels.

use crate::ExecError;
use crate::HashAggMode;
use crate::MemoryReservation;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::Arc;
use crate::operators::hash_agg::ColumnarAccs;
use crate::operators::hash_agg::DataType;
use crate::operators::hash_agg::FlatVector;
use crate::operators::hash_agg::MutableBuffer;
use crate::operators::hash_agg::RowVector;
use crate::operators::hash_agg::ScalarValue;
use crate::operators::hash_agg::Schema;
use crate::operators::hash_agg::Vector;
use crate::operators::hash_agg::packed;
use crate::operators::hash_agg::shared::BinaryView;
use crate::operators::hash_agg::shared::ColumnBuilder;
use crate::operators::hash_agg::shared::SavedLocal;
use crate::operators::hash_agg::shared::SharedSlabs;
use crate::operators::hash_agg::shared::StringBuffer;
use crate::operators::hash_agg::shared::StringView;
use crate::operators::hash_agg::shared::TableMap;
use crate::operators::hash_agg::shared::TableSet;
use crate::operators::hash_agg::shared::Weak;
use crate::operators::hash_agg::shared::on_saved;
use crate::operators::hash_agg::shared::scatter_partition_rows;
use crate::operators::hash_agg::table::StringArena;
use crate::operators::hash_agg::table::build_nulls_from_u8;
use crate::operators::hash_agg::table::push_null_flag;
/// Per-driver, per-Utf8-column O(1) deduplicated `StringBuffer` table.
///
/// Uses a single-entry weak cache (`Weak`) to avoid retaining extra outer `Arc`s or scanning
/// unbounded adoption history, and seals long `Constant` strings directly into `buffers` so
/// interleaving `Constant` and `Flat` batches preserves exact backing buffer indices and memory
/// accounting.
#[derive(Default)]
pub(super) struct DriverUtf8Slabs {
    pub(super) buffers: Vec<StringBuffer>,
    pub(super) id_to_idx: TableMap<(usize, usize), u32>,
    pub(super) last_arc: Option<(Weak<Vec<StringBuffer>>, Vec<u32>, bool)>,
}

impl DriverUtf8Slabs {
    /// Resolves `src_bufs` into `(remap, is_identity)` once per batch in O(src_bufs.len()).
    pub(super) fn resolve(&mut self, src_bufs: &Arc<Vec<StringBuffer>>) -> (&[u32], bool) {
        if src_bufs.is_empty() {
            return (&[], true);
        }
        let hit = self
            .last_arc
            .as_ref()
            .is_some_and(|(w, _, _)| w.upgrade().is_some_and(|p| Arc::ptr_eq(&p, src_bufs)));
        if !hit {
            let mut remap = Vec::with_capacity(src_bufs.len());
            let mut is_identity = true;
            for (i, b) in src_bufs.iter().enumerate() {
                let idx = *self.id_to_idx.entry(b.identity_key()).or_insert_with(|| {
                    let next = u32::try_from(self.buffers.len()).expect("too many string buffers");
                    self.buffers.push(b.clone());
                    next
                });
                if idx as usize != i {
                    is_identity = false;
                }
                remap.push(idx);
            }
            self.last_arc = Some((Arc::downgrade(src_bufs), remap, is_identity));
        }
        let (_, remap, is_identity) = self.last_arc.as_ref().unwrap();
        (remap.as_slice(), *is_identity)
    }

    pub(super) fn push_constant(&mut self, bytes: &[u8]) -> StringView {
        if bytes.len() <= StringView::INLINE_MAX {
            return StringView::new_inline(bytes);
        }
        let buf = StringBuffer::Owned(Arc::new(bytes.to_vec()));
        let idx = *self.id_to_idx.entry(buf.identity_key()).or_insert_with(|| {
            let next = u32::try_from(self.buffers.len()).expect("too many string buffers");
            self.buffers.push(buf);
            next
        });
        StringView::new_out_of_line(bytes, idx, 0)
    }

    pub fn finish(self) -> Arc<Vec<StringBuffer>> {
        Arc::new(self.buffers)
    }
}

#[inline]
pub(super) fn remap_view(mut v: StringView, remap: &[u32]) -> StringView {
    if !v.is_inline() {
        let (buf_idx, _) = v.out_of_line_loc();
        v.set_buf_idx(remap[buf_idx as usize]);
    }
    v
}

fn unadopted_flat_buffers(flat: &FlatVector, slabs: &DriverUtf8Slabs) -> usize {
    let (FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. }) = flat else {
        return 0;
    };
    if slabs
        .last_arc
        .as_ref()
        .is_some_and(|(w, _, _)| w.upgrade().is_some_and(|p| Arc::ptr_eq(&p, buffers)))
    {
        return 0;
    }
    buffers.iter().fold(0usize, |acc, buf| {
        if slabs.id_to_idx.contains_key(&buf.identity_key()) {
            acc
        } else {
            acc.saturating_add(buf.as_slice().len())
        }
    })
}

/// Estimates newly adopted backing string/binary slab bytes in O(source_buffers) without
/// scanning per-row `StringView` descriptors.
fn unadopted_string_buffer_bytes(vec: &Vector, slabs: Option<&DriverUtf8Slabs>) -> usize {
    let Some(slabs) = slabs else {
        return 0;
    };
    match vec {
        Vector::Flat(flat) => unadopted_flat_buffers(flat, slabs),
        Vector::Dictionary(dict) => unadopted_flat_buffers(&dict.values, slabs),
        Vector::Constant(_) => match vec.get_scalar(0) {
            ScalarValue::Utf8(s) if s.len() > StringView::INLINE_MAX => s.len(),
            ScalarValue::Binary(b) if b.len() > StringView::INLINE_MAX => b.len(),
            _ => 0,
        },
    }
}

/// Columnar staging buffer for one radix partition of one driver.
pub(in crate::operators) enum StageCol {
    Values(ColumnBuilder),
    // The driver adopts each source slab once across all radix partitions.
    Views {
        binary: bool,
        views: MutableBuffer<StringView>,
        nulls: Vec<u8>,
        has_null: bool,
    },
}

impl StageCol {
    pub(super) fn with_capacity(dt: &DataType, cap: usize) -> Self {
        if matches!(dt, DataType::Utf8 | DataType::Binary) {
            Self::Views {
                binary: *dt == DataType::Binary,
                views: MutableBuffer::with_capacity(cap),
                nulls: Vec::new(),
                has_null: false,
            }
        } else {
            Self::Values(ColumnBuilder::with_capacity(dt, cap))
        }
    }

    pub fn allocated_bytes(&self) -> usize {
        match self {
            Self::Values(builder) => builder.allocated_bytes(),
            Self::Views { views, nulls, .. } => {
                views.capacity() * size_of::<StringView>() + nulls.capacity()
            }
        }
    }

    pub(super) fn append_constant(
        &mut self,
        scalar: &ScalarValue,
        count: usize,
        view: Option<StringView>,
    ) -> exn::Result<(), ExecError> {
        match self {
            Self::Values(builder) => {
                for _ in 0..count {
                    builder
                        .append_scalar(scalar)
                        .map_err(ExecError::from_vector)?;
                }
            }
            Self::Views {
                views,
                nulls,
                has_null,
                ..
            } => {
                let absent = scalar.is_null();
                let len = views.len();
                if absent && !*has_null {
                    nulls.resize(len, 0);
                    *has_null = true;
                }
                if *has_null {
                    nulls.resize(len + count, u8::from(absent));
                }
                views.resize(len + count, view.unwrap_or_default());
            }
        }
        Ok(())
    }

    pub(in crate::operators) fn into_vector(
        self,
        slabs: Option<&Arc<Vec<StringBuffer>>>,
    ) -> Vector {
        match self {
            Self::Values(builder) => builder.finish(),
            Self::Views {
                binary,
                views,
                nulls,
                has_null,
            } => {
                let buffers = Arc::clone(slabs.expect("driver byte-view buffers present"));
                let nulls = build_nulls_from_u8(&nulls, has_null);
                Vector::Flat(if binary {
                    let mut result = MutableBuffer::with_capacity(views.len());
                    for &v in views.iter() {
                        result.push(BinaryView(v));
                    }
                    FlatVector::Binary {
                        views: result.freeze(),
                        buffers,
                        nulls,
                    }
                } else {
                    FlatVector::Utf8 {
                        views: views.freeze(),
                        buffers,
                        nulls,
                        is_ascii: false,
                    }
                })
            }
        }
    }
}

/// Returns `true` when Radix staging should retain `StagePart.hashes` (8 B/row) instead of
/// recomputing hashes per partition during finalize.
///
/// Only narrow fixed-width keys (`<= 3` columns, no `Utf8`/`Binary`/`Variant`) skip staged
/// hashes: SF100 measurements show wall and RSS wins for 2-3 column fixed-width keys (e.g.
/// DS97, DS51, DS23), whereas wide multi-column keys (DS75 7 cols, dictionary-encoded DS67 8
/// cols) regress on recomputed-hash CPU, and 4+ column keys are unmeasured.
pub(in super::super) fn radix_stage_needs_hashes(key_types: &[DataType]) -> bool {
    key_types.len() > 3
        || key_types
            .iter()
            .any(|dt| matches!(dt, DataType::Utf8 | DataType::Binary | DataType::Variant))
}

pub(in crate::operators) fn fill_row_hashes(
    part: &mut StagePart,
    packed: Option<&packed::Packed>,
    has_static_layout: bool,
    key_vecs: &[Vector],
) -> Vec<u64> {
    let mut hashes = std::mem::take(&mut part.hashes);
    if hashes.is_empty() && part.num_rows > 0 {
        if has_static_layout && let Some(p) = packed {
            p.fill_hashes(&mut hashes);
            return hashes;
        }
        hashes.resize(part.num_rows, 0);
        for (ki, kv) in key_vecs.iter().enumerate() {
            goose_function::hash_key_column(kv, &mut hashes, ki, key_vecs.len());
        }
    }
    hashes
}

pub struct StagePart {
    pub(super) charge: Option<MemoryReservation>,
    pub(in crate::operators) num_rows: usize,
    pub(in crate::operators) hashes: Vec<u64>,
    pub(in crate::operators) key_cols: Vec<StageCol>,
    pub(in crate::operators) arg_cols: Vec<Option<StageCol>>,
}

impl StagePart {
    pub fn allocated_bytes(&self) -> usize {
        self.hashes.capacity() * size_of::<u64>()
            + self.key_cols.capacity() * size_of::<StageCol>()
            + self.arg_cols.capacity() * size_of::<Option<StageCol>>()
            + self
                .key_cols
                .iter()
                .chain(self.arg_cols.iter().flatten())
                .map(StageCol::allocated_bytes)
                .sum::<usize>()
    }

    pub fn new(key_types: &[DataType], arg_types: &[Option<DataType>]) -> Self {
        Self {
            charge: None,
            num_rows: 0,
            hashes: Vec::new(),
            key_cols: key_types
                .iter()
                .map(|dt| StageCol::with_capacity(dt, 0))
                .collect(),
            arg_cols: arg_types
                .iter()
                .map(|opt| opt.as_ref().map(|dt| StageCol::with_capacity(dt, 0)))
                .collect(),
        }
    }
}

pub struct PartitionPiece {
    pub part: StagePart,
    pub(in crate::operators) final_stage: bool,
    pub(in crate::operators) key_utf8_bufs: Arc<Vec<Option<Arc<Vec<StringBuffer>>>>>,
    pub(in crate::operators) arg_utf8_bufs: Arc<Vec<Option<Arc<Vec<StringBuffer>>>>>,
}

impl PartitionPiece {
    // Staged inputs have already evaluated the SQL expressions. On a budget miss,
    // turn each raw row into its one-row partial state. Final-mode inputs already
    // carry partials and can be written directly, including multi-column AVG.
    pub(super) fn for_each_partial(
        self,
        specs: &Arc<Vec<AggSpec>>,
        schema: &Arc<Schema>,
        final_stage: bool,
        batch_size: usize,
        mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let keys: Vec<_> = self
            .part
            .key_cols
            .into_iter()
            .zip(self.key_utf8_bufs.iter())
            .map(|(col, slabs)| col.into_vector(slabs.as_ref()))
            .collect();
        let args: Vec<_> = self
            .part
            .arg_cols
            .into_iter()
            .zip(self.arg_utf8_bufs.iter())
            .map(|(col, slabs)| col.map(|c| c.into_vector(slabs.as_ref())))
            .collect();
        for start in (0..self.part.num_rows).step_by(batch_size.max(1)) {
            let len = (self.part.num_rows - start).min(batch_size.max(1));
            let mut cols: Vec<_> = keys.iter().map(|v| v.slice(start, len)).collect();
            if final_stage {
                cols.extend(args.iter().flatten().map(|v| v.slice(start, len)));
            } else {
                let mut accs = ColumnarAccs::new(specs.clone());
                for _ in 0..len {
                    accs.push_group();
                }
                let gids: Vec<_> = (0..len as u32).collect();
                for ((acc, spec), arg) in accs.cols.iter_mut().zip(specs.iter()).zip(&args) {
                    let arg = arg.as_ref().map(|v| v.slice(start, len));
                    acc.update_grouped(spec, &gids, &[], arg.as_ref());
                }
                cols.extend(accs.emit_columns(0, len, HashAggMode::Partial)?);
            }
            emit(
                RowVector::new_with_rows(schema.clone(), cols, len)
                    .map_err(ExecError::from_vector)?,
            )?;
        }
        Ok(())
    }
}

pub struct DriverRadixStage {
    pub(in crate::operators) saved_local: Option<SavedLocal>,
    pub(super) saved_local_bytes: usize,
    pub(in crate::operators) local_rows_seen: usize,
    pub(super) num_partitions: usize,
    pub(super) store_hashes: bool,
    pub(super) single_null_route: bool,
    pub(super) final_stage: bool,
    pub(super) staged_rows: usize,
    pub(super) next_sample: usize,
    pub(super) key_slabs: Vec<Option<DriverUtf8Slabs>>,
    pub(super) arg_slabs: Vec<Option<DriverUtf8Slabs>>,
    pub(super) parts: Vec<StagePart>,
    pub(super) sealed: Vec<(usize, StagePart)>,
    pub(super) sealed_bytes: usize,
    pub(super) key_types: Vec<DataType>,
    pub(super) arg_types: Vec<Option<DataType>>,
    pub hash_buf: Vec<u64>,
    pub(in super::super) packed_scratch: Option<packed::Packed>,
    pub(super) part_rows: Vec<Vec<usize>>,
}

impl DriverRadixStage {
    #[cfg(feature = "test-utils")]
    pub fn saved_local_table_count(&self) -> usize {
        self.saved_local
            .as_ref()
            .map_or(0, |saved| on_saved!(saved, ts => ts.len()))
    }

    pub fn new(
        saved_local: SavedLocal,
        local_rows_seen: usize,
        key_types: &[DataType],
        arg_types: &[Option<DataType>],
        final_stage: bool,
        num_partitions: usize,
    ) -> Self {
        let num_partitions = num_partitions.max(2).next_power_of_two();
        let store_hashes = radix_stage_needs_hashes(key_types);
        let single_null_route = !matches!(saved_local, SavedLocal::Row(_));
        let saved_local_bytes = saved_local.approx_memory_bytes();
        let key_slabs = key_types
            .iter()
            .map(|dt| {
                matches!(dt, DataType::Utf8 | DataType::Binary).then(DriverUtf8Slabs::default)
            })
            .collect();
        let arg_slabs = arg_types
            .iter()
            .map(|opt| {
                opt.as_ref()
                    .is_some_and(|dt| matches!(dt, DataType::Utf8 | DataType::Binary))
                    .then(DriverUtf8Slabs::default)
            })
            .collect();
        let parts = (0..num_partitions)
            .map(|_| StagePart::new(key_types, arg_types))
            .collect();
        Self {
            saved_local: Some(saved_local),
            saved_local_bytes,
            local_rows_seen,
            num_partitions,
            store_hashes,
            single_null_route,
            final_stage,
            staged_rows: 0,
            next_sample: 4096,
            key_slabs,
            arg_slabs,
            parts,
            sealed: Vec::new(),
            sealed_bytes: 0,
            key_types: key_types.to_vec(),
            arg_types: arg_types.to_vec(),
            hash_buf: Vec::new(),
            packed_scratch: None,
            part_rows: vec![Vec::new(); num_partitions],
        }
    }

    pub fn into_pieces(self) -> impl Iterator<Item = (usize, PartitionPiece)> {
        let freeze = |cols: Vec<Option<DriverUtf8Slabs>>| {
            Arc::new(
                cols.into_iter()
                    .map(|s| s.map(DriverUtf8Slabs::finish))
                    .collect::<Vec<_>>(),
            )
        };
        let final_stage = self.final_stage;
        let key_utf8_bufs = freeze(self.key_slabs);
        let arg_utf8_bufs = freeze(self.arg_slabs);
        self.sealed
            .into_iter()
            .chain(self.parts.into_iter().enumerate())
            .filter(|(_, p)| p.num_rows > 0)
            .map(move |(p, part)| {
                (
                    p,
                    PartitionPiece {
                        part,
                        final_stage,
                        key_utf8_bufs: key_utf8_bufs.clone(),
                        arg_utf8_bufs: arg_utf8_bufs.clone(),
                    },
                )
            })
    }

    pub fn sealed_bytes(&self) -> usize {
        self.sealed_bytes
    }

    /// Estimates the worst-case heap growth (including `Vec` doubling transients and newly
    /// adopted string slabs) required to scatter `active_rows` into this driver's radix buffers
    /// before mutating any partition, in O(columns + source_buffers) without per-row scanning.
    pub fn estimate_scatter_growth_bytes(&self, active_rows: usize, key_vecs: &[Vector]) -> usize {
        if active_rows == 0 {
            return 0;
        }
        let hash_bytes = if self.store_hashes {
            active_rows.saturating_mul(size_of::<u64>())
        } else {
            0
        };
        let mut key_vec_bytes = 0usize;
        let mut unadopted_slab_bytes = 0usize;
        for (idx, (vec, dt)) in key_vecs.iter().zip(&self.key_types).enumerate() {
            match dt {
                DataType::Utf8 | DataType::Binary => {
                    key_vec_bytes = key_vec_bytes
                        .saturating_add(active_rows.saturating_mul(size_of::<StringView>()));
                    let slabs = self.key_slabs.get(idx).and_then(Option::as_ref);
                    unadopted_slab_bytes = unadopted_slab_bytes
                        .saturating_add(unadopted_string_buffer_bytes(vec, slabs));
                }
                DataType::Decimal(_, _) | DataType::Variant => {
                    key_vec_bytes = key_vec_bytes.saturating_add(active_rows.saturating_mul(16));
                }
                _ => {
                    key_vec_bytes = key_vec_bytes.saturating_add(active_rows.saturating_mul(8));
                }
            }
        }
        let arg_bytes: usize = self
            .arg_types
            .iter()
            .flatten()
            .map(|dt| match dt {
                DataType::Utf8 | DataType::Binary => active_rows.saturating_mul(32),
                DataType::Decimal(_, _) | DataType::Variant => active_rows.saturating_mul(16),
                _ => active_rows.saturating_mul(8),
            })
            .sum();
        let scratch_bytes = active_rows.saturating_mul(size_of::<usize>().saturating_add(8));
        // Factor of 2 covers worst-case `Vec` capacity doubling across active `StagePart`s;
        // adopted `StringBuffer` slabs are Arc-shared without doubling.
        hash_bytes
            .saturating_add(key_vec_bytes)
            .saturating_add(arg_bytes)
            .saturating_mul(2)
            .saturating_add(scratch_bytes)
            .saturating_add(unadopted_slab_bytes)
    }

    /// Drains all already-sealed radix chunks into `emit`, releasing their heap memory in place
    /// while leaving active partial buffers intact for continued ingestion.
    pub(in super::super) fn spill_sealed_partials(
        &mut self,
        specs: &Arc<Vec<AggSpec>>,
        schema: &Arc<Schema>,
        batch_size: usize,
        mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<usize, ExecError> {
        if self.sealed.is_empty() {
            return Ok(0);
        }
        let snapshot = |cols: &[Option<DriverUtf8Slabs>]| {
            Arc::new(
                cols.iter()
                    .map(|s| s.as_ref().map(|sl| Arc::new(sl.buffers.clone())))
                    .collect::<Vec<_>>(),
            )
        };
        let key_utf8_bufs = snapshot(&self.key_slabs);
        let arg_utf8_bufs = snapshot(&self.arg_slabs);
        let final_stage = self.final_stage;
        let drained = std::mem::take(&mut self.sealed);
        let freed_bytes = self.sealed_bytes;
        self.sealed_bytes = 0;
        let mut spilled_rows = 0usize;
        for (_, part) in drained {
            if part.num_rows == 0 {
                continue;
            }
            spilled_rows = spilled_rows.saturating_add(part.num_rows);
            let piece = PartitionPiece {
                part,
                final_stage,
                key_utf8_bufs: key_utf8_bufs.clone(),
                arg_utf8_bufs: arg_utf8_bufs.clone(),
            };
            piece.for_each_partial(specs, schema, final_stage, batch_size, &mut emit)?;
        }
        self.staged_rows = self.staged_rows.saturating_sub(spilled_rows);
        Ok(freed_bytes)
    }

    pub(in super::super) fn spill_partials(
        mut self,
        specs: &Arc<Vec<AggSpec>>,
        schema: &Arc<Schema>,
        batch_size: usize,
        mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        if let Some(saved) = self.saved_local.take() {
            on_saved!(saved, ts => {
                for t in ts {
                    if t.num_groups > 0 {
                        t.emit_batches_with(schema, &HashAggMode::Partial, batch_size, &mut emit)?;
                    }
                }
            });
        }
        for (_, piece) in self.into_pieces() {
            let final_stage = piece.final_stage;
            piece.for_each_partial(specs, schema, final_stage, batch_size, &mut emit)?;
        }
        Ok(())
    }

    pub(in super::super) fn num_partitions(&self) -> usize {
        self.num_partitions
    }

    pub fn memory_with_slabs(&self, slabs: &mut SharedSlabs) -> usize {
        let saved = self
            .saved_local
            .as_ref()
            .map_or(0, |s| s.approx_memory_bytes_dedup(slabs));
        let mut bytes = self
            .approx_memory_bytes()
            .saturating_sub(self.saved_local_bytes)
            .saturating_add(saved);
        for col in self.key_slabs.iter().chain(&self.arg_slabs).flatten() {
            for buf in &col.buffers {
                buf.visit_allocation(&mut |id, size| {
                    if slabs.insert((id, size), size).is_none() {
                        bytes = bytes.saturating_add(size);
                    }
                });
            }
        }
        bytes
    }

    pub fn approx_memory_bytes(&self) -> usize {
        let mut bytes = self.saved_local_bytes
            + self.hash_buf.capacity() * size_of::<u64>()
            + self
                .packed_scratch
                .as_ref()
                .map_or(0, packed::Packed::allocated_bytes)
            + self.part_rows.capacity() * size_of::<Vec<usize>>()
            + self.parts.capacity() * size_of::<StagePart>();
        bytes += self.sealed_bytes + self.sealed.capacity() * size_of::<(usize, StagePart)>();
        for (part, rows) in self.parts.iter().zip(&self.part_rows) {
            bytes += rows.capacity() * size_of::<usize>() + part.allocated_bytes();
        }
        for col in self.key_slabs.iter().chain(&self.arg_slabs).flatten() {
            bytes += col.buffers.capacity() * size_of::<StringBuffer>()
                + col.id_to_idx.capacity() * size_of::<((usize, usize), u32)>()
                + col
                    .last_arc
                    .as_ref()
                    .map_or(0, |(_, remap, _)| remap.capacity() * size_of::<u32>());
        }
        bytes
    }

    pub(crate) fn has_groups(&self) -> bool {
        self.staged_rows > 0
            || self
                .saved_local
                .as_ref()
                .is_some_and(SavedLocal::has_groups)
    }

    /// Input no longer needs scatter scratch. Carry each staged buffer's private
    /// reservation into its partition so consumption releases that piece immediately.
    pub fn finish_ingest(&mut self, driver: &mut MemoryReservation) -> exn::Result<(), ExecError> {
        self.hash_buf = Vec::new();
        self.packed_scratch = None;
        for rows in &mut self.part_rows {
            *rows = Vec::new();
        }
        if driver.pool().is_some() {
            let mut slabs = SharedSlabs::default();
            let total = self.memory_with_slabs(&mut slabs);
            driver.shrink_to(total.saturating_sub(slabs.values().sum()), slabs);
            for part in self
                .parts
                .iter_mut()
                .chain(self.sealed.iter_mut().map(|(_, part)| part))
            {
                if part.num_rows > 0 {
                    let bytes = part.allocated_bytes().min(driver.bytes());
                    let mut charge =
                        MemoryReservation::new(driver.pool().cloned(), "HashAggRadixInput");
                    charge.take_charge(driver, bytes)?;
                    part.charge = Some(charge);
                }
            }
        }
        Ok(())
    }

    pub(in super::super) fn duplicate_tail(&mut self, active: &[usize]) -> bool {
        if self.staged_rows < self.next_sample {
            return false;
        }
        self.next_sample = self.staged_rows.saturating_add(4096);
        let n = if active.is_empty() {
            self.hash_buf.len()
        } else {
            active.len()
        };
        let sample = n.min(256);
        if sample < 2 {
            return false;
        }
        let mut seen = TableSet::default();
        for i in 0..sample {
            let at = i * n / sample;
            seen.insert(self.hash_buf[if active.is_empty() { at } else { active[at] }]);
        }
        seen.len() * 2 < sample
    }

    /// Lock-free column-wise scatter of one batch into this driver's local radix buffers.
    pub fn scatter_batch(
        &mut self,
        key_vecs: &[Vector],
        arg_vecs: &[Option<Vector>],
        active_indices: &[usize],
        num_rows: usize,
    ) -> exn::Result<(), ExecError> {
        let dictionary_validity;
        let single_nulls = if self.single_null_route {
            match &key_vecs[0] {
                Vector::Flat(f) => f.nulls(),
                Vector::Dictionary(d) if !d.values.may_have_nulls() => d.nulls.as_ref(),
                key @ Vector::Dictionary(_) => {
                    dictionary_validity = key.null_bitmap();
                    dictionary_validity.as_ref()
                }
                _ => None,
            }
        } else {
            None
        };
        let single_const_null = self.single_null_route
            && matches!(&key_vecs[0], Vector::Constant(c) if c.value().is_null());

        let active_count = if active_indices.is_empty() {
            num_rows
        } else {
            active_indices.len()
        };
        self.staged_rows += active_count;
        scatter_partition_rows(
            &mut self.part_rows,
            &self.hash_buf,
            active_indices,
            num_rows,
            single_nulls,
            single_const_null,
            self.num_partitions,
        );

        // A skewed bucket must still be convertible to vectors and spill partials
        // one input batch at a time, including Binary and Variant materialization.
        for (p, rows) in self.part_rows.iter().enumerate() {
            let part = &mut self.parts[p];
            if !rows.is_empty()
                && part.num_rows > 0
                && part.num_rows + rows.len() > num_rows.max(4096)
            {
                self.sealed_bytes += part.allocated_bytes();
                let empty = StagePart::new(&self.key_types, &self.arg_types);
                self.sealed.push((p, std::mem::replace(part, empty)));
            }
        }
        if self.store_hashes {
            for (p, rows) in self.part_rows.iter().enumerate() {
                if rows.is_empty() {
                    continue;
                }
                let dst = &mut self.parts[p];
                dst.num_rows += rows.len();
                dst.hashes.extend(rows.iter().map(|&r| self.hash_buf[r]));
            }
        } else {
            for (p, rows) in self.part_rows.iter().enumerate() {
                self.parts[p].num_rows += rows.len();
            }
        }

        for (ki, kv) in key_vecs.iter().enumerate() {
            scatter_column(
                kv,
                &self.part_rows,
                &mut self.parts,
                self.key_slabs[ki].as_mut(),
                |part| &mut part.key_cols[ki],
            )?;
        }
        for (ai, av) in arg_vecs.iter().enumerate() {
            if let Some(vec) = av {
                scatter_column(
                    vec,
                    &self.part_rows,
                    &mut self.parts,
                    self.arg_slabs[ai].as_mut(),
                    |part| part.arg_cols[ai].as_mut().expect("StageCol present"),
                )?;
            }
        }
        Ok(())
    }
}

pub(super) fn scatter_column(
    vec: &Vector,
    part_rows: &[Vec<usize>],
    parts: &mut [StagePart],
    mut slabs: Option<&mut DriverUtf8Slabs>,
    mut get_col: impl FnMut(&mut StagePart) -> &mut StageCol,
) -> exn::Result<(), ExecError> {
    if parts.is_empty() {
        return Ok(());
    }
    let flat;
    let flat = match vec {
        Vector::Constant(c) => {
            let view = match (c.value(), slabs.as_deref_mut()) {
                (ScalarValue::Utf8(s), Some(sl)) => Some(sl.push_constant(s.as_bytes())),
                (ScalarValue::Binary(b), Some(sl)) => Some(sl.push_constant(b)),
                _ => None,
            };
            for (part, rows) in parts.iter_mut().zip(part_rows) {
                if !rows.is_empty() {
                    get_col(part).append_constant(c.value(), rows.len(), view)?;
                }
            }
            return Ok(());
        }
        Vector::Flat(f) => f,
        Vector::Dictionary(_) => {
            flat = vec.to_flat();
            &flat
        }
    };
    if matches!(get_col(&mut parts[0]), StageCol::Views { .. }) {
        let (source, src_nulls, buffers) = match flat {
            FlatVector::Utf8 {
                views,
                buffers,
                nulls,
                ..
            } => (views.as_slice(), nulls.as_ref(), buffers),
            FlatVector::Binary {
                views,
                buffers,
                nulls,
            } => (BinaryView::byte_views(views), nulls.as_ref(), buffers),
            _ => unreachable!("Expected byte views"),
        };
        let (map, identity) = slabs.expect("byte view slab remap").resolve(buffers);
        match (src_nulls, identity) {
            (None, true) => {
                for (part, rows) in parts.iter_mut().zip(part_rows) {
                    if rows.is_empty() {
                        continue;
                    }
                    let StageCol::Views {
                        views,
                        nulls,
                        has_null,
                        ..
                    } = get_col(part)
                    else {
                        unreachable!("Expected StageCol::Views");
                    };
                    views.extend_exact(rows.iter().map(|&r| source[r]));
                    if *has_null {
                        nulls.resize(views.len(), 0);
                    }
                }
            }
            (None, false) => {
                for (part, rows) in parts.iter_mut().zip(part_rows) {
                    if rows.is_empty() {
                        continue;
                    }
                    let StageCol::Views {
                        views,
                        nulls,
                        has_null,
                        ..
                    } = get_col(part)
                    else {
                        unreachable!("Expected StageCol::Views");
                    };
                    views.extend_exact(rows.iter().map(|&r| remap_view(source[r], map)));
                    if *has_null {
                        nulls.resize(views.len(), 0);
                    }
                }
            }
            (Some(src_nulls), _) => {
                for (part, rows) in parts.iter_mut().zip(part_rows) {
                    if rows.is_empty() {
                        continue;
                    }
                    let StageCol::Views {
                        views,
                        nulls,
                        has_null,
                        ..
                    } = get_col(part)
                    else {
                        unreachable!("Expected StageCol::Views");
                    };
                    views.reserve(rows.len());
                    if *has_null {
                        nulls.reserve(rows.len());
                    }
                    for &row in rows {
                        let absent = !src_nulls.is_set(row);
                        push_null_flag(nulls, has_null, views.len(), absent);
                        views.push(if absent {
                            StringView::default()
                        } else if identity {
                            source[row]
                        } else {
                            remap_view(source[row], map)
                        });
                    }
                }
            }
        }
        return Ok(());
    }
    ColumnBuilder::scatter_rows(flat, parts, part_rows, |part| match get_col(part) {
        StageCol::Values(builder) => builder,
        StageCol::Views { .. } => unreachable!("Expected StageCol::Values"),
    })
    .map_err(ExecError::from_vector)
}

/// Pre-adopts any `StringBuffer` slab shared across multiple drivers in a partition so
/// even driver 0's out-of-line strings never copy bytes into `StringArena::tail`.
pub(in crate::operators) fn pre_adopt_partition_utf8_slabs(
    arena: &mut StringArena,
    pieces: &[PartitionPiece],
    col_idx: usize,
    headroom: usize,
) {
    if pieces.len() < 2 {
        return;
    }
    let Some(first) = pieces[0].key_utf8_bufs[col_idx].as_ref() else {
        return;
    };
    let Some(second) = pieces[1].key_utf8_bufs[col_idx].as_ref() else {
        return;
    };
    if !first.is_empty()
        && first.len() == second.len()
        && first
            .iter()
            .zip(second.iter())
            .all(|(a, b)| a.identity_key() == b.identity_key())
    {
        // Present the identical slab twice so `prepare_batch_input` adopts it zero-copy
        // before driver 0's rows are inserted (respecting `MAX_ADOPTED_INPUT_SLAB_BYTES`).
        arena.prepare_shared_input(first, headroom);
        arena.prepare_shared_input(first, headroom);
    }
}
