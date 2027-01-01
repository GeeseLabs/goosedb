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

//! Parallel build-side payload compaction, concatenation, and pruned column projection.

use std::mem::MaybeUninit;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::hash::TableMap;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;
use parking_lot::Mutex;

use crate::ExecError;
use crate::MemoryPool;
use crate::MemoryReservation;
use crate::pool::MorselThreadPool;

pub(crate) fn partition_row_groups(
    lens: &[usize],
    total_rows: usize,
    workers: usize,
) -> Vec<(usize, usize, usize)> {
    let target = total_rows.div_ceil(workers);
    let mut groups: Vec<(usize, usize, usize)> = Vec::with_capacity(workers);
    let mut g_start = 0usize;
    let mut g_rows = 0usize;
    for (i, &len) in lens.iter().enumerate() {
        g_rows += len;
        if g_rows >= target && groups.len() + 1 < workers && i + 1 < lens.len() {
            groups.push((g_start, i + 1, g_rows));
            g_start = i + 1;
            g_rows = 0;
        }
    }
    if g_start < lens.len() {
        groups.push((g_start, lens.len(), g_rows));
    }
    groups
}

pub fn parallel_copy_slices<T: Copy + Default + Send + Sync + 'static>(
    slices: &[&[T]],
    total_rows: usize,
    drivers: usize,
) -> MutableBuffer<T> {
    let mut out = MutableBuffer::<T>::with_capacity(total_rows);
    if total_rows == 0 {
        return out;
    }
    let pool = MorselThreadPool::current();
    let eff_drivers =
        MorselThreadPool::effective_workers(total_rows, std::mem::size_of::<T>().max(4), drivers);
    let workers = eff_drivers.min(slices.len()).max(1);
    if workers <= 1 {
        let dst = &mut out.spare_capacity_mut()[..total_rows];
        let mut off = 0usize;
        for s in slices {
            dst[off..off + s.len()].write_copy_of_slice(s);
            off += s.len();
        }
        assert_eq!(off, total_rows, "parallel_copy_slices row count mismatch");
        // SAFETY: Every slot in `0..total_rows` was initialized by `write_copy_of_slice`.
        unsafe {
            out.set_len(total_rows);
        }
        return out;
    }

    // Partition slices into `workers` contiguous groups so each worker owns a disjoint
    // `&mut [MaybeUninit<T>]` and faults its own pages in parallel without pre-zeroing.
    let lens: Vec<usize> = slices.iter().map(|s| s.len()).collect();
    let groups = partition_row_groups(&lens, total_rows, workers);

    let mut rem: &mut [MaybeUninit<T>] = &mut out.spare_capacity_mut()[..total_rows];
    let mut dst_chunks: Vec<Mutex<&mut [MaybeUninit<T>]>> = Vec::with_capacity(groups.len());
    for &(_, _, rows) in &groups {
        let (head, tail) = rem.split_at_mut(rows);
        dst_chunks.push(Mutex::new(head));
        rem = tail;
    }
    assert!(
        rem.is_empty(),
        "parallel_copy_slices partition row mismatch"
    );

    pool.scope(groups.len(), &|gid| {
        let (s_start, s_end, rows) = groups[gid];
        let mut dst = dst_chunks[gid].lock();
        let mut off = 0usize;
        for s in &slices[s_start..s_end] {
            dst[off..off + s.len()].write_copy_of_slice(s);
            off += s.len();
        }
        assert_eq!(off, rows, "parallel_copy_slices chunk row mismatch");
    });
    // SAFETY: `groups` partitioned `0..total_rows` into disjoint slices and every worker
    // initialized every element of its assigned slice before `scope` returned.
    unsafe {
        out.set_len(total_rows);
    }
    out
}

enum PreparedUtf8Chunk<'a> {
    Flat {
        views: &'a [StringView],
        nulls: Option<&'a Bitmap>,
        mapping: Vec<u32>,
        identity: bool,
    },
    Dict {
        values: &'a [StringView],
        val_nulls: Option<&'a Bitmap>,
        indices: &'a [u32],
        dict_nulls: Option<&'a Bitmap>,
        mapping: Vec<u32>,
        identity: bool,
    },
    Const {
        view: Option<StringView>,
        len: usize,
    },
}

/// Parallel concatenation for `DataType::Utf8` columns combining `Flat` (inline or out-of-line,
/// nullable or non-null), `Dictionary(Flat(Utf8))`, and `Constant` inputs while preserving exact
/// row order, bit-identical null bitmaps, and `StringBuffer` deduplication. Returns `Ok(None)` for
/// rare shapes (nested dictionaries, empty-value dictionaries, or sparse >64 KiB dictionary slabs)
/// so the caller falls back to `Vector::concat`.
pub fn concat_utf8_parallel(
    col_vecs: &[&Vector],
    total_rows: usize,
    drivers: usize,
) -> exn::Result<Option<Vector>, ExecError> {
    const SPARSE_DICT_SLAB_LIMIT: usize = 64 * 1024;
    let eff_drivers =
        MorselThreadPool::effective_workers(total_rows, std::mem::size_of::<StringView>(), drivers);
    let workers = eff_drivers.min(col_vecs.len()).max(1);
    if workers <= 1 || total_rows == 0 {
        return Ok(None);
    }

    let mut backing: Vec<StringBuffer> = Vec::new();
    let mut known: TableMap<(usize, usize), u32> = TableMap::default();
    let mut register_buffers =
        |buffers: &[StringBuffer]| -> exn::Result<(Vec<u32>, bool), ExecError> {
            let mut mapping = Vec::with_capacity(buffers.len());
            let mut identity = true;
            for (i, buf) in buffers.iter().enumerate() {
                let id = match known.entry(buf.identity_key()) {
                    std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                    std::collections::hash_map::Entry::Vacant(e) => {
                        let id = u32::try_from(backing.len()).map_err(|_| {
                            ExecError::overflow(
                                "Too many UTF-8 backing buffers during build concat",
                            )
                        })?;
                        backing.push(buf.clone());
                        *e.insert(id)
                    }
                };
                if id as usize != i {
                    identity = false;
                }
                mapping.push(id);
            }
            Ok((mapping, identity))
        };

    let mut prepared: Vec<PreparedUtf8Chunk<'_>> = Vec::with_capacity(col_vecs.len());
    let mut lens: Vec<usize> = Vec::with_capacity(col_vecs.len());
    let mut all_ascii = true;
    for &v in col_vecs {
        match v {
            Vector::Flat(FlatVector::Utf8 {
                views,
                buffers,
                nulls,
                is_ascii,
            }) => {
                all_ascii &= *is_ascii;
                let (mapping, identity) = register_buffers(buffers)?;
                lens.push(views.len());
                prepared.push(PreparedUtf8Chunk::Flat {
                    views: views.as_slice(),
                    nulls: nulls.as_ref(),
                    mapping,
                    identity,
                });
            }
            Vector::Dictionary(dict) => {
                let FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls: val_nulls,
                    is_ascii,
                } = dict.values.as_ref()
                else {
                    return Ok(None);
                };
                all_ascii &= *is_ascii;
                if !dict.indices.is_empty() && views.is_empty() {
                    return Ok(None);
                }
                let slab_bytes: usize = buffers.iter().map(|b| b.len()).sum();
                if slab_bytes > SPARSE_DICT_SLAB_LIMIT && dict.indices.len() < views.len() {
                    return Ok(None);
                }
                let (mapping, identity) = register_buffers(buffers)?;
                lens.push(dict.indices.len());
                prepared.push(PreparedUtf8Chunk::Dict {
                    values: views.as_slice(),
                    val_nulls: val_nulls.as_ref(),
                    indices: dict.indices.as_slice(),
                    dict_nulls: dict.nulls.as_ref(),
                    mapping,
                    identity,
                });
            }
            Vector::Constant(cv) => {
                let view = if cv.value().is_null() {
                    None
                } else if let ScalarValue::Utf8(s) = cv.value() {
                    let bytes = s.as_bytes();
                    if bytes.len() <= StringView::INLINE_MAX {
                        Some(StringView::new_inline(bytes))
                    } else {
                        let buf = StringBuffer::from(bytes.to_vec());
                        let (mapping, _) = register_buffers(std::slice::from_ref(&buf))?;
                        Some(
                            StringView::try_new_out_of_line(bytes, mapping[0], 0)
                                .map_err(ExecError::from_vector)?,
                        )
                    }
                } else {
                    return Ok(None);
                };
                lens.push(cv.len);
                prepared.push(PreparedUtf8Chunk::Const { view, len: cv.len });
            }
            _ => return Ok(None),
        }
    }

    let _phase = goose_ir::timeline::phase("parallel utf8 build copy");
    let any_null = col_vecs.iter().any(|v| v.may_have_nulls());
    let groups = partition_row_groups(&lens, total_rows, workers);

    let mut out = MutableBuffer::<StringView>::with_capacity(total_rows);
    let mut rem: &mut [MaybeUninit<StringView>] = &mut out.spare_capacity_mut()[..total_rows];
    let mut dst_chunks: Vec<Mutex<&mut [MaybeUninit<StringView>]>> =
        Vec::with_capacity(groups.len());
    let mut null_chunks: Vec<Mutex<Option<Bitmap>>> = Vec::with_capacity(groups.len());
    for &(_, _, rows) in &groups {
        let (head, tail) = rem.split_at_mut(rows);
        dst_chunks.push(Mutex::new(head));
        null_chunks.push(Mutex::new(None));
        rem = tail;
    }
    assert!(
        rem.is_empty(),
        "concat_utf8_parallel partition row mismatch"
    );

    MorselThreadPool::current().scope(groups.len(), &|gid| {
        let (s_start, s_end, rows) = groups[gid];
        let mut dst = dst_chunks[gid].lock();
        let mut local_nulls = any_null.then(|| MutableBitmap::with_capacity(rows));
        let mut off = 0usize;
        for chunk in &prepared[s_start..s_end] {
            match chunk {
                PreparedUtf8Chunk::Flat {
                    views,
                    nulls,
                    mapping,
                    identity,
                } => {
                    let n = views.len();
                    if *identity {
                        dst[off..off + n].write_copy_of_slice(views);
                    } else {
                        for (d, &v) in dst[off..off + n].iter_mut().zip(views.iter()) {
                            let mut view = v;
                            if !view.is_inline() {
                                let (id, _) = view.out_of_line_loc();
                                view.set_buf_idx(mapping[id as usize]);
                            }
                            d.write(view);
                        }
                    }
                    if let Some(nmb) = &mut local_nulls {
                        nmb.append_range(*nulls, n);
                    }
                    off += n;
                }
                PreparedUtf8Chunk::Dict {
                    values,
                    val_nulls,
                    indices,
                    dict_nulls,
                    mapping,
                    identity,
                } => {
                    let n = indices.len();
                    if dict_nulls.is_none() && val_nulls.is_none() {
                        if *identity {
                            for (d, &idx) in dst[off..off + n].iter_mut().zip(indices.iter()) {
                                d.write(values[idx as usize]);
                            }
                        } else {
                            for (d, &idx) in dst[off..off + n].iter_mut().zip(indices.iter()) {
                                let mut view = values[idx as usize];
                                if !view.is_inline() {
                                    let (id, _) = view.out_of_line_loc();
                                    view.set_buf_idx(mapping[id as usize]);
                                }
                                d.write(view);
                            }
                        }
                        if let Some(nmb) = &mut local_nulls {
                            nmb.append_range(None, n);
                        }
                    } else {
                        for (r, (d, &idx)) in
                            dst[off..off + n].iter_mut().zip(indices.iter()).enumerate()
                        {
                            let outer_valid = dict_nulls.is_none_or(|bm| bm.is_set(r));
                            let valid =
                                outer_valid && val_nulls.is_none_or(|bm| bm.is_set(idx as usize));
                            if valid {
                                let mut view = values[idx as usize];
                                if !*identity && !view.is_inline() {
                                    let (id, _) = view.out_of_line_loc();
                                    view.set_buf_idx(mapping[id as usize]);
                                }
                                d.write(view);
                            } else {
                                d.write(StringView::default());
                            }
                            if let Some(nmb) = &mut local_nulls {
                                nmb.push(valid);
                            }
                        }
                    }
                    off += n;
                }
                PreparedUtf8Chunk::Const { view, len } => {
                    let n = *len;
                    dst[off..off + n].fill(MaybeUninit::new(view.unwrap_or_default()));
                    if let Some(nmb) = &mut local_nulls {
                        if view.is_some() {
                            nmb.append_range(None, n);
                        } else {
                            let all_unset = Bitmap::new_all_unset(n);
                            nmb.append_range(Some(&all_unset), n);
                        }
                    }
                    off += n;
                }
            }
        }
        assert_eq!(off, rows, "concat_utf8_parallel chunk row mismatch");
        if let Some(nmb) = local_nulls {
            *null_chunks[gid].lock() = Some(nmb.freeze());
        }
    });
    // SAFETY: `groups` partitioned `0..total_rows` into disjoint slices and every worker
    // initialized every element of its assigned slice before `scope` returned.
    unsafe {
        out.set_len(total_rows);
    }

    let nulls = any_null.then(|| {
        let mut out_nulls = MutableBitmap::with_capacity(total_rows);
        for chunk in null_chunks {
            if let Some(bm) = chunk.into_inner() {
                out_nulls.append_range(Some(&bm), bm.len());
            }
        }
        out_nulls.freeze()
    });

    Ok(Some(Vector::Flat(FlatVector::Utf8 {
        views: out.freeze(),
        buffers: Arc::new(backing),
        nulls,
        is_ascii: all_ascii,
    })))
}

pub(crate) fn supports_within_column_parallel(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::TimestampMicros
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal(..)
            | DataType::Utf8
    )
}

pub(crate) fn concat_column_fast(
    dt: &DataType,
    col_vecs: &[&Vector],
    total_rows: usize,
    drivers: usize,
) -> exn::Result<Vector, ExecError> {
    // Match the encoded concat paths used by the workspace estimate.
    if dt == &DataType::Utf8
        && (col_vecs.iter().all(|v| matches!(v, Vector::Constant(_)))
            || col_vecs.iter().all(|v| matches!(v, Vector::Dictionary(_))))
    {
        return Vector::concat(dt, col_vecs).map_err(ExecError::from_vector);
    }
    if col_vecs.len() >= 2 && MorselThreadPool::effective_workers(total_rows, 8, drivers) > 1 {
        if col_vecs.iter().any(|v| v.data_type() != *dt) {
            return Err(exn::Exn::new(ExecError::type_mismatch(
                "Type mismatch during hash join column concat",
            )));
        }
        macro_rules! primitive {
            ($variant:ident $(, $field:ident = $value:expr)*) => {{
                let mut slices = Vec::with_capacity(col_vecs.len());
                let mut nullable = false;
                for v in col_vecs {
                    if let Vector::Flat(FlatVector::$variant { values, nulls, .. }) = v {
                        nullable |= nulls.is_some();
                        slices.push(values.as_slice());
                    } else {
                        return Vector::concat(dt, col_vecs).map_err(ExecError::from_vector);
                    }
                }
                let nulls = nullable.then(|| {
                    let mut out = MutableBitmap::with_capacity(total_rows);
                    for v in col_vecs {
                        if let Vector::Flat(FlatVector::$variant { nulls, .. }) = v {
                            out.append_range(nulls.as_ref(), v.len());
                        }
                    }
                    out.freeze()
                });
                let values = parallel_copy_slices(&slices, total_rows, drivers).freeze();
                return Ok(Vector::Flat(FlatVector::$variant { values, nulls, $($field: $value,)* }));
            }}
        }
        match dt {
            DataType::Int32 => primitive!(Int32),
            DataType::Int64 => primitive!(Int64),
            DataType::Date32 => primitive!(Date32),
            DataType::TimestampMicros => primitive!(TimestampMicros),
            DataType::Float32 => primitive!(Float32),
            DataType::Float64 => primitive!(Float64),
            DataType::Decimal(p, s) => primitive!(Decimal128, precision = *p, scale = *s),
            DataType::Utf8 => {
                if let Some(vec) = concat_utf8_parallel(col_vecs, total_rows, drivers)? {
                    return Ok(vec);
                }
            }
            _ => {}
        }
    }
    Vector::concat(dt, col_vecs).map_err(ExecError::from_vector)
}

pub(crate) fn compact_batches_fast(batches: Vec<RowVector>, drivers: usize) -> Vec<RowVector> {
    let total_raw: usize = batches.iter().map(|b| b.num_rows).sum();
    let needs_compact = batches.iter().any(|b| b.selection.is_some());
    if !needs_compact {
        return batches.into_iter().filter(|b| b.num_rows > 0).collect();
    }
    let workers = MorselThreadPool::effective_workers(total_raw, 8, drivers);
    if workers <= 1 || batches.len() < 4 {
        return batches
            .into_iter()
            .map(RowVector::into_compact)
            .filter(|b| b.num_rows > 0)
            .collect();
    }
    // Move each batch out of its slot before compacting so uncompacted backing buffers
    // are released as each worker finishes rather than remaining pinned until the whole map ends.
    let slots: Vec<Mutex<Option<RowVector>>> =
        batches.into_iter().map(|b| Mutex::new(Some(b))).collect();
    MorselThreadPool::current()
        .map(slots.len(), workers, |i| {
            slots[i]
                .lock()
                .take()
                .expect("each batch slot visited once")
                .into_compact()
        })
        .into_iter()
        .filter(|b| b.num_rows > 0)
        .collect()
}

pub(crate) fn should_use_column_parallel(
    col_vecs: &[Vec<Vector>],
    out_schema: &Schema,
    orig_cols: &[usize],
    num_batches: usize,
    total_rows: usize,
    drivers: usize,
) -> bool {
    let workers = MorselThreadPool::effective_workers(total_rows, 8, drivers).min(orig_cols.len());
    let all_within_parallel = (0..orig_cols.len())
        .all(|slot| supports_within_column_parallel(&out_schema.field(slot).data_type));
    workers > 1
        && (!all_within_parallel || num_batches < workers)
        && orig_cols
            .iter()
            .all(|&col| col_vecs[col].iter().all(|v| matches!(v, Vector::Flat(_))))
}

pub fn estimate_column_concat_bytes(
    dt: &DataType,
    col_vecs: &[Vector],
    total_rows: usize,
) -> usize {
    if total_rows == 0 || col_vecs.is_empty() {
        return 0;
    }
    debug_assert_eq!(col_vecs[0].data_type(), *dt);
    crate::operators::window::concat_workspace_bytes(col_vecs)
}

pub(crate) fn shared_string_buffer_bytes<'a>(vecs: impl IntoIterator<Item = &'a Vector>) -> usize {
    let mut seen = goose_ir::hash::TableSet::default();
    let mut total = 0usize;
    for vec in vecs {
        if let Vector::Flat(FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. }) =
            vec
        {
            for buf in buffers.iter() {
                buf.visit_allocation(&mut |id, bytes| {
                    if seen.insert(id) {
                        total = total.saturating_add(bytes);
                    }
                });
            }
        }
    }
    total
}

pub(crate) fn deduplicated_vector_bytes<'a>(vecs: impl IntoIterator<Item = &'a Vector>) -> usize {
    let mut seen = goose_ir::hash::TableSet::default();
    let mut total = 0usize;
    for vec in vecs {
        vec.visit_allocations(&mut |id, bytes| {
            if seen.insert(id) {
                total = total.saturating_add(bytes);
            }
        });
    }
    total
}

pub(crate) fn concat_projected_columns_owned(
    col_vecs: &mut [Vec<Vector>],
    out_schema: Arc<Schema>,
    orig_cols: &[usize],
    num_batches: usize,
    total_rows: usize,
    drivers: usize,
) -> exn::Result<RowVector, ExecError> {
    let workers = MorselThreadPool::effective_workers(total_rows, 8, drivers).min(orig_cols.len());
    // Prefer full within-column parallelism across all `drivers` when there are enough batches and
    // every column type supports `concat_column_fast` (saturating all cores even for 2-7 column
    // tables with mixed Flat/Dictionary inputs without multiplying dictionary workspaces). This
    // also frees each column's input buffers immediately after concatenation so peak memory adds
    // only one column in flight instead of duplicating the entire build table.
    let use_column_parallel = should_use_column_parallel(
        col_vecs,
        &out_schema,
        orig_cols,
        num_batches,
        total_rows,
        drivers,
    );
    let cols = if use_column_parallel {
        let slots: Vec<Mutex<Vec<Vector>>> = orig_cols
            .iter()
            .map(|&col| Mutex::new(std::mem::take(&mut col_vecs[col])))
            .collect();
        MorselThreadPool::current()
            .map(orig_cols.len(), workers, |slot| {
                let dt = &out_schema.field(slot).data_type;
                let inputs = std::mem::take(&mut *slots[slot].lock());
                let refs: Vec<&Vector> = inputs.iter().collect();
                let out = concat_column_fast(dt, &refs, total_rows, 1);
                drop(refs);
                drop(inputs);
                out
            })
            .into_iter()
            .collect::<exn::Result<_, _>>()?
    } else {
        let col_drivers = if MorselThreadPool::effective_workers(total_rows, 8, drivers) > 1 {
            drivers
        } else {
            1
        };
        let mut cols = Vec::with_capacity(orig_cols.len());
        for (slot, &orig) in orig_cols.iter().enumerate() {
            let dt = &out_schema.field(slot).data_type;
            let inputs = std::mem::take(&mut col_vecs[orig]);
            let refs: Vec<&Vector> = inputs.iter().collect();
            let out = concat_column_fast(dt, &refs, total_rows, col_drivers)?;
            drop(refs);
            drop(inputs);
            cols.push(out);
        }
        cols
    };
    RowVector::new_with_rows(out_schema, cols, total_rows).map_err(ExecError::from_vector)
}

pub(crate) struct RightOutputPlan {
    pub(crate) kept_orig: Vec<usize>,
    pub(crate) right_col_map: Option<Vec<usize>>,
    pub(crate) kept_schema: Arc<Schema>,
}

pub(crate) fn plan_right_output_columns(
    build_schema: &Arc<Schema>,
    right_output_indices: Option<&[usize]>,
) -> exn::Result<RightOutputPlan, ExecError> {
    let Some(r_idxs) = right_output_indices else {
        let all_cols: Vec<usize> = (0..build_schema.len()).collect();
        return Ok(RightOutputPlan {
            kept_orig: all_cols,
            right_col_map: None,
            kept_schema: Arc::clone(build_schema),
        });
    };
    let mut slot_map = vec![usize::MAX; build_schema.len()];
    let mut kept_orig = Vec::new();
    for &orig in r_idxs {
        if orig < build_schema.len() && slot_map[orig] == usize::MAX {
            slot_map[orig] = kept_orig.len();
            kept_orig.push(orig);
        }
    }
    let kept_schema = Arc::new(build_schema.project(&kept_orig).map_err(ExecError::from)?);
    Ok(RightOutputPlan {
        kept_orig,
        right_col_map: Some(slot_map),
        kept_schema,
    })
}

pub(crate) fn transpose_needed_columns(
    compacted: Vec<RowVector>,
    num_cols: usize,
    kept_orig: &[usize],
    extra_key_cols: &[usize],
) -> Vec<Vec<Vector>> {
    let num_batches = compacted.len();
    let mut needed = vec![false; num_cols];
    for &c in kept_orig {
        needed[c] = true;
    }
    for &c in extra_key_cols {
        needed[c] = true;
    }
    let mut col_vecs: Vec<Vec<Vector>> = (0..num_cols)
        .map(|c| {
            if needed[c] {
                Vec::with_capacity(num_batches)
            } else {
                Vec::new()
            }
        })
        .collect();
    for batch in compacted {
        for (c, vec) in batch.columns.into_iter().enumerate() {
            if needed[c] {
                col_vecs[c].push(vec);
            }
        }
    }
    col_vecs
}

#[cfg(feature = "test-utils")]
pub fn build_pruned_right_batch(
    compacted: &[RowVector],
    build_schema: &Arc<Schema>,
    right_output_indices: Option<&[usize]>,
    drivers: usize,
) -> exn::Result<(RowVector, Option<Vec<usize>>, usize), ExecError> {
    let total_rows = compacted.iter().try_fold(0usize, |rows, batch| {
        rows.checked_add(batch.num_rows)
            .ok_or_else(|| ExecError::overflow("Hash join build row count overflow"))
    })?;
    if total_rows > crate::operators::hash_join::EMPTY_BUCKET as usize {
        return Err(exn::Exn::new(ExecError::overflow(
            "Hash join build has too many rows for its row IDs",
        )));
    }
    let RightOutputPlan {
        kept_orig,
        right_col_map,
        kept_schema,
    } = plan_right_output_columns(build_schema, right_output_indices)?;
    let num_batches = compacted.len();
    let build_batch = if total_rows == 0 {
        RowVector::empty(kept_schema)
    } else if kept_orig.is_empty() {
        RowVector::new_with_rows(kept_schema, vec![], total_rows).map_err(ExecError::from_vector)?
    } else if num_batches == 1 {
        let cols: Vec<Vector> = kept_orig
            .iter()
            .map(|&ci| compacted[0].columns[ci].clone())
            .collect();
        RowVector::new_with_rows(kept_schema, cols, total_rows).map_err(ExecError::from_vector)?
    } else {
        let mut col_vecs =
            transpose_needed_columns(compacted.to_vec(), build_schema.len(), &kept_orig, &[]);
        concat_projected_columns_owned(
            &mut col_vecs,
            kept_schema,
            &kept_orig,
            num_batches,
            total_rows,
            drivers,
        )?
    };
    Ok((build_batch, right_col_map, total_rows))
}

// Track only non-borrowed outputs, so unrelated input slabs cannot grow
// the bookkeeping. A sorted list has a known capacity before allocation.
pub fn retained_key_bytes(batch: &RowVector, keys: &[Vector]) -> exn::Result<usize, ExecError> {
    let owned = || {
        keys.iter().filter(|key| {
            let id = key.storage_identity();
            !batch
                .columns
                .iter()
                .any(|col| id.is_some() && col.storage_identity() == id)
        })
    };
    let mut count = 0usize;
    for key in owned() {
        key.visit_allocations(&mut |_, _| count += 1);
    }
    if count == 0 {
        return Ok(0);
    }
    let mut guard = goose_vector::eval_memory::EvalScratchGuard::default();
    guard
        .try_reserve_total(count.saturating_mul(size_of::<(usize, usize)>()))
        .map_err(ExecError::from_vector)?;
    let mut allocations = Vec::with_capacity(count);
    for key in owned() {
        key.visit_allocations(&mut |id, bytes| allocations.push((id, bytes)));
    }
    allocations.sort_unstable_by_key(|a| a.0);
    allocations.dedup_by_key(|a| a.0);
    batch.visit_allocations(|id, _| {
        if let Ok(i) = allocations.binary_search_by_key(&id, |a| a.0) {
            allocations[i].1 = 0;
        }
    });
    Ok(allocations.into_iter().map(|a| a.1).sum())
}

// Kernel scopes are thread-local. Transfer each worker's live output charge
// to the key owner before returning the vector to the collecting thread.
pub(crate) struct KeyMemory {
    pool: Option<Arc<MemoryPool>>,
    pub(crate) charge: Mutex<MemoryReservation>,
}

impl KeyMemory {
    pub fn new(pool: Option<&Arc<MemoryPool>>) -> Self {
        Self {
            pool: pool.cloned(),
            charge: Mutex::new(MemoryReservation::new(pool.cloned(), "HashJoin keys")),
        }
    }

    pub fn eval(
        &self,
        batch: &RowVector,
        f: impl FnOnce() -> exn::Result<Vector, ExecError>,
    ) -> exn::Result<Vector, ExecError> {
        let scope = self
            .pool
            .as_ref()
            .and_then(MemoryPool::enter_eval_memory_scope);
        let key = f()?;
        if scope.is_some() {
            let retained = retained_key_bytes(batch, std::slice::from_ref(&key))?;
            self.charge.lock().absorb_eval_scope(scope, retained)?;
        }
        Ok(key)
    }
}

pub(crate) fn optional_build<T>(
    result: exn::Result<Option<T>, ExecError>,
) -> exn::Result<Option<T>, ExecError> {
    match result {
        Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => Ok(None),
        other => other,
    }
}
