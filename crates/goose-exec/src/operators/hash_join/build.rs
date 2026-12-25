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

use std::mem::MaybeUninit;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use fastant::Instant;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::hash::TableMap;
use goose_vector::Bitmap;
use goose_vector::BloomFilter;
use goose_vector::EXACT_BITSET_MAX_SPAN;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::RuntimeFilterKind;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;
use parking_lot::Mutex;

use super::HashJoinTable;
use super::RF_DEFAULT_SELECTIVITY;
use super::direct_memory_budget_from_pool;
use super::filter::IntKeyChunk;
use super::filter::IntKeySource;
use super::filter::fill_exact_bitset_chunks;
use super::filter::visit_int_chunk;
use super::lookup::Lookup;
use super::rf_memory_budget_from_pool;
use super::tuple_store::TupleContainer;
use super::tuple_store::TupleLayout;
use super::tuple_store::estimate_tuple_container_bytes;
use crate::config::FastPath;

/// Minimum active build row count before packing a multi-column build payload into
/// `TupleContainer`. Small dimension tables (`<= 16_384` rows, including multi-batch
/// parallel scans or filtered inputs) remain columnar so downstream build-side
/// dictionary encoding and natural-key uniqueness fast paths stay active.
const TUPLE_STORE_MIN_ROWS: usize = 16_384;
use crate::config::FastPathSwitches;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::estimate_batches_bytes;
use crate::metrics::OperatorMetrics;
use crate::operators::exchange::KeyPrograms;
use crate::operators::exchange::PreparedFilter;
use crate::operators::exchange::PreparedValue;
use crate::pool::MorselThreadPool;

type BuildKeyStats = exn::Result<Option<(Option<Vector>, i64, i64, usize)>, ExecError>;

fn partition_row_groups(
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
    let pool = MorselThreadPool::global();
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
    for &v in col_vecs {
        match v {
            Vector::Flat(FlatVector::Utf8 {
                views,
                buffers,
                nulls,
            }) => {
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
                } = dict.values.as_ref()
                else {
                    return Ok(None);
                };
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

    MorselThreadPool::global().scope(groups.len(), &|gid| {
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
    })))
}

fn supports_within_column_parallel(dt: &DataType) -> bool {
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

fn concat_column_fast(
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

fn compact_batches_fast(batches: Vec<RowVector>, drivers: usize) -> Vec<RowVector> {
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
    MorselThreadPool::global()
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

fn should_use_column_parallel(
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

fn shared_string_buffer_bytes<'a>(vecs: impl IntoIterator<Item = &'a Vector>) -> usize {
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

fn deduplicated_vector_bytes<'a>(vecs: impl IntoIterator<Item = &'a Vector>) -> usize {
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

fn concat_projected_columns_owned(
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
        MorselThreadPool::global()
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

struct RightOutputPlan {
    kept_orig: Vec<usize>,
    right_col_map: Option<Vec<usize>>,
    kept_schema: Arc<Schema>,
}

fn plan_right_output_columns(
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

fn transpose_needed_columns(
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
    if total_rows > super::EMPTY_BUCKET as usize {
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
struct KeyMemory {
    pool: Option<Arc<MemoryPool>>,
    charge: Mutex<MemoryReservation>,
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

fn optional_build<T>(
    result: exn::Result<Option<T>, ExecError>,
) -> exn::Result<Option<T>, ExecError> {
    match result {
        Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => Ok(None),
        other => other,
    }
}

fn try_build_typed_exact_rf(
    batches: &[RowVector],
    build_key_expr: &Expr,
    join_type: JoinType,
    probe_col: (&str, &DataType),
    estimated_selectivity: f64,
    metrics: &Arc<OperatorMetrics>,
    charge: &mut MemoryReservation,
) -> exn::Result<Option<RuntimeFilter>, ExecError> {
    let (probe_col_name, probe_col_type) = probe_col;
    let start = Instant::now();
    let rows = batches.iter().map(RowVector::active_rows).sum::<usize>();
    let budget = rf_memory_budget_from_pool(charge.pool());
    if BloomFilter::estimated_bytes(rows) > budget {
        return Ok(None);
    }
    let scratch = rows.saturating_mul(16);
    let max_filter = BloomFilter::estimated_bytes(rows)
        .saturating_mul(4)
        .max(8192)
        .min(((EXACT_BITSET_MAX_SPAN as usize) + 1).div_ceil(8))
        .min(budget);
    if charge
        .try_resize(scratch.saturating_add(max_filter))
        .is_err()
    {
        return Ok(None);
    }
    let program = PreparedValue::new(charge.pool());
    let memory = KeyMemory::new(charge.pool());
    let vectors = batches
        .iter()
        .filter(|b| b.active_rows() > 0)
        .map(|b| {
            let key = memory.eval(b, || program.eval(build_key_expr, &b.compact(), None))?;
            memory
                .charge
                .lock()
                .try_grow(crate::operators::window::flatten_workspace_bytes(&key))?;
            key.try_to_flat_shared().map_err(ExecError::from_vector)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let Some(rf) = RuntimeFilter::from_key_vectors_with_budget(
        probe_col_name,
        probe_col_type,
        &vectors,
        budget,
    )
    .filter(RuntimeFilter::is_exact) else {
        charge.clear();
        return Ok(None);
    };
    if join_type == JoinType::Inner {
        let valid = vectors
            .iter()
            .map(|v| v.nulls().map_or(v.len(), Bitmap::count_ones))
            .sum::<usize>();
        let distinct = match &rf.kind {
            RuntimeFilterKind::Empty => 0,
            RuntimeFilterKind::Int {
                width: goose_vector::IntFilterWidth::Int64,
                membership: goose_vector::IntMembership::Exact(set),
                ..
            } => set.cardinality(),
            _ => {
                charge.clear();
                return Ok(None);
            }
        };
        if valid != distinct {
            charge.clear();
            return Ok(None);
        }
    }
    metrics.add_rows_in(rows as u64);
    metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
    charge.try_resize(rf.allocated_bytes())?;
    Ok(Some(rf.with_selectivity(estimated_selectivity)))
}

/// Builds an existence-only exact integer bitset lookup for residual-free `LeftSemi` /
/// `LeftAnti` joins directly from incoming build batches, bypassing `compact_batches_fast`,
/// `build_pruned_right_batch`, `concat_column_fast`, and hash bucket/chain allocation.
/// Returns `Ok(None)` when the key is not a supported integer type or its domain is too
/// sparse for a compact bitset, allowing the caller to fall back to the general hash table.
#[expect(
    clippy::too_many_arguments,
    reason = "Constructs HashJoinTable directly when the existence-only bitset path succeeds"
)]
fn try_build_existence_int_bitset(
    batches: &[RowVector],
    build_schema: &Arc<Schema>,
    build_key_expr: &Expr,
    join_type: JoinType,
    null_eq: bool,
    drivers: usize,
    max_direct_bytes: usize,
    input_bytes: usize,
    flow_build_bytes: u64,
    rf_memory_budget: usize,
    memory_pool: &Option<Arc<MemoryPool>>,
    metrics: &Arc<OperatorMetrics>,
    reservation: &mut BuildCharge<'_>,
    t0: Instant,
) -> exn::Result<Option<HashJoinTable>, ExecError> {
    let Ok(key_dt) = build_key_expr.data_type(build_schema) else {
        return Ok(None);
    };
    if !matches!(
        key_dt,
        DataType::Int32 | DataType::Date32 | DataType::Int64 | DataType::TimestampMicros
    ) {
        return Ok(None);
    }
    let total_active: usize = batches.iter().map(RowVector::active_rows).sum();
    if total_active == 0 {
        return Ok(None);
    }

    let program = PreparedValue::new(memory_pool.as_ref());
    let memory = KeyMemory::new(memory_pool.as_ref());
    let eval_batch_minmax = |b: &RowVector| -> BuildKeyStats {
        if b.active_rows() == 0 {
            return Ok(Some((None, i64::MAX, i64::MIN, 0)));
        }
        let kv = memory.eval(b, || program.eval(build_key_expr, b, b.selection.as_ref()))?;
        if kv.data_type() != key_dt {
            return Ok(None);
        }
        let (mut lo, mut hi, mut cnt) = (i64::MAX, i64::MIN, 0usize);
        let chunk = IntKeyChunk::new(
            IntKeySource::Vector(&kv),
            b.selection.as_ref(),
            0..b.num_rows,
        );
        if visit_int_chunk(&chunk, false, |v| {
            lo = lo.min(v);
            hi = hi.max(v);
            cnt += 1;
            true
        })
        .is_none()
        {
            return Ok(None);
        }
        Ok(Some((Some(kv), lo, hi, cnt)))
    };

    let use_parallel_scan =
        batches.len() >= 2 && MorselThreadPool::effective_workers(total_active, 8, drivers) > 1;
    let batch_stats: Vec<BuildKeyStats> = if use_parallel_scan {
        MorselThreadPool::global().map(batches.len(), drivers.min(batches.len()), |bi| {
            eval_batch_minmax(&batches[bi])
        })
    } else {
        batches.iter().map(eval_batch_minmax).collect()
    };

    let mut eval_keys = Vec::with_capacity(batches.len());
    let mut min_k = i64::MAX;
    let mut max_k = i64::MIN;
    let mut valid_cnt = 0usize;
    for (bi, stat) in batch_stats.into_iter().enumerate() {
        let Some((kv, lo, hi, cnt)) = stat? else {
            return Ok(None);
        };
        if cnt > 0 {
            min_k = min_k.min(lo);
            max_k = max_k.max(hi);
            valid_cnt += cnt;
            eval_keys.push((
                kv.expect("non-empty batch key"),
                batches[bi].selection.clone(),
            ));
        }
    }

    let empty_batch = RowVector::empty(Arc::new(Schema::empty()));
    let placeholder_res = MemoryReservation::new(None, "Placeholder");
    let null_matches = null_eq && valid_cnt < total_active;
    if valid_cnt == 0 {
        if flow_build_bytes != 0 {
            metrics.add_bytes_in(flow_build_bytes);
        }
        metrics.add_rows_in(total_active as u64);
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        let index = if null_matches {
            Lookup::null_only_existence(key_dt, total_active)
        } else {
            Lookup::empty_existence(total_active)
        };
        return Ok(Some(HashJoinTable {
            build_batch: empty_batch,
            tuple_store: None,
            right_col_map: None,
            index: Some(index),
            composite_bloom: None,
            range: None,
            probe_programs: Default::default(),
            probe_pool: memory_pool.clone(),
            residual: PreparedFilter::new(memory_pool.as_ref()),
            rf_reservation: Mutex::new(MemoryReservation::new(
                memory_pool.clone(),
                "RuntimeFilter",
            )),
            rf_pool: memory_pool.clone(),
            build_key_col: None,
            matched_build: Vec::new(),
            unmatched_build: None,
            drivers,
            rf_memory_budget,
            fast_paths: FastPathSwitches::default(),
            join_type,
            metrics: Arc::clone(metrics),
            _reservation: placeholder_res,
        }));
    }

    let Some(bitset_bytes) =
        super::lookup::existence_bitset_bytes(min_k.abs_diff(max_k), valid_cnt, max_direct_bytes)
    else {
        return Ok(None);
    };

    reservation.resize(input_bytes.saturating_add(bitset_bytes))?;
    let parallel_fill = use_parallel_scan && eval_keys.len() >= 2 && valid_cnt >= 16_384;

    let chunks: Vec<_> = eval_keys
        .iter()
        .map(|(kv, sel)| IntKeyChunk::new(IntKeySource::Vector(kv), sel.as_ref(), 0..kv.len()))
        .collect();
    let Some(words) =
        fill_exact_bitset_chunks(&chunks, (min_k, max_k), false, false, parallel_fill, None)
    else {
        let _ = reservation.resize(input_bytes);
        return Ok(None);
    };

    if flow_build_bytes != 0 {
        metrics.add_bytes_in(flow_build_bytes);
    }
    metrics.add_rows_in(total_active as u64);
    metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
    Ok(Some(HashJoinTable {
        build_batch: empty_batch,
        tuple_store: None,
        right_col_map: None,
        index: Some(Lookup::from_int_bitset(
            min_k,
            max_k,
            key_dt,
            Arc::new(words),
            total_active,
            null_matches,
        )),
        composite_bloom: None,
        range: None,
        probe_programs: Default::default(),
        probe_pool: memory_pool.clone(),
        residual: PreparedFilter::new(memory_pool.as_ref()),
        rf_reservation: Mutex::new(MemoryReservation::new(memory_pool.clone(), "RuntimeFilter")),
        rf_pool: memory_pool.clone(),
        build_key_col: None,
        matched_build: Vec::new(),
        unmatched_build: None,
        drivers,
        rf_memory_budget,
        fast_paths: FastPathSwitches::default(),
        join_type,
        metrics: Arc::clone(metrics),
        _reservation: placeholder_res,
    }))
}

/// Caller's build-input memory reservation passed into `HashJoinTable::build_with_input_charge`.
///
/// Set `retained = true` when the caller keeps its own handle to `batches` (e.g., for Grace-spill
/// fallback if the in-memory build exceeds the pool limit) so transient copies and the lookup
/// table account for the pinned input buffers.
pub struct InputCharge<'a> {
    pub reservation: &'a mut MemoryReservation,
    pub retained: bool,
}

/// Borrows a collector's charge while attempting to build an index. Keeping the
/// loan reserved until success makes rollback atomic even under parallel builds.
struct BuildCharge<'a> {
    reservation: Option<MemoryReservation>,
    lender: Option<&'a mut MemoryReservation>,
    loan_bytes: usize,
    input_retained: bool,
}

impl<'a> BuildCharge<'a> {
    pub fn new(
        pool: Option<Arc<MemoryPool>>,
        input_charge: Option<InputCharge<'a>>,
        input_bytes: usize,
    ) -> exn::Result<Self, ExecError> {
        let mut reservation = MemoryReservation::new(pool, "HashJoinBuild");
        let (mut lender, input_retained) = match input_charge {
            Some(InputCharge {
                reservation,
                retained,
            }) => (Some(reservation), retained),
            None => (None, false),
        };
        let loan_bytes = if let Some(lender) = lender.as_deref_mut() {
            let loan = lender.bytes().min(input_bytes);
            reservation.take_charge(lender, input_bytes)?;
            loan
        } else {
            reservation.try_grow(input_bytes)?;
            0
        };
        Ok(Self {
            reservation: Some(reservation),
            lender,
            loan_bytes,
            input_retained,
        })
    }

    fn retains_input(&self) -> bool {
        self.input_retained
    }

    fn resize(&mut self, bytes: usize) -> exn::Result<(), ExecError> {
        self.reservation
            .as_mut()
            .expect("build charge")
            .try_resize(bytes.max(self.loan_bytes))
    }

    pub fn finish(mut self, bytes: usize) -> exn::Result<MemoryReservation, ExecError> {
        self.resize(bytes)?;
        self.lender = None;
        let mut reservation = self.reservation.take().expect("build charge");
        reservation.shrink(reservation.bytes().saturating_sub(bytes));
        Ok(reservation)
    }
}

impl Drop for BuildCharge<'_> {
    fn drop(&mut self) {
        if let Some(lender) = self.lender.take() {
            lender
                .take_charge(
                    self.reservation.as_mut().expect("build charge"),
                    self.loan_bytes,
                )
                .expect("restoring a held input charge cannot require new memory");
        }
    }
}

impl HashJoinTable {
    #[cfg(feature = "test-utils")]
    pub fn build(
        batches: Vec<RowVector>,
        build_schema: Arc<Schema>,
        build_key_exprs: &[Expr],
        join_type: JoinType,
        right_output_indices: Option<&[usize]>,
        metrics: Arc<OperatorMetrics>,
    ) -> exn::Result<Self, ExecError> {
        Self::build_with_drivers(
            batches,
            build_schema,
            build_key_exprs,
            join_type,
            right_output_indices,
            metrics,
            MorselThreadPool::global().num_workers(),
        )
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn build_with_drivers(
        batches: Vec<RowVector>,
        build_schema: Arc<Schema>,
        build_key_exprs: &[Expr],
        join_type: JoinType,
        right_output_indices: Option<&[usize]>,
        metrics: Arc<OperatorMetrics>,
        drivers: usize,
    ) -> exn::Result<Self, ExecError> {
        Self::build_with_drivers_and_pool(
            batches,
            build_schema,
            build_key_exprs,
            join_type,
            right_output_indices,
            metrics,
            drivers,
            None,
            &[],
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Mirrors HashJoinTable::build_with_drivers plus the optional query MemoryPool"
    )]
    pub fn build_with_drivers_and_pool(
        batches: Vec<RowVector>,
        build_schema: Arc<Schema>,
        build_key_exprs: &[Expr],
        join_type: JoinType,
        right_output_indices: Option<&[usize]>,
        metrics: Arc<OperatorMetrics>,
        drivers: usize,
        memory_pool: Option<Arc<MemoryPool>>,
        null_equals_null: &[bool],
    ) -> exn::Result<Self, ExecError> {
        Self::build_with_input_charge(
            batches,
            build_schema,
            build_key_exprs,
            join_type,
            right_output_indices,
            metrics,
            drivers,
            memory_pool,
            None,
            null_equals_null,
            &FastPathSwitches::default(),
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Transfer the previous build-side charge into the join table"
    )]
    pub fn build_with_input_charge(
        batches: Vec<RowVector>,
        build_schema: Arc<Schema>,
        build_key_exprs: &[Expr],
        join_type: JoinType,
        right_output_indices: Option<&[usize]>,
        metrics: Arc<OperatorMetrics>,
        drivers: usize,
        memory_pool: Option<Arc<MemoryPool>>,
        input_charge: Option<InputCharge<'_>>,
        null_equals_null: &[bool],
        fast_paths: &FastPathSwitches,
    ) -> exn::Result<Self, ExecError> {
        let drivers = drivers.max(1).min(MorselThreadPool::global().num_workers());
        let t0 = Instant::now();
        if join_type.appends_subquery_value() {
            return Err(exn::Exn::new(ExecError::internal(
                "Scalar and mark joins require the subquery join executor",
            )));
        }
        let rf_memory_budget = rf_memory_budget_from_pool(memory_pool.as_ref());
        let max_direct_bytes = direct_memory_budget_from_pool(memory_pool.as_ref());
        let flow_build_bytes = if crate::flow::is_active() {
            batches
                .iter()
                .map(|b| b.decoded_bytes() as u64)
                .sum::<u64>()
        } else {
            0
        };
        let input_bytes = estimate_batches_bytes(&batches);
        let mut reservation = BuildCharge::new(memory_pool.clone(), input_charge, input_bytes)?;
        if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti)
            && right_output_indices == Some(&[])
            && build_key_exprs.len() == 1
            && fast_paths.enabled(FastPath::JoinExistenceBitset)
            && let Some(table) = optional_build(try_build_existence_int_bitset(
                &batches,
                &build_schema,
                &build_key_exprs[0],
                join_type,
                null_equals_null.first().copied().unwrap_or(false),
                drivers,
                max_direct_bytes,
                input_bytes,
                flow_build_bytes,
                rf_memory_budget,
                &memory_pool,
                &metrics,
                &mut reservation,
                t0,
            ))?
        {
            let final_bytes = table.index.as_ref().map_or(0, Lookup::approx_memory_bytes);
            drop(batches);
            let final_res = reservation.finish(final_bytes)?;
            fast_paths.record(FastPath::JoinExistenceBitset);
            return Ok(Self {
                _reservation: final_res,
                fast_paths: fast_paths.clone(),
                ..table
            });
        }
        // Compaction keeps exactly the active rows. Count them first so an input
        // beyond the row-ID range fails before it is copied; a spilled partition
        // treats this overflow as a signal to split its build into chunks.
        let n = batches.iter().try_fold(0usize, |rows, batch| {
            rows.checked_add(batch.active_rows())
                .ok_or_else(|| ExecError::overflow("Hash join build row count overflow"))
        })?;
        // u32::MAX is the chain terminator and must never identify a row.
        if n > super::EMPTY_BUCKET as usize {
            return Err(exn::Exn::new(ExecError::overflow(
                "Hash join build has too many rows for its row IDs",
            )));
        }
        let needs_compact = batches.iter().any(|b| b.selection.is_some());
        let key_ordinal = |expr: &Expr| {
            if let Expr::Column {
                id,
                qualifier,
                name,
                ..
            } = expr
            {
                build_schema.resolve_column(*id, qualifier.as_deref(), name)
            } else {
                None
            }
        };
        let build_key_col = match build_key_exprs {
            [key] => key_ordinal(key),
            _ => None,
        };
        let RightOutputPlan {
            kept_orig,
            right_col_map,
            kept_schema,
        } = plan_right_output_columns(&build_schema, right_output_indices)?;

        let needs_keys = n > 0 && join_type != JoinType::Cross;
        let key_ordinals: Vec<Option<usize>> = if needs_keys {
            build_key_exprs.iter().map(key_ordinal).collect()
        } else {
            Vec::new()
        };

        let preserves_dict_utf8 = n > 0
            && kept_orig.iter().any(|&orig| {
                build_schema.field(orig).data_type == DataType::Utf8
                    && batches
                        .iter()
                        .filter(|b| b.active_rows() > 0)
                        .all(|b| matches!(b.columns[orig], Vector::Dictionary(_)))
            });
        let has_plain_varlen_kept = n > 0
            && kept_orig
                .iter()
                .any(|&orig| match build_schema.field(orig).data_type {
                    DataType::Binary | DataType::Variant => true,
                    DataType::Utf8 => !batches
                        .iter()
                        .filter(|b| b.active_rows() > 0)
                        .all(|b| matches!(b.columns[orig], Vector::Dictionary(_))),
                    _ => false,
                });
        // Use the paged row-major TupleContainer when payload width justifies row-major
        // cache locality:
        // - Keep narrow Dictionary(Utf8) builds (<= 6 cols, no plain varlen) columnar so
        //   `concat_column_fast` preserves dictionary encoding for downstream HashAgg/Sort.
        // - Keep pure narrow fixed-width builds (<= 3 cols, no varlen) columnar where parallel
        //   primitive concat and direct array gather beat row pack/unpack.
        // - Keep small narrow varlen builds (<= 3 cols, <= 65,536 rows) columnar so build-side
        //   dictionary encoding and direct columnar gather stay active without row pack/unpack.
        const NARROW_VARLEN_COLUMNAR_MAX_ROWS: usize = 65_536;
        // Keyless probes can search the original bound columns by row ID.
        let use_tuple_store = !build_key_exprs.is_empty()
            && n > TUPLE_STORE_MIN_ROWS
            && ((kept_orig.len() >= 4
                && !(preserves_dict_utf8 && !has_plain_varlen_kept && kept_orig.len() <= 6))
                || (kept_orig.len() >= 2
                    && has_plain_varlen_kept
                    && n > NARROW_VARLEN_COLUMNAR_MAX_ROWS));

        let mut pre_eval_keys: Vec<Option<Vector>> = vec![None; key_ordinals.len()];
        let mut pre_eval_bytes = 0usize;

        let (build_batch, tuple_store_opt, extra_key_map, num_batches, mut pinned) =
            if use_tuple_store {
                // Stream input batches directly into paged row-store blocks without full-table
                // `compact_batches_fast` or columnar `concat_projected_columns_owned`.
                let non_empty: Vec<RowVector> = batches
                    .into_iter()
                    .filter(|b| b.active_rows() > 0)
                    .collect();
                let num_batches = non_empty.len();
                if needs_keys && key_ordinals.iter().any(Option::is_none) {
                    let _keys_phase = goose_ir::timeline::phase("evaluate build keys");
                    let pool = MorselThreadPool::global();
                    let key_drivers = MorselThreadPool::effective_workers(n, 8, drivers);
                    let computed = key_ordinals
                        .iter()
                        .enumerate()
                        .filter_map(|(i, slot)| slot.is_none().then_some(i))
                        .collect::<Vec<_>>();
                    let mut seen = goose_ir::hash::TableSet::default();
                    for batch in &non_empty {
                        batch.visit_allocations(|id, _| {
                            seen.insert(id);
                        });
                    }
                    let keys = KeyPrograms::new(build_key_exprs, &build_schema)
                        .with_pool(memory_pool.as_ref());
                    for ki in computed {
                        let memory = KeyMemory::new(memory_pool.as_ref());
                        let mut parts = pool
                            .map(non_empty.len(), key_drivers, |i| {
                                let b = &non_empty[i];
                                if b.selection.is_some() {
                                    let c = b.compact();
                                    memory.eval(&c, || keys.eval_one(ki, &build_key_exprs[ki], &c))
                                } else {
                                    memory.eval(b, || keys.eval_one(ki, &build_key_exprs[ki], b))
                                }
                            })
                            .into_iter()
                            .collect::<Result<Vec<_>, _>>()?;
                        let vec = if parts.len() == 1 {
                            parts.pop().unwrap()
                        } else {
                            let dt = parts[0].data_type();
                            let workspace = estimate_column_concat_bytes(&dt, &parts, n);
                            memory.charge.lock().try_grow(workspace)?;
                            let refs: Vec<&Vector> = parts.iter().collect();
                            concat_column_fast(&dt, &refs, n, drivers)?
                        };
                        drop(parts);
                        let mut charge = memory.charge.into_inner();
                        let held = charge.bytes();
                        reservation
                            .reservation
                            .as_mut()
                            .expect("build charge")
                            .take_charge(&mut charge, held)?;
                        vec.visit_allocations(&mut |id, bytes| {
                            if seen.insert(id) {
                                pre_eval_bytes = pre_eval_bytes.saturating_add(bytes);
                            }
                        });
                        reservation.resize(input_bytes.saturating_add(pre_eval_bytes))?;
                        pre_eval_keys[ki] = Some(vec);
                    }
                }

                // Collect deduplicated bare-column join keys to extract alongside tuple packing.
                let mut unique_key_origs: Vec<usize> = Vec::new();
                for &ord in &key_ordinals {
                    if let Some(orig) = ord
                        && !unique_key_origs.contains(&orig)
                    {
                        unique_key_origs.push(orig);
                    }
                }

                let layout_est = TupleLayout::new(Arc::clone(&kept_schema));
                let tuple_new_est =
                    estimate_tuple_container_bytes(&non_empty, &kept_orig, &layout_est, n, true);
                let tuple_full_est =
                    estimate_tuple_container_bytes(&non_empty, &kept_orig, &layout_est, n, false);
                let mut key_est = 0usize;
                for &orig in &unique_key_origs {
                    let col_slices: Vec<Vector> =
                        non_empty.iter().map(|b| b.columns[orig].clone()).collect();
                    key_est = key_est.saturating_add(estimate_column_concat_bytes(
                        &build_schema.field(orig).data_type,
                        &col_slices,
                        n,
                    ));
                }
                let max_batch_bytes = non_empty
                    .iter()
                    .map(RowVector::approx_memory_bytes)
                    .max()
                    .unwrap_or(0);
                let in_flight = max_batch_bytes.saturating_mul(drivers.min(num_batches));
                let pack_peak = if reservation.retains_input() {
                    // Zero-copy shared `StringBuffer`s are already charged inside `input_bytes`.
                    input_bytes
                        .saturating_add(tuple_new_est)
                        .saturating_add(key_est)
                        .saturating_add(pre_eval_bytes)
                } else {
                    input_bytes
                        .max(tuple_full_est)
                        .saturating_add(in_flight)
                        .saturating_add(key_est)
                        .saturating_add(pre_eval_bytes)
                };
                reservation.resize(pack_peak)?;

                let (tuple_store, raw_key_cols) = TupleContainer::build_from_batches(
                    non_empty,
                    &kept_orig,
                    Arc::clone(&kept_schema),
                    &unique_key_origs,
                    drivers,
                )?;

                let mut extra =
                    TableMap::with_capacity_and_hasher(unique_key_origs.len(), Default::default());
                if !unique_key_origs.is_empty() {
                    let _keys_phase = goose_ir::timeline::phase("evaluate build keys");
                    let key_drivers = if MorselThreadPool::effective_workers(n, 8, drivers) > 1 {
                        drivers
                    } else {
                        1
                    };
                    for (orig, mut parts) in unique_key_origs.into_iter().zip(raw_key_cols) {
                        let vec = if parts.len() == 1 {
                            parts.pop().unwrap()
                        } else {
                            let dt = &build_schema.field(orig).data_type;
                            let refs: Vec<&Vector> = parts.iter().collect();
                            concat_column_fast(dt, &refs, n, key_drivers)?
                        };
                        drop(parts);
                        extra.insert(orig, vec);
                    }
                }

                // Metadata shell preserves `schema`, `columns.len()`, and `num_rows` for
                // external pipeline inspectors with zero heap allocation or input retention.
                let shell_cols = kept_schema
                    .fields
                    .iter()
                    .map(|f| Vector::new_null(f.data_type.clone(), n))
                    .collect();
                let build_batch = RowVector::new_with_rows(kept_schema, shell_cols, n)
                    .map_err(ExecError::from_vector)?;
                (
                    build_batch,
                    Some(tuple_store),
                    extra,
                    num_batches,
                    TableMap::default(),
                )
            } else {
                let compacted_extra_bytes = if needs_compact && reservation.retains_input() {
                    let est: usize = batches
                        .iter()
                        .filter(|b| b.selection.is_some())
                        .map(|b| {
                            let active = b.active_rows();
                            if b.num_rows == 0 || active == 0 {
                                0
                            } else {
                                b.approx_memory_bytes()
                                    .saturating_mul(active)
                                    .div_ceil(b.num_rows)
                            }
                        })
                        .sum();
                    reservation.resize(input_bytes.saturating_add(est))?;
                    est
                } else {
                    0
                };
                // Only original allocations can offset the Grace loan. Fresh computed
                // buffers must not hide unrelated pinned input of the same size.
                let mut pinned = TableMap::default();
                if reservation.retains_input()
                    && (build_key_exprs
                        .iter()
                        .any(|e| !matches!(e, Expr::Column { .. }))
                        || batches.iter().any(|batch| {
                            batch.columns.iter().any(|v| !matches!(v, Vector::Flat(_)))
                        }))
                {
                    for batch in &batches {
                        batch.visit_allocations(|id, bytes| {
                            pinned.insert(id, bytes);
                        });
                    }
                }
                let compacted = {
                    let _phase = goose_ir::timeline::phase("compact input");
                    compact_batches_fast(batches, drivers)
                };

                if needs_keys && key_ordinals.iter().any(Option::is_none) {
                    let _keys_phase = goose_ir::timeline::phase("evaluate build keys");
                    let pool = MorselThreadPool::global();
                    let key_drivers = MorselThreadPool::effective_workers(n, 8, drivers);
                    let computed = key_ordinals
                        .iter()
                        .enumerate()
                        .filter_map(|(i, slot)| slot.is_none().then_some(i))
                        .collect::<Vec<_>>();
                    let mut seen = goose_ir::hash::TableSet::default();
                    for batch in &compacted {
                        batch.visit_allocations(|id, _| {
                            seen.insert(id);
                        });
                    }
                    let keys = KeyPrograms::new(build_key_exprs, &build_schema)
                        .with_pool(memory_pool.as_ref());
                    let mut shared = if memory_pool.is_none()
                        && computed.len() == build_key_exprs.len()
                        && let Some(program) =
                            keys.shared_for_batches(build_key_exprs, &compacted)?
                    {
                        Some(
                            pool.map(compacted.len(), key_drivers, |i| {
                                program
                                    .eval_checked_active(&compacted[i], None)
                                    .map(Vec::into_iter)
                            })
                            .into_iter()
                            .collect::<Result<Vec<_>, _>>()?,
                        )
                    } else {
                        None
                    };
                    for ki in computed {
                        let memory = KeyMemory::new(memory_pool.as_ref());
                        let mut parts = if let Some(rows) = &mut shared {
                            rows.iter_mut()
                                .map(|row| row.next().expect("one output per key"))
                                .collect()
                        } else {
                            pool.map(compacted.len(), key_drivers, |i| {
                                memory.eval(&compacted[i], || {
                                    keys.eval_one(ki, &build_key_exprs[ki], &compacted[i])
                                })
                            })
                            .into_iter()
                            .collect::<Result<Vec<_>, _>>()?
                        };
                        let vec = if parts.len() == 1 {
                            parts.pop().unwrap()
                        } else {
                            let dt = parts[0].data_type();
                            let workspace = estimate_column_concat_bytes(&dt, &parts, n);
                            memory.charge.lock().try_grow(workspace)?;
                            let refs: Vec<&Vector> = parts.iter().collect();
                            concat_column_fast(&dt, &refs, n, drivers)?
                        };
                        drop(parts);
                        let mut charge = memory.charge.into_inner();
                        let held = charge.bytes();
                        reservation
                            .reservation
                            .as_mut()
                            .expect("build charge")
                            .take_charge(&mut charge, held)?;
                        vec.visit_allocations(&mut |id, bytes| {
                            if seen.insert(id) {
                                pre_eval_bytes = pre_eval_bytes.saturating_add(bytes);
                            }
                        });
                        reservation.resize(
                            input_bytes
                                .saturating_add(compacted_extra_bytes)
                                .saturating_add(pre_eval_bytes),
                        )?;
                        pre_eval_keys[ki] = Some(vec);
                    }
                }

                let mut extra_key_cols: Vec<usize> = Vec::new();
                for &ord in &key_ordinals {
                    if let Some(orig) = ord {
                        let in_output = right_col_map
                            .as_ref()
                            .map_or(orig < build_schema.len(), |map| map[orig] != usize::MAX);
                        if !in_output && !extra_key_cols.contains(&orig) {
                            extra_key_cols.push(orig);
                        }
                    }
                }

                let num_batches = compacted.len();
                let (build_batch, extra_key_map) = if n == 0 {
                    drop(compacted);
                    (RowVector::empty(kept_schema), TableMap::default())
                } else if num_batches == 1 {
                    let single = compacted.into_iter().next().expect("single batch");
                    let build_batch = if right_col_map.is_none() {
                        single.clone()
                    } else if kept_orig.is_empty() {
                        RowVector::new_with_rows(kept_schema, vec![], n)
                            .map_err(ExecError::from_vector)?
                    } else {
                        let cols: Vec<Vector> = kept_orig
                            .iter()
                            .map(|&ci| single.columns[ci].clone())
                            .collect();
                        RowVector::new_with_rows(kept_schema, cols, n)
                            .map_err(ExecError::from_vector)?
                    };
                    let mut extra = TableMap::with_capacity_and_hasher(
                        extra_key_cols.len(),
                        Default::default(),
                    );
                    for orig in extra_key_cols {
                        extra.insert(orig, single.columns[orig].clone());
                    }
                    (build_batch, extra)
                } else {
                    let mut col_vecs = transpose_needed_columns(
                        compacted,
                        build_schema.len(),
                        &kept_orig,
                        &extra_key_cols,
                    );
                    let mut concat_bytes = 0usize;
                    let mut max_col_bytes = 0usize;
                    for &orig in kept_orig.iter().chain(extra_key_cols.iter()) {
                        let col_bytes = estimate_column_concat_bytes(
                            &build_schema.field(orig).data_type,
                            &col_vecs[orig],
                            n,
                        );
                        concat_bytes = concat_bytes.saturating_add(col_bytes);
                        max_col_bytes = max_col_bytes.max(col_bytes);
                    }
                    let use_col_parallel = !kept_orig.is_empty()
                        && should_use_column_parallel(
                            &col_vecs,
                            &kept_schema,
                            &kept_orig,
                            num_batches,
                            n,
                            drivers,
                        );
                    let concat_peak = if reservation.retains_input() {
                        let active_copy = if compacted_extra_bytes == 0 {
                            concat_bytes
                        } else if use_col_parallel {
                            compacted_extra_bytes.saturating_add(concat_bytes)
                        } else {
                            compacted_extra_bytes
                                .max(concat_bytes)
                                .saturating_add(max_col_bytes)
                        };
                        input_bytes
                            .saturating_add(active_copy)
                            .saturating_add(pre_eval_bytes)
                    } else if use_col_parallel {
                        input_bytes
                            .saturating_add(concat_bytes)
                            .saturating_add(pre_eval_bytes)
                    } else {
                        input_bytes
                            .max(concat_bytes)
                            .saturating_add(max_col_bytes)
                            .saturating_add(pre_eval_bytes)
                    };
                    reservation.resize(concat_peak)?;
                    let build_batch = {
                        let _phase = goose_ir::timeline::phase("copy build columns");
                        if kept_orig.is_empty() {
                            RowVector::new_with_rows(kept_schema, vec![], n)
                                .map_err(ExecError::from_vector)?
                        } else {
                            concat_projected_columns_owned(
                                &mut col_vecs,
                                kept_schema,
                                &kept_orig,
                                num_batches,
                                n,
                                drivers,
                            )?
                        }
                    };
                    let mut extra = TableMap::with_capacity_and_hasher(
                        extra_key_cols.len(),
                        Default::default(),
                    );
                    if !extra_key_cols.is_empty() {
                        let _keys_phase = goose_ir::timeline::phase("evaluate build keys");
                        let key_drivers = if MorselThreadPool::effective_workers(n, 8, drivers) > 1
                        {
                            drivers
                        } else {
                            1
                        };
                        for orig in extra_key_cols {
                            let dt = &build_schema.field(orig).data_type;
                            let inputs = std::mem::take(&mut col_vecs[orig]);
                            let refs: Vec<&Vector> = inputs.iter().collect();
                            let out = concat_column_fast(dt, &refs, n, key_drivers)?;
                            drop(refs);
                            drop(inputs);
                            extra.insert(orig, out);
                        }
                    }
                    drop(col_vecs);
                    (build_batch, extra)
                };
                (build_batch, None, extra_key_map, num_batches, pinned)
            };

        let matched_bytes = if super::emits_build_after_probe(join_type) {
            n
        } else {
            0
        };
        let payload_bytes = tuple_store_opt
            .as_ref()
            .map_or_else(
                || build_batch.approx_memory_bytes(),
                TupleContainer::approx_memory_bytes,
            )
            .saturating_add(matched_bytes);
        let mut payload_ids = goose_ir::hash::TableSet::default();
        let computed_keys = pre_eval_keys.iter().any(Option::is_some);
        if let Some(tc) = &tuple_store_opt {
            tc.visit_shared_string_buffers(&mut |id, _| {
                payload_ids.insert(id);
            });
        } else if computed_keys || !pinned.is_empty() {
            build_batch.visit_allocations(|id, _| {
                payload_ids.insert(id);
            });
        }
        let mut seen = payload_ids.clone();
        let mut extra_key_bytes = 0usize;
        for key in extra_key_map.values().chain(pre_eval_keys.iter().flatten()) {
            key.visit_allocations(&mut |id, bytes| {
                if seen.insert(id) {
                    extra_key_bytes = extra_key_bytes.saturating_add(bytes);
                }
            });
        }
        // When the caller retains `batches` for Grace-spill fallback, input buffers not shared
        // with `build_batch` / `tuple_store` / `extra_key_map` remain pinned in RAM through
        // `Lookup::build_reserved`.
        let mut pinned_input_bytes = if !reservation.retains_input() {
            0
        } else if let Some(tc) = &tuple_store_opt {
            let mut shared_ids = goose_ir::hash::TableSet::default();
            let mut shared_strings = 0usize;
            tc.visit_shared_string_buffers(&mut |id, bytes| {
                if shared_ids.insert(id) {
                    shared_strings = shared_strings.saturating_add(bytes);
                }
            });
            for vec in extra_key_map.values() {
                if let Vector::Flat(
                    FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. },
                ) = vec
                {
                    for buf in buffers.iter() {
                        buf.visit_allocation(&mut |id, bytes| {
                            if shared_ids.insert(id) {
                                shared_strings = shared_strings.saturating_add(bytes);
                            }
                        });
                    }
                }
            }
            input_bytes.saturating_sub(shared_strings)
        } else if !pinned.is_empty() {
            pinned
                .iter()
                .filter(|(id, _)| !seen.contains(*id))
                .map(|(_, bytes)| *bytes)
                .sum()
        } else if num_batches == 1 && !needs_compact {
            let reused =
                deduplicated_vector_bytes(build_batch.columns.iter().chain(extra_key_map.values()));
            input_bytes.saturating_sub(reused)
        } else {
            let shared_strings = shared_string_buffer_bytes(
                build_batch.columns.iter().chain(extra_key_map.values()),
            );
            input_bytes.saturating_sub(shared_strings)
        };
        reservation.resize(
            pinned_input_bytes
                .saturating_add(payload_bytes)
                .saturating_add(extra_key_bytes),
        )?;

        let matched_build = if super::emits_build_after_probe(join_type) {
            super::alloc_unmatched_flags(n, drivers)
        } else {
            Vec::new()
        };

        if !needs_keys {
            let reservation = reservation.finish(payload_bytes)?;
            if flow_build_bytes != 0 {
                metrics.add_bytes_in(flow_build_bytes);
            }
            metrics.add_rows_in(n as u64);
            metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(Self {
                build_batch,
                tuple_store: tuple_store_opt,
                right_col_map,
                index: None,
                composite_bloom: None,
                range: None,
                probe_programs: Default::default(),
                probe_pool: memory_pool.clone(),
                residual: PreparedFilter::new(memory_pool.as_ref()),
                rf_reservation: Mutex::new(MemoryReservation::new(
                    memory_pool.clone(),
                    "RuntimeFilter",
                )),
                rf_pool: memory_pool,
                build_key_col: None,
                matched_build,
                unmatched_build: (join_type == JoinType::RightSemi).then(|| AtomicUsize::new(n)),
                drivers,
                rf_memory_budget,
                fast_paths: fast_paths.clone(),
                join_type,
                metrics,
                _reservation: reservation,
            });
        }

        let mut build_keys = Vec::with_capacity(build_key_exprs.len());
        for (ki, ord) in key_ordinals.into_iter().enumerate() {
            if let Some(vec) = pre_eval_keys[ki].take() {
                build_keys.push(vec);
            } else {
                let orig = ord.expect("column key ordinal");
                if let Some(col) = extra_key_map.get(&orig) {
                    build_keys.push(col.clone());
                } else {
                    let slot = right_col_map.as_ref().map_or(orig, |map| map[orig]);
                    build_keys.push(build_batch.columns[slot].clone());
                }
            }
        }
        drop(extra_key_map);
        let mut shared = 0usize;
        let lookup = {
            let _phase = goose_ir::timeline::phase("construct lookup");
            let mut live = pinned_input_bytes
                .saturating_add(payload_bytes)
                .saturating_add(extra_key_bytes);
            let mut keys = Vec::with_capacity(build_keys.len());
            for key in build_keys {
                live = live.saturating_add(crate::operators::window::flatten_workspace_bytes(&key));
                reservation.resize(live)?;
                keys.push(key.try_to_flat_shared().map_err(ExecError::from_vector)?);
            }
            // Flattening can discard the key's dictionary while the caller
            // still holds it for Grace fallback. Only final allocations offset the loan.
            if !pinned.is_empty() {
                pinned.retain(|id, _| !payload_ids.contains(id));
                for key in &keys {
                    key.visit_allocations(&mut |id, _| {
                        pinned.remove(&id);
                    });
                }
                pinned_input_bytes = pinned.values().sum();
            }
            if computed_keys || tuple_store_opt.is_some() {
                for key in &keys {
                    key.visit_allocations(&mut |id, bytes| {
                        if payload_ids.remove(&id) {
                            shared = shared.saturating_add(bytes);
                        }
                    });
                }
            }
            Lookup::build_reserved(
                keys,
                n,
                drivers,
                max_direct_bytes,
                null_equals_null,
                |bytes| {
                    reservation.resize(
                        pinned_input_bytes
                            .saturating_add(payload_bytes)
                            .saturating_add(bytes.saturating_sub(shared)),
                    )
                },
                fast_paths,
            )?
        };
        let index = (!lookup.is_all_null_single_int()).then_some(lookup);
        let matchable = index.as_ref().map_or(0, Lookup::matchable_rows);
        let unmatched_build =
            (join_type == JoinType::RightSemi).then(|| AtomicUsize::new(matchable));
        let total_table_bytes = payload_bytes.saturating_add(
            index
                .as_ref()
                .map_or(0, |i| i.approx_memory_bytes().saturating_sub(shared)),
        );
        let reservation = reservation.finish(total_table_bytes)?;
        let mut rf_reservation = MemoryReservation::new(memory_pool.clone(), "RuntimeFilter");
        let composite_bloom = if build_key_exprs.len() >= 2
            && !null_equals_null.iter().any(|&flag| flag)
            && join_type != JoinType::Cross
            && let Some(idx) = index.as_ref()
        {
            let bloom_budget = rf_memory_budget.min(
                memory_pool
                    .as_ref()
                    .map_or(usize::MAX, |p| p.available_bytes() / 4),
            );
            super::filter::CompositeBloomFilter::try_build_from_lookup(
                idx,
                bloom_budget,
                drivers,
                &mut rf_reservation,
            )
        } else {
            None
        };
        if flow_build_bytes != 0 {
            metrics.add_bytes_in(flow_build_bytes);
        }
        metrics.add_rows_in(n as u64);
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(Self {
            build_batch,
            tuple_store: tuple_store_opt,
            right_col_map,
            range: None,
            probe_programs: Default::default(),
            probe_pool: memory_pool.clone(),
            residual: PreparedFilter::new(memory_pool.as_ref()),
            rf_reservation: Mutex::new(rf_reservation),
            rf_pool: memory_pool,
            build_key_col,
            index,
            composite_bloom,
            matched_build,
            unmatched_build,
            drivers,
            rf_memory_budget,
            fast_paths: fast_paths.clone(),
            join_type,
            metrics,
            _reservation: reservation,
        })
    }

    /// Releases raw build key buffers no longer referenced by probe for `probe_types`
    /// (`Empty`, or `Direct`/`DomainU64`/`DomainU128` when probe types use the encoded
    /// fast path) and shrinks the pool charge. Must only be called after runtime filters
    /// for this join have been built.
    pub fn release_redundant_keys(&mut self, probe_types: &[DataType]) {
        let Some(index) = &mut self.index else {
            return;
        };
        if !index.release_redundant_keys(probe_types) {
            return;
        }
        let index_bytes = index.approx_memory_bytes();
        let next = self
            .payload_memory_bytes()
            .saturating_add(self.matched_build.len())
            .saturating_add(index_bytes);
        let cur = self._reservation.bytes();
        self._reservation.shrink(cur.saturating_sub(next));
        self._reservation.flush_slack();
    }

    /// O(1) structural check returning `(original_right_key_col, key_data_type)` when this table
    /// uses a single-integer lookup layout eligible for [`Self::unique_integer_key_col`].
    pub fn single_integer_key_col(&self) -> Option<(usize, DataType)> {
        let col = self.build_key_col?;
        let dt = self.index.as_ref()?.single_integer_type()?;
        Some((col, dt))
    }

    /// Returns `(original_right_key_col, key_data_type)` when this table is backed by a
    /// runtime-verified unique integer key, proving every build column is
    /// functionally determined by the join key.
    pub(crate) fn unique_integer_key_col(&self) -> Option<(usize, DataType)> {
        let col = self.build_key_col?;
        let dt = self.index.as_ref()?.unique_integer_type()?;
        Some((col, dt))
    }

    #[cfg(feature = "test-utils")]
    pub fn unique_single_int_checked(&self) -> bool {
        self.index
            .as_ref()
            .is_some_and(super::lookup::Lookup::unique_single_int_checked)
    }

    pub(crate) fn has_tuple_store(&self) -> bool {
        self.tuple_store.is_some()
    }

    /// Converts a `TupleContainer`-backed build table into columnar `build_batch` storage and
    /// clears `tuple_store`, reserving the transient peak before allocation and reconciling to
    /// steady-state `new_payload` afterwards. Returns `false` if materialization is declined
    /// (e.g. row count exceeds `u32::MAX` or memory pool budget would be exceeded).
    pub(crate) fn materialize_tuple_store_to_batch(&mut self) -> bool {
        let Some(tc) = self.tuple_store.as_ref() else {
            return true;
        };
        let n = self.build_batch.num_rows;
        let Ok(n_u32) = u32::try_from(n) else {
            return false;
        };
        let ncols = self.build_batch.columns.len();
        let old_payload = tc.approx_memory_bytes();
        // Reserve the fresh transient peak before allocating `row_ids` and `gather_columns` while
        // `tuple_store` is still live. Under `share_slabs = true`, `Utf8`/`Binary` share
        // `var_buffers` via `Arc`, while fixed/view buffers, per-column null bitmaps, and any
        // `Variant` payloads are freshly allocated.
        let fixed_est = tc.layout.fixed_bytes(n);
        let null_bitmap_est = ncols.saturating_mul(n.div_ceil(8));
        let variant_est = if tc.layout.has_variant_cols {
            old_payload.saturating_sub(fixed_est)
        } else {
            0
        };
        let transient_peak = n
            .saturating_mul(std::mem::size_of::<u32>())
            .saturating_add(fixed_est)
            .saturating_add(null_bitmap_est)
            .saturating_add(variant_est);
        if self._reservation.try_grow(transient_peak).is_err() {
            return false;
        }
        let slots: Vec<usize> = (0..ncols).collect();
        let row_ids: Vec<u32> = (0..n_u32).collect();
        let Ok(cols) = tc.gather_columns(&slots, &row_ids, false, true) else {
            self._reservation.shrink(transient_peak);
            return false;
        };
        drop(row_ids);
        let Ok(new_batch) = RowVector::new_with_rows(Arc::clone(&self.build_batch.schema), cols, n)
        else {
            self._reservation.shrink(transient_peak);
            return false;
        };
        let new_payload = new_batch.approx_memory_bytes();
        let held_delta = old_payload.saturating_add(transient_peak);
        if new_payload > held_delta
            && self
                ._reservation
                .try_grow(new_payload - held_delta)
                .is_err()
        {
            drop(new_batch);
            self._reservation.shrink(transient_peak);
            return false;
        }
        self.build_batch = new_batch;
        self.tuple_store = None;
        if held_delta > new_payload {
            self._reservation.shrink(held_delta - new_payload);
        }
        true
    }

    /// Materializes a single physical build column from `TupleContainer` when present.
    pub(crate) fn gather_tuple_store_column(&self, phys_col: usize) -> Option<Vector> {
        let tc = self.tuple_store.as_ref()?;
        let n = u32::try_from(self.build_batch.num_rows).ok()?;
        let row_ids: Vec<u32> = (0..n).collect();
        tc.gather_column(phys_col, &row_ids, false, true).ok()
    }

    /// Attempts to build ONLY an exact bitset (or empty) `RuntimeFilter` for an Inner or LeftSemi
    /// equijoin without allocating `buckets`, `next`, or concatenating `build_batch`.
    ///
    /// For `JoinType::Inner`, strictly verifies key uniqueness (returning `Ok(None)` immediately
    /// on any duplicate key so caller falls back to full hash table build).
    #[cfg(feature = "test-utils")]
    pub fn try_build_exact_rf_only(
        batches: &[RowVector],
        build_key_expr: &Expr,
        join_type: JoinType,
        probe_col_name: &str,
        probe_col_type: &DataType,
        estimated_selectivity: f64,
        metrics: &Arc<OperatorMetrics>,
    ) -> exn::Result<Option<RuntimeFilter>, ExecError> {
        let mut charge = MemoryReservation::new(None, "RuntimeFilter");
        Self::try_build_reserved_exact_rf(
            batches,
            build_key_expr,
            join_type,
            probe_col_name,
            probe_col_type,
            estimated_selectivity,
            metrics,
            &mut charge,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "The elision proof shares the join's runtime-filter reservation"
    )]
    pub fn try_build_reserved_exact_rf(
        batches: &[RowVector],
        build_key_expr: &Expr,
        join_type: JoinType,
        probe_col_name: &str,
        probe_col_type: &DataType,
        estimated_selectivity: f64,
        metrics: &Arc<OperatorMetrics>,
        charge: &mut MemoryReservation,
    ) -> exn::Result<Option<RuntimeFilter>, ExecError> {
        if matches!(join_type, JoinType::Inner | JoinType::LeftSemi)
            && matches!(
                probe_col_type,
                DataType::TimestampMicros | DataType::Decimal(..)
            )
        {
            let result = optional_build(try_build_typed_exact_rf(
                batches,
                build_key_expr,
                join_type,
                (probe_col_name, probe_col_type),
                estimated_selectivity,
                metrics,
                charge,
            ))?;
            if result.is_none() {
                charge.clear();
            }
            return Ok(result);
        }
        if !matches!(join_type, JoinType::Inner | JoinType::LeftSemi)
            || !matches!(
                probe_col_type,
                DataType::Int32 | DataType::Date32 | DataType::Int64
            )
        {
            return Ok(None);
        }

        let t0 = Instant::now();
        let total_active: usize = batches.iter().map(|b| b.active_rows()).sum();
        if total_active == 0 {
            metrics.add_rows_in(0);
            metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(Some(RuntimeFilter::empty(probe_col_name)));
        }

        let probe_is_i32 = matches!(probe_col_type, DataType::Int32 | DataType::Date32);
        let check_unique = join_type == JoinType::Inner;

        let program = PreparedValue::new(charge.pool());
        let memory = KeyMemory::new(charge.pool());
        let eval_batch_minmax = |b: &RowVector| -> BuildKeyStats {
            if b.active_rows() == 0 {
                return Ok(Some((None, i64::MAX, i64::MIN, 0)));
            }
            let kv = memory.eval(b, || program.eval(build_key_expr, b, b.selection.as_ref()))?;
            if (kv.data_type() == DataType::Date32) != (*probe_col_type == DataType::Date32)
                || !matches!(
                    kv.data_type(),
                    DataType::Int32 | DataType::Date32 | DataType::Int64
                )
            {
                return Ok(None);
            }
            let (mut lo, mut hi, mut cnt) = (i64::MAX, i64::MIN, 0usize);
            let chunk = IntKeyChunk::new(
                IntKeySource::Vector(&kv),
                b.selection.as_ref(),
                0..b.num_rows,
            );
            if visit_int_chunk(&chunk, probe_is_i32, |v| {
                lo = lo.min(v);
                hi = hi.max(v);
                cnt += 1;
                true
            })
            .is_none()
            {
                return Ok(None);
            }
            Ok(Some((Some(kv), lo, hi, cnt)))
        };

        let use_parallel = batches.len() >= 2
            && MorselThreadPool::effective_workers(
                total_active,
                8,
                MorselThreadPool::global().num_workers(),
            ) > 1;
        let batch_stats: Vec<BuildKeyStats> = if use_parallel {
            MorselThreadPool::global().map(
                batches.len(),
                MorselThreadPool::global().num_workers(),
                |bi| eval_batch_minmax(&batches[bi]),
            )
        } else {
            batches.iter().map(eval_batch_minmax).collect()
        };

        let mut eval_keys = Vec::with_capacity(batches.len());
        let mut min_k = i64::MAX;
        let mut max_k = i64::MIN;
        let mut valid_cnt = 0usize;
        for (bi, stat) in batch_stats.into_iter().enumerate() {
            let Some((kv, lo, hi, cnt)) = optional_build(stat)? else {
                return Ok(None);
            };
            if cnt > 0 {
                min_k = min_k.min(lo);
                max_k = max_k.max(hi);
                valid_cnt += cnt;
                eval_keys.push((
                    kv.expect("non-empty batch key"),
                    batches[bi].selection.clone(),
                ));
            }
        }

        if valid_cnt == 0 {
            metrics.add_rows_in(total_active as u64);
            metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(Some(RuntimeFilter::empty(probe_col_name)));
        }

        let span = (max_k as i128) - (min_k as i128);
        let budget = rf_memory_budget_from_pool(charge.pool());
        if !goose_vector::exact_bitset_allowed_with_budget(span, valid_cnt, budget) {
            // A chained single-integer lookup retains a packed u64 per row
            // (Storage::DomainU64) as well as the buckets and next links.
            // Credit only valid rows and exclude key buffers and build scratch.
            let lookup_bytes = super::hash_bucket_count(valid_cnt).ok().map_or(0, |slots| {
                slots
                    .saturating_mul(size_of::<u32>())
                    .saturating_add(valid_cnt.saturating_mul(size_of::<u32>() + size_of::<u64>()))
            });
            if (span + 1 + 63) / 64 * 8 > budget.min(lookup_bytes) as i128 {
                return Ok(None);
            }
        }

        let num_words = ((span as usize) + 1).div_ceil(64);
        if charge.try_resize(num_words.saturating_mul(8)).is_err() {
            return Ok(None);
        }
        let chunks: Vec<_> = eval_keys
            .iter()
            .map(|(kv, sel)| IntKeyChunk::new(IntKeySource::Vector(kv), sel.as_ref(), 0..kv.len()))
            .collect();
        let Some(bitset) = fill_exact_bitset_chunks(
            &chunks,
            (min_k, max_k),
            probe_is_i32,
            check_unique,
            use_parallel,
            None,
        ) else {
            charge.clear();
            return Ok(None);
        };
        let Some(rf) = RuntimeFilter::from_int_domain(
            probe_col_name,
            probe_col_type,
            min_k,
            max_k,
            Some(bitset.into()),
            estimated_selectivity,
        ) else {
            charge.clear();
            return Ok(None);
        };
        metrics.add_rows_in(total_active as u64);
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(Some(rf))
    }

    #[cfg(feature = "test-utils")]
    pub fn build_runtime_filter(
        &self,
        probe_col_name: &str,
        probe_col_type: &DataType,
        estimated_selectivity: f64,
    ) -> Option<RuntimeFilter> {
        self.build_runtime_filter_at(0, probe_col_name, probe_col_type, estimated_selectivity)
    }

    /// Builds an advisory min/max range runtime filter for a probe column constrained by a
    /// normalized residual inequality `probe_col <op> build_col` (`Lt`, `LtEq`, `Gt`, `GtEq`).
    pub fn build_residual_bound_rf(
        &self,
        build_col_idx: usize,
        op: BinaryOp,
        probe_col_name: &str,
        probe_col_type: &DataType,
    ) -> Option<RuntimeFilter> {
        if !matches!(
            self.join_type,
            JoinType::Inner | JoinType::LeftSemi | JoinType::Right | JoinType::RightSemi
        ) || !matches!(
            op,
            BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq
        ) {
            return None;
        }
        let phys_idx = match &self.right_col_map {
            Some(map) => *map.get(build_col_idx)?,
            None => build_col_idx,
        };
        let col_dt = self
            .build_batch
            .schema
            .fields
            .get(phys_idx)?
            .data_type
            .clone();
        let n = self.build_batch.num_rows;
        if n == 0 {
            return Some(RuntimeFilter::empty(probe_col_name));
        }

        let probe_is_i32 = match (probe_col_type, &col_dt) {
            (DataType::Int32, DataType::Int32 | DataType::Int64)
            | (DataType::Date32, DataType::Date32) => true,
            (DataType::Int64, DataType::Int32 | DataType::Int64)
            | (DataType::TimestampMicros, DataType::TimestampMicros) => false,
            _ => return None,
        };

        let (min_b, max_b, valid_cnt) = if let Some(tc) = &self.tuple_store {
            tc.int_column_min_max(phys_idx)?
        } else {
            let col = self.build_batch.columns.get(phys_idx)?;
            let scan_bounds = |start: usize, end: usize| -> (i64, i64, usize) {
                let (mut min_b, mut max_b, mut cnt) = (i64::MAX, i64::MIN, 0usize);
                let chunk = IntKeyChunk::new(IntKeySource::Vector(col), None, start..end);
                visit_int_chunk(&chunk, false, |v| {
                    min_b = min_b.min(v);
                    max_b = max_b.max(v);
                    cnt += 1;
                    true
                });
                (min_b, max_b, cnt)
            };

            let bound_workers = MorselThreadPool::effective_workers(n, 8, self.drivers);
            if bound_workers > 1 {
                let chunk = n.div_ceil(bound_workers);
                let tasks = n.div_ceil(chunk);
                let parts = MorselThreadPool::global().map(tasks, bound_workers, |tid| {
                    let start = tid * chunk;
                    let end = (start + chunk).min(n);
                    scan_bounds(start, end)
                });
                parts.into_iter().fold(
                    (i64::MAX, i64::MIN, 0usize),
                    |(lo, hi, c), (plo, phi, pc)| {
                        if pc == 0 {
                            (lo, hi, c)
                        } else {
                            (lo.min(plo), hi.max(phi), c + pc)
                        }
                    },
                )
            } else {
                scan_bounds(0, n)
            }
        };

        if valid_cnt == 0 {
            return Some(RuntimeFilter::empty(probe_col_name));
        }

        let (dom_min, dom_max) = if probe_is_i32 {
            (i32::MIN as i128, i32::MAX as i128)
        } else {
            (i64::MIN as i128, i64::MAX as i128)
        };
        let (lo_128, hi_128) = match op {
            BinaryOp::Lt => (dom_min, (max_b as i128) - 1),
            BinaryOp::LtEq => (dom_min, max_b as i128),
            BinaryOp::Gt => ((min_b as i128) + 1, dom_max),
            BinaryOp::GtEq => (min_b as i128, dom_max),
            _ => return None,
        };
        let lo = lo_128.max(dom_min);
        let hi = hi_128.min(dom_max);
        if lo > hi {
            return Some(RuntimeFilter::empty(probe_col_name));
        }
        if lo == dom_min && hi == dom_max {
            return None;
        }
        RuntimeFilter::from_int_domain(
            probe_col_name,
            probe_col_type,
            lo as i64,
            hi as i64,
            None,
            RF_DEFAULT_SELECTIVITY,
        )
    }
}
