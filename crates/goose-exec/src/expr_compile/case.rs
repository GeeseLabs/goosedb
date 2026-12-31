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

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::hash::TableMap;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryView;
use goose_vector::Bitmap;
use goose_vector::ConstantVector;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::StringViewBuilder;
use goose_vector::VariantSlice;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::ExecError;
use crate::expr_compile::dag::Block;
use crate::expr_compile::eval::Frame;
use crate::expr_compile::eval::Mask;
use crate::expr_compile::eval::Value;
use crate::expr_compile::eval::bitmap_bytes;

fn assemble_shared_dictionary(
    parts: &[Vector],
    order: &[u32],
    shared_values: &Arc<FlatVector>,
) -> exn::Result<Vector, ExecError> {
    let n = order.len();
    let dict_len = shared_values.len();
    let mut scratch = EvalScratchGuard::default();
    if goose_vector::eval_memory::is_active() {
        scratch
            .try_reserve_total(
                parts
                    .len()
                    .saturating_mul(size_of::<u32>() + size_of::<&DictionaryVector>()),
            )
            .map_err(ExecError::from_vector)?;
    }
    let mut starts = Vec::with_capacity(parts.len());
    let mut dicts = Vec::with_capacity(parts.len());
    let mut any_outer_null = false;
    let mut offset = 0u32;
    for part in parts {
        if part.is_empty() {
            continue;
        }
        let Vector::Dictionary(d) = part else {
            unreachable!("checked shared dictionary fast path");
        };
        let indices = d.indices.as_slice();
        let outer_nulls = d.nulls.as_ref();
        any_outer_null |= outer_nulls.is_some();
        for (row, &idx) in indices.iter().enumerate() {
            if (idx as usize) >= dict_len && outer_nulls.is_none_or(|bm| bm.is_set(row)) {
                exn::bail!(ExecError::data_corruption(
                    "Dictionary index out of bounds during CASE assembly",
                ));
            }
        }
        starts.push(offset);
        dicts.push(d);
        offset = offset
            .checked_add(
                u32::try_from(indices.len()).map_err(|_| {
                    ExecError::overflow("CASE dictionary length exceeds 32-bit limit")
                })?,
            )
            .ok_or_else(|| ExecError::overflow("CASE dictionary offset exceeds 32-bit limit"))?;
    }
    let out_bytes = n
        .saturating_mul(size_of::<u32>())
        .saturating_add(if any_outer_null { bitmap_bytes(n) } else { 0 });
    goose_vector::eval_memory::try_reserve_eval_bytes(out_bytes).map_err(ExecError::from_vector)?;
    let mut out_indices = MutableBuffer::<u32>::with_capacity(n);
    let mut out_valid = any_outer_null.then(|| MutableBitmap::with_capacity(n));
    let mut any_null_written = false;
    for &src_pos in order {
        let p = starts.partition_point(|&s| s <= src_pos) - 1;
        let local = (src_pos - starts[p]) as usize;
        let d = dicts[p];
        let is_valid = d.nulls.as_ref().is_none_or(|bm| bm.is_set(local));
        out_indices.push(if is_valid { d.indices[local] } else { 0 });
        if let Some(valid) = &mut out_valid {
            valid.push(is_valid);
            any_null_written |= !is_valid;
        }
    }
    drop((starts, dicts, scratch));
    Ok(Vector::Dictionary(DictionaryVector {
        indices: out_indices.freeze(),
        values: Arc::clone(shared_values),
        nulls: out_valid.and_then(|b| any_null_written.then(|| b.freeze())),
    }))
}

fn branch_value(value: Vector, target: &DataType) -> exn::Result<Vector, ExecError> {
    if value.data_type() == *target {
        Ok(value)
    } else {
        goose_function::cast_vector(&value, target).map_err(ExecError::from_vector)
    }
}

impl CaseTarget {
    fn assign(
        &mut self,
        target: &DataType,
        rows: &[u32],
        eval: impl FnOnce() -> exn::Result<Vector, ExecError>,
    ) -> exn::Result<(), ExecError> {
        let mark = goose_vector::eval_memory::held_bytes();
        let value = branch_value(eval()?, target)?;
        let bytes = goose_vector::eval_memory::held_bytes().saturating_sub(mark);
        self.scatter(rows, &value)?;
        self.clear_variant_dedup();
        drop(value);
        if self.copies_payload() {
            goose_vector::eval_memory::release_eval_bytes(bytes);
        }
        Ok(())
    }
}

/// Scatter a guarded branch back into its original rows. An optional
/// literal supplies the ELSE value on active misses, including SUM's zero.
pub(crate) fn guarded_value(
    target: &DataType,
    len: usize,
    rows: Option<&[u32]>,
    otherwise: Option<(&ScalarValue, &[u32])>,
    eval: impl FnOnce() -> exn::Result<Vector, ExecError>,
) -> exn::Result<Vector, ExecError> {
    let Some(rows) = rows else {
        return branch_value(eval()?, target);
    };
    let otherwise = otherwise
        .map(|(v, misses)| v.cast_to(target).map(|v| (v, misses)))
        .transpose()
        .map_err(ExecError::from)?;
    if rows.is_empty() {
        return Ok(match otherwise {
            Some((value, _)) => Vector::new_constant(value, len),
            None => Vector::new_null(target.clone(), len),
        });
    }
    let mut output = CaseTarget::try_new(target, len)?;
    output.assign(target, rows, eval)?;
    if let Some((value, misses)) = otherwise {
        output.scatter(misses, &Vector::new_constant(value, misses.len()))?;
    }
    output.try_finish()
}

/// Scatters pre-evaluated branch or recovery `parts` directly into their final `order`
/// positions without materializing an intermediate concatenated `Vector`.
pub(crate) fn assemble_case(
    target: &DataType,
    parts: &[Vector],
    order: &[u32],
) -> exn::Result<Vector, ExecError> {
    let n = order.len();
    let total_src: usize = parts.iter().map(Vector::len).sum();
    for v in parts {
        if v.data_type() != *target {
            exn::bail!(ExecError::type_mismatch(
                "Type mismatch during CASE assembly"
            ));
        }
    }
    for &src_idx in order {
        if (src_idx as usize) >= total_src {
            exn::bail!(ExecError::internal(format!(
                "CASE assembly index {src_idx} out of bounds for length {total_src}"
            )));
        }
    }
    if n == 0 || *target == DataType::Null {
        return Ok(Vector::new_null(target.clone(), n));
    }
    u32::try_from(n).map_err(|_| ExecError::overflow("CASE output length exceeds 32-bit limit"))?;

    // Fast path 1: all non-empty parts are bit-identical `Constant` vectors.
    let mut shared_const: Option<&ConstantVector> = None;
    let mut all_same_const = true;
    for v in parts {
        if v.is_empty() {
            continue;
        }
        match v {
            Vector::Constant(c) => match shared_const {
                None => shared_const = Some(c),
                Some(first) if first.same_value(c) => {}
                Some(_) => {
                    all_same_const = false;
                    break;
                }
            },
            _ => {
                all_same_const = false;
                break;
            }
        }
    }
    if all_same_const && let Some(first) = shared_const {
        return Ok(Vector::Constant(first.with_len(n)));
    }

    // Fast path 2: all non-empty parts are `Dictionary` vectors sharing the exact same
    // `Arc<FlatVector>` values allocation.
    let mut shared_dict_values: Option<&Arc<FlatVector>> = None;
    let mut all_shared_dict = true;
    for v in parts {
        if v.is_empty() {
            continue;
        }
        match v {
            Vector::Dictionary(d) => match shared_dict_values {
                None => shared_dict_values = Some(&d.values),
                Some(first) if Arc::ptr_eq(first, &d.values) => {}
                Some(_) => {
                    all_shared_dict = false;
                    break;
                }
            },
            _ => {
                all_shared_dict = false;
                break;
            }
        }
    }
    if all_shared_dict && let Some(shared_values) = shared_dict_values {
        return assemble_shared_dictionary(parts, order, shared_values);
    }

    // General path: invert `order` via a scratch-admitted CSR table and scatter each
    // non-null part directly into a single pre-admitted `CaseTarget`.
    let mut scratch = EvalScratchGuard::default();
    let csr_bytes = total_src
        .saturating_add(1)
        .saturating_add(n)
        .saturating_mul(size_of::<u32>());
    if goose_vector::eval_memory::is_active() {
        scratch
            .try_reserve_total(csr_bytes)
            .map_err(ExecError::from_vector)?;
    }
    let mut offsets = vec![0u32; total_src + 1];
    for &src_idx in order {
        offsets[src_idx as usize + 1] += 1;
    }
    for i in 0..total_src {
        offsets[i + 1] += offsets[i];
    }
    let mut dests = vec![0u32; n];
    for (dst_row, &src_idx) in order.iter().enumerate() {
        let pos = offsets[src_idx as usize] as usize;
        dests[pos] = dst_row as u32;
        offsets[src_idx as usize] += 1;
    }
    for i in (1..=total_src).rev() {
        offsets[i] = offsets[i - 1];
    }
    offsets[0] = 0;

    let mut target_buf = CaseTarget::try_new(target, n)?;
    let mut local_indices: Vec<u32> = Vec::new();
    let mut base = 0usize;
    for part in parts {
        let len = part.len();
        let start = base;
        let end = start + len;
        base = end;
        let all_dsts = &dests[offsets[start] as usize..offsets[end] as usize];
        if all_dsts.is_empty() || matches!(part, Vector::Constant(c) if c.value().is_null()) {
            continue;
        }
        if let Vector::Constant(c) = part {
            target_buf.scatter(all_dsts, &Vector::Constant(c.with_len(all_dsts.len())))?;
            continue;
        }
        let is_one_to_one =
            all_dsts.len() == len && (start..end).all(|s| offsets[s + 1] - offsets[s] == 1);
        if is_one_to_one {
            target_buf.scatter(all_dsts, part)?;
        } else {
            if goose_vector::eval_memory::is_active() && all_dsts.len() > local_indices.capacity() {
                scratch
                    .try_reserve_total(
                        csr_bytes.saturating_add(all_dsts.len().saturating_mul(size_of::<u32>())),
                    )
                    .map_err(ExecError::from_vector)?;
            }
            local_indices.clear();
            local_indices.reserve(all_dsts.len());
            for local_i in 0..len {
                let count = (offsets[start + local_i + 1] - offsets[start + local_i]) as usize;
                local_indices.extend(std::iter::repeat_n(local_i as u32, count));
            }
            target_buf.scatter_indexed(all_dsts, part, Some(&local_indices))?;
        }
    }
    drop((local_indices, dests, offsets, scratch));
    target_buf.try_finish()
}

pub(crate) fn simple_case(
    frame: Frame<'_>,
    ty: &DataType,
    then: &Block,
    otherwise: Option<&Block>,
    active: Mask<'_>,
    selected: SelectivityVector,
) -> exn::Result<Value, ExecError> {
    let n = frame.batch.num_rows;
    let mask = active.and_then(SelectivityVector::bitmap);
    if selected.is_empty_selection() {
        let other = match otherwise {
            Some(b) => b.value(frame, active)?,
            None => return Ok(Vector::new_null(ty.clone(), n)),
        };
        if mask.is_some_and(|m| m.any_set() && !m.all_set()) {
            goose_vector::eval_memory::try_reserve_eval_bytes(other.cast_workspace(ty, true))
                .map_err(ExecError::from_vector)?;
        }
        return other
            .clone()
            .with_active_rows(mask)
            .map_err(ExecError::from_vector);
    }
    // Evaluate `then` strictly on `selected` rows rather than the full `active` set.
    let value = then.value(frame, Some(&selected))?;
    if selected.is_all_selected() {
        return Ok(value);
    }
    let Some(other_block) = otherwise else {
        let bytes = value.cast_workspace(ty, true);
        goose_vector::eval_memory::try_reserve_eval_bytes(bytes).map_err(ExecError::from_vector)?;
        return value
            .clone()
            .with_active_rows(selected.bitmap())
            .map_err(ExecError::from_vector);
    };
    let other = other_block.value(frame, active)?;
    if other.is_null(0) {
        let bytes = value.cast_workspace(ty, true);
        goose_vector::eval_memory::try_reserve_eval_bytes(bytes).map_err(ExecError::from_vector)?;
        return value
            .clone()
            .with_active_rows(selected.bitmap())
            .map_err(ExecError::from_vector);
    }
    let mask = selected.into_bitmap();
    let active = active.and_then(SelectivityVector::bitmap);
    let mut scratch = EvalScratchGuard::default();
    let bits = bitmap_bytes(n);
    let validity_bytes = if value.may_have_nulls() { bits } else { 0 };
    let data = match ty {
        DataType::Boolean => bits,
        _ if ty.is_variable_width() => 0, // The view builder admits its own output.
        _ => n.saturating_mul(ty.nominal_byte_width()),
    };
    goose_vector::eval_memory::try_reserve_eval_bytes(data.saturating_add(validity_bytes))
        .map_err(ExecError::from_vector)?;
    // Flattening and transient bitmap complements coexist with the output.
    scratch
        .try_reserve_total(
            crate::operators::window::flatten_workspace_bytes(&value).saturating_add(
                if validity_bytes != 0 || *ty == DataType::Boolean {
                    bits
                } else {
                    0
                },
            ),
        )
        .map_err(ExecError::from_vector)?;
    let mut result = value.try_to_flat_shared().map_err(ExecError::from_vector)?;
    let validity = result.nulls().map(|n| n.bitwise_or(&mask.bitwise_not()));
    let validity = goose_vector::bitmap::combine_nulls(validity.as_ref(), active);
    let len = n;
    let other = other.get_scalar(0);
    macro_rules! select_values {
        ($values:expr, $fallback:expr) => {{
            let mut out = MutableBuffer::with_capacity(len);
            for (r, &v) in $values.as_slice().iter().enumerate() {
                out.push(if mask.is_set(r) { v } else { $fallback });
            }
            *$values = out.freeze();
        }};
    }
    goose_vector::match_primitive_types!(|Kind, Prim|
        match (&mut result, other) {
            #((FlatVector::Kind { values, .. }, ScalarValue::Kind(v)) => select_values!(values, v),)*
            (FlatVector::Decimal128 { values, .. }, ScalarValue::Decimal128(v, ..)) => {
                select_values!(values, v)
            }
            (FlatVector::Boolean { values, .. }, ScalarValue::Boolean(v)) => {
                *values = if v {
                    values.bitwise_or(&mask.bitwise_not())
                } else {
                    values.bitwise_and(&mask)
                };
            }
            (FlatVector::Utf8 { views, buffers, .. }, ScalarValue::Utf8(v)) => {
                let mut out =
                    StringViewBuilder::try_with_capacity(len).map_err(ExecError::from_vector)?;
                for r in 0..len {
                    if validity.as_ref().is_some_and(|n| !n.is_set(r)) {
                        out.append_null();
                    } else {
                        out.try_append_str(if mask.is_set(r) {
                            views[r].as_str(buffers)
                        } else {
                            &v
                        })
                        .map_err(ExecError::from_vector)?;
                    }
                }
                return Ok(Vector::Flat(out.finish()));
            }
            (FlatVector::Binary { views, buffers, .. }, ScalarValue::Binary(v)) => {
                let mut out = goose_vector::BinaryViewBuilder::try_with_capacity(len)
                    .map_err(ExecError::from_vector)?;
                for r in 0..len {
                    if validity.as_ref().is_some_and(|n| !n.is_set(r)) {
                        out.append_null();
                    } else {
                        out.try_append(if mask.is_set(r) {
                            views[r].0.as_bytes(buffers)
                        } else {
                            &v
                        })
                        .map_err(ExecError::from_vector)?;
                    }
                }
                return Ok(Vector::Flat(out.finish()));
            }
            _ => exn::bail!(ExecError::internal("Unexpected simple CASE branch type")),
        }
    );
    Ok(Vector::Flat(result.with_validity(validity)))
}

enum ByteViewsSrc<'a, V> {
    Const(&'a [u8]),
    NullConst,

    Flat {
        views: &'a [V],
        buffers: &'a [StringBuffer],
        nulls: Option<&'a Bitmap>,
    },
    Dict {
        views: &'a [V],
        buffers: &'a [StringBuffer],
        val_nulls: Option<&'a Bitmap>,
        codes: &'a [u32],
        dict_nulls: Option<&'a Bitmap>,
    },
}

struct ByteViewsDst<'a, V> {
    views: &'a mut [V],
    buffers: &'a mut Vec<StringBuffer>,
    known: &'a mut TableMap<(usize, usize), u32>,
    known_guard: &'a mut EvalScratchGuard,
    valid: &'a mut MutableBitmap,
}

struct ByteViewCodec<V> {
    to_sv: fn(V) -> StringView,
    from_sv: fn(StringView) -> V,
    label: &'static str,
}

fn push_string_buffer(
    buffers: &mut Vec<StringBuffer>,
    buf: StringBuffer,
    label: &'static str,
) -> exn::Result<u32, ExecError> {
    let id = u32::try_from(buffers.len())
        .map_err(|_| ExecError::overflow(format!("Too many {label} backing buffers")))?;
    if buffers.len() == buffers.capacity() {
        let next_cap = buffers.capacity().max(4).saturating_mul(2);
        let add_cap = next_cap - buffers.capacity();
        if goose_vector::eval_memory::is_active() {
            goose_vector::eval_memory::try_reserve_eval_bytes(
                add_cap.saturating_mul(size_of::<StringBuffer>()),
            )
            .map_err(ExecError::from_vector)?;
        }
        buffers
            .try_reserve_exact(next_cap - buffers.len())
            .map_err(|_| ExecError::overflow(format!("Too many {label} backing buffers")))?;
    }
    buffers.push(buf);
    Ok(id)
}

fn scatter_byte_views<V: Copy>(
    dst: ByteViewsDst<'_, V>,
    rows: &[u32],
    src_indices: Option<&[u32]>,
    src: ByteViewsSrc<'_, V>,
    codec: ByteViewCodec<V>,
) -> exn::Result<(), ExecError> {
    let ByteViewsDst {
        views: dst_views,
        buffers,
        known,
        known_guard,
        valid,
    } = dst;
    let ByteViewCodec {
        to_sv,
        from_sv,
        label,
    } = codec;
    let (sv, sb, vn, dict) = match src {
        ByteViewsSrc::NullConst => return Ok(()),
        ByteViewsSrc::Const(bytes) => {
            if rows.is_empty() {
                return Ok(());
            }
            let sv = if bytes.len() <= StringView::INLINE_MAX {
                StringView::new_inline(bytes)
            } else {
                goose_vector::eval_memory::try_reserve_eval_bytes(bytes.len())
                    .map_err(ExecError::from_vector)?;
                let buf_idx =
                    push_string_buffer(buffers, StringBuffer::from(bytes.to_vec()), label)?;
                StringView::new_out_of_line(bytes, buf_idx, 0)
            };
            let view = from_sv(sv);
            for &r in rows {
                let idx = r as usize;
                dst_views[idx] = view;
                valid.set(idx);
            }
            return Ok(());
        }
        ByteViewsSrc::Flat {
            views,
            buffers,
            nulls,
        } => (views, buffers, nulls, None),
        ByteViewsSrc::Dict {
            views,
            buffers,
            val_nulls,
            codes,
            dict_nulls,
        } => (views, buffers, val_nulls, Some((codes, dict_nulls))),
    };
    let mut cached_map: Option<(u32, u32)> = None;
    for (i, &r) in rows.iter().enumerate() {
        let si = src_indices.map_or(i, |idx| idx[i] as usize);
        let src_idx = if let Some((codes, dict_nulls)) = dict {
            if dict_nulls.is_some_and(|n| !n.is_set(si)) {
                continue;
            }
            let code = codes[si] as usize;
            if code >= sv.len() {
                exn::bail!(ExecError::data_corruption(
                    "Dictionary index out of bounds during CASE scatter",
                ));
            }
            code
        } else {
            si
        };
        if vn.is_some_and(|n| !n.is_set(src_idx)) {
            continue;
        }
        let mut v = to_sv(sv[src_idx]);
        if !v.is_inline() {
            let (old_buf, _) = v.out_of_line_loc();
            let new_buf = match cached_map {
                Some((prev_old, prev_new)) if prev_old == old_buf => prev_new,
                _ => {
                    let Some(buf) = sb.get(old_buf as usize) else {
                        exn::bail!(ExecError::data_corruption(format!(
                            "Out-of-line {label} buffer index out of bounds"
                        )));
                    };
                    let key = buf.identity_key();
                    let id = if let Some(&id) = known.get(&key) {
                        id
                    } else {
                        if goose_vector::eval_memory::is_active() && known.len() == known.capacity()
                        {
                            let next_cap = known.capacity().max(8).saturating_mul(2);
                            known_guard
                                .try_reserve_total(
                                    next_cap.saturating_mul(size_of::<((usize, usize), u32)>() + 8),
                                )
                                .map_err(ExecError::from_vector)?;
                        }
                        let id = push_string_buffer(buffers, buf.clone(), label)?;
                        known.insert(key, id);
                        id
                    };
                    cached_map = Some((old_buf, id));
                    id
                }
            };
            v.set_buf_idx(new_buf);
        }
        let idx = r as usize;
        dst_views[idx] = from_sv(v);
        valid.set(idx);
    }
    Ok(())
}

struct VariantArenaDst<'a> {
    slices: &'a mut [VariantSlice],
    arena: &'a mut Vec<u8>,
    arena_guard: &'a mut EvalScratchGuard,
    seen: &'a mut TableMap<(usize, u32, u32), VariantSlice>,
    seen_guard: &'a mut EvalScratchGuard,
    valid: &'a mut MutableBitmap,
}

impl VariantArenaDst<'_> {
    fn intern(
        &mut self,
        key: (usize, u32, u32),
        bytes: &[u8],
    ) -> exn::Result<VariantSlice, ExecError> {
        if let Some(&dest) = self.seen.get(&key) {
            return Ok(dest);
        }
        let offset = u32::try_from(self.arena.len())
            .map_err(|_| ExecError::overflow("Variant arena exceeds 32-bit size limit"))?;
        let len = u32::try_from(bytes.len())
            .map_err(|_| ExecError::overflow("Variant payload exceeds 32-bit size limit"))?;
        offset
            .checked_add(len)
            .ok_or_else(|| ExecError::overflow("Variant arena exceeds 32-bit size limit"))?;
        let needed = self.arena.len() + bytes.len();
        if needed > self.arena.capacity() {
            if goose_vector::eval_memory::is_active() {
                let target = needed.max(self.arena.capacity().saturating_mul(2));
                self.arena_guard
                    .try_reserve_total(target)
                    .map_err(ExecError::from_vector)?;
                self.arena
                    .try_reserve_exact(target - self.arena.len())
                    .map_err(|_| ExecError::overflow("Could not reserve Variant arena"))?;
            } else {
                self.arena
                    .try_reserve(bytes.len())
                    .map_err(|_| ExecError::overflow("Could not reserve Variant arena"))?;
            }
        }
        if goose_vector::eval_memory::is_active() && self.seen.len() == self.seen.capacity() {
            let next_cap = self.seen.capacity().max(8).saturating_mul(2);
            self.seen_guard
                .try_reserve_total(
                    next_cap.saturating_mul(size_of::<((usize, u32, u32), VariantSlice)>() + 8),
                )
                .map_err(ExecError::from_vector)?;
        }
        self.arena.extend_from_slice(bytes);
        let slice = VariantSlice { offset, len };
        self.seen.insert(key, slice);
        Ok(slice)
    }

    fn scatter(
        &mut self,
        rows: &[u32],
        src_indices: Option<&[u32]>,
        src: &Vector,
    ) -> exn::Result<(), ExecError> {
        match src {
            Vector::Constant(c) => match c.value() {
                ScalarValue::Null(_) => {}
                ScalarValue::Variant(vv) => {
                    if !rows.is_empty() {
                        let bytes = vv.as_bytes();
                        let len = u32::try_from(bytes.len()).map_err(|_| {
                            ExecError::overflow("Variant payload exceeds 32-bit size limit")
                        })?;
                        let dest = self.intern((bytes.as_ptr() as usize, 0, len), bytes)?;
                        for &r in rows {
                            let idx = r as usize;
                            self.slices[idx] = dest;
                            self.valid.set(idx);
                        }
                    }
                }
                _ => exn::bail!(ExecError::internal("Mismatched CASE Variant constant")),
            },
            Vector::Flat(FlatVector::Variant {
                slices: sv,
                arena: sa,
                nulls,
            }) => {
                let arena_ptr = sa.as_ptr() as usize;
                let arena_bytes = sa.as_slice();
                let src_slices = sv.as_slice();
                for (i, &r) in rows.iter().enumerate() {
                    let si = src_indices.map_or(i, |idx| idx[i] as usize);
                    if nulls.as_ref().is_some_and(|n| !n.is_set(si)) {
                        continue;
                    }
                    let s = src_slices[si];
                    let dest =
                        self.intern((arena_ptr, s.offset, s.len), s.as_bytes(arena_bytes))?;
                    let idx = r as usize;
                    self.slices[idx] = dest;
                    self.valid.set(idx);
                }
            }
            Vector::Dictionary(d) => {
                let FlatVector::Variant {
                    slices: sv,
                    arena: sa,
                    nulls: vn,
                } = d.values.as_ref()
                else {
                    exn::bail!(ExecError::internal("Mismatched CASE Variant dictionary"));
                };
                let arena_ptr = sa.as_ptr() as usize;
                let arena_bytes = sa.as_slice();
                let src_slices = sv.as_slice();
                let codes = d.indices.as_slice();
                for (i, &r) in rows.iter().enumerate() {
                    let si = src_indices.map_or(i, |idx| idx[i] as usize);
                    if d.nulls.as_ref().is_some_and(|n| !n.is_set(si)) {
                        continue;
                    }
                    let code = codes[si] as usize;
                    if code >= src_slices.len() {
                        exn::bail!(ExecError::data_corruption(
                            "Dictionary index out of bounds during CASE scatter",
                        ));
                    }
                    if vn.as_ref().is_some_and(|n| !n.is_set(code)) {
                        continue;
                    }
                    let s = src_slices[code];
                    let dest =
                        self.intern((arena_ptr, s.offset, s.len), s.as_bytes(arena_bytes))?;
                    let idx = r as usize;
                    self.slices[idx] = dest;
                    self.valid.set(idx);
                }
            }
            _ => exn::bail!(ExecError::internal("Mismatched CASE Variant branch")),
        }
        Ok(())
    }
}

macro_rules! define_case_target {
    ($($Kind:ident => $Prim:ty),* $(,)?) => {
        /// Pre-allocated in-place target buffer for general `CASE WHEN` and `TRY` recovery,
        /// eliminating per-branch `Vector::concat` and `gather_with_indices` permutation copies.
        enum CaseTarget {
            Null {
                len: usize,
            },
            Boolean {
                values: MutableBitmap,
                valid: MutableBitmap,
            },
            $(
                $Kind {
                    values: MutableBuffer<$Prim>,
                    valid: MutableBitmap,
                },
            )*
            Decimal128 {
                values: MutableBuffer<i128>,
                valid: MutableBitmap,
                precision: u8,
                scale: i8,
            },
            Utf8 {
                views: MutableBuffer<StringView>,
                buffers: Vec<StringBuffer>,
                known: TableMap<(usize, usize), u32>,
                known_guard: EvalScratchGuard,
                valid: MutableBitmap,
                is_ascii: bool,
            },
            Binary {
                views: MutableBuffer<BinaryView>,
                buffers: Vec<StringBuffer>,
                known: TableMap<(usize, usize), u32>,
                known_guard: EvalScratchGuard,
                valid: MutableBitmap,
            },
            Variant {
                slices: MutableBuffer<VariantSlice>,
                arena: Vec<u8>,
                seen: TableMap<(usize, u32, u32), VariantSlice>,
                arena_guard: EvalScratchGuard,
                seen_guard: EvalScratchGuard,
                valid: MutableBitmap,
            },
        }

        impl CaseTarget {
            fn try_new(target: &DataType, n: usize) -> exn::Result<Self, ExecError> {
                if *target == DataType::Null {
                    return Ok(Self::Null { len: n });
                }
                let bits = bitmap_bytes(n);
                let data_bytes = match target {
                    DataType::Boolean => bits,
                    DataType::Utf8 | DataType::Binary => n.saturating_mul(size_of::<StringView>()),
                    DataType::Variant => n.saturating_mul(size_of::<VariantSlice>()),
                    _ => n.saturating_mul(target.nominal_byte_width()),
                };
                goose_vector::eval_memory::try_reserve_eval_bytes(data_bytes.saturating_add(bits))
                    .map_err(ExecError::from_vector)?;
                let valid = MutableBitmap::new_all_unset(n);
                Ok(match *target {
                    DataType::Null => unreachable!("handled above"),
                    DataType::Boolean => Self::Boolean {
                        values: MutableBitmap::new_all_unset(n),
                        valid,
                    },
                    $(
                        DataType::$Kind => Self::$Kind {
                            values: MutableBuffer::zeroed(n),
                            valid,
                        },
                    )*
                    DataType::Decimal(precision, scale) => Self::Decimal128 {
                        values: MutableBuffer::zeroed(n),
                        valid,
                        precision,
                        scale,
                    },
                    DataType::Utf8 => Self::Utf8 {
                        views: MutableBuffer::zeroed(n),
                        buffers: Vec::new(),
                        known: TableMap::default(),
                        known_guard: EvalScratchGuard::default(),
                        valid,
                        is_ascii: true,
                    },
                    DataType::Binary => Self::Binary {
                        views: MutableBuffer::zeroed(n),
                        buffers: Vec::new(),
                        known: TableMap::default(),
                        known_guard: EvalScratchGuard::default(),
                        valid,
                    },
                    DataType::Variant => Self::Variant {
                        slices: MutableBuffer::zeroed(n),
                        arena: Vec::new(),
                        seen: TableMap::default(),
                        arena_guard: EvalScratchGuard::default(),
                        seen_guard: EvalScratchGuard::default(),
                        valid,
                    },
                    _ => exn::bail!(ExecError::type_mismatch(format!(
                        "Unsupported CASE target type: {target:?}"
                    ))),
                })
            }

            /// Whether scattering copies payloads out of `src` rather than retaining shared
            /// `StringBuffer` slab handles from `src`.
            fn copies_payload(&self) -> bool {
                !matches!(self, Self::Utf8 { .. } | Self::Binary { .. })
            }

            /// Clears pointer-keyed Variant arena dedup entries before dropping a temporary
            /// branch vector whose heap address might later be recycled by the allocator.
            fn clear_variant_dedup(&mut self) {
                if let Self::Variant { seen, .. } = self {
                    seen.clear();
                }
            }

            /// Scatters `src` (length `rows.len()`) directly into target positions `rows`.
            fn scatter(&mut self, rows: &[u32], src: &Vector) -> exn::Result<(), ExecError> {
                debug_assert_eq!(rows.len(), src.len());
                self.scatter_indexed(rows, src, None)
            }

            /// Scatters elements of `src` (selected by `src_indices` when `Some`, or `0..rows.len()`
            /// when `None`) directly into target positions `rows`.
            fn scatter_indexed(
                &mut self,
                rows: &[u32],
                src: &Vector,
                src_indices: Option<&[u32]>,
            ) -> exn::Result<(), ExecError> {
                if let Some(idx) = src_indices {
                    debug_assert_eq!(rows.len(), idx.len());
                } else {
                    debug_assert_eq!(rows.len(), src.len());
                }
                macro_rules! scatter_prim {
                    ($dst:expr, $valid:expr, $kind:ident) => {{
                        let slice = $dst.as_mut_slice();
                        match src {
                            Vector::Constant(c) => {
                                if let ScalarValue::$kind(v, ..) = *c.value() {
                                    for &r in rows {
                                        let idx = r as usize;
                                        slice[idx] = v;
                                        $valid.set(idx);
                                    }
                                }
                            }
                            Vector::Flat(FlatVector::$kind { values, nulls, .. }) => {
                                let sv = values.as_slice();
                                match (nulls, src_indices) {
                                    (None, None) => {
                                        for (i, &r) in rows.iter().enumerate() {
                                            let idx = r as usize;
                                            slice[idx] = sv[i];
                                            $valid.set(idx);
                                        }
                                    }
                                    (None, Some(indices)) => {
                                        for (&si, &r) in indices.iter().zip(rows) {
                                            let idx = r as usize;
                                            slice[idx] = sv[si as usize];
                                            $valid.set(idx);
                                        }
                                    }
                                    (Some(n), None) => {
                                        for (i, &r) in rows.iter().enumerate() {
                                            if n.is_set(i) {
                                                let idx = r as usize;
                                                slice[idx] = sv[i];
                                                $valid.set(idx);
                                            }
                                        }
                                    }
                                    (Some(n), Some(indices)) => {
                                        for (&si, &r) in indices.iter().zip(rows) {
                                            let si = si as usize;
                                            if n.is_set(si) {
                                                let idx = r as usize;
                                                slice[idx] = sv[si];
                                                $valid.set(idx);
                                            }
                                        }
                                    }
                                }
                            }
                            Vector::Dictionary(d) => {
                                let FlatVector::$kind { values, nulls: vn, .. } = d.values.as_ref()
                                else {
                                    exn::bail!(ExecError::internal("Mismatched CASE branch dictionary"));
                                };
                                let sv = values.as_slice();
                                let codes = d.indices.as_slice();
                                for (i, &r) in rows.iter().enumerate() {
                                    let si = src_indices.map_or(i, |idx| idx[i] as usize);
                                    if d.nulls.as_ref().is_some_and(|n| !n.is_set(si)) {
                                        continue;
                                    }
                                    let code = codes[si] as usize;
                                    if code >= sv.len() {
                                        exn::bail!(ExecError::data_corruption(
                                            "Dictionary index out of bounds during CASE scatter",
                                        ));
                                    }
                                    if vn.as_ref().is_some_and(|n| !n.is_set(code)) {
                                        continue;
                                    }
                                    let idx = r as usize;
                                    slice[idx] = sv[code];
                                    $valid.set(idx);
                                }
                            }
                            _ => exn::bail!(ExecError::internal("Mismatched CASE branch type")),
                        }
                    }};
                }

                match self {
                    Self::Null { .. } => {
                        if src.data_type() != DataType::Null {
                            exn::bail!(ExecError::internal("Mismatched CASE Null branch"));
                        }
                    }
                    Self::Boolean { values, valid } => match src {
                        Vector::Constant(c) => {
                            if let ScalarValue::Boolean(b) = *c.value() {
                                for &r in rows {
                                    let idx = r as usize;
                                    if b {
                                        values.set(idx);
                                    }
                                    valid.set(idx);
                                }
                            }
                        }
                        Vector::Flat(FlatVector::Boolean {
                            values: sv, nulls, ..
                        }) => {
                            for (i, &r) in rows.iter().enumerate() {
                                let si = src_indices.map_or(i, |idx| idx[i] as usize);
                                if nulls.as_ref().is_none_or(|n| n.is_set(si)) {
                                    let idx = r as usize;
                                    if sv.is_set(si) {
                                        values.set(idx);
                                    }
                                    valid.set(idx);
                                }
                            }
                        }
                        Vector::Dictionary(d) => {
                            let FlatVector::Boolean {
                                values: sv,
                                nulls: vn,
                                ..
                            } = d.values.as_ref()
                            else {
                                exn::bail!(ExecError::internal("Mismatched CASE Boolean dictionary"));
                            };
                            let codes = d.indices.as_slice();
                            for (i, &r) in rows.iter().enumerate() {
                                let si = src_indices.map_or(i, |idx| idx[i] as usize);
                                if d.nulls.as_ref().is_some_and(|n| !n.is_set(si)) {
                                    continue;
                                }
                                let code = codes[si] as usize;
                                if code >= sv.len() {
                                    exn::bail!(ExecError::data_corruption(
                                        "Dictionary index out of bounds during CASE scatter",
                                    ));
                                }
                                if vn.as_ref().is_some_and(|n| !n.is_set(code)) {
                                    continue;
                                }
                                let idx = r as usize;
                                if sv.is_set(code) {
                                    values.set(idx);
                                }
                                valid.set(idx);
                            }
                        }
                        _ => exn::bail!(ExecError::internal("Mismatched CASE Boolean branch")),
                    },
                    $(Self::$Kind { values, valid } => scatter_prim!(values, valid, $Kind),)*
                    Self::Decimal128 { values, valid, .. } => {
                        scatter_prim!(values, valid, Decimal128)
                    }
                    Self::Utf8 {
                        views,
                        buffers,
                        known,
                        known_guard,
                        valid,
                        is_ascii,
                    } => {
                        let byte_src = match src {
                            Vector::Constant(c) => match c.value() {
                                ScalarValue::Utf8(s) => {
                                    if !rows.is_empty() {
                                        *is_ascii &= s.is_ascii();
                                    }
                                    ByteViewsSrc::Const(s.as_bytes())
                                }
                                _ => ByteViewsSrc::NullConst,
                            },
                            Vector::Flat(FlatVector::Utf8 {
                                views: sv,
                                buffers: sb,
                                nulls,
                                is_ascii: src_ascii,
                            }) => {
                                if !rows.is_empty() {
                                    *is_ascii &= *src_ascii;
                                }
                                ByteViewsSrc::Flat {
                                    views: sv.as_slice(),
                                    buffers: sb.as_slice(),
                                    nulls: nulls.as_ref(),
                                }
                            }
                            Vector::Dictionary(d) => {
                                let FlatVector::Utf8 {
                                    views: sv,
                                    buffers: sb,
                                    nulls: vn,
                                    is_ascii: src_ascii,
                                } = d.values.as_ref()
                                else {
                                    exn::bail!(ExecError::internal("Mismatched CASE Utf8 dictionary"));
                                };
                                if !rows.is_empty() {
                                    *is_ascii &= *src_ascii;
                                }
                                ByteViewsSrc::Dict {
                                    views: sv.as_slice(),
                                    buffers: sb.as_slice(),
                                    val_nulls: vn.as_ref(),
                                    codes: d.indices.as_slice(),
                                    dict_nulls: d.nulls.as_ref(),
                                }
                            }
                            _ => exn::bail!(ExecError::internal("Mismatched CASE Utf8 branch")),
                        };
                        scatter_byte_views(
                            ByteViewsDst {
                                views: views.as_mut_slice(),
                                buffers,
                                known,
                                known_guard,
                                valid,
                            },
                            rows,
                            src_indices,
                            byte_src,
                            ByteViewCodec {
                                to_sv: |v| v,
                                from_sv: |v| v,
                                label: "Utf8",
                            },
                        )?;
                    }
                    Self::Binary {
                        views,
                        buffers,
                        known,
                        known_guard,
                        valid,
                    } => {
                        let byte_src = match src {
                            Vector::Constant(c) => match c.value() {
                                ScalarValue::Binary(b) => ByteViewsSrc::Const(b.as_slice()),
                                _ => ByteViewsSrc::NullConst,
                            },
                            Vector::Flat(FlatVector::Binary {
                                views: sv,
                                buffers: sb,
                                nulls,
                            }) => ByteViewsSrc::Flat {
                                views: sv.as_slice(),
                                buffers: sb.as_slice(),
                                nulls: nulls.as_ref(),
                            },
                            Vector::Dictionary(d) => {
                                let FlatVector::Binary {
                                    views: sv,
                                    buffers: sb,
                                    nulls: vn,
                                } = d.values.as_ref()
                                else {
                                    exn::bail!(ExecError::internal(
                                        "Mismatched CASE Binary dictionary"
                                    ));
                                };
                                ByteViewsSrc::Dict {
                                    views: sv.as_slice(),
                                    buffers: sb.as_slice(),
                                    val_nulls: vn.as_ref(),
                                    codes: d.indices.as_slice(),
                                    dict_nulls: d.nulls.as_ref(),
                                }
                            }
                            _ => exn::bail!(ExecError::internal("Mismatched CASE Binary branch")),
                        };
                        scatter_byte_views(
                            ByteViewsDst {
                                views: views.as_mut_slice(),
                                buffers,
                                known,
                                known_guard,
                                valid,
                            },
                            rows,
                            src_indices,
                            byte_src,
                            ByteViewCodec {
                                to_sv: |v: BinaryView| v.0,
                                from_sv: BinaryView::from,
                                label: "Binary",
                            },
                        )?;
                    }
                    Self::Variant {
                        slices,
                        arena,
                        seen,
                        arena_guard,
                        seen_guard,
                        valid,
                    } => {
                        VariantArenaDst {
                            slices: slices.as_mut_slice(),
                            arena,
                            arena_guard,
                            seen,
                            seen_guard,
                            valid,
                        }
                        .scatter(rows, src_indices, src)?;
                    }
                }
                Ok(())
            }

            fn try_finish(self) -> exn::Result<Vector, ExecError> {
                let finalize_nulls = |valid: MutableBitmap| {
                    let bm = valid.freeze();
                    if bm.all_set() { None } else { Some(bm) }
                };
                Ok(Vector::Flat(match self {
                    Self::Null { len } => return Ok(Vector::new_null(DataType::Null, len)),
                    Self::Boolean { values, valid } => FlatVector::Boolean {
                        values: values.freeze(),
                        nulls: finalize_nulls(valid),
                    },
                    $(
                        Self::$Kind { values, valid } => FlatVector::$Kind {
                            values: values.freeze(),
                            nulls: finalize_nulls(valid),
                        },
                    )*
                    Self::Decimal128 {
                        values,
                        valid,
                        precision,
                        scale,
                    } => FlatVector::Decimal128 {
                        values: values.freeze(),
                        precision,
                        scale,
                        nulls: finalize_nulls(valid),
                    },
                    Self::Utf8 {
                        views,
                        buffers,
                        known,
                        known_guard,
                        valid,
                        is_ascii,
                    } => {
                        drop((known, known_guard));
                        FlatVector::Utf8 {
                            views: views.freeze(),
                            buffers: Arc::new(buffers),
                            nulls: finalize_nulls(valid),
                            is_ascii,
                        }
                    }
                    Self::Binary {
                        views,
                        buffers,
                        known,
                        known_guard,
                        valid,
                    } => {
                        drop((known, known_guard));
                        FlatVector::Binary {
                            views: views.freeze(),
                            buffers: Arc::new(buffers),
                            nulls: finalize_nulls(valid),
                        }
                    }
                    Self::Variant {
                        slices,
                        arena,
                        seen,
                        arena_guard,
                        seen_guard,
                        valid,
                    } => {
                        drop((seen, seen_guard));
                        goose_vector::eval_memory::try_reserve_eval_bytes(arena.len())
                            .map_err(ExecError::from_vector)?;
                        let aligned = AlignedBuffer::from_slice(&arena);
                        drop((arena, arena_guard));
                        FlatVector::Variant {
                            slices: slices.freeze(),
                            arena: aligned,
                            nulls: finalize_nulls(valid),
                        }
                    }
                }))
            }
        }
    };
}

define_case_target! {
    Int8 => i8,
    Int16 => i16,
    Int32 => i32,
    Int64 => i64,
    UInt8 => u8,
    UInt16 => u16,
    UInt32 => u32,
    UInt64 => u64,
    Float32 => f32,
    Float64 => f64,
    Date32 => i32,
    TimestampMicros => i64,
}

pub fn case(
    frame: Frame<'_>,
    target: &DataType,
    operand: Option<&Block>,
    branches: &[(Block, Block)],
    otherwise: Option<&Block>,
    active: Mask<'_>,
) -> exn::Result<Value, ExecError> {
    let n = frame.batch.num_rows;
    let mut scratch = EvalScratchGuard::default();
    let index_lists = 2 + usize::from(operand.is_some());
    scratch
        .try_reserve_total(
            n.saturating_mul(index_lists * size_of::<u32>())
                .saturating_add(bitmap_bytes(n).saturating_mul(4)),
        )
        .map_err(ExecError::from_vector)?;
    let mut remaining = active
        .cloned()
        .map_or_else(|| Bitmap::new_all_set(n), SelectivityVector::into_bitmap);
    let eval = |block: &Block, rows: &[u32]| block.on_rows(frame, rows);
    let indices = |bits: &Bitmap| {
        let mut rows = Vec::with_capacity(bits.count_ones());
        rows.extend(bits.iter_set_bits().map(|r| r as u32));
        rows
    };
    let operand_mark = goose_vector::eval_memory::held_bytes();
    let mut base = match operand {
        Some(e) if remaining.any_set() => Some(eval(e, &indices(&remaining))?),
        _ => None,
    };
    let mut operand_bytes = goose_vector::eval_memory::held_bytes().saturating_sub(operand_mark);
    let mut replacement_bytes = if matches!(base.as_ref(), Some(Vector::Flat(f)) if !f.data_type().is_variable_width())
    {
        std::mem::take(&mut operand_bytes)
    } else {
        0
    };

    let mut writer: Option<CaseTarget> = None;
    let mut single_full: Option<Vector> = None;

    let mut assign = |value: &Block, rows: &[u32]| -> exn::Result<(), ExecError> {
        if rows.is_empty() {
            return Ok(());
        }
        if writer.is_none() && rows.len() == n {
            single_full = Some(branch_value(eval(value, rows)?, target)?);
            return Ok(());
        }
        if writer.is_none() {
            writer = Some(CaseTarget::try_new(target, n)?);
        }
        writer
            .as_mut()
            .unwrap()
            .assign(target, rows, || eval(value, rows))
    };

    for (when, then) in branches {
        if !remaining.any_set() {
            break;
        }
        let pending = indices(&remaining);
        let mark = goose_vector::eval_memory::held_bytes();
        let value = eval(when, &pending)?;
        let mut matched = Vec::with_capacity(pending.len());
        let mut rest = MutableBitmap::new_all_unset(n);
        let mut base_rest = Vec::with_capacity(if base.is_some() { pending.len() } else { 0 });
        let comparison = base
            .as_ref()
            .and_then(|v| {
                goose_function::eval_cmp_selection_with_active(
                    v,
                    goose_ir::BinaryOp::Eq,
                    &value,
                    None,
                )
                .ok()
            })
            .map(|s| s.into_bitmap());
        let bools = if base.is_none() {
            Some(value.to_flat())
        } else {
            None
        };
        for (i, &row) in pending.iter().enumerate() {
            let yes = match (&comparison, &bools) {
                (Some(mask), _) => mask.is_set(i),
                (_, Some(FlatVector::Boolean { values, nulls, .. })) => {
                    values.is_set(i) && nulls.as_ref().is_none_or(|n| n.is_set(i))
                }
                _ => base.as_ref().is_some_and(|v| {
                    v.get_scalar(i)
                        .sql_partial_cmp(&value.get_scalar(i))
                        .is_some_and(|o| o.is_eq())
                }),
            };
            if !yes {
                rest.set(row as usize);
            }
            if yes {
                matched.push(row);
            } else if base.is_some() {
                base_rest.push(i as u32);
            }
        }
        drop((comparison, bools, value));
        goose_vector::eval_memory::release_eval_bytes(
            goose_vector::eval_memory::held_bytes().saturating_sub(mark),
        );
        assign(then, &matched)?;
        remaining = rest.freeze();
        if let Some(v) = &mut base
            && !matched.is_empty()
            && !base_rest.is_empty()
        {
            let mark = goose_vector::eval_memory::held_bytes();
            *v = v
                .gather_with_indices(&base_rest)
                .map_err(ExecError::from_vector)?;
            let bytes = goose_vector::eval_memory::held_bytes().saturating_sub(mark);
            goose_vector::eval_memory::release_eval_bytes(replacement_bytes);
            replacement_bytes = bytes;
        }
    }
    drop(base);
    goose_vector::eval_memory::release_eval_bytes(operand_bytes.saturating_add(replacement_bytes));
    if let Some(value) = otherwise {
        assign(value, &indices(&remaining))?;
    }
    if let Some(full) = single_full {
        return Ok(full);
    }
    match writer {
        Some(w) => w.try_finish(),
        None => Ok(Vector::new_null(target.clone(), n)),
    }
}
