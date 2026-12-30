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
use goose_vector::BinaryView;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::ExecError;
use crate::expr_compile::dag::Block;
use crate::expr_compile::eval::Frame;
use crate::expr_compile::eval::Mask;
use crate::expr_compile::eval::Value;
use crate::expr_compile::eval::bitmap_bytes;

/// Admit the decoded concat peak before materializing any branch. Reordering
/// shares its slabs and arena, so only their retained payload outlives concat.
pub(crate) fn assemble_case(
    target: &DataType,
    parts: &[Vector],
    order: &[u32],
) -> exn::Result<Vector, ExecError> {
    let mut scratch = EvalScratchGuard::default();
    if goose_vector::eval_memory::is_active() {
        scratch
            .try_reserve_total(crate::operators::window::concat_workspace_bytes(parts))
            .map_err(ExecError::from_vector)?;
    }
    let vectors: Vec<_> = parts.iter().collect();
    let joined = Vector::concat(target, &vectors).map_err(ExecError::from_vector)?;
    if joined.len() == order.len() && matches!(&joined, Vector::Constant(_)) {
        scratch.transfer_to_scope();
        return Ok(joined);
    }
    let out = joined
        .gather_with_indices(order)
        .map_err(ExecError::from_vector)?;
    let retained = match &out {
        Vector::Flat(FlatVector::Variant { arena, .. }) => arena.len(),
        Vector::Flat(FlatVector::Utf8 { .. } | FlatVector::Binary { .. }) => parts
            .iter()
            .map(crate::operators::window::peeled_constant_payload_bytes)
            .sum(),
        _ => 0,
    };
    drop(joined);
    scratch
        .try_resize(retained)
        .map_err(ExecError::from_vector)?;
    scratch.transfer_to_scope();
    Ok(out)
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

struct ByteViewCodec<V> {
    to_sv: fn(V) -> StringView,
    from_sv: fn(StringView) -> V,
    label: &'static str,
}

fn scatter_byte_views<V: Copy>(
    dst: &mut [V],
    buffers: &mut Vec<StringBuffer>,
    valid: &mut MutableBitmap,
    rows: &[u32],
    src: ByteViewsSrc<'_, V>,
    codec: ByteViewCodec<V>,
) -> exn::Result<(), ExecError> {
    let ByteViewCodec {
        to_sv,
        from_sv,
        label,
    } = codec;
    let (sv, sb, vn, dict) = match src {
        ByteViewsSrc::NullConst => return Ok(()),
        ByteViewsSrc::Const(bytes) => {
            let sv = if bytes.len() <= StringView::INLINE_MAX {
                StringView::new_inline(bytes)
            } else {
                goose_vector::eval_memory::try_reserve_eval_bytes(bytes.len())
                    .map_err(ExecError::from_vector)?;
                let buf_idx = u32::try_from(buffers.len()).map_err(|_| {
                    ExecError::internal(format!("CASE {label} buffer index overflow"))
                })?;
                buffers.push(StringBuffer::from(bytes.to_vec()));
                StringView::new_out_of_line(bytes, buf_idx, 0)
            };
            let view = from_sv(sv);
            for &r in rows {
                let idx = r as usize;
                dst[idx] = view;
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
    let base_buf = u32::try_from(buffers.len())
        .map_err(|_| ExecError::internal(format!("CASE {label} buffer index overflow")))?;
    let mut remap_needed = false;
    for (i, &r) in rows.iter().enumerate() {
        let src_idx = if let Some((codes, dict_nulls)) = dict {
            if dict_nulls.is_some_and(|n| !n.is_set(i)) {
                continue;
            }
            codes[i] as usize
        } else {
            i
        };
        if vn.is_some_and(|n| !n.is_set(src_idx)) {
            continue;
        }
        let mut v = to_sv(sv[src_idx]);
        if !v.is_inline() {
            remap_needed = true;
            let (old_buf, _) = v.out_of_line_loc();
            v.set_buf_idx(base_buf + old_buf);
        }
        let idx = r as usize;
        dst[idx] = from_sv(v);
        valid.set(idx);
    }
    if remap_needed {
        goose_vector::eval_memory::try_reserve_eval_bytes(
            sb.len().saturating_mul(size_of::<StringBuffer>()),
        )
        .map_err(ExecError::from_vector)?;
        buffers.extend(sb.iter().cloned());
    }
    Ok(())
}

macro_rules! define_case_target {
    ($($Kind:ident => $Prim:ty),* $(,)?) => {
        /// Pre-allocated in-place target buffer for general `CASE WHEN`, eliminating per-branch
        /// `Vector::concat` and second `gather_with_indices` permutation copies.
        enum CaseTarget {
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
                valid: MutableBitmap,
            },
            Binary {
                views: MutableBuffer<BinaryView>,
                buffers: Vec<StringBuffer>,
                valid: MutableBitmap,
            },
        }

        impl CaseTarget {
            fn supports(target: &DataType) -> bool {
                matches!(
                    target,
                    DataType::Boolean
                        $(| DataType::$Kind)*
                        | DataType::Decimal(..)
                        | DataType::Utf8
                        | DataType::Binary
                )
            }

            fn try_new(target: &DataType, n: usize) -> exn::Result<Self, ExecError> {
                let bits = bitmap_bytes(n);
                let data_bytes = match target {
                    DataType::Boolean => bits,
                    DataType::Utf8 | DataType::Binary => n.saturating_mul(size_of::<StringView>()),
                    _ => n.saturating_mul(target.nominal_byte_width()),
                };
                goose_vector::eval_memory::try_reserve_eval_bytes(data_bytes.saturating_add(bits))
                    .map_err(ExecError::from_vector)?;
                let valid = MutableBitmap::new_all_unset(n);
                Ok(match *target {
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
                        valid,
                    },
                    DataType::Binary => Self::Binary {
                        views: MutableBuffer::zeroed(n),
                        buffers: Vec::new(),
                        valid,
                    },
                    _ => unreachable!("CaseTarget::supports checked"),
                })
            }

            fn is_fixed_width(&self) -> bool {
                !matches!(self, Self::Utf8 { .. } | Self::Binary { .. })
            }

            /// Scatters `src` (length `rows.len()`) directly into target positions `rows`.
            fn scatter(&mut self, rows: &[u32], src: &Vector) -> exn::Result<(), ExecError> {
                debug_assert_eq!(rows.len(), src.len());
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
                                match nulls {
                                    None => {
                                        for (i, &r) in rows.iter().enumerate() {
                                            let idx = r as usize;
                                            slice[idx] = sv[i];
                                            $valid.set(idx);
                                        }
                                    }
                                    Some(n) => {
                                        for (i, &r) in rows.iter().enumerate() {
                                            if n.is_set(i) {
                                                let idx = r as usize;
                                                slice[idx] = sv[i];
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
                                    if d.nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                                        continue;
                                    }
                                    let code = codes[i] as usize;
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
                                if nulls.as_ref().is_none_or(|n| n.is_set(i)) {
                                    let idx = r as usize;
                                    if sv.is_set(i) {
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
                                if d.nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                                    continue;
                                }
                                let code = codes[i] as usize;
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
                        valid,
                    } => {
                        let byte_src = match src {
                            Vector::Constant(c) => match c.value() {
                                ScalarValue::Utf8(s) => ByteViewsSrc::Const(s.as_bytes()),
                                _ => ByteViewsSrc::NullConst,
                            },
                            Vector::Flat(FlatVector::Utf8 {
                                views: sv,
                                buffers: sb,
                                nulls,
                                ..
                            }) => ByteViewsSrc::Flat {
                                views: sv.as_slice(),
                                buffers: sb.as_slice(),
                                nulls: nulls.as_ref(),
                            },
                            Vector::Dictionary(d) => {
                                let FlatVector::Utf8 {
                                    views: sv,
                                    buffers: sb,
                                    nulls: vn,
                                    ..
                                } = d.values.as_ref()
                                else {
                                    exn::bail!(ExecError::internal("Mismatched CASE Utf8 dictionary"));
                                };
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
                            views.as_mut_slice(),
                            buffers,
                            valid,
                            rows,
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
                            views.as_mut_slice(),
                            buffers,
                            valid,
                            rows,
                            byte_src,
                            ByteViewCodec {
                                to_sv: |v: BinaryView| v.0,
                                from_sv: BinaryView::from,
                                label: "Binary",
                            },
                        )?;
                    }
                }
                Ok(())
            }

            fn finish(self) -> Vector {
                let finalize_nulls = |valid: MutableBitmap| {
                    let bm = valid.freeze();
                    if bm.all_set() { None } else { Some(bm) }
                };
                Vector::Flat(match self {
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
                        valid,
                    } => FlatVector::Utf8 {
                        views: views.freeze(),
                        buffers: Arc::new(buffers),
                        nulls: finalize_nulls(valid),
                        is_ascii: false,
                    },
                    Self::Binary {
                        views,
                        buffers,
                        valid,
                    } => FlatVector::Binary {
                        views: views.freeze(),
                        buffers: Arc::new(buffers),
                        nulls: finalize_nulls(valid),
                    },
                })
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
    let use_in_place = CaseTarget::supports(target);
    let mut scratch = EvalScratchGuard::default();
    let index_lists = if use_in_place { 2 } else { 3 } + usize::from(operand.is_some());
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

    // Fast path: in-place target buffer scatter (zero concat / zero second gather).
    let mut writer: Option<CaseTarget> = None;
    let mut single_full: Option<Vector> = None;
    // Fallback path for Variant / nested types not handled by `CaseTarget`.
    let mut order = if use_in_place {
        Vec::new()
    } else {
        vec![u32::MAX; n]
    };
    let mut parts = Vec::new();
    let mut written = 0u32;

    let mut assign = |value: &Block, rows: &[u32]| -> exn::Result<(), ExecError> {
        if rows.is_empty() {
            return Ok(());
        }
        if use_in_place {
            if writer.is_none() && rows.len() == n {
                let v = eval(value, rows)?;
                let v = if v.data_type() == *target {
                    v
                } else {
                    goose_function::cast_vector(&v, target).map_err(ExecError::from_vector)?
                };
                single_full = Some(v);
                written = n as u32;
                return Ok(());
            }
            if writer.is_none() {
                writer = Some(CaseTarget::try_new(target, n)?);
            }
            let target_buf = writer.as_mut().unwrap();
            let mark = goose_vector::eval_memory::held_bytes();
            let v = eval(value, rows)?;
            let v = if v.data_type() == *target {
                v
            } else {
                goose_function::cast_vector(&v, target).map_err(ExecError::from_vector)?
            };
            target_buf.scatter(rows, &v)?;
            let fixed = target_buf.is_fixed_width();
            drop(v);
            if fixed {
                goose_vector::eval_memory::release_eval_bytes(
                    goose_vector::eval_memory::held_bytes().saturating_sub(mark),
                );
            }
            written += rows.len() as u32;
            return Ok(());
        }
        let v = eval(value, rows)?;
        let v = if v.data_type() == *target {
            v
        } else {
            goose_function::cast_vector(&v, target).map_err(ExecError::from_vector)?
        };
        for &r in rows {
            order[r as usize] = written;
            written += 1;
        }
        parts.push(v);
        Ok(())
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
    if use_in_place {
        if let Some(full) = single_full {
            return Ok(full);
        }
        return Ok(match writer {
            Some(w) => w.finish(),
            None => Vector::new_null(target.clone(), n),
        });
    }
    if parts.is_empty() {
        return Ok(Vector::new_null(target.clone(), n));
    }
    if parts.len() == 1 && written as usize == n {
        return Ok(parts.pop().unwrap());
    }
    if written as usize != n {
        parts.push(Vector::new_null(target.clone(), 1));
        for v in &mut order {
            if *v == u32::MAX {
                *v = written;
            }
        }
    }
    assemble_case(target, &parts, &order)
}
