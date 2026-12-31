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

//! Vectorized payload decode and predicate evaluation over `GOF1` `DecodedPageOffsets`.

use std::sync::Arc;

use exn::Result;
use goose_format::paged::DecodedPageOffsets;
use goose_format::paged::OffsetsPageKind;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::eval_early_predicates;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::BinaryView;
use goose_vector::Bitmap;
use goose_vector::ConstantVector;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::bitpack::bitmap_from_validity_mask;

fn gather_nulls(offsets: &DecodedPageOffsets, active_rows: Option<&[u32]>) -> Option<Bitmap> {
    let bm = offsets.nulls.as_ref()?;
    match active_rows {
        None => Some(bitmap_from_validity_mask(bm)),
        Some(rows) => {
            let mut out = MutableBitmap::with_capacity(rows.len());
            let mut any_null = false;
            for &r in rows {
                let valid = bm.is_set(r as usize);
                out.push(valid);
                any_null |= !valid;
            }
            any_null.then(|| out.freeze())
        }
    }
}

pub trait DecodedPageOffsetsExt {
    fn selected_nulls(&self, active_rows: &[u32]) -> Option<Bitmap>;
    #[cfg_attr(
        not(feature = "test-utils"),
        expect(
            dead_code,
            reason = "Used by goose-io tests and upcoming ColumnProjection offsets evaluation"
        )
    )]
    fn eval_length(
        &self,
        char_length: bool,
        active_rows: Option<&[u32]>,
    ) -> Result<Vector, IoError>;
    #[cfg_attr(
        not(feature = "test-utils"),
        expect(
            dead_code,
            reason = "Used by goose-io tests and upcoming ColumnProjection offsets evaluation"
        )
    )]
    fn eval_is_empty(&self, negated: bool, active_rows: Option<&[u32]>) -> Vector;
    #[cfg_attr(
        not(feature = "test-utils"),
        expect(
            dead_code,
            reason = "Used by goose-io tests and upcoming ColumnProjection offsets evaluation"
        )
    )]
    fn eval_is_null(&self, negated: bool, active_rows: Option<&[u32]>) -> Vector;
    fn eval_predicates(
        &self,
        preds: &[EarlyPredicate],
        data_type: &DataType,
        initial_active: Option<&SelectivityVector>,
    ) -> Option<SelectivityVector>;
    #[cfg_attr(
        not(feature = "test-utils"),
        expect(
            dead_code,
            reason = "Reserved for upcoming ColumnProjection direct offsets predicate evaluation"
        )
    )]
    fn eval_length_predicates(
        &self,
        char_length: bool,
        preds: &[EarlyPredicate],
        initial_active: Option<&SelectivityVector>,
        need_output_vector: bool,
    ) -> Result<(SelectivityVector, Option<Vector>), IoError>;
    #[cfg_attr(
        not(feature = "test-utils"),
        expect(
            dead_code,
            reason = "Reserved for upcoming ColumnProjection direct offsets predicate evaluation"
        )
    )]
    fn eval_is_valid_predicates(
        &self,
        preds: &[EarlyPredicate],
        initial_active: Option<&SelectivityVector>,
        need_output_vector: bool,
    ) -> Result<(SelectivityVector, Option<Vector>), IoError>;
    fn decode_plain_payload_owned(&self, payload: Vec<u8>) -> Result<Vector, IoError>;
    fn decode_plain_payload(
        &self,
        payload: &[u8],
        active_rows: Option<&[u32]>,
    ) -> Result<Vector, IoError>;
    fn decode_sub_block_payload_owned(
        &self,
        payload: Vec<u8>,
        row_start: usize,
        row_count: usize,
    ) -> Result<Vector, IoError>;
}

impl DecodedPageOffsetsExt for DecodedPageOffsets {
    fn selected_nulls(&self, active_rows: &[u32]) -> Option<Bitmap> {
        gather_nulls(self, Some(active_rows))
    }

    /// Evaluates `LENGTH(col)` (`char_length = true` for `Utf8`, `false` for `Binary`) or
    /// `OCTET_LENGTH(col)` (`char_length = false`) directly into an `Int32` vector without
    /// reading payload pages.
    fn eval_length(
        &self,
        char_length: bool,
        active_rows: Option<&[u32]>,
    ) -> Result<Vector, IoError> {
        let out_rows = active_rows.map_or(self.num_rows, <[u32]>::len);
        let to_i32 = |n: u32| -> Result<i32, IoError> {
            i32::try_from(n).map_err(|_| IoError::overflow("String length exceeds INT").into())
        };
        if self.all_null {
            return Ok(Vector::new_null(DataType::Int32, out_rows));
        }
        match &self.kind {
            OffsetsPageKind::AllNull => Ok(Vector::new_null(DataType::Int32, out_rows)),
            OffsetsPageKind::Constant {
                byte_len,
                utf8_delta,
            } => {
                let val = if char_length && self.is_utf8 {
                    to_i32(*byte_len - *utf8_delta)?
                } else {
                    to_i32(*byte_len)?
                };
                let nulls = gather_nulls(self, active_rows);
                if nulls.is_none() {
                    Ok(Vector::Constant(ConstantVector::new(
                        ScalarValue::Int32(val),
                        out_rows,
                    )))
                } else {
                    let mut values = MutableBuffer::<i32>::with_capacity(out_rows);
                    values.resize(out_rows, val);
                    Ok(Vector::Flat(FlatVector::Int32 {
                        values: values.freeze(),
                        nulls,
                    }))
                }
            }
            OffsetsPageKind::Variable {
                byte_lens,
                utf8_deltas,
            } => {
                let nulls = gather_nulls(self, active_rows);
                let mut values = MutableBuffer::<i32>::with_capacity(out_rows);
                let use_delta = char_length && self.is_utf8 && !self.is_ascii;
                match (
                    active_rows,
                    use_delta.then_some(utf8_deltas.as_deref()).flatten(),
                ) {
                    (None, None) => {
                        for &bl in byte_lens {
                            values.push(to_i32(bl)?);
                        }
                    }
                    (None, Some(deltas)) => {
                        for (&bl, &dl) in byte_lens.iter().zip(deltas) {
                            values.push(to_i32(bl - dl)?);
                        }
                    }
                    (Some(rows), None) => {
                        for &r in rows {
                            values.push(to_i32(byte_lens[r as usize])?);
                        }
                    }
                    (Some(rows), Some(deltas)) => {
                        for &r in rows {
                            let i = r as usize;
                            values.push(to_i32(byte_lens[i] - deltas[i])?);
                        }
                    }
                }
                Ok(Vector::Flat(FlatVector::Int32 {
                    values: values.freeze(),
                    nulls,
                }))
            }
        }
    }

    /// Evaluates `col = ''` (`negated = false`) or `col <> ''` (`negated = true`) directly into
    /// a null-preserving `Boolean` vector without reading payload pages.
    fn eval_is_empty(&self, negated: bool, active_rows: Option<&[u32]>) -> Vector {
        let out_rows = active_rows.map_or(self.num_rows, <[u32]>::len);
        if self.all_null {
            return Vector::new_null(DataType::Boolean, out_rows);
        }
        match &self.kind {
            OffsetsPageKind::AllNull => Vector::new_null(DataType::Boolean, out_rows),
            OffsetsPageKind::Constant { byte_len, .. } => {
                let matched = (*byte_len == 0) ^ negated;
                let nulls = gather_nulls(self, active_rows);
                if nulls.is_none() {
                    Vector::Constant(ConstantVector::new(ScalarValue::Boolean(matched), out_rows))
                } else {
                    let values = if matched {
                        Bitmap::new_all_set(out_rows)
                    } else {
                        Bitmap::new_all_unset(out_rows)
                    };
                    Vector::Flat(FlatVector::Boolean { values, nulls })
                }
            }
            OffsetsPageKind::Variable { byte_lens, .. } => {
                let nulls = gather_nulls(self, active_rows);
                let mut values = MutableBitmap::with_capacity(out_rows);
                match active_rows {
                    None => {
                        for &bl in byte_lens {
                            values.push((bl == 0) ^ negated);
                        }
                    }
                    Some(rows) => {
                        for &r in rows {
                            values.push((byte_lens[r as usize] == 0) ^ negated);
                        }
                    }
                }
                Vector::Flat(FlatVector::Boolean {
                    values: values.freeze(),
                    nulls,
                })
            }
        }
    }

    /// Evaluates `col IS NULL` (`negated = false`) or `col IS NOT NULL` (`negated = true`)
    /// directly into a non-null `Boolean` vector without reading payload pages.
    fn eval_is_null(&self, negated: bool, active_rows: Option<&[u32]>) -> Vector {
        let out_rows = active_rows.map_or(self.num_rows, <[u32]>::len);
        if self.all_null {
            return Vector::Constant(ConstantVector::new(
                ScalarValue::Boolean(!negated),
                out_rows,
            ));
        }
        let Some(bm) = &self.nulls else {
            return Vector::Constant(ConstantVector::new(ScalarValue::Boolean(negated), out_rows));
        };
        let mut values = MutableBitmap::with_capacity(out_rows);
        match active_rows {
            None => {
                for i in 0..self.num_rows {
                    values.push(bm.is_set(i) == negated);
                }
            }
            Some(rows) => {
                for &r in rows {
                    values.push(bm.is_set(r as usize) == negated);
                }
            }
        }
        Vector::Flat(FlatVector::Boolean {
            values: values.freeze(),
            nulls: None,
        })
    }

    /// Evaluates offsets-only predicates (`IS [NOT] NULL`, `= ''`, `<> ''`, `> ''`, `<= ''`,
    /// `< ''`, `>= ''`, `IN ('')`) directly on this page's offsets without touching payload pages.
    /// Returns `None` if any predicate requires payload bytes.
    fn eval_predicates(
        &self,
        preds: &[EarlyPredicate],
        data_type: &DataType,
        initial_active: Option<&SelectivityVector>,
    ) -> Option<SelectivityVector> {
        if !predicates_supported_by_offsets(preds, data_type) {
            return None;
        }
        let n = self.num_rows;
        let mut bits = MutableBitmap::with_capacity(n);
        let check_row = |row: usize| -> bool {
            let is_valid = !self.all_null && self.nulls.as_ref().is_none_or(|bm| bm.is_set(row));
            let bl = if is_valid {
                match &self.kind {
                    OffsetsPageKind::AllNull => 0,
                    OffsetsPageKind::Constant { byte_len, .. } => *byte_len,
                    OffsetsPageKind::Variable { byte_lens, .. } => byte_lens[row],
                }
            } else {
                0
            };
            for pred in preds {
                let pass = match pred {
                    EarlyPredicate::IsNull => !is_valid,
                    EarlyPredicate::IsNotNull => is_valid,
                    EarlyPredicate::Cmp { op, .. } => {
                        if !is_valid {
                            false
                        } else {
                            match op {
                                BinaryOp::Eq | BinaryOp::LtEq => bl == 0,
                                BinaryOp::NotEq | BinaryOp::Gt => bl != 0,
                                BinaryOp::Lt => false,
                                BinaryOp::GtEq => true,
                                _ => return false,
                            }
                        }
                    }
                    EarlyPredicate::InSet(vals) => {
                        if !is_valid {
                            false
                        } else {
                            vals.iter().any(|v| is_empty_literal(v, data_type)) && bl == 0
                        }
                    }
                    _ => return false,
                };
                if !pass {
                    return false;
                }
            }
            true
        };
        for r in 0..n {
            let keep = initial_active.is_none_or(|s| s.is_selected(r)) && check_row(r);
            bits.push(keep);
        }
        Some(SelectivityVector::from_bitmap(bits.freeze()))
    }

    /// Evaluates `Int32` [`EarlyPredicate`]s targeting `ByteLen` (`char_length = false`) or
    /// `CharLen` (`char_length = true`) directly on this page's offsets without reading payload.
    fn eval_length_predicates(
        &self,
        char_length: bool,
        preds: &[EarlyPredicate],
        initial_active: Option<&SelectivityVector>,
        need_output_vector: bool,
    ) -> Result<(SelectivityVector, Option<Vector>), IoError> {
        let fast_only = !need_output_vector
            && preds.iter().all(|p| match p {
                EarlyPredicate::IsNull | EarlyPredicate::IsNotNull => true,
                EarlyPredicate::Cmp { op, lit } => {
                    matches!(
                        op,
                        BinaryOp::Eq
                            | BinaryOp::NotEq
                            | BinaryOp::Lt
                            | BinaryOp::LtEq
                            | BinaryOp::Gt
                            | BinaryOp::GtEq
                    ) && matches!(lit, ScalarValue::Int32(_))
                }
                EarlyPredicate::Between { low, high } => {
                    matches!((low, high), (ScalarValue::Int32(_), ScalarValue::Int32(_)))
                }
                _ => false,
            });
        if fast_only {
            let n = self.num_rows;
            let use_delta = char_length && self.is_utf8 && !self.is_ascii;
            let mut bits = MutableBitmap::with_capacity(n);
            for r in 0..n {
                if initial_active.is_some_and(|s| !s.is_selected(r)) {
                    bits.push(false);
                    continue;
                }
                let is_valid = !self.all_null && self.nulls.as_ref().is_none_or(|bm| bm.is_set(r));
                let val_opt = if is_valid {
                    let raw_len = match &self.kind {
                        OffsetsPageKind::AllNull => 0,
                        OffsetsPageKind::Constant {
                            byte_len,
                            utf8_delta,
                        } => {
                            if use_delta {
                                *byte_len - *utf8_delta
                            } else {
                                *byte_len
                            }
                        }
                        OffsetsPageKind::Variable {
                            byte_lens,
                            utf8_deltas,
                        } => match use_delta.then_some(utf8_deltas.as_deref()).flatten() {
                            Some(deltas) => byte_lens[r] - deltas[r],
                            None => byte_lens[r],
                        },
                    };
                    Some(
                        i32::try_from(raw_len)
                            .map_err(|_| IoError::overflow("String length exceeds INT"))?,
                    )
                } else {
                    None
                };
                let mut keep = true;
                for pred in preds {
                    let pass = match pred {
                        EarlyPredicate::IsNull => val_opt.is_none(),
                        EarlyPredicate::IsNotNull => val_opt.is_some(),
                        EarlyPredicate::Cmp {
                            op,
                            lit: ScalarValue::Int32(rhs),
                        } => val_opt.is_some_and(|lhs| match op {
                            BinaryOp::Eq => lhs == *rhs,
                            BinaryOp::NotEq => lhs != *rhs,
                            BinaryOp::Lt => lhs < *rhs,
                            BinaryOp::LtEq => lhs <= *rhs,
                            BinaryOp::Gt => lhs > *rhs,
                            BinaryOp::GtEq => lhs >= *rhs,
                            _ => false,
                        }),
                        EarlyPredicate::Between {
                            low: ScalarValue::Int32(lo),
                            high: ScalarValue::Int32(hi),
                        } => val_opt.is_some_and(|lhs| lhs >= *lo && lhs <= *hi),
                        _ => false,
                    };
                    if !pass {
                        keep = false;
                        break;
                    }
                }
                bits.push(keep);
            }
            return Ok((SelectivityVector::from_bitmap(bits.freeze()), None));
        }
        let vec = self.eval_length(char_length, None)?;
        let sel = eval_early_predicates(preds, &vec, initial_active)?;
        let keep = need_output_vector && sel.active_count() > 0;
        Ok((sel, keep.then_some(vec)))
    }

    /// Evaluates non-null `Boolean` [`EarlyPredicate`]s targeting `IsValid` directly on this
    /// page's validity bitmap without reading payload.
    fn eval_is_valid_predicates(
        &self,
        preds: &[EarlyPredicate],
        initial_active: Option<&SelectivityVector>,
        need_output_vector: bool,
    ) -> Result<(SelectivityVector, Option<Vector>), IoError> {
        let vec = self.eval_is_null(true, None);
        let sel = eval_early_predicates(preds, &vec, initial_active)?;
        let keep = need_output_vector && sel.active_count() > 0;
        Ok((sel, keep.then_some(vec)))
    }

    /// Zero-copy decoder for an owned pure-payload `Plain` variable-width page using `self`.
    fn decode_plain_payload_owned(&self, payload: Vec<u8>) -> Result<Vector, IoError> {
        if self.all_null {
            let dt = if self.is_utf8 {
                DataType::Utf8
            } else {
                DataType::Binary
            };
            return Ok(Vector::Constant(ConstantVector::new(
                ScalarValue::Null(dt),
                self.num_rows,
            )));
        }
        let OffsetsPageKind::Variable { byte_lens, .. } = &self.kind else {
            exn::bail!(IoError::data_corruption(
                "Expected Variable offsets record for split-stream Plain page"
            ));
        };
        if self.is_utf8 {
            let (views, used_slab, is_ascii) = build_split_plain_views::<StringView>(
                &payload,
                byte_lens,
                self.nulls.is_some(),
                |i| self.nulls.as_ref().is_none_or(|bm| bm.is_set(i)),
                true,
                self.is_ascii,
            )?;
            let buffers = if used_slab {
                Arc::new(vec![StringBuffer::Owned(Arc::new(payload))])
            } else {
                Arc::new(Vec::new())
            };
            Ok(Vector::Flat(FlatVector::Utf8 {
                views,
                buffers,
                nulls: self.nulls.as_ref().map(bitmap_from_validity_mask),
                is_ascii,
            }))
        } else {
            let (views, used_slab, _) = build_split_plain_views::<BinaryView>(
                &payload,
                byte_lens,
                self.nulls.is_some(),
                |i| self.nulls.as_ref().is_none_or(|bm| bm.is_set(i)),
                false,
                true,
            )?;
            let buffers = if used_slab {
                Arc::new(vec![StringBuffer::Owned(Arc::new(payload))])
            } else {
                Arc::new(Vec::new())
            };
            Ok(Vector::Flat(FlatVector::Binary {
                views,
                buffers,
                nulls: self.nulls.as_ref().map(bitmap_from_validity_mask),
            }))
        }
    }

    /// Decodes a borrowed pure-payload `Plain` page (all rows or sparse `active_rows` sliced
    /// directly by prefix byte offsets).
    fn decode_plain_payload(
        &self,
        payload: &[u8],
        active_rows: Option<&[u32]>,
    ) -> Result<Vector, IoError> {
        let out_rows = active_rows.map_or(self.num_rows, <[u32]>::len);
        if self.all_null {
            let dt = if self.is_utf8 {
                DataType::Utf8
            } else {
                DataType::Binary
            };
            return Ok(Vector::new_null(dt, out_rows));
        }
        let OffsetsPageKind::Variable { byte_lens, .. } = &self.kind else {
            exn::bail!(IoError::data_corruption(
                "Expected Variable offsets record for split-stream Plain page"
            ));
        };
        match active_rows {
            None => self.decode_plain_payload_owned(payload.to_vec()),
            Some(rows) => {
                let total: usize = byte_lens
                    .iter()
                    .try_fold(0usize, |acc, &l| acc.checked_add(l as usize))
                    .ok_or_else(|| {
                        IoError::data_corruption("Goose split-stream payload length overflow")
                    })?;
                if total != payload.len() {
                    exn::bail!(IoError::data_corruption(
                        "Goose split-stream Plain payload length mismatch"
                    ));
                }
                let max_row = rows.iter().copied().max().map_or(0, |r| r as usize + 1);
                if max_row > byte_lens.len() {
                    exn::bail!(IoError::data_corruption(
                        "Goose selective row index out of bounds"
                    ));
                }
                let mut starts = Vec::with_capacity(max_row);
                let mut acc = 0usize;
                for &l in &byte_lens[..max_row] {
                    starts.push(acc);
                    acc += l as usize;
                }
                let selected_nulls = gather_nulls(self, Some(rows));
                if self.is_utf8 {
                    let (views, buffers, is_ascii) = build_split_selected_views::<StringView>(
                        payload,
                        &starts,
                        byte_lens,
                        rows,
                        selected_nulls.as_ref(),
                        true,
                        self.is_ascii,
                    )?;
                    Ok(Vector::Flat(FlatVector::Utf8 {
                        views,
                        buffers,
                        nulls: selected_nulls,
                        is_ascii,
                    }))
                } else {
                    let (views, buffers, _) = build_split_selected_views::<BinaryView>(
                        payload,
                        &starts,
                        byte_lens,
                        rows,
                        selected_nulls.as_ref(),
                        false,
                        true,
                    )?;
                    Ok(Vector::Flat(FlatVector::Binary {
                        views,
                        buffers,
                        nulls: selected_nulls,
                    }))
                }
            }
        }
    }

    /// Zero-copy decoder for one owned pure-payload sub-block covering
    /// `row_start .. row_start + row_count`.
    fn decode_sub_block_payload_owned(
        &self,
        payload: Vec<u8>,
        row_start: usize,
        row_count: usize,
    ) -> Result<Vector, IoError> {
        let row_end = row_start
            .checked_add(row_count)
            .filter(|&e| e <= self.num_rows)
            .ok_or_else(|| IoError::data_corruption("Goose sub-block row range out of bounds"))?;
        if self.all_null {
            let dt = if self.is_utf8 {
                DataType::Utf8
            } else {
                DataType::Binary
            };
            return Ok(Vector::Constant(ConstantVector::new(
                ScalarValue::Null(dt),
                row_count,
            )));
        }
        let OffsetsPageKind::Variable { byte_lens, .. } = &self.kind else {
            exn::bail!(IoError::data_corruption(
                "Expected Variable offsets record for split-stream SubBlocks page"
            ));
        };
        let sub_lens = &byte_lens[row_start..row_end];
        let sub_nulls = self.nulls.as_ref().and_then(|bm| {
            let mut out = MutableBitmap::with_capacity(row_count);
            let mut any_null = false;
            for i in row_start..row_end {
                let valid = bm.is_set(i);
                out.push(valid);
                any_null |= !valid;
            }
            any_null.then(|| out.freeze())
        });
        if self.is_utf8 {
            let (views, used_slab, is_ascii) = build_split_plain_views::<StringView>(
                &payload,
                sub_lens,
                sub_nulls.is_some(),
                |i| sub_nulls.as_ref().is_none_or(|bm| bm.is_set(i)),
                true,
                self.is_ascii,
            )?;
            let buffers = if used_slab {
                Arc::new(vec![StringBuffer::Owned(Arc::new(payload))])
            } else {
                Arc::new(Vec::new())
            };
            Ok(Vector::Flat(FlatVector::Utf8 {
                views,
                buffers,
                nulls: sub_nulls,
                is_ascii,
            }))
        } else {
            let (views, used_slab, _) = build_split_plain_views::<BinaryView>(
                &payload,
                sub_lens,
                sub_nulls.is_some(),
                |i| sub_nulls.as_ref().is_none_or(|bm| bm.is_set(i)),
                false,
                true,
            )?;
            let buffers = if used_slab {
                Arc::new(vec![StringBuffer::Owned(Arc::new(payload))])
            } else {
                Arc::new(Vec::new())
            };
            Ok(Vector::Flat(FlatVector::Binary {
                views,
                buffers,
                nulls: sub_nulls,
            }))
        }
    }
}

#[inline]
fn is_empty_literal(lit: &ScalarValue, data_type: &DataType) -> bool {
    match (data_type, lit) {
        (DataType::Utf8, ScalarValue::Utf8(s)) => s.is_empty(),
        (DataType::Binary, ScalarValue::Binary(b)) => b.is_empty(),
        _ => false,
    }
}

/// Returns `true` when every predicate in `preds` can be evaluated strictly from a `GOF1`
/// offsets block without reading or decompressing variable-width payload pages.
pub fn predicates_supported_by_offsets(preds: &[EarlyPredicate], data_type: &DataType) -> bool {
    if preds.is_empty() || !matches!(data_type, DataType::Utf8 | DataType::Binary) {
        return false;
    }
    preds.iter().all(|pred| match pred {
        EarlyPredicate::IsNull | EarlyPredicate::IsNotNull => true,
        EarlyPredicate::Cmp { op, lit } => {
            matches!(
                op,
                BinaryOp::Eq
                    | BinaryOp::NotEq
                    | BinaryOp::Gt
                    | BinaryOp::LtEq
                    | BinaryOp::Lt
                    | BinaryOp::GtEq
            ) && is_empty_literal(lit, data_type)
        }
        EarlyPredicate::InSet(vals) => {
            !vals.is_empty()
                && vals
                    .iter()
                    .all(|v| v.is_null() || is_empty_literal(v, data_type))
        }
        _ => false,
    })
}

fn build_split_plain_views<V: Copy + Default + From<StringView> + Send + Sync + 'static>(
    payload: &[u8],
    byte_lens: &[u32],
    has_nulls: bool,
    is_valid: impl Fn(usize) -> bool,
    is_utf8: bool,
    claimed_ascii: bool,
) -> Result<(goose_vector::AlignedBuffer<V>, bool, bool), IoError> {
    let total: usize = byte_lens
        .iter()
        .try_fold(0usize, |acc, &l| acc.checked_add(l as usize))
        .ok_or_else(|| IoError::data_corruption("Goose split-stream payload length overflow"))?;
    if total != payload.len() {
        exn::bail!(IoError::data_corruption(
            "Goose split-stream Plain payload length mismatch"
        ));
    }
    let payload_is_ascii = payload.is_ascii();
    if is_utf8 && claimed_ascii && !payload_is_ascii {
        exn::bail!(IoError::data_corruption(
            "Goose offsets claimed ASCII page but payload contains non-ASCII bytes"
        ));
    }
    let utf8_mode: u8 = if !is_utf8 || payload_is_ascii {
        0
    } else if !has_nulls {
        std::str::from_utf8(payload)
            .map_err(|_| IoError::data_corruption("Invalid UTF-8 in Goose page"))?;
        1
    } else {
        2
    };
    let mut views = MutableBuffer::<V>::with_capacity(byte_lens.len());
    let mut used_slab = false;
    let mut pos = 0usize;
    if !has_nulls && utf8_mode == 0 {
        for &l in byte_lens {
            let end = pos + l as usize;
            let slice = &payload[pos..end];
            if slice.len() <= StringView::INLINE_MAX {
                views.push(V::from(StringView::new_inline(slice)));
            } else {
                used_slab = true;
                let off = u32::try_from(pos)
                    .map_err(|_| IoError::overflow("Plain string buffer offset exceeds u32"))?;
                views.push(V::from(
                    StringView::try_new_out_of_line(slice, 0, off).map_err(IoError::from_vector)?,
                ));
            }
            pos = end;
        }
    } else {
        for (i, &l) in byte_lens.iter().enumerate() {
            let end = pos + l as usize;
            if has_nulls && !is_valid(i) {
                views.push(V::default());
                pos = end;
                continue;
            }
            if utf8_mode == 1 {
                if end < payload.len() && (payload[end] & 0xC0) == 0x80 {
                    exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose page"));
                }
            } else if utf8_mode == 2 && std::str::from_utf8(&payload[pos..end]).is_err() {
                exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose page"));
            }
            let slice = &payload[pos..end];
            if slice.len() <= StringView::INLINE_MAX {
                views.push(V::from(StringView::new_inline(slice)));
            } else {
                used_slab = true;
                let off = u32::try_from(pos)
                    .map_err(|_| IoError::overflow("Plain string buffer offset exceeds u32"))?;
                views.push(V::from(
                    StringView::try_new_out_of_line(slice, 0, off).map_err(IoError::from_vector)?,
                ));
            }
            pos = end;
        }
    }
    Ok((views.freeze(), used_slab, is_utf8 && utf8_mode == 0))
}

type SelectedViews<V> = (goose_vector::AlignedBuffer<V>, Arc<Vec<StringBuffer>>, bool);

fn build_split_selected_views<V: Copy + Default + From<StringView> + Send + Sync + 'static>(
    payload: &[u8],
    starts: &[usize],
    byte_lens: &[u32],
    active_rows: &[u32],
    selected_nulls: Option<&Bitmap>,
    is_utf8: bool,
    claimed_ascii: bool,
) -> Result<SelectedViews<V>, IoError> {
    let payload_is_ascii = !is_utf8 || payload.is_ascii();
    if is_utf8 && claimed_ascii && !payload_is_ascii {
        exn::bail!(IoError::data_corruption(
            "Goose offsets claimed ASCII page but payload contains non-ASCII bytes"
        ));
    }
    let mut views = MutableBuffer::<V>::with_capacity(active_rows.len());
    let mut slab = Vec::new();
    let mut out_ascii = is_utf8;
    for (out_idx, &r) in active_rows.iter().enumerate() {
        if selected_nulls.is_some_and(|n| !n.is_set(out_idx)) {
            views.push(V::default());
            continue;
        }
        let row = r as usize;
        let start = starts[row];
        let slice = &payload[start..start + byte_lens[row] as usize];
        if !payload_is_ascii {
            if std::str::from_utf8(slice).is_err() {
                exn::bail!(IoError::data_corruption("Invalid UTF-8 in Goose page"));
            }
            if out_ascii && !slice.is_ascii() {
                out_ascii = false;
            }
        }
        if slice.len() <= StringView::INLINE_MAX {
            views.push(V::from(StringView::new_inline(slice)));
        } else {
            let off = u32::try_from(slab.len())
                .map_err(|_| IoError::overflow("Selective string buffer offset exceeds u32"))?;
            slab.extend_from_slice(slice);
            views.push(V::from(
                StringView::try_new_out_of_line(slice, 0, off).map_err(IoError::from_vector)?,
            ));
        }
    }
    let buffers = if slab.is_empty() {
        Arc::new(Vec::new())
    } else {
        Arc::new(vec![StringBuffer::Owned(Arc::new(slab))])
    };
    Ok((views.freeze(), buffers, out_ascii))
}
