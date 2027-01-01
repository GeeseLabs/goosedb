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

//! Accumulate pushed aggregates from selected pages and encode their partial states.

use std::sync::Arc;

use exn::Result;
use goose_ir::ColumnProjection;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::ScanAggAdjOp;
use goose_vector::ScanAggOp;
use goose_vector::ScanAggSpec;
use goose_vector::ScanAggStateKind;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::schema::FormatResultExt as _;
use crate::goose_db::paged::PageDecodeScratch;
use crate::goose_db::paged::PageEncoding;
use crate::goose_db::paged::PageEntry;
use crate::goose_db::paged::PageMinMax;
use crate::goose_db::paged::StripeDecomp;
use crate::goose_db::scan::GoosePushedAggPlan;
use crate::goose_db::scan::cursor::GooseMorselCursor;

pub const WIDE_DECIMAL_RADIX: i128 = 10_000_000_000_000_000_000;

// Keep the common case in i128. On overflow carry whole radix
// units into a second limb, allowing later pages to cancel the excess.
#[derive(Clone, Copy, Default)]
struct Accumulator {
    value: Option<i128>,
    high: i128,
}

impl Accumulator {
    fn add(&mut self, v: i128) -> Result<(), IoError> {
        let current = self.value.unwrap_or_default();
        self.value = Some(if let Some(sum) = current.checked_add(v) {
            sum
        } else {
            let r = WIDE_DECIMAL_RADIX;
            self.high = self
                .high
                .checked_add(current / r + v / r)
                .ok_or_else(|| IoError::overflow("SUM accumulator overflow"))?;
            current % r + v % r
        });
        Ok(())
    }

    fn narrow(self) -> Result<i128, IoError> {
        if self.high == 0 {
            return Ok(self.value.unwrap_or_default());
        }
        let (low, high) = self.parts()?;
        high.checked_mul(WIDE_DECIMAL_RADIX)
            .and_then(|v| v.checked_add(low))
            .ok_or_else(|| IoError::overflow("SUM accumulator overflow").into())
    }

    fn parts(self) -> Result<(i128, i128), IoError> {
        let v = self.value.unwrap_or_default();
        let r = WIDE_DECIMAL_RADIX;
        let high = self
            .high
            .checked_add(v / r)
            .ok_or_else(|| IoError::overflow("SUM accumulator overflow"))?;
        let low = v % r;
        // The wire format uses truncating division, with like-signed parts.
        let borrow = if low.signum() * high.signum() < 0 {
            high.signum()
        } else {
            0
        };
        Ok((low + borrow * r, high - borrow))
    }
}

pub(crate) fn build_empty_pushed_agg_batch(
    plan: &GoosePushedAggPlan,
) -> Result<RowVector, IoError> {
    let mut cols: Vec<Vector> = Vec::with_capacity(plan.partial_schema.len());
    for spec in &plan.aggs {
        append_agg_state_columns(&spec.state_kind, 0, Accumulator::default(), &mut cols)?;
    }
    RowVector::new_with_rows(Arc::clone(&plan.partial_schema), cols, 1)
        .map_err(IoError::from_vector)
}

fn append_agg_state_columns(
    state_kind: &ScanAggStateKind,
    non_null_count: u64,
    acc: Accumulator,
    cols: &mut Vec<Vector>,
) -> Result<(), IoError> {
    match state_kind {
        ScanAggStateKind::CountI64 => {
            cols.push(Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[non_null_count as i64]),
                nulls: None,
            }));
        }
        ScanAggStateKind::SignedIntSum2 => {
            if non_null_count == 0 {
                let null_i64 = Vector::new_null(DataType::Int64, 1);
                cols.push(null_i64.clone());
                cols.push(null_i64);
            } else {
                let sum = acc.narrow()?;
                let lo = sum as i64;
                let hi = (sum >> 64) as i64;
                cols.push(Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&[lo]),
                    nulls: None,
                }));
                cols.push(Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&[hi]),
                    nulls: None,
                }));
            }
        }
        ScanAggStateKind::DecimalSum1 { precision, scale } => {
            let dt = DataType::Decimal(*precision, *scale);
            if non_null_count == 0 {
                cols.push(Vector::new_null(dt, 1));
            } else {
                let sum = goose_ir::decimal::checked_coefficient(acc.narrow()?, *precision, *scale)
                    .map_err(|_| IoError::overflow("Decimal SUM overflow"))?;
                cols.push(Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_slice(&[sum]),
                    precision: *precision,
                    scale: *scale,
                    nulls: None,
                }));
            }
        }
        ScanAggStateKind::WideDecimalSum3 { scale } => {
            let (low, high) = acc.parts()?;
            goose_ir::decimal::checked_coefficient(high, 38, 0)
                .map_err(|_| IoError::overflow("Decimal SUM overflow"))?;
            cols.push(Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[non_null_count as i64]),
                nulls: None,
            }));
            cols.push(Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&[low]),
                precision: 38,
                scale: *scale,
                nulls: None,
            }));
            cols.push(Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&[high]),
                precision: 38,
                scale: 0,
                nulls: None,
            }));
        }
        ScanAggStateKind::MinMaxScalar { output_type } => {
            if non_null_count == 0 {
                cols.push(Vector::new_null(output_type.clone(), 1));
            } else {
                let v = acc.value.unwrap_or(0);
                let scalar = match output_type {
                    DataType::Int8 => ScalarValue::Int8(v as i8),
                    DataType::Int16 => ScalarValue::Int16(v as i16),
                    DataType::Int32 => ScalarValue::Int32(v as i32),
                    DataType::Int64 => ScalarValue::Int64(v as i64),
                    DataType::UInt8 => ScalarValue::UInt8(v as u8),
                    DataType::UInt16 => ScalarValue::UInt16(v as u16),
                    DataType::UInt32 => ScalarValue::UInt32(v as u32),
                    DataType::UInt64 => ScalarValue::UInt64(v as u64),
                    DataType::Date32 => ScalarValue::Date32(v as i32),
                    DataType::TimestampMicros => ScalarValue::TimestampMicros(v as i64),
                    DataType::Decimal(p, s) => ScalarValue::Decimal128(v, *p, *s),
                    _ => exn::bail!(IoError::internal("Unsupported pushed extremum type")),
                };
                cols.push(Vector::Flat(Vector::new_constant(scalar, 1).to_flat()));
            }
        }
    }
    Ok(())
}

// The range planner and accumulator must agree before we omit a page read.
// Only integral bounds (including unscaled decimals) and exact length ranges are exact partial
// states.
fn partial(
    op: &ScanAggOp,
    proj: ColumnProjection,
    entry: &PageEntry,
) -> Option<(u64, Option<i128>)> {
    let n = u64::from(entry.num_rows.checked_sub(entry.null_count)?);
    if n == 0 || matches!(op, ScanAggOp::CountCol { .. }) {
        return Some((n, None));
    }
    if matches!(proj, ColumnProjection::ByteLen | ColumnProjection::CharLen) {
        let lr = entry.length_range.filter(|r| r.exact && r.has_non_null)?;
        let (min, max) = if proj == ColumnProjection::CharLen {
            (lr.min_char_len, lr.max_char_len)
        } else {
            (lr.min_byte_len, lr.max_byte_len)
        };
        if i32::try_from(min).is_err() || i32::try_from(max).is_err() {
            return None;
        }
        let value = match op {
            ScanAggOp::MinCol { .. } => i128::from(min),
            ScanAggOp::MaxCol { .. } => i128::from(max),
            _ => return None,
        };
        return Some((n, Some(value)));
    }
    let (min, max) = match entry.min_max {
        PageMinMax::I64(a, b) => (i128::from(a), i128::from(b)),
        PageMinMax::U64(a, b) => (i128::from(a), i128::from(b)),
        PageMinMax::I128(a, b) => (a, b),
        _ => return None,
    };
    let value = match op {
        ScanAggOp::MinCol { .. } => min,
        ScanAggOp::MaxCol { .. } => max,
        ScanAggOp::SumCol { .. } if entry.encoding() == PageEncoding::Constant && min == max => {
            min.checked_mul(i128::from(n))?
        }
        _ => return None,
    };
    Some((n, Some(value)))
}

pub(crate) fn needs_payload(plan: &GoosePushedAggPlan, col: usize, entry: &PageEntry) -> bool {
    plan.aggs
        .iter()
        .zip(&plan.projections)
        .any(|(spec, &proj)| match spec.op {
            ScanAggOp::CountStar => false,
            ScanAggOp::CountCol { output_slot }
            | ScanAggOp::SumCol { output_slot }
            | ScanAggOp::MinCol { output_slot }
            | ScanAggOp::MaxCol { output_slot } => {
                output_slot == col && partial(&spec.op, proj, entry).is_none()
            }
            ScanAggOp::SumAdjustedProduct {
                left_slot,
                right_slot,
                ..
            } => left_slot == col || right_slot == col,
        })
}

#[inline]
fn extract_vec_i128(vec: &Vector, row: usize) -> Option<i128> {
    match vec.decoded_row(row)? {
        goose_vector::DecodedRow::Constant(sv) => match sv {
            ScalarValue::Int8(v) => Some(i128::from(*v)),
            ScalarValue::Int16(v) => Some(i128::from(*v)),
            ScalarValue::Int32(v) | ScalarValue::Date32(v) => Some(i128::from(*v)),
            ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => Some(i128::from(*v)),
            ScalarValue::UInt8(v) => Some(i128::from(*v)),
            ScalarValue::UInt16(v) => Some(i128::from(*v)),
            ScalarValue::UInt32(v) => Some(i128::from(*v)),
            ScalarValue::UInt64(v) => Some(i128::from(*v)),
            ScalarValue::Decimal128(v, ..) => Some(*v),
            _ => None,
        },
        goose_vector::DecodedRow::Flat(f, r) => match f {
            FlatVector::Int8 { values, .. } => Some(i128::from(values[r])),
            FlatVector::Int16 { values, .. } => Some(i128::from(values[r])),
            FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                Some(i128::from(values[r]))
            }
            FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
                Some(i128::from(values[r]))
            }
            FlatVector::UInt8 { values, .. } => Some(i128::from(values[r])),
            FlatVector::UInt16 { values, .. } => Some(i128::from(values[r])),
            FlatVector::UInt32 { values, .. } => Some(i128::from(values[r])),
            FlatVector::UInt64 { values, .. } => Some(i128::from(values[r])),
            FlatVector::Decimal128 { values, .. } => Some(values[r]),
            _ => None,
        },
    }
}

struct PageAggInput<'a> {
    p_idx: usize,
    p_rows: usize,
    sel: Option<&'a SelectivityVector>,
    sparse_indices: Option<&'a [u32]>,
    decoded_cols: &'a [Option<Vector>],
    sub_vec: Option<&'a Vector>,
}

impl GooseMorselCursor {
    pub(crate) fn compute_pushed_agg_batch(
        &mut self,
        payload_cols: &[usize],
    ) -> Result<RowVector, IoError> {
        let plan = self
            .morsel
            .pushed_agg
            .clone()
            .expect("pushed aggregate plan");
        let num_aggs = plan.aggs.len();
        let mut counts = vec![0u64; num_aggs];
        let mut vals = vec![Accumulator::default(); num_aggs];

        let mut pooled = self
            .morsel
            .source_ctx
            .scratch_pool
            .lock()
            .pop()
            .unwrap_or_else(|| (PageDecodeScratch::new(), StripeDecomp::new()));

        let active_pages = std::mem::take(&mut self.active_pages);
        for (
            slot,
            crate::goose_db::scan::cursor::ActiveV2Page {
                page_idx: p_idx,
                sel,
                mut decoded_cols,
                ..
            },
        ) in active_pages.into_iter().enumerate()
        {
            let (_, p_rows) = self.page_row_starts[p_idx];
            let active_cnt = sel.as_ref().map_or(p_rows, SelectivityVector::active_count);
            if active_cnt == 0 {
                continue;
            }

            let mut agg_handled = vec![false; num_aggs];
            for (agg_i, spec) in plan.aggs.iter().enumerate() {
                if matches!(spec.op, ScanAggOp::CountStar) {
                    counts[agg_i] += active_cnt as u64;
                    agg_handled[agg_i] = true;
                    continue;
                }
                if sel.is_some() {
                    continue;
                }
                let col = match spec.op {
                    ScanAggOp::CountCol { output_slot }
                    | ScanAggOp::SumCol { output_slot }
                    | ScanAggOp::MinCol { output_slot }
                    | ScanAggOp::MaxCol { output_slot } => output_slot,
                    _ => continue,
                };
                let proj = plan.projections[agg_i];
                if let Some(meta) = &self.cols[col].meta
                    && let Some((count, value)) =
                        partial(&spec.op, proj, &meta.shared.index.pages[p_idx])
                {
                    counts[agg_i] += count;
                    if let Some(v) = value {
                        // Page bounds use physical nanoseconds. Decoded rows already
                        // contribute microseconds to this same accumulator.
                        let v = if proj == ColumnProjection::Full
                            && self.morsel.schema.field(col).data_type == DataType::TimestampMicros
                        {
                            i128::from(goose_format::schema::nanos_i128_to_micros(v).into_io()?)
                        } else {
                            v
                        };
                        let acc = &mut vals[agg_i];
                        match spec.op {
                            ScanAggOp::MinCol { .. } => {
                                acc.value = Some(acc.value.map_or(v, |old| old.min(v)))
                            }
                            ScanAggOp::MaxCol { .. } => {
                                acc.value = Some(acc.value.map_or(v, |old| old.max(v)))
                            }
                            _ => acc.add(v)?,
                        }
                    }
                    agg_handled[agg_i] = true;
                }
            }

            if agg_handled.iter().all(|&h| h) {
                continue;
            }

            let sparse_indices: Option<Vec<u32>> = sel.as_ref().and_then(|s| {
                (active_cnt < p_rows && active_cnt.saturating_mul(4) < p_rows)
                    .then(|| s.to_indices())
            });

            // Fallback: materialize base vectors for Full-projection unhandled aggregates.
            for &col_idx in payload_cols {
                let needs_fallback = plan
                    .aggs
                    .iter()
                    .zip(&plan.projections)
                    .enumerate()
                    .filter(|(agg_i, _)| !agg_handled[*agg_i])
                    .any(|(_, (spec, &proj))| match spec.op {
                        ScanAggOp::CountStar => false,
                        ScanAggOp::CountCol { output_slot } => {
                            output_slot == col_idx
                                && proj == ColumnProjection::Full
                                && sel.is_some()
                        }
                        ScanAggOp::SumCol { output_slot }
                        | ScanAggOp::MinCol { output_slot }
                        | ScanAggOp::MaxCol { output_slot } => {
                            output_slot == col_idx && proj == ColumnProjection::Full
                        }
                        ScanAggOp::SumAdjustedProduct {
                            left_slot,
                            right_slot,
                            ..
                        } => left_slot == col_idx || right_slot == col_idx,
                    });
                if needs_fallback && decoded_cols[col_idx].is_none() {
                    let vec = self.decode_payload_page_for_col(
                        col_idx,
                        slot,
                        p_idx,
                        sparse_indices.as_deref(),
                        &mut pooled.0,
                        &mut pooled.1,
                    )?;
                    decoded_cols[col_idx] = Some(vec);
                }
            }

            let mut page_offsets_cache: Vec<Option<crate::goose_db::paged::DecodedPageOffsets>> =
                vec![None; self.cols.len()];
            let sub_out_rows = sparse_indices.as_deref().map_or(p_rows, <[u32]>::len);
            for (agg_i, spec) in plan.aggs.iter().enumerate() {
                if agg_handled[agg_i] {
                    continue;
                }
                let proj = plan.projections[agg_i];
                let sub_vec = if proj != ColumnProjection::Full {
                    let col = match spec.op {
                        ScanAggOp::CountCol { output_slot }
                        | ScanAggOp::MinCol { output_slot }
                        | ScanAggOp::MaxCol { output_slot } => output_slot,
                        _ => unreachable!("sub-column agg only on Count/Min/Max"),
                    };
                    Some(self.decode_sub_column_output_for_page(
                        col,
                        proj,
                        slot,
                        p_idx,
                        sub_out_rows,
                        sparse_indices.as_deref(),
                        &mut decoded_cols,
                        &mut page_offsets_cache,
                        &mut pooled.0,
                        &mut pooled.1,
                    )?)
                } else {
                    None
                };
                self.update_page_pushed_agg(
                    spec,
                    &PageAggInput {
                        p_idx,
                        p_rows,
                        sel: sel.as_ref(),
                        sparse_indices: sparse_indices.as_deref(),
                        decoded_cols: &decoded_cols,
                        sub_vec: sub_vec.as_ref(),
                    },
                    &mut counts[agg_i],
                    &mut vals[agg_i],
                )?;
            }
        }
        self.morsel.source_ctx.scratch_pool.lock().push(pooled);

        let mut out_cols = Vec::with_capacity(plan.partial_schema.len());
        for (agg_i, spec) in plan.aggs.iter().enumerate() {
            append_agg_state_columns(&spec.state_kind, counts[agg_i], vals[agg_i], &mut out_cols)?;
        }
        RowVector::new_with_rows(Arc::clone(&plan.partial_schema), out_cols, 1)
            .map_err(IoError::from_vector)
    }

    fn update_page_pushed_agg(
        &self,
        spec: &ScanAggSpec,
        input: &PageAggInput<'_>,
        count: &mut u64,
        acc: &mut Accumulator,
    ) -> Result<(), IoError> {
        let PageAggInput {
            p_idx,
            p_rows,
            sel,
            sparse_indices,
            decoded_cols,
            sub_vec,
        } = *input;
        match &spec.op {
            ScanAggOp::CountStar => {
                *count += sel.map_or(p_rows, SelectivityVector::active_count) as u64;
            }
            ScanAggOp::CountCol { output_slot } => {
                let col = *output_slot;
                if sel.is_none() {
                    let entry = &self.cols[col]
                        .meta
                        .as_ref()
                        .ok_or_else(|| IoError::internal("Missing CountCol page index"))?
                        .shared
                        .index
                        .pages[p_idx];
                    *count += u64::from(entry.num_rows.saturating_sub(entry.null_count));
                    return Ok(());
                }
                let vec = sub_vec
                    .or_else(|| decoded_cols[col].as_ref())
                    .ok_or_else(|| IoError::internal("Missing decoded CountCol vector"))?;
                let is_dense_sparse =
                    sparse_indices.is_some() && (sub_vec.is_some() || !self.cols[col].evaluated);
                if is_dense_sparse {
                    for r in 0..vec.len() {
                        if !vec.is_null(r) {
                            *count += 1;
                        }
                    }
                } else if let Some(active) = sparse_indices {
                    for &r in active {
                        if !vec.is_null(r as usize) {
                            *count += 1;
                        }
                    }
                } else if let Some(s) = sel {
                    for r in 0..p_rows {
                        if s.is_selected(r) && !vec.is_null(r) {
                            *count += 1;
                        }
                    }
                }
            }
            ScanAggOp::SumCol { output_slot }
            | ScanAggOp::MinCol { output_slot }
            | ScanAggOp::MaxCol { output_slot } => {
                let col = *output_slot;
                let vec = sub_vec
                    .or_else(|| decoded_cols[col].as_ref())
                    .ok_or_else(|| IoError::internal("Missing decoded aggregate vector"))?;
                let is_dense_sparse =
                    sparse_indices.is_some() && (sub_vec.is_some() || !self.cols[col].evaluated);
                let mut fold_one = |v: i128| -> Result<(), IoError> {
                    *count += 1;
                    match (&spec.op, acc.value.as_mut()) {
                        (ScanAggOp::SumCol { .. }, _) => acc.add(v)?,
                        (ScanAggOp::MinCol { .. }, Some(cur)) => {
                            if matches!(
                                spec.state_kind,
                                ScanAggStateKind::MinMaxScalar {
                                    output_type: DataType::UInt64
                                }
                            ) {
                                if (v as u64) < (*cur as u64) {
                                    *cur = v;
                                }
                            } else if v < *cur {
                                *cur = v;
                            }
                        }
                        (ScanAggOp::MaxCol { .. }, Some(cur)) => {
                            if matches!(
                                spec.state_kind,
                                ScanAggStateKind::MinMaxScalar {
                                    output_type: DataType::UInt64
                                }
                            ) {
                                if (v as u64) > (*cur as u64) {
                                    *cur = v;
                                }
                            } else if v > *cur {
                                *cur = v;
                            }
                        }
                        (_, None) => acc.value = Some(v),
                        _ => unreachable!(),
                    }
                    Ok(())
                };

                // Fast dense Int64 slice path (covers Int64, TimestampMicros, and 64-bit
                // NarrowDecimal!).
                if let (
                    None,
                    Vector::Flat(FlatVector::Int64 {
                        values,
                        nulls: None,
                    }),
                ) = (sel, vec)
                {
                    let slice = &values.as_slice()[..p_rows];
                    if matches!(spec.op, ScanAggOp::SumCol { .. }) {
                        let s: i128 = slice.iter().map(|&x| i128::from(x)).sum();
                        *count += p_rows as u64;
                        return acc.add(s);
                    }
                }

                if is_dense_sparse {
                    if let Vector::Flat(FlatVector::Int64 {
                        values,
                        nulls: None,
                    }) = vec
                        && matches!(spec.op, ScanAggOp::SumCol { .. })
                    {
                        let slice = values.as_slice();
                        let s: i128 = slice.iter().map(|&x| i128::from(x)).sum();
                        *count += slice.len() as u64;
                        return acc.add(s);
                    }
                    for r in 0..vec.len() {
                        if let Some(v) = extract_vec_i128(vec, r) {
                            fold_one(v)?;
                        }
                    }
                } else if let Some(active) = sparse_indices {
                    for &r in active {
                        if let Some(v) = extract_vec_i128(vec, r as usize) {
                            fold_one(v)?;
                        }
                    }
                } else if let Some(s) = sel {
                    for r in 0..p_rows {
                        if s.is_selected(r)
                            && let Some(v) = extract_vec_i128(vec, r)
                        {
                            fold_one(v)?;
                        }
                    }
                } else {
                    for r in 0..p_rows {
                        if let Some(v) = extract_vec_i128(vec, r) {
                            fold_one(v)?;
                        }
                    }
                }
            }
            ScanAggOp::SumAdjustedProduct {
                left_slot,
                right_slot,
                right_adj,
            } => {
                let l_col = *left_slot;
                let r_col = *right_slot;
                let lv = decoded_cols[l_col]
                    .as_ref()
                    .ok_or_else(|| IoError::internal("Missing left product vector"))?;
                let rv = decoded_cols[r_col]
                    .as_ref()
                    .ok_or_else(|| IoError::internal("Missing right product vector"))?;
                let l_dense = sparse_indices.is_some() && !self.cols[l_col].evaluated;
                let r_dense = sparse_indices.is_some() && !self.cols[r_col].evaluated;
                let apply_adj = |b: i128| -> i128 {
                    match right_adj {
                        None => b,
                        Some((ScanAggAdjOp::Add, k)) => b + i128::from(*k),
                        Some((ScanAggAdjOp::ConstSub, k)) => i128::from(*k) - b,
                        Some((ScanAggAdjOp::SubConst, k)) => b - i128::from(*k),
                    }
                };

                let mut add_product = |a: i128, b: i128| -> Result<(), IoError> {
                    let prod = a
                        .checked_mul(apply_adj(b))
                        .ok_or_else(|| IoError::overflow("Decimal multiplication overflow"))?;
                    acc.add(prod)?;
                    *count += 1;
                    Ok(())
                };
                if (sel.is_none() || (l_dense && r_dense))
                    && let (
                        Vector::Flat(FlatVector::Int64 {
                            values: ls,
                            nulls: None,
                        }),
                        Vector::Flat(FlatVector::Int64 {
                            values: rs,
                            nulls: None,
                        }),
                    ) = (lv, rv)
                {
                    for (&a, &b) in ls.as_slice().iter().zip(rs.as_slice()).take(p_rows) {
                        add_product(i128::from(a), i128::from(b))?;
                    }
                    return Ok(());
                }

                let mut fold_pair = |l_row: usize, r_row: usize| -> Result<(), IoError> {
                    if let (Some(a), Some(b)) =
                        (extract_vec_i128(lv, l_row), extract_vec_i128(rv, r_row))
                    {
                        add_product(a, b)?;
                    }
                    Ok(())
                };

                if let Some(active) = sparse_indices {
                    for (slot_i, &orig_r) in active.iter().enumerate() {
                        let lr = if l_dense { slot_i } else { orig_r as usize };
                        let rr = if r_dense { slot_i } else { orig_r as usize };
                        fold_pair(lr, rr)?;
                    }
                } else if let Some(s) = sel {
                    for r in 0..p_rows {
                        if s.is_selected(r) {
                            fold_pair(r, r)?;
                        }
                    }
                } else {
                    for r in 0..p_rows {
                        fold_pair(r, r)?;
                    }
                }
            }
        }
        Ok(())
    }
}
