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

//! Cooperative, batch-at-a-time non-blocking `.goose` morsel cursor ([`MorselBatchCursor`]).
//!
//! Advances one [`RowVector`] batch per [`MorselBatchCursor::poll_next_batch`] step so drivers
//! honor `2.5ms` quantum preemption and `LIMIT` early-stop at single-page granularity, while
//! yielding [`MorselPoll::PendingIo`] via [`AsyncIoFutureSlot`] on remote object-store reads
//! without ever blocking an executor worker thread on `run_io`.

pub mod aggregate {
    //! Accumulate pushed aggregates from selected pages and encode their partial states.

    use std::sync::Arc;

    use exn::Result;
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

    use super::GooseMorselCursor;
    use super::V2ColMeta;
    use crate::IoError;
    use crate::goose_db::paged::PageDecodeScratch;
    use crate::goose_db::paged::PageEncoding;
    use crate::goose_db::paged::PageEntry;
    use crate::goose_db::paged::PageMinMax;
    use crate::goose_db::paged::V2StripeDecomp;
    use crate::goose_db::scan::GoosePushedAggPlan;

    pub const WIDE_DECIMAL_RADIX: i128 = 10_000_000_000_000_000_000;

    pub(super) fn build_empty_pushed_agg_batch(
        plan: &GoosePushedAggPlan,
    ) -> Result<RowVector, IoError> {
        let mut cols: Vec<Vector> = Vec::with_capacity(plan.partial_schema.len());
        for spec in &plan.aggs {
            append_agg_state_columns(&spec.state_kind, 0, None, &mut cols)?;
        }
        RowVector::new_with_rows(Arc::clone(&plan.partial_schema), cols, 1)
            .map_err(IoError::from_vector)
    }

    fn append_agg_state_columns(
        state_kind: &ScanAggStateKind,
        non_null_count: u64,
        val_i128: Option<i128>,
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
                    let sum = val_i128.unwrap_or(0);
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
                    let sum = val_i128.unwrap_or(0);
                    let limit = 10u128.pow(u32::from(*precision));
                    if sum.unsigned_abs() >= limit {
                        exn::bail!(IoError::overflow("Decimal SUM overflow"));
                    }
                    cols.push(Vector::Flat(FlatVector::Decimal128 {
                        values: AlignedBuffer::from_slice(&[sum]),
                        precision: *precision,
                        scale: *scale,
                        nulls: None,
                    }));
                }
            }
            ScanAggStateKind::WideDecimalSum3 { scale } => {
                let sum = if non_null_count == 0 {
                    0
                } else {
                    val_i128.unwrap_or(0)
                };
                let (low, high) = if sum.unsigned_abs() < WIDE_DECIMAL_RADIX as u128 {
                    (sum, 0)
                } else {
                    (sum % WIDE_DECIMAL_RADIX, sum / WIDE_DECIMAL_RADIX)
                };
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
                    let v = val_i128.unwrap_or(0);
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
    // Only integral bounds (including unscaled decimals) are exact partial states.
    fn partial(op: &ScanAggOp, entry: &PageEntry) -> Option<(u64, Option<i128>)> {
        let n = u64::from(entry.num_rows.checked_sub(entry.null_count)?);
        if n == 0 || matches!(op, ScanAggOp::CountCol { .. }) {
            return Some((n, None));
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
            ScanAggOp::SumCol { .. } if entry.encoding == PageEncoding::Constant && min == max => {
                min.checked_mul(i128::from(n))?
            }
            _ => return None,
        };
        Some((n, Some(value)))
    }

    pub(super) fn needs_payload(plan: &GoosePushedAggPlan, col: usize, entry: &PageEntry) -> bool {
        plan.aggs.iter().any(|spec| match spec.op {
            ScanAggOp::CountStar => false,
            ScanAggOp::CountCol { output_slot }
            | ScanAggOp::SumCol { output_slot }
            | ScanAggOp::MinCol { output_slot }
            | ScanAggOp::MaxCol { output_slot } => {
                output_slot == col && partial(&spec.op, entry).is_none()
            }
            ScanAggOp::SumAdjustedProduct {
                left_slot,
                right_slot,
                ..
            } => left_slot == col || right_slot == col,
        })
    }

    impl GooseMorselCursor {
        pub(super) fn compute_pushed_agg_batch(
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
            let mut vals: Vec<Option<i128>> = vec![None; num_aggs];

            let mut pooled = self
                .morsel
                .source_ctx
                .scratch_pool
                .lock()
                .pop()
                .unwrap_or_else(|| (PageDecodeScratch::new(), V2StripeDecomp::new()));

            let active_pages = std::mem::take(&mut self.active_pages);
            for (slot, (p_idx, sel, mut decoded_cols)) in active_pages.into_iter().enumerate() {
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
                    if let Some(meta) = &self.col_metas[col]
                        && let Some((count, value)) =
                            partial(&spec.op, &meta.shared.index.pages[p_idx])
                    {
                        counts[agg_i] += count;
                        if let Some(v) = value {
                            // Page bounds use physical nanoseconds. Decoded rows already
                            // contribute microseconds to this same accumulator.
                            let v = if self.morsel.schema.field(col).data_type
                                == DataType::TimestampMicros
                            {
                                i128::from(goose_format::schema::nanos_to_micros(v as i64))
                            } else {
                                v
                            };
                            vals[agg_i] = Some(match (&spec.op, vals[agg_i]) {
                                (_, None) => v,
                                (ScanAggOp::MinCol { .. }, Some(old)) => old.min(v),
                                (ScanAggOp::MaxCol { .. }, Some(old)) => old.max(v),
                                (_, Some(old)) => old
                                    .checked_add(v)
                                    .ok_or_else(|| IoError::overflow("SUM accumulator overflow"))?,
                            });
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

                // Fallback: materialize vectors only for columns needed by unhandled aggregates.
                for &col_idx in payload_cols {
                    let needs_fallback = plan
                        .aggs
                        .iter()
                        .enumerate()
                        .filter(|(agg_i, _)| !agg_handled[*agg_i])
                        .any(|(_, spec)| match spec.op {
                            ScanAggOp::CountStar => false,
                            ScanAggOp::CountCol { output_slot } => {
                                output_slot == col_idx && sel.is_some()
                            }
                            ScanAggOp::SumCol { output_slot }
                            | ScanAggOp::MinCol { output_slot }
                            | ScanAggOp::MaxCol { output_slot } => output_slot == col_idx,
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

                for (agg_i, spec) in plan.aggs.iter().enumerate() {
                    if agg_handled[agg_i] {
                        continue;
                    }
                    update_page_pushed_agg(
                        spec,
                        p_idx,
                        p_rows,
                        sel.as_ref(),
                        sparse_indices.as_deref(),
                        &self.evaluated_col,
                        &self.col_metas,
                        &decoded_cols,
                        &mut counts[agg_i],
                        &mut vals[agg_i],
                    )?;
                }
            }
            self.morsel.source_ctx.scratch_pool.lock().push(pooled);

            let mut out_cols = Vec::with_capacity(plan.partial_schema.len());
            for (agg_i, spec) in plan.aggs.iter().enumerate() {
                append_agg_state_columns(
                    &spec.state_kind,
                    counts[agg_i],
                    vals[agg_i],
                    &mut out_cols,
                )?;
            }
            RowVector::new_with_rows(Arc::clone(&plan.partial_schema), out_cols, 1)
                .map_err(IoError::from_vector)
        }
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

    #[expect(
        clippy::too_many_arguments,
        reason = "Page-level pushed aggregate accumulator reads dense/sparse column vectors and page metadata without extra allocations"
    )]
    fn update_page_pushed_agg(
        spec: &ScanAggSpec,
        p_idx: usize,
        p_rows: usize,
        sel: Option<&SelectivityVector>,
        sparse_indices: Option<&[u32]>,
        evaluated_col: &[bool],
        col_metas: &[Option<V2ColMeta>],
        decoded_cols: &[Option<Vector>],
        count: &mut u64,
        acc: &mut Option<i128>,
    ) -> Result<(), IoError> {
        match &spec.op {
            ScanAggOp::CountStar => {
                *count += sel.map_or(p_rows, SelectivityVector::active_count) as u64;
            }
            ScanAggOp::CountCol { output_slot } => {
                let col = *output_slot;
                if sel.is_none() {
                    let entry = &col_metas[col]
                        .as_ref()
                        .ok_or_else(|| IoError::internal("Missing CountCol page index"))?
                        .shared
                        .index
                        .pages[p_idx];
                    *count += u64::from(entry.num_rows.saturating_sub(entry.null_count));
                    return Ok(());
                }
                let vec = decoded_cols[col]
                    .as_ref()
                    .ok_or_else(|| IoError::internal("Missing decoded CountCol vector"))?;
                let is_dense_sparse = sparse_indices.is_some() && !evaluated_col[col];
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
                let vec = decoded_cols[col]
                    .as_ref()
                    .ok_or_else(|| IoError::internal("Missing decoded aggregate vector"))?;
                let is_dense_sparse = sparse_indices.is_some() && !evaluated_col[col];
                let mut fold_one = |v: i128| -> Result<(), IoError> {
                    *count += 1;
                    match (&spec.op, acc.as_mut()) {
                        (ScanAggOp::SumCol { .. }, Some(cur)) => {
                            *cur = cur
                                .checked_add(v)
                                .ok_or_else(|| IoError::overflow("SUM accumulator overflow"))?;
                        }
                        (ScanAggOp::SumCol { .. }, None) => *acc = Some(v),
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
                        (_, None) => *acc = Some(v),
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
                        *acc = Some(match *acc {
                            Some(cur) => cur
                                .checked_add(s)
                                .ok_or_else(|| IoError::overflow("SUM accumulator overflow"))?,
                            None => s,
                        });
                        return Ok(());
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
                        *acc = Some(match *acc {
                            Some(cur) => cur
                                .checked_add(s)
                                .ok_or_else(|| IoError::overflow("SUM accumulator overflow"))?,
                            None => s,
                        });
                        return Ok(());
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
                let l_dense = sparse_indices.is_some() && !evaluated_col[l_col];
                let r_dense = sparse_indices.is_some() && !evaluated_col[r_col];
                let apply_adj = |b: i128| -> i128 {
                    match right_adj {
                        None => b,
                        Some((ScanAggAdjOp::Add, k)) => b + i128::from(*k),
                        Some((ScanAggAdjOp::ConstSub, k)) => i128::from(*k) - b,
                        Some((ScanAggAdjOp::SubConst, k)) => b - i128::from(*k),
                    }
                };

                // Fast non-null 64-bit slice path when both operands are dense Int64 buffers
                // (e.g. TPC-H Q06 sparse surviving rows of `l_extendedprice * l_discount`).
                if l_dense == r_dense
                    && let (
                        Vector::Flat(FlatVector::Int64 {
                            values: l_vals,
                            nulls: None,
                        }),
                        Vector::Flat(FlatVector::Int64 {
                            values: r_vals,
                            nulls: None,
                        }),
                    ) = (lv, rv)
                {
                    if l_dense {
                        let ls = l_vals.as_slice();
                        let rs = r_vals.as_slice();
                        let mut page_sum = 0i128;
                        for (&a, &b) in ls.iter().zip(rs.iter()) {
                            page_sum += i128::from(a) * apply_adj(i128::from(b));
                        }
                        *count += ls.len() as u64;
                        *acc = Some(match *acc {
                            Some(cur) => cur
                                .checked_add(page_sum)
                                .ok_or_else(|| IoError::overflow("Decimal SUM overflow"))?,
                            None => page_sum,
                        });
                        return Ok(());
                    } else if sel.is_none() {
                        let ls = &l_vals.as_slice()[..p_rows];
                        let rs = &r_vals.as_slice()[..p_rows];
                        let mut page_sum = 0i128;
                        for (&a, &b) in ls.iter().zip(rs.iter()) {
                            page_sum += i128::from(a) * apply_adj(i128::from(b));
                        }
                        *count += p_rows as u64;
                        *acc = Some(match *acc {
                            Some(cur) => cur
                                .checked_add(page_sum)
                                .ok_or_else(|| IoError::overflow("Decimal SUM overflow"))?,
                            None => page_sum,
                        });
                        return Ok(());
                    }
                }

                let mut fold_pair = |l_row: usize, r_row: usize| -> Result<(), IoError> {
                    if let (Some(a), Some(b)) =
                        (extract_vec_i128(lv, l_row), extract_vec_i128(rv, r_row))
                    {
                        let prod = a
                            .checked_mul(apply_adj(b))
                            .ok_or_else(|| IoError::overflow("Decimal multiplication overflow"))?;
                        *count += 1;
                        *acc = Some(match *acc {
                            Some(cur) => cur
                                .checked_add(prod)
                                .ok_or_else(|| IoError::overflow("Decimal SUM overflow"))?,
                            None => prod,
                        });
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

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use aggregate::build_empty_pushed_agg_batch;
use bytes::Bytes;
use exn::Result;
use fastant::Instant;
use goose_format::predicate::eval_early_predicates;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::ConstantVector;
use goose_vector::FlatVector;
use goose_vector::IoMorsel;
use goose_vector::MorselBatchCursor;
use goose_vector::MorselPoll;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use super::GooseFilterStage;
use super::GooseMorsel;
use super::GooseMorselLease;
use super::SharedColMeta;
use super::coalesce::CoalescePolicy;
use super::coalesce::CoalescedReadPlan;
use super::packed_exec::page_always_true_in_index;
use super::prefetch::PAGE_DICT_MASK_SLOT;
use super::prefetch::check_coalesce_whole_col;
use super::prefetch::slice_coalesced_paged_col;
use super::prefetch::verified_page_dict_mask;
use super::prefetch::wanted_page_dict_mask;
use crate::IoError;
use crate::goose_db::fsst::FsstTable;
use crate::goose_db::paged::PageCodec;
use crate::goose_db::paged::PageDecodeScratch;
use crate::goose_db::paged::PageEncoding;
use crate::goose_db::paged::PageIndex;
use crate::goose_db::paged::V2PageDecompressor;
use crate::goose_db::paged::V2StripeDecomp;
use crate::goose_db::paged::decode_dict_vector;
use crate::goose_db::paged::decode_sub_block_raw;
use crate::goose_db::paged::decode_v2_page;
use crate::goose_db::paged::decode_v2_page_selected;
use crate::goose_db::paged::decode_v2_plain_bytes_owned;
use crate::goose_db::paged::decode_v2_sub_blocks;
use crate::goose_db::paged::eval_v2_page_predicates;
use crate::goose_db::paged::page_pruned_by_predicates;
use crate::goose_db::paged::precompute_dict_pred_mask;
use crate::goose_db::root::LocationReader;
use crate::goose_db::skip_index::pages_with_selected_codes;
use crate::goose_db::skip_index::predicates_reject_nulls;
use crate::goose_db::stripe::BlockSpan;
use crate::goose_db::stripe::ColumnChunkMeta;
use crate::goose_db::stripe::READ_BATCH_ROWS;
use crate::io_channel::AsyncIoFutureSlot;
use crate::io_channel::PollAsyncSlot;
use crate::object_store::CoalesceOptions;
use crate::pread::ColumnChunkSlice;
use crate::table_source::AdaptiveFilterFeedback;
use crate::uring::ColumnRangeReq;
use crate::uring::PooledUring;

struct LeaseGuard(Option<Arc<GooseMorselLease>>);

impl LeaseGuard {
    fn new(lease: Arc<GooseMorselLease>) -> Self {
        Self(Some(lease))
    }

    fn release_now(&mut self) {
        if let Some(lease) = self.0.take() {
            lease.release();
        }
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        self.release_now();
    }
}

struct EmptyGooseCursor;

impl MorselBatchCursor for EmptyGooseCursor {
    fn poll_next_batch(&mut self) -> Result<MorselPoll, IoError> {
        Ok(MorselPoll::Done)
    }
}

struct InstantCountStarCursor {
    batch: Option<RowVector>,
    _lease: LeaseGuard,
}

impl MorselBatchCursor for InstantCountStarCursor {
    fn poll_next_batch(&mut self) -> Result<MorselPoll, IoError> {
        if let Some(batch) = self.batch.take() {
            Ok(MorselPoll::Batch(batch))
        } else {
            self._lease.release_now();
            Ok(MorselPoll::Done)
        }
    }
}

struct ZeroColGooseCursor {
    morsel: GooseMorsel,
    b_size: usize,
    offset: usize,
    _lease: LeaseGuard,
}

impl MorselBatchCursor for ZeroColGooseCursor {
    fn poll_next_batch(&mut self) -> Result<MorselPoll, IoError> {
        while self.offset < self.morsel.num_rows {
            let chunk = (self.morsel.num_rows - self.offset).min(self.b_size);
            let mut batch =
                RowVector::new_with_rows(Arc::clone(&self.morsel.output_schema), Vec::new(), chunk)
                    .map_err(IoError::from_vector)?;
            if let Some(del_set) = &self.morsel.delete_positions {
                let start = self.morsel.stripe_row_offset + self.offset as u64;
                if let Some(sel) = build_delete_selectivity(chunk, start, del_set) {
                    batch = batch.with_selection(sel);
                }
            }
            self.offset += chunk;
            if batch.active_rows() > 0 {
                return Ok(MorselPoll::Batch(batch));
            }
        }
        self._lease.release_now();
        Ok(MorselPoll::Done)
    }
}

fn build_delete_selectivity(
    num_rows: usize,
    file_row_start: u64,
    deletes: &roaring::RoaringTreemap,
) -> Option<SelectivityVector> {
    if num_rows == 0 {
        return None;
    }
    let file_row_end = file_row_start + num_rows as u64;
    let deleted_in_span = deletes.range_cardinality(file_row_start..file_row_end);
    if deleted_in_span == 0 {
        return None;
    }
    if deleted_in_span == num_rows as u64 {
        return Some(SelectivityVector::empty(num_rows));
    }
    let mut bits = MutableBitmap::with_capacity(num_rows);
    for r in 0..num_rows {
        bits.push(!deletes.contains(file_row_start + r as u64));
    }
    Some(SelectivityVector::from_bitmap(bits.freeze()))
}

struct PendingAsyncRanges {
    plan: CoalescedReadPlan,
    slot: AsyncIoFutureSlot<Result<Vec<Bytes>, IoError>>,
}

enum FetchStep {
    Ready(Vec<Bytes>),
    Pending {
        signal: Arc<dyn goose_vector::IoWakeSignal>,
        observed: u64,
    },
}

struct V2ColMeta {
    shared: Arc<SharedColMeta>,
    decomp: V2PageDecompressor,
    prefetched_data: Option<Bytes>,
    narrow_dict: Option<Vector>,
}

enum PayloadSlotData {
    FullPage(Bytes),
    SubBlocks(Vec<(usize, Bytes)>),
    /// A checksum-verified, decompressed page kept from the filter stage that read it.
    Decompressed(Bytes),
}

/// Matches pages kept by a filter stage to the pages that survived every stage, in page order.
fn take_retained_slots(
    retained: Vec<(usize, PayloadSlotData)>,
    active_pages: &[ActiveV2Page],
) -> Option<Vec<PayloadSlotData>> {
    let mut retained = retained.into_iter();
    active_pages
        .iter()
        .map(|(p_idx, _, _)| {
            retained
                .find(|(kept, _)| kept == p_idx)
                .map(|(_, data)| data)
        })
        .collect()
}

type ActiveV2Page = (usize, Option<SelectivityVector>, Vec<Option<Vector>>);
type MetaSlotSpec = (usize, u8, Option<BlockSpan>);
type PlannedMetaFetch = (Vec<(u64, usize)>, Vec<MetaSlotSpec>);

enum GooseCursorPhase {
    WaitPrefetch,
    LoadInitialMetas {
        initial_cols: Vec<usize>,
        meta_slots: Vec<(usize, u8, Option<BlockSpan>)>,
        pending: Option<PendingAsyncRanges>,
    },
    FilterStage {
        stage_pos: usize,
        read_page_indices: Vec<usize>,
        dict_mask: Option<Vec<bool>>,
        stage_started: Option<Instant>,
        pending: Option<PendingAsyncRanges>,
    },
    LoadPayloadMetas {
        payload_cols: Vec<usize>,
        meta_slots: Vec<(usize, u8, Option<BlockSpan>)>,
        pending: Option<PendingAsyncRanges>,
    },
    LoadPayloadData {
        payload_cols: Vec<usize>,
        range_targets: Vec<(usize, usize, Option<usize>)>,
        pending: Option<PendingAsyncRanges>,
    },
    EmitPushedAgg {
        payload_cols: Vec<usize>,
    },
    EmitPages {
        payload_cols: Vec<usize>,
        slot_cursor: usize,
    },
    EmitSlice {
        payload_cols: Vec<usize>,
        next_slot_cursor: usize,
        batch: RowVector,
        offset: usize,
    },
    EmitEmptyPushedAgg,
    Done,
}

pub(crate) fn open_goose_morsel_cursor(
    morsel: &IoMorsel,
    local_prefetched: Option<HashMap<usize, ColumnChunkSlice>>,
    local_uring: Option<Arc<parking_lot::Mutex<PooledUring>>>,
    batch_size: usize,
    max_window_bytes: usize,
) -> Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
    let Some(gm) = morsel.downcast_custom::<GooseMorsel>() else {
        return Ok(None);
    };
    let mut lease = LeaseGuard::new(Arc::clone(&gm.lease));
    if gm.num_rows == 0 {
        lease.release_now();
        if let Some(plan) = &gm.pushed_agg {
            let batch = build_empty_pushed_agg_batch(plan)?;
            return Ok(Some(Box::new(InstantCountStarCursor {
                batch: Some(batch),
                _lease: lease,
            })));
        }
        return Ok(Some(Box::new(EmptyGooseCursor)));
    }
    if gm.is_instant_count_star() {
        let plan = gm.pushed_agg.as_ref().expect("instant count star plan");
        let deleted = gm.delete_positions.as_ref().map_or(0, |d| {
            d.range_cardinality(gm.stripe_row_offset..gm.stripe_row_offset + gm.num_rows as u64)
        });
        let count = (gm.num_rows as u64).saturating_sub(deleted) as i64;
        let cols = plan
            .aggs
            .iter()
            .map(|_| {
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&[count]),
                    nulls: None,
                })
            })
            .collect();
        let batch = RowVector::new_with_rows(Arc::clone(&plan.partial_schema), cols, 1)
            .map_err(IoError::from_vector)?;
        lease.release_now();
        return Ok(Some(Box::new(InstantCountStarCursor {
            batch: Some(batch),
            _lease: lease,
        })));
    }

    let active_out_cols = gm.active_output_local_cols();
    if active_out_cols.is_empty()
        && gm.stages.is_empty()
        && gm.pushed_agg.is_none()
        && gm.page_range.is_none()
    {
        return Ok(Some(Box::new(ZeroColGooseCursor {
            morsel: gm.clone(),
            b_size: batch_size.max(1),
            offset: 0,
            _lease: lease,
        })));
    }

    let sv = gm.file.stripe(gm.stripe_idx)?;
    let mut columns = Vec::with_capacity(gm.needed_cols.len());
    for (local_i, &stripe_col_i) in gm.needed_cols.iter().enumerate() {
        let cv = sv.column(stripe_col_i)?;
        cv.validate_for_field(gm.schema.field(local_i))?;
        columns.push(cv.to_owned_meta()?);
    }

    let mut stages = gm.stages.clone();
    reorder_goose_stages(&mut stages, gm.filter_feedback.as_deref());

    let col_count = columns.len();
    let mut output_needed_set = vec![false; col_count];
    for &lc in &active_out_cols {
        if lc < col_count {
            output_needed_set[lc] = true;
        }
    }

    let initial_phase = if gm.prefetch().is_some() {
        GooseCursorPhase::WaitPrefetch
    } else {
        GooseCursorPhase::LoadInitialMetas {
            initial_cols: Vec::new(),
            meta_slots: Vec::new(),
            pending: None,
        }
    };

    Ok(Some(Box::new(GooseMorselCursor {
        morsel: gm.clone(),
        columns,
        stages,
        output_needed_set,
        evaluated_col: vec![false; col_count],
        col_metas: (0..col_count).map(|_| None).collect(),
        payload_raw: (0..col_count).map(|_| None).collect(),
        retained_pages: (0..col_count).map(|_| None).collect(),
        page_row_starts: Vec::new(),
        p_start: 0,
        p_end: 0,
        active_pages: Vec::new(),
        pred_dict_masks: Vec::new(),
        pred_dict_pages: Vec::new(),
        local_prefetched,
        remote_prefetched: None,
        local_uring,
        b_size: batch_size.max(1),
        max_window_bytes,
        charged_window: 0,
        phase: initial_phase,
        lease,
    })))
}

fn reorder_goose_stages(
    stages: &mut [GooseFilterStage],
    feedback: Option<&AdaptiveFilterFeedback>,
) {
    if stages.len() < 2 {
        return;
    }
    let Some(fb) = feedback else {
        return;
    };
    if !stages
        .iter()
        .all(|s| fb.cost_per_eliminated_ns(s.orig_col).is_some())
    {
        return;
    }
    stages.sort_by_key(|s| {
        let is_empty = s.est_selectivity == 0.0;
        let score = fb
            .cost_per_eliminated_ns(s.orig_col)
            .unwrap_or(u64::MAX / 2);
        (if is_empty { 0u8 } else { 1u8 }, score, s.orig_col)
    });
}

struct GooseMorselCursor {
    morsel: GooseMorsel,
    columns: Vec<ColumnChunkMeta>,
    stages: Vec<GooseFilterStage>,
    output_needed_set: Vec<bool>,
    evaluated_col: Vec<bool>,
    col_metas: Vec<Option<V2ColMeta>>,
    payload_raw: Vec<Option<Vec<PayloadSlotData>>>,
    /// Surviving pages of a filter column whose values the payload phase still decodes.
    retained_pages: Vec<Option<Vec<(usize, PayloadSlotData)>>>,
    page_row_starts: Vec<(usize, usize)>,
    p_start: usize,
    p_end: usize,
    active_pages: Vec<ActiveV2Page>,
    pred_dict_masks: Vec<Option<Vec<bool>>>,
    pred_dict_pages: Vec<Option<Vec<bool>>>,
    local_prefetched: Option<HashMap<usize, ColumnChunkSlice>>,
    remote_prefetched: Option<Arc<HashMap<usize, ColumnChunkSlice>>>,
    local_uring: Option<Arc<parking_lot::Mutex<PooledUring>>>,
    b_size: usize,
    max_window_bytes: usize,
    charged_window: usize,
    phase: GooseCursorPhase,
    lease: LeaseGuard,
}

impl GooseMorselCursor {
    fn get_prefetched_slice(&self, local_col: usize) -> Option<&ColumnChunkSlice> {
        let orig_col = *self.morsel.needed_cols.get(local_col)?;
        if let Some(s) = self
            .local_prefetched
            .as_ref()
            .and_then(|m| m.get(&orig_col))
        {
            return Some(s);
        }
        self.remote_prefetched
            .as_ref()
            .and_then(|m| m.get(&orig_col))
    }

    fn charge_col(&mut self, local_col: usize) -> Result<(), IoError> {
        let chunk = &self.columns[local_col];
        let eff = chunk.effective_bytes();
        let per_page = eff.div_ceil(u64::from(chunk.paged.page_count.max(1)));
        let total_need_u64 = match self.morsel.page_range {
            Some((s, e)) => per_page
                .saturating_mul((e.saturating_sub(s)) as u64)
                .min(eff),
            None => eff,
        };
        // The logical estimate still covers compact encodings. A skewed page can
        // require a larger decode buffer than the per-page average.
        let pages = &self.col_metas[local_col]
            .as_ref()
            .ok_or_else(|| IoError::internal("Missing column page index"))?
            .shared
            .index
            .pages;
        let mut largest = per_page;
        let mut decoded = 0u64;
        for page in &pages[self.p_start..self.p_end] {
            let bytes = u64::from(page.uncompressed_len);
            largest = largest.max(bytes);
            decoded += bytes;
        }
        let total_need = usize::try_from(total_need_u64.max(decoded))
            .ok()
            .ok_or_else(|| IoError::overflow("Goose column exceeds addressable size"))?;
        let window_need = usize::try_from(largest)
            .ok()
            .ok_or_else(|| IoError::overflow("Goose column exceeds addressable size"))?;
        if window_need > self.max_window_bytes.saturating_sub(self.charged_window) {
            exn::bail!(IoError::new(
                ErrorCode::MemoryLimitExceeded,
                "Goose stripe exceeds scan memory window"
            ));
        }
        ScanByteBudget::current().charge(total_need)?;
        self.charged_window += window_need;
        Ok(())
    }

    fn decode_field_for(&self, local_col: usize) -> Field {
        let orig = self.morsel.schema.field(local_col);
        let force_narrow_i64 = self.morsel.pushed_agg.is_some()
            && matches!(orig.data_type, DataType::Decimal(1..=18, _))
            || self
                .morsel
                .narrow_decimal_cols
                .get(local_col)
                .copied()
                .unwrap_or(false);
        if force_narrow_i64
            && self
                .col_metas
                .get(local_col)
                .and_then(Option::as_ref)
                .is_some_and(|m| m.shared.narrow_decimal_i64)
        {
            Field::new(&orig.name, DataType::Int64, orig.nullable)
        } else {
            orig.clone()
        }
    }

    fn concat_projected_batches(&self, batches: &[RowVector]) -> Result<RowVector, IoError> {
        let has_narrow_override =
            self.morsel.projection.iter().any(|&i| {
                self.decode_field_for(i).data_type != self.morsel.schema.field(i).data_type
            });
        if !has_narrow_override {
            return RowVector::concat(Arc::clone(&self.morsel.output_schema), batches)
                .map_err(IoError::from_vector);
        }
        let phys_fields: Vec<Field> = self
            .morsel
            .projection
            .iter()
            .map(|&i| self.decode_field_for(i))
            .collect();
        let mut merged = RowVector::concat(Arc::new(goose_ir::Schema::new(phys_fields)), batches)
            .map_err(IoError::from_vector)?;
        merged.schema = Arc::clone(&self.morsel.output_schema);
        Ok(merged)
    }

    fn register_page_layout(&mut self, index: &PageIndex) -> Result<(), IoError> {
        if self.page_row_starts.is_empty() {
            let mut row_cursor = 0usize;
            self.page_row_starts.reserve(index.pages.len());
            for entry in &index.pages {
                self.page_row_starts
                    .push((row_cursor, entry.num_rows as usize));
                row_cursor += entry.num_rows as usize;
            }
            if row_cursor != self.morsel.num_rows {
                exn::bail!(IoError::data_corruption(
                    "Goose page row counts do not sum to stripe num_rows"
                ));
            }
        } else if index.pages.len() != self.page_row_starts.len()
            || index
                .pages
                .iter()
                .zip(self.page_row_starts.iter())
                .any(|(entry, &(_, expected_rows))| entry.num_rows as usize != expected_rows)
        {
            exn::bail!(IoError::data_corruption(
                "Mismatched Goose page layout across columns"
            ));
        }
        Ok(())
    }

    fn fetch_ranges(
        &self,
        spans: &[(u64, usize)],
        split_morsel: bool,
        pending_slot: &mut Option<PendingAsyncRanges>,
    ) -> Result<FetchStep, IoError> {
        if let Some(pending) = pending_slot.as_ref() {
            return match pending.slot.poll() {
                PollAsyncSlot::Pending { signal, observed } => {
                    Ok(FetchStep::Pending { signal, observed })
                }
                PollAsyncSlot::Ready(res) => {
                    let done = pending_slot.take().expect("pending slot");
                    let fetched = res?;
                    let actual_bytes: u64 = fetched.iter().map(|b| b.len() as u64).sum();
                    self.morsel
                        .source_ctx
                        .scan_metrics
                        .bytes_read
                        .fetch_add(actual_bytes, Ordering::Relaxed);
                    Ok(FetchStep::Ready(done.plan.scatter(&fetched)?))
                }
            };
        }

        if spans.is_empty() {
            return Ok(FetchStep::Ready(Vec::new()));
        }
        let policy = match &self.morsel.source_ctx.reader {
            LocationReader::Remote(_) => CoalescePolicy::remote_object_store(
                self.morsel.source_ctx.scan_options.coalesce.max_gap_bytes,
            ),
            LocationReader::Local(_) => CoalescePolicy::local_nvme(split_morsel),
        };
        let plan = CoalescedReadPlan::build(spans, policy)?;
        let phys_slice = plan.physical_ranges();
        if phys_slice.is_empty() {
            return Ok(FetchStep::Ready(vec![Bytes::new(); spans.len()]));
        }

        match &self.morsel.source_ctx.reader {
            LocationReader::Local(pread) => {
                let mut fetched: Vec<Option<Bytes>> = vec![None; phys_slice.len()];
                if let Some(ring_arc) = &self.local_uring {
                    let first_off = phys_slice[0].start;
                    let mut ring = ring_arc.lock();
                    if ring.should_use_uring(pread, first_off) {
                        let reqs: Vec<ColumnRangeReq> = phys_slice
                            .iter()
                            .enumerate()
                            .map(|(idx, br)| ColumnRangeReq {
                                col_idx: idx,
                                start: br.start,
                                len: br.len,
                            })
                            .collect();
                        let budget = if self.max_window_bytes == usize::MAX {
                            0
                        } else {
                            self.max_window_bytes
                        };
                        let map = ring.read_ranges_blocking(pread, reqs, budget, true)?;
                        for (idx, slice) in map {
                            if idx < fetched.len() {
                                fetched[idx] = Some(slice.data().clone());
                            }
                        }
                    }
                }
                let mut out_phys = Vec::with_capacity(phys_slice.len());
                for (idx, br) in phys_slice.iter().enumerate() {
                    if let Some(b) = fetched[idx].take() {
                        out_phys.push(b);
                    } else {
                        out_phys.push(pread.read_column_chunk(br.start, br.len)?.data().clone());
                    }
                }
                self.morsel
                    .source_ctx
                    .scan_metrics
                    .bytes_read
                    .fetch_add(plan.total_physical_bytes(), Ordering::Relaxed);
                Ok(FetchStep::Ready(plan.scatter(&out_phys)?))
            }
            LocationReader::Remote(store) => {
                let store = Arc::clone(store);
                let key = self.morsel.location.clone();
                let phys_ranges = phys_slice.to_vec();
                let opts = CoalesceOptions {
                    max_gap_bytes: 0,
                    ..self.morsel.source_ctx.scan_options.coalesce
                };
                let slot = AsyncIoFutureSlot::spawn(async move {
                    store.get_ranges_coalesced(&key, &phys_ranges, opts).await
                });
                match slot.poll() {
                    PollAsyncSlot::Ready(res) => {
                        let fetched = res?;
                        let actual_bytes: u64 = fetched.iter().map(|b| b.len() as u64).sum();
                        self.morsel
                            .source_ctx
                            .scan_metrics
                            .bytes_read
                            .fetch_add(actual_bytes, Ordering::Relaxed);
                        Ok(FetchStep::Ready(plan.scatter(&fetched)?))
                    }
                    PollAsyncSlot::Pending { signal, observed } => {
                        *pending_slot = Some(PendingAsyncRanges { plan, slot });
                        Ok(FetchStep::Pending { signal, observed })
                    }
                }
            }
        }
    }

    fn plan_missing_col_metas(
        &mut self,
        target_cols: &[usize],
        allow_whole_coalesce: bool,
    ) -> Result<PlannedMetaFetch, IoError> {
        let mut to_fetch = Vec::new();
        if let Some(shared_stripe) = self.morsel.shared_meta.as_ref() {
            let guard = shared_stripe.cols.lock();
            for &i in target_cols {
                if self.col_metas[i].is_some() {
                    continue;
                }
                if let Some(shared) = &guard[i] {
                    let shared = Arc::clone(shared);
                    let decomp = V2PageDecompressor::new(shared.raw_zdict.as_deref())?;
                    let prefetched_data = shared.prefetched_data.clone().or_else(|| {
                        let slice = self.get_prefetched_slice(i)?;
                        let dl = usize::try_from(self.columns[i].paged.data_len).ok()?;
                        (dl <= slice.data().len()).then(|| slice.data().slice(0..dl))
                    });
                    self.col_metas[i] = Some(V2ColMeta {
                        shared,
                        decomp,
                        prefetched_data,
                        narrow_dict: None,
                    });
                } else {
                    to_fetch.push(i);
                }
            }
        } else {
            for &i in target_cols {
                if self.col_metas[i].is_none() {
                    to_fetch.push(i);
                }
            }
        }
        for &i in target_cols {
            let idx_ref = self.col_metas[i].as_ref().map(|m| m.shared.index.clone());
            if let Some(idx) = idx_ref {
                self.register_page_layout(&idx)?;
            }
        }

        let mut meta_ranges: Vec<(u64, usize)> = Vec::new();
        let mut meta_slots: Vec<(usize, u8, Option<BlockSpan>)> = Vec::new();
        let has_shared = self.morsel.shared_meta.is_some();

        for i in to_fetch {
            let p = &self.columns[i].paged;
            let is_layout_only =
                !self.output_needed_set[i] && !self.stages.iter().any(|st| st.local_col == i);
            if !is_layout_only && let Some(pre_slice) = self.get_prefetched_slice(i).cloned() {
                let (data, idx, dict, fsst, zdict) =
                    slice_coalesced_paged_col(p, pre_slice.data())?;
                self.morsel
                    .source_ctx
                    .scan_metrics
                    .bytes_read
                    .fetch_add(pre_slice.data().len() as u64, Ordering::Relaxed);
                let (shared_data, local_data) = if has_shared {
                    (Some(data), None)
                } else {
                    (None, Some(data))
                };
                self.install_decoded_col_meta(
                    i,
                    idx,
                    dict,
                    fsst,
                    zdict.map(|b| Bytes::copy_from_slice(&b)),
                    None,
                    shared_data,
                    local_data,
                )?;
                continue;
            }
            let can_whole = allow_whole_coalesce
                && self.morsel.pushed_agg.is_none()
                && !is_layout_only
                && (self.morsel.page_range.is_none() || has_shared)
                && p.data_len <= (4 << 20);
            if let Some(contiguous_len) = check_coalesce_whole_col(p).filter(|_| can_whole) {
                meta_ranges.push((p.data_offset, contiguous_len));
                meta_slots.push((i, 4, None));
            } else {
                if !is_layout_only {
                    if let Some(d) = p.dict {
                        meta_ranges.push((d.offset, d.compressed_len as usize));
                        meta_slots.push((i, 1, Some(d)));
                    }
                    if let Some(f) = p.fsst {
                        meta_ranges.push((f.offset, f.compressed_len as usize));
                        meta_slots.push((i, 2, Some(f)));
                    }
                    if let Some(z) = p.zstd_dict {
                        meta_ranges.push((z.offset, z.compressed_len as usize));
                        meta_slots.push((i, 3, Some(z)));
                    }
                }
                meta_ranges.push((p.page_index.offset, p.page_index.compressed_len as usize));
                meta_slots.push((i, 0, Some(p.page_index)));
            }
            // The bitmap immediately follows `page_index`, contiguous with `[dict .. page_index]`
            // so a filtered scan fetches all three in one range read without bridging other
            // columns.
            if let Some(m) = wanted_page_dict_mask(&self.columns[i], i, &self.stages) {
                meta_ranges.push((m.offset, m.compressed_len as usize));
                meta_slots.push((i, PAGE_DICT_MASK_SLOT, Some(m)));
            }
        }
        Ok((meta_ranges, meta_slots))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Installs verified column metadata slices and optional shared/local prefetched data"
    )]
    fn install_decoded_col_meta(
        &mut self,
        col_i: usize,
        idx_bytes: Bytes,
        dict_bytes: Option<Bytes>,
        fsst_bytes: Option<Bytes>,
        zdict_bytes: Option<Bytes>,
        page_dict_masks: Option<Bytes>,
        shared_prefetched_data: Option<Bytes>,
        local_prefetched_data: Option<Bytes>,
    ) -> Result<(), IoError> {
        let field_dt = self.morsel.schema.field(col_i).data_type.clone();
        let (page_count, data_len, narrow_dec) = {
            let p = &self.columns[col_i].paged;
            (p.page_count, p.data_len, p.is_narrow_decimal(&field_dt))
        };
        let index = PageIndex::decode(&idx_bytes, page_count, data_len)?;
        self.register_page_layout(&index)?;
        use crate::decoded_cache::Cache;
        use crate::decoded_cache::Key;
        let m = &self.morsel;
        let context = (m.stripe_idx, m.needed_cols[col_i], &field_dt, narrow_dec);
        let dict = if let Some(bytes) = dict_bytes {
            let key = Key::new(&m.location, m.file.file_len, &bytes, ("goose", context));
            Some(match Cache::<Vector>::current().get(key) {
                Some(hit) => hit,
                None => {
                    let values = decode_dict_vector(&bytes, &field_dt, narrow_dec)?;
                    crate::decoded_cache::insert_dictionary(key, &values);
                    values
                }
            })
        } else {
            None
        };
        let fsst = if let Some(bytes) = fsst_bytes {
            let key = Key::new(&m.location, m.file.file_len, &bytes, context);
            let cache = Cache::<Arc<FsstTable>>::current();
            Some(match cache.get(key) {
                Some(hit) => hit,
                None => {
                    let table = Arc::new(FsstTable::deserialize(&bytes)?);
                    cache.insert(key, table.clone(), size_of::<FsstTable>());
                    table
                }
            })
        } else {
            None
        };
        let decomp = V2PageDecompressor::new(zdict_bytes.as_deref())?;
        let shared = Arc::new(SharedColMeta {
            index,
            dict,
            fsst,
            raw_zdict: zdict_bytes,
            narrow_decimal_i64: narrow_dec,
            prefetched_data: shared_prefetched_data,
            page_dict_masks,
        });
        if let Some(shared_stripe) = self.morsel.shared_meta.as_ref() {
            let mut guard = shared_stripe.cols.lock();
            if guard[col_i].is_none() {
                guard[col_i] = Some(Arc::clone(&shared));
            }
        }
        let prefetched_data = local_prefetched_data
            .or_else(|| shared.prefetched_data.clone())
            .or_else(|| {
                let slice = self.get_prefetched_slice(col_i)?;
                let dl = usize::try_from(data_len).ok()?;
                (dl <= slice.data().len()).then(|| slice.data().slice(0..dl))
            });
        self.col_metas[col_i] = Some(V2ColMeta {
            shared,
            decomp,
            prefetched_data,
            narrow_dict: None,
        });
        Ok(())
    }

    fn apply_fetched_col_metas(
        &mut self,
        target_cols: &[usize],
        slots: Vec<(usize, u8, Option<BlockSpan>)>,
        bytes_list: Vec<Bytes>,
    ) -> Result<(), IoError> {
        let col_count = self.columns.len();
        let mut raw_idx: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_dict: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_fsst: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_zdict: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_data: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_masks: Vec<Option<Bytes>> = vec![None; col_count];

        for ((col_i, kind, span), bytes) in slots.into_iter().zip(bytes_list) {
            if kind == PAGE_DICT_MASK_SLOT {
                raw_masks[col_i] = verified_page_dict_mask(span.as_ref(), bytes);
            } else if kind == 4 {
                let p = &self.columns[col_i].paged;
                let (data, idx, dict, fsst, zdict) = slice_coalesced_paged_col(p, &bytes)?;
                raw_data[col_i] = Some(data);
                raw_idx[col_i] = Some(idx);
                raw_dict[col_i] = dict;
                raw_fsst[col_i] = fsst;
                raw_zdict[col_i] = zdict;
            } else {
                span.as_ref().expect("metadata span").verify(&bytes)?;
                match kind {
                    0 => raw_idx[col_i] = Some(bytes),
                    1 => raw_dict[col_i] = Some(bytes),
                    2 => raw_fsst[col_i] = Some(bytes),
                    3 => raw_zdict[col_i] = Some(bytes),
                    _ => {}
                }
            }
        }
        let has_shared = self.morsel.shared_meta.is_some();
        for &i in target_cols {
            if self.col_metas[i].is_some() {
                continue;
            }
            if let Some(idx_b) = raw_idx[i].take() {
                let data_b = raw_data[i].take();
                self.install_decoded_col_meta(
                    i,
                    idx_b,
                    raw_dict[i].take(),
                    raw_fsst[i].take(),
                    raw_zdict[i].take(),
                    raw_masks[i].take(),
                    if has_shared { data_b.clone() } else { None },
                    if has_shared { None } else { data_b },
                )?;
            }
        }
        Ok(())
    }

    fn init_surviving_pages(&mut self) -> Result<(), IoError> {
        let page_count = self.page_row_starts.len();
        if page_count == 0 {
            self.active_pages.clear();
            return Ok(());
        }
        let (p_start, p_end) = match self.morsel.page_range {
            Some((s, e)) => (s.min(page_count), e.min(page_count)),
            None => (0, page_count),
        };
        self.p_start = p_start;
        self.p_end = p_end;
        if p_start >= p_end {
            self.active_pages.clear();
            return Ok(());
        }
        let assigned_pages = p_end - p_start;
        self.morsel
            .source_ctx
            .scan_metrics
            .total_pages
            .fetch_add(assigned_pages as u64, Ordering::Relaxed);

        self.pred_dict_masks = Vec::with_capacity(self.stages.len());
        self.pred_dict_pages = Vec::with_capacity(self.stages.len());
        for stage in &self.stages {
            let meta = self.col_metas[stage.local_col].as_ref();
            let dict_mask = match meta.and_then(|m| m.shared.dict.as_ref()) {
                Some(dv) => {
                    // `dv` may have been decoded as Int64 if `narrow_decimal_cols` or `pushed_agg`
                    // applied to a Decimal column; evaluate against the physical dictionary vector
                    // by decoding with the logical schema type whenever predicates target it.
                    if dv.data_type() != self.morsel.schema.field(stage.local_col).data_type {
                        None
                    } else {
                        precompute_dict_pred_mask(dv, &stage.preds)?
                    }
                }
                None => None,
            };
            let pages = match (
                meta,
                dict_mask.as_deref(),
                meta.and_then(|m| m.shared.page_dict_masks.as_deref()),
            ) {
                (Some(meta), Some(mask), Some(bitmap)) if predicates_reject_nulls(&stage.preds) => {
                    pages_with_selected_codes(bitmap, mask, meta.shared.index.pages.len())
                }
                _ => None,
            };
            self.pred_dict_masks.push(dict_mask);
            self.pred_dict_pages.push(pages);
        }

        let col_count = self.columns.len();
        let mut surviving = Vec::with_capacity(assigned_pages);
        for p_idx in p_start..p_end {
            if let Some(del_set) = &self.morsel.delete_positions {
                let (row_off, p_rows) = self.page_row_starts[p_idx];
                let f_start = self.morsel.stripe_row_offset + row_off as u64;
                let f_end = f_start + p_rows as u64;
                if del_set.range_cardinality(f_start..f_end) == p_rows as u64 {
                    continue;
                }
            }
            let mut pruned = false;
            for (entry_idx, stage) in self.stages.iter().enumerate() {
                if let Some(meta) = &self.col_metas[stage.local_col] {
                    let page = &meta.shared.index.pages[p_idx];
                    let no_selected_code = page.encoding == PageEncoding::DictBitPack
                        && self.pred_dict_pages[entry_idx]
                            .as_ref()
                            .is_some_and(|pages| !pages[p_idx]);
                    if no_selected_code
                        || page_pruned_by_predicates(
                            page,
                            &self.morsel.schema.field(stage.local_col).data_type,
                            &stage.preds,
                        )
                    {
                        pruned = true;
                        break;
                    }
                }
            }
            if !pruned {
                surviving.push((p_idx, None, vec![None; col_count]));
            }
        }
        let zm_pruned = (assigned_pages - surviving.len()) as u64;
        if zm_pruned > 0 {
            self.morsel
                .source_ctx
                .scan_metrics
                .pruned_pages
                .fetch_add(zm_pruned, Ordering::Relaxed);
        }
        self.active_pages = surviving;
        Ok(())
    }

    fn apply_deletes_to_active_pages(&mut self) {
        let Some(del_set) = self.morsel.delete_positions.clone() else {
            return;
        };
        let mut next = Vec::with_capacity(self.active_pages.len());
        for (p_idx, cur_sel, cols) in std::mem::take(&mut self.active_pages) {
            let (row_off, p_rows) = self.page_row_starts[p_idx];
            let f_start = self.morsel.stripe_row_offset + row_off as u64;
            let Some(del_sel) = build_delete_selectivity(p_rows, f_start, &del_set) else {
                next.push((p_idx, cur_sel, cols));
                continue;
            };
            if del_sel.active_count() == 0 {
                continue;
            }
            let combined = match cur_sel {
                None => del_sel,
                Some(existing) => {
                    let mut bits = MutableBitmap::with_capacity(p_rows);
                    for r in 0..p_rows {
                        bits.push(existing.is_selected(r) && del_sel.is_selected(r));
                    }
                    SelectivityVector::from_bitmap(bits.freeze())
                }
            };
            if combined.active_count() > 0 {
                next.push((p_idx, Some(combined), cols));
            }
        }
        self.active_pages = next;
    }

    fn decode_payload_page_for_col(
        &mut self,
        col_idx: usize,
        slot: usize,
        p_idx: usize,
        sparse_indices: Option<&[u32]>,
        scratch: &mut PageDecodeScratch,
        decomp_ctx: &mut V2StripeDecomp,
    ) -> Result<Vector, IoError> {
        let decode_field = self.decode_field_for(col_idx);
        let orig_nullable = self.morsel.schema.field(col_idx).nullable;
        let meta = self.col_metas[col_idx]
            .as_mut()
            .ok_or_else(|| IoError::internal("Missing Goose column page metadata"))?;
        if decode_field.data_type == DataType::Int64
            && meta.narrow_dict.is_none()
            && let Some(Vector::Flat(FlatVector::Decimal128 { values, nulls, .. })) =
                meta.shared.dict.as_ref()
        {
            let i64s: Vec<i64> = values.as_slice().iter().map(|&v| v as i64).collect();
            meta.narrow_dict = Some(Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&i64s),
                nulls: nulls.clone(),
            }));
        }
        let payload_dict: Option<&Vector> =
            if decode_field.data_type == DataType::Int64 && meta.narrow_dict.is_some() {
                meta.narrow_dict.as_ref()
            } else {
                meta.shared.dict.as_ref()
            };
        let entry = &meta.shared.index.pages[p_idx];
        let narrow_flag = meta.shared.narrow_decimal_i64
            && matches!(decode_field.data_type, DataType::Decimal(..));
        let vec = match &self.payload_raw[col_idx]
            .as_ref()
            .expect("loaded payload slots")[slot]
        {
            PayloadSlotData::Decompressed(raw) => {
                let vec = match sparse_indices {
                    Some(active_rows) => decode_v2_page_selected(
                        raw,
                        entry,
                        &decode_field,
                        narrow_flag,
                        payload_dict,
                        meta.shared.fsst.as_deref(),
                        active_rows,
                        scratch,
                    )?,
                    None => decode_v2_page(
                        raw,
                        entry,
                        &decode_field,
                        narrow_flag,
                        payload_dict,
                        meta.shared.fsst.as_deref(),
                        scratch,
                    )?,
                };
                reject_unexpected_nulls(&vec, orig_nullable)?;
                vec
            }
            PayloadSlotData::FullPage(bytes) => {
                if crc32fast::hash(bytes) != entry.crc32 {
                    exn::bail!(IoError::data_corruption("Invalid Goose page checksum"));
                }
                let vec = if entry.encoding == PageEncoding::SubBlocks {
                    let full = decode_v2_sub_blocks(
                        bytes,
                        entry,
                        &decode_field,
                        &mut meta.decomp,
                        decomp_ctx,
                        scratch,
                    )?;
                    match sparse_indices {
                        Some(active_rows) => full.take(active_rows),
                        None => full,
                    }
                } else if let Some(active_rows) = sparse_indices {
                    let raw = meta.decomp.decompress(
                        bytes,
                        entry.uncompressed_len as usize,
                        entry.codec,
                        decomp_ctx,
                    )?;
                    decode_v2_page_selected(
                        raw,
                        entry,
                        &decode_field,
                        narrow_flag,
                        payload_dict,
                        meta.shared.fsst.as_deref(),
                        active_rows,
                        scratch,
                    )?
                } else if entry.encoding == PageEncoding::Plain
                    && matches!(decode_field.data_type, DataType::Utf8 | DataType::Binary)
                    && entry.codec != PageCodec::None
                {
                    let owned = meta.decomp.decompress_owned(
                        bytes,
                        entry.uncompressed_len as usize,
                        entry.codec,
                        decomp_ctx,
                    )?;
                    decode_v2_plain_bytes_owned(
                        owned,
                        entry.num_rows as usize,
                        &decode_field.data_type,
                        scratch,
                    )?
                } else {
                    let raw = meta.decomp.decompress(
                        bytes,
                        entry.uncompressed_len as usize,
                        entry.codec,
                        decomp_ctx,
                    )?;
                    decode_v2_page(
                        raw,
                        entry,
                        &decode_field,
                        narrow_flag,
                        payload_dict,
                        meta.shared.fsst.as_deref(),
                        scratch,
                    )?
                };
                reject_unexpected_nulls(&vec, orig_nullable)?;
                vec
            }
            PayloadSlotData::SubBlocks(sb_bytes) => {
                let mut sb_iter = sb_bytes.iter().peekable();
                let mut parts = Vec::with_capacity(entry.sub_blocks.len());
                for (sb_idx, sb) in entry.sub_blocks.iter().enumerate() {
                    if let Some((_, bytes)) = sb_iter.next_if(|&&(idx, _)| idx == sb_idx) {
                        let part = decode_sub_block_raw(
                            bytes,
                            sb,
                            &decode_field,
                            &mut meta.decomp,
                            decomp_ctx,
                            scratch,
                        )?;
                        if !orig_nullable
                            && part.may_have_nulls()
                            && (0..sb.num_rows as usize).any(|r| part.is_null(r))
                        {
                            exn::bail!(IoError::data_corruption(
                                "Invalid null in a nonnullable Goose column"
                            ));
                        }
                        parts.push(part);
                    } else {
                        parts.push(Vector::Constant(ConstantVector::new(
                            ScalarValue::Null(decode_field.data_type.clone()),
                            sb.num_rows as usize,
                        )));
                    }
                }
                let combined = if parts.len() == 1 {
                    parts.pop().expect("single sub-block")
                } else {
                    let refs: Vec<&Vector> = parts.iter().collect();
                    Vector::concat(&decode_field.data_type, &refs).map_err(IoError::from_vector)?
                };
                if let Some(active_rows) = sparse_indices {
                    combined.take(active_rows)
                } else {
                    combined
                }
            }
        };
        Ok(vec)
    }
}

fn reject_unexpected_nulls(vec: &Vector, nullable: bool) -> Result<(), IoError> {
    if !nullable && vec.may_have_nulls() && (0..vec.len()).any(|r| vec.is_null(r)) {
        exn::bail!(IoError::data_corruption(
            "Invalid null in a nonnullable Goose column"
        ));
    }
    Ok(())
}

impl MorselBatchCursor for GooseMorselCursor {
    fn poll_next_batch(&mut self) -> Result<MorselPoll, IoError> {
        loop {
            match &mut self.phase {
                GooseCursorPhase::Done => {
                    self.lease.release_now();
                    return Ok(MorselPoll::Done);
                }
                GooseCursorPhase::EmitEmptyPushedAgg => {
                    let plan = self
                        .morsel
                        .pushed_agg
                        .as_ref()
                        .expect("pushed aggregate plan");
                    let batch = build_empty_pushed_agg_batch(plan)?;
                    self.phase = GooseCursorPhase::Done;
                    self.lease.release_now();
                    return Ok(MorselPoll::Batch(batch));
                }
                GooseCursorPhase::WaitPrefetch => {
                    if let Some(ticket) = self.morsel.prefetch() {
                        match ticket.poll_chunks()? {
                            PollAsyncSlot::Pending { signal, observed } => {
                                return Ok(MorselPoll::PendingIo { signal, observed });
                            }
                            PollAsyncSlot::Ready(chunks) => {
                                self.remote_prefetched = chunks;
                            }
                        }
                    }
                    self.phase = GooseCursorPhase::LoadInitialMetas {
                        initial_cols: Vec::new(),
                        meta_slots: Vec::new(),
                        pending: None,
                    };
                }
                GooseCursorPhase::LoadInitialMetas { .. } => {
                    let GooseCursorPhase::LoadInitialMetas {
                        mut initial_cols,
                        mut meta_slots,
                        mut pending,
                    } = std::mem::replace(&mut self.phase, GooseCursorPhase::Done)
                    else {
                        unreachable!()
                    };

                    let is_unfiltered = self.stages.is_empty();
                    let ranges = if pending.is_none() && initial_cols.is_empty() {
                        let col_count = self.columns.len();
                        let mut dummy_index_only = false;
                        if is_unfiltered {
                            for (i, &needed) in
                                self.output_needed_set.iter().enumerate().take(col_count)
                            {
                                if needed {
                                    initial_cols.push(i);
                                }
                            }
                            if initial_cols.is_empty() && col_count > 0 {
                                initial_cols.push(0);
                                dummy_index_only = true;
                            }
                        } else {
                            for st in &self.stages {
                                if !initial_cols.contains(&st.local_col) {
                                    initial_cols.push(st.local_col);
                                }
                            }
                            for i in 0..col_count {
                                if self.output_needed_set[i]
                                    && self.get_prefetched_slice(i).is_some()
                                    && !initial_cols.contains(&i)
                                {
                                    initial_cols.push(i);
                                }
                            }
                            if initial_cols.is_empty() && col_count > 0 {
                                initial_cols.push(0);
                                dummy_index_only = true;
                            }
                        }
                        let (r, s) = self.plan_missing_col_metas(
                            &initial_cols,
                            is_unfiltered && !dummy_index_only,
                        )?;
                        meta_slots = s;
                        r
                    } else {
                        Vec::new()
                    };

                    match self.fetch_ranges(&ranges, false, &mut pending)? {
                        FetchStep::Pending { signal, observed } => {
                            self.phase = GooseCursorPhase::LoadInitialMetas {
                                initial_cols,
                                meta_slots,
                                pending,
                            };
                            return Ok(MorselPoll::PendingIo { signal, observed });
                        }
                        FetchStep::Ready(bytes_list) => {
                            if !meta_slots.is_empty() {
                                self.apply_fetched_col_metas(
                                    &initial_cols,
                                    meta_slots,
                                    bytes_list,
                                )?;
                            }
                            self.init_surviving_pages()?;
                            if self.active_pages.is_empty() {
                                self.phase = if self.morsel.pushed_agg.is_some() {
                                    GooseCursorPhase::EmitEmptyPushedAgg
                                } else {
                                    GooseCursorPhase::Done
                                };
                            } else if is_unfiltered {
                                self.phase = GooseCursorPhase::LoadPayloadMetas {
                                    payload_cols: Vec::new(),
                                    meta_slots: Vec::new(),
                                    pending: None,
                                };
                            } else {
                                self.phase = GooseCursorPhase::FilterStage {
                                    stage_pos: 0,
                                    read_page_indices: Vec::new(),
                                    dict_mask: None,
                                    stage_started: None,
                                    pending: None,
                                };
                            }
                        }
                    }
                }
                GooseCursorPhase::FilterStage { .. } => {
                    let GooseCursorPhase::FilterStage {
                        stage_pos,
                        mut read_page_indices,
                        mut dict_mask,
                        mut stage_started,
                        mut pending,
                    } = std::mem::replace(&mut self.phase, GooseCursorPhase::Done)
                    else {
                        unreachable!()
                    };

                    if stage_pos >= self.stages.len() {
                        self.phase = GooseCursorPhase::LoadPayloadMetas {
                            payload_cols: Vec::new(),
                            meta_slots: Vec::new(),
                            pending: None,
                        };
                        continue;
                    }
                    if self.active_pages.is_empty() {
                        self.phase = if self.morsel.pushed_agg.is_some() {
                            GooseCursorPhase::EmitEmptyPushedAgg
                        } else {
                            GooseCursorPhase::Done
                        };
                        continue;
                    }

                    let col_idx = self.stages[stage_pos].local_col;
                    let orig_col = self.stages[stage_pos].orig_col;
                    let is_advisory = self.stages[stage_pos].is_unprojected_advisory;
                    if pending.is_none()
                        && is_advisory
                        && self
                            .morsel
                            .filter_feedback
                            .as_deref()
                            .is_some_and(|fb| fb.should_skip_advisory(orig_col))
                    {
                        self.phase = GooseCursorPhase::FilterStage {
                            stage_pos: stage_pos + 1,
                            read_page_indices: Vec::new(),
                            dict_mask: None,
                            stage_started: None,
                            pending: None,
                        };
                        continue;
                    }

                    let ranges = if pending.is_none() {
                        stage_started = Some(Instant::now());
                        self.evaluated_col[col_idx] = true;
                        dict_mask = self.pred_dict_masks[stage_pos].take();
                        if dict_mask.as_deref().is_some_and(|m| !m.iter().any(|&b| b)) {
                            let meta = self.col_metas[col_idx]
                                .as_ref()
                                .ok_or_else(|| IoError::internal("Missing filter column meta"))?;
                            let pages = &meta.shared.index.pages;
                            let before = self.active_pages.len();
                            self.active_pages.retain(|(p_idx, _, _)| {
                                let entry = &pages[*p_idx];
                                entry.encoding != PageEncoding::DictBitPack
                                    && entry.null_count < entry.num_rows
                            });
                            self.morsel.source_ctx.scan_metrics.pruned_pages.fetch_add(
                                (before - self.active_pages.len()) as u64,
                                Ordering::Relaxed,
                            );
                            if self.active_pages.is_empty() {
                                self.phase = if self.morsel.pushed_agg.is_some() {
                                    GooseCursorPhase::EmitEmptyPushedAgg
                                } else {
                                    GooseCursorPhase::Done
                                };
                                continue;
                            }
                        }
                        self.charge_col(col_idx)?;
                        let meta = self.col_metas[col_idx]
                            .as_ref()
                            .ok_or_else(|| IoError::internal("Missing filter column meta"))?;
                        let pure_filter_col = !self.output_needed_set[col_idx];
                        let col_dt = &self.morsel.schema.field(col_idx).data_type;
                        let stage_preds = &self.stages[stage_pos].preds;
                        read_page_indices = self
                            .active_pages
                            .iter()
                            .map(|(p, _, _)| *p)
                            .filter(|&p_idx| {
                                !(pure_filter_col
                                    && page_always_true_in_index(
                                        &meta.shared.index,
                                        p_idx,
                                        col_dt,
                                        stage_preds,
                                    ))
                            })
                            .collect();
                        if meta.prefetched_data.is_some() {
                            Vec::new()
                        } else {
                            let data_off = self.columns[col_idx].paged.data_offset;
                            read_page_indices
                                .iter()
                                .map(|&p_idx| {
                                    let e = &meta.shared.index.pages[p_idx];
                                    (
                                        data_off + u64::from(e.rel_offset),
                                        e.compressed_len as usize,
                                    )
                                })
                                .collect()
                        }
                    } else {
                        Vec::new()
                    };

                    let split_morsel = self.morsel.page_range.is_some();
                    match self.fetch_ranges(&ranges, split_morsel, &mut pending)? {
                        FetchStep::Pending { signal, observed } => {
                            self.phase = GooseCursorPhase::FilterStage {
                                stage_pos,
                                read_page_indices,
                                dict_mask,
                                stage_started,
                                pending,
                            };
                            return Ok(MorselPoll::PendingIo { signal, observed });
                        }
                        FetchStep::Ready(fetched_bytes) => {
                            let page_bytes: Vec<Bytes> = {
                                let meta = self.col_metas[col_idx]
                                    .as_ref()
                                    .expect("filter column meta");
                                if let Some(pre) = &meta.prefetched_data {
                                    read_page_indices
                                        .iter()
                                        .map(|&p_idx| {
                                            let e = &meta.shared.index.pages[p_idx];
                                            let s = e.rel_offset as usize;
                                            pre.slice(s..s + e.compressed_len as usize)
                                        })
                                        .collect()
                                } else {
                                    fetched_bytes
                                }
                            };

                            let mut pooled = self
                                .morsel
                                .source_ctx
                                .scratch_pool
                                .lock()
                                .pop()
                                .unwrap_or_else(|| {
                                    (PageDecodeScratch::new(), V2StripeDecomp::new())
                                });

                            let field = self.morsel.schema.field(col_idx).clone();
                            let need_out = self.output_needed_set[col_idx]
                                && self.morsel.pushed_agg.is_none()
                                && !self
                                    .morsel
                                    .narrow_decimal_cols
                                    .get(col_idx)
                                    .copied()
                                    .unwrap_or(false);
                            // The payload phase decodes a narrow-decimal or pushed-aggregate
                            // input on the final surviving rows only, from the pages kept here.
                            let retain = self.output_needed_set[col_idx] && !need_out;
                            if !need_out {
                                self.evaluated_col[col_idx] = false;
                            }
                            let mut retained = Vec::new();
                            let preds = self.stages[stage_pos].preds.clone();
                            let active = std::mem::take(&mut self.active_pages);
                            let mut next_active = Vec::with_capacity(active.len());
                            let mut rows_in = 0u64;
                            let mut rows_out = 0u64;

                            {
                                let meta = self.col_metas[col_idx]
                                    .as_mut()
                                    .expect("filter column meta");
                                let mut read_iter =
                                    read_page_indices.iter().copied().zip(page_bytes);
                                let mut next_read = read_iter.next();
                                for (p_idx, cur_sel, mut decoded_cols) in active {
                                    let entry = &meta.shared.index.pages[p_idx];
                                    let p_in = cur_sel
                                        .as_ref()
                                        .map_or(entry.num_rows as usize, |s| s.active_count());
                                    rows_in += p_in as u64;
                                    let Some((_, bytes)) =
                                        next_read.take_if(|(rp, _)| *rp == p_idx)
                                    else {
                                        // Certified Always-True page on an unprojected filter
                                        // column: zero I/O,
                                        // zero CRC/decompress, zero decode!
                                        rows_out += p_in as u64;
                                        next_active.push((p_idx, cur_sel, decoded_cols));
                                        continue;
                                    };
                                    next_read = read_iter.next();
                                    if crc32fast::hash(&bytes) != entry.crc32 {
                                        self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                                        exn::bail!(IoError::data_corruption(
                                            "Invalid Goose page checksum"
                                        ));
                                    }
                                    let (sel, opt_vec) = if entry.encoding
                                        == PageEncoding::SubBlocks
                                    {
                                        let vec = decode_v2_sub_blocks(
                                            &bytes,
                                            entry,
                                            &field,
                                            &mut meta.decomp,
                                            &mut pooled.1,
                                            &mut pooled.0,
                                        )?;
                                        let sel =
                                            eval_early_predicates(&preds, &vec, cur_sel.as_ref())?;
                                        if retain && sel.active_count() > 0 {
                                            retained.push((
                                                p_idx,
                                                PayloadSlotData::FullPage(bytes.clone()),
                                            ));
                                        }
                                        let keep = need_out && sel.active_count() > 0;
                                        (sel, keep.then_some(vec))
                                    } else {
                                        let raw = meta.decomp.decompress(
                                            &bytes,
                                            entry.uncompressed_len as usize,
                                            entry.codec,
                                            &mut pooled.1,
                                        )?;
                                        let eff_dict = meta
                                            .shared
                                            .dict
                                            .as_ref()
                                            .filter(|dv| dv.data_type() == field.data_type);
                                        let (sel, opt_vec) = eval_v2_page_predicates(
                                            raw,
                                            entry,
                                            &field,
                                            meta.shared.narrow_decimal_i64,
                                            eff_dict,
                                            dict_mask.as_deref(),
                                            meta.shared.fsst.as_deref(),
                                            &preds,
                                            cur_sel.as_ref(),
                                            need_out,
                                            &mut pooled.0,
                                        )?;
                                        if retain && sel.active_count() > 0 {
                                            let kept = if entry.codec == PageCodec::None {
                                                bytes.clone()
                                            } else {
                                                Bytes::copy_from_slice(raw)
                                            };
                                            retained
                                                .push((p_idx, PayloadSlotData::Decompressed(kept)));
                                        }
                                        (sel, opt_vec)
                                    };
                                    let p_out = sel.active_count();
                                    rows_out += p_out as u64;
                                    if p_out > 0 {
                                        if let Some(v) = opt_vec {
                                            if !field.nullable
                                                && v.may_have_nulls()
                                                && (0..entry.num_rows as usize)
                                                    .any(|r| v.is_null(r))
                                            {
                                                self.morsel
                                                    .source_ctx
                                                    .scratch_pool
                                                    .lock()
                                                    .push(pooled);
                                                exn::bail!(IoError::data_corruption(
                                                    "Invalid null in a nonnullable Goose column"
                                                ));
                                            }
                                            decoded_cols[col_idx] = Some(v);
                                        }
                                        next_active.push((p_idx, Some(sel), decoded_cols));
                                    }
                                }
                            }
                            self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                            self.retained_pages[col_idx] = retain.then_some(retained);
                            if let (Some(fb), Some(t0)) =
                                (self.morsel.filter_feedback.as_deref(), stage_started)
                            {
                                fb.record(
                                    orig_col,
                                    rows_in,
                                    rows_out,
                                    t0.elapsed().as_nanos() as u64,
                                    is_advisory,
                                );
                            }
                            self.active_pages = next_active;
                            self.phase = GooseCursorPhase::FilterStage {
                                stage_pos: stage_pos + 1,
                                read_page_indices: Vec::new(),
                                dict_mask: None,
                                stage_started: None,
                                pending: None,
                            };
                        }
                    }
                }
                GooseCursorPhase::LoadPayloadMetas { .. } => {
                    let GooseCursorPhase::LoadPayloadMetas {
                        mut payload_cols,
                        mut meta_slots,
                        mut pending,
                    } = std::mem::replace(&mut self.phase, GooseCursorPhase::Done)
                    else {
                        unreachable!()
                    };

                    let ranges = if pending.is_none() && payload_cols.is_empty() {
                        self.apply_deletes_to_active_pages();
                        if self.active_pages.is_empty() {
                            self.phase = if self.morsel.pushed_agg.is_some() {
                                GooseCursorPhase::EmitEmptyPushedAgg
                            } else {
                                GooseCursorPhase::Done
                            };
                            continue;
                        }
                        for i in 0..self.columns.len() {
                            if self.output_needed_set[i] && !self.evaluated_col[i] {
                                payload_cols.push(i);
                            }
                        }
                        let page_count = self.page_row_starts.len().max(1);
                        let coalesce_whole = self.morsel.page_range.is_none()
                            && self.active_pages.len().saturating_mul(2) >= page_count;
                        let (r, s) = self.plan_missing_col_metas(&payload_cols, coalesce_whole)?;
                        meta_slots = s;
                        r
                    } else {
                        Vec::new()
                    };

                    match self.fetch_ranges(&ranges, false, &mut pending)? {
                        FetchStep::Pending { signal, observed } => {
                            self.phase = GooseCursorPhase::LoadPayloadMetas {
                                payload_cols,
                                meta_slots,
                                pending,
                            };
                            return Ok(MorselPoll::PendingIo { signal, observed });
                        }
                        FetchStep::Ready(bytes_list) => {
                            if !meta_slots.is_empty() {
                                self.apply_fetched_col_metas(
                                    &payload_cols,
                                    meta_slots,
                                    bytes_list,
                                )?;
                            }
                            for &col_idx in &payload_cols {
                                self.charge_col(col_idx)?;
                            }
                            self.phase = GooseCursorPhase::LoadPayloadData {
                                payload_cols,
                                range_targets: Vec::new(),
                                pending: None,
                            };
                        }
                    }
                }
                GooseCursorPhase::LoadPayloadData { .. } => {
                    let GooseCursorPhase::LoadPayloadData {
                        payload_cols,
                        mut range_targets,
                        mut pending,
                    } = std::mem::replace(&mut self.phase, GooseCursorPhase::Done)
                    else {
                        unreachable!()
                    };

                    let ranges = if pending.is_none() {
                        let mut all_p_ranges: Vec<(u64, usize)> = Vec::new();
                        for &col_idx in &payload_cols {
                            if let Some(slots) = self.retained_pages[col_idx]
                                .take()
                                .and_then(|kept| take_retained_slots(kept, &self.active_pages))
                            {
                                self.payload_raw[col_idx] = Some(slots);
                                continue;
                            }
                            if let Some(meta) = &self.col_metas[col_idx] {
                                if let Some(pre) = &meta.prefetched_data {
                                    let slices: Vec<PayloadSlotData> = self
                                        .active_pages
                                        .iter()
                                        .map(|(p_idx, _, _)| {
                                            let e = &meta.shared.index.pages[*p_idx];
                                            let s = e.rel_offset as usize;
                                            PayloadSlotData::FullPage(
                                                pre.slice(s..s + e.compressed_len as usize),
                                            )
                                        })
                                        .collect();
                                    self.payload_raw[col_idx] = Some(slices);
                                } else {
                                    let paged_meta = &self.columns[col_idx].paged;
                                    let mut slots = Vec::with_capacity(self.active_pages.len());
                                    for (slot, (p_idx, sel, _)) in
                                        self.active_pages.iter().enumerate()
                                    {
                                        let e = &meta.shared.index.pages[*p_idx];
                                        if sel.is_none()
                                            && self.morsel.pushed_agg.as_ref().is_some_and(|plan| {
                                                !aggregate::needs_payload(plan, col_idx, e)
                                            })
                                        {
                                            slots.push(PayloadSlotData::FullPage(Bytes::new()));
                                            continue;
                                        }
                                        let use_selective_sb = e.encoding
                                            == PageEncoding::SubBlocks
                                            && sel.as_ref().is_some_and(|s| {
                                                s.active_count() < e.num_rows as usize
                                            });
                                        if use_selective_sb {
                                            let s = sel.as_ref().expect("selective sub-blocks");
                                            let mut sb_row_start = 0usize;
                                            for (sb_idx, sb) in e.sub_blocks.iter().enumerate() {
                                                let sb_rows = sb.num_rows as usize;
                                                let any_hit = (sb_row_start
                                                    ..sb_row_start + sb_rows)
                                                    .any(|r| s.is_selected(r));
                                                if any_hit {
                                                    all_p_ranges.push((
                                                        paged_meta.data_offset
                                                            + u64::from(e.rel_offset)
                                                            + u64::from(sb.rel_offset),
                                                        sb.compressed_len as usize,
                                                    ));
                                                    range_targets.push((
                                                        col_idx,
                                                        slot,
                                                        Some(sb_idx),
                                                    ));
                                                }
                                                sb_row_start += sb_rows;
                                            }
                                            slots.push(PayloadSlotData::SubBlocks(Vec::new()));
                                        } else {
                                            all_p_ranges.push((
                                                paged_meta.data_offset + u64::from(e.rel_offset),
                                                e.compressed_len as usize,
                                            ));
                                            range_targets.push((col_idx, slot, None));
                                            slots.push(PayloadSlotData::FullPage(Bytes::new()));
                                        }
                                    }
                                    self.payload_raw[col_idx] = Some(slots);
                                }
                            }
                        }
                        all_p_ranges
                    } else {
                        Vec::new()
                    };

                    let split_morsel = self.morsel.page_range.is_some();
                    match self.fetch_ranges(&ranges, split_morsel, &mut pending)? {
                        FetchStep::Pending { signal, observed } => {
                            self.phase = GooseCursorPhase::LoadPayloadData {
                                payload_cols,
                                range_targets,
                                pending,
                            };
                            return Ok(MorselPoll::PendingIo { signal, observed });
                        }
                        FetchStep::Ready(all_bytes) => {
                            for ((col_idx, slot, sb_opt), bytes) in
                                range_targets.into_iter().zip(all_bytes)
                            {
                                let slots =
                                    self.payload_raw[col_idx].as_mut().expect("payload slots");
                                match (&mut slots[slot], sb_opt) {
                                    (PayloadSlotData::FullPage(dst), None) => *dst = bytes,
                                    (PayloadSlotData::SubBlocks(vec), Some(sb_idx)) => {
                                        vec.push((sb_idx, bytes));
                                    }
                                    _ => unreachable!("mismatched payload slot kind"),
                                }
                            }
                            self.phase = if self.morsel.pushed_agg.is_some() {
                                GooseCursorPhase::EmitPushedAgg { payload_cols }
                            } else {
                                GooseCursorPhase::EmitPages {
                                    payload_cols,
                                    slot_cursor: 0,
                                }
                            };
                        }
                    }
                }
                GooseCursorPhase::EmitPushedAgg { .. } => {
                    let GooseCursorPhase::EmitPushedAgg { payload_cols } =
                        std::mem::replace(&mut self.phase, GooseCursorPhase::Done)
                    else {
                        unreachable!()
                    };
                    let batch = self.compute_pushed_agg_batch(&payload_cols)?;
                    self.lease.release_now();
                    return Ok(MorselPoll::Batch(batch));
                }
                GooseCursorPhase::EmitSlice { .. } => {
                    let GooseCursorPhase::EmitSlice {
                        payload_cols,
                        next_slot_cursor,
                        batch,
                        offset,
                    } = std::mem::replace(&mut self.phase, GooseCursorPhase::Done)
                    else {
                        unreachable!()
                    };
                    let rem = batch.num_rows.saturating_sub(offset);
                    if rem == 0 {
                        self.phase = GooseCursorPhase::EmitPages {
                            payload_cols,
                            slot_cursor: next_slot_cursor,
                        };
                        continue;
                    }
                    let take = rem.min(self.b_size);
                    let out = batch.slice(offset, take);
                    if offset + take < batch.num_rows {
                        self.phase = GooseCursorPhase::EmitSlice {
                            payload_cols,
                            next_slot_cursor,
                            batch,
                            offset: offset + take,
                        };
                    } else {
                        self.phase = GooseCursorPhase::EmitPages {
                            payload_cols,
                            slot_cursor: next_slot_cursor,
                        };
                    }
                    if out.active_rows() > 0 {
                        return Ok(MorselPoll::Batch(out));
                    }
                }
                GooseCursorPhase::EmitPages { .. } => {
                    let GooseCursorPhase::EmitPages {
                        payload_cols,
                        mut slot_cursor,
                    } = std::mem::replace(&mut self.phase, GooseCursorPhase::Done)
                    else {
                        unreachable!()
                    };

                    if slot_cursor >= self.active_pages.len() {
                        self.lease.release_now();
                        return Ok(MorselPoll::Done);
                    }

                    let target_batch_rows = self.b_size.clamp(1, READ_BATCH_ROWS);
                    let mut pending_batches: Vec<RowVector> = Vec::new();
                    let mut pending_rows = 0usize;
                    let mut direct_after_pending: Option<RowVector> = None;

                    let mut pooled = self
                        .morsel
                        .source_ctx
                        .scratch_pool
                        .lock()
                        .pop()
                        .unwrap_or_else(|| (PageDecodeScratch::new(), V2StripeDecomp::new()));

                    while slot_cursor < self.active_pages.len() {
                        let slot = slot_cursor;
                        slot_cursor += 1;
                        let p_idx = self.active_pages[slot].0;
                        let sel = self.active_pages[slot].1.take();
                        let mut decoded_cols = std::mem::take(&mut self.active_pages[slot].2);
                        let (_, p_rows) = self.page_row_starts[p_idx];
                        if sel.as_ref().is_some_and(|s| s.active_count() == 0) {
                            continue;
                        }
                        let sparse_indices: Option<Vec<u32>> = sel.as_ref().and_then(|s| {
                            let active = s.active_count();
                            (active < p_rows && active.saturating_mul(4) < p_rows)
                                .then(|| s.to_indices())
                        });
                        for &col_idx in &payload_cols {
                            let res = self.decode_payload_page_for_col(
                                col_idx,
                                slot,
                                p_idx,
                                sparse_indices.as_deref(),
                                &mut pooled.0,
                                &mut pooled.1,
                            );
                            match res {
                                Ok(v) => decoded_cols[col_idx] = Some(v),
                                Err(err) => {
                                    self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                                    return Err(err);
                                }
                            }
                        }

                        let (page_batch, emit_direct) = if let Some(active_rows) =
                            sparse_indices.as_deref()
                        {
                            let cols = self
                                .morsel
                                .projection
                                .iter()
                                .map(|&i| {
                                    let col = decoded_cols[i].as_ref().expect("decoded column");
                                    if self.evaluated_col[i] {
                                        col.take(active_rows)
                                    } else {
                                        col.clone()
                                    }
                                })
                                .collect();
                            let dense = RowVector::new_with_rows(
                                Arc::clone(&self.morsel.output_schema),
                                cols,
                                active_rows.len(),
                            )
                            .map_err(IoError::from_vector);
                            match dense {
                                Ok(b) => (b, false),
                                Err(e) => {
                                    self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                                    return Err(e);
                                }
                            }
                        } else {
                            let cols = self
                                .morsel
                                .projection
                                .iter()
                                .map(|&i| decoded_cols[i].as_ref().expect("decoded column").clone())
                                .collect();
                            let res = RowVector::new_with_rows(
                                Arc::clone(&self.morsel.output_schema),
                                cols,
                                p_rows,
                            )
                            .map_err(IoError::from_vector);
                            let mut batch = match res {
                                Ok(b) => b,
                                Err(e) => {
                                    self.morsel.source_ctx.scratch_pool.lock().push(pooled);
                                    return Err(e);
                                }
                            };
                            let mut direct = false;
                            if let Some(s) = sel
                                && s.active_count() < p_rows
                            {
                                batch = batch.with_selection(s);
                                direct = true;
                            }
                            (batch, direct)
                        };

                        if page_batch.active_rows() == 0 {
                            continue;
                        }
                        if emit_direct
                            || (pending_batches.is_empty()
                                && page_batch.num_rows >= target_batch_rows)
                        {
                            if pending_batches.is_empty() {
                                pending_batches.push(page_batch);
                            } else {
                                direct_after_pending = Some(page_batch);
                            }
                            break;
                        }
                        pending_rows += page_batch.num_rows;
                        pending_batches.push(page_batch);
                        if pending_rows >= target_batch_rows {
                            break;
                        }
                    }

                    self.morsel.source_ctx.scratch_pool.lock().push(pooled);

                    if pending_batches.is_empty() {
                        self.lease.release_now();
                        return Ok(MorselPoll::Done);
                    }

                    let combined = if pending_batches.len() == 1 {
                        pending_batches.pop().expect("single batch")
                    } else {
                        self.concat_projected_batches(&pending_batches)?
                    };

                    if let Some(direct_batch) = direct_after_pending {
                        // Re-stage `direct_batch` by backing up one slot if `combined` fits one
                        // emit, or slice `combined` first; simpler: concat `direct_batch` is not
                        // allowed because it has `selection`, so push it back into `active_pages`?
                        // Even cleaner: store `direct_batch` by emitting `combined` now and setting
                        // `EmitSlice` on `direct_batch`!
                        if combined.num_rows <= self.b_size {
                            self.phase = GooseCursorPhase::EmitSlice {
                                payload_cols,
                                next_slot_cursor: slot_cursor,
                                batch: direct_batch,
                                offset: 0,
                            };
                            return Ok(MorselPoll::Batch(combined));
                        }
                        // Rare case where `combined` > `b_size` AND `direct_batch` followed:
                        let compacted_all = self.concat_projected_batches(&[
                            combined.compact(),
                            direct_batch.compact(),
                        ])?;
                        let first = compacted_all.slice(0, self.b_size);
                        self.phase = GooseCursorPhase::EmitSlice {
                            payload_cols,
                            next_slot_cursor: slot_cursor,
                            batch: compacted_all,
                            offset: self.b_size,
                        };
                        return Ok(MorselPoll::Batch(first));
                    }

                    if combined.num_rows <= self.b_size {
                        self.phase = GooseCursorPhase::EmitPages {
                            payload_cols,
                            slot_cursor,
                        };
                        return Ok(MorselPoll::Batch(combined));
                    }
                    let first = combined.slice(0, self.b_size);
                    self.phase = GooseCursorPhase::EmitSlice {
                        payload_cols,
                        next_slot_cursor: slot_cursor,
                        batch: combined,
                        offset: self.b_size,
                    };
                    return Ok(MorselPoll::Batch(first));
                }
            }
        }
    }
}
