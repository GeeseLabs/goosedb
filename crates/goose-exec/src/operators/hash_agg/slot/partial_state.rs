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

//! Partial-state column layout of each aggregate and direct finalization of
//! partial states that already represent unique groups.

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::AggSpec;
use super::DecimalAverage;
use super::finish_signed_sum;
use super::signed_sum_from_parts;
use crate::error::ExecError;
use crate::operators::hash_agg::numeric::WideDecimal;

impl AggSpec {
    /// Number of flat state columns produced in `HashAggMode::Partial` for this spec.
    pub fn partial_col_count(&self) -> usize {
        if !self.order_by.is_empty() {
            return 1;
        }
        match self.func {
            AggFunc::Sum if self.wide_decimal_sum => 3,
            AggFunc::Sum if self.has_signed_sum_state() => 2,
            AggFunc::Avg
                if matches!(self.input_type, DataType::Decimal(..)) || self.has_int_avg_state() =>
            {
                3
            }
            AggFunc::Avg => 2,
            AggFunc::StddevSamp => 3,
            AggFunc::StddevSampCentered if self.has_int_centered_stddev_state() => 4,
            _ => self.func.partial_width(),
        }
    }

    /// Masks each partial-state column of a conditional `SUM` or `COUNT` before `Final` merging.
    pub fn mask_partial_exprs(
        &self,
        pred: &Expr,
        state_fields: &[Field],
        null_else: bool,
        population: Option<&Field>,
    ) -> exn::Result<Vec<Expr>, ExecError> {
        state_fields
            .iter()
            .enumerate()
            .map(|(j, state)| {
                let ty = &state.data_type;
                let alt = match population {
                    Some(pop) => goose_ir::col_ref(pop),
                    None if self.func == AggFunc::Sum && self.wide_decimal_sum => {
                        let n = i64::from(!null_else && j == 0);
                        Expr::Literal(ScalarValue::Int64(n).cast_to(ty).map_err(ExecError::from)?)
                    }
                    None if null_else && self.func != AggFunc::Count => {
                        Expr::Literal(ScalarValue::Null(ty.clone()))
                    }
                    None => {
                        Expr::Literal(ScalarValue::Int64(0).cast_to(ty).map_err(ExecError::from)?)
                    }
                };
                Ok(Expr::Case {
                    operand: None,
                    when_then: vec![(pred.clone(), goose_ir::col_ref(state))],
                    else_expr: Some(Box::new(alt)),
                    data_type: ty.clone(),
                })
            })
            .collect()
    }

    pub fn partial_fields(&self, idx: usize) -> Vec<Field> {
        if !self.order_by.is_empty() {
            return vec![Field::new(
                format!("__ordered_agg_{idx}"),
                DataType::Binary,
                false,
            )];
        }
        match self.func {
            AggFunc::Sum if self.wide_decimal_sum => {
                let DataType::Decimal(_, scale) = self.output_type else {
                    unreachable!()
                };
                // The leading count distinguishes this state from a single nullable decimal SUM.
                vec![
                    Field::new(format!("__sum_count_{idx}"), DataType::Int64, false),
                    Field::new(
                        format!("__sum_low_{idx}"),
                        DataType::Decimal(38, scale),
                        false,
                    ),
                    Field::new(format!("__sum_high_{idx}"), DataType::Decimal(38, 0), false),
                ]
            }
            AggFunc::Sum if self.has_signed_sum_state() => vec![
                Field::new(format!("__sum_lo_{idx}"), DataType::Int64, true),
                Field::new(format!("__sum_hi_{idx}"), DataType::Int64, true),
            ],
            AggFunc::StddevSampCentered if self.has_int_centered_stddev_state() => vec![
                Field::new(format!("__stddev_n_{idx}"), DataType::Int64, false),
                Field::new(format!("__stddev_org_{idx}"), DataType::Int64, false),
                Field::new(format!("__stddev_mean_{idx}"), DataType::Float64, false),
                Field::new(format!("__stddev_m2_{idx}"), DataType::Float64, false),
            ],
            f if f.uses_moments() => vec![Field::new(self.name.clone(), DataType::Binary, false)],
            AggFunc::StddevSamp => vec![
                Field::new(format!("__stddev_n_{idx}"), DataType::Int64, false),
                Field::new(format!("__stddev_mean_{idx}"), DataType::Float64, false),
                Field::new(format!("__stddev_m2_{idx}"), DataType::Float64, false),
            ],
            AggFunc::Avg if matches!(self.input_type, DataType::Decimal(..)) => {
                let DataType::Decimal(_, scale) = self.input_type else {
                    unreachable!()
                };
                vec![
                    Field::new(
                        format!("__avg_low_{idx}"),
                        DataType::Decimal(38, scale),
                        false,
                    ),
                    Field::new(format!("__avg_high_{idx}"), DataType::Decimal(38, 0), false),
                    Field::new(format!("__avg_cnt_{idx}"), DataType::Int64, false),
                ]
            }
            AggFunc::Avg if self.has_int_avg_state() => vec![
                Field::new(format!("__avg_lo_{idx}"), DataType::Int64, false),
                Field::new(format!("__avg_hi_{idx}"), DataType::Int64, false),
                Field::new(format!("__avg_cnt_{idx}"), DataType::Int64, false),
            ],
            AggFunc::Avg => vec![
                Field::new(format!("__avg_sum_{idx}"), DataType::Float64, true),
                Field::new(format!("__avg_cnt_{idx}"), DataType::Int64, false),
            ],
            AggFunc::ArgMax | AggFunc::ArgMin => vec![
                Field::new(self.name.clone(), self.output_type.clone(), true),
                Field::new(format!("__agg_order_{idx}"), self.extra_type.clone(), true),
            ],
            AggFunc::StringAgg => vec![
                Field::new(self.name.clone(), DataType::Utf8, true),
                Field::new(format!("__agg_sep_{idx}"), DataType::Utf8, true),
            ],
            AggFunc::ApproxCountDistinct => {
                vec![Field::new(self.name.clone(), DataType::Variant, true)]
            }
            AggFunc::ApproxPercentile | AggFunc::ApproxQuantile | AggFunc::ApproxQuantiles => {
                vec![Field::new(self.name.clone(), DataType::Binary, false)]
            }
            AggFunc::Count => vec![Field::new(self.name.clone(), DataType::Int64, false)],
            _ => vec![Field::new(
                self.name.clone(),
                self.output_type.clone(),
                true,
            )],
        }
    }

    /// Finalizes one aggregate's partial-state columns 1:1 into its final output column
    /// when each row already represents a unique final group.
    pub fn finalize_partial_column(&self, states: &[Vector]) -> exn::Result<Vector, ExecError> {
        if states.len() == 1 && !self.func.uses_moments() && !self.has_signed_sum_state() {
            return Ok(states[0].clone());
        }
        let validity = |counts: &[i64], threshold: i64| -> Option<Bitmap> {
            counts.iter().any(|&c| c < threshold).then(|| {
                let mut bm = MutableBitmap::with_capacity(counts.len());
                for &c in counts {
                    bm.push(c >= threshold);
                }
                bm.freeze()
            })
        };
        // Fast path: avoid materializing constant zero high-limb / constant count partial columns
        // into full flat buffers on wide-decimal SUM finalization (e.g. CascadingRollupExec).
        if self.func == AggFunc::Sum
            && !self.has_signed_sum_state()
            && !self.func.uses_moments()
            && states.len() == 3
            && let (
                Vector::Flat(FlatVector::Decimal128 {
                    values: low,
                    precision: lp,
                    scale: ls,
                    nulls: None,
                }),
                Vector::Constant(hi_const),
            ) = (&states[1], &states[2])
            && matches!(hi_const.value(), ScalarValue::Decimal128(0, _, _))
            && states[0].len() == low.len()
            && hi_const.len == low.len()
        {
            let DataType::Decimal(precision, scale) = self.output_type else {
                exn::bail!(ExecError::type_mismatch("Invalid decimal sum type"));
            };
            let max_abs = 10u128.pow(38);
            match &states[0] {
                Vector::Constant(cnt_const) => {
                    if let ScalarValue::Int64(c) = *cnt_const.value() {
                        if low.as_slice().iter().any(|&l| l.unsigned_abs() >= max_abs) {
                            exn::bail!(ExecError::overflow("Decimal SUM overflow"));
                        }
                        if c < 1 {
                            return Ok(Vector::new_null(self.output_type.clone(), low.len()));
                        }
                        if *lp == precision && *ls == scale {
                            return Ok(states[1].clone());
                        }
                        return Ok(Vector::Flat(FlatVector::Decimal128 {
                            values: low.clone(),
                            precision,
                            scale,
                            nulls: None,
                        }));
                    }
                }
                Vector::Flat(FlatVector::Int64 { values: counts, .. }) => {
                    if low.as_slice().iter().any(|&l| l.unsigned_abs() >= max_abs) {
                        exn::bail!(ExecError::overflow("Decimal SUM overflow"));
                    }
                    let nulls = validity(counts.as_slice(), 1);
                    if nulls.is_none() && *lp == precision && *ls == scale {
                        return Ok(states[1].clone());
                    }
                    return Ok(Vector::Flat(FlatVector::Decimal128 {
                        values: low.clone(),
                        precision,
                        scale,
                        nulls,
                    }));
                }
                _ => {}
            }
        }
        // Fast path: signed SUM with constant sign-extension high limb (0 for all non-negative
        // lows, -1 for all negative lows) reuses the flat low buffer zero-copy.
        if self.has_signed_sum_state()
            && states.len() == 2
            && let (
                Vector::Flat(FlatVector::Int64 {
                    values: low,
                    nulls: None,
                }),
                Vector::Constant(hi_const),
            ) = (&states[0], &states[1])
            && hi_const.len == low.len()
        {
            let exact = match *hi_const.value() {
                ScalarValue::Int64(0) => low.as_slice().iter().all(|&l| l >= 0),
                ScalarValue::Int64(-1) => low.as_slice().iter().all(|&l| l < 0),
                _ => false,
            };
            if exact {
                return Ok(states[0].clone());
            }
        }
        let columns: Vec<_> = states.iter().map(|s| s.to_flat()).collect();
        if self.has_int_centered_stddev_state() {
            let [
                FlatVector::Int64 {
                    values: counts,
                    nulls: n_nulls,
                },
                FlatVector::Int64 {
                    values: origins,
                    nulls: o_nulls,
                },
                FlatVector::Float64 {
                    values: means,
                    nulls: m_nulls,
                },
                FlatVector::Float64 {
                    values: m2s,
                    nulls: s_nulls,
                },
            ] = columns.as_slice()
            else {
                exn::bail!(ExecError::invalid_sql(
                    "Invalid centered integer STDDEV partial state"
                ));
            };
            let len = counts.len();
            if origins.len() != len
                || means.len() != len
                || m2s.len() != len
                || n_nulls.as_ref().is_some_and(|m| !m.all_set())
                || o_nulls.as_ref().is_some_and(|m| !m.all_set())
                || m_nulls.as_ref().is_some_and(|m| !m.all_set())
                || s_nulls.as_ref().is_some_and(|m| !m.all_set())
            {
                exn::bail!(ExecError::invalid_sql(
                    "Invalid centered integer STDDEV partial state"
                ));
            }
            let mut values = MutableBuffer::with_capacity(len);
            let mut valid = MutableBitmap::with_capacity(len);
            let mut all_valid = true;
            for (&n, &m2) in counts.iter().zip(m2s.iter()) {
                if n < 0 {
                    exn::bail!(ExecError::internal("Negative partial aggregate count"));
                }
                if n < 2 {
                    valid.push(false);
                    values.push(0.0);
                    all_valid = false;
                } else {
                    valid.push(true);
                    values.push(
                        (crate::operators::hash_agg::numeric::nonnegative_variance(m2)
                            / (n - 1) as f64)
                            .sqrt(),
                    );
                }
            }
            return Ok(Vector::Flat(FlatVector::Float64 {
                values: values.freeze(),
                nulls: (!all_valid).then(|| valid.freeze()),
            }));
        }
        if self.func.uses_moments() {
            let [
                FlatVector::Binary {
                    views,
                    buffers,
                    nulls,
                },
            ] = columns.as_slice()
            else {
                exn::bail!(ExecError::invalid_sql("Invalid rollup moments state"));
            };
            if nulls.as_ref().is_some_and(|mask| !mask.all_set()) {
                exn::bail!(ExecError::invalid_sql("Invalid rollup moments state"));
            }
            let mut values = MutableBuffer::with_capacity(views.len());
            let mut valid = MutableBitmap::with_capacity(views.len());
            for view in views.iter() {
                let v = crate::operators::hash_agg::moments::Moments::decode_for(
                    self.func,
                    view.0.as_bytes(buffers),
                )?
                .finish(self.func);
                valid.push(v.is_some());
                values.push(v.unwrap_or_default());
            }
            return Ok(Vector::Flat(FlatVector::Float64 {
                values: values.freeze(),
                nulls: Some(valid.freeze()),
            }));
        }
        if self.has_signed_sum_state() {
            let [
                FlatVector::Int64 { values: low, nulls },
                FlatVector::Int64 {
                    values: high,
                    nulls: hi_valid,
                },
            ] = columns.as_slice()
            else {
                exn::bail!(ExecError::invalid_sql("Invalid signed SUM partial state"));
            };
            if low.len() != high.len() {
                exn::bail!(ExecError::invalid_sql(
                    "Unequal signed SUM state column lengths"
                ));
            }
            let mut values = MutableBuffer::with_capacity(low.len());
            for (row, (&l, &h)) in low.as_slice().iter().zip(high.as_slice()).enumerate() {
                let valid = nulls.as_ref().is_none_or(|mask| mask.is_set(row));
                if valid != hi_valid.as_ref().is_none_or(|mask| mask.is_set(row)) {
                    exn::bail!(ExecError::invalid_sql(
                        "Inconsistent signed SUM partial validity"
                    ));
                }
                values.push(if valid {
                    finish_signed_sum(signed_sum_from_parts(l, h))?
                } else {
                    0
                });
            }
            return Ok(Vector::Flat(FlatVector::Int64 {
                values: values.freeze(),
                nulls: nulls.clone(),
            }));
        }
        let (values, nulls) = match (self.func, columns.as_slice()) {
            (
                AggFunc::Sum,
                [
                    FlatVector::Int64 { values: count, .. },
                    FlatVector::Decimal128 { values: low, .. },
                    FlatVector::Decimal128 { values: high, .. },
                ],
            ) => {
                let DataType::Decimal(precision, scale) = self.output_type else {
                    exn::bail!(ExecError::type_mismatch("Invalid decimal sum type"));
                };
                let mut values = MutableBuffer::with_capacity(count.len());
                for (&l, &h) in low.as_slice().iter().zip(high.as_slice()) {
                    values.push(WideDecimal::from_parts(l, h).sum()?);
                }
                return Ok(Vector::Flat(FlatVector::Decimal128 {
                    values: values.freeze(),
                    precision,
                    scale,
                    nulls: validity(count.as_slice(), 1),
                }));
            }
            (
                AggFunc::Avg,
                [
                    FlatVector::Decimal128 {
                        values: low, scale, ..
                    },
                    FlatVector::Decimal128 { values: high, .. },
                    FlatVector::Int64 { values: count, .. },
                ],
            ) => (
                AlignedBuffer::from_fn(count.len(), |i| {
                    DecimalAverage {
                        total: WideDecimal::from_parts(low[i], high[i]),
                        count: count[i] as u64,
                        scale: *scale,
                    }
                    .value()
                    .unwrap_or_default()
                }),
                validity(count.as_slice(), 1),
            ),
            (
                AggFunc::Avg,
                [
                    FlatVector::Int64 { values: low, .. },
                    FlatVector::Int64 { values: high, .. },
                    FlatVector::Int64 { values: count, .. },
                ],
            ) => (
                AlignedBuffer::from_fn(count.len(), |i| {
                    if count[i] > 0 {
                        DecimalAverage::int_value(
                            signed_sum_from_parts(low[i], high[i]),
                            count[i] as u64,
                        )
                    } else {
                        0.0
                    }
                }),
                validity(count.as_slice(), 1),
            ),
            (
                AggFunc::Avg,
                [
                    FlatVector::Float64 { values: sum, .. },
                    FlatVector::Int64 { values: count, .. },
                ],
            ) => (
                AlignedBuffer::from_fn(count.len(), |i| {
                    if count[i] > 0 {
                        sum[i] / count[i] as f64
                    } else {
                        0.0
                    }
                }),
                validity(count.as_slice(), 1),
            ),
            (
                AggFunc::StddevSamp,
                [
                    FlatVector::Int64 { values: count, .. },
                    FlatVector::Float64 { .. },
                    FlatVector::Float64 { values: m2, .. },
                ],
            ) => (
                AlignedBuffer::from_fn(count.len(), |i| {
                    if count[i] >= 2 {
                        crate::operators::hash_agg::numeric::nonnegative_variance(
                            m2[i] / (count[i] - 1) as f64,
                        )
                        .sqrt()
                    } else {
                        0.0
                    }
                }),
                validity(count.as_slice(), 2),
            ),
            _ => exn::bail!(ExecError::invalid_sql("Invalid rollup aggregate state")),
        };
        Ok(Vector::Flat(FlatVector::Float64 { values, nulls }))
    }

    /// Returns true if this aggregate can be projected 1:1 from raw input rows directly into
    /// its `HashAggMode::Partial` state columns without building a partial hash table.
    pub(crate) fn can_project_raw_partial(&self) -> bool {
        if self.distinct
            || !self.order_by.is_empty()
            || self.filter_expr.is_some()
            || self.conditional().is_some()
        {
            return false;
        }
        match self.func {
            AggFunc::Count => true,
            AggFunc::Sum => {
                self.wide_decimal_sum
                    || self.has_signed_sum_state()
                    || matches!(self.output_type, DataType::Float64 | DataType::Decimal(..))
            }
            AggFunc::Avg => {
                matches!(self.input_type, DataType::Decimal(..))
                    || self.has_int_avg_state()
                    || self.input_type.is_numeric()
            }
            AggFunc::Min | AggFunc::Max | AggFunc::BoolAnd | AggFunc::BoolOr => {
                self.input_type == self.output_type
            }
            _ => false,
        }
    }

    /// Projects raw input rows (from a compacted batch with `selection: None`) directly into
    /// this aggregate's `HashAggMode::Partial` state columns, matching `ColumnarAccs` emission.
    pub(crate) fn project_raw_partial_columns(
        &self,
        batch: &RowVector,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        debug_assert!(batch.selection.is_none());
        let n = batch.num_rows;
        let eval_arg = || -> exn::Result<Vector, ExecError> {
            let expr = self
                .arg_expr
                .as_ref()
                .ok_or_else(|| ExecError::internal("Missing aggregate argument expression"))?;
            crate::expr_eval::eval_expr(expr, batch)
        };
        match self.func {
            AggFunc::Count => match &self.arg_expr {
                None => Ok(vec![Vector::new_constant(ScalarValue::Int64(1), n)]),
                Some(_) => {
                    let v = eval_arg()?;
                    let count = match &v {
                        Vector::Constant(c) => Vector::new_constant(
                            ScalarValue::Int64(i64::from(!c.value().is_null())),
                            n,
                        ),
                        _ => count_from_nulls(v.to_flat().nulls(), n),
                    };
                    Ok(vec![count])
                }
            },
            AggFunc::Sum if self.wide_decimal_sum => {
                let DataType::Decimal(_, scale) = self.output_type else {
                    exn::bail!(ExecError::internal("Expected Decimal output for wide SUM"));
                };
                project_decimal_limbs_raw(&eval_arg()?, n, scale, true)
            }
            AggFunc::Avg if matches!(self.input_type, DataType::Decimal(..)) => {
                let DataType::Decimal(_, scale) = self.input_type else {
                    unreachable!()
                };
                project_decimal_limbs_raw(&eval_arg()?, n, scale, false)
            }
            AggFunc::Sum if self.has_signed_sum_state() => {
                let cast = cast_if_needed(eval_arg()?, &DataType::Int64)?;
                let FlatVector::Int64 { values, nulls } = cast.to_flat() else {
                    exn::bail!(ExecError::internal("Expected Int64 for signed SUM state"));
                };
                let slice = values.as_slice();
                let high = if nulls.is_none() && n > 0 {
                    let first_hi = slice[0] >> 63;
                    if slice[1..].iter().all(|&v| (v >> 63) == first_hi) {
                        Vector::new_constant(ScalarValue::Int64(first_hi), n)
                    } else {
                        let mut hi = MutableBuffer::<i64>::with_capacity(n);
                        for &v in slice {
                            hi.push(v >> 63);
                        }
                        Vector::Flat(FlatVector::Int64 {
                            values: hi.freeze(),
                            nulls: None,
                        })
                    }
                } else {
                    let mut hi = MutableBuffer::<i64>::with_capacity(n);
                    for (i, &v) in slice.iter().enumerate() {
                        let valid = nulls.as_ref().is_none_or(|b| b.is_set(i));
                        hi.push(if valid { v >> 63 } else { 0 });
                    }
                    Vector::Flat(FlatVector::Int64 {
                        values: hi.freeze(),
                        nulls: nulls.clone(),
                    })
                };
                let lo = Vector::Flat(FlatVector::Int64 { values, nulls });
                Ok(vec![lo, high])
            }
            AggFunc::Avg if self.has_int_avg_state() => {
                let cast = cast_if_needed(eval_arg()?, &DataType::Int64)?;
                let FlatVector::Int64 { values, nulls } = cast.to_flat() else {
                    exn::bail!(ExecError::internal("Expected Int64 for IntAvg state"));
                };
                let count = count_from_nulls(nulls.as_ref(), n);
                let slice = values.as_slice();
                let mut lows = MutableBuffer::<i64>::with_capacity(n);
                let mut first_hi = None;
                let mut same_hi = true;
                for (i, &v) in slice.iter().enumerate() {
                    let valid = nulls.as_ref().is_none_or(|b| b.is_set(i));
                    let lo = if valid { v } else { 0 };
                    let hi = if valid { v >> 63 } else { 0 };
                    lows.push(lo);
                    match first_hi {
                        None => first_hi = Some(hi),
                        Some(prev) if prev != hi => same_hi = false,
                        _ => {}
                    }
                }
                let high = if let Some(hi) = first_hi.filter(|_| same_hi && n > 0) {
                    Vector::new_constant(ScalarValue::Int64(hi), n)
                } else {
                    let mut highs = MutableBuffer::<i64>::with_capacity(n);
                    for (i, &v) in slice.iter().enumerate() {
                        let valid = nulls.as_ref().is_none_or(|b| b.is_set(i));
                        highs.push(if valid { v >> 63 } else { 0 });
                    }
                    Vector::Flat(FlatVector::Int64 {
                        values: highs.freeze(),
                        nulls: None,
                    })
                };
                Ok(vec![
                    Vector::Flat(FlatVector::Int64 {
                        values: lows.freeze(),
                        nulls: None,
                    }),
                    high,
                    count,
                ])
            }
            AggFunc::Avg => {
                let cast = cast_if_needed(eval_arg()?, &DataType::Float64)?;
                let FlatVector::Float64 { values, nulls } = cast.to_flat() else {
                    exn::bail!(ExecError::internal("Expected Float64 for Avg state"));
                };
                let count = count_from_nulls(nulls.as_ref(), n);
                let sum = match nulls {
                    None => Vector::Flat(FlatVector::Float64 {
                        values,
                        nulls: None,
                    }),
                    Some(bm) => {
                        let mut out = MutableBuffer::<f64>::with_capacity(n);
                        for (i, &v) in values.as_slice().iter().enumerate() {
                            out.push(if bm.is_set(i) { v } else { 0.0 });
                        }
                        Vector::Flat(FlatVector::Float64 {
                            values: out.freeze(),
                            nulls: None,
                        })
                    }
                };
                Ok(vec![sum, count])
            }
            AggFunc::Sum | AggFunc::Min | AggFunc::Max | AggFunc::BoolAnd | AggFunc::BoolOr => {
                Ok(vec![cast_if_needed(eval_arg()?, &self.output_type)?])
            }
            _ => exn::bail!(ExecError::internal(
                "Unsupported aggregate for raw partial projection"
            )),
        }
    }
}

fn cast_if_needed(arg: Vector, target: &DataType) -> exn::Result<Vector, ExecError> {
    if arg.data_type() == *target {
        Ok(arg)
    } else {
        goose_function::cast_vector(&arg, target).map_err(ExecError::from_vector)
    }
}

fn count_from_nulls(nulls: Option<&Bitmap>, n: usize) -> Vector {
    match nulls {
        None => Vector::new_constant(ScalarValue::Int64(1), n),
        Some(bm) if bm.count_ones() == n => Vector::new_constant(ScalarValue::Int64(1), n),
        Some(bm) if bm.count_ones() == 0 => Vector::new_constant(ScalarValue::Int64(0), n),
        Some(bm) => {
            let mut counts = MutableBuffer::<i64>::with_capacity(n);
            for i in 0..n {
                counts.push(i64::from(bm.is_set(i)));
            }
            Vector::Flat(FlatVector::Int64 {
                values: counts.freeze(),
                nulls: None,
            })
        }
    }
}

fn project_decimal_limbs_raw(
    arg: &Vector,
    n: usize,
    scale: i8,
    is_sum: bool,
) -> exn::Result<Vec<Vector>, ExecError> {
    let cast = if matches!(arg.data_type(), DataType::Decimal(_, s) if s == scale) {
        arg.clone()
    } else {
        let target = DataType::Decimal(38, scale);
        goose_function::cast_vector(arg, &target).map_err(ExecError::from_vector)?
    };
    let FlatVector::Decimal128 {
        values,
        scale: actual_scale,
        nulls,
        ..
    } = cast.to_flat()
    else {
        exn::bail!(ExecError::internal("Expected Decimal128 for DecimalLimbs"));
    };
    debug_assert_eq!(actual_scale, scale);
    let decimal_col = |values: AlignedBuffer<i128>, scale: i8| {
        Vector::Flat(FlatVector::Decimal128 {
            values,
            precision: 38,
            scale,
            nulls: None,
        })
    };
    let zero_high = || {
        if n > 0 {
            Vector::new_constant(ScalarValue::Decimal128(0, 38, 0), n)
        } else {
            decimal_col(AlignedBuffer::empty(), 0)
        }
    };
    let slice = values.as_slice();
    let count = count_from_nulls(nulls.as_ref(), n);
    let radix = WideDecimal::RADIX;
    let all_small = slice
        .iter()
        .enumerate()
        .all(|(i, &v)| nulls.as_ref().is_some_and(|b| !b.is_set(i)) || v.unsigned_abs() < radix);
    let (low, high) = if all_small {
        let low = match nulls {
            None => decimal_col(values, scale),
            Some(bm) => {
                let mut lows = MutableBuffer::<i128>::with_capacity(n);
                for (i, &v) in slice.iter().enumerate() {
                    lows.push(if bm.is_set(i) { v } else { 0 });
                }
                decimal_col(lows.freeze(), scale)
            }
        };
        (low, zero_high())
    } else {
        let r = radix as i128;
        let mut lows = MutableBuffer::<i128>::with_capacity(n);
        let mut highs = MutableBuffer::<i128>::with_capacity(n);
        for (i, &v) in slice.iter().enumerate() {
            let valid = nulls.as_ref().is_none_or(|b| b.is_set(i));
            if !valid {
                lows.push(0);
                highs.push(0);
            } else if v.unsigned_abs() < radix {
                lows.push(v);
                highs.push(0);
            } else {
                lows.push(v % r);
                highs.push(v / r);
            }
        }
        (
            decimal_col(lows.freeze(), scale),
            decimal_col(highs.freeze(), 0),
        )
    };
    if is_sum {
        Ok(vec![count, low, high])
    } else {
        Ok(vec![low, high, count])
    }
}
