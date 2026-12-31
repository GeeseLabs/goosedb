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

//! Per-operator set of typed accumulators, one column per aggregate.

use std::sync::Arc;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_vector::ConcreteType;
use goose_vector::FlatVector;
use goose_vector::Vector;
use goose_vector::concrete;

use crate::error::ExecError;
use crate::operators::hash_agg::numeric::Int64Col;
use crate::operators::hash_agg::numeric::PartialCol;
use crate::operators::hash_agg::numeric::merge_avg;
use crate::operators::hash_agg::numeric::merge_int_avg;
use crate::operators::hash_agg::numeric::non_negative_count;
use crate::operators::hash_agg::slot::AggSlot;
use crate::operators::hash_agg::slot::AggSpec;
use crate::operators::hash_agg::slot::HashAggMode;
use crate::operators::hash_agg::slot::TypedAccCol;
use crate::operators::hash_agg::slot::signed_sum_from_parts;
use crate::operators::hash_agg::slot::typed::encode_u64_extremum;
use crate::operators::hash_agg::slot::typed::update_float_extremum;
use crate::operators::hash_agg::slot::typed::update_integer_extremum;
use crate::operators::hash_agg::table::AggHashTable;
use crate::operators::hash_agg::table::GroupKeyStore;

/// One aggregate's partial columns and the mapping from source rows to destination groups.
/// Merge operations return the number of state columns consumed, including any carry word.
pub(crate) struct PartialRows<'a> {
    gids: &'a [u32],
    selected: &'a [usize],
    states: &'a [Vector],
}

impl<'a> PartialRows<'a> {
    pub(crate) fn new(gids: &'a [u32], selected: &'a [usize], states: &'a [Vector]) -> Self {
        Self {
            gids,
            selected,
            states,
        }
    }

    pub(crate) fn pairs(&self) -> impl Iterator<Item = (usize, usize)> {
        let selected = self.selected;
        self.gids.iter().enumerate().map(move |(i, &gid)| {
            (
                gid as usize,
                if selected.is_empty() { i } else { selected[i] },
            )
        })
    }

    fn int64(&self, i: usize, invalid: &'static str) -> exn::Result<Int64Col<'_>, ExecError> {
        Int64Col::decode(
            self.states.get(i),
            invalid,
            "Missing flat aggregate partial state",
        )
    }

    pub(crate) fn merge_count(&self, counts: &mut [u64]) -> exn::Result<usize, ExecError> {
        let mut add = |group: usize, count: u64| -> Result<(), ExecError> {
            counts[group] = counts[group]
                .checked_add(count)
                .filter(|&total| total <= i64::MAX as u64)
                .ok_or_else(|| ExecError::overflow("COUNT partial state exceeds BIGINT"))?;
            Ok(())
        };
        match self.int64(0, "Invalid partial COUNT")? {
            Int64Col::Flat { values, nulls } => {
                for (group, row) in self.pairs() {
                    if nulls.is_none_or(|n| n.is_set(row)) {
                        add(group, non_negative_count(values[row])?)?;
                    }
                }
            }
            Int64Col::Const(Some(value)) if !self.gids.is_empty() => {
                let count = non_negative_count(value)?;
                for &gid in self.gids {
                    add(gid as usize, count)?;
                }
            }
            Int64Col::Const(_) => {}
        }
        Ok(1)
    }

    pub(crate) fn merge_signed_sum<T: Copy>(
        &self,
        sums: &mut [T],
        has_val: &mut [u8],
        checked_add: impl Fn(T, i128) -> Option<T>,
    ) -> exn::Result<usize, ExecError> {
        let mut add = |group: usize, lo, hi| -> Result<(), ExecError> {
            sums[group] = checked_add(sums[group], signed_sum_from_parts(lo, hi))
                .ok_or_else(|| ExecError::overflow("Signed SUM partial state exceeds 128 bits"))?;
            has_val[group] = 1;
            Ok(())
        };
        let invalid = || ExecError::invalid_sql("Inconsistent signed SUM partial validity");
        let err = "Invalid signed SUM partial state";
        match (self.int64(0, err)?, self.int64(1, err)?) {
            (
                Int64Col::Flat {
                    values: low,
                    nulls: low_valid,
                },
                Int64Col::Const(Some(high)),
            ) => {
                for (group, row) in self.pairs() {
                    if low_valid.is_some_and(|mask| !mask.is_set(row)) {
                        exn::bail!(invalid());
                    }
                    add(group, low[row], high)?;
                }
            }
            (low, high) => {
                for (group, row) in self.pairs() {
                    match (low.get(row), high.get(row)) {
                        (Some(lo), Some(hi)) => add(group, lo, hi)?,
                        (None, None) => {}
                        _ => exn::bail!(invalid()),
                    }
                }
            }
        }
        Ok(2)
    }

    /// Read a single-column partial in its wire type, including constant and null states.
    fn values<T: ConcreteType>(
        &self,
    ) -> exn::Result<impl Iterator<Item = (usize, T::DatumRef<'a>)>, ExecError> {
        let Some(column @ (Vector::Flat(_) | Vector::Constant(_))) = self.states.first() else {
            exn::bail!(ExecError::internal("Missing flat aggregate partial state"));
        };
        let view = column
            .view::<T>()
            .ok_or_else(|| ExecError::invalid_sql("Invalid aggregate partial type"))?;
        Ok(self
            .pairs()
            .filter_map(move |(g, r)| view.get(r).map(|v| (g, v))))
    }

    pub(crate) fn merge_unsigned_sum<T: Copy>(
        &self,
        sums: &mut [T],
        has_val: &mut [u8],
        checked_add: impl Fn(T, i128) -> Option<T>,
    ) -> exn::Result<usize, ExecError> {
        for (g, v) in self.values::<concrete::UInt64Type>()? {
            sums[g] = checked_add(sums[g], i128::from(v.0))
                .ok_or_else(|| ExecError::overflow("Unsigned SUM overflow"))?;
            has_val[g] = 1;
        }
        Ok(1)
    }

    pub(crate) fn merge_float_sum(
        &self,
        sums: &mut [f64],
        has_val: &mut [u8],
    ) -> exn::Result<usize, ExecError> {
        for (g, v) in self.values::<concrete::Float64Type>()? {
            sums[g] += v.0;
            has_val[g] = 1;
        }
        Ok(1)
    }

    pub(crate) fn merge_int_avg<T: Copy>(
        &self,
        sums: &mut [T],
        counts: &mut [u64],
        add: impl Fn(T, i128) -> Option<T>,
    ) -> exn::Result<usize, ExecError> {
        merge_int_avg(self.states, self.pairs(), sums, counts, add)
    }

    pub(crate) fn merge_float_avg(
        &self,
        sums: &mut [f64],
        counts: &mut [u64],
    ) -> exn::Result<usize, ExecError> {
        let err = "Invalid partial AVG";
        let sum = PartialCol::<f64>::decode(
            self.states.first(),
            err,
            "Missing flat aggregate partial state",
        )?;
        let count = self.int64(1, err)?;
        merge_avg(
            self.pairs(),
            sums,
            counts,
            |r| Some((sum.get(r)?, count.get(r)?)),
            |a, b| Some(a + b),
        )?;
        Ok(2)
    }

    pub(crate) fn merge_integer_extremum<T: Copy + Ord>(
        &self,
        ty: &DataType,
        vals: &mut [T],
        has_val: &mut [u8],
        is_min: bool,
        encode: impl Fn(i128) -> T,
    ) -> exn::Result<usize, ExecError> {
        // Both signed and unsigned wire values widen exactly before the destination encoding.
        goose_vector::macroweave::splice!((Kind, Ty) in [
            (Int8, Int8Type), (Int16, Int16Type), (Int32, Int32Type), (Int64, Int64Type),
            (UInt8, UInt8Type), (UInt16, UInt16Type), (UInt32, UInt32Type), (UInt64, UInt64Type),
            (Date32, Date32Type), (TimestampMicros, TimestampMicrosType)
        ] {
            match ty {
                #(DataType::Kind => {
                    for (g, v) in self.values::<concrete::Ty>()? {
                        update_integer_extremum(vals, has_val, g, encode(i128::from(v.0)), is_min);
                    }
                })*
                _ => exn::bail!(ExecError::internal("Invalid integer extremum type")),
            }
        });
        Ok(1)
    }

    pub(crate) fn merge_float_extremum(
        &self,
        ty: &DataType,
        vals: &mut [f64],
        has_val: &mut [u8],
        is_min: bool,
    ) -> exn::Result<usize, ExecError> {
        let mut update = |g, v| update_float_extremum(vals, has_val, g, v, is_min);
        if *ty == DataType::Float32 {
            for (g, v) in self.values::<concrete::Float32Type>()? {
                update(g, f64::from(v.0));
            }
        } else {
            for (g, v) in self.values::<concrete::Float64Type>()? {
                update(g, v.0);
            }
        }
        Ok(1)
    }
}

pub struct ColumnarAccs {
    pub cols: Vec<TypedAccCol>,
    pub(crate) specs: Arc<Vec<AggSpec>>,
    pub decimal_pairs: Vec<(usize, usize)>,
}

impl ColumnarAccs {
    pub fn new(specs: Arc<Vec<AggSpec>>) -> Self {
        Self::with_columns(specs, TypedAccCol::new)
    }

    pub(crate) fn grouped(specs: Arc<Vec<AggSpec>>) -> Self {
        Self::with_columns(specs, TypedAccCol::new)
    }

    fn with_columns(specs: Arc<Vec<AggSpec>>, init: impl Fn(&AggSpec) -> TypedAccCol) -> Self {
        let cols = specs.iter().map(init).collect();
        let decimal_pairs = crate::operators::hash_agg::filtered::decimal_pairs(&specs);
        Self {
            cols,
            specs,
            decimal_pairs,
        }
    }

    #[inline]
    pub fn push_group(&mut self) {
        for (col, spec) in self.cols.iter_mut().zip(self.specs.iter()) {
            col.push_default(spec);
        }
    }

    pub(crate) fn reserve(&mut self, extra: usize) {
        for col in &mut self.cols {
            col.reserve(extra);
        }
    }

    #[inline]
    pub fn merge_group_from(&mut self, dst_gid: usize, src: &ColumnarAccs, src_gid: usize) {
        for (dst_col, src_col) in self.cols.iter_mut().zip(src.cols.iter()) {
            dst_col.merge_entry_from(dst_gid, src_col, src_gid);
        }
    }

    #[inline]
    pub(crate) fn has_flat_distinct(&self) -> bool {
        self.cols
            .iter()
            .any(|c| matches!(c, TypedAccCol::Distinct(_) | TypedAccCol::DistinctSum(_)))
    }

    #[inline]
    pub(crate) fn merge_non_distinct_group_from(
        &mut self,
        dst_gid: usize,
        src: &ColumnarAccs,
        src_gid: usize,
    ) {
        for (dst_col, src_col) in self.cols.iter_mut().zip(src.cols.iter()) {
            if !matches!(
                dst_col,
                TypedAccCol::Distinct(_) | TypedAccCol::DistinctSum(_)
            ) {
                dst_col.merge_entry_from(dst_gid, src_col, src_gid);
            }
        }
    }

    pub(crate) fn merge_flat_distinct_bulk(&mut self, src: &ColumnarAccs, gid_map: &[u32]) {
        for (dst_col, src_col) in self.cols.iter_mut().zip(src.cols.iter()) {
            match (dst_col, src_col) {
                (TypedAccCol::Distinct(a), TypedAccCol::Distinct(b)) => a.merge_bulk(b, gid_map),
                (TypedAccCol::DistinctSum(a), TypedAccCol::DistinctSum(b)) => {
                    a.merge_bulk(b, gid_map)
                }
                _ => {}
            }
        }
    }

    pub(crate) fn split_flat_distinct_bulk<K: GroupKeyStore>(
        &self,
        parts: &mut [AggHashTable<K>],
        part_map: &[(u32, u32)],
    ) {
        for (col_idx, src_col) in self.cols.iter().enumerate() {
            match src_col {
                TypedAccCol::Distinct(src) => {
                    let mut targets: Vec<&mut _> = parts
                        .iter_mut()
                        .map(|p| match &mut p.accs.cols[col_idx] {
                            TypedAccCol::Distinct(d) => d,
                            _ => unreachable!(),
                        })
                        .collect();
                    src.split_bulk(&mut targets, part_map);
                }
                TypedAccCol::DistinctSum(src) => {
                    let mut targets: Vec<&mut _> = parts
                        .iter_mut()
                        .map(|p| match &mut p.accs.cols[col_idx] {
                            TypedAccCol::DistinctSum(d) => d,
                            _ => unreachable!(),
                        })
                        .collect();
                    src.split_bulk(&mut targets, part_map);
                }
                _ => {}
            }
        }
    }

    /// Partial state columns are either flat or constant for the input batch.
    pub fn merge_partials(
        &mut self,
        gids: &[u32],
        selected: &[usize],
        columns: &[Vector],
    ) -> exn::Result<(), ExecError> {
        enum FlatOrOwned<'a> {
            Borrowed(&'a FlatVector),
            Owned(FlatVector),
        }
        impl<'a> FlatOrOwned<'a> {
            fn as_flat(&self) -> &FlatVector {
                match self {
                    Self::Borrowed(f) => f,
                    Self::Owned(f) => f,
                }
            }
        }
        let mut offset = 0;
        for (col, spec) in self.cols.iter_mut().zip(self.specs.iter()) {
            let states = &columns[offset..];
            let partials = PartialRows::new(gids, selected, states);
            let pairs = partials.pairs();
            let flat = |i: usize| -> Result<FlatOrOwned<'_>, ExecError> {
                match states.get(i) {
                    Some(Vector::Flat(f)) => Ok(FlatOrOwned::Borrowed(f)),
                    Some(Vector::Constant(c)) => {
                        Ok(FlatOrOwned::Owned(Vector::Constant(c.clone()).to_flat()))
                    }
                    _ => Err(ExecError::internal("Missing flat aggregate partial state")),
                }
            };
            offset += match col {
                TypedAccCol::Count(counts) => partials.merge_count(counts)?,
                TypedAccCol::SumI64 { sums, has_val } if spec.has_signed_sum_state() => {
                    partials.merge_signed_sum(sums, has_val, i128::checked_add)?
                }
                TypedAccCol::SumI64 { sums, has_val } if spec.output_type == DataType::UInt64 => {
                    partials.merge_unsigned_sum(sums, has_val, i128::checked_add)?
                }
                TypedAccCol::SumF64 { sums, has_val } if spec.output_type == DataType::Float64 => {
                    partials.merge_float_sum(sums, has_val)?
                }
                TypedAccCol::Avg { sums, counts } => partials.merge_float_avg(sums, counts)?,
                TypedAccCol::ExtremumI64 {
                    vals,
                    has_val,
                    is_min,
                } => {
                    let encode = |value: i128| {
                        if spec.output_type == DataType::UInt64 {
                            encode_u64_extremum(value as u64)
                        } else {
                            value as i64
                        }
                    };
                    partials.merge_integer_extremum(
                        &spec.output_type,
                        vals,
                        has_val,
                        *is_min,
                        encode,
                    )?
                }
                TypedAccCol::ExtremumF64 {
                    vals,
                    has_val,
                    is_min,
                } => partials.merge_float_extremum(&spec.output_type, vals, has_val, *is_min)?,
                TypedAccCol::Fallback(slots) if spec.func.is_extended() => {
                    let width = spec.partial_col_count();
                    let first = flat(0)?;
                    let second = if width == 2 { Some(flat(1)?) } else { None };
                    for (group, row) in pairs {
                        let AggSlot::Extended(state) = &mut slots[group] else {
                            unreachable!()
                        };
                        state.merge_partial(
                            first.as_flat().get_scalar(row),
                            second.as_ref().map(|v| v.as_flat().get_scalar(row)),
                        )?;
                    }
                    width
                }
                TypedAccCol::Numeric(col) => col.merge_partials(states, pairs)?,
                _ if matches!(spec.func, AggFunc::Min | AggFunc::Max | AggFunc::Sum) => {
                    let f0 = flat(0)?;
                    match f0 {
                        FlatOrOwned::Borrowed(_) => {
                            col.update_grouped(spec, gids, selected, Some(&states[0]));
                        }
                        FlatOrOwned::Owned(owned) => {
                            let v = Vector::Flat(owned);
                            col.update_grouped(spec, gids, selected, Some(&v));
                        }
                    }
                    1
                }
                _ => {
                    return Err(exn::Exn::new(ExecError::invalid_sql(
                        "Unsupported partial aggregate state",
                    )));
                }
            };
        }
        Ok(())
    }

    pub fn approx_memory_bytes(&self) -> usize {
        let pair_bytes = self
            .decimal_pairs
            .capacity()
            .saturating_mul(std::mem::size_of::<(usize, usize)>());
        self.cols.iter().zip(self.specs.iter()).fold(
            self.cols
                .capacity()
                .saturating_mul(std::mem::size_of::<TypedAccCol>())
                .saturating_add(pair_bytes),
            |acc, (c, spec)| acc.saturating_add(c.approx_memory_bytes(spec)),
        )
    }

    pub fn emit_columns(
        &self,
        start: usize,
        len: usize,
        mode: HashAggMode,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        let mut out = Vec::with_capacity(self.specs.len() * 2);
        for (col, spec) in self.cols.iter().zip(self.specs.iter()) {
            out.extend(col.emit_slice(start, len, spec, mode.clone())?);
        }
        Ok(out)
    }
}
