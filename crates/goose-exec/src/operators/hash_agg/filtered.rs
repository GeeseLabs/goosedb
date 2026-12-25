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

//! Keep source row numbers through group lookup. A filtered argument can then
//! update ordinary typed accumulators without scattering CASE results into a vector.
use std::ops::Range;

use goose_ir::hash::TableMap;
use goose_vector::SelectivityVector;

use super::shifted_sum::ShiftedSum;
use super::*;
use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::expr_eval::eval_on_rows;
use crate::expr_eval::filter_with;
use crate::expr_eval::simple_predicate;

pub enum Argument {
    GlobalSum(Option<i128>),
    Ordinary(Option<Vector>),
    Extended {
        selected: Option<SelectivityVector>,
        value: Value,
        extra: Option<Value>,
        order_keys: Vec<Value>,
    },
    Filtered {
        selected: SelectivityVector,
        value: Value,
        zero: Option<ScalarValue>,
    },
}
pub enum Value {
    Column(Vector),
    Literal(ScalarValue),
    Compact { vector: Vector, offsets: Vec<usize> },
}

impl Value {
    pub(super) fn scalar_at(&self, row: usize) -> ScalarValue {
        match self {
            Self::Column(v) => v.get_scalar(row),
            Self::Literal(v) => v.clone(),
            Self::Compact { vector, offsets } => vector.get_scalar(offsets[row]),
        }
    }

    #[inline]
    fn decode_at(&self, row: usize) -> Option<goose_vector::DecodedRow<'_>> {
        match self {
            Self::Column(v) => v.decoded_row(row),
            Self::Literal(v) => Some(goose_vector::DecodedRow::Constant(v)),
            Self::Compact { vector, offsets } => vector.decoded_row(offsets[row]),
        }
    }

    #[inline]
    fn typed_at<T>(
        &self,
        row: usize,
        from_flat: impl FnOnce(&FlatVector, usize) -> Option<T>,
        from_const: impl FnOnce(&ScalarValue) -> Option<T>,
    ) -> Option<Option<T>> {
        match self.decode_at(row) {
            None | Some(goose_vector::DecodedRow::Constant(ScalarValue::Null(_))) => Some(None),
            Some(goose_vector::DecodedRow::Flat(flat, r)) => from_flat(flat, r).map(Some),
            Some(goose_vector::DecodedRow::Constant(sv)) => from_const(sv).map(Some),
        }
    }

    pub(super) fn text_at(&self, row: usize) -> Option<&str> {
        match self.decode_at(row)? {
            goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, buffers, .. }, r) => {
                Some(views[r].as_str(buffers))
            }
            goose_vector::DecodedRow::Constant(ScalarValue::Utf8(s)) => Some(s),
            _ => None,
        }
    }

    #[inline]
    pub(super) fn i64_at(&self, row: usize) -> Option<Option<i64>> {
        self.typed_at(
            row,
            |flat, r| match flat {
                FlatVector::Int64 { values, .. } => Some(values[r]),
                _ => None,
            },
            |sv| match sv {
                ScalarValue::Int64(v) => Some(*v),
                _ => None,
            },
        )
    }

    #[inline]
    pub(super) fn i32_at(&self, row: usize) -> Option<Option<i32>> {
        self.typed_at(
            row,
            |flat, r| match flat {
                FlatVector::Int32 { values, .. } => Some(values[r]),
                _ => None,
            },
            |sv| match sv {
                ScalarValue::Int32(v) => Some(*v),
                _ => None,
            },
        )
    }

    #[inline]
    pub(super) fn exact_f64_at(&self, row: usize) -> Option<Option<f64>> {
        self.typed_at(
            row,
            |flat, r| match flat {
                FlatVector::Float64 { values, .. } => Some(values[r]),
                _ => None,
            },
            |sv| match sv {
                ScalarValue::Float64(v) => Some(*v),
                _ => None,
            },
        )
    }

    #[inline]
    pub(super) fn float_f64_at(&self, row: usize) -> Option<Option<f64>> {
        self.typed_at(
            row,
            |flat, r| match flat {
                FlatVector::Float64 { values, .. } => Some(values[r]),
                FlatVector::Float32 { values, .. } => Some(f64::from(values[r])),
                _ => None,
            },
            |sv| match sv {
                ScalarValue::Float64(v) => Some(*v),
                ScalarValue::Float32(v) => Some(f64::from(*v)),
                _ => None,
            },
        )
    }

    #[inline]
    pub(super) fn numeric_f64_at(&self, row: usize) -> Option<Option<f64>> {
        self.typed_at(
            row,
            |flat, r| match flat {
                FlatVector::Float64 { values, .. } => Some(values[r]),
                FlatVector::Float32 { values, .. } => Some(f64::from(values[r])),
                other => goose_vector::for_each_int_flat!(
                    other,
                    |values, _| Some(values[r] as f64),
                    None
                ),
            },
            super::scalar_as_f64,
        )
    }
}

pub fn zero(v: &ScalarValue) -> bool {
    match v {
        ScalarValue::Int32(0) | ScalarValue::Int64(0) | ScalarValue::Decimal128(0, ..) => true,
        ScalarValue::Float32(x) => *x == 0.0,
        ScalarValue::Float64(x) => *x == 0.0,
        _ => false,
    }
}

impl AggSpec {
    pub(crate) fn conditional(&self) -> Option<(&Expr, &Expr, Option<&ScalarValue>)> {
        if self.distinct
            || !matches!(
                self.func,
                AggFunc::Sum | AggFunc::Count | AggFunc::Avg | AggFunc::Min | AggFunc::Max
            )
        {
            return None;
        }
        let Expr::Case {
            operand: None,
            when_then,
            else_expr,
            ..
        } = self.arg_expr.as_ref()?
        else {
            return None;
        };
        let [(pred, val)] = when_then.as_slice() else {
            return None;
        };
        let other = match else_expr.as_deref() {
            None | Some(Expr::Literal(ScalarValue::Null(_))) => None,
            Some(Expr::Literal(v)) if self.func == AggFunc::Sum && zero(v) => Some(v),
            _ => return None,
        };
        Some((pred, val, other))
    }
}

pub(super) fn strict_selection(
    expr: &Expr,
    batch: &RowVector,
) -> exn::Result<SelectivityVector, ExecError> {
    strict_selection_with_active(expr, batch, batch.selection.as_ref())
}

fn strict_selection_with_active(
    expr: &Expr,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, ExecError> {
    let selected = active.filter(|s| !s.is_all_selected());
    if selected.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(SelectivityVector::empty(batch.num_rows));
    }
    let rows: Vec<_> = selected
        .into_iter()
        .flat_map(|s| s.iter_selected().map(|r| r as u32))
        .collect();
    let value = if selected.is_some() {
        eval_on_rows(expr, batch, &rows)?
    } else {
        eval_expr(expr, batch)?
    };
    let FlatVector::Boolean { values, nulls, .. } = value.to_flat() else {
        return Ok(SelectivityVector::empty(batch.num_rows));
    };
    let hits = nulls.map_or_else(|| values.clone(), |valid| valid.bitwise_and(&values));
    if selected.is_none() {
        return Ok(SelectivityVector::from_bitmap(hits));
    }
    let mut mask = MutableBitmap::new_all_unset(batch.num_rows);
    for i in hits.iter_set_bits() {
        mask.set(rows[i] as usize);
    }
    Ok(SelectivityVector::from_bitmap(mask.freeze()))
}

fn compact_value(
    expr: &Expr,
    batch: &RowVector,
    selected: &SelectivityVector,
    target: &DataType,
) -> exn::Result<Value, ExecError> {
    let indices: Vec<_> = selected.iter_selected().map(|r| r as u32).collect();
    let mut vector = eval_on_rows(expr, batch, &indices)?;
    if vector.data_type() != *target {
        vector = goose_function::cast_vector(&vector, target).map_err(ExecError::from_vector)?;
    }
    let mut offsets = vec![0; batch.num_rows];
    for (i, &r) in indices.iter().enumerate() {
        offsets[r as usize] = i;
    }
    Ok(Value::Compact { vector, offsets })
}

/// Returns `true` if `expr` cannot fail on `batch.selection` because every fallible
/// sub-expression has already succeeded and been cached on `batch.selection`.
#[stacksafe::stacksafe]
fn is_cached_infallible(expr: &Expr, batch: &RowVector, cache: &[(&Expr, Vector)]) -> bool {
    if (expr.is_infallible() && crate::expr_compile::expr_decimal_inputs_in_contract(expr, batch))
        || cache.iter().any(|(key, _)| same_physical_expr(key, expr))
    {
        return true;
    }
    match expr {
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() || op.is_logical() => {
            is_cached_infallible(left, batch, cache) && is_cached_infallible(right, batch, cache)
        }
        Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Not,
            expr,
            ..
        }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr) => is_cached_infallible(expr, batch, cache),
        Expr::Between {
            expr, low, high, ..
        } => {
            is_cached_infallible(expr, batch, cache)
                && is_cached_infallible(low, batch, cache)
                && is_cached_infallible(high, batch, cache)
        }
        Expr::InList { expr, list, .. } => {
            is_cached_infallible(expr, batch, cache)
                && list.iter().all(|e| is_cached_infallible(e, batch, cache))
        }
        _ => false,
    }
}

fn same_physical_scalar(a: &ScalarValue, b: &ScalarValue) -> bool {
    match (a, b) {
        (ScalarValue::Float32(x), ScalarValue::Float32(y)) => x.to_bits() == y.to_bits(),
        (ScalarValue::Float64(x), ScalarValue::Float64(y)) => x.to_bits() == y.to_bits(),
        (ScalarValue::Decimal128(x, p1, s1), ScalarValue::Decimal128(y, p2, s2)) => {
            x == y && p1 == p2 && s1 == s2
        }
        (ScalarValue::Variant(x), ScalarValue::Variant(y)) => x.as_bytes() == y.as_bytes(),
        _ => a == b,
    }
}

#[stacksafe::stacksafe]
fn collect_expr_nodes<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    out.push(expr);
    expr.any_child(|child| {
        collect_expr_nodes(child, out);
        false
    });
}

fn same_physical_expr(left: &Expr, right: &Expr) -> bool {
    if left != right {
        return false;
    }
    let mut left_nodes = Vec::new();
    let mut right_nodes = Vec::new();
    collect_expr_nodes(left, &mut left_nodes);
    collect_expr_nodes(right, &mut right_nodes);
    left_nodes.len() == right_nodes.len()
        && left_nodes.into_iter().zip(right_nodes).all(|(l, r)| {
            l.get_type() == r.get_type()
                && match (l, r) {
                    (Expr::Literal(a), Expr::Literal(b)) => same_physical_scalar(a, b),
                    (
                        Expr::Column {
                            id: li,
                            qualifier: lq,
                            name: ln,
                            data_type: lt,
                        },
                        Expr::Column {
                            id: ri,
                            qualifier: rq,
                            name: rn,
                            data_type: rt,
                        },
                    ) => li == ri && lq == rq && ln == rn && lt == rt,
                    _ => true,
                }
        })
}

#[derive(Clone)]
pub enum CompiledPredicate {
    And(Box<Self>, Box<Self>),
    Leaf {
        program: CompiledProgram,
        use_filter: bool,
    },
}

impl CompiledPredicate {
    #[stacksafe::stacksafe]
    pub fn compile(expr: &Expr, schema: &Schema) -> Option<Self> {
        if let Expr::BinaryExpr {
            left,
            op: goose_ir::BinaryOp::And,
            right,
            ..
        } = expr
        {
            return Some(Self::And(
                Box::new(Self::compile(left, schema)?),
                Box::new(Self::compile(right, schema)?),
            ));
        }
        let program = ExprCompiler::compile_filter(expr, schema, None).ok()?;
        let use_filter = program.is_infallible() || simple_predicate(expr);
        Some(Self::Leaf {
            program,
            use_filter,
        })
    }

    #[stacksafe::stacksafe]
    fn is_infallible(&self) -> bool {
        match self {
            Self::And(l, r) => l.is_infallible() && r.is_infallible(),
            Self::Leaf { program, .. } => program.is_infallible(),
        }
    }

    #[stacksafe::stacksafe]
    fn is_infallible_for_batch(&self, batch: &RowVector) -> bool {
        match self {
            Self::And(l, r) => l.is_infallible_for_batch(batch) && r.is_infallible_for_batch(batch),
            Self::Leaf { program, .. } => {
                program.is_infallible() && program.matches_batch_schema(batch)
            }
        }
    }
}

#[derive(Clone)]
pub struct SharedOrdinarySegment {
    pub program: CompiledProgram,
}

fn eval_compiled_strict_selection(
    program: &CompiledProgram,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
) -> Option<exn::Result<SelectivityVector, ExecError>> {
    let selected = active.filter(|s| !s.is_all_selected());
    if selected.is_some_and(SelectivityVector::is_empty_selection) {
        return Some(Ok(SelectivityVector::empty(batch.num_rows)));
    }
    let rows: Vec<u32> = selected
        .into_iter()
        .flat_map(|s| s.iter_selected().map(|r| r as u32))
        .collect();
    let value = if selected.is_some() {
        match program.try_eval_one_on_rows_trusted(batch, &rows)? {
            Ok(v) => v,
            Err(err) => return Some(Err(err)),
        }
    } else {
        match program.try_eval_one_trusted(batch, None)? {
            Ok(v) => v,
            Err(err) => return Some(Err(err)),
        }
    };
    let hits = goose_function::select_boolean(&value, true, None)
        .unwrap_or_else(|_| SelectivityVector::empty(value.len()));
    if selected.is_some() {
        let mut out = MutableBitmap::new_all_unset(batch.num_rows);
        for hit in hits.iter_selected() {
            out.set(rows[hit] as usize);
        }
        Some(Ok(SelectivityVector::from_bitmap(out.freeze())))
    } else {
        Some(Ok(hits))
    }
}

struct PredicateEvalCtx<'a, 'b> {
    batch: &'b RowVector,
    masks: &'b mut Vec<(&'a Expr, SelectivityVector)>,
    cache: &'b mut Vec<(&'a Expr, Vector)>,
    specs: &'a [AggSpec],
    earlier: &'b [Argument],
}

/// The cache contains masks on the original active domain. A fallible right
/// conjunct still evaluates only on rows selected by its left conjunct.
#[stacksafe::stacksafe]
fn predicate_mask<'a>(
    expr: &'a Expr,
    active: Option<&SelectivityVector>,
    ctx: &mut PredicateEvalCtx<'a, '_>,
    compiled: Option<&CompiledPredicate>,
) -> exn::Result<SelectivityVector, ExecError> {
    let same_mask = match (active, ctx.batch.selection.as_ref()) {
        (None, None) => true,
        (Some(a), Some(b)) => std::ptr::eq(a, b),
        _ => false,
    };
    let cacheable = same_mask && expr.is_deterministic_scalar();
    if cacheable
        && let Some((_, mask)) = ctx
            .masks
            .iter()
            .find(|(key, _)| same_physical_expr(key, expr))
    {
        return Ok(mask.clone());
    }
    if let Expr::BinaryExpr {
        left,
        op: goose_ir::BinaryOp::And,
        right,
        ..
    } = expr
    {
        let (cl, cr) = match compiled {
            Some(CompiledPredicate::And(l, r)) => (Some(l.as_ref()), Some(r.as_ref())),
            _ => (None, None),
        };
        let left_mask = predicate_mask(left, active, ctx, cl)?;
        let mask = if left_mask.active_count() == 0 {
            left_mask
        } else if same_mask
            && (is_cached_infallible(right, ctx.batch, ctx.cache)
                || cr.is_some_and(|c| c.is_infallible_for_batch(ctx.batch)))
        {
            left_mask.intersect(&predicate_mask(right, active, ctx, cr)?)
        } else {
            predicate_mask(right, Some(&left_mask), ctx, cr)?
        };
        if cacheable {
            ctx.masks.push((expr, mask.clone()));
        }
        return Ok(mask);
    }
    if let Some(CompiledPredicate::Leaf {
        program,
        use_filter,
    }) = compiled
    {
        // A narrowed right-hand conjunct (`!same_mask`) matches `filter_with`
        // short-circuit semantics, while a standalone/left non-simple fallible
        // predicate keeps strict 3VL evaluation semantics.
        let evaluated = if *use_filter || !same_mask {
            program.try_eval_filter_trusted(ctx.batch, active)
        } else {
            eval_compiled_strict_selection(program, ctx.batch, active)
        };
        if let Some(result) = evaluated {
            let mask = result?;
            if cacheable {
                ctx.masks.push((expr, mask.clone()));
            }
            return Ok(mask);
        }
    }
    let mask = if !same_mask || simple_predicate(expr) {
        let mut evaluate = |e: &'a Expr, cur_active: Option<&SelectivityVector>| {
            eval_cached_arg(e, ctx.batch, cur_active, ctx.cache, ctx.specs, ctx.earlier)
        };
        filter_with(expr, ctx.batch, active, &mut evaluate)?
    } else {
        strict_selection_with_active(expr, ctx.batch, active)?
    };
    if cacheable {
        ctx.masks.push((expr, mask.clone()));
    }
    Ok(mask)
}

fn eval_cached_arg<'a>(
    e: &'a Expr,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
    cache: &mut Vec<(&'a Expr, Vector)>,
    specs: &'a [AggSpec],
    earlier: &[Argument],
) -> exn::Result<Vector, ExecError> {
    if !e.is_deterministic_scalar() {
        return crate::expr_eval::eval_expr_with_active(e, batch, active);
    }
    if let Some((_, value)) = cache.iter().find(|(key, _)| same_physical_expr(key, e)) {
        return Ok(value.clone());
    }
    let same_mask = match (active, batch.selection.as_ref()) {
        (None, None) => true,
        (Some(a), Some(b)) => std::ptr::eq(a, b),
        _ => false,
    };
    if !same_mask
        && (!e.is_infallible() || !crate::expr_compile::expr_decimal_inputs_in_contract(e, batch))
    {
        return crate::expr_eval::eval_expr_with_active(e, batch, active);
    }
    if matches!(e, Expr::BinaryExpr { .. }) {
        for (spec, arg) in specs.iter().zip(earlier) {
            if let (Some(previous), Argument::Ordinary(Some(v))) = (&spec.arg_expr, arg)
                && crate::expr_eval::same_fixed_point_operand(previous, e)
            {
                return Ok(v.clone());
            }
        }
    }
    let value = crate::expr_eval::eval_expr_with_active(e, batch, batch.selection.as_ref())?;
    let value = if matches!(&value, Vector::Dictionary(_)) {
        Vector::Flat(value.to_flat())
    } else {
        value
    };
    cache.push((e, value.clone()));
    Ok(value)
}

#[derive(Clone)]
pub enum Program {
    ShiftedSum(ShiftedSum),
    // Reuse the finished vector of a previous unfiltered aggregate in this batch.
    Binary {
        left: Option<usize>,
        right: Option<usize>,
    },
}

#[derive(Clone)]
pub struct PreparedArguments {
    source: std::sync::Weak<Vec<AggSpec>>,
    pub programs: Vec<Option<Program>>,
    pub compiled_filters: Vec<Option<CompiledPredicate>>,
    pub compiled_ordinary_segments: Vec<SharedOrdinarySegment>,
    compiled_ordinary_slot: Vec<Option<(usize, usize)>>,
    pub compiled_ordinary_fallible: Vec<Option<CompiledProgram>>,
    fused_decimal: Option<super::fused_decimal::FusedDecimalPlan>,
}

impl PreparedArguments {
    pub fn fused_decimal_plan(
        &self,
        specs: &Arc<Vec<AggSpec>>,
    ) -> Option<&super::fused_decimal::FusedDecimalPlan> {
        (self.source.as_ptr() == Arc::as_ptr(specs))
            .then_some(self.fused_decimal.as_ref())
            .flatten()
    }

    pub fn compile(specs: &Arc<Vec<AggSpec>>, global: bool) -> Option<Self> {
        Self::compile_with_schema(specs, global, None)
    }

    pub fn compile_with_schema(
        specs: &Arc<Vec<AggSpec>>,
        global: bool,
        input_schema: Option<&Schema>,
    ) -> Option<Self> {
        let mut completed = TableMap::<&Expr, usize>::default();
        let programs: Vec<_> = specs
            .iter()
            .enumerate()
            .map(|(index, spec)| {
                if spec.filter_expr.is_some() || spec.func.is_extended() {
                    return None;
                }
                if global && let Some(sum) = ShiftedSum::compile(spec) {
                    // A subtotal cannot be reused as a materialized binary operand.
                    return Some(Program::ShiftedSum(sum));
                }
                let expr = spec.arg_expr.as_ref()?;
                let Expr::BinaryExpr {
                    op, left, right, ..
                } = expr
                else {
                    return None;
                };
                if !op.is_arithmetic() {
                    return None;
                }
                // Logical expression equality ignores some binding metadata. Check exact
                // operand identity before reusing the candidate found by the hash table.
                let previous = |child: &Expr| {
                    let (prior, index) = completed.get_key_value(child)?;
                    crate::expr_eval::same_fixed_point_operand(prior, child).then_some(*index)
                };
                let (left, right) = (previous(left), previous(right));
                if index + 1 < specs.len() {
                    completed.insert(expr, index);
                }
                (left.is_some() || right.is_some()).then_some(Program::Binary { left, right })
            })
            .collect();
        let fused_decimal =
            super::fused_decimal::FusedDecimalPlan::compile_with_schema(specs, input_schema);
        let mut compiled_filters = Vec::new();
        let mut compiled_ordinary_fallible = Vec::new();
        let mut compiled_ordinary_segments = Vec::new();
        let mut compiled_ordinary_slot = vec![None; specs.len()];
        if let Some(schema) = input_schema {
            let mut pending_exprs: Vec<Expr> = Vec::new();
            let mut pending_indices: Vec<usize> = Vec::new();
            let flush_segment =
                |pending_exprs: &mut Vec<Expr>,
                 pending_indices: &mut Vec<usize>,
                 segments: &mut Vec<SharedOrdinarySegment>,
                 slots: &mut [Option<(usize, usize)>]| {
                    if pending_exprs.is_empty() {
                        return;
                    }
                    if let Ok(program) = ExprCompiler::compile(pending_exprs, schema, None) {
                        let seg_idx = segments.len();
                        for (out_idx, &spec_idx) in pending_indices.iter().enumerate() {
                            slots[spec_idx] = Some((seg_idx, out_idx));
                        }
                        segments.push(SharedOrdinarySegment { program });
                    }
                    pending_exprs.clear();
                    pending_indices.clear();
                };
            for (index, spec) in specs.iter().enumerate() {
                let predicate = spec
                    .filter_expr
                    .as_ref()
                    .or_else(|| spec.conditional().map(|c| c.0));
                let compiled_pred = predicate.and_then(|p| CompiledPredicate::compile(p, schema));
                let pred_fallible = predicate.is_some()
                    && compiled_pred.as_ref().is_none_or(|c| !c.is_infallible());
                compiled_filters.push(compiled_pred);
                let ordinary = spec.arg_expr.as_ref().filter(|expr| {
                    predicate.is_none()
                        && !spec.func.is_extended()
                        && !matches!(programs[index], Some(Program::ShiftedSum(_)))
                        && (spec.distinct
                            || !spec.order_by.is_empty()
                            || !matches!(expr, Expr::Column { .. }))
                });
                let conditional_fallible = spec.conditional().is_some_and(|(_, val, _)| {
                    pred_fallible || !goose_function::expr_is_infallible(val, Some(schema))
                });
                let filter_arg_fallible = spec.filter_expr.is_some()
                    && (pred_fallible
                        || spec
                            .arg_expr
                            .as_ref()
                            .is_some_and(|e| !goose_function::expr_is_infallible(e, Some(schema))));
                // Flush before any spec that may itself fail so later shared segments
                // never execute ahead of an earlier spec's error (even under out-of-contract
                // decimal inputs). Preserve `Program::Binary` for fallible arithmetic so
                // chained specs reuse earlier materialized operands and fused decimal products.
                let mut barrier = filter_arg_fallible
                    || conditional_fallible
                    || spec.func.is_extended()
                    || (programs[index].is_some()
                        && spec
                            .arg_expr
                            .as_ref()
                            .is_some_and(|e| !goose_function::expr_is_infallible(e, Some(schema))));
                let fallible_prog = match ordinary {
                    Some(expr) => match ExprCompiler::compile_one(expr, schema, None) {
                        Ok(program) if program.is_infallible() && !barrier => {
                            pending_indices.push(index);
                            pending_exprs.push(expr.clone());
                            None
                        }
                        Ok(program) if program.is_infallible() => {
                            flush_segment(
                                &mut pending_exprs,
                                &mut pending_indices,
                                &mut compiled_ordinary_segments,
                                &mut compiled_ordinary_slot,
                            );
                            pending_indices.push(index);
                            pending_exprs.push(expr.clone());
                            None
                        }
                        Ok(program) => {
                            barrier = true;
                            programs[index].is_none().then_some(program)
                        }
                        Err(_) => {
                            barrier = true;
                            None
                        }
                    },
                    None => None,
                };
                if barrier {
                    flush_segment(
                        &mut pending_exprs,
                        &mut pending_indices,
                        &mut compiled_ordinary_segments,
                        &mut compiled_ordinary_slot,
                    );
                }
                compiled_ordinary_fallible.push(fallible_prog);
            }
            flush_segment(
                &mut pending_exprs,
                &mut pending_indices,
                &mut compiled_ordinary_segments,
                &mut compiled_ordinary_slot,
            );
        }
        (programs.iter().any(Option::is_some)
            || fused_decimal.is_some()
            || compiled_filters.iter().any(Option::is_some)
            || !compiled_ordinary_segments.is_empty()
            || compiled_ordinary_fallible.iter().any(Option::is_some))
        .then(|| Self {
            source: Arc::downgrade(specs),
            programs,
            compiled_filters,
            compiled_ordinary_segments,
            compiled_ordinary_slot,
            compiled_ordinary_fallible,
            fused_decimal,
        })
    }
}

pub fn arguments_for_execution(
    specs: &Arc<Vec<AggSpec>>,
    batch: &RowVector,
    prepared: Option<&PreparedArguments>,
    allow_narrow_decimal: bool,
) -> exn::Result<Vec<Argument>, ExecError> {
    // Rebinding for external aggregation replaces the argument list. Arc::make_mut
    // dissociates this weak reference even when there is only one strong owner.
    let prepared = prepared.filter(|p| p.source.as_ptr() == Arc::as_ptr(specs));
    arguments_with_programs(specs, batch, prepared, allow_narrow_decimal)
}

pub fn arguments(specs: &[AggSpec], batch: &RowVector) -> exn::Result<Vec<Argument>, ExecError> {
    arguments_with_programs(specs, batch, None, true)
}

fn arguments_with_programs<'a>(
    specs: &'a [AggSpec],
    batch: &RowVector,
    prepared: Option<&PreparedArguments>,
    allow_narrow_decimal: bool,
) -> exn::Result<Vec<Argument>, ExecError> {
    let segment_count = prepared.map_or(0, |p| p.compiled_ordinary_segments.len());
    let mut segment_values: Vec<Option<Option<Vec<Vector>>>> = vec![None; segment_count];
    let mut subtotals = TableMap::default();
    let mut masks = Vec::new();
    let mut cache: Vec<(&Expr, Vector)> = Vec::new();
    let mut build = |index: usize,
                     spec: &'a AggSpec,
                     earlier: &[Argument]|
     -> exn::Result<Argument, ExecError> {
        let filter = prepared.and_then(|p| p.compiled_filters.get(index)?.as_ref());
        let selected = spec
            .filter_expr
            .as_ref()
            .map(|pred| {
                let mut ctx = PredicateEvalCtx {
                    batch,
                    masks: &mut masks,
                    cache: &mut cache,
                    specs,
                    earlier,
                };
                predicate_mask(pred, batch.selection.as_ref(), &mut ctx, filter)
            })
            .transpose()?;
        // DISTINCT extended aggregates deduplicate the argument tuple, so they need the
        // extra argument and sort keys as well.
        let extended = spec.func.is_extended() && !spec.has_int_centered_stddev_state();
        if extended || selected.is_some() {
            let value = |expr: Option<&Expr>, dt: &DataType| match (expr, &selected) {
                (None, _) => Ok(Value::Literal(ScalarValue::Int64(1))),
                (Some(_), Some(mask)) if mask.active_count() == 0 => {
                    Ok(Value::Literal(ScalarValue::Null(dt.clone())))
                }
                (Some(Expr::Literal(v)), _) => Ok(Value::Literal(v.clone())),
                (Some(expr), Some(mask)) => compact_value(expr, batch, mask, dt),
                (Some(expr), None) => {
                    crate::expr_eval::eval_expr_with_active(expr, batch, batch.selection.as_ref())
                        .map(Value::Column)
                }
            };
            let arg = value(spec.arg_expr.as_ref(), &spec.input_type)?;
            if extended {
                let extra = spec
                    .extra_arg
                    .as_ref()
                    .map(|expr| value(Some(expr), &spec.extra_type))
                    .transpose()?;
                let order_keys = if matches!(spec.func, AggFunc::Mode | AggFunc::PercentileDisc)
                    && spec.order_by.len() == 1
                {
                    Vec::new()
                } else {
                    spec.ordering()
                        .iter()
                        .map(|s| value(Some(&s.expr), &s.expr.get_type()))
                        .collect::<exn::Result<_, ExecError>>()?
                };
                return Ok(Argument::Extended {
                    order_keys,
                    selected,
                    value: arg,
                    extra,
                });
            }
            return Ok(Argument::Filtered {
                selected: selected.unwrap(),
                value: arg,
                zero: None,
            });
        }

        if let Some((pred, expr, other)) = spec.conditional() {
            // A speculative comparison may fail on an inactive row. The ordinary CASE
            // evaluator retries strictly on the active subset and retains its diagnostics.
            let selection = {
                let mut ctx = PredicateEvalCtx {
                    batch,
                    masks: &mut masks,
                    cache: &mut cache,
                    specs,
                    earlier,
                };
                predicate_mask(pred, batch.selection.as_ref(), &mut ctx, filter)
            };
            if let Ok(selected) = selection {
                let hits = selected.active_count();
                let zero = other
                    .filter(|_| hits < batch.active_rows())
                    .map(|v| v.cast_to(&spec.input_type))
                    .transpose()
                    .map_err(ExecError::from)?;
                let value = if hits == 0 {
                    Value::Literal(ScalarValue::Null(spec.input_type.clone()))
                } else if let Expr::Literal(v) = expr {
                    Value::Literal(v.cast_to(&spec.input_type).map_err(ExecError::from)?)
                } else {
                    let reusable = simple_predicate(expr)
                        && expr.data_type(&batch.schema).map_err(ExecError::from)?
                            == spec.input_type;
                    match reusable
                        .then(|| {
                            eval_cached_arg(
                                expr,
                                batch,
                                batch.selection.as_ref(),
                                &mut cache,
                                specs,
                                earlier,
                            )
                        })
                        .transpose()
                    {
                        Ok(Some(v)) => Value::Column(v),
                        _ => compact_value(expr, batch, &selected, &spec.input_type)?,
                    }
                };
                return Ok(Argument::Filtered {
                    selected,
                    value,
                    zero,
                });
            }
        }
        if let Some(expr @ Expr::BinaryExpr { .. }) = &spec.arg_expr
            && let Some((_, value)) = cache
                .iter()
                .find(|(key, _)| crate::expr_eval::same_fixed_point_operand(key, expr))
        {
            return Ok(Argument::Ordinary(Some(value.clone())));
        }
        if let Some((seg_idx, out_idx)) =
            prepared.and_then(|p| p.compiled_ordinary_slot.get(index).copied().flatten())
        {
            let cached = &mut segment_values[seg_idx];
            let values = match cached {
                Some(v) => v.as_ref(),
                None => {
                    let seg = &prepared
                        .expect("segment prepared")
                        .compiled_ordinary_segments[seg_idx];
                    let computed = match seg.program.try_eval_trusted(batch) {
                        Some(res) => Some(res?),
                        None => None,
                    };
                    cached.insert(computed).as_ref()
                }
            };
            if let Some(values) = values {
                return Ok(Argument::Ordinary(Some(values[out_idx].clone())));
            }
        }
        if let Some(result) = prepared
            .and_then(|p| p.compiled_ordinary_fallible.get(index)?.as_ref())
            .and_then(|program| program.try_eval_one_trusted(batch, batch.selection.as_ref()))
        {
            return Ok(Argument::Ordinary(Some(result?)));
        }
        match prepared.and_then(|p| p.programs[index].as_ref()) {
            Some(Program::ShiftedSum(sum)) => {
                if let Some(value) = sum.evaluate(batch, &mut subtotals) {
                    return Ok(Argument::GlobalSum(value));
                }
            }
            Some(Program::Binary { left, right }) => {
                let Some(Expr::BinaryExpr {
                    op,
                    left: l,
                    right: r,
                    data_type,
                }) = spec.arg_expr.as_ref()
                else {
                    unreachable!()
                };
                if *op == goose_ir::BinaryOp::Mul && matches!(data_type, DataType::Decimal(..)) {
                    let previous = |index: Option<usize>| match earlier.get(index?)? {
                        Argument::Ordinary(Some(v)) => Some(v),
                        _ => None,
                    };
                    if let Some(v) = crate::expr_eval::adjusted_decimal_product(
                        [l, r],
                        [previous(*left), previous(*right)],
                        data_type,
                        batch,
                        batch.selection.as_ref(),
                    ) {
                        return Ok(Argument::Ordinary(Some(v)));
                    }
                }
                let load = |index: Option<usize>, expr: &Expr| match index {
                    None => eval_expr(expr, batch),
                    Some(index) => match &earlier[index] {
                        Argument::Ordinary(Some(v)) => Ok(v.clone()),
                        _ => unreachable!("shared unfiltered arithmetic argument"),
                    },
                };
                let (l, r) = (load(*left, l)?, load(*right, r)?);
                let result = goose_function::FuncRegistry::get()
                    .eval_binary(*op, &l, &r, batch.selection.as_ref(), data_type)
                    .map_err(ExecError::from_function)?;
                return Ok(Argument::Ordinary(Some(result)));
            }
            None => {}
        }
        if !spec.distinct
            && spec.order_by.is_empty()
            && let Some(Expr::Column {
                id,
                qualifier,
                name,
                ..
            }) = spec.arg_expr.as_ref()
            && matches!(
                spec.func,
                AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max | AggFunc::Count
            )
            && let Some(idx) = batch.schema.resolve_column(*id, qualifier.as_deref(), name)
        {
            let schema_dt = &batch.schema.field(idx).data_type;
            let col_vec = &batch.columns[idx];
            let is_narrow_dec = matches!(schema_dt, DataType::Decimal(1..=18, _))
                && col_vec.data_type() == DataType::Int64;
            let passthrough_ok = !is_narrow_dec
                || (allow_narrow_decimal
                    && (spec.func == AggFunc::Count
                        || (super::numeric::NumericAcc::new(spec).is_some()
                            && spec.input_type == *schema_dt)));
            if passthrough_ok {
                return Ok(Argument::Ordinary(Some(col_vec.clone())));
            }
        }
        Ok(Argument::Ordinary(
            spec.arg_expr
                .as_ref()
                .map(|e| eval_expr(e, batch))
                .transpose()?,
        ))
    };
    let mut arguments = Vec::with_capacity(specs.len());
    for (index, spec) in specs.iter().enumerate() {
        arguments.push(build(index, spec, &arguments)?);
    }
    Ok(arguments)
}

/// Candidates only. The vectors must still be identical when both arguments have
/// been evaluated on this batch, including after spill rebinding.
pub fn decimal_pairs(specs: &[AggSpec]) -> Vec<(usize, usize)> {
    if !specs.iter().any(|s| s.func == AggFunc::Avg)
        || !specs.iter().any(|s| s.func == AggFunc::Sum)
    {
        return Vec::new();
    }
    let mut pending = TableMap::<&Expr, usize>::default();
    let mut pairs = Vec::new();
    for (i, spec) in specs.iter().enumerate() {
        if !matches!(spec.func, AggFunc::Sum | AggFunc::Avg)
            || !matches!(spec.input_type, DataType::Decimal(1..=18, _))
            || spec.distinct
            || spec.filter_expr.is_some()
            || !spec.order_by.is_empty()
        {
            continue;
        }
        let Some(column @ Expr::Column { .. }) = &spec.arg_expr else {
            continue;
        };
        if let Some(j) = pending
            .get(column)
            .copied()
            .filter(|&j| specs[j].func != spec.func && specs[j].input_type == spec.input_type)
        {
            pending.remove(column);
            pairs.push(if spec.func == AggFunc::Sum {
                (i, j)
            } else {
                (j, i)
            });
        } else {
            pending.insert(column, i);
        }
    }
    pairs
}

pub fn update_decimal_pairs(
    accs: &mut ColumnarAccs,
    gids: &[u32],
    rows: &[usize],
    args: &[Argument],
) -> (Vec<bool>, Option<numeric::DecimalGroupCounts>) {
    let mut handled = Vec::new();
    let mut group_counts = None;
    for &(sum, avg) in &accs.decimal_pairs {
        let (Argument::Ordinary(Some(a)), Argument::Ordinary(Some(b))) = (&args[sum], &args[avg])
        else {
            continue;
        };
        let a_id = a.storage_identity();
        if a_id.is_none() || a_id != b.storage_identity() {
            continue;
        }
        let Vector::Flat(flat) = a else {
            continue;
        };
        let Ok([TypedAccCol::Numeric(sum_col), TypedAccCol::Numeric(avg_col)]) =
            accs.cols.get_disjoint_mut([sum, avg])
        else {
            continue;
        };
        if let Some(counts) = sum_col.update_decimal_pair(avg_col, flat, gids, rows) {
            // With no NULLs, this argument counted every selected group ID.
            if group_counts.is_none() && flat.nulls().is_none() {
                group_counts = Some(counts);
            }
            if handled.is_empty() {
                handled.resize(args.len(), false);
            }
            handled[sum] = true;
            handled[avg] = true;
        }
    }
    (handled, group_counts)
}

// Argument evaluation has completed, including any errors in later rows.
// With no grouping keys a decisive value applies to all remaining input.
fn update_global_value(
    state: &mut extended::ExtendedAgg,
    func: AggFunc,
    value: &Value,
    selected: Option<&SelectivityVector>,
    n: usize,
    rows: &[usize],
) {
    if state.is_decided() {
        return;
    }
    if rows.is_empty()
        && selected.is_none()
        && func != AggFunc::AnyValue
        && let Value::Column(column) = value
        && let Vector::Flat(FlatVector::Boolean { values, nulls }) = column
        && values.len() == n
    {
        if let Some(result) = reduce_bools(values, nulls.as_ref(), func == AggFunc::BoolAnd) {
            state.add(&ScalarValue::Boolean(result), None);
        }
        return;
    }
    for i in 0..n {
        let row = if rows.is_empty() { i } else { rows[i] };
        if selected.is_none_or(|mask| mask.is_selected(row)) {
            state.add(&value.scalar_at(row), None);
            if state.is_decided() {
                break;
            }
        }
    }
}

/// Reduce a whole boolean column without materializing a scalar per row.
/// A word with no valid lanes contributes nothing, including at the tail.
pub fn reduce_bools(values: &Bitmap, nulls: Option<&Bitmap>, and: bool) -> Option<bool> {
    let Some(valid) = nulls else {
        return (!values.is_empty()).then(|| {
            if and {
                values.all_set()
            } else {
                values.any_set()
            }
        });
    };
    let mut seen = false;
    for word in 0..valid.num_words() {
        let mask = valid.get_word(word);
        seen |= mask != 0;
        let bits = values.get_word(word);
        let decisive = if and { !bits } else { bits };
        if decisive & mask != 0 {
            return Some(!and);
        }
    }
    seen.then_some(and)
}

/// Work done by ARG_MIN / ARG_MAX updates on the current thread. Tests read
/// these counts to check that losing rows never materialize scalars.
#[cfg(feature = "test-utils")]
pub mod arg_stats {
    use std::cell::Cell;

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub struct ArgStats {
        /// Candidate rows ranked by borrowed typed ordering keys.
        pub ranked_rows: u64,
        /// Batch scans of an ordering key.
        pub scans: u64,
        /// Accumulators that reused another accumulator's batch scan.
        pub shared_scans: u64,
        /// Group states replaced by a strictly better row.
        pub updates: u64,
        /// `Value::scalar_at` calls while updating ARG_MIN / ARG_MAX.
        pub scalar_at: u64,
        /// Ordering keys materialized as scalars.
        pub key_scalars: u64,
        /// Probe steps spent mapping group IDs to window-local groups.
        pub probes: u64,
        /// Windows whose colliding group IDs fell back to row-at-a-time updates.
        pub probe_fallbacks: u64,
        /// Candidate rows offered to their group's state one at a time.
        pub unranked_rows: u64,
        /// The most ranking scratch one batch update allocated, in bytes.
        pub scratch_bytes: u64,
    }

    thread_local! {
        static STATS: Cell<ArgStats> = Cell::new(ArgStats::default());
    }

    pub fn record(update: impl FnOnce(&mut ArgStats)) {
        STATS.with(|stats| {
            let mut next = stats.get();
            update(&mut next);
            stats.set(next);
        });
    }

    pub fn take() -> ArgStats {
        STATS.with(Cell::take)
    }
}

/// Rows ranked per window. Every ARG_MIN / ARG_MAX scratch buffer holds at most
/// one entry per window row, so the scratch has a fixed bound for any batch size
/// and any number of groups. Callers reserve [`arg_scratch_bytes`] for it.
pub const ARG_WINDOW: usize = 1024;

/// Probe steps a window may spend mapping its group IDs before it falls back
/// to row-at-a-time updates. Half-full linear probing averages under two steps.
pub const ARG_PROBE_BUDGET: usize = 8;

/// Whether [`update_with`] ranks `spec` with typed keys when it may allocate
/// ranking scratch.
pub fn ranks(spec: &AggSpec) -> bool {
    matches!(spec.func, AggFunc::ArgMin | AggFunc::ArgMax) && !spec.distinct
}

/// The bytes [`update_with`] allocates to rank the ARG_MIN / ARG_MAX
/// accumulators among `specs` over `rows` input rows: one entry per ranked
/// accumulator, plus the window buffers of [`BatchGroups`] and one winner per
/// window row when `grouped`. A global aggregate keeps its single winner on the
/// stack. Callers that cannot reserve these bytes pass `rank_args = false`,
/// which updates the same accumulators row at a time without any scratch.
pub fn arg_scratch_bytes(specs: &[AggSpec], rows: usize, grouped: bool) -> usize {
    let count = specs.iter().filter(|s| ranks(s)).count();
    if count == 0 || rows == 0 {
        return 0;
    }
    let inputs = count * size_of::<ArgInput<'static>>();
    if !grouped {
        return inputs;
    }
    let window = rows.min(ARG_WINDOW);
    inputs + BatchGroups::bytes(window) + window * size_of::<Option<(usize, usize)>>()
}

/// Input positions of one batch and the table group of each.
#[derive(Clone, Copy)]
pub struct BatchRows<'a> {
    pub n: usize,
    pub gids: Option<&'a [u32]>,
    pub rows: &'a [usize],
}

impl BatchRows<'_> {
    fn row(&self, position: usize) -> usize {
        if self.rows.is_empty() {
            position
        } else {
            self.rows[position]
        }
    }

    pub fn group(&self, position: usize) -> usize {
        self.gids.map_or(0, |gids| gids[position] as usize)
    }
}

/// Dense window-local indexes of the groups one window touches. The buffers
/// are sized once per batch for its largest window and reused by every window.
pub struct BatchGroups {
    /// Open-addressing slots holding window-local groups; u32::MAX when empty.
    probe: Vec<u32>,
    /// Window-local group of each window position.
    pub local: Vec<u32>,
    /// Table group of each window-local group, unless indexed directly.
    pub groups: Vec<u32>,
    /// A table with no more groups than the window indexes them directly.
    pub direct: bool,
    /// The number of window-local groups.
    pub width: usize,
}

impl BatchGroups {
    /// Probe slots for a window of `rows` rows, at load factor <= 1/2.
    fn slots(rows: usize) -> usize {
        (rows * 2).next_power_of_two().max(2)
    }

    /// The bytes [`Self::with_window`] allocates.
    pub fn bytes(window: usize) -> usize {
        (Self::slots(window) + 2 * window) * size_of::<u32>()
    }

    pub fn with_window(window: usize) -> Self {
        Self {
            probe: Vec::with_capacity(Self::slots(window)),
            local: Vec::with_capacity(window),
            groups: Vec::with_capacity(window),
            direct: true,
            width: 0,
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn allocated(&self) -> usize {
        (self.probe.capacity() + self.local.capacity() + self.groups.capacity()) * size_of::<u32>()
    }

    /// The table group of window-local group `local`.
    pub fn group(&self, local: usize) -> usize {
        if self.direct {
            local
        } else {
            self.groups[local] as usize
        }
    }

    /// Maps the group IDs of one window in first-seen order. Returns false
    /// when colliding IDs exhaust the probe budget.
    pub fn map(&mut self, gids: &[u32], table_groups: usize) -> bool {
        self.local.clear();
        self.direct = table_groups <= gids.len();
        if self.direct {
            self.local.extend_from_slice(gids);
            self.width = table_groups;
            return true;
        }
        let slots = Self::slots(gids.len());
        let bits = slots.trailing_zeros();
        self.probe.clear();
        self.probe.resize(slots, u32::MAX);
        self.groups.clear();
        let budget = gids.len() * ARG_PROBE_BUDGET;
        let mut spent = 0;
        for &gid in gids {
            let hash = u64::from(gid).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut at = (hash >> (64 - bits)) as usize;
            loop {
                if spent == budget {
                    #[cfg(feature = "test-utils")]
                    arg_stats::record(|s| s.probes += spent as u64);
                    return false;
                }
                spent += 1;
                match self.probe[at] {
                    u32::MAX => {
                        let index = self.groups.len() as u32;
                        self.probe[at] = index;
                        self.local.push(index);
                        self.groups.push(gid);
                        break;
                    }
                    index if self.groups[index as usize] == gid => {
                        self.local.push(index);
                        break;
                    }
                    _ => at = (at + 1) & (slots - 1),
                }
            }
        }
        #[cfg(feature = "test-utils")]
        arg_stats::record(|s| s.probes += spent as u64);
        self.width = self.groups.len();
        true
    }
}

/// The rows of one window whose ordering key is non-NULL.
pub struct Candidates<'a> {
    batch: BatchRows<'a>,
    window: std::ops::Range<usize>,
    selected: Option<&'a SelectivityVector>,
    /// A NULL literal ordering key admits no row.
    none: bool,
    /// None for a literal key; otherwise the key vector and compacted offsets.
    order: Option<(&'a Vector, Option<&'a [usize]>)>,
    flat_valid: Option<Option<&'a Bitmap>>,
}

impl<'a> Candidates<'a> {
    pub fn new(input: &ArgInput<'a>, batch: BatchRows<'a>, window: std::ops::Range<usize>) -> Self {
        let source = |value: &'a Value| match value {
            Value::Literal(_) => None,
            Value::Column(v) => Some((v, None)),
            Value::Compact { vector, offsets } => Some((vector, Some(offsets.as_slice()))),
        };
        let literal_null = |value: &Value| matches!(value, Value::Literal(v) if v.is_null());
        let order = source(input.order);
        Self {
            batch,
            window,
            selected: input.selected,
            none: literal_null(input.order),
            order,
            flat_valid: match order {
                Some((Vector::Flat(flat), _)) => Some(flat.nulls()),
                _ => None,
            },
        }
    }

    /// The key index of `position`, or None when the row does not qualify.
    /// Dictionary keys index their values.
    #[inline]
    fn index(&self, position: usize) -> Option<usize> {
        let row = self.batch.row(position);
        if self.selected.is_some_and(|mask| !mask.is_selected(row)) {
            return None;
        }
        let Some((order, offsets)) = self.order else {
            return Some(0);
        };
        let at = offsets.map_or(row, |offsets| offsets[row]);
        match self.flat_valid {
            Some(valid) => valid.is_none_or(|bits| bits.is_set(at)).then_some(at),
            None => order.decoded_row(at).map(|row| match row {
                goose_vector::DecodedRow::Flat(_, index) => index,
                goose_vector::DecodedRow::Constant(_) => 0,
            }),
        }
    }
}

/// ARG_MIN / ARG_MAX ordering keys borrowed from one batch. Comparisons agree
/// with `ScalarValue` order, so they match the per-row scalar path exactly.
pub trait RankKeys {
    /// Keeps the first strictly best `(position, key index)` of each
    /// window-local group.
    fn rank(
        &self,
        candidates: &Candidates<'_>,
        groups: Option<&BatchGroups>,
        min: bool,
        best: &mut [Option<(usize, usize)>],
    );

    /// Whether key `index` strictly beats a group's current key. None when the
    /// state holds a different kind of scalar.
    fn beats(&self, index: usize, current: &ScalarValue, min: bool) -> Option<bool>;

    fn scalar(&self, index: usize) -> ScalarValue;

    /// Whether every row has the same key, so a global aggregate keeps the
    /// first candidate of a batch.
    fn is_constant(&self) -> bool;
}

pub struct Keys<T, K, C, M> {
    key: K,
    cmp: C,
    make: M,
    constant: bool,
    _key: std::marker::PhantomData<fn() -> T>,
}

impl<T, K, C, M> RankKeys for Keys<T, K, C, M>
where
    T: Ord,
    K: Fn(usize) -> T,
    C: Fn(usize, &ScalarValue) -> Option<std::cmp::Ordering>,
    M: Fn(usize) -> ScalarValue,
{
    fn rank(
        &self,
        candidates: &Candidates<'_>,
        groups: Option<&BatchGroups>,
        min: bool,
        best: &mut [Option<(usize, usize)>],
    ) {
        if candidates.none {
            return;
        }
        let start = candidates.window.start;
        for position in candidates.window.clone() {
            let Some(index) = candidates.index(position) else {
                continue;
            };
            #[cfg(feature = "test-utils")]
            arg_stats::record(|s| s.ranked_rows += 1);
            let local = groups.map_or(0, |g| g.local[position - start] as usize);
            let slot = &mut best[local];
            let next = (self.key)(index);
            // Strict comparisons keep the first row on ties in both directions.
            if slot.is_none_or(|(_, prev)| {
                let prev = (self.key)(prev);
                if min { next < prev } else { next > prev }
            }) {
                *slot = Some((position, index));
            }
            // A later row ties a constant key, so a global ranking stops here.
            if self.constant && groups.is_none() {
                break;
            }
        }
    }

    fn beats(&self, index: usize, current: &ScalarValue, min: bool) -> Option<bool> {
        (self.cmp)(index, current).map(|order| if min { order.is_lt() } else { order.is_gt() })
    }

    fn scalar(&self, index: usize) -> ScalarValue {
        (self.make)(index)
    }

    fn is_constant(&self) -> bool {
        self.constant
    }
}

/// Passes typed keys to `visit` without boxing them.
pub fn keys<T: Ord, R>(
    key: impl Fn(usize) -> T,
    cmp: impl Fn(usize, &ScalarValue) -> Option<std::cmp::Ordering>,
    make: impl Fn(usize) -> ScalarValue,
    visit: impl FnOnce(&dyn RankKeys) -> R,
) -> R {
    visit(&Keys {
        key,
        cmp,
        make,
        constant: false,
        _key: std::marker::PhantomData,
    })
}

fn constant_keys<R>(value: &ScalarValue, visit: impl FnOnce(&dyn RankKeys) -> R) -> R {
    visit(&Keys {
        key: move |_: usize| value,
        cmp: move |_: usize, s: &ScalarValue| Some(value.cmp(s)),
        make: move |_: usize| value.clone(),
        constant: true,
        _key: std::marker::PhantomData,
    })
}

/// Passes the keys of the base vector of a (possibly dictionary-encoded)
/// ordering key to `visit`. The keys borrow the batch and allocate nothing.
pub fn with_order_keys<R>(order: &Value, visit: impl FnOnce(&dyn RankKeys) -> R) -> R {
    use goose_ir::types::OrderedF32;
    use goose_ir::types::OrderedF64;

    let base = match order {
        Value::Literal(value) => return constant_keys(value, visit),
        Value::Column(vector) | Value::Compact { vector, .. } => vector,
    };
    let flat = match base {
        Vector::Flat(flat) => flat,
        Vector::Dictionary(dict) => dict.values.as_ref(),
        Vector::Constant(c) => return constant_keys(c.value(), visit),
    };
    let make = move |i| flat.get_scalar(i);
    goose_vector::macroweave::splice!(Kind in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Date32, TimestampMicros] {
        match flat {
            #(FlatVector::Kind { values, .. } => keys(
                move |i| values[i],
                move |i, s| match s {
                    ScalarValue::Kind(v) => Some(values[i].cmp(v)),
                    _ => None,
                },
                make,
                visit,
            ),)*
            FlatVector::Decimal128 { values, scale, .. } => keys(
                move |i| values[i],
                move |i, s| match s {
                    ScalarValue::Decimal128(v, _, t) => {
                        Some(goose_ir::decimal::compare(values[i], *scale, *v, *t))
                    }
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Boolean { values, .. } => keys(
                move |i| values.is_set(i),
                move |i, s| match s {
                    ScalarValue::Boolean(v) => Some(values.is_set(i).cmp(v)),
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Float32 { values, .. } => keys(
                move |i| OrderedF32(values[i]),
                move |i, s| match s {
                    ScalarValue::Float32(v) => Some(OrderedF32(values[i]).cmp(&OrderedF32(*v))),
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Float64 { values, .. } => keys(
                move |i| OrderedF64(values[i]),
                move |i, s| match s {
                    ScalarValue::Float64(v) => Some(OrderedF64(values[i]).cmp(&OrderedF64(*v))),
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Utf8 { views, buffers, .. } => keys(
                move |i| views[i].as_str(buffers),
                move |i, s| match s {
                    ScalarValue::Utf8(v) => Some(views[i].as_str(buffers).cmp(v.as_str())),
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Binary { views, buffers, .. } => keys(
                move |i| views[i].0.as_bytes(buffers),
                move |i, s| match s {
                    ScalarValue::Binary(v) => Some(views[i].0.as_bytes(buffers).cmp(v.as_slice())),
                    _ => None,
                },
                make,
                visit,
            ),
            FlatVector::Variant { slices, arena, .. } => keys(
                move |i| slices[i].as_variant(arena.as_slice()),
                move |i, s| match s {
                    ScalarValue::Variant(v) => {
                        Some(slices[i].as_variant(arena.as_slice()).cmp(&v.as_ref()))
                    }
                    _ => None,
                },
                make,
                visit,
            ),
        }
    })
}

/// One ARG_MIN / ARG_MAX accumulator of a batch.
pub struct ArgInput<'a> {
    pub column: usize,
    pub min: bool,
    pub input_type: &'a DataType,
    pub value: &'a Value,
    pub order: &'a Value,
    pub selected: Option<&'a SelectivityVector>,
    /// Accumulators with the same key rank the batch once together.
    pub share: Option<(goose_vector::VectorIdentity, bool)>,
}

impl<'a> ArgInput<'a> {
    pub fn new(
        column: usize,
        spec: &'a AggSpec,
        value: &'a Value,
        order: &'a Value,
        selected: Option<&'a SelectivityVector>,
    ) -> Self {
        let min = spec.func == AggFunc::ArgMin;
        // Accumulators without a filter share one ranking whenever they use
        // the same ordering key vector and direction, because NULL payloads
        // do not disqualify a row.
        let share = match order {
            Value::Column(order) if selected.is_none() => {
                order.storage_identity().map(|id| (id, min))
            }
            _ => None,
        };
        Self {
            column,
            min,
            input_type: &spec.input_type,
            value,
            order,
            selected,
            share,
        }
    }

    /// Orders the accumulators that share a ranking next to each other. Every
    /// other accumulator has a key of its own.
    fn cluster_key(&self) -> (bool, Option<goose_vector::VectorIdentity>, bool, usize) {
        match self.share {
            Some((key, min)) => (false, Some(key), min, 0),
            None => (true, None, false, self.column),
        }
    }

    /// Replaces the state of `group` when the row at `position` strictly beats
    /// it. Only a winner materializes its payload and key, and only a changed
    /// state adjusts the tracked memory.
    fn apply(
        &self,
        col: &mut TypedAccCol,
        keys: &dyn RankKeys,
        group: usize,
        (position, index): (usize, usize),
        batch: BatchRows<'_>,
    ) {
        let TypedAccCol::Fallback(slots) = col else {
            unreachable!("ARG_MIN and ARG_MAX keep row states")
        };
        let typed = match &(**slots)[group] {
            AggSlot::Extended(state) => match state.arg_order() {
                Some(None) => Some(true),
                Some(Some(current)) => keys.beats(index, current, self.min),
                None => None,
            },
            _ => None,
        };
        let row = batch.row(position);
        match typed {
            Some(false) => {}
            Some(true) => slots.update(group, |slot| {
                let AggSlot::Extended(state) = slot else {
                    unreachable!("checked above")
                };
                #[cfg(feature = "test-utils")]
                arg_stats::record(|s| {
                    s.updates += 1;
                    s.scalar_at += 1;
                    s.key_scalars += 1;
                });
                state.set_arg_winner(self.value.scalar_at(row), keys.scalar(index));
            }),
            None => self.add_row(col, group, row),
        }
    }

    /// The scalar path for a state of another scalar kind.
    fn add_row(&self, col: &mut TypedAccCol, group: usize, row: usize) {
        let TypedAccCol::Fallback(slots) = col else {
            unreachable!("ARG_MIN and ARG_MAX keep row states")
        };
        slots.update(group, |slot| match slot {
            AggSlot::Extended(state) => {
                state.add_input(self.value, Some(self.order), row, self.input_type)
            }
            other => other.add_row(
                self.value.scalar_at(row),
                Some(self.order.scalar_at(row)),
                Vec::new(),
            ),
        });
    }

    /// Offers each candidate row in `positions` to its group's state, one at
    /// a time and without scratch. Rows outside the filter are skipped before
    /// their compacted payload or key is read, keys are compared borrowed, and
    /// only a row that beats the state materializes its payload and key.
    fn update_rows(&self, col: &mut TypedAccCol, batch: BatchRows<'_>, positions: Range<usize>) {
        with_order_keys(self.order, |keys| {
            let candidates = Candidates::new(self, batch, positions.clone());
            if candidates.none {
                return;
            }
            for position in positions {
                let Some(index) = candidates.index(position) else {
                    continue;
                };
                #[cfg(feature = "test-utils")]
                arg_stats::record(|s| s.unranked_rows += 1);
                self.apply(col, keys, batch.group(position), (position, index), batch);
                // A later row ties a constant key, so a global state is settled.
                if keys.is_constant() && batch.gids.is_none() {
                    break;
                }
            }
        });
    }
}

/// The runs of sorted `inputs` that share one ranking.
fn clusters<'s>(inputs: &'s [ArgInput<'_>]) -> impl Iterator<Item = Range<usize>> + 's {
    let mut start = 0;
    std::iter::from_fn(move || {
        let lead = inputs.get(start)?;
        let len = match lead.share {
            Some(_) => inputs[start..]
                .iter()
                .take_while(|input| input.share == lead.share)
                .count(),
            None => 1,
        };
        start += len;
        Some(start - len..start)
    })
}

/// Ranks `window` once for the accumulators `members` and offers each
/// window-local group's winner to every member. `best` starts empty.
fn rank_cluster(
    cols: &mut [TypedAccCol],
    members: &[ArgInput<'_>],
    batch: BatchRows<'_>,
    window: Range<usize>,
    groups: Option<&BatchGroups>,
    best: &mut [Option<(usize, usize)>],
) {
    let lead = &members[0];
    with_order_keys(lead.order, |keys| {
        keys.rank(
            &Candidates::new(lead, batch, window),
            groups,
            lead.min,
            best,
        );
        #[cfg(feature = "test-utils")]
        arg_stats::record(|s| {
            s.scans += 1;
            s.shared_scans += (members.len() - 1) as u64;
        });
        for input in members {
            let col = &mut cols[input.column];
            for (local, winner) in best.iter().enumerate() {
                if let Some(winner) = *winner {
                    let group = groups.map_or(0, |g| g.group(local));
                    input.apply(col, keys, group, winner, batch);
                }
            }
        }
    });
}

/// Updates every ARG_MIN / ARG_MAX accumulator of one batch. A global
/// aggregate ranks the batch into one winner on the stack. A grouped one ranks
/// window by window into buffers that [`arg_scratch_bytes`] accounts for.
fn update_arg_extrema(
    cols: &mut [TypedAccCol],
    inputs: &mut Vec<ArgInput<'_>>,
    batch: BatchRows<'_>,
) {
    if inputs.is_empty() || batch.n == 0 {
        return;
    }
    // An unstable sort allocates nothing; only shared rankings have equal keys.
    inputs.sort_unstable_by_key(ArgInput::cluster_key);
    #[cfg(feature = "test-utils")]
    let inputs_bytes = inputs.capacity() * size_of::<ArgInput<'_>>();
    let Some(gids) = batch.gids else {
        #[cfg(feature = "test-utils")]
        arg_stats::record(|s| s.scratch_bytes = s.scratch_bytes.max(inputs_bytes as u64));
        for members in clusters(inputs) {
            rank_cluster(cols, &inputs[members], batch, 0..batch.n, None, &mut [None]);
        }
        return;
    };
    let table_groups = match &cols[inputs[0].column] {
        TypedAccCol::Fallback(slots) => slots.len(),
        _ => unreachable!("ARG_MIN and ARG_MAX keep row states"),
    };
    let window_rows = batch.n.min(ARG_WINDOW);
    let mut groups = BatchGroups::with_window(window_rows);
    let mut best = Vec::with_capacity(window_rows);
    #[cfg(feature = "test-utils")]
    arg_stats::record(|s| {
        let winners = best.capacity() * size_of::<Option<(usize, usize)>>();
        let bytes = (inputs_bytes + groups.allocated() + winners) as u64;
        s.scratch_bytes = s.scratch_bytes.max(bytes);
    });
    for start in (0..batch.n).step_by(ARG_WINDOW) {
        let window = start..(start + ARG_WINDOW).min(batch.n);
        if !groups.map(&gids[window.clone()], table_groups) {
            #[cfg(feature = "test-utils")]
            arg_stats::record(|s| s.probe_fallbacks += 1);
            for input in inputs.iter() {
                input.update_rows(&mut cols[input.column], batch, window.clone());
            }
            continue;
        }
        for members in clusters(inputs) {
            best.clear();
            best.resize(groups.width, None);
            let members = &inputs[members];
            rank_cluster(
                cols,
                members,
                batch,
                window.clone(),
                Some(&groups),
                &mut best,
            );
        }
    }
}

/// [`update_with`] ranking without a memory pool, as tests do.
#[cfg(feature = "test-utils")]
pub fn update(
    accs: &mut ColumnarAccs,
    n: usize,
    gids: Option<&[u32]>,
    rows: &[usize],
    args: &[Argument],
) {
    update_with(accs, n, gids, rows, args, true);
}

/// Updates the accumulators with one batch. ARG_MIN / ARG_MAX rank the batch
/// with typed keys only when `rank_args` says the caller reserved
/// [`arg_scratch_bytes`]. Otherwise each
/// candidate row is offered to its group's state with borrowed keys, which
/// needs no scratch and materializes only winners.
pub fn update_with(
    accs: &mut ColumnarAccs,
    n: usize,
    gids: Option<&[u32]>,
    rows: &[usize],
    args: &[Argument],
    rank_args: bool,
) {
    let mut matched = Vec::new();
    let mut groups = Vec::new();
    // An empty batch ranks nothing, so it allocates nothing either.
    let rank_args = rank_args && n > 0;
    let mut arg_inputs = if rank_args {
        Vec::with_capacity(accs.specs.iter().filter(|s| ranks(s)).count())
    } else {
        Vec::new()
    };
    let (handled, group_counts) = if let Some(gids) = gids.filter(|_| n >= 512) {
        update_decimal_pairs(accs, gids, rows, args)
    } else {
        (Vec::new(), None)
    };
    for (i, arg) in args.iter().enumerate() {
        if handled.get(i) == Some(&true) {
            continue;
        }
        let col = &mut accs.cols[i];
        let spec = &accs.specs[i];
        let (selected, value, zero) = match arg {
            Argument::GlobalSum(subtotal) => {
                debug_assert!(gids.is_none());
                let TypedAccCol::SumI64 { sums, has_val } = col else {
                    unreachable!("signed SUM state")
                };
                if let Some(value) = subtotal {
                    sums[0] = sums[0].saturating_add(*value);
                    has_val[0] = 1;
                }
                continue;
            }
            Argument::Filtered {
                selected,
                value,
                zero,
            } => (selected, value, zero),
            Argument::Extended {
                order_keys,
                selected,
                value,
                extra,
            } => {
                let TypedAccCol::Fallback(slots) = col else {
                    unreachable!()
                };
                // New groups already have an empty slot. For small group sets,
                // checking all states once can avoid visiting every input row.
                if gids.is_some()
                    && slots.len() < n
                    && matches!(
                        spec.func,
                        AggFunc::AnyValue | AggFunc::BoolAnd | AggFunc::BoolOr
                    )
                    && slots
                        .iter()
                        .all(|slot| matches!(slot, AggSlot::Extended(state) if state.is_decided()))
                {
                    continue;
                }
                if gids.is_none()
                    && order_keys.is_empty()
                    && matches!(
                        spec.func,
                        AggFunc::AnyValue | AggFunc::BoolAnd | AggFunc::BoolOr
                    )
                    && let [AggSlot::Extended(state)] = slots.as_mut_slice()
                {
                    update_global_value(state, spec.func, value, selected.as_ref(), n, rows);
                    continue;
                }
                if ranks(spec)
                    && order_keys.is_empty()
                    && let Some(order) = extra
                {
                    let input = ArgInput::new(i, spec, value, order, selected.as_ref());
                    if rank_args {
                        arg_inputs.push(input);
                    } else {
                        input.update_rows(col, BatchRows { n, gids, rows }, 0..n);
                    }
                    continue;
                }
                for i in 0..n {
                    let row = if rows.is_empty() { i } else { rows[i] };
                    if selected.as_ref().is_some_and(|mask| !mask.is_selected(row)) {
                        continue;
                    }
                    let group = gids.map_or(0, |g| g[i] as usize);
                    if let AggSlot::Extended(state) = &mut slots[group]
                        && (order_keys.is_empty() || !state.needs_order_keys())
                    {
                        state.add_input(value, extra.as_ref(), row, &spec.input_type);
                        continue;
                    }
                    slots[group].add_row(
                        value.scalar_at(row),
                        extra.as_ref().map(|v| v.scalar_at(row)),
                        order_keys.iter().map(|k| k.scalar_at(row)).collect(),
                    );
                }
                continue;
            }
            Argument::Ordinary(v) => {
                match (gids, v, &group_counts, col) {
                    (Some(_), None, Some(seen), TypedAccCol::Count(counts))
                        if spec.arg_expr.is_none() =>
                    {
                        for (count, n) in counts.iter_mut().zip(seen) {
                            *count += n;
                        }
                    }
                    (Some(g), _, _, col) => col.update_grouped(spec, g, rows, v.as_ref()),
                    (None, _, _, col) => col.update_global(spec, n, rows, v.as_ref()),
                }
                continue;
            }
        };
        if let TypedAccCol::SumI64 { sums, has_val } = &mut *col {
            if let Some(groups) = gids {
                if selected.is_empty_selection() && zero.is_some() {
                    for &g in groups {
                        has_val[g as usize] = 1;
                    }
                    continue;
                }
                if matches!(
                    value,
                    Value::Literal(ScalarValue::Int64(1) | ScalarValue::Int32(1))
                ) {
                    if zero.is_some() {
                        for &g in groups {
                            has_val[g as usize] = 1;
                        }
                    }
                    if rows.is_empty() {
                        for r in selected.iter_selected() {
                            let g = groups[r] as usize;
                            sums[g] = sums[g].saturating_add(1);
                            has_val[g] = 1;
                        }
                    } else {
                        for (i, &g) in groups.iter().enumerate() {
                            if selected.is_selected(rows[i]) {
                                let g = g as usize;
                                sums[g] = sums[g].saturating_add(1);
                                has_val[g] = 1;
                            }
                        }
                    }
                    continue;
                }
            } else if matches!(
                value,
                Value::Literal(ScalarValue::Int64(1) | ScalarValue::Int32(1))
            ) || (selected.is_empty_selection() && zero.is_some())
            {
                let hits = selected.active_count();
                sums[0] = sums[0].saturating_add(hits as i128);
                has_val[0] |= u8::from(hits > 0 || (n > 0 && zero.is_some()));
                continue;
            }
        }
        matched.clear();
        groups.clear();
        // Exact SUM needs one zero to mark a nonempty ELSE branch. Floating point
        // retains its input order, including signed zero.
        let single_zero = rows.is_empty()
            && gids.is_none()
            && n == selected.len()
            && matches!(
                zero,
                Some(
                    ScalarValue::Int32(0) | ScalarValue::Int64(0) | ScalarValue::Decimal128(0, ..)
                )
            );
        if let Some(zero) = zero
            .as_ref()
            .filter(|_| single_zero && selected.active_count() < n)
        {
            col.add_scalar_at(0, zero);
        }
        let mut visit = |r: usize, g: u32, hit: bool| {
            if !hit {
                if let Some(zero) = zero {
                    col.add_scalar_at(g as usize, zero);
                }
                return;
            }
            match value {
                Value::Literal(v) => {
                    if let (
                        TypedAccCol::SumI64 { sums, has_val },
                        ScalarValue::Int64(1) | ScalarValue::Int32(1),
                    ) = (&mut *col, v)
                    {
                        sums[g as usize] = sums[g as usize].saturating_add(1);
                        has_val[g as usize] = 1;
                    } else {
                        col.add_scalar_at(g as usize, v);
                    }
                }
                Value::Column(_) => {
                    matched.push(r);
                    if gids.is_some() {
                        groups.push(g);
                    }
                }
                Value::Compact { offsets, .. } => {
                    matched.push(offsets[r]);
                    if gids.is_some() {
                        groups.push(g);
                    }
                }
            }
        };
        if rows.is_empty() && (zero.is_none() || single_zero) {
            for r in selected.iter_selected() {
                visit(r, gids.map_or(0, |g| g[r]), true);
            }
        } else {
            for i in 0..n {
                let r = if rows.is_empty() { i } else { rows[i] };
                visit(r, gids.map_or(0, |g| g[i]), selected.is_selected(r));
            }
        }
        if !matched.is_empty() {
            let (Value::Column(vector) | Value::Compact { vector, .. }) = value else {
                unreachable!()
            };
            if gids.is_some() {
                col.update_grouped(spec, &groups, &matched, Some(vector));
            } else {
                col.update_global(spec, matched.len(), &matched, Some(vector));
            }
        }
    }
    update_arg_extrema(&mut accs.cols, &mut arg_inputs, BatchRows { n, gids, rows });
}
