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
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::hash::TableMap;
use goose_vector::SelectivityVector;
use goose_vector::concrete::Int8Type;
use goose_vector::concrete::Int16Type;
use goose_vector::concrete::Int32Type;

use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::expr_eval::eval_on_rows;
use crate::expr_eval::filter_with;
use crate::expr_eval::simple_predicate;
use crate::operators::hash_agg::AggFunc;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::Arc;
use crate::operators::hash_agg::Bitmap;
use crate::operators::hash_agg::ColumnarAccs;
use crate::operators::hash_agg::DataType;
use crate::operators::hash_agg::Expr;
use crate::operators::hash_agg::FlatVector;
use crate::operators::hash_agg::MutableBitmap;
use crate::operators::hash_agg::RowVector;
use crate::operators::hash_agg::ScalarValue;
use crate::operators::hash_agg::Schema;
use crate::operators::hash_agg::Vector;
#[cfg(feature = "test-utils")]
pub use crate::operators::hash_agg::arg_extrema::ARG_PROBE_BUDGET;
#[cfg(feature = "test-utils")]
pub use crate::operators::hash_agg::arg_extrema::ARG_WINDOW;
#[cfg(feature = "test-utils")]
pub use crate::operators::hash_agg::arg_extrema::ArgInput;
#[cfg(feature = "test-utils")]
pub use crate::operators::hash_agg::arg_extrema::BatchGroups;
#[cfg(feature = "test-utils")]
pub use crate::operators::hash_agg::arg_extrema::BatchRows;
#[cfg(feature = "test-utils")]
pub use crate::operators::hash_agg::arg_extrema::Candidates;
#[cfg(feature = "test-utils")]
pub use crate::operators::hash_agg::arg_extrema::Keys;
#[cfg(feature = "test-utils")]
pub use crate::operators::hash_agg::arg_extrema::RankKeys;
pub use crate::operators::hash_agg::arg_extrema::arg_scratch_bytes;
pub(crate) use crate::operators::hash_agg::arg_extrema::has_headroom;
#[cfg(feature = "test-utils")]
pub use crate::operators::hash_agg::arg_extrema::keys;
#[cfg(feature = "test-utils")]
pub use crate::operators::hash_agg::arg_extrema::ranks;
#[cfg(feature = "test-utils")]
pub use crate::operators::hash_agg::arg_extrema::update;
pub use crate::operators::hash_agg::arg_extrema::update_with;
#[cfg(feature = "test-utils")]
pub use crate::operators::hash_agg::arg_extrema::with_order_keys;
use crate::operators::hash_agg::eval_expr;
use crate::operators::hash_agg::extended;
use crate::operators::hash_agg::numeric::wide_decimal::DecimalGroupCounts;
use crate::operators::hash_agg::slot::TypedAccCol;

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
    pub(crate) fn scalar_at(&self, row: usize) -> ScalarValue {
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

    pub(crate) fn text_at(&self, row: usize) -> Option<&str> {
        match self.decode_at(row)? {
            goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, buffers, .. }, r) => {
                Some(views[r].as_str(buffers))
            }
            goose_vector::DecodedRow::Constant(ScalarValue::Utf8(s)) => Some(s),
            _ => None,
        }
    }

    #[inline]
    pub(crate) fn i64_at(&self, row: usize) -> Option<Option<i64>> {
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
    pub(crate) fn i32_at(&self, row: usize) -> Option<Option<i32>> {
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
    pub(crate) fn exact_f64_at(&self, row: usize) -> Option<Option<f64>> {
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
    pub(crate) fn float_f64_at(&self, row: usize) -> Option<Option<f64>> {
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
    pub(crate) fn numeric_f64_at(&self, row: usize) -> Option<Option<f64>> {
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
            crate::operators::hash_agg::scalar_as_f64,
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
        if self.distinct || self.filter_expr.is_some() {
            return None;
        }
        Self::conditional_arg(self.func, self.arg_expr.as_ref()?)
    }

    pub(crate) fn conditional_arg(
        func: AggFunc,
        expr: &Expr,
    ) -> Option<(&Expr, &Expr, Option<&ScalarValue>)> {
        if !matches!(
            func,
            AggFunc::Sum | AggFunc::Count | AggFunc::Avg | AggFunc::Min | AggFunc::Max
        ) {
            return None;
        }
        let Expr::Case {
            operand: None,
            when_then,
            else_expr,
            ..
        } = expr
        else {
            return None;
        };
        let [(pred, val)] = when_then.as_slice() else {
            return None;
        };
        let other = match else_expr.as_deref() {
            None | Some(Expr::Literal(ScalarValue::Null(_))) => None,
            Some(Expr::Literal(v)) if func == AggFunc::Sum && zero(v) => Some(v),
            _ => return None,
        };
        Some((pred, val, other))
    }
}

pub(crate) fn strict_selection(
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
                    (Expr::Literal(a), Expr::Literal(b)) => a.structural_eq(b),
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

/// Raw spill stores one truth bitmap per filter. Use the same conjunction
/// and active-row rules as ordinary aggregation before persisting the input.
pub(crate) fn replay_selection(
    expr: &Expr,
    batch: &RowVector,
    compiled: Option<&CompiledPredicate>,
) -> exn::Result<SelectivityVector, ExecError> {
    let mut ctx = PredicateEvalCtx {
        batch,
        masks: &mut Vec::new(),
        cache: &mut Vec::new(),
        specs: &[],
        earlier: &[],
    };
    predicate_mask(expr, batch.selection.as_ref(), &mut ctx, compiled)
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
    fused_decimal: Option<crate::operators::hash_agg::fused_decimal::FusedDecimalPlan>,
}

impl PreparedArguments {
    pub(crate) fn applies_to(&self, specs: &Arc<Vec<AggSpec>>) -> bool {
        self.source.as_ptr() == Arc::as_ptr(specs)
    }

    pub fn fused_decimal_plan(
        &self,
        specs: &Arc<Vec<AggSpec>>,
    ) -> Option<&crate::operators::hash_agg::fused_decimal::FusedDecimalPlan> {
        self.applies_to(specs)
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
            crate::operators::hash_agg::fused_decimal::FusedDecimalPlan::compile_with_schema(
                specs,
                input_schema,
            );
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
                    if predicate.is_some() {
                        // A bare BIGINT column can keep its source row numbers under FILTER.
                        return !pred_fallible
                            && spec.distinct
                            && matches!(spec.func, AggFunc::Sum | AggFunc::Count)
                            && spec.input_type == DataType::Int64
                            && matches!(expr, Expr::Column { .. });
                    }
                    !spec.func.is_extended()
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
    let prepared = prepared.filter(|p| p.applies_to(specs));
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
    let mut segment_output = |index: usize| -> exn::Result<Option<Vector>, ExecError> {
        let Some(prepared) = prepared else {
            return Ok(None);
        };
        let Some((segment, output)) = prepared.compiled_ordinary_slot[index] else {
            return Ok(None);
        };
        let cached = &mut segment_values[segment];
        let values = match cached {
            Some(values) => values,
            None => {
                let program = &prepared.compiled_ordinary_segments[segment].program;
                cached.insert(program.try_eval_trusted(batch).transpose()?)
            }
        };
        Ok(values.as_ref().map(|v| v[output].clone()))
    };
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
            let arg = if selected
                .as_ref()
                .is_some_and(|mask| !mask.is_empty_selection())
                && let Some(column @ Vector::Flat(FlatVector::Int64 { .. })) =
                    segment_output(index)?
            {
                Value::Column(column)
            } else {
                value(spec.arg_expr.as_ref(), &spec.input_type)?
            };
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
        if let Some(vector) = segment_output(index)? {
            return Ok(Argument::Ordinary(Some(vector)));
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
            let is_narrow_dec = schema_dt.allows_narrow_i64_physical(&col_vec.data_type());
            let passthrough_ok = !is_narrow_dec
                || (allow_narrow_decimal
                    && (spec.func == AggFunc::Count
                        || (crate::operators::hash_agg::numeric::NumericAcc::new(spec).is_some()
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
            || !spec.input_type.is_narrow_decimal()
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
) -> (Vec<bool>, Option<DecimalGroupCounts>) {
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
pub(crate) fn update_global_value(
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

/// Reduces `SUM(x ± constant)` from a single batch sum and non-NULL count when the declared
/// source integer range proves every shifted row value fits in `i64`.
#[derive(Clone)]
pub struct ShiftedSum {
    id: ColumnId,
    qualifier: Option<String>,
    name: String,
    source_type: DataType,
    offset: i64,
}

impl ShiftedSum {
    pub fn compile(spec: &AggSpec) -> Option<Self> {
        if !spec.has_signed_sum_state() || !spec.order_by.is_empty() || spec.filter_expr.is_some() {
            return None;
        }
        let Expr::BinaryExpr {
            left,
            op,
            right,
            data_type: DataType::Int64,
        } = spec.arg_expr.as_ref()?
        else {
            return None;
        };
        let (column, offset) = match (left.as_ref(), op, right.as_ref()) {
            (x, BinaryOp::Add, Expr::Literal(ScalarValue::Int64(c)))
            | (Expr::Literal(ScalarValue::Int64(c)), BinaryOp::Add, x) => (x, *c),
            (x, BinaryOp::Sub, Expr::Literal(ScalarValue::Int64(c))) => (x, c.checked_neg()?),
            _ => return None,
        };
        let Expr::Cast {
            expr,
            data_type: DataType::Int64,
        } = column
        else {
            return None;
        };
        let Expr::Column {
            id,
            qualifier,
            name,
            data_type,
        } = expr.as_ref()
        else {
            return None;
        };
        let (lo, hi) = match data_type {
            DataType::Int8 => (i64::from(i8::MIN), i64::from(i8::MAX)),
            DataType::Int16 => (i64::from(i16::MIN), i64::from(i16::MAX)),
            DataType::Int32 => (i64::from(i32::MIN), i64::from(i32::MAX)),
            _ => return None,
        };
        lo.checked_add(offset)?;
        hi.checked_add(offset)?;
        Some(Self {
            id: *id,
            qualifier: qualifier.clone(),
            name: name.clone(),
            source_type: data_type.clone(),
            offset,
        })
    }

    // None requests ordinary expression evaluation if the physical binding changed.
    // Some(None) is a SQL NULL subtotal.
    pub fn evaluate(
        &self,
        batch: &RowVector,
        cache: &mut TableMap<usize, (i128, usize)>,
    ) -> Option<Option<i128>> {
        let index = batch
            .schema
            .resolve_column(self.id, self.qualifier.as_deref(), &self.name)?;
        let column = &batch.columns[index];
        if column.data_type() != self.source_type {
            return None;
        }
        let (sum, count) = *cache.entry(index).or_insert_with(|| {
            macro_rules! reduce {
                ($ty:ty) => {{
                    let input = column.view::<$ty>().expect("checked signed source type");
                    let mut sum = 0i128;
                    let mut count = 0usize;
                    let mut add = |row| {
                        if let Some(v) = input.get(row) {
                            sum += i128::from(v.0);
                            count += 1;
                        }
                    };
                    match &batch.selection {
                        Some(mask) if !mask.is_all_selected() => mask.iter_selected().for_each(add),
                        _ => (0..batch.num_rows).for_each(&mut add),
                    }
                    (sum, count)
                }};
            }
            match self.source_type {
                DataType::Int8 => reduce!(Int8Type),
                DataType::Int16 => reduce!(Int16Type),
                DataType::Int32 => reduce!(Int32Type),
                _ => unreachable!("proven signed source type"),
            }
        });
        Some((count != 0).then(|| sum + i128::from(self.offset) * count as i128))
    }
}
