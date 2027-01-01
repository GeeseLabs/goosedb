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

use std::borrow::Cow;

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::ExecError;
use crate::expr_compile::CompileHints;
use crate::expr_compile::CompiledProgram;

/// Byte size of a bit-packed validity or selection bitmap of length `len`.
#[inline]
pub fn bitmap_bytes(len: usize) -> usize {
    len.div_ceil(64) * size_of::<u64>()
}

/// Allocates a constant vector of length `len`, reserving inline variable-width payload bytes
/// against the active evaluation memory scope.
pub(crate) fn literal_vector(value: &ScalarValue, len: usize) -> exn::Result<Vector, ExecError> {
    let bytes = match value {
        ScalarValue::Utf8(s) => s.len(),
        ScalarValue::Binary(b) => b.len(),
        ScalarValue::Variant(v) => v.as_bytes().len(),
        _ => 0,
    };
    goose_vector::eval_memory::try_reserve_eval_bytes(bytes).map_err(ExecError::from_vector)?;
    Ok(Vector::new_constant(value.clone(), len))
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct BoundSlot {
    slot: usize,
    id: ColumnId,
    qualifier: Option<String>,
    name: String,
    data_type: DataType,
}

impl BoundSlot {
    fn matches(&self, schema: &Schema) -> bool {
        schema.resolve_column(self.id, self.qualifier.as_deref(), &self.name) == Some(self.slot)
            && schema.field(self.slot).data_type == self.data_type
    }

    pub(crate) fn name_bytes(&self) -> usize {
        self.name.capacity() + self.qualifier.as_ref().map_or(0, String::capacity)
    }
}

fn node_computes_decimal(node: &Expr) -> bool {
    let touches_decimal = matches!(node.get_type(), DataType::Decimal(..));
    match node {
        Expr::BinaryExpr {
            left, op, right, ..
        } => {
            !op.is_comparison()
                && !op.is_distinct_comparison()
                && !op.is_logical()
                && (touches_decimal
                    || matches!(left.get_type(), DataType::Decimal(..))
                    || matches!(right.get_type(), DataType::Decimal(..)))
        }
        Expr::UnaryExpr { expr: inner, .. }
        | Expr::Cast { expr: inner, .. }
        | Expr::TryCast { expr: inner, .. } => {
            touches_decimal || matches!(inner.get_type(), DataType::Decimal(..))
        }
        Expr::ScalarFunction { args, .. } => {
            touches_decimal
                || args
                    .iter()
                    .any(|a| matches!(a.get_type(), DataType::Decimal(..)))
        }
        _ => false,
    }
}

pub(crate) fn expr_may_compute_decimal(expr: &Expr) -> bool {
    let mut found = false;
    expr.any_expr(&mut |node| {
        if node_computes_decimal(node) {
            found = true;
            return true;
        }
        false
    });
    found
}

#[stacksafe::stacksafe]
fn active_safe_arith_value(expr: &Expr, schema: &Schema) -> bool {
    match expr {
        Expr::Column { .. } | Expr::Literal(_) => true,
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_arithmetic() => {
            // `arith::eval_binary` masks unselected lanes to NULL before executing
            // checked arithmetic, division, modulo, or decimal overflow checks.
            active_safe_arith_value(left, schema) && active_safe_arith_value(right, schema)
        }
        _ => goose_function::expr_is_infallible(expr, Some(schema)),
    }
}

/// Returns `true` when a filter expression can be evaluated directly on `active` without
/// cloning and compacting the whole `RowVector` batch first.
pub(crate) fn active_safe_filter_expr(expr: &Expr, schema: &Schema) -> bool {
    match expr {
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() || op.is_distinct_comparison() => {
            let ty = |e: &Expr| e.data_type(schema).ok();
            let untyped_null =
                |e: &Expr| matches!(e, Expr::Literal(ScalarValue::Null(DataType::Null)));
            let cmp_total = match (ty(left), ty(right)) {
                (Some(a), Some(b)) => {
                    a == b
                        || (a.is_numeric() && b.is_numeric())
                        || untyped_null(left)
                        || untyped_null(right)
                }
                _ => false,
            };
            cmp_total
                && active_safe_arith_value(left, schema)
                && active_safe_arith_value(right, schema)
        }
        _ => false,
    }
}

// These expressions can be evaluated speculatively on a masked batch. A type-dependent
// comparison error still falls back to evaluation on selected rows only.
#[stacksafe::stacksafe]
pub fn simple_predicate(expr: &Expr) -> bool {
    match expr {
        Expr::Column { .. } | Expr::Literal(_) => true,
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison()
            || op.is_logical()
            || matches!(op, BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul) =>
        {
            simple_predicate(left) && simple_predicate(right)
        }
        Expr::UnaryExpr {
            op: UnaryOp::Not,
            expr,
            ..
        }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr) => simple_predicate(expr),
        Expr::Between {
            expr, low, high, ..
        } => simple_predicate(expr) && simple_predicate(low) && simple_predicate(high),
        Expr::InList { expr, list, .. } => {
            simple_predicate(expr) && list.iter().all(|e| matches!(e, Expr::Literal(_)))
        }
        _ => false,
    }
}

#[stacksafe::stacksafe]
pub(crate) fn collect_decimal_compute_slots(
    expr: &Expr,
    schema: &Schema,
    in_decimal_compute: bool,
    out: &mut Vec<(usize, u8)>,
) {
    if let Expr::Column {
        id,
        qualifier,
        name,
        ..
    } = expr
    {
        if in_decimal_compute
            && let Some(slot) = schema.resolve_column(*id, qualifier.as_deref(), name)
            && let DataType::Decimal(p, _) = schema.field(slot).data_type
        {
            out.push((slot, p));
        }
        return;
    }
    let next_in_compute = in_decimal_compute || node_computes_decimal(expr);
    expr.any_child(|child| {
        collect_decimal_compute_slots(child, schema, next_in_compute, out);
        false
    });
}

fn can_widen_same_family_losslessly(from: &DataType, to: &DataType) -> bool {
    if from == to {
        return true;
    }
    match (from.integer_bits(), to.integer_bits()) {
        (Some(fb), Some(tb)) => {
            if (from.is_signed_integer() && to.is_signed_integer())
                || (from.is_unsigned_integer() && to.is_unsigned_integer())
            {
                tb >= fb
            } else if from.is_unsigned_integer() && to.is_signed_integer() {
                tb > fb
            } else {
                false
            }
        }
        _ => matches!((from, to), (DataType::Float32, DataType::Float64)),
    }
}

fn check_declared_type(declared: &DataType, actual: &DataType) -> exn::Result<(), ExecError> {
    if *declared != DataType::Null && declared != actual {
        exn::bail!(ExecError::type_mismatch(format!(
            "Declared output type {declared} does not match evaluated type {actual}"
        )));
    }
    Ok(())
}

/// Substitutes already-checked non-literal children with synthetic typed columns so
/// `goose_function::type_check_expr` validates a parent node once without re-typing
/// (and potentially mutating) already-checked subtrees.
struct PlaceholderScope {
    fields: Vec<Field>,
    children: Vec<Expr>,
}

impl PlaceholderScope {
    pub fn new() -> Self {
        Self {
            fields: Vec::new(),
            children: Vec::new(),
        }
    }

    fn bind_placeholder(&mut self, child: Expr) -> Expr {
        let idx = self.children.len();
        let name = format!("__goose_p{idx}");
        let ty = child.get_type();
        self.fields.push(Field::new(name.clone(), ty.clone(), true));
        self.children.push(child);
        Expr::Column {
            id: ColumnId::UNBOUND,
            qualifier: None,
            name,
            data_type: ty,
        }
    }

    fn bind_checked_literal(&mut self, child: Expr) -> Expr {
        if matches!(child, Expr::Literal(_))
            || matches!(
                &child,
                Expr::UnaryExpr {
                    op: UnaryOp::Neg,
                    expr,
                    ..
                } if matches!(expr.as_ref(), Expr::Literal(_))
            )
        {
            return child;
        }
        self.bind_placeholder(child)
    }

    fn bind(&mut self, raw: &Expr, child: Expr) -> Expr {
        if matches!(raw, Expr::Literal(_))
            || (matches!(
                raw,
                Expr::UnaryExpr {
                    op: UnaryOp::Neg,
                    expr,
                    ..
                } if matches!(expr.as_ref(), Expr::Literal(_))
            ) && matches!(
                &child,
                Expr::UnaryExpr {
                    op: UnaryOp::Neg,
                    expr,
                    ..
                } if matches!(expr.as_ref(), Expr::Literal(_))
            ))
        {
            return child;
        }
        self.bind_placeholder(child)
    }

    fn check_parent(&self, node: Expr) -> exn::Result<Expr, ExecError> {
        let schema = Schema::new(self.fields.clone());
        let checked =
            goose_function::type_check_expr(node, &schema).map_err(ExecError::from_function)?;
        Ok(self.splice(checked))
    }

    fn splice(&self, expr: Expr) -> Expr {
        goose_ir::tree::transform_expr_up_infallible(expr, &mut |node| {
            if let Expr::Column {
                qualifier: None,
                ref name,
                ..
            } = node
                && let Some(rest) = name.strip_prefix("__goose_p")
                && let Ok(idx) = rest.parse::<usize>()
                && let Some(original) = self.children.get(idx)
            {
                return goose_ir::tree::Transformed::yes(original.clone());
            }
            goose_ir::tree::Transformed::no(node)
        })
        .data
    }
}

/// Validates that an expression tree is purely scalar, type-checks every node once against
/// `schema`, preserves supported lossless same-family numeric widening via explicit casts so
/// every evaluation path agrees on one authoritative output type, and rejects invalid literals
/// or mismatched declared types.
#[stacksafe::stacksafe]
pub fn prepare_scalar_expr(expr: &Expr, schema: &Schema) -> exn::Result<Expr, ExecError> {
    match expr {
        Expr::Column {
            id,
            qualifier,
            name,
            data_type,
        } => {
            let checked = goose_function::type_check_expr(
                Expr::Column {
                    id: *id,
                    qualifier: qualifier.clone(),
                    name: name.clone(),
                    data_type: DataType::Null,
                },
                schema,
            )
            .map_err(ExecError::from_function)?;
            check_declared_type(data_type, &checked.get_type())?;
            Ok(checked)
        }
        Expr::Literal(value) => {
            match value {
                ScalarValue::Decimal128(coeff, p, s) => {
                    goose_ir::decimal::checked_coefficient(*coeff, *p, *s)
                        .map_err(|e| exn::Exn::new(ExecError::from(e)))?;
                }
                ScalarValue::Null(DataType::Decimal(p, s)) => {
                    goose_ir::decimal::decimal_type((*p).into(), (*s).into())
                        .map_err(|e| exn::Exn::new(ExecError::from(e)))?;
                }
                _ => {}
            }
            Ok(Expr::Literal(value.clone()))
        }
        Expr::Try(inner) => {
            // `prepare_scalar_expr` already rejects every non-scalar construct and UNNEST;
            // keep the checked inner tree intact without re-running `type_check_expr`.
            // Anchor the inner type with a no-op cast when `Expr::data_type(schema)` would
            // otherwise re-derive a wider type on empty-selection or error-recovery paths
            // (for example, `Int64 * UInt64` bound as `Decimal(20, 0)`).
            let inner = prepare_scalar_expr(inner, schema)?;
            let inner_ty = inner.get_type();
            let anchored = if inner_ty != DataType::Null
                && inner.data_type(schema).ok().as_ref() != Some(&inner_ty)
            {
                Expr::Cast {
                    expr: Box::new(inner),
                    data_type: inner_ty,
                }
            } else {
                inner
            };
            Ok(Expr::Try(Box::new(anchored)))
        }
        Expr::Cast { expr, data_type } => {
            let mut scope = PlaceholderScope::new();
            let inner = scope.bind(expr, prepare_scalar_expr(expr, schema)?);
            scope.check_parent(Expr::Cast {
                expr: Box::new(inner),
                data_type: data_type.clone(),
            })
        }
        Expr::TryCast { expr, data_type } => {
            let mut scope = PlaceholderScope::new();
            let inner = scope.bind(expr, prepare_scalar_expr(expr, schema)?);
            scope.check_parent(Expr::TryCast {
                expr: Box::new(inner),
                data_type: data_type.clone(),
            })
        }
        Expr::UnaryExpr {
            op,
            expr,
            data_type,
        } => {
            let mut scope = PlaceholderScope::new();
            let inner = scope.bind(expr, prepare_scalar_expr(expr, schema)?);
            let checked = scope.check_parent(Expr::UnaryExpr {
                op: *op,
                expr: Box::new(inner),
                data_type: DataType::Null,
            })?;
            if *data_type != goose_ir::unary(*op, (**expr).clone()).get_type() {
                check_declared_type(data_type, &checked.get_type())?;
            }
            Ok(checked)
        }
        Expr::BinaryExpr {
            left,
            op,
            right,
            data_type,
        } => {
            let l = prepare_scalar_expr(left, schema)?;
            let r = prepare_scalar_expr(right, schema)?;
            let lt = l.get_type();
            let rt = r.get_type();
            let mut scope = PlaceholderScope::new();
            let lp = scope.bind_checked_literal(l.clone());
            let rp = scope.bind_checked_literal(r.clone());
            let mut native = scope.check_parent(Expr::BinaryExpr {
                left: Box::new(lp),
                op: *op,
                right: Box::new(rp),
                data_type: DataType::Null,
            })?;
            let native_ty = native.get_type();
            if op.is_arithmetic()
                && !matches!(
                    native,
                    Expr::ScalarFunction {
                        func: ScalarFunc::DateAdd,
                        ..
                    }
                )
                && native_ty != DataType::Null
                && !native_ty.is_numeric()
                && !(native_ty == DataType::Date32
                    && matches!(op, BinaryOp::Add | BinaryOp::Sub)
                    && (lt == DataType::Null || rt == DataType::Null))
            {
                exn::bail!(ExecError::type_mismatch(format!(
                    "Arithmetic operator {op} requires numeric operands, got {lt} and {rt}"
                )));
            }
            if op.is_bitwise() && native_ty != DataType::Null && !native_ty.is_integer() {
                exn::bail!(ExecError::type_mismatch(format!(
                    "Bitwise operator {op} requires integer operands, got {lt} and {rt}"
                )));
            }
            let provisional = goose_ir::binary((**left).clone(), *op, (**right).clone()).get_type();
            if *data_type == DataType::Null || *data_type == native_ty || *data_type == provisional
            {
                return Ok(native);
            }
            // Allow explicit lossless widening within the same numeric family (integer -> wider
            // integer, float -> wider float), or genuine non-provisional fixed-point decimal
            // precision annotations matching the native scale (such as already-bound
            // `Int64 * UInt64 -> Decimal(20, 0)`), on ops whose kernel honors the declared output
            // type without altering division-by-zero semantics. Matches with `provisional` above
            // always defer to `native` so every public-builder expression produces identical types
            // and results whether bound before compilation or compiled directly.
            let supports_widening = matches!(
                op,
                BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Mod
            );
            if supports_widening
                && let (DataType::Decimal(dp, ds), DataType::Decimal(_, ns)) =
                    (data_type, &native_ty)
                && (ds == ns || (*op == BinaryOp::Mul && ds < ns))
                && goose_ir::decimal::decimal_type((*dp).into(), (*ds).into()).is_ok()
                && let Expr::BinaryExpr {
                    data_type: ref mut out_dt,
                    ..
                } = native
            {
                *out_dt = DataType::Decimal(*dp, *ds);
                return Ok(native);
            }
            if supports_widening
                && can_widen_same_family_losslessly(&native_ty, data_type)
                && can_widen_same_family_losslessly(&lt, data_type)
                && can_widen_same_family_losslessly(&rt, data_type)
            {
                let mut w_scope = PlaceholderScope::new();
                let wl = w_scope.bind_placeholder(goose_function::coerce_to(l, data_type));
                let wr = w_scope.bind_placeholder(goose_function::coerce_to(r, data_type));
                let widened = w_scope.check_parent(Expr::BinaryExpr {
                    left: Box::new(wl),
                    op: *op,
                    right: Box::new(wr),
                    data_type: DataType::Null,
                })?;
                check_declared_type(data_type, &widened.get_type())?;
                return Ok(widened);
            }
            check_declared_type(data_type, &native_ty)?;
            Ok(native)
        }
        Expr::IsNull(inner) => {
            let mut scope = PlaceholderScope::new();
            let inner = scope.bind(inner, prepare_scalar_expr(inner, schema)?);
            scope.check_parent(Expr::IsNull(Box::new(inner)))
        }
        Expr::IsNotNull(inner) => {
            let mut scope = PlaceholderScope::new();
            let inner = scope.bind(inner, prepare_scalar_expr(inner, schema)?);
            scope.check_parent(Expr::IsNotNull(Box::new(inner)))
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let mut scope = PlaceholderScope::new();
            let expr = scope.bind_checked_literal(prepare_scalar_expr(expr, schema)?);
            let low = scope.bind_checked_literal(prepare_scalar_expr(low, schema)?);
            let high = scope.bind_checked_literal(prepare_scalar_expr(high, schema)?);
            scope.check_parent(Expr::Between {
                expr: Box::new(expr),
                negated: *negated,
                low: Box::new(low),
                high: Box::new(high),
            })
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let mut scope = PlaceholderScope::new();
            let expr = scope.bind(expr, prepare_scalar_expr(expr, schema)?);
            let mut items = Vec::with_capacity(list.len());
            for item in list {
                items.push(scope.bind(item, prepare_scalar_expr(item, schema)?));
            }
            scope.check_parent(Expr::InList {
                expr: Box::new(expr),
                list: items,
                negated: *negated,
            })
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
            data_type,
        } => {
            let mut scope = PlaceholderScope::new();
            let operand = operand
                .as_deref()
                .map(|e| {
                    Ok::<_, exn::Exn<ExecError>>(Box::new(
                        scope.bind(e, prepare_scalar_expr(e, schema)?),
                    ))
                })
                .transpose()?;
            let mut branches = Vec::with_capacity(when_then.len());
            for (when, then) in when_then {
                branches.push((
                    scope.bind(when, prepare_scalar_expr(when, schema)?),
                    scope.bind(then, prepare_scalar_expr(then, schema)?),
                ));
            }
            let else_expr = else_expr
                .as_deref()
                .map(|e| {
                    Ok::<_, exn::Exn<ExecError>>(Box::new(
                        scope.bind(e, prepare_scalar_expr(e, schema)?),
                    ))
                })
                .transpose()?;
            let checked = scope.check_parent(Expr::Case {
                operand,
                when_then: branches,
                else_expr,
                data_type: DataType::Null,
            })?;
            check_declared_type(data_type, &checked.get_type())?;
            Ok(checked)
        }
        Expr::ScalarFunction {
            func,
            args,
            data_type,
        } => {
            if *func == ScalarFunc::Unnest {
                exn::bail!(ExecError::invalid_sql(
                    "Row-expanding function UNNEST is not supported in ExprCompiler"
                ));
            }
            let preserve_raw_literal = goose_function::FuncRegistry::get()
                .scalar(*func)
                .is_some_and(goose_function::ScalarFuncEntry::needs_argument_spans);
            let mut scope = PlaceholderScope::new();
            let mut checked_args = Vec::with_capacity(args.len());
            for arg in args {
                let prepared = prepare_scalar_expr(arg, schema)?;
                checked_args.push(if preserve_raw_literal {
                    scope.bind(arg, prepared)
                } else {
                    scope.bind_checked_literal(prepared)
                });
            }
            let checked = scope.check_parent(Expr::ScalarFunction {
                func: *func,
                args: checked_args,
                data_type: DataType::Null,
            })?;
            // Constant propagation can replace a column `digits` argument in `ROUND(x, n)`
            // with a literal while keeping the binder's wider output scale on `data_type`.
            if *func == ScalarFunc::Round
                && let DataType::Decimal(dp, ds) = data_type
                && let Expr::ScalarFunction {
                    args: checked_args,
                    data_type: DataType::Decimal(cp, cs),
                    ..
                } = &checked
                && let Some(DataType::Decimal(in_p, in_s)) =
                    checked_args.first().map(Expr::get_type)
                && *dp == *cp
                && *dp == in_p
                && *ds >= *cs
                && *ds <= in_s
            {
                return Ok(Expr::ScalarFunction {
                    func: *func,
                    args: checked_args.clone(),
                    data_type: data_type.clone(),
                });
            }
            if *data_type != goose_ir::scalar_fn(*func, args.clone()).get_type() {
                check_declared_type(data_type, &checked.get_type())?;
            }
            Ok(checked)
        }
        other => exn::bail!(ExecError::invalid_sql(format!(
            "Unsupported expression in ExprCompiler: {other}"
        ))),
    }
}

pub(crate) fn collect_bound_slots(
    expr: &Expr,
    schema: &Schema,
    slots: &mut Vec<BoundSlot>,
) -> exn::Result<(), ExecError> {
    let mut missing = None;
    expr.any_expr(&mut |node| {
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = node
        {
            match schema.resolve_column(*id, qualifier.as_deref(), name) {
                Some(slot) => {
                    slots.push(BoundSlot {
                        slot,
                        id: *id,
                        qualifier: qualifier.clone(),
                        name: name.clone(),
                        data_type: schema.field(slot).data_type.clone(),
                    });
                }
                None => {
                    missing = Some(format!("Unresolved column {node}"));
                    return true;
                }
            }
        }
        false
    });
    if let Some(msg) = missing {
        exn::bail!(ExecError::invalid_sql(msg));
    }
    Ok(())
}

/// Matches native physical columns and `ExprCompiler`'s physical narrow-decimal widening
/// (`Flat(Int64)`, `Constant(Int64)`, or `Dictionary` backed directly by `Flat(Int64)`), enforcing
/// decimal coefficient precision bounds on both native and narrow storage so out-of-range inputs
/// cannot invalidate infallibility proofs.
fn validate_physical_column(
    col: &Vector,
    expected: &DataType,
    slot: usize,
) -> exn::Result<(), ExecError> {
    if !physical_type_compatible(col, expected) {
        exn::bail!(ExecError::type_mismatch(format!(
            "Expected physical vector compatible with {expected} at input slot {slot}, got {}",
            col.data_type()
        )));
    }
    if let DataType::Decimal(p, s) = *expected
        && !decimal_column_within_precision(col, p)
    {
        let kind = if col.data_type() == *expected {
            "Decimal"
        } else {
            "Narrow decimal"
        };
        exn::bail!(ExecError::overflow(format!(
            "{kind} value at input slot {slot} overflows DECIMAL({p},{s})"
        )));
    }
    Ok(())
}

pub(crate) fn resolve_active<'a>(
    batch: &'a RowVector,
    active: Option<&'a SelectivityVector>,
) -> exn::Result<Option<Cow<'a, SelectivityVector>>, ExecError> {
    if let Some(sel) = batch.selection.as_ref()
        && sel.len() != batch.num_rows
    {
        exn::bail!(ExecError::invalid_sql(format!(
            "Batch selection length {} does not match row count {}",
            sel.len(),
            batch.num_rows
        )));
    }
    if let Some(mask) = active
        && mask.len() != batch.num_rows
    {
        exn::bail!(ExecError::invalid_sql(format!(
            "Active selection length {} does not match row count {}",
            mask.len(),
            batch.num_rows
        )));
    }
    Ok(match (batch.selection.as_ref(), active) {
        (Some(bs), Some(mask))
            if std::ptr::eq(bs, mask) || mask.is_all_selected() || bs.is_empty_selection() =>
        {
            Some(Cow::Borrowed(bs))
        }
        (Some(bs), Some(mask)) if bs.is_all_selected() || mask.is_empty_selection() => {
            Some(Cow::Borrowed(mask))
        }
        (Some(bs), Some(mask)) => {
            let mut scratch = goose_vector::eval_memory::EvalScratchGuard::default();
            scratch
                .try_reserve_total(goose_vector::FlatVector::values_buffer_bytes(
                    &DataType::Boolean,
                    batch.num_rows,
                ))
                .map_err(ExecError::from_vector)?;
            let intersection = bs.intersect(mask);
            scratch.transfer_to_scope();
            Some(Cow::Owned(intersection))
        }
        (Some(bs), None) => Some(Cow::Borrowed(bs)),
        (None, Some(mask)) => Some(Cow::Borrowed(mask)),
        (None, None) => None,
    })
}

pub(crate) fn validate_inputs(
    exprs: &[Expr],
    schema: &Schema,
    hints: Option<&CompileHints>,
) -> exn::Result<(), ExecError> {
    for field in &schema.fields {
        if let DataType::Decimal(p, s) = field.data_type {
            goose_ir::decimal::decimal_type(p.into(), s.into())
                .map_err(|e| exn::Exn::new(ExecError::from(e)))?;
        }
    }
    if let Some(hints) = hints {
        if !hints.non_null_slots.is_empty() && hints.non_null_slots.len() != schema.fields.len() {
            exn::bail!(ExecError::invalid_sql(
                "Non-null flags must match input width"
            ));
        }
        if !hints.infallible_outputs.is_empty() && hints.infallible_outputs.len() != exprs.len() {
            exn::bail!(ExecError::invalid_sql(
                "Infallibility flags must match output count"
            ));
        }
    }
    Ok(())
}

pub(crate) fn physical_type_compatible(col: &Vector, expected: &DataType) -> bool {
    let physical = col.data_type();
    physical == *expected || expected.allows_narrow_i64_physical(&physical)
}

fn decimal_flat_entry_max_abs(
    flat: &FlatVector,
    idx: usize,
    limit128: u128,
    limit64: Option<u64>,
) -> Option<u128> {
    match flat {
        FlatVector::Decimal128 { values, nulls, .. } => {
            let vals = values.as_slice();
            if idx >= vals.len() {
                return None;
            }
            if nulls.as_ref().is_some_and(|n| !n.is_set(idx)) {
                return Some(0);
            }
            let mag = vals[idx].unsigned_abs();
            (mag < limit128).then_some(mag)
        }
        FlatVector::Int64 { values, nulls } if limit64.is_some() => {
            let limit64 = limit64?;
            let vals = values.as_slice();
            if idx >= vals.len() {
                return None;
            }
            if nulls.as_ref().is_some_and(|n| !n.is_set(idx)) {
                return Some(0);
            }
            let mag = vals[idx].unsigned_abs();
            (mag < limit64).then_some(u128::from(mag))
        }
        _ => Some(u128::MAX),
    }
}

#[inline(always)]
fn clamp_dec64_bound(max_abs: u128) -> u64 {
    if max_abs < (1_u128 << 63) {
        max_abs as u64
    } else {
        u64::MAX
    }
}

fn decimal_flat_max_abs(flat: &FlatVector, limit128: u128, limit64: Option<u64>) -> Option<u64> {
    match flat {
        FlatVector::Decimal128 { values, nulls, .. } => match nulls {
            None => {
                let max_abs = values
                    .as_slice()
                    .iter()
                    .fold(0_u128, |max, &v| max.max(v.unsigned_abs()));
                (max_abs < limit128).then(|| clamp_dec64_bound(max_abs))
            }
            Some(nulls) => {
                let mut max_abs = 0_u128;
                for (i, &v) in values.as_slice().iter().enumerate() {
                    if nulls.is_set(i) {
                        let mag = v.unsigned_abs();
                        if mag >= limit128 {
                            return None;
                        }
                        max_abs = max_abs.max(mag);
                    }
                }
                Some(clamp_dec64_bound(max_abs))
            }
        },
        FlatVector::Int64 { values, nulls } if limit64.is_some() => {
            let limit64 = limit64?;
            match nulls {
                None => {
                    let max_abs = values
                        .as_slice()
                        .iter()
                        .fold(0_u64, |max, &v| max.max(v.unsigned_abs()));
                    (max_abs < limit64).then_some(if (max_abs as i64) >= 0 {
                        max_abs
                    } else {
                        u64::MAX
                    })
                }
                Some(nulls) => {
                    let mut max_abs = 0_u64;
                    for (i, &v) in values.as_slice().iter().enumerate() {
                        if nulls.is_set(i) {
                            let mag = v.unsigned_abs();
                            if mag >= limit64 {
                                return None;
                            }
                            max_abs = max_abs.max(mag);
                        }
                    }
                    Some(if (max_abs as i64) >= 0 {
                        max_abs
                    } else {
                        u64::MAX
                    })
                }
            }
        }
        _ => Some(u64::MAX),
    }
}

/// Verifies every valid coefficient in `col` has `|v| < 10^precision` and returns an upper
/// magnitude bound suitable for `Dec64` tile execution (`< 2^63` when narrow, `u64::MAX` when
/// wide).
pub(crate) fn decimal_column_max_abs(col: &Vector, precision: u8) -> Option<u64> {
    let limit128 = 10_u128.pow(u32::from(precision));
    let limit64 = (1..=18)
        .contains(&precision)
        .then(|| 10_u64.pow(u32::from(precision)));
    match col {
        Vector::Flat(flat) => decimal_flat_max_abs(flat, limit128, limit64),
        Vector::Constant(c) => match *c.value() {
            ScalarValue::Decimal128(v, ..) => {
                let mag = v.unsigned_abs();
                (mag < limit128).then(|| clamp_dec64_bound(mag))
            }
            ScalarValue::Int64(v) => limit64.and_then(|limit| {
                let mag = v.unsigned_abs();
                (mag < limit).then_some(if (mag as i64) >= 0 { mag } else { u64::MAX })
            }),
            ScalarValue::Null(_) => Some(0),
            _ => None,
        },
        Vector::Dictionary(d) => {
            if d.values.len() <= d.indices.len() {
                return decimal_flat_max_abs(d.values.as_ref(), limit128, limit64);
            }
            let mut max_abs = 0_u128;
            for (row, &code) in d.indices.as_slice().iter().enumerate() {
                if d.nulls.as_ref().is_some_and(|n| !n.is_set(row)) {
                    continue;
                }
                let mag = decimal_flat_entry_max_abs(
                    d.values.as_ref(),
                    code as usize,
                    limit128,
                    limit64,
                )?;
                max_abs = max_abs.max(mag);
            }
            Some(clamp_dec64_bound(max_abs))
        }
    }
}

pub(crate) fn decimal_column_within_precision(col: &Vector, precision: u8) -> bool {
    decimal_column_max_abs(col, precision).is_some()
}

/// Checks whether every decimal column feeding decimal computation in `expr`
/// satisfies its declared schema precision in `batch`.
pub(crate) fn expr_decimal_inputs_in_contract(expr: &Expr, batch: &RowVector) -> bool {
    let mut slots = Vec::new();
    collect_decimal_compute_slots(expr, &batch.schema, false, &mut slots);
    slots.sort_unstable();
    slots.dedup();
    slots
        .into_iter()
        .all(|(slot, p)| decimal_column_within_precision(&batch.columns[slot], p))
}

/// Field equality omits qualifiers, which can change the slot of a name-bound reference.
fn same_input_layout(a: &Schema, b: &Schema) -> bool {
    std::ptr::eq(a, b)
        || (a.len() == b.len()
            && a.fields.iter().zip(&b.fields).all(|(a, b)| {
                a.id == b.id
                    && a.name == b.name
                    && a.qualifier == b.qualifier
                    && a.data_type == b.data_type
            }))
}

/// A source may add or omit a qualifier without changing the slots referenced
/// by the plan. Re-resolve only on a layout change, using the original references.
pub(crate) fn matches_input_bindings<'a>(
    expected: &Schema,
    actual: &Schema,
    mut bindings: impl Iterator<Item = &'a BoundSlot>,
) -> bool {
    same_input_layout(expected, actual)
        || (expected.len() == actual.len() && bindings.all(|b| b.matches(actual)))
}

impl CompiledProgram {
    /// Checks physical column width, physical type compatibility, and decimal precision
    /// contract without reading `batch.schema`.
    pub(crate) fn matches_batch_physical(&self, batch: &RowVector) -> bool {
        if batch.columns.len() != self.input_schema.len() {
            return false;
        }
        self.bound_slots
            .iter()
            .all(|b| physical_type_compatible(&batch.columns[b.slot], &b.data_type))
            && self
                .decimal_bound_slots
                .iter()
                .all(|&(slot, p)| decimal_column_within_precision(&batch.columns[slot], p))
    }

    /// Checks referenced input layout and, when decimal arithmetic relied on
    /// precision-based infallibility, verifies referenced decimal coefficients
    /// are within contract (falling back to conservative evaluation otherwise).
    pub(crate) fn matches_batch_schema(&self, batch: &RowVector) -> bool {
        self.matches_input_schema(&batch.schema) && self.matches_batch_physical(batch)
    }

    /// A scan may omit the plan's table qualifier. Accept a different layout
    /// only if every original reference still resolves to its bound slot and type.
    pub(crate) fn matches_input_schema(&self, schema: &Schema) -> bool {
        matches_input_bindings(&self.input_schema, schema, self.bound_slots.iter())
    }

    pub(crate) fn validate_batch(&self, batch: &RowVector) -> exn::Result<(), ExecError> {
        let schema = &batch.schema;
        if schema.fields.len() != self.input_schema.len()
            || batch.columns.len() != self.input_schema.len()
        {
            exn::bail!(ExecError::type_mismatch(format!(
                "Expected {} input columns, got {} schema fields and {} column vectors",
                self.input_schema.len(),
                schema.fields.len(),
                batch.columns.len()
            )));
        }
        let mut same_bindings = true;
        for (i, ((field, col), original)) in schema
            .fields
            .iter()
            .zip(&batch.columns)
            .zip(&self.input_schema.fields)
            .enumerate()
        {
            let ty = &original.data_type;
            same_bindings &= field.id == original.id
                && field.name == original.name
                && field.qualifier == original.qualifier;
            if field.data_type != *ty {
                exn::bail!(ExecError::type_mismatch(format!(
                    "Expected {ty} at input slot {i}, got {}",
                    field.data_type
                )));
            }
            validate_physical_column(col, ty, i)?;
        }
        // Only a changed binding layout can alter a checked resolution. An
        // unrelated rename is still legal if each referenced slot resolves.
        if same_bindings {
            return Ok(());
        }
        for b in self.bound_slots.iter() {
            if !b.matches(schema) {
                exn::bail!(ExecError::type_mismatch(format!(
                    "Column {} no longer matches input slot {}",
                    b.name, b.slot
                )));
            }
        }
        Ok(())
    }
}
