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

//! Single-expression convenience facade over [`crate::expr_compile`].
//!
//! All scalar and filter evaluation executes through the unified compiled DAG
//! evaluator in [`crate::expr_compile`], with O(1) fast paths for bare columns
//! and literals.

use std::sync::Arc;

use goose_function::eval_between_selection;
use goose_function::eval_cmp_selection_with_active;
use goose_function::select_boolean;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use stacksafe::stacksafe;

pub(crate) use self::cache::CompiledKeys;
pub(crate) use self::cache::KeyPrograms;
pub(crate) use self::cache::PreparedFilter;
pub(crate) use self::cache::PreparedValue;
use crate::error::ExecError;
use crate::expr_compile::ExprCompiler;
use crate::expr_compile::active_safe_filter_expr;
use crate::expr_compile::literal_vector;
pub(crate) use crate::expr_compile::simple_predicate;
use crate::expr_compile::widen_column;

/// Exact identity for eager integer and decimal arithmetic within one batch and active mask.
/// Logical expression equality also equates some differently typed expressions
/// and can ignore the name used to resolve a bound column against fields without IDs.
#[stacksafe]
pub(crate) fn same_fixed_point_operand(left: &Expr, right: &Expr) -> bool {
    let fixed = |dt: &DataType| dt.is_integer() || matches!(dt, DataType::Decimal(..));
    match (left, right) {
        (
            Expr::BinaryExpr {
                left: ll,
                op: lo,
                right: lr,
                data_type: lt,
            },
            Expr::BinaryExpr {
                left: rl,
                op: ro,
                right: rr,
                data_type: rt,
            },
        ) => {
            lo == ro
                && lo.is_arithmetic()
                && fixed(lt)
                && lt == rt
                && same_fixed_point_operand(ll, rl)
                && same_fixed_point_operand(lr, rr)
        }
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
        ) => li == ri && lq == rq && ln == rn && lt == rt && fixed(lt),
        (Expr::Literal(l), Expr::Literal(r)) => {
            fixed(&l.data_type()) && l.data_type() == r.data_type() && l == r
        }
        _ => false,
    }
}

/// Reuse a completed operand when aggregate argument preparation has already
/// materialized it. Only plain column reads and a literal may otherwise be fused.
pub(crate) fn adjusted_decimal_product(
    operands: [&Expr; 2],
    previous: [Option<&Vector>; 2],
    output: &DataType,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
) -> Option<Vector> {
    let column = |expr: &Expr| {
        let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = expr
        else {
            return None;
        };
        let index = batch
            .schema
            .resolve_column(*id, qualifier.as_deref(), name)?;
        Some(&batch.columns[index])
    };
    let try_operand = |i: usize| {
        if previous[i].is_some() {
            return None;
        }
        let Expr::BinaryExpr {
            left,
            op: op @ (BinaryOp::Add | BinaryOp::Sub),
            right,
            data_type,
        } = operands[i]
        else {
            return None;
        };
        let (input, literal, left_constant) = match (left.as_ref(), right.as_ref()) {
            (Expr::Literal(k), x) => (column(x)?, k, true),
            (x, Expr::Literal(k)) => (column(x)?, k, false),
            _ => return None,
        };
        let factor = previous[1 - i].or_else(|| column(operands[1 - i]))?;
        goose_function::kernels::try_adjusted_decimal_product_selected(
            factor,
            input,
            literal,
            (*op, left_constant),
            data_type,
            output,
            active.and_then(SelectivityVector::bitmap),
        )
    };
    try_operand(0).or_else(|| try_operand(1))
}

fn eval_trivial(expr: &Expr, batch: &RowVector) -> Option<exn::Result<Vector, ExecError>> {
    match expr {
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => {
            let Some(idx) = batch.schema.resolve_column(*id, qualifier.as_deref(), name) else {
                return Some(Err(exn::Exn::new(ExecError::invalid_sql(format!(
                    "Column '{name}' not found in batch schema {}",
                    batch.schema
                )))));
            };
            Some(widen_column(
                &batch.columns[idx],
                &batch.schema.field(idx).data_type,
            ))
        }
        Expr::Literal(sv) => Some(literal_vector(sv, batch.num_rows)),
        _ => None,
    }
}

/// Evaluates an expression directly into a `Vector` through [`ExprCompiler`].
pub fn eval_expr(expr: &Expr, batch: &RowVector) -> exn::Result<Vector, ExecError> {
    eval_expr_with_active(expr, batch, batch.selection.as_ref())
}

/// Evaluates an expression directly into a `Vector` through [`ExprCompiler`],
/// propagating an optional active-row [`SelectivityVector`].
pub(crate) fn eval_expr_with_active(
    expr: &Expr,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, ExecError> {
    if let Some(result) = eval_trivial(expr, batch) {
        return result;
    }
    let program = ExprCompiler::compile_one_untrusted_decimals(expr, Arc::clone(&batch.schema))?;
    program.eval_one_checked_active(batch, active)
}

/// Evaluates an expression on a subset of row indices through [`ExprCompiler`].
pub(crate) fn eval_on_rows(
    expr: &Expr,
    batch: &RowVector,
    rows: &[u32],
) -> exn::Result<Vector, ExecError> {
    if rows.len() == batch.num_rows {
        return eval_expr(expr, batch);
    }
    match expr {
        Expr::Literal(sv) => literal_vector(sv, rows.len()),
        Expr::Column { .. } => eval_expr(expr, batch)?
            .gather_with_indices(rows)
            .map_err(ExecError::from_vector),
        _ => {
            let program =
                ExprCompiler::compile_one_untrusted_decimals(expr, Arc::clone(&batch.schema))?;
            program.eval_one_on_rows_checked(batch, rows)
        }
    }
}

/// Evaluates a predicate directly into a `SelectivityVector` through [`ExprCompiler`].
pub(crate) fn eval_filter(
    expr: &Expr,
    batch: &RowVector,
) -> exn::Result<SelectivityVector, ExecError> {
    eval_filter_with_active(expr, batch, batch.selection.as_ref())
}

/// Evaluates a predicate while propagating an optional active-row `SelectivityVector`
/// through [`ExprCompiler`].
pub(crate) fn eval_filter_with_active(
    expr: &Expr,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, ExecError> {
    let program = ExprCompiler::compile_filter_untrusted_decimals(expr, Arc::clone(&batch.schema))?;
    program.eval_filter_checked_active(batch, active)
}

#[stacksafe]
pub(crate) fn filter_with<'a>(
    expr: &'a Expr,
    batch: &RowVector,
    active: Option<&SelectivityVector>,
    value: &mut impl FnMut(&'a Expr, Option<&SelectivityVector>) -> exn::Result<Vector, ExecError>,
) -> exn::Result<SelectivityVector, ExecError> {
    let n = batch.num_rows;
    if n == 0 {
        return Ok(SelectivityVector::all(0));
    }
    if let Some(act) = active {
        if act.active_count() == 0 {
            return Ok(SelectivityVector::empty(n));
        }
        if !matches!(
            expr,
            Expr::BinaryExpr {
                op: BinaryOp::And | BinaryOp::Or,
                ..
            }
        ) && act.active_count() < n
            && !goose_function::expr_is_infallible(expr, Some(&batch.schema))
            && !active_safe_filter_expr(expr, &batch.schema)
        {
            let compact = batch.clone().with_selection(act.clone()).compact();
            let sub_sel = eval_filter_with_active(expr, &compact, None)?;
            let mut mb = MutableBitmap::new_all_unset(n);
            let active_rows = act.to_indices();
            for c_row in sub_sel.iter_selected() {
                mb.set(active_rows[c_row] as usize);
            }
            return Ok(SelectivityVector::from_bitmap(mb.freeze()));
        }
    }
    match expr {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => {
            let s1 = filter_with(left, batch, active, value)?;
            if s1.active_count() == 0 {
                return Ok(s1);
            }
            filter_with(right, batch, Some(&s1), value)
        }
        Expr::BinaryExpr {
            left,
            op: BinaryOp::Or,
            right,
            ..
        } => {
            let s1 = filter_with(left, batch, active, value)?;
            if s1.is_empty_selection() {
                return filter_with(right, batch, active, value);
            }
            let remaining = active.unwrap_or(&SelectivityVector::all(n)).difference(&s1);
            if remaining.is_empty_selection() {
                return Ok(s1);
            }
            let s2 = filter_with(right, batch, Some(&remaining), value)?;
            Ok(s1.union(&s2))
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_distinct_comparison() => {
            let lv = value(left, active)?;
            let rv = value(right, active)?;
            goose_function::eval_distinct_selection(*op, &lv, &rv, active)
                .map_err(ExecError::from_function)
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() => {
            let lv = value(left, active)?;
            let rv = value(right, active)?;
            eval_cmp_selection_with_active(&lv, *op, &rv, active).map_err(ExecError::from_vector)
        }
        Expr::Between {
            expr: inner,
            negated: false,
            low,
            high,
        } => {
            let v = value(inner, active)?;
            if let (Expr::Literal(lo), Expr::Literal(hi)) = (low.as_ref(), high.as_ref()) {
                return eval_between_selection(&v, lo, hi, active).map_err(ExecError::from_vector);
            }
            let lo = value(low, active)?;
            let hi = value(high, active)?;
            let s1 = eval_cmp_selection_with_active(&v, BinaryOp::GtEq, &lo, active)
                .map_err(ExecError::from_vector)?;
            if s1.active_count() == 0 {
                return Ok(s1);
            }
            eval_cmp_selection_with_active(&v, BinaryOp::LtEq, &hi, Some(&s1))
                .map_err(ExecError::from_vector)
        }
        _ => {
            let vec = value(expr, active)?;
            select_boolean(&vec, true, active).map_err(ExecError::from_vector)
        }
    }
}

// Admit checked-expression copies, literal keys and lookup tables before
// lowering. The retained program replaces this temporary high-water estimate.
pub(crate) fn matcher_workspace(exprs: &[Expr]) -> usize {
    let mut bytes = 0usize;
    let mut patterns = goose_ir::hash::TableSet::default();
    for expr in exprs {
        expr.any_expr(&mut |node| {
            match node {
                Expr::InList { list, .. } => {
                    bytes = bytes
                        .saturating_add(list.len().saturating_mul(3 * size_of::<Expr>() + 128));
                }
                Expr::ScalarFunction { func, args, .. }
                    if matches!(
                        func,
                        ScalarFunc::Like
                            | ScalarFunc::RegexpMatches
                            | ScalarFunc::RegexpReplace
                            | ScalarFunc::RegexpExtract
                    ) =>
                {
                    let [_, Expr::Literal(ScalarValue::Utf8(pattern)), tail @ ..] = args.as_slice()
                    else {
                        return false;
                    };
                    if !tail.iter().all(|arg| matches!(arg, Expr::Literal(_)))
                        || !patterns.insert((*func, &args[1..]))
                    {
                        return false;
                    }
                    let budget = if *func == ScalarFunc::Like {
                        pattern.len().min(256) * 64
                    } else {
                        let index = usize::from(*func != ScalarFunc::RegexpMatches);
                        let flags = match tail.get(index) {
                            Some(Expr::Literal(ScalarValue::Utf8(s))) => s.as_str(),
                            _ => "",
                        };
                        goose_function::CompiledRegexMatcher::compile_budget(*func, pattern, flags)
                    };
                    bytes = bytes.saturating_add(budget);
                }
                Expr::Literal(value) => {
                    let payload = match value {
                        ScalarValue::Utf8(s) => s.len(),
                        ScalarValue::Binary(b) => b.len(),
                        ScalarValue::Variant(v) => v.as_bytes().len(),
                        _ => 0,
                    };
                    bytes = bytes.saturating_add(payload.saturating_mul(4));
                }
                _ => {}
            }
            false
        });
    }
    bytes
}

pub(crate) fn is_passthrough_expr(expr: &Expr) -> bool {
    matches!(expr, Expr::Column { .. } | Expr::Literal(_))
}

pub(crate) mod cache {
    use std::sync::Arc;
    use std::sync::OnceLock;

    use goose_ir::ErrorCode;
    use goose_ir::Expr;
    use goose_ir::Schema;
    use goose_ir::SortExpr;
    use goose_vector::RowVector;
    use goose_vector::SelectivityVector;
    use goose_vector::Vector;

    use crate::error::ExecError;
    use crate::expr_compile::CompiledProgram;
    use crate::expr_compile::ExprCompiler;
    use crate::expr_eval::eval_expr;
    use crate::expr_eval::eval_expr_with_active;
    use crate::expr_eval::eval_filter;
    use crate::expr_eval::eval_on_rows;
    use crate::expr_eval::is_passthrough_expr;
    use crate::expr_eval::matcher_workspace;
    use crate::memory_pool::MemoryPool;
    use crate::memory_pool::MemoryReservation;

    /// Publish only admitted programs. A failed admission leaves the cache retryable.
    /// The charge lives as long as the shared program, independent of batch scratch.
    #[derive(Default)]
    pub struct ProgramCache {
        pub program: OnceLock<Option<CompiledProgram>>,
        charge: parking_lot::Mutex<(
            Option<MemoryReservation>,
            goose_vector::eval_memory::EvalScratchGuard,
        )>,
    }

    impl ProgramCache {
        pub(crate) fn set_pool(&mut self, pool: Option<&Arc<MemoryPool>>) {
            self.charge.get_mut().0 = pool
                .filter(|p| p.is_bounded())
                .map(|p| MemoryReservation::new(Some(p.clone()), "CompiledProgram"));
        }

        pub fn get(
            &self,
            exprs: &[Expr],
            compile: impl FnOnce() -> Option<CompiledProgram>,
        ) -> exn::Result<Option<&CompiledProgram>, ExecError> {
            if self.program.get().is_none() {
                let mut charge = self.charge.lock();
                if self.program.get().is_none() {
                    let _scope = charge
                        .0
                        .as_ref()
                        .and_then(MemoryReservation::pool)
                        .and_then(MemoryPool::enter_eval_memory_scope);
                    let bounded = goose_vector::eval_memory::is_active();
                    let mut resize = |bytes| {
                        if let Some(reservation) = &mut charge.0 {
                            reservation.try_resize(bytes)
                        } else {
                            charge.1.try_resize(bytes).map_err(ExecError::from_vector)
                        }
                    };
                    if bounded {
                        resize(matcher_workspace(exprs))?;
                    }
                    let program = compile();
                    if bounded {
                        let bytes = program
                            .as_ref()
                            .map_or(0, CompiledProgram::approx_memory_bytes);
                        if let Err(err) = resize(bytes) {
                            resize(0)?;
                            if err.code == ErrorCode::MemoryLimitExceeded
                                && !program.as_ref().is_some_and(CompiledProgram::has_matchers)
                                && exprs.iter().all(is_passthrough_expr)
                            {
                                return Ok(None);
                            }
                            return Err(err);
                        }
                    }
                    let _ = self.program.set(program);
                }
            }
            Ok(self.program.get().and_then(Option::as_ref))
        }
    }

    /// Share a DAG only when evaluation order cannot affect which expression fails.
    pub struct CompiledKeys {
        exprs: Vec<Expr>,
        programs: KeyPrograms,
    }

    impl CompiledKeys {
        pub fn new(exprs: Vec<Expr>, schema: &Arc<Schema>) -> Self {
            Self {
                programs: KeyPrograms::new(&exprs, schema),
                exprs,
            }
        }

        pub(crate) fn sort(keys: &[SortExpr], schema: &Arc<Schema>) -> Self {
            Self::new(keys.iter().map(|k| k.expr.clone()).collect(), schema)
        }

        pub fn eval(&self, batch: &RowVector) -> exn::Result<Vec<Vector>, ExecError> {
            self.programs.eval(&self.exprs, batch)
        }

        pub fn eval_one(&self, i: usize, batch: &RowVector) -> exn::Result<Vector, ExecError> {
            self.programs.eval_one(i, &self.exprs[i], batch)
        }
    }

    /// Cached per-key compiled programs borrowing the plan's original key expressions.
    pub struct KeyPrograms {
        schema: Arc<Schema>,
        shareable: bool,
        pub shared: ProgramCache,
        ordered: Vec<ProgramCache>,
    }

    impl KeyPrograms {
        pub fn new(exprs: &[Expr], schema: &Arc<Schema>) -> Self {
            Self {
                ordered: exprs.iter().map(|_| ProgramCache::default()).collect(),
                schema: schema.clone(),
                shareable: exprs.len() > 1
                    && exprs
                        .iter()
                        .all(|e| goose_function::expr_is_infallible(e, Some(schema))),
                shared: ProgramCache::default(),
            }
        }

        pub fn with_pool(mut self, pool: Option<&Arc<MemoryPool>>) -> Self {
            self.shared.set_pool(pool);
            for value in &mut self.ordered {
                value.set_pool(pool);
            }
            self
        }

        fn shared(&self, exprs: &[Expr]) -> exn::Result<Option<&CompiledProgram>, ExecError> {
            if !self.shareable {
                return Ok(None);
            }
            self.shared.get(exprs, || {
                ExprCompiler::compile_arc(exprs, self.schema.clone(), None)
                    .ok()
                    .filter(CompiledProgram::is_infallible)
            })
        }

        pub fn eval(
            &self,
            exprs: &[Expr],
            batch: &RowVector,
        ) -> exn::Result<Vec<Vector>, ExecError> {
            if let Some(result) = self.shared(exprs)?.and_then(|p| p.try_eval_trusted(batch)) {
                return result;
            }
            exprs
                .iter()
                .enumerate()
                .map(|(i, e)| self.eval_one(i, e, batch))
                .collect()
        }

        pub(crate) fn shared_for_batches(
            &self,
            exprs: &[Expr],
            batches: &[RowVector],
        ) -> exn::Result<Option<&CompiledProgram>, ExecError> {
            Ok(self
                .shared(exprs)?
                .filter(|p| batches.iter().all(|b| p.matches_batch_schema(b))))
        }

        fn single(
            &self,
            i: usize,
            expr: &Expr,
        ) -> exn::Result<Option<&CompiledProgram>, ExecError> {
            let exprs = std::slice::from_ref(expr);
            self.ordered[i].get(exprs, || {
                ExprCompiler::compile_arc(exprs, self.schema.clone(), None).ok()
            })
        }

        pub fn prepare(&self, exprs: &[Expr]) -> exn::Result<(), ExecError> {
            if self.shared(exprs)?.is_none() {
                for (i, expr) in exprs.iter().enumerate() {
                    self.single(i, expr)?;
                    if !goose_function::expr_is_infallible(expr, Some(&self.schema)) {
                        break;
                    }
                }
            }
            Ok(())
        }

        pub(crate) fn eval_on_rows(
            &self,
            i: usize,
            expr: &Expr,
            batch: &RowVector,
            rows: &[u32],
        ) -> exn::Result<Vector, ExecError> {
            self.single(i, expr)?
                .and_then(|p| p.try_eval_one_on_rows_trusted(batch, rows))
                .unwrap_or_else(|| eval_on_rows(expr, batch, rows))
        }

        pub fn eval_one(
            &self,
            i: usize,
            expr: &Expr,
            batch: &RowVector,
        ) -> exn::Result<Vector, ExecError> {
            self.single(i, expr)?
                .and_then(|p| p.try_eval_one_trusted(batch, batch.selection.as_ref()))
                .unwrap_or_else(|| eval_expr(expr, batch))
        }
    }

    #[derive(Default)]
    pub struct PreparedValue(pub ProgramCache);

    impl PreparedValue {
        pub fn new(pool: Option<&Arc<MemoryPool>>) -> Self {
            let mut prepared = Self::default();
            prepared.0.set_pool(pool);
            prepared
        }

        #[cfg(feature = "test-utils")]
        pub fn compiled(&self) -> Option<&CompiledProgram> {
            self.0.program.get().and_then(Option::as_ref)
        }

        pub fn eval(
            &self,
            expr: &Expr,
            batch: &RowVector,
            active: Option<&SelectivityVector>,
        ) -> exn::Result<Vector, ExecError> {
            self.eval_inner(expr, batch, active, false)
        }

        pub(crate) fn eval_preserving_dictionaries(
            &self,
            expr: &Expr,
            batch: &RowVector,
            active: Option<&SelectivityVector>,
        ) -> exn::Result<Vector, ExecError> {
            self.eval_inner(expr, batch, active, true)
        }

        fn eval_inner(
            &self,
            expr: &Expr,
            batch: &RowVector,
            active: Option<&SelectivityVector>,
            preserve_dictionaries: bool,
        ) -> exn::Result<Vector, ExecError> {
            self.0
                .get(std::slice::from_ref(expr), || {
                    ExprCompiler::compile_arc(
                        std::slice::from_ref(expr),
                        batch.schema.clone(),
                        None,
                    )
                    .ok()
                })?
                .and_then(|p| {
                    if preserve_dictionaries {
                        p.try_eval_one_preserving_dictionaries(batch, active)
                    } else {
                        p.try_eval_one_trusted(batch, active)
                    }
                })
                .unwrap_or_else(|| eval_expr_with_active(expr, batch, active))
        }
    }

    #[derive(Default)]
    pub struct PreparedFilter(ProgramCache);

    impl PreparedFilter {
        pub fn new(pool: Option<&Arc<MemoryPool>>) -> Self {
            let mut prepared = Self::default();
            prepared.0.set_pool(pool);
            prepared
        }

        pub fn eval(
            &self,
            expr: &Expr,
            batch: &RowVector,
        ) -> exn::Result<SelectivityVector, ExecError> {
            self.0
                .get(std::slice::from_ref(expr), || {
                    ExprCompiler::compile_filter_arc(expr, batch.schema.clone(), None).ok()
                })?
                .and_then(|p| p.try_eval_filter_trusted(batch, batch.selection.as_ref()))
                .unwrap_or_else(|| eval_filter(expr, batch))
        }
    }
}
