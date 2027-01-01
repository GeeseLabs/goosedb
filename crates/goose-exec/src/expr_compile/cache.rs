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

//! Lazy memory-charged caches of [`CompiledProgram`] handles for operator keys,
//! values, and filters.

use std::sync::Arc;
use std::sync::OnceLock;

use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

/// Admit checked-expression copies, literal keys and lookup tables before
/// lowering. The retained program replaces this temporary high-water estimate.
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

fn is_passthrough_expr(expr: &Expr) -> bool {
    matches!(expr, Expr::Column { .. } | Expr::Literal(_))
}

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

    pub fn eval(&self, exprs: &[Expr], batch: &RowVector) -> exn::Result<Vec<Vector>, ExecError> {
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

    fn single(&self, i: usize, expr: &Expr) -> exn::Result<Option<&CompiledProgram>, ExecError> {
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
            .unwrap_or_else(|| ExprCompiler::eval_on_rows(expr, batch, rows))
    }

    pub fn eval_one(
        &self,
        i: usize,
        expr: &Expr,
        batch: &RowVector,
    ) -> exn::Result<Vector, ExecError> {
        self.single(i, expr)?
            .and_then(|p| p.try_eval_one_trusted(batch, batch.selection.as_ref()))
            .unwrap_or_else(|| ExprCompiler::eval_expr(expr, batch))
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
                ExprCompiler::compile_arc(std::slice::from_ref(expr), batch.schema.clone(), None)
                    .ok()
            })?
            .and_then(|p| {
                if preserve_dictionaries {
                    p.try_eval_one_preserving_dictionaries(batch, active)
                } else {
                    p.try_eval_one_trusted(batch, active)
                }
            })
            .unwrap_or_else(|| ExprCompiler::eval_expr_with_active(expr, batch, active))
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
            .unwrap_or_else(|| ExprCompiler::eval_filter(expr, batch))
    }
}
