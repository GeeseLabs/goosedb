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

//! Schema-checked expression compilation front-end (`prepare`, `dag`, `matchers`) backed by the
//! unified 64-lane `LaneProgram` evaluator.

pub(crate) mod cache;
pub(crate) mod dag;
pub(crate) mod matchers;
pub(crate) mod prepare;

use std::sync::Arc;
use std::sync::OnceLock;

pub(crate) use cache::CompiledKeys;
pub(crate) use cache::KeyPrograms;
pub(crate) use cache::PreparedFilter;
pub(crate) use cache::PreparedValue;
use dag::CompileOptions;
use dag::DagBlock;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use prepare::BoundSlot;
pub(crate) use prepare::active_safe_filter_expr;
use prepare::collect_bound_slots;
pub(crate) use prepare::expr_decimal_inputs_in_contract;
pub(crate) use prepare::literal_vector;
use prepare::prepare_scalar_expr;
pub(crate) use prepare::simple_predicate;

use crate::ExecError;
use crate::primitives::lane_ir::TilePredicate;
pub(crate) use crate::primitives::lane_ir::materializer::widen_column;
use crate::primitives::lane_ir::operators::LaneProjection;

/// Trusted logical optimizer proofs for the exact compiled input schema and output list.
/// Each nonempty flag vector must match its corresponding list in length and order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompileHints {
    non_null_slots: Vec<bool>,
    infallible_outputs: Vec<bool>,
}

impl CompileHints {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_non_null_slots(
        mut self,
        schema_len: usize,
        slots: impl IntoIterator<Item = usize>,
    ) -> Self {
        self.non_null_slots = vec![false; schema_len];
        for slot in slots {
            if let Some(flag) = self.non_null_slots.get_mut(slot) {
                *flag = true;
            }
        }
        self
    }

    pub fn with_infallible_outputs(mut self, flags: Vec<bool>) -> Self {
        self.infallible_outputs = flags;
        self
    }

    pub fn is_slot_non_null(&self, slot: usize) -> bool {
        self.non_null_slots.get(slot).copied().unwrap_or(false)
    }

    pub fn is_output_infallible(&self, index: usize) -> bool {
        self.infallible_outputs.get(index).copied().unwrap_or(false)
    }

    pub fn non_null_slots(&self) -> &[bool] {
        &self.non_null_slots
    }

    pub fn is_empty(&self) -> bool {
        !self.non_null_slots.contains(&true) && !self.infallible_outputs.contains(&true)
    }
}

/// Reusable bound expressions and their compiled `LaneProgram` evaluators for a fixed input
/// schema.
#[derive(Debug, Clone)]
pub struct CompiledProgram {
    input_schema: Arc<Schema>,
    bound_slots: Arc<[BoundSlot]>,
    decimal_bound_slots: Vec<(usize, u8)>,
    block: Arc<DagBlock>,
    is_filter_typed: bool,
    output_types: Vec<DataType>,
    output_infallible: Vec<bool>,
    all_infallible: bool,
    lane_project: OnceLock<Arc<LaneProjection>>,
    lane_filter: OnceLock<Option<Arc<TilePredicate>>>,
}

impl CompiledProgram {
    /// DAG column indices are local to the schema used for binding.
    pub(crate) fn block_for_schema(&self, input: &Schema) -> Option<&DagBlock> {
        self.matches_input_schema(input).then_some(&self.block)
    }

    pub(crate) fn input_bindings(&self) -> Arc<[BoundSlot]> {
        Arc::clone(&self.bound_slots)
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn bound_slots_ref(&self) -> &[BoundSlot] {
        &self.bound_slots
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn decimal_bound_slots_ref(&self) -> &[(usize, u8)] {
        &self.decimal_bound_slots
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn block_ref(&self) -> &Arc<DagBlock> {
        &self.block
    }

    fn projection(&self) -> &LaneProjection {
        self.lane_project
            .get_or_init(|| {
                Arc::new(
                    LaneProjection::try_compile_for_types(
                        self,
                        Arc::clone(&self.input_schema),
                        &self.output_types,
                    )
                    .expect("LaneLowerer::with_host_calls covers every validated CompiledProgram"),
                )
            })
            .as_ref()
    }

    pub(crate) fn checked_filter(&self) -> exn::Result<&TilePredicate, ExecError> {
        self.check_single()?;
        if !self.is_filter_typed {
            exn::bail!(ExecError::type_mismatch(
                "Filter must return BOOLEAN or NULL"
            ));
        }
        self.lane_filter
            .get_or_init(|| {
                TilePredicate::try_compile(self, Arc::clone(&self.input_schema)).map(Arc::new)
            })
            .as_deref()
            .ok_or_else(|| {
                exn::Exn::new(ExecError::type_mismatch(
                    "Filter must return BOOLEAN or NULL",
                ))
            })
    }

    /// Retained program storage, excluding the input schema shared with the operator.
    pub fn approx_memory_bytes(&self) -> usize {
        size_of::<Self>()
            + std::mem::size_of_val(self.bound_slots.as_ref())
            + self
                .bound_slots
                .iter()
                .map(BoundSlot::name_bytes)
                .sum::<usize>()
            + self.decimal_bound_slots.capacity() * size_of::<(usize, u8)>()
            + self.output_types.capacity() * size_of::<DataType>()
            + self.output_infallible.capacity()
            + self.block.approx_memory_bytes(&mut Default::default())
    }

    /// Returns whether this program retains compiled matchers (`IN`, `LIKE`, `REGEX`).
    pub fn has_matchers(&self) -> bool {
        self.block.has_matchers()
    }

    /// Number of unique nodes in the shared outer evaluation scope.
    pub fn node_count(&self) -> usize {
        self.block.nodes.len()
    }

    pub fn len(&self) -> usize {
        self.output_types.len()
    }

    pub fn is_empty(&self) -> bool {
        self.output_types.is_empty()
    }

    pub fn output_types(&self) -> &[DataType] {
        &self.output_types
    }

    pub fn is_infallible(&self) -> bool {
        self.all_infallible
    }

    pub fn is_output_infallible(&self, index: usize) -> bool {
        self.output_infallible.get(index).copied().unwrap_or(false)
    }

    fn check_single(&self) -> exn::Result<(), ExecError> {
        if self.len() != 1 {
            exn::bail!(ExecError::internal(format!(
                "Expected one expression, got {}",
                self.len()
            )));
        }
        Ok(())
    }

    pub fn eval(&self, batch: &RowVector) -> exn::Result<Vec<Vector>, ExecError> {
        self.eval_with_active(batch, batch.selection.as_ref())
    }

    pub fn eval_with_active(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        self.validate_batch(batch)?;
        self.projection().eval(batch, active, false, true)
    }

    pub fn eval_one(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Vector, ExecError> {
        self.check_single()?;
        self.validate_batch(batch)?;
        let mut cols = self.projection().eval(batch, active, false, true)?;
        Ok(cols.pop().expect("single output"))
    }

    pub fn eval_filter(&self, batch: &RowVector) -> exn::Result<SelectivityVector, ExecError> {
        self.eval_filter_with_active(batch, batch.selection.as_ref())
    }

    pub fn eval_filter_with_active(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<SelectivityVector, ExecError> {
        let filter = self.checked_filter()?;
        self.validate_batch(batch)?;
        filter.eval(batch, active)
    }

    pub(crate) fn try_eval_trusted(
        &self,
        batch: &RowVector,
    ) -> Option<exn::Result<Vec<Vector>, ExecError>> {
        self.try_eval_trusted_with_active(batch, batch.selection.as_ref())
    }

    pub(crate) fn try_eval_trusted_with_active(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> Option<exn::Result<Vec<Vector>, ExecError>> {
        if !self.matches_batch_schema(batch) {
            return None;
        }
        Some(self.eval_checked_active(batch, active))
    }

    pub(crate) fn eval_checked_active(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        self.projection().eval(batch, active, false, true)
    }

    pub(crate) fn try_eval_one_trusted(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> Option<exn::Result<Vector, ExecError>> {
        if !self.matches_batch_schema(batch) {
            return None;
        }
        Some(self.eval_one_checked_active(batch, active))
    }

    pub(crate) fn try_eval_one_preserving_dictionaries(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> Option<exn::Result<Vector, ExecError>> {
        if !self.matches_batch_schema(batch) {
            return None;
        }
        Some((|| {
            self.check_single()?;
            let mut cols = self.projection().eval(batch, active, true, true)?;
            Ok(cols.pop().expect("single output"))
        })())
    }

    pub(crate) fn try_eval_one_on_rows_trusted(
        &self,
        batch: &RowVector,
        rows: &[u32],
    ) -> Option<exn::Result<Vector, ExecError>> {
        if !self.matches_batch_schema(batch) {
            return None;
        }
        Some(self.eval_one_on_rows_checked(batch, rows))
    }

    pub(crate) fn try_eval_filter_trusted(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> Option<exn::Result<SelectivityVector, ExecError>> {
        if !self.matches_batch_schema(batch) {
            return None;
        }
        Some(self.eval_filter_checked_active(batch, active))
    }

    pub(crate) fn eval_one_checked_active(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Vector, ExecError> {
        self.check_single()?;
        let mut cols = self.projection().eval(batch, active, false, true)?;
        Ok(cols.pop().expect("single output"))
    }

    pub(crate) fn eval_filter_checked_active(
        &self,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<SelectivityVector, ExecError> {
        let filter = self.checked_filter()?;
        filter.eval(batch, active)
    }

    pub(crate) fn eval_one_on_rows_checked(
        &self,
        batch: &RowVector,
        rows: &[u32],
    ) -> exn::Result<Vector, ExecError> {
        self.check_single()?;
        let mut cols = self.projection().eval_on_rows(batch, rows)?;
        Ok(cols.pop().expect("single output"))
    }
}

/// Resolves expression types and computes infallibility once per program.
pub struct ExprCompiler;

impl ExprCompiler {
    pub fn compile(
        exprs: &[Expr],
        schema: &Schema,
        hints: Option<&CompileHints>,
    ) -> exn::Result<CompiledProgram, ExecError> {
        Self::compile_arc(exprs, Arc::new(schema.clone()), hints)
    }

    pub(crate) fn compile_arc(
        exprs: &[Expr],
        schema: Arc<Schema>,
        hints: Option<&CompileHints>,
    ) -> exn::Result<CompiledProgram, ExecError> {
        Self::compile_with_options(exprs, schema, hints, CompileOptions::default())
    }

    pub(crate) fn compile_one_untrusted_decimals(
        expr: &Expr,
        schema: Arc<Schema>,
    ) -> exn::Result<CompiledProgram, ExecError> {
        Self::compile_with_options(
            std::slice::from_ref(expr),
            schema,
            None,
            CompileOptions::untrusted_decimals(),
        )
    }

    pub(crate) fn compile_filter_untrusted_decimals(
        predicate: &Expr,
        schema: Arc<Schema>,
    ) -> exn::Result<CompiledProgram, ExecError> {
        let program = Self::compile_one_untrusted_decimals(predicate, schema)?;
        program.checked_filter()?;
        Ok(program)
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn compile_unspecialized(
        exprs: &[Expr],
        schema: Arc<Schema>,
    ) -> exn::Result<CompiledProgram, ExecError> {
        Self::compile_with_options(exprs, schema, None, CompileOptions::unspecialized())
    }

    fn compile_with_options(
        exprs: &[Expr],
        schema: Arc<Schema>,
        hints: Option<&CompileHints>,
        options: CompileOptions,
    ) -> exn::Result<CompiledProgram, ExecError> {
        prepare::validate_inputs(exprs, &schema, hints)?;
        let mut bound_slots = Vec::new();
        let mut checked_exprs = Vec::with_capacity(exprs.len());
        let mut output_types = Vec::with_capacity(exprs.len());
        let mut output_infallible = Vec::with_capacity(exprs.len());
        for (i, expr) in exprs.iter().enumerate() {
            let checked = prepare_scalar_expr(expr, &schema)?;
            // Type checking fills in missing IDs. Keep name-based bindings for
            // unbound references so a rename with the same ID invalidates them.
            collect_bound_slots(expr, &schema, &mut bound_slots)?;
            output_types.push(checked.get_type());
            let infallible = goose_function::expr_is_infallible(&checked, Some(&schema))
                && (options.trust_decimal_precision
                    || !prepare::expr_may_compute_decimal(&checked));
            output_infallible.push(infallible || hints.is_some_and(|h| h.is_output_infallible(i)));
            checked_exprs.push(checked);
        }
        bound_slots.sort_unstable();
        bound_slots.dedup();
        let mut decimal_bound_slots = Vec::new();
        for checked in &checked_exprs {
            prepare::collect_decimal_compute_slots(
                checked,
                &schema,
                false,
                &mut decimal_bound_slots,
            );
        }
        decimal_bound_slots.sort_unstable();
        decimal_bound_slots.dedup();
        let block = DagBlock::compile_with_options(&checked_exprs, &schema, options)?;
        let is_filter_typed = matches!(
            output_types.as_slice(),
            [DataType::Boolean | DataType::Null]
        );
        Ok(CompiledProgram {
            input_schema: schema,
            bound_slots: bound_slots.into(),
            decimal_bound_slots,
            block,
            is_filter_typed,
            output_types,
            all_infallible: output_infallible.iter().all(|&flag| flag),
            output_infallible,
            lane_project: OnceLock::new(),
            lane_filter: OnceLock::new(),
        })
    }

    pub fn compile_one(
        expr: &Expr,
        schema: &Schema,
        hints: Option<&CompileHints>,
    ) -> exn::Result<CompiledProgram, ExecError> {
        Self::compile(std::slice::from_ref(expr), schema, hints)
    }

    pub fn compile_filter(
        predicate: &Expr,
        schema: &Schema,
        hints: Option<&CompileHints>,
    ) -> exn::Result<CompiledProgram, ExecError> {
        Self::compile_filter_arc(predicate, Arc::new(schema.clone()), hints)
    }

    pub(crate) fn compile_filter_arc(
        predicate: &Expr,
        schema: Arc<Schema>,
        hints: Option<&CompileHints>,
    ) -> exn::Result<CompiledProgram, ExecError> {
        let program = Self::compile_arc(std::slice::from_ref(predicate), schema, hints)?;
        program.checked_filter()?;
        Ok(program)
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

    /// Evaluates a single expression directly into a `Vector` through a compiled `LaneProgram`,
    /// with O(1) fast paths for bare columns and literals.
    pub fn eval_expr(expr: &Expr, batch: &RowVector) -> exn::Result<Vector, ExecError> {
        Self::eval_expr_with_active(expr, batch, batch.selection.as_ref())
    }

    /// Evaluates a single expression into a `Vector` while propagating an optional active-row
    /// [`SelectivityVector`].
    pub(crate) fn eval_expr_with_active(
        expr: &Expr,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Vector, ExecError> {
        if let Some(result) = Self::eval_trivial(expr, batch) {
            return result;
        }
        let program = Self::compile_one_untrusted_decimals(expr, Arc::clone(&batch.schema))?;
        program.eval_one_checked_active(batch, active)
    }

    /// Evaluates a single expression on a subset of row indices through a compiled `LaneProgram`.
    pub(crate) fn eval_on_rows(
        expr: &Expr,
        batch: &RowVector,
        rows: &[u32],
    ) -> exn::Result<Vector, ExecError> {
        if rows.len() == batch.num_rows {
            return Self::eval_expr(expr, batch);
        }
        match expr {
            Expr::Literal(sv) => literal_vector(sv, rows.len()),
            Expr::Column { .. } => Self::eval_expr(expr, batch)?
                .gather_with_indices(rows)
                .map_err(ExecError::from_vector),
            _ => {
                let program =
                    Self::compile_one_untrusted_decimals(expr, Arc::clone(&batch.schema))?;
                program.eval_one_on_rows_checked(batch, rows)
            }
        }
    }

    /// Evaluates a predicate directly into a [`SelectivityVector`] through a compiled
    /// `LaneFilterEval`.
    pub(crate) fn eval_filter(
        expr: &Expr,
        batch: &RowVector,
    ) -> exn::Result<SelectivityVector, ExecError> {
        Self::eval_filter_with_active(expr, batch, batch.selection.as_ref())
    }

    /// Evaluates a predicate while propagating an optional active-row [`SelectivityVector`].
    pub(crate) fn eval_filter_with_active(
        expr: &Expr,
        batch: &RowVector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<SelectivityVector, ExecError> {
        let program = Self::compile_filter_untrusted_decimals(expr, Arc::clone(&batch.schema))?;
        program.eval_filter_checked_active(batch, active)
    }
}
