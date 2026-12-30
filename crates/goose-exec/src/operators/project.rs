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

use std::sync::Arc;
use std::sync::OnceLock;

use fastant::Instant;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::RowVector;

use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::expr_eval::eval_expr;
use crate::metrics::OperatorMetrics;
use crate::primitives::lane_ir::LaneProjectEval;

pub struct ProjectOp {
    pub exprs: Vec<Expr>,
    pub output_schema: Arc<Schema>,
    pub metrics: Arc<OperatorMetrics>,
    pub compiled: OnceLock<Option<CompiledProgram>>,
    pub(crate) lane_project: OnceLock<Option<LaneProjectEval>>,
}

impl ProjectOp {
    pub fn new(
        exprs: Vec<Expr>,
        output_schema: Arc<Schema>,
        metrics: Arc<OperatorMetrics>,
    ) -> Self {
        Self {
            exprs,
            output_schema,
            metrics,
            compiled: OnceLock::new(),
            lane_project: OnceLock::new(),
        }
    }

    pub fn new_compiled(
        exprs: Vec<Expr>,
        input_schema: &Schema,
        output_schema: Arc<Schema>,
        metrics: Arc<OperatorMetrics>,
    ) -> Self {
        let mut op = Self::new(exprs, output_schema, metrics);
        op.recompile(input_schema);
        op
    }

    pub(crate) fn recompile(&mut self, input_schema: &Schema) {
        let schema_arc = Arc::new(input_schema.clone());
        let program = ExprCompiler::compile_arc(&self.exprs, Arc::clone(&schema_arc), None).ok();
        self.lane_project = OnceLock::from(program.as_ref().and_then(|bound| {
            LaneProjectEval::try_compile(bound, schema_arc, &self.output_schema)
        }));
        self.compiled = OnceLock::from(program);
    }

    pub(crate) fn compiled_program(&self, input_schema: &Schema) -> Option<&CompiledProgram> {
        self.compiled
            .get_or_init(|| ExprCompiler::compile(&self.exprs, input_schema, None).ok())
            .as_ref()
    }

    pub fn process(&self, mut batch: RowVector) -> exn::Result<RowVector, ExecError> {
        let t0 = Instant::now();
        let in_rows = batch.active_rows() as u64;
        self.metrics.add_rows_in(in_rows);
        self.metrics.add_batches_in(1);

        if batch.num_rows == 0 || in_rows == 0 {
            self.metrics.add_rows_out(0);
            self.metrics.add_batches_out(1);
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(RowVector::empty(Arc::clone(&self.output_schema)));
        }

        let compiled = self.compiled_program(&batch.schema);
        let lane = self.lane_project.get_or_init(|| {
            LaneProjectEval::try_compile(compiled?, Arc::clone(&batch.schema), &self.output_schema)
        });
        let prefer_columns = lane
            .as_ref()
            .is_some_and(|lp| lp.prefers_whole_columns(&batch));
        let try_lanes = || lane.as_ref()?.try_eval(&batch);
        let cols = if !prefer_columns && let Some(result) = try_lanes() {
            result?
        } else if let Some(program) =
            compiled.filter(|program| program.matches_batch_schema(&batch))
        {
            // Pass the lazy selection straight to the compiled evaluator instead of
            // eagerly compacting (deep-copying all wide pass-through columns). If a
            // fallible expression fails on a partially selected batch, lazily retry on
            // the compacted active rows so dead-lane errors never leak.
            match program.eval_checked_active(&batch, batch.selection.as_ref()) {
                Ok(cols) => cols,
                Err(err)
                    if prefer_columns && err.code == goose_ir::ErrorCode::MemoryLimitExceeded =>
                {
                    // The pure DAG has rolled back its reservations. Its allocation
                    // tracking can exceed the space needed for the lane outputs.
                    try_lanes().unwrap_or(Err(err))?
                }
                Err(err)
                    if batch.selection.is_some()
                        && !program.is_infallible()
                        && !matches!(
                            err.code,
                            goose_ir::ErrorCode::Cancelled
                                | goose_ir::ErrorCode::MemoryLimitExceeded
                        ) =>
                {
                    batch = batch.into_compact();
                    program.eval_checked_active(&batch, None)?
                }
                Err(err) => return Err(err),
            }
        } else {
            if batch.selection.is_some()
                && !self
                    .exprs
                    .iter()
                    .all(|e| goose_function::expr_is_infallible(e, Some(&batch.schema)))
            {
                batch = batch.into_compact();
            }
            self.exprs
                .iter()
                .map(|e| eval_expr(e, &batch))
                .collect::<Result<_, _>>()?
        };

        let mut out =
            RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, batch.num_rows)
                .map_err(ExecError::from_vector)?;
        if let Some(sel) = batch.selection {
            out = out.with_selection(sel);
        }

        self.metrics.add_rows_out(in_rows);
        self.metrics.add_batches_out(1);
        self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(out)
    }
}
