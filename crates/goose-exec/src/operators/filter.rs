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
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::RowVector;

use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::expr_compile::external::{DriverUdfs, ExternalProgram};
use crate::expr_eval::eval_filter_with_active;
use crate::metrics::OperatorMetrics;
use crate::primitives::lane_ir::LaneFilterEval;

pub struct FilterOp {
    pub predicate: Expr,
    pub compaction_threshold: f64,
    pub metrics: Arc<OperatorMetrics>,
    pub(crate) external: Option<Box<ExternalProgram>>,
    pub compiled: OnceLock<Option<CompiledProgram>>,
    pub(crate) lane_filter: OnceLock<Option<LaneFilterEval>>,
}

impl FilterOp {
    pub fn new(predicate: Expr, compaction_threshold: f64, metrics: Arc<OperatorMetrics>) -> Self {
        Self {
            predicate,
            compaction_threshold,
            metrics,
            external: None,
            compiled: OnceLock::new(),
            lane_filter: OnceLock::new(),
        }
    }

    pub(crate) fn for_pipeline(
        predicate: Expr,
        input_schema: &Schema,
        compaction_threshold: f64,
        metrics: Arc<OperatorMetrics>,
        ctx: &crate::engine::ExecutionContext<'_>,
    ) -> exn::Result<Self, ExecError> {
        let mut op = Self::new(predicate, compaction_threshold, metrics);
        if op.predicate.contains_external() {
            let worker = ctx.config.worker_id.clone().unwrap_or_else(|| {
                ctx.worker_shard
                    .map_or_else(|| "local".to_owned(), |(id, _)| id.to_string())
            });
            op.external = Some(ExternalProgram::compile(
                std::slice::from_ref(&op.predicate),
                input_schema,
                &ctx.config.udf_registry,
                &worker,
            )?);
        } else {
            op.recompile_builtin(input_schema);
        }
        Ok(op)
    }

    #[cfg(feature = "test-utils")]
    pub fn new_compiled(
        predicate: Expr,
        input_schema: &Schema,
        compaction_threshold: f64,
        metrics: Arc<OperatorMetrics>,
    ) -> Self {
        let mut op = Self::new(predicate, compaction_threshold, metrics);
        op.recompile_builtin(input_schema);
        op
    }

    pub(crate) fn recompile_builtin(&mut self, input_schema: &Schema) {
        // Builtins support the existing per-expression fallback on schema drift.
        // External calls always use the fallible pipeline constructor above.
        let schema_arc = Arc::new(input_schema.clone());
        self.compiled = OnceLock::from(
            ExprCompiler::compile_filter_arc(&self.predicate, Arc::clone(&schema_arc), None).ok(),
        );
        self.lane_filter = OnceLock::from(LaneFilterEval::try_compile(&self.predicate, schema_arc));
    }

    /// Only comparisons of already materialized values can move across the output
    /// buffer. Calls, casts and arithmetic keep their evaluation and error ordering.
    pub fn can_filter_final_groups(&self, schema: &Schema) -> bool {
        let value = |expr: &Expr| matches!(expr, Expr::Column { .. } | Expr::Literal(_));
        match &self.predicate {
            Expr::BinaryExpr {
                left, right, op, ..
            } if (op.is_comparison() || op.is_distinct_comparison())
                && value(left)
                && value(right) =>
            {
                let (Ok(left), Ok(right)) = (left.data_type(schema), right.data_type(schema))
                else {
                    return false;
                };
                // Keep implicit fallible coercions and semi-structured comparisons outside.
                (left == right && !matches!(left, DataType::Variant))
                    || matches!(
                        (left, right),
                        (DataType::Decimal(..), DataType::Decimal(..))
                    )
            }
            Expr::IsNull(expr) | Expr::IsNotNull(expr) => {
                value(expr) && expr.data_type(schema).is_ok()
            }
            _ => false,
        }
    }

    pub fn process(&self, batch: RowVector) -> exn::Result<Option<RowVector>, ExecError> {
        self.process_driver(batch, &mut DriverUdfs::default(), None)
    }

    pub(crate) fn process_driver(
        &self,
        batch: RowVector,
        state: &mut DriverUdfs,
        ctx: Option<&crate::engine::ExecutionContext<'_>>,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        let t0 = Instant::now();
        let in_rows = batch.active_rows() as u64;
        self.metrics.add_rows_in(in_rows);
        self.metrics.add_batches_in(1);

        if batch.num_rows == 0 || in_rows == 0 {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(None);
        }

        let selection = batch.selection.as_ref();
        let combined = if let Some(program) = &self.external {
            let values = program.eval(&batch, state, ctx)?;
            crate::expr_compile::filter::boolean_selection(&values[0], selection)?
        } else {
            let lane = self.lane_filter.get_or_init(|| {
                LaneFilterEval::try_compile(&self.predicate, Arc::clone(&batch.schema))
            });
            if let Some(result) = lane.as_ref().and_then(|lf| lf.try_eval(&batch, selection)) {
                result?
            } else {
                let compiled = self.compiled.get_or_init(|| {
                    ExprCompiler::compile_filter_arc(
                        &self.predicate,
                        Arc::clone(&batch.schema),
                        None,
                    )
                    .ok()
                });
                match compiled
                    .as_ref()
                    .and_then(|program| program.try_eval_filter_trusted(&batch, selection))
                {
                    Some(result) => result?,
                    None => eval_filter_with_active(&self.predicate, &batch, selection)?,
                }
            }
        };
        let active = combined.active_count();
        if active == 0 {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(None);
        }

        let mut out = batch.with_selection(combined);
        let ratio = (active as f64) / (out.num_rows as f64);
        if ratio < self.compaction_threshold {
            out = out.into_compact();
        }

        self.metrics.add_output_bytes(out.decoded_bytes() as u64);
        self.metrics.add_rows_out(active as u64);
        self.metrics.add_batches_out(1);
        self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(Some(out))
    }
}
