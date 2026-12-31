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

use std::ops::ControlFlow;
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

/// One input morsel can feed many alternatives. Deliver each immediately so
/// downstream aggregation can consume it before the next alternative is built.
pub struct ExpandOp {
    projections: Vec<Vec<Expr>>,
    schema: Arc<Schema>,
    pub metrics: Arc<OperatorMetrics>,
    pub compiled: OnceLock<Option<Vec<CompiledProgram>>>,
}
impl ExpandOp {
    pub fn new(projections: Vec<Vec<Expr>>, schema: Schema) -> Self {
        Self {
            projections,
            schema: Arc::new(schema),
            metrics: OperatorMetrics::new_arc(),
            compiled: OnceLock::new(),
        }
    }

    pub fn new_compiled(
        projections: Vec<Vec<Expr>>,
        input_schema: &Schema,
        schema: Schema,
    ) -> Self {
        let op = Self::new(projections, schema);
        op.programs(Arc::new(input_schema.clone()));
        op
    }

    fn programs(&self, schema: Arc<Schema>) -> Option<&[CompiledProgram]> {
        self.compiled
            .get_or_init(|| {
                self.projections
                    .iter()
                    .map(|set| ExprCompiler::compile_arc(set, Arc::clone(&schema), None))
                    .collect::<Result<Vec<_>, _>>()
                    .ok()
            })
            .as_deref()
    }

    #[cfg(feature = "test-utils")]
    pub fn process(
        &self,
        batch: RowVector,
        mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        self.process_until(batch, |out| emit(out).map(ControlFlow::Continue))
    }

    pub(crate) fn process_until(
        &self,
        batch: RowVector,
        mut emit: impl FnMut(RowVector) -> exn::Result<ControlFlow<()>, ExecError>,
    ) -> exn::Result<(), ExecError> {
        let batch = batch.compact();
        self.metrics.add_rows_in(batch.num_rows as u64);
        self.metrics.add_batches_in(1);
        if batch.num_rows == 0 {
            return Ok(());
        }
        let compiled = self.programs(Arc::clone(&batch.schema));
        for (index, set) in self.projections.iter().enumerate() {
            let start = Instant::now();
            let cols = match compiled.and_then(|programs| programs[index].try_eval_trusted(&batch))
            {
                Some(result) => result?,
                None => set
                    .iter()
                    .map(|e| eval_expr(e, &batch))
                    .collect::<Result<Vec<_>, _>>()?,
            };
            let out = RowVector::new_with_rows(self.schema.clone(), cols, batch.num_rows)
                .map_err(ExecError::from_vector)?;
            self.metrics.add_rows_out(out.num_rows as u64);
            self.metrics.add_batches_out(1);
            self.metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
            if emit(out)?.is_break() {
                break;
            }
        }
        Ok(())
    }
}
