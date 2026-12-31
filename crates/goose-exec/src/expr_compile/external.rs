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

//! The pipeline owns restored calls. Each logical driver owns the mutable
//! instances, including those used by nested, masked DAG blocks.
use std::cell::RefCell;
use std::sync::Arc;

use goose_function::{BoundUdf, DriverContext, EvalContext, FunctionError, UdfRegistry, UdfState};
use goose_ir::{Expr, Schema};
use goose_vector::{RowVector, Vector};

use super::{CompiledProgram, ExprCompiler, dag::CompileOptions};
use crate::ExecError;

pub(crate) struct Bindings<'a> {
    pub registry: &'a UdfRegistry,
    pub worker: &'a str,
    pub calls: Vec<Arc<dyn BoundUdf>>,
}

pub(crate) struct ExternalProgram {
    program: CompiledProgram,
    calls: Vec<Arc<dyn BoundUdf>>,
    pub volatile: bool,
}

#[derive(Default)]
pub(crate) struct DriverUdfs {
    partition_index: u64,
    slots: RefCell<Vec<Box<dyn UdfState>>>,
}

impl DriverUdfs {
    pub fn new(partition_index: u64) -> Self {
        Self {
            partition_index,
            slots: RefCell::default(),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Slots<'a> {
    pub states: &'a RefCell<Vec<Box<dyn UdfState>>>,
    pub context: &'a EvalContext<'a>,
}

pub(crate) fn exec_error(error: impl Into<FunctionError>) -> exn::Exn<ExecError> {
    let error = error.into();
    exn::Exn::new(ExecError::new(error.code, error.message))
}

impl ExternalProgram {
    pub fn compile(
        exprs: &[Expr],
        schema: &Schema,
        registry: &UdfRegistry,
        worker: &str,
    ) -> exn::Result<Box<Self>, ExecError> {
        let mut bindings = Bindings {
            registry,
            worker,
            calls: vec![],
        };
        let program = ExprCompiler::compile_with_options(
            exprs,
            Arc::new(schema.clone()),
            None,
            CompileOptions::default(),
            Some(&mut bindings),
        )?;
        Ok(Box::new(Self {
            program,
            calls: bindings.calls,
            volatile: exprs.iter().any(Expr::contains_volatile_external),
        }))
    }

    pub fn eval(
        &self,
        batch: &RowVector,
        state: &mut DriverUdfs,
        ctx: Option<&crate::engine::ExecutionContext<'_>>,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        self.program.validate_batch(batch)?;
        if state.slots.get_mut().is_empty() {
            let context = DriverContext::new(state.partition_index);
            *state.slots.get_mut() = self
                .calls
                .iter()
                .map(|call| call.create_state(&context).map_err(exec_error))
                .collect::<exn::Result<_, _>>()?;
        }
        // Nested blocks copy Frame, but each invocation borrows exactly one
        // driver-local state for the duration of a single synchronous call.
        let current = goose_vector::QueryDeadline::current();
        let deadline = ctx.map_or(current, |ctx| current.earliest(ctx.config.query_deadline));
        let cancelled = || ctx.is_some_and(|ctx| ctx.check_cancelled().is_err());
        let context = EvalContext::new(&cancelled, deadline);
        self.program.block.eval_with_slots(
            batch,
            batch.selection.as_ref(),
            false,
            Some(Slots {
                states: &state.slots,
                context: &context,
            }),
        )
    }
}
