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

//! Bind raw spill inputs in evaluation order. A FILTER produces a stored
//! truth column and guards exactly the following arguments of its aggregate.

use std::sync::Arc;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::Schema;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::expr_compile::case::scatter_selected;
use crate::expr_eval::KeyPrograms;
use crate::memory_pool::MemoryPool;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::filtered::CompiledPredicate;
use crate::operators::hash_agg::filtered::replay_selection;
use crate::operators::project::ProjectOp;

struct Guard {
    predicate: usize,
    end: usize,
    compiled: Option<CompiledPredicate>,
}

pub struct AggregateInputs {
    exprs: Vec<Expr>,
    programs: KeyPrograms,
    guards: Vec<Guard>,
    pub(crate) output_schema: Arc<Schema>,
    pub(crate) metrics: Arc<OperatorMetrics>,
}

pub(super) fn bind(
    exec: &mut HashAggExec,
    input_schema: Schema,
    metrics: Arc<OperatorMetrics>,
    pool: Option<&Arc<MemoryPool>>,
) -> StreamStep {
    let mut exprs = Vec::new();
    let mut fields = Vec::new();
    let mut guards = Vec::new();
    let mut bind = |expr: &mut Expr, dt: &DataType| {
        let slot = fields.len();
        let field = Field::nullable(format!("value_{slot}"), dt.clone());
        exprs.push(std::mem::replace(expr, goose_ir::col_ref(&field)));
        fields.push(field);
        slot
    };
    for (expr, dt) in exec.group_exprs.iter_mut().zip(&exec.key_types) {
        bind(expr, dt);
    }
    let mut prepared = exec.prepared_args.take();
    for (i, spec) in Arc::make_mut(&mut exec.agg_specs).iter_mut().enumerate() {
        let predicate = spec
            .filter_expr
            .as_mut()
            .map(|expr| bind(expr, &DataType::Boolean));
        let mut end = predicate.map_or(0, |slot| slot + 1);
        if let Some(expr) = &mut spec.arg_expr {
            end = bind(expr, &spec.input_type) + 1;
        }
        if !spec.capabilities().config_extra_arg
            && let Some(expr) = &mut spec.extra_arg
        {
            end = bind(expr, &spec.extra_type) + 1;
        }
        // Ordered-set aggregates use the argument itself as their single order key.
        if matches!(spec.func, AggFunc::Mode | AggFunc::PercentileDisc)
            && spec.order_by.len() == 1
            && let Some(arg) = &spec.arg_expr
        {
            Arc::make_mut(&mut spec.order_by)[0].expr = arg.clone();
        } else if !spec.ordering().is_empty() {
            for sort in Arc::make_mut(&mut spec.order_by) {
                let dt = sort.expr.get_type();
                end = bind(&mut sort.expr, &dt) + 1;
            }
        }
        if let Some(predicate) = predicate {
            let compiled = prepared
                .as_mut()
                .and_then(|p| p.compiled_filters.get_mut(i)?.take());
            guards.push(Guard {
                predicate,
                end,
                compiled,
            });
        }
    }
    let output_schema = Arc::new(Schema::new(fields));
    exec.recompile_inputs(&output_schema);
    if guards.is_empty() {
        return StreamStep::Project {
            op: ProjectOp::new(exprs, output_schema, metrics),
            name: "ProjectExec".to_owned(),
        };
    }
    let programs = KeyPrograms::new(&exprs, &Arc::new(input_schema)).with_pool(pool);
    StreamStep::AggregateInputs(Box::new(AggregateInputs {
        exprs,
        guards,
        programs,
        output_schema,
        metrics,
    }))
}

impl AggregateInputs {
    pub(crate) fn process(&self, batch: RowVector) -> exn::Result<RowVector, ExecError> {
        let active = batch.active_rows();
        self.metrics.add_rows_in(active as u64);
        self.metrics.add_batches_in(1);
        if active == 0 {
            return Ok(RowVector::empty(self.output_schema.clone()));
        }
        let mut cols = Vec::with_capacity(self.exprs.len());
        for guard in &self.guards {
            self.append_plain(&batch, &mut cols, guard.predicate)?;
            let selected = replay_selection(
                &self.exprs[guard.predicate],
                &batch,
                guard.compiled.as_ref(),
            )?;
            let count = selected.active_count();
            let values = selected.into_bitmap();
            cols.push(Vector::Flat(FlatVector::Boolean {
                values: values.clone(),
                nulls: None,
            }));
            if cols.len() == guard.end {
                continue;
            }
            let mut scratch = EvalScratchGuard::default();
            scratch
                .try_reserve_total(count.saturating_mul(size_of::<u32>()))
                .map_err(ExecError::from_vector)?;
            let mut rows = Vec::with_capacity(count);
            rows.extend(values.iter_set_bits().map(|r| r as u32));
            for i in cols.len()..guard.end {
                let dt = &self.output_schema.field(i).data_type;
                cols.push(if rows.is_empty() {
                    Vector::new_null(dt.clone(), batch.num_rows)
                } else {
                    let value = self
                        .programs
                        .eval_on_rows(i, &self.exprs[i], &batch, &rows)?;
                    scatter_selected(value, dt, &rows, batch.num_rows)?
                });
            }
        }
        self.append_plain(&batch, &mut cols, self.exprs.len())?;
        let mut output = RowVector::new_with_rows(self.output_schema.clone(), cols, batch.num_rows)
            .map_err(ExecError::from_vector)?;
        if let Some(selection) = batch.selection {
            output = output.with_selection(selection);
        }
        Ok(output)
    }

    fn append_plain(
        &self,
        batch: &RowVector,
        cols: &mut Vec<Vector>,
        end: usize,
    ) -> exn::Result<(), ExecError> {
        for i in cols.len()..end {
            cols.push(self.programs.eval_one(i, &self.exprs[i], batch)?);
        }
        Ok(())
    }
}
