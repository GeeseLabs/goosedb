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
//! A conditional aggregate stores only the resulting CASE value.

use std::sync::Arc;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::expr_compile::ExprCompiler;
use crate::expr_compile::KeyPrograms;
use crate::memory_pool::MemoryPool;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::filtered::CompiledPredicate;
use crate::operators::hash_agg::filtered::replay_selection;
use crate::operators::project::ProjectOp;
use crate::primitives::lane_ir::materializer::scatter_guarded_value as guarded_value;

struct Guard {
    start: usize,
    end: usize,
    conditional: Option<AggFunc>,
    compiled: Option<CompiledPredicate>,
}

impl Guard {
    fn branches<'a>(
        &self,
        exprs: &'a [Expr],
    ) -> (&'a Expr, Option<&'a Expr>, Option<&'a ScalarValue>) {
        let first = &exprs[self.start];
        if let Some(func) = self.conditional {
            let (predicate, value, other) =
                AggSpec::conditional_arg(func, first).expect("bound conditional aggregate");
            (predicate, Some(value), other)
        } else {
            (first, None, None)
        }
    }
}

pub struct AggregateInputs {
    pub(crate) exprs: Vec<Expr>,
    pool: Option<Arc<MemoryPool>>,
    programs: KeyPrograms,
    guards: Vec<Guard>,
    pub(crate) output_schema: Arc<Schema>,
    pub(crate) metrics: Arc<OperatorMetrics>,
}

#[derive(Default)]
struct Bindings {
    exprs: Vec<Expr>,
    fields: Vec<Field>,
}

impl Bindings {
    fn bind(&mut self, expr: &mut Expr, dt: &DataType) -> usize {
        let slot = self.fields.len();
        let field = Field::nullable(format!("value_{slot}"), dt.clone());
        self.exprs
            .push(std::mem::replace(expr, goose_ir::col_ref(&field)));
        self.fields.push(field);
        slot
    }
}

pub(super) fn bind(
    exec: &mut HashAggExec,
    input_schema: Schema,
    metrics: Arc<OperatorMetrics>,
    pool: Option<&Arc<MemoryPool>>,
) -> StreamStep {
    let mut inputs = Bindings::default();
    let mut guards = Vec::new();
    for (expr, dt) in exec.group_exprs.iter_mut().zip(&exec.key_types) {
        inputs.bind(expr, dt);
    }
    let mut prepared = exec
        .prepared_args
        .take()
        .filter(|p| p.applies_to(&exec.agg_specs));
    for (i, spec) in Arc::make_mut(&mut exec.agg_specs).iter_mut().enumerate() {
        let start = inputs.fields.len();
        let conditional = spec.conditional().map(|_| spec.func);
        if let Some(expr) = &mut spec.filter_expr {
            inputs.bind(expr, &DataType::Boolean);
        }
        if let Some(expr) = &mut spec.arg_expr {
            inputs.bind(expr, &spec.input_type);
        }
        if !spec.capabilities().config_extra_arg
            && let Some(expr) = &mut spec.extra_arg
        {
            inputs.bind(expr, &spec.extra_type);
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
                inputs.bind(&mut sort.expr, &dt);
            }
        }
        if spec.filter_expr.is_some() || conditional.is_some() {
            let compiled = prepared
                .as_mut()
                .and_then(|p| p.compiled_filters.get_mut(i)?.take());
            guards.push(Guard {
                start,
                end: inputs.fields.len(),
                conditional,
                compiled,
            });
        }
    }
    let Bindings { exprs, fields } = inputs;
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
        pool: pool.cloned(),
        guards,
        programs,
        output_schema,
        metrics,
    }))
}

impl AggregateInputs {
    pub(crate) fn recompile(&mut self, schema: &Schema) {
        self.programs =
            KeyPrograms::new(&self.exprs, &Arc::new(schema.clone())).with_pool(self.pool.as_ref());
        for guard in &mut self.guards {
            guard.compiled = CompiledPredicate::compile(guard.branches(&self.exprs).0, schema);
        }
    }

    pub(crate) fn process(&self, batch: RowVector) -> exn::Result<RowVector, ExecError> {
        let active = batch.active_rows();
        self.metrics.add_rows_in(active as u64);
        self.metrics.add_batches_in(1);
        if active == 0 {
            return Ok(RowVector::empty(self.output_schema.clone()));
        }
        let _scope = self
            .pool
            .as_ref()
            .and_then(MemoryPool::enter_eval_memory_scope);
        let mut cols = Vec::with_capacity(self.exprs.len());
        for guard in &self.guards {
            self.append_plain(&batch, &mut cols, guard.start)?;
            let (predicate, branch, other) = guard.branches(&self.exprs);
            let selected = match replay_selection(predicate, &batch, guard.compiled.as_ref()) {
                Ok(selected) => selected,
                // Like ordinary aggregation, let CASE resolve a speculative
                // predicate failure strictly. Never repeat a volatile predicate.
                Err(error)
                    if branch.is_some()
                        && error.code.is_try_recoverable()
                        && predicate.is_deterministic_scalar() =>
                {
                    cols.push(ExprCompiler::eval_expr(&self.exprs[guard.start], &batch)?);
                    continue;
                }
                Err(error) => return Err(error),
            };
            let count = selected.active_count();
            let other = other.filter(|_| count < active);
            let mut scratch = EvalScratchGuard::default();
            let rows = if selected.is_all_selected()
                || (branch.is_none() && guard.end == guard.start + 1)
            {
                None
            } else {
                let capacity = if other.is_some() && count > 0 {
                    active
                } else {
                    count
                };
                scratch
                    .try_reserve_total(capacity.saturating_mul(size_of::<u32>()))
                    .map_err(ExecError::from_vector)?;
                let mut rows = Vec::with_capacity(capacity);
                rows.extend(selected.iter_selected().map(|r| r as u32));
                if capacity > count {
                    rows.extend(
                        batch
                            .active_indices()
                            .filter(|&r| !selected.is_selected(r))
                            .map(|r| r as u32),
                    );
                }
                Some(rows)
            };
            let (rows, misses) = rows
                .as_deref()
                .map_or((None, &[][..]), |r| (Some(&r[..count]), &r[count..]));
            if branch.is_none() {
                let truth = if selected.is_all_selected() || selected.is_empty_selection() {
                    Vector::new_constant(
                        ScalarValue::Boolean(selected.is_all_selected()),
                        batch.num_rows,
                    )
                } else {
                    Vector::Flat(FlatVector::Boolean {
                        values: selected
                            .try_into_bitmap(goose_vector::eval_memory::try_reserve_eval_bytes)
                            .map_err(ExecError::from_vector)?,
                        nulls: None,
                    })
                };
                cols.push(truth);
            }
            for i in cols.len()..guard.end {
                let dt = &self.output_schema.field(i).data_type;
                let expr = branch.unwrap_or(&self.exprs[i]);
                cols.push(guarded_value(
                    dt,
                    batch.num_rows,
                    rows,
                    other.map(|v| (v, misses)),
                    || match rows {
                        None => self.programs.eval_one(i, expr, &batch),
                        Some(indices) => self.programs.eval_on_rows(i, expr, &batch, indices),
                    },
                )?);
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
