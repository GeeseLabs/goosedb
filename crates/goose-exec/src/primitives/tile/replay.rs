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

//! Cold single-row diagnostic replay. Source rows and build handles belong to
//! the faulting tile. Never acquire a second visit, limit or sequence number.

use std::sync::Arc;

use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::TileProgram;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::expr_compile::ExprCompiler;
use crate::primitives::lane_ir::TileFrame;

fn project(one: &RowVector, indices: Option<&[usize]>) -> Vec<Vector> {
    match indices {
        Some(indices) => indices.iter().map(|&i| one.columns[i].clone()).collect(),
        None => one.columns.clone(),
    }
}

impl TileProgram {
    #[cold]
    pub(super) fn replay(
        &self,
        mut one: RowVector,
        frame: &TileFrame,
        lane: usize,
        pc: usize,
    ) -> exn::Result<(), ExecError> {
        for (idx, step) in self.steps().iter().enumerate() {
            match step {
                StreamStep::Project { op, .. } => {
                    let exprs = ExprCompiler::compile(&op.exprs, &one.schema, None)?;
                    if exprs
                        .block_for_schema(&one.schema)
                        .is_some_and(|b| b.has_volatile())
                    {
                        break;
                    }
                    let cols = exprs.eval(&one)?;
                    one = RowVector::new_with_rows(op.output_schema.clone(), cols, 1)
                        .map_err(ExecError::from_vector)?;
                }
                StreamStep::Filter { op, .. } => {
                    let predicate = ExprCompiler::compile_filter(&op.predicate, &one.schema, None)?;
                    if predicate
                        .block_for_schema(&one.schema)
                        .is_some_and(|b| b.has_volatile())
                        || predicate.eval_filter(&one)?.is_empty_selection()
                    {
                        break;
                    }
                }
                StreamStep::UniqueGroup { agg, .. } => {
                    one = agg.finalize_unique_partial_batch(&one)?;
                }
                StreamStep::RowNumbers { schema, .. } => {
                    let (_, reg) = self
                        .number_slots
                        .iter()
                        .find(|(step, _)| *step == idx)
                        .expect("numbered step");
                    let value = frame.lo[usize::from(reg.0)][lane] as i64;
                    one.columns
                        .push(Vector::new_constant(ScalarValue::Int64(value), 1));
                    one.schema = schema.clone();
                }
                StreamStep::NotIn(op) => {
                    one.columns
                        .push(Vector::new_constant(ScalarValue::Boolean(false), 1));
                    one.schema = Arc::new(op.output_schema().clone());
                }
                StreamStep::CandidateJoin(join) => {
                    one.columns = project(&one, join.columns().2);
                    one.schema = join.output_schema().clone();
                }
                StreamStep::ElidedJoinProject {
                    left_indices,
                    output_schema,
                    ..
                } => {
                    one.columns = project(&one, left_indices.as_deref());
                    one.schema = output_schema.clone();
                }
                StreamStep::HashJoinProbe {
                    table,
                    probe_keys,
                    output_schema,
                    output_projection,
                    residual_filter,
                    ..
                } => {
                    let probe = self
                        .probes
                        .iter()
                        .find(|p| p.step == idx)
                        .expect("lowered probe");
                    if pc < probe.residual.start {
                        let keys = ExprCompiler::compile(probe_keys, &one.schema, None)?;
                        if keys
                            .block_for_schema(&one.schema)
                            .is_some_and(|b| !b.has_volatile())
                        {
                            keys.eval(&one)?;
                        }
                        break;
                    }
                    let row = probe.slot.map_or(Some(0), |r| {
                        let d = usize::from(r.0);
                        (frame.valid[d] & (1 << lane) != 0).then(|| frame.lo[d][lane] as u32)
                    });
                    let build = &table.build_batch.schema;
                    let value = |i: usize| {
                        if let Some(row) = row {
                            table.gather_field(i, &[row])
                        } else {
                            Ok(Vector::new_constant(
                                ScalarValue::Null(build.field(i).data_type.clone()),
                                1,
                            ))
                        }
                    };
                    if probe.residual.contains(&pc)
                        && let Some(filter) = residual_filter
                    {
                        one.columns.extend(
                            (0..build.len())
                                .map(value)
                                .collect::<exn::Result<Vec<_>, _>>()?,
                        );
                        one.schema = Arc::new(one.schema.merge(build));
                        let predicate = ExprCompiler::compile_filter(filter, &one.schema, None)?;
                        if predicate
                            .block_for_schema(&one.schema)
                            .is_some_and(|b| !b.has_volatile())
                        {
                            predicate.eval_filter(&one)?;
                        }
                        break;
                    }
                    if let Some((l, r)) = output_projection {
                        one.columns = project(&one, Some(l));
                        for &field in r {
                            one.columns.push(value(
                                table.right_col_map.as_ref().map_or(field, |map| map[field]),
                            )?);
                        }
                    } else {
                        if table.join_type == JoinType::RightSemi {
                            one.columns.clear();
                        }
                        if !matches!(table.join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
                            one.columns
                                .extend(
                                    (0..build.len())
                                        .map(value)
                                        .collect::<exn::Result<Vec<_>, _>>()?,
                                );
                        }
                    }
                    one.schema = output_schema.clone();
                }
                _ => {}
            }
        }
        Ok(())
    }
}
