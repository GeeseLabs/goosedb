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

//! Shared candidate-pair join emitter with compiled residual-predicate projection,
//! reused by `ie_join` and `merge_join`.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::operators::subquery_join::ResidualProjection;
use crate::spill_buffer::SpillableBatchBuffer;

pub(crate) struct JoinEmitSpec<'a> {
    pub(crate) join_type: JoinType,
    pub(crate) left_schema: &'a Arc<Schema>,
    pub(crate) right_schema: &'a Arc<Schema>,
    pub(crate) output_schema: &'a Arc<Schema>,
    pub(crate) output_projection: Option<&'a (Vec<usize>, Vec<usize>)>,
    pub(crate) residual: Option<&'a Expr>,
    pub(crate) batch_size: usize,
}

pub(crate) struct JoinPairEmitter<'a> {
    pub(crate) join_type: JoinType,
    left_cols: Vec<usize>,
    right_cols: Vec<usize>,
    left_null_types: Vec<DataType>,
    right_null_types: Vec<DataType>,
    output_schema: Arc<Schema>,
    residual: Option<ResidualProjection<'a>>,
    pub(crate) batch_size: usize,
    out: &'a mut SpillableBatchBuffer,
}

impl<'a> JoinPairEmitter<'a> {
    pub(crate) fn new(
        spec: JoinEmitSpec<'a>,
        out: &'a mut SpillableBatchBuffer,
    ) -> exn::Result<Self, ExecError> {
        let (left_cols, right_cols) = match spec.join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => {
                let l = spec
                    .output_projection
                    .map_or_else(|| (0..spec.left_schema.len()).collect(), |(l, _)| l.clone());
                (l, Vec::new())
            }
            _ => spec.output_projection.cloned().unwrap_or_else(|| {
                (
                    (0..spec.left_schema.len()).collect(),
                    (0..spec.right_schema.len()).collect(),
                )
            }),
        };
        let left_null_types = left_cols
            .iter()
            .map(|&i| spec.left_schema.field(i).data_type.clone())
            .collect();
        let right_null_types = right_cols
            .iter()
            .map(|&i| spec.right_schema.field(i).data_type.clone())
            .collect();
        let residual = spec
            .residual
            .map(|expr| ResidualProjection::new(expr, spec.left_schema, spec.right_schema))
            .transpose()?;
        Ok(Self {
            join_type: spec.join_type,
            left_cols,
            right_cols,
            left_null_types,
            right_null_types,
            output_schema: Arc::clone(spec.output_schema),
            residual,
            batch_size: spec.batch_size.max(1),
            out,
        })
    }

    pub(crate) fn has_residual(&self) -> bool {
        self.residual.is_some()
    }

    pub(crate) fn emit_left_only_slice(&mut self, left: &RowVector) -> exn::Result<(), ExecError> {
        let n = left.num_rows;
        if n == 0 {
            return Ok(());
        }
        let mut off = 0;
        while off < n {
            let len = (n - off).min(self.batch_size);
            let sub = if off == 0 && len == n {
                left.clone()
            } else {
                left.slice(off, len)
            };
            let mut cols = Vec::with_capacity(self.left_cols.len() + self.right_cols.len());
            for &ci in &self.left_cols {
                cols.push(sub.column(ci).clone());
            }
            for dt in &self.right_null_types {
                cols.push(Vector::new_constant(ScalarValue::Null(dt.clone()), len));
            }
            let batch = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, len)
                .map_err(ExecError::from_vector)?;
            self.out.push(batch)?;
            off += len;
        }
        Ok(())
    }

    pub(crate) fn emit_left_only_indices(
        &mut self,
        left: &RowVector,
        indices: &[u32],
    ) -> exn::Result<(), ExecError> {
        if indices.is_empty() {
            return Ok(());
        }
        for chunk in indices.chunks(self.batch_size) {
            let n = chunk.len();
            let mut cols = Vec::with_capacity(self.left_cols.len() + self.right_cols.len());
            for &ci in &self.left_cols {
                cols.push(left.column(ci).take(chunk));
            }
            for dt in &self.right_null_types {
                cols.push(Vector::new_constant(ScalarValue::Null(dt.clone()), n));
            }
            let batch = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, n)
                .map_err(ExecError::from_vector)?;
            self.out.push(batch)?;
        }
        Ok(())
    }

    pub(crate) fn emit_right_only_slice(
        &mut self,
        right: &RowVector,
    ) -> exn::Result<(), ExecError> {
        let n = right.num_rows;
        if n == 0 {
            return Ok(());
        }
        let mut off = 0;
        while off < n {
            let len = (n - off).min(self.batch_size);
            let sub = if off == 0 && len == n {
                right.clone()
            } else {
                right.slice(off, len)
            };
            let mut cols = Vec::with_capacity(self.left_cols.len() + self.right_cols.len());
            for dt in &self.left_null_types {
                cols.push(Vector::new_constant(ScalarValue::Null(dt.clone()), len));
            }
            for &ci in &self.right_cols {
                cols.push(sub.column(ci).clone());
            }
            let batch = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, len)
                .map_err(ExecError::from_vector)?;
            self.out.push(batch)?;
            off += len;
        }
        Ok(())
    }

    pub(crate) fn emit_right_only_indices(
        &mut self,
        right: &RowVector,
        indices: &[u32],
    ) -> exn::Result<(), ExecError> {
        if indices.is_empty() {
            return Ok(());
        }
        for chunk in indices.chunks(self.batch_size) {
            let n = chunk.len();
            let mut cols = Vec::with_capacity(self.left_cols.len() + self.right_cols.len());
            for dt in &self.left_null_types {
                cols.push(Vector::new_constant(ScalarValue::Null(dt.clone()), n));
            }
            for &ci in &self.right_cols {
                cols.push(right.column(ci).take(chunk));
            }
            let batch = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, n)
                .map_err(ExecError::from_vector)?;
            self.out.push(batch)?;
        }
        Ok(())
    }

    /// Evaluates optional residual filter on `(left[l_indices], right[r_indices])`, updates match
    /// bitmaps, and emits matched output rows for `Inner`/`Left`/`Right`/`Full`.
    pub(crate) fn flush_pairs(
        &mut self,
        left: &RowVector,
        right: &RowVector,
        l_indices: &mut Vec<u32>,
        r_indices: &mut Vec<u32>,
        mut left_matched: Option<&mut MutableBitmap>,
        mut right_matched: Option<&mut MutableBitmap>,
    ) -> exn::Result<(), ExecError> {
        if l_indices.is_empty() {
            return Ok(());
        }
        let (fl, fr) = if let Some(residual) = &self.residual {
            let selected = residual.eval_pairs(left, right, l_indices, r_indices)?;
            let mut fl = Vec::with_capacity(selected.active_count());
            let mut fr = Vec::with_capacity(selected.active_count());
            for pos in selected.iter_selected() {
                fl.push(l_indices[pos]);
                fr.push(r_indices[pos]);
            }
            l_indices.clear();
            r_indices.clear();
            (fl, fr)
        } else {
            (std::mem::take(l_indices), std::mem::take(r_indices))
        };

        if let Some(bm) = left_matched.as_mut() {
            for &lr in &fl {
                bm.set(lr as usize);
            }
        }
        if let Some(bm) = right_matched.as_mut() {
            for &rr in &fr {
                bm.set(rr as usize);
            }
        }
        if matches!(
            self.join_type,
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
        ) && !fl.is_empty()
        {
            for (lc, rc) in fl.chunks(self.batch_size).zip(fr.chunks(self.batch_size)) {
                let n = lc.len();
                let mut cols = Vec::with_capacity(self.left_cols.len() + self.right_cols.len());
                for &ci in &self.left_cols {
                    cols.push(left.column(ci).take(lc));
                }
                for &ci in &self.right_cols {
                    cols.push(right.column(ci).take(rc));
                }
                let batch = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, n)
                    .map_err(ExecError::from_vector)?;
                self.out.push(batch)?;
            }
        }
        Ok(())
    }
}
