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

//! Row-to-columnar gather kernels for `TupleContainer`.

use goose_vector::Vector;

use crate::error::ExecError;
use crate::operators::hash_join::NULL_ROW_SENTINEL;
use crate::operators::hash_join::tuple_store::TupleContainer;
use crate::primitives::tuple_arena::ColumnGatherer;
use crate::primitives::tuple_arena::GatherColSpec;
use crate::primitives::tuple_arena::VariantBacking;

/// Row-gather micro-block size: 64 row slots fit in L1d so all K column sweeps hit L1.
const GATHER_BLOCK_SIZE: usize = 64;

impl TupleContainer {
    pub(crate) fn gather_column(
        &self,
        slot: usize,
        row_ids: &[u32],
        has_null_sentinel: bool,
        share_slabs: bool,
    ) -> exn::Result<Vector, ExecError> {
        let mut out = self.gather_columns(&[slot], row_ids, has_null_sentinel, share_slabs)?;
        Ok(out.pop().expect("single gathered column"))
    }

    /// Gathers all requested build columns in `slots` using 64-row L1-resident micro-blocks:
    /// resolves 64 row pointers into L1d once, then sweeps each requested column with a
    /// monomorphized branch-minimized inner loop (64x fewer type dispatches).
    pub(crate) fn gather_columns(
        &self,
        slots: &[usize],
        row_ids: &[u32],
        has_null_sentinel: bool,
        share_slabs: bool,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        let n = row_ids.len();
        if slots.is_empty() {
            return Ok(Vec::new());
        }
        if n == 0 {
            return Ok(slots
                .iter()
                .map(|&s| Vector::new_null(self.layout.schema.field(s).data_type.clone(), 0))
                .collect());
        }
        if has_null_sentinel && row_ids.iter().all(|&r| r == NULL_ROW_SENTINEL) {
            return Ok(slots
                .iter()
                .map(|&s| Vector::new_null(self.layout.schema.field(s).data_type.clone(), n))
                .collect());
        }

        let mut outputs: Vec<ColumnGatherer> = slots
            .iter()
            .map(|&slot| {
                ColumnGatherer::new(
                    self.layout.kinds[slot],
                    n,
                    has_null_sentinel || self.col_has_nulls[slot],
                    share_slabs,
                )
            })
            .collect();
        let col_offsets: Vec<usize> = slots.iter().map(|&s| self.layout.col_offsets[s]).collect();
        let col_has_nulls: Vec<bool> = slots.iter().map(|&s| self.col_has_nulls[s]).collect();

        let var_bufs = self.var_buffers.as_slice();
        let variant_backing = VariantBacking::IndexedPages(self.variant_buffers.as_slice());

        if !has_null_sentinel {
            // Fast path (Inner / Right / unmatched Right): no NULL_ROW_SENTINEL possible.
            let mut row_ptrs: [&[u8]; GATHER_BLOCK_SIZE] = [&[]; GATHER_BLOCK_SIZE];
            let mut base = 0usize;
            while base < n {
                let count = (n - base).min(GATHER_BLOCK_SIZE);
                self.rows
                    .resolve_row_ptrs(&row_ids[base..base + count], &mut row_ptrs[..count]);
                let block = &row_ptrs[..count];
                for (((out, &slot), &off), &col_nullable) in outputs
                    .iter_mut()
                    .zip(slots)
                    .zip(&col_offsets)
                    .zip(&col_has_nulls)
                {
                    out.gather_dense_block::<true>(
                        block,
                        GatherColSpec {
                            slot,
                            off,
                            nullable: col_nullable,
                        },
                        var_bufs,
                        variant_backing,
                    )
                    .map_err(ExecError::from_vector)?;
                }
                base += count;
            }
        } else {
            // Outer-join path where some `row_ids` equal `NULL_ROW_SENTINEL`.
            let mut row_ptrs: [Option<&[u8]>; GATHER_BLOCK_SIZE] = [None; GATHER_BLOCK_SIZE];
            let mut base = 0usize;
            while base < n {
                let count = (n - base).min(GATHER_BLOCK_SIZE);
                self.rows.resolve_opt_row_ptrs(
                    &row_ids[base..base + count],
                    NULL_ROW_SENTINEL,
                    &mut row_ptrs[..count],
                );
                let block = &row_ptrs[..count];
                for ((out, &slot), &off) in outputs.iter_mut().zip(slots).zip(&col_offsets) {
                    out.gather_nullable_block::<true>(block, slot, off, var_bufs, variant_backing)
                        .map_err(ExecError::from_vector)?;
                }
                base += count;
            }
        }

        outputs
            .into_iter()
            .map(|o| o.finish(&self.var_buffers).map_err(ExecError::from_vector))
            .collect()
    }
}
