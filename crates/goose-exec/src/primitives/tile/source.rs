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

//! Bind row identities once per morsel. A dense tile needs only its base
//! and survivor word. Indexed input carries original row IDs, even when
//! it was already filtered by the source.

use goose_vector::RowVector;
use goose_vector::SelectivityVector;

use crate::error::ExecError;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileHostEnv;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::TileVecFile;
use crate::primitives::lane_ir::eval::TileState;
use crate::primitives::lane_ir::eval::eval_range;
use crate::primitives::lane_ir::operators::TileEvalRelease;
use crate::primitives::lane_ir::operators::check_deadline;
use crate::primitives::lane_ir::operators::with_tile_frame;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::span::HostBatchView;

pub(in crate::primitives) fn sparse_selection(
    active: Option<&SelectivityVector>,
    rows: usize,
) -> Option<&SelectivityVector> {
    active.filter(|s| s.active_count().saturating_mul(4) < rows)
}

impl HostBatchView {
    /// The sequential row-id range is implicit until the first compaction.
    #[inline]
    pub(in crate::primitives) fn tiles<'a>(
        &'a self,
        active: Option<&'a SelectivityVector>,
    ) -> impl Iterator<Item = TileSlice<'a>> {
        let sel = self.sel_slice();
        let bitmap = active
            .filter(|_| sel.is_none())
            .and_then(SelectivityVector::bitmap);
        let rows = self.active_len() as usize;
        (0..rows).step_by(TILE_LANES).map(move |base| {
            let tile_len = (rows - base).min(TILE_LANES);
            let full = tile_mask_for_len(tile_len);
            TileSlice {
                sel,
                base_idx: base,
                tile_len,
                active_mask: bitmap.map_or(full, |bm| full & bm.get_word(base / TILE_LANES)),
            }
        })
    }
}

/// Predicate consumers can request a mask directly, including on the
/// dictionary's value domain. No materialized boolean column is required.
pub(in crate::primitives) fn visit_masks(
    program: &LaneProgram,
    extra_masks: usize,
    wide: usize,
    batch: &RowVector,
    view: &HostBatchView,
    active: Option<&SelectivityVector>,
    mut emit: impl FnMut(usize, u64),
) -> exn::Result<(), ExecError> {
    let has_host = program.has_host_ops();
    let mut state = TileState::new(extra_masks, Vec::new());
    let mut vecs = has_host.then(|| TileVecFile::for_program(program));
    with_tile_frame(program.num_regs(), wide, |frame| {
        for tile in view.tiles(active) {
            if tile.base_idx.is_multiple_of(64 * TILE_LANES) {
                check_deadline()?;
            }
            if tile.active_mask == 0 {
                continue;
            }
            let mark = has_host.then(goose_vector::eval_memory::held_bytes);
            let mut host = vecs.as_mut().map(|vecs| TileHostEnv { batch, vecs });
            // SAFETY: The view owns the spans and supplies the tile indices.
            let out = unsafe {
                eval_range(
                    program,
                    view,
                    &mut state,
                    (0..program.insts.len(), |_| {}),
                    tile,
                    frame,
                    host.as_mut(),
                )
            };
            let _release = TileEvalRelease(mark.map_or(0, |m| {
                goose_vector::eval_memory::held_bytes().saturating_sub(m)
            }));
            if out.error_mask != 0 {
                return Err(out.into_exec_error_with_host(program, frame, vecs.as_mut()));
            }
            emit(tile.base_idx, out.active_mask);
            if let Some(v) = vecs.as_mut() {
                v.clear_tile();
            }
        }
        Ok(())
    })
}
