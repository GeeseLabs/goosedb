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

//! Batch-level output materializer for [`crate::primitives::lane_ir::LaneType::Vector`]
//! (`Utf8`, `Binary`, `Variant`, `Null`) projection slots across 64-lane tiles.

use std::hash::BuildHasher;

use goose_ir::DataType;
use goose_ir::hash::TableHashState;
use goose_ir::hash::TableMap;
use goose_vector::BinaryViewBuilder;
use goose_vector::StringViewBuilder;
use goose_vector::VariantSlice;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::host_call::TileVecValue;
use crate::primitives::lane_ir::host_call::append_vec_lane_binary;
use crate::primitives::lane_ir::host_call::append_vec_lane_utf8;
use crate::primitives::lane_ir::host_call::variant_lane_bytes;
use crate::primitives::lane_ir::operators::TileRegView;

const MAX_VARIANT_DEDUP_ENTRIES: usize = 4_096;

enum VecOutBuilder {
    Utf8(StringViewBuilder),
    Binary(BinaryViewBuilder),
    Variant {
        builder: VariantVectorBuilder,
        hasher: TableHashState,
        dedup: TableMap<u64, VariantSlice>,
    },
}

/// Monotone append-only materializer for variable-width and `Null` lane outputs.
///
/// Lazily allocates its typed builder only when the first non-null lane arrives so all-NULL
/// outputs materialize as zero-byte `Vector::Constant(Null)` without allocating view slabs.
/// Tracks `eval_memory` bytes reserved by the underlying builders and releases them on `Drop`
/// if evaluation aborts before [`Self::into_vector`] succeeds.
pub(crate) struct VecMaterializer {
    data_type: DataType,
    cap: usize,
    builder: Option<VecOutBuilder>,
    cursor: usize,
    reserved_bytes: usize,
}

impl Drop for VecMaterializer {
    fn drop(&mut self) {
        if self.reserved_bytes != 0 {
            goose_vector::eval_memory::release_eval_bytes(self.reserved_bytes);
            self.reserved_bytes = 0;
        }
    }
}

impl VecMaterializer {
    pub(crate) fn try_with_capacity(dt: &DataType, cap: usize) -> exn::Result<Self, ExecError> {
        if !matches!(
            dt,
            DataType::Null | DataType::Utf8 | DataType::Binary | DataType::Variant
        ) {
            exn::bail!(ExecError::type_mismatch(format!(
                "VecMaterializer only supports non-fixed types, got {dt}"
            )));
        }
        Ok(Self {
            data_type: dt.clone(),
            cap,
            builder: None,
            cursor: 0,
            reserved_bytes: 0,
        })
    }

    fn ensure_builder(&mut self) -> exn::Result<&mut VecOutBuilder, ExecError> {
        if self.builder.is_none() {
            let cap = self.cap.max(self.cursor);
            let before = goose_vector::eval_memory::held_bytes();
            let built = match &self.data_type {
                DataType::Utf8 => StringViewBuilder::try_with_capacity(cap)
                    .map(VecOutBuilder::Utf8)
                    .map_err(ExecError::from_vector),
                DataType::Binary => BinaryViewBuilder::try_with_capacity(cap)
                    .map(VecOutBuilder::Binary)
                    .map_err(ExecError::from_vector),
                DataType::Variant => VariantVectorBuilder::try_with_capacity(cap)
                    .map(|builder| VecOutBuilder::Variant {
                        builder,
                        hasher: TableHashState::default(),
                        dedup: TableMap::default(),
                    })
                    .map_err(ExecError::from_vector),
                other => Err(exn::Exn::new(ExecError::type_mismatch(format!(
                    "Unexpected non-null value for {other} vector materializer"
                )))),
            };
            let after = goose_vector::eval_memory::held_bytes();
            self.reserved_bytes = self
                .reserved_bytes
                .saturating_add(after.saturating_sub(before));
            let mut b = built?;
            match &mut b {
                VecOutBuilder::Utf8(sb) => {
                    for _ in 0..self.cursor {
                        sb.append_null();
                    }
                }
                VecOutBuilder::Binary(bb) => {
                    for _ in 0..self.cursor {
                        bb.append_null();
                    }
                }
                VecOutBuilder::Variant { builder: vb, .. } => {
                    for _ in 0..self.cursor {
                        vb.append_null();
                    }
                }
            }
            self.builder = Some(b);
        }
        Ok(self.builder.as_mut().expect("initialized above"))
    }

    #[inline]
    fn push_nulls(&mut self, count: usize) {
        if count == 0 {
            return;
        }
        if let Some(builder) = &mut self.builder {
            match builder {
                VecOutBuilder::Utf8(b) => {
                    for _ in 0..count {
                        b.append_null();
                    }
                }
                VecOutBuilder::Binary(b) => {
                    for _ in 0..count {
                        b.append_null();
                    }
                }
                VecOutBuilder::Variant { builder: b, .. } => {
                    for _ in 0..count {
                        b.append_null();
                    }
                }
            }
        }
        self.cursor += count;
    }

    #[inline]
    fn push_lane(
        &mut self,
        val: &TileVecValue,
        lane: usize,
        is_valid: bool,
    ) -> exn::Result<(), ExecError> {
        if !is_valid || self.data_type == DataType::Null {
            self.push_nulls(1);
            return Ok(());
        }
        let _ = self.ensure_builder()?;
        let before = goose_vector::eval_memory::held_bytes();
        let res = match self.builder.as_mut().expect("initialized above") {
            VecOutBuilder::Utf8(b) => append_vec_lane_utf8(b, val, lane),
            VecOutBuilder::Binary(b) => append_vec_lane_binary(b, val, lane),
            VecOutBuilder::Variant {
                builder,
                hasher,
                dedup,
            } => match variant_lane_bytes(val, lane)? {
                Some(bytes) => {
                    let hash = hasher.hash_one(bytes);
                    if let Some(&slice) = dedup.get(&hash)
                        && builder.slice_bytes(slice) == bytes
                    {
                        builder
                            .try_append_slice(slice)
                            .map_err(ExecError::from_vector)
                    } else {
                        builder
                            .try_append_variant_bytes_slice(bytes)
                            .map(|slice| {
                                if dedup.len() < MAX_VARIANT_DEDUP_ENTRIES {
                                    dedup.insert(hash, slice);
                                }
                            })
                            .map_err(ExecError::from_vector)
                    }
                }
                None => {
                    builder.append_null();
                    Ok(())
                }
            },
        };
        let after = goose_vector::eval_memory::held_bytes();
        self.reserved_bytes = self
            .reserved_bytes
            .saturating_add(after.saturating_sub(before));
        res?;
        self.cursor += 1;
        Ok(())
    }

    /// Pads trailing skipped dense tiles with NULLs up to `rows`.
    #[inline]
    pub(crate) fn pad_to(&mut self, rows: usize) {
        if rows > self.cursor {
            self.push_nulls(rows - self.cursor);
        }
    }

    #[inline]
    pub(crate) fn append_tile(
        &mut self,
        out_pos: usize,
        mask: u64,
        lanes: Option<&[u8]>,
        tile: TileRegView<'_>,
        reg: Reg,
    ) -> exn::Result<(), ExecError> {
        debug_assert_eq!(self.cursor, out_pos);
        let vecs = tile.vecs.expect("vector output requires TileVecFile");
        let vmask = tile.regs.valid[reg.0 as usize] & mask;
        let val = &vecs.slots[tile.program.vec_slot(reg)];
        match lanes {
            None => {
                if vmask == 0 {
                    self.push_nulls(TILE_LANES);
                    return Ok(());
                }
                for lane in 0..TILE_LANES {
                    self.push_lane(val, lane, ((vmask >> lane) & 1) != 0)?;
                }
            }
            Some(active_lanes) => {
                if vmask == 0 {
                    self.push_nulls(active_lanes.len());
                    return Ok(());
                }
                for &lane in active_lanes {
                    let l = lane as usize;
                    self.push_lane(val, l, ((vmask >> l) & 1) != 0)?;
                }
            }
        }
        Ok(())
    }

    /// Appends rows from a strictly-ascending sparse selection slice, filling gaps with NULL.
    #[inline]
    pub(crate) fn write_sparse_tile(
        &mut self,
        sel_tile: &[u32],
        full_mask: u64,
        tile: TileRegView<'_>,
        reg: Reg,
    ) -> exn::Result<(), ExecError> {
        let vecs = tile.vecs.expect("vector output requires TileVecFile");
        let vmask = tile.regs.valid[reg.0 as usize] & full_mask;
        let val = &vecs.slots[tile.program.vec_slot(reg)];
        for (i, &row_u32) in sel_tile.iter().enumerate() {
            let row = row_u32 as usize;
            debug_assert!(
                row >= self.cursor,
                "sparse selection indices must be strictly ascending"
            );
            if row > self.cursor {
                self.push_nulls(row - self.cursor);
            }
            self.push_lane(val, i, ((vmask >> i) & 1) != 0)?;
        }
        Ok(())
    }

    pub(crate) fn into_vector(mut self, len: usize) -> exn::Result<Vector, ExecError> {
        if len > self.cursor {
            self.push_nulls(len - self.cursor);
        }
        debug_assert_eq!(self.cursor, len);
        let builder = self.builder.take();
        let before = goose_vector::eval_memory::held_bytes();
        let out = match builder {
            None => Ok(Vector::new_null(self.data_type.clone(), len)),
            Some(VecOutBuilder::Utf8(b)) => Ok(Vector::Flat(b.finish())),
            Some(VecOutBuilder::Binary(b)) => Ok(Vector::Flat(b.finish())),
            Some(VecOutBuilder::Variant { builder: b, .. }) => b
                .try_finish()
                .map(Vector::Flat)
                .map_err(ExecError::from_vector),
        };
        let after = goose_vector::eval_memory::held_bytes();
        self.reserved_bytes = self
            .reserved_bytes
            .saturating_add(after.saturating_sub(before));
        let vec = out?;
        // Ownership of retained `eval_memory` bytes transfers to the caller's EvalMemoryScope.
        self.reserved_bytes = 0;
        Ok(vec)
    }
}
