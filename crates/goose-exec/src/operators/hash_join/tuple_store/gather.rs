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

use std::sync::Arc;

use goose_ir::DataType;
use goose_vector::BinaryView;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use super::super::NULL_ROW_SENTINEL;
use crate::error::ExecError;
use crate::operators::hash_join::tuple_store::TupleContainer;
pub(crate) use crate::operators::row_layout::RowColKind as ColKind;
use crate::operators::row_layout::read_bit as is_valid_bit;

/// Row-gather micro-block size: 64 row slots fit in L1d so all K column sweeps hit L1.
const GATHER_BLOCK_SIZE: usize = 64;

const _: () = assert!(std::mem::size_of::<BinaryView>() == 16);

use super::pack::read_string_view;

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

        let mut outputs: Vec<ColOutput> = slots
            .iter()
            .map(|&slot| {
                ColOutput::new(
                    self.layout.kinds[slot],
                    n,
                    has_null_sentinel || self.col_has_nulls[slot],
                    share_slabs,
                )
            })
            .collect();
        let col_offsets: Vec<usize> = slots.iter().map(|&s| self.layout.col_offsets[s]).collect();
        let col_has_nulls: Vec<bool> = slots.iter().map(|&s| self.col_has_nulls[s]).collect();

        let rw = self.layout.row_width;
        let shift = self.layout.page_shift;
        let mask = self.layout.page_mask;
        let pages = &self.pages;
        let var_bufs = self.var_buffers.as_slice();
        let variant_bufs = self.variant_buffers.as_slice();

        if !has_null_sentinel {
            // Fast path (Inner / Right / unmatched Right): no NULL_ROW_SENTINEL possible.
            let mut row_ptrs: [&[u8]; GATHER_BLOCK_SIZE] = [&[]; GATHER_BLOCK_SIZE];
            let mut base = 0usize;
            while base < n {
                let count = (n - base).min(GATHER_BLOCK_SIZE);
                for (dst, &r) in row_ptrs[..count]
                    .iter_mut()
                    .zip(&row_ids[base..base + count])
                {
                    let ru = r as usize;
                    let off = (ru & mask) * rw;
                    *dst = &pages[ru >> shift][off..off + rw];
                }
                let block = &row_ptrs[..count];
                for (((out, &slot), &off), &col_nullable) in outputs
                    .iter_mut()
                    .zip(slots)
                    .zip(&col_offsets)
                    .zip(&col_has_nulls)
                {
                    out.gather_dense_block(block, slot, off, col_nullable, var_bufs, variant_bufs)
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
                for (dst, &r) in row_ptrs[..count]
                    .iter_mut()
                    .zip(&row_ids[base..base + count])
                {
                    *dst = if r == NULL_ROW_SENTINEL {
                        None
                    } else {
                        let ru = r as usize;
                        let off = (ru & mask) * rw;
                        Some(&pages[ru >> shift][off..off + rw])
                    };
                }
                let block = &row_ptrs[..count];
                for ((out, &slot), &off) in outputs.iter_mut().zip(slots).zip(&col_offsets) {
                    out.gather_nullable_block(block, slot, off, var_bufs, variant_bufs)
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

enum ColOutput {
    Null {
        len: usize,
    },
    Boolean {
        values: MutableBitmap,
        nulls: Option<MutableBitmap>,
    },

    Int8 {
        values: MutableBuffer<i8>,
        nulls: Option<MutableBitmap>,
    },
    Int16 {
        values: MutableBuffer<i16>,
        nulls: Option<MutableBitmap>,
    },
    Int32 {
        values: MutableBuffer<i32>,
        nulls: Option<MutableBitmap>,
    },
    Int64 {
        values: MutableBuffer<i64>,
        nulls: Option<MutableBitmap>,
    },

    UInt8 {
        values: MutableBuffer<u8>,
        nulls: Option<MutableBitmap>,
    },
    UInt16 {
        values: MutableBuffer<u16>,
        nulls: Option<MutableBitmap>,
    },
    UInt32 {
        values: MutableBuffer<u32>,
        nulls: Option<MutableBitmap>,
    },
    UInt64 {
        values: MutableBuffer<u64>,
        nulls: Option<MutableBitmap>,
    },

    Float32 {
        values: MutableBuffer<f32>,
        nulls: Option<MutableBitmap>,
    },
    Float64 {
        values: MutableBuffer<f64>,
        nulls: Option<MutableBitmap>,
    },

    Date32 {
        values: MutableBuffer<i32>,
        nulls: Option<MutableBitmap>,
    },
    TimestampMicros {
        values: MutableBuffer<i64>,
        nulls: Option<MutableBitmap>,
    },
    Decimal128 {
        values: MutableBuffer<i128>,
        precision: u8,
        scale: i8,
        nulls: Option<MutableBitmap>,
    },

    Utf8Shared {
        views: MutableBuffer<StringView>,
        nulls: Option<MutableBitmap>,
    },
    Utf8Repack {
        builder: StringViewBuilder,
    },
    BinaryShared {
        views: MutableBuffer<BinaryView>,
        nulls: Option<MutableBitmap>,
    },
    BinaryRepack {
        builder: BinaryViewBuilder,
    },
    Variant {
        builder: VariantVectorBuilder,
    },
}

impl ColOutput {
    fn new(kind: ColKind, cap: usize, nullable: bool, share_slabs: bool) -> Self {
        let nulls = || nullable.then(|| MutableBitmap::with_capacity(cap));
        match kind {
            ColKind::Null => Self::Null { len: 0 },
            ColKind::Boolean => Self::Boolean {
                values: MutableBitmap::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Int8 => Self::Int8 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Int16 => Self::Int16 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Int32 => Self::Int32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Int64 => Self::Int64 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::UInt8 => Self::UInt8 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::UInt16 => Self::UInt16 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::UInt32 => Self::UInt32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::UInt64 => Self::UInt64 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Float32 => Self::Float32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Float64 => Self::Float64 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Date32 => Self::Date32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::TimestampMicros => Self::TimestampMicros {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Decimal128 { precision, scale } => Self::Decimal128 {
                values: MutableBuffer::with_capacity(cap),
                precision,
                scale,
                nulls: nulls(),
            },
            ColKind::Utf8 if share_slabs => Self::Utf8Shared {
                views: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Utf8 => Self::Utf8Repack {
                builder: StringViewBuilder::with_capacity(cap),
            },
            ColKind::Binary if share_slabs => Self::BinaryShared {
                views: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Binary => Self::BinaryRepack {
                builder: BinaryViewBuilder::with_capacity(cap),
            },
            ColKind::Variant => Self::Variant {
                builder: VariantVectorBuilder::with_capacity(cap),
            },
        }
    }

    #[inline(always)]
    fn gather_dense_block(
        &mut self,
        rows: &[&[u8]],
        slot: usize,
        off: usize,
        col_nullable: bool,
        var_bufs: &[StringBuffer],
        variant_bufs: &[Vec<u8>],
    ) -> exn::Result<(), goose_vector::VectorError> {
        macro_rules! gather_prim {
            ($values:expr, $nulls:expr, $ty:ty, $w:expr) => {{
                if !col_nullable {
                    for &row in rows {
                        $values.push(<$ty>::from_ne_bytes(row[off..off + $w].try_into().unwrap()));
                    }
                } else {
                    let nb = $nulls.as_mut().expect("nullable output bitmap");
                    for &row in rows {
                        let valid = is_valid_bit(row, slot);
                        nb.push(valid);
                        $values.push(if valid {
                            <$ty>::from_ne_bytes(row[off..off + $w].try_into().unwrap())
                        } else {
                            0 as $ty
                        });
                    }
                }
            }};
        }

        match self {
            Self::Null { len } => *len += rows.len(),
            Self::Boolean { values, nulls } => {
                if !col_nullable {
                    for &row in rows {
                        values.push(row[off] != 0);
                    }
                } else {
                    let nb = nulls.as_mut().expect("nullable output bitmap");
                    for &row in rows {
                        let valid = is_valid_bit(row, slot);
                        nb.push(valid);
                        values.push(valid && row[off] != 0);
                    }
                }
            }
            Self::Int8 { values, nulls } => gather_prim!(values, nulls, i8, 1),
            Self::Int16 { values, nulls } => gather_prim!(values, nulls, i16, 2),
            Self::Int32 { values, nulls } | Self::Date32 { values, nulls } => {
                gather_prim!(values, nulls, i32, 4)
            }
            Self::Int64 { values, nulls } | Self::TimestampMicros { values, nulls } => {
                gather_prim!(values, nulls, i64, 8)
            }
            Self::UInt8 { values, nulls } => gather_prim!(values, nulls, u8, 1),
            Self::UInt16 { values, nulls } => gather_prim!(values, nulls, u16, 2),
            Self::UInt32 { values, nulls } => gather_prim!(values, nulls, u32, 4),
            Self::UInt64 { values, nulls } => gather_prim!(values, nulls, u64, 8),
            Self::Float32 { values, nulls } => gather_prim!(values, nulls, f32, 4),
            Self::Float64 { values, nulls } => gather_prim!(values, nulls, f64, 8),
            Self::Decimal128 { values, nulls, .. } => gather_prim!(values, nulls, i128, 16),
            Self::Utf8Shared { views, nulls } => {
                if !col_nullable {
                    for &row in rows {
                        views.push(read_string_view(&row[off..off + 16]));
                    }
                } else {
                    let nb = nulls.as_mut().expect("nullable output bitmap");
                    for &row in rows {
                        let valid = is_valid_bit(row, slot);
                        nb.push(valid);
                        views.push(if valid {
                            read_string_view(&row[off..off + 16])
                        } else {
                            StringView::default()
                        });
                    }
                }
            }
            Self::Utf8Repack { builder } => {
                for &row in rows {
                    if col_nullable && !is_valid_bit(row, slot) {
                        builder.append_null();
                    } else {
                        let view = read_string_view(&row[off..off + 16]);
                        builder.append_str(view.as_str(var_bufs));
                    }
                }
            }
            Self::BinaryShared { views, nulls } => {
                if !col_nullable {
                    for &row in rows {
                        views.push(BinaryView(read_string_view(&row[off..off + 16])));
                    }
                } else {
                    let nb = nulls.as_mut().expect("nullable output bitmap");
                    for &row in rows {
                        let valid = is_valid_bit(row, slot);
                        nb.push(valid);
                        views.push(if valid {
                            BinaryView(read_string_view(&row[off..off + 16]))
                        } else {
                            BinaryView::default()
                        });
                    }
                }
            }
            Self::BinaryRepack { builder } => {
                for &row in rows {
                    if col_nullable && !is_valid_bit(row, slot) {
                        builder.append_null();
                    } else {
                        let view = read_string_view(&row[off..off + 16]);
                        builder.try_append(view.as_bytes(var_bufs))?;
                    }
                }
            }
            Self::Variant { builder } => {
                for &row in rows {
                    if col_nullable && !is_valid_bit(row, slot) {
                        builder.append_null();
                    } else {
                        let buf_idx =
                            u32::from_ne_bytes(row[off..off + 4].try_into().unwrap()) as usize;
                        let v_off =
                            u32::from_ne_bytes(row[off + 4..off + 8].try_into().unwrap()) as usize;
                        let v_len =
                            u32::from_ne_bytes(row[off + 8..off + 12].try_into().unwrap()) as usize;
                        builder.try_append_variant_bytes(
                            &variant_bufs[buf_idx][v_off..v_off + v_len],
                        )?;
                    }
                }
            }
        }
        Ok(())
    }

    #[inline(always)]
    fn gather_nullable_block(
        &mut self,
        rows: &[Option<&[u8]>],
        slot: usize,
        off: usize,
        var_bufs: &[StringBuffer],
        variant_bufs: &[Vec<u8>],
    ) -> exn::Result<(), goose_vector::VectorError> {
        macro_rules! gather_prim_opt {
            ($values:expr, $nulls:expr, $ty:ty, $w:expr) => {{
                let nb = $nulls.as_mut().expect("nullable output bitmap");
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if is_valid_bit(row, slot) => {
                            nb.push(true);
                            $values
                                .push(<$ty>::from_ne_bytes(row[off..off + $w].try_into().unwrap()));
                        }
                        _ => {
                            nb.push(false);
                            $values.push(0 as $ty);
                        }
                    }
                }
            }};
        }

        match self {
            Self::Null { len } => *len += rows.len(),
            Self::Boolean { values, nulls } => {
                let nb = nulls.as_mut().expect("nullable output bitmap");
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if is_valid_bit(row, slot) => {
                            nb.push(true);
                            values.push(row[off] != 0);
                        }
                        _ => {
                            nb.push(false);
                            values.push(false);
                        }
                    }
                }
            }
            Self::Int8 { values, nulls } => gather_prim_opt!(values, nulls, i8, 1),
            Self::Int16 { values, nulls } => gather_prim_opt!(values, nulls, i16, 2),
            Self::Int32 { values, nulls } | Self::Date32 { values, nulls } => {
                gather_prim_opt!(values, nulls, i32, 4)
            }
            Self::Int64 { values, nulls } | Self::TimestampMicros { values, nulls } => {
                gather_prim_opt!(values, nulls, i64, 8)
            }
            Self::UInt8 { values, nulls } => gather_prim_opt!(values, nulls, u8, 1),
            Self::UInt16 { values, nulls } => gather_prim_opt!(values, nulls, u16, 2),
            Self::UInt32 { values, nulls } => gather_prim_opt!(values, nulls, u32, 4),
            Self::UInt64 { values, nulls } => gather_prim_opt!(values, nulls, u64, 8),
            Self::Float32 { values, nulls } => gather_prim_opt!(values, nulls, f32, 4),
            Self::Float64 { values, nulls } => gather_prim_opt!(values, nulls, f64, 8),
            Self::Decimal128 { values, nulls, .. } => gather_prim_opt!(values, nulls, i128, 16),
            Self::Utf8Shared { views, nulls } => {
                let nb = nulls.as_mut().expect("nullable output bitmap");
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if is_valid_bit(row, slot) => {
                            nb.push(true);
                            views.push(read_string_view(&row[off..off + 16]));
                        }
                        _ => {
                            nb.push(false);
                            views.push(StringView::default());
                        }
                    }
                }
            }
            Self::Utf8Repack { builder } => {
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if is_valid_bit(row, slot) => {
                            let view = read_string_view(&row[off..off + 16]);
                            builder.append_str(view.as_str(var_bufs));
                        }
                        _ => builder.append_null(),
                    }
                }
            }
            Self::BinaryShared { views, nulls } => {
                let nb = nulls.as_mut().expect("nullable output bitmap");
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if is_valid_bit(row, slot) => {
                            nb.push(true);
                            views.push(BinaryView(read_string_view(&row[off..off + 16])));
                        }
                        _ => {
                            nb.push(false);
                            views.push(BinaryView::default());
                        }
                    }
                }
            }
            Self::BinaryRepack { builder } => {
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if is_valid_bit(row, slot) => {
                            let view = read_string_view(&row[off..off + 16]);
                            builder.try_append(view.as_bytes(var_bufs))?;
                        }
                        _ => builder.append_null(),
                    }
                }
            }
            Self::Variant { builder } => {
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if is_valid_bit(row, slot) => {
                            let buf_idx =
                                u32::from_ne_bytes(row[off..off + 4].try_into().unwrap()) as usize;
                            let v_off =
                                u32::from_ne_bytes(row[off + 4..off + 8].try_into().unwrap())
                                    as usize;
                            let v_len =
                                u32::from_ne_bytes(row[off + 8..off + 12].try_into().unwrap())
                                    as usize;
                            builder.try_append_variant_bytes(
                                &variant_bufs[buf_idx][v_off..v_off + v_len],
                            )?;
                        }
                        _ => builder.append_null(),
                    }
                }
            }
        }
        Ok(())
    }

    fn finish(
        self,
        shared_var_buffers: &Arc<Vec<StringBuffer>>,
    ) -> exn::Result<Vector, goose_vector::VectorError> {
        let freeze_nulls = |nulls: Option<MutableBitmap>| -> Option<Bitmap> {
            nulls.and_then(|mb| {
                let bm = mb.freeze();
                (bm.count_ones() < bm.len()).then_some(bm)
            })
        };
        Ok(match self {
            Self::Null { len } => Vector::new_null(DataType::Null, len),
            Self::Boolean { values, nulls } => Vector::Flat(FlatVector::Boolean {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Int8 { values, nulls } => Vector::Flat(FlatVector::Int8 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Int16 { values, nulls } => Vector::Flat(FlatVector::Int16 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Int32 { values, nulls } => Vector::Flat(FlatVector::Int32 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Int64 { values, nulls } => Vector::Flat(FlatVector::Int64 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::UInt8 { values, nulls } => Vector::Flat(FlatVector::UInt8 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::UInt16 { values, nulls } => Vector::Flat(FlatVector::UInt16 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::UInt32 { values, nulls } => Vector::Flat(FlatVector::UInt32 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::UInt64 { values, nulls } => Vector::Flat(FlatVector::UInt64 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Float32 { values, nulls } => Vector::Flat(FlatVector::Float32 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Float64 { values, nulls } => Vector::Flat(FlatVector::Float64 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Date32 { values, nulls } => Vector::Flat(FlatVector::Date32 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::TimestampMicros { values, nulls } => Vector::Flat(FlatVector::TimestampMicros {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Decimal128 {
                values,
                precision,
                scale,
                nulls,
            } => Vector::Flat(FlatVector::Decimal128 {
                values: values.freeze(),
                precision,
                scale,
                nulls: freeze_nulls(nulls),
            }),
            Self::Utf8Shared { views, nulls } => Vector::Flat(FlatVector::Utf8 {
                views: views.freeze(),
                buffers: Arc::clone(shared_var_buffers),
                nulls: freeze_nulls(nulls),
                is_ascii: false,
            }),
            Self::Utf8Repack { builder } => Vector::Flat(builder.finish()),
            Self::BinaryShared { views, nulls } => Vector::Flat(FlatVector::Binary {
                views: views.freeze(),
                buffers: Arc::clone(shared_var_buffers),
                nulls: freeze_nulls(nulls),
            }),
            Self::BinaryRepack { builder } => Vector::Flat(builder.finish()),
            Self::Variant { builder } => Vector::Flat(builder.try_finish()?),
        })
    }
}
