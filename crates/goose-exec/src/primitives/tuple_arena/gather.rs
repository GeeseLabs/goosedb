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

//! Row-to-columnar gather kernels shared by hash join `TupleContainer` and hash aggregation
//! `RowTupleStore`.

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

use crate::primitives::tuple_arena::arena::variant_bytes;
use crate::primitives::tuple_arena::layout::RowColKind;
use crate::primitives::tuple_arena::layout::read_string_view_at;
use crate::primitives::tuple_arena::layout::slot_is_valid;

/// Column location and nullability metadata for [`ColumnGatherer`].
#[derive(Clone, Copy)]
pub(crate) struct GatherColSpec {
    pub(crate) slot: usize,
    pub(crate) off: usize,
    pub(crate) nullable: bool,
}

/// Variant payload storage backing for [`ColumnGatherer`].
#[derive(Clone, Copy)]
pub(crate) enum VariantBacking<'a> {
    /// 12-byte `(page, off, len)` descriptors indexing owned byte pages (`TupleContainer`).
    IndexedPages(&'a [Vec<u8>]),
    /// 16-byte `StringView` descriptors indexing shared `StringBuffer` pages (`RowTupleStore`).
    StringViews(&'a [StringBuffer]),
}

/// Columnar builder that gathers typed values out of fixed-width row slots.
///
/// Shared by both `TupleContainer::gather_columns` (dense and outer-join nullable
/// 64-row blocks, with shared or repacked variable-length slabs) and
/// `RowTupleStore::emit_slice` (contiguous page-range emission).
pub(crate) enum ColumnGatherer {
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

impl ColumnGatherer {
    pub(crate) fn new(kind: RowColKind, cap: usize, nullable: bool, share_slabs: bool) -> Self {
        let nulls = || nullable.then(|| MutableBitmap::with_capacity(cap));
        match kind {
            RowColKind::Null => Self::Null { len: 0 },
            RowColKind::Boolean => Self::Boolean {
                values: MutableBitmap::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Int8 => Self::Int8 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Int16 => Self::Int16 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Int32 => Self::Int32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Int64 => Self::Int64 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::UInt8 => Self::UInt8 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::UInt16 => Self::UInt16 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::UInt32 => Self::UInt32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::UInt64 => Self::UInt64 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Float32 => Self::Float32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Float64 => Self::Float64 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Date32 => Self::Date32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::TimestampMicros => Self::TimestampMicros {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Decimal128 { precision, scale } => Self::Decimal128 {
                values: MutableBuffer::with_capacity(cap),
                precision,
                scale,
                nulls: nulls(),
            },
            RowColKind::Utf8 if share_slabs => Self::Utf8Shared {
                views: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Utf8 => Self::Utf8Repack {
                builder: StringViewBuilder::with_capacity(cap),
            },
            RowColKind::Binary if share_slabs => Self::BinaryShared {
                views: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            RowColKind::Binary => Self::BinaryRepack {
                builder: BinaryViewBuilder::with_capacity(cap),
            },
            RowColKind::Variant => Self::Variant {
                builder: VariantVectorBuilder::with_capacity(cap),
            },
        }
    }

    #[inline(always)]
    pub(crate) fn gather_dense_block<const VALID_BIT_IS_ONE: bool>(
        &mut self,
        rows: &[&[u8]],
        col: GatherColSpec,
        var_bufs: &[StringBuffer],
        variant_backing: VariantBacking<'_>,
    ) -> exn::Result<(), goose_vector::VectorError> {
        self.gather_rows_iter::<VALID_BIT_IS_ONE, _>(
            rows.iter().copied(),
            col,
            var_bufs,
            variant_backing,
        )
    }

    #[inline(always)]
    pub(crate) fn gather_contiguous_slice<const VALID_BIT_IS_ONE: bool>(
        &mut self,
        page_bytes: &[u8],
        row_width: usize,
        col: GatherColSpec,
        var_bufs: &[StringBuffer],
        variant_backing: VariantBacking<'_>,
    ) -> exn::Result<(), goose_vector::VectorError> {
        self.gather_rows_iter::<VALID_BIT_IS_ONE, _>(
            page_bytes.chunks_exact(row_width),
            col,
            var_bufs,
            variant_backing,
        )
    }

    #[inline(always)]
    fn gather_rows_iter<'a, const VALID_BIT_IS_ONE: bool, I>(
        &mut self,
        rows: I,
        col: GatherColSpec,
        var_bufs: &[StringBuffer],
        variant_backing: VariantBacking<'_>,
    ) -> exn::Result<(), goose_vector::VectorError>
    where
        I: ExactSizeIterator<Item = &'a [u8]>,
    {
        let GatherColSpec {
            slot,
            off,
            nullable: col_nullable,
        } = col;
        macro_rules! gather_prim {
            ($values:expr, $nulls:expr, $ty:ty, $w:expr) => {{
                if !col_nullable {
                    for row in rows {
                        $values.push(<$ty>::from_le_bytes(row[off..off + $w].try_into().unwrap()));
                    }
                } else {
                    let nb = $nulls.as_mut().expect("nullable output bitmap");
                    for row in rows {
                        let valid = slot_is_valid::<VALID_BIT_IS_ONE>(row, slot);
                        nb.push(valid);
                        $values.push(if valid {
                            <$ty>::from_le_bytes(row[off..off + $w].try_into().unwrap())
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
                    for row in rows {
                        values.push(row[off] != 0);
                    }
                } else {
                    let nb = nulls.as_mut().expect("nullable output bitmap");
                    for row in rows {
                        let valid = slot_is_valid::<VALID_BIT_IS_ONE>(row, slot);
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
                    for row in rows {
                        views.push(read_string_view_at(row, off));
                    }
                } else {
                    let nb = nulls.as_mut().expect("nullable output bitmap");
                    for row in rows {
                        let valid = slot_is_valid::<VALID_BIT_IS_ONE>(row, slot);
                        nb.push(valid);
                        views.push(if valid {
                            read_string_view_at(row, off)
                        } else {
                            StringView::default()
                        });
                    }
                }
            }
            Self::Utf8Repack { builder } => {
                for row in rows {
                    if col_nullable && !slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) {
                        builder.append_null();
                    } else {
                        let view = read_string_view_at(row, off);
                        builder.append_str(view.as_str(var_bufs));
                    }
                }
            }
            Self::BinaryShared { views, nulls } => {
                if !col_nullable {
                    for row in rows {
                        views.push(BinaryView(read_string_view_at(row, off)));
                    }
                } else {
                    let nb = nulls.as_mut().expect("nullable output bitmap");
                    for row in rows {
                        let valid = slot_is_valid::<VALID_BIT_IS_ONE>(row, slot);
                        nb.push(valid);
                        views.push(if valid {
                            BinaryView(read_string_view_at(row, off))
                        } else {
                            BinaryView::default()
                        });
                    }
                }
            }
            Self::BinaryRepack { builder } => {
                for row in rows {
                    if col_nullable && !slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) {
                        builder.append_null();
                    } else {
                        let view = read_string_view_at(row, off);
                        builder.try_append(view.as_bytes(var_bufs))?;
                    }
                }
            }
            Self::Variant { builder } => match variant_backing {
                VariantBacking::IndexedPages(pages) => {
                    for row in rows {
                        if col_nullable && !slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) {
                            builder.append_null();
                        } else {
                            builder.try_append_variant_bytes(variant_bytes(row, off, pages))?;
                        }
                    }
                }
                VariantBacking::StringViews(buffers) => {
                    for row in rows {
                        if col_nullable && !slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) {
                            builder.append_null();
                        } else {
                            let view = read_string_view_at(row, off);
                            builder.try_append_variant_bytes(view.as_bytes(buffers))?;
                        }
                    }
                }
            },
        }
        Ok(())
    }

    #[inline(always)]
    pub(crate) fn gather_nullable_block<const VALID_BIT_IS_ONE: bool>(
        &mut self,
        rows: &[Option<&[u8]>],
        slot: usize,
        off: usize,
        var_bufs: &[StringBuffer],
        variant_backing: VariantBacking<'_>,
    ) -> exn::Result<(), goose_vector::VectorError> {
        macro_rules! gather_prim_opt {
            ($values:expr, $nulls:expr, $ty:ty, $w:expr) => {{
                let nb = $nulls.as_mut().expect("nullable output bitmap");
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) => {
                            nb.push(true);
                            $values
                                .push(<$ty>::from_le_bytes(row[off..off + $w].try_into().unwrap()));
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
                        Some(row) if slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) => {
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
                        Some(row) if slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) => {
                            nb.push(true);
                            views.push(read_string_view_at(row, off));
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
                        Some(row) if slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) => {
                            let view = read_string_view_at(row, off);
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
                        Some(row) if slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) => {
                            nb.push(true);
                            views.push(BinaryView(read_string_view_at(row, off)));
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
                        Some(row) if slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) => {
                            let view = read_string_view_at(row, off);
                            builder.try_append(view.as_bytes(var_bufs))?;
                        }
                        _ => builder.append_null(),
                    }
                }
            }
            Self::Variant { builder } => match variant_backing {
                VariantBacking::IndexedPages(pages) => {
                    for &maybe_row in rows {
                        match maybe_row {
                            Some(row) if slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) => {
                                builder.try_append_variant_bytes(variant_bytes(row, off, pages))?;
                            }
                            _ => builder.append_null(),
                        }
                    }
                }
                VariantBacking::StringViews(buffers) => {
                    for &maybe_row in rows {
                        match maybe_row {
                            Some(row) if slot_is_valid::<VALID_BIT_IS_ONE>(row, slot) => {
                                let view = read_string_view_at(row, off);
                                builder.try_append_variant_bytes(view.as_bytes(buffers))?;
                            }
                            _ => builder.append_null(),
                        }
                    }
                }
            },
        }
        Ok(())
    }

    pub(crate) fn finish(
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
