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

//! Nested Arrow struct, list, and map import into Goose `Variant` columns.

use std::ffi::CStr;
use std::ptr;

use goose_ir::ScalarValue;
use goose_ir::VariantBuilder;
use goose_ir::VariantBuilderExt;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::VariantVectorBuilder;

use super::ArrowArray;
use super::ArrowSchema;
use super::import::arrow_bit_is_set;
use super::import::check_null_count;
use super::import::check_offsets_extent;
use super::import::import_arrow_column;
use super::import::read_buffer_ptr;
use super::import_schema::ImportedColKind;
use super::import_schema::column_kind;
use crate::IoError;

#[derive(Debug, Clone)]
pub(super) enum Layout {
    Struct(Vec<(String, ImportedColKind)>),
    List {
        child: Box<ImportedColKind>,
        offsets: Offsets,
    },
    Map {
        key: Box<ImportedColKind>,
        value: Box<ImportedColKind>,
    },
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Offsets {
    I32,
    I64,
    Fixed(usize),
}

impl Layout {
    pub(super) fn parse(
        fmt: &str,
        field: &ArrowSchema,
        depth: usize,
    ) -> exn::Result<Option<Self>, IoError> {
        if !matches!(fmt, "+s" | "+m" | "+l" | "+L") && !fmt.starts_with("+w:") {
            return Ok(None);
        }
        let count = usize::try_from(field.n_children)
            .map_err(|_| IoError::data_corruption("Invalid Arrow child count"))?;
        if count > 0 && field.children.is_null() {
            exn::bail!(IoError::data_corruption("Missing Arrow schema children"));
        }
        let child = |i: usize| {
            // SAFETY: The schema descriptor provides count live child pointers.
            unsafe { (*field.children.add(i)).as_ref() }
                .ok_or_else(|| IoError::data_corruption("Missing nested Arrow field"))
        };
        if fmt == "+s" {
            let mut fields = Vec::with_capacity(count);
            for i in 0..count {
                let f = child(i)?;
                if f.name.is_null() {
                    exn::bail!(IoError::data_corruption("Unnamed Arrow struct field"));
                }
                let name = unsafe { CStr::from_ptr(f.name) }
                    .to_str()
                    .map_err(|_| IoError::data_corruption("Invalid nested field name"))?;
                fields.push((name.to_owned(), column_kind(f, depth + 1)?));
            }
            return Ok(Some(Self::Struct(fields)));
        }
        if count != 1 {
            exn::bail!(IoError::data_corruption(
                "Arrow list or map requires one child"
            ));
        }
        let item = column_kind(child(0)?, depth + 1)?;
        if fmt == "+m" {
            let ImportedColKind::Nested(Self::Struct(fields)) = item else {
                exn::bail!(IoError::data_corruption("Expected Arrow map entry struct"));
            };
            let mut fields = fields.into_iter();
            if fields.len() != 2 {
                exn::bail!(IoError::data_corruption("Expected Arrow map key and value"));
            }
            let key = fields.next().unwrap().1;
            if !key.is_map_key() {
                exn::bail!(IoError::data_corruption(
                    "Expected string or integer map key"
                ));
            }
            return Ok(Some(Self::Map {
                key: Box::new(key),
                value: Box::new(fields.next().unwrap().1),
            }));
        }
        let offsets = match fmt {
            "+l" => Offsets::I32,
            "+L" => Offsets::I64,
            _ => Offsets::Fixed(
                fmt[3..]
                    .parse::<u32>()
                    .map_err(|_| IoError::data_corruption("Invalid fixed list width"))?
                    as usize,
            ),
        };
        Ok(Some(Self::List {
            child: Box::new(item),
            offsets,
        }))
    }

    pub(super) unsafe fn import(
        &self,
        array: &ArrowArray,
        offset: usize,
        len: usize,
        nulls: Option<&Bitmap>,
    ) -> exn::Result<FlatVector, IoError> {
        let mut out = VariantVectorBuilder::with_capacity(len);
        let mut builder = VariantBuilder::new();
        let invalid = |e: goose_ir::IrError| IoError::data_corruption(e.to_string());
        match self {
            Self::Struct(fields) => {
                let mut columns = Vec::with_capacity(fields.len());
                for (i, (name, kind)) in fields.iter().enumerate() {
                    let c = unsafe { child(array, i, fields.len())? };
                    columns.push((name, unsafe {
                        import_arrow_column(c, kind, offset, len, nulls)?
                    }));
                }
                for row in 0..len {
                    if nulls.is_some_and(|n| !n.is_set(row)) {
                        out.append_null();
                        continue;
                    }
                    builder.begin_object();
                    for (name, col) in &columns {
                        builder.add_string(name).map_err(invalid)?;
                        builder.add_scalar(&col.get_scalar(row)).map_err(invalid)?;
                    }
                    builder.end_object().map_err(invalid)?;
                    out.try_append_builder(&mut builder)
                        .map_err(IoError::from_vector)?;
                }
            }
            Self::List {
                child: kind,
                offsets,
            } => {
                let items = unsafe { child(array, 0, 1)? };
                let bounds = unsafe { offsets.bounds(array, offset, len, items.length)? };
                let valid = child_visibility(&bounds, nulls);
                let values = unsafe {
                    import_arrow_column(
                        items,
                        kind,
                        bounds[0],
                        bounds[len] - bounds[0],
                        valid.as_ref(),
                    )?
                };
                for (i, r) in bounds.windows(2).enumerate() {
                    if nulls.is_some_and(|n| !n.is_set(i)) {
                        out.append_null();
                        continue;
                    }
                    builder.begin_array();
                    for j in r[0]..r[1] {
                        builder
                            .add_scalar(&values.get_scalar(j - bounds[0]))
                            .map_err(invalid)?;
                    }
                    builder.end_array().map_err(invalid)?;
                    out.try_append_builder(&mut builder)
                        .map_err(IoError::from_vector)?;
                }
            }
            Self::Map { key, value } => {
                let entries = unsafe { child(array, 0, 1)? };
                let bounds = unsafe { Offsets::I32.bounds(array, offset, len, entries.length)? };
                let items = bounds[len] - bounds[0];
                // Entry slots `start..start + items` are addressed in the entries' buffers.
                let start = usize::try_from(entries.offset)
                    .ok()
                    .and_then(|n| n.checked_add(bounds[0]))
                    .filter(|start| {
                        start
                            .checked_add(items)
                            .is_some_and(|end| end <= isize::MAX as usize)
                    })
                    .ok_or_else(|| IoError::data_corruption("Invalid map entry offset"))?;
                let valid = child_visibility(&bounds, nulls);
                check_null_count(entries)?;
                if entries.null_count != 0 {
                    let bitmap = unsafe { read_buffer_ptr(entries, 0)? }.cast::<u8>();
                    if bitmap.is_null() && entries.null_count > 0
                        || !bitmap.is_null()
                            && (0..items).any(|i| {
                                valid.as_ref().is_none_or(|b| b.is_set(i))
                                    && !unsafe { arrow_bit_is_set(bitmap, start + i) }
                            })
                    {
                        exn::bail!(IoError::data_corruption("Unexpected null Arrow map entry"));
                    }
                }
                let keys = unsafe {
                    import_arrow_column(child(entries, 0, 2)?, key, start, items, valid.as_ref())?
                };
                let values = unsafe {
                    import_arrow_column(child(entries, 1, 2)?, value, start, items, valid.as_ref())?
                };
                for (i, r) in bounds.windows(2).enumerate() {
                    if nulls.is_some_and(|n| !n.is_set(i)) {
                        out.append_null();
                        continue;
                    }
                    builder.begin_object();
                    for j in r[0]..r[1] {
                        let idx = j - bounds[0];
                        let name = match keys.get_scalar(idx) {
                            ScalarValue::Utf8(s) => s,
                            v if v.as_integer().is_some() => v.to_string(),
                            _ => exn::bail!(IoError::data_corruption(
                                "Expected string or integer map key"
                            )),
                        };
                        builder.add_string(&name).map_err(invalid)?;
                        builder
                            .add_scalar(&values.get_scalar(idx))
                            .map_err(invalid)?;
                    }
                    builder.end_object().map_err(invalid)?;
                    out.try_append_builder(&mut builder)
                        .map_err(IoError::from_vector)?;
                }
            }
        }
        Ok(out.finish())
    }
}

fn child_visibility(offsets: &[usize], parents: Option<&Bitmap>) -> Option<Bitmap> {
    let parents = parents?;
    let mut valid = goose_vector::MutableBitmap::with_capacity(offsets.last()? - offsets[0]);
    for (row, extent) in offsets.windows(2).enumerate() {
        for _ in extent[0]..extent[1] {
            valid.push(parents.is_set(row));
        }
    }
    Some(valid.freeze())
}

unsafe fn child(
    array: &ArrowArray,
    index: usize,
    expected: usize,
) -> exn::Result<&ArrowArray, IoError> {
    if array.n_children != expected as i64 || index >= expected || array.children.is_null() {
        exn::bail!(IoError::data_corruption("Invalid Arrow nested child count"));
    }
    // SAFETY: The Arrow descriptor supplies the checked child pointer.
    unsafe { (*array.children.add(index)).as_ref() }
        .ok_or_else(|| IoError::data_corruption("Missing nested Arrow array").into())
}

impl Offsets {
    unsafe fn bounds(
        self,
        array: &ArrowArray,
        offset: usize,
        len: usize,
        child_len: i64,
    ) -> exn::Result<Vec<usize>, IoError> {
        let child_len = usize::try_from(child_len)
            .map_err(|_| IoError::data_corruption("Invalid child length"))?;
        if len == 0 {
            return Ok(vec![0]);
        }
        match self {
            Self::Fixed(_) => {}
            Self::I32 => check_offsets_extent::<i32>(offset, len)?,
            Self::I64 => check_offsets_extent::<i64>(offset, len)?,
        }
        let raw = match self {
            Self::Fixed(_) => ptr::null(),
            _ => {
                let raw = unsafe { read_buffer_ptr(array, 1)? };
                if raw.is_null() {
                    exn::bail!(IoError::data_corruption("Missing list offsets"));
                }
                raw
            }
        };
        let mut bounds = Vec::with_capacity(len + 1);
        for i in offset..=offset + len {
            let n = match self {
                Self::Fixed(width) => i.checked_mul(width),
                Self::I32 => {
                    usize::try_from(unsafe { raw.cast::<i32>().add(i).read_unaligned() }).ok()
                }
                Self::I64 => {
                    usize::try_from(unsafe { raw.cast::<i64>().add(i).read_unaligned() }).ok()
                }
            }
            .filter(|&n| n <= child_len && bounds.last().is_none_or(|last| *last <= n))
            .ok_or_else(|| IoError::data_corruption("Invalid Arrow nested array offsets"))?;
            bounds.push(n);
        }
        Ok(bounds)
    }
}
