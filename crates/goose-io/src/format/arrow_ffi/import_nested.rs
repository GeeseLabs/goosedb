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

use goose_ir::ScalarValue;
use goose_ir::VariantBuilder;
use goose_ir::VariantBuilderExt;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::VariantVectorBuilder;

use crate::IoError;
use crate::arrow_ffi::import::import_arrow_column;
use crate::arrow_ffi::import_schema::ImportedColKind;
use crate::arrow_ffi::import_schema::column_kind;
use crate::arrow_ffi::raw::ArrowArrayView;
use crate::arrow_ffi::raw::ArrowSchemaView;

#[derive(Debug, Clone)]
pub(crate) enum Layout {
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
pub(crate) enum Offsets {
    I32,
    I64,
    Fixed(usize),
}

impl Layout {
    pub(crate) fn parse(
        fmt: &str,
        field: ArrowSchemaView<'_>,
        depth: usize,
    ) -> exn::Result<Option<Self>, IoError> {
        if !matches!(fmt, "+s" | "+m" | "+l" | "+L") && !fmt.starts_with("+w:") {
            return Ok(None);
        }
        let mut children = field.children();
        if fmt == "+s" {
            let mut fields = Vec::new();
            for child in children {
                let f = child?;
                let name = f
                    .name
                    .ok_or_else(|| IoError::data_corruption("Unnamed Arrow struct field"))?;
                fields.push((name.to_owned(), column_kind(f, depth + 1)?));
            }
            return Ok(Some(Self::Struct(fields)));
        }
        if children.len() != 1 {
            exn::bail!(IoError::data_corruption(
                "Arrow list or map requires one child"
            ));
        }
        let item = column_kind(children.next().unwrap()?, depth + 1)?;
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

    pub(crate) fn import(
        &self,
        array: ArrowArrayView<'_>,
        nulls: Option<&Bitmap>,
    ) -> exn::Result<FlatVector, IoError> {
        let len = array.len();
        let mut out = VariantVectorBuilder::with_capacity(len);
        let mut builder = VariantBuilder::new();
        let invalid = |e: goose_ir::IrError| IoError::data_corruption(e.to_string());
        match self {
            Self::Struct(fields) => {
                let children = array.children();
                if children.len() != fields.len() {
                    exn::bail!(IoError::data_corruption("Invalid Arrow nested child count"));
                }
                let mut columns = Vec::with_capacity(fields.len());
                for (child, (name, kind)) in children.zip(fields) {
                    columns.push((
                        name,
                        import_arrow_column(child?, kind, array.offset(), len, nulls)?,
                    ));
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
                let items = array.nested_child(0, 1)?;
                let bounds = offsets.bounds(array, items.len())?;
                let valid = child_visibility(&bounds, nulls);
                let values = import_arrow_column(
                    items,
                    kind,
                    bounds[0],
                    bounds[len] - bounds[0],
                    valid.as_ref(),
                )?;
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
                let entries = array.nested_child(0, 1)?;
                let bounds = Offsets::I32.bounds(array, entries.len())?;
                let items = bounds[len] - bounds[0];
                let entries = entries.slice(bounds[0], items)?;
                let start = entries.offset();
                let valid = child_visibility(&bounds, nulls);
                if let Some(bitmap) = entries.validity()?
                    && (0..items)
                        .any(|i| valid.as_ref().is_none_or(|b| b.is_set(i)) && !bitmap.is_set(i))
                {
                    exn::bail!(IoError::data_corruption("Unexpected null Arrow map entry"));
                }
                let keys = import_arrow_column(
                    entries.nested_child(0, 2)?,
                    key,
                    start,
                    items,
                    valid.as_ref(),
                )?;
                let values = import_arrow_column(
                    entries.nested_child(1, 2)?,
                    value,
                    start,
                    items,
                    valid.as_ref(),
                )?;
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

impl Offsets {
    fn bounds(
        self,
        array: ArrowArrayView<'_>,
        child_len: usize,
    ) -> exn::Result<Vec<usize>, IoError> {
        match self {
            Self::Fixed(width) => {
                array.require_buffers(1)?;
                if array.len() == 0 {
                    if array
                        .offset()
                        .checked_mul(width)
                        .is_none_or(|n| n > child_len)
                    {
                        exn::bail!(IoError::data_corruption(
                            "Invalid Arrow nested array offsets"
                        ));
                    }
                    return Ok(vec![0]);
                }
            }
            Self::I32 => {
                array.require_buffers(2)?;
                if array.len() == 0 {
                    array.check_elem_extent(size_of::<i32>(), 1)?;
                    return Ok(vec![0]);
                }
            }
            Self::I64 => {
                array.require_buffers(2)?;
                if array.len() == 0 {
                    array.check_elem_extent(size_of::<i64>(), 1)?;
                    return Ok(vec![0]);
                }
            }
        }
        let mut bounds = Vec::new();
        let mut push = |n: Option<usize>| -> exn::Result<(), IoError> {
            let n = n
                .filter(|&n| n <= child_len && bounds.last().is_none_or(|last| *last <= n))
                .ok_or_else(|| IoError::data_corruption("Invalid Arrow nested array offsets"))?;
            bounds.push(n);
            Ok(())
        };
        match self {
            Self::Fixed(width) => {
                for i in array.offset()..=array.offset() + array.len() {
                    push(i.checked_mul(width))?;
                }
            }
            Self::I32 => {
                for &n in array.offsets::<i32>()?.iter() {
                    push(usize::try_from(n).ok())?;
                }
            }
            Self::I64 => {
                for &n in array.offsets::<i64>()?.iter() {
                    push(usize::try_from(n).ok())?;
                }
            }
        }
        Ok(bounds)
    }
}
