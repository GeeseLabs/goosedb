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

mod nested {
    use goose_ir::ScalarValue;
    use goose_ir::VariantBuilderExt;

    use super::*;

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
                            .map_err(crate::error::from_vector)?;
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
                            .map_err(crate::error::from_vector)?;
                    }
                }
                Self::Map { key, value } => {
                    let entries = unsafe { child(array, 0, 1)? };
                    let bounds =
                        unsafe { Offsets::I32.bounds(array, offset, len, entries.length)? };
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
                                        && !unsafe { super::arrow_bit_is_set(bitmap, start + i) }
                                })
                        {
                            exn::bail!(IoError::data_corruption("Unexpected null Arrow map entry"));
                        }
                    }
                    let keys = unsafe {
                        import_arrow_column(
                            child(entries, 0, 2)?,
                            key,
                            start,
                            items,
                            valid.as_ref(),
                        )?
                    };
                    let values = unsafe {
                        import_arrow_column(
                            child(entries, 1, 2)?,
                            value,
                            start,
                            items,
                            valid.as_ref(),
                        )?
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
                            .map_err(crate::error::from_vector)?;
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
}

use std::collections::BTreeMap;
use std::collections::btree_map;
use std::ffi::CStr;
use std::os::raw::c_char;
use std::os::raw::c_int;
use std::os::raw::c_void;
use std::ptr;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::VariantBuilder;
use goose_ir::variant::parse_json_into;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryView;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;
use goose_vector::vector::StringViewBuilder;

use super::ARROW_EXTENSION_NAME_KEY;
use super::ARROW_FLAG_NULLABLE;
use super::ArrowArray;
use super::ArrowArrayStream;
use super::ArrowSchema;
use super::VARIANT_EXTENSION_NAME;
use crate::error::IoError;

unsafe fn read_meta_bytes<'a>(
    cur: &mut *const u8,
    neg_err: &'static str,
) -> exn::Result<&'a [u8], IoError> {
    // SAFETY: Caller advances `cur` sequentially over valid Arrow C metadata bytes.
    let mut len_bytes = [0u8; 4];
    unsafe { ptr::copy_nonoverlapping(*cur, len_bytes.as_mut_ptr(), 4) };
    unsafe { *cur = cur.add(4) };
    let len = i32::from_ne_bytes(len_bytes);
    if len < 0 {
        exn::bail!(IoError::data_corruption(neg_err));
    }
    // SAFETY: Caller guarantees `len` bytes follow inside the Arrow metadata buffer.
    let slice = unsafe { std::slice::from_raw_parts(*cur, len as usize) };
    unsafe { *cur = cur.add(len as usize) };
    Ok(slice)
}

fn parse_arrow_metadata(meta_ptr: *const c_char) -> exn::Result<Vec<(String, String)>, IoError> {
    if meta_ptr.is_null() {
        return Ok(Vec::new());
    }
    let mut cur = meta_ptr as *const u8;
    // SAFETY: Non-null `ArrowSchema::metadata` follows the Arrow C Data Interface binary layout:
    // `[i32 count][i32 klen][kbytes][i32 vlen][vbytes]...`.
    let count = unsafe {
        let mut b = [0u8; 4];
        ptr::copy_nonoverlapping(cur, b.as_mut_ptr(), 4);
        cur = cur.add(4);
        i32::from_ne_bytes(b)
    };
    if !(0..=4096).contains(&count) {
        exn::bail!(IoError::data_corruption(format!(
            "Invalid Arrow schema metadata pair count: {count}"
        )));
    }
    let mut pairs = Vec::with_capacity(count as usize);
    for _ in 0..count {
        // SAFETY: Reading bounded length-prefixed UTF-8 metadata entries per Arrow C spec.
        let kslice = unsafe { read_meta_bytes(&mut cur, "Negative Arrow metadata key length")? };
        let vslice = unsafe { read_meta_bytes(&mut cur, "Negative Arrow metadata value length")? };
        pairs.push((
            String::from_utf8_lossy(kslice).into_owned(),
            String::from_utf8_lossy(vslice).into_owned(),
        ));
    }
    Ok(pairs)
}

#[derive(Debug, Clone)]
enum ImportedColKind {
    Nested(nested::Layout),
    Dictionary { index: Box<Self>, values: Box<Self> },
    Boolean,
    Int8,
    Int16,
    Int32,
    UInt8,
    UInt16,
    UInt32,
    Int64,
    UInt64,
    Binary,
    LargeBinary,
    View { binary: bool, variant: bool },
    FixedBinary(usize),
    Float16,
    Date64,
    Ticks { narrow: bool, scale: i64, div: i64 },
    Float32,
    Float64,
    Date32,
    Timestamp { unit_scale_to_micros: i64, div: i64 },
    Decimal128 { precision: u8, scale: i8 },
    Utf8,
    LargeUtf8,
    VariantJsonUtf8,
    VariantJsonLargeUtf8,
    Null,
}

impl ImportedColKind {
    fn is_index_integer(&self) -> bool {
        matches!(
            self,
            Self::Int8
                | Self::Int16
                | Self::Int32
                | Self::Int64
                | Self::UInt8
                | Self::UInt16
                | Self::UInt32
                | Self::UInt64
        )
    }

    fn is_map_key(&self) -> bool {
        match self {
            Self::Dictionary { values, .. } => values.is_map_key(),
            Self::Utf8
            | Self::LargeUtf8
            | Self::View {
                binary: false,
                variant: false,
            } => true,
            kind => kind.is_index_integer(),
        }
    }

    fn data_type(&self) -> DataType {
        match self {
            Self::Nested(_) => DataType::Variant,
            Self::Dictionary { values, .. } => values.data_type(),
            Self::Boolean => DataType::Boolean,
            Self::Int8 => DataType::Int8,
            Self::Int16 => DataType::Int16,
            Self::UInt8 => DataType::UInt8,
            Self::UInt16 => DataType::UInt16,
            Self::UInt32 => DataType::UInt32,
            Self::UInt64 => DataType::UInt64,
            Self::View { variant: true, .. } => DataType::Variant,
            Self::View { binary: false, .. } => DataType::Utf8,
            Self::FixedBinary(_)
            | Self::View { binary: true, .. }
            | Self::Binary
            | Self::LargeBinary => DataType::Binary,
            Self::Int32 => DataType::Int32,
            Self::Ticks { .. } | Self::Int64 => DataType::Int64,
            Self::Float16 | Self::Float32 => DataType::Float32,
            Self::Float64 => DataType::Float64,
            Self::Date64 | Self::Date32 => DataType::Date32,
            Self::Timestamp { .. } => DataType::TimestampMicros,
            Self::Decimal128 { precision, scale } => DataType::Decimal(*precision, *scale),
            Self::Utf8 | Self::LargeUtf8 => DataType::Utf8,
            Self::VariantJsonUtf8 | Self::VariantJsonLargeUtf8 => DataType::Variant,
            Self::Null => DataType::Null,
        }
    }
}

fn parse_arrow_field_format(
    fmt: &str,
    metadata: &[(String, String)],
) -> exn::Result<ImportedColKind, IoError> {
    let is_variant_ext = metadata
        .iter()
        .any(|(k, v)| k == ARROW_EXTENSION_NAME_KEY && v == VARIANT_EXTENSION_NAME);
    match fmt {
        "vu" | "vz" => Ok(ImportedColKind::View {
            binary: fmt == "vz",
            variant: fmt == "vu" && is_variant_ext,
        }),
        "tdm" => Ok(ImportedColKind::Date64),
        "e" => Ok(ImportedColKind::Float16),
        "tts" | "ttm" | "ttu" | "ttn" | "tDs" | "tDm" | "tDu" | "tDn" => {
            let (scale, div) = match fmt.as_bytes()[2] {
                b's' => (1_000_000, 1),
                b'm' => (1000, 1),
                b'u' => (1, 1),
                _ => (1, 1000),
            };
            Ok(ImportedColKind::Ticks {
                narrow: matches!(fmt, "tts" | "ttm"),
                scale,
                div,
            })
        }
        s if s.starts_with("w:") => Ok(ImportedColKind::FixedBinary(
            s[2..]
                .parse::<u32>()
                .map_err(|_| IoError::data_corruption("Invalid fixed binary width"))?
                as usize,
        )),
        "b" => Ok(ImportedColKind::Boolean),
        "c" => Ok(ImportedColKind::Int8),
        "s" => Ok(ImportedColKind::Int16),
        "i" => Ok(ImportedColKind::Int32),
        "C" => Ok(ImportedColKind::UInt8),
        "S" => Ok(ImportedColKind::UInt16),
        "I" => Ok(ImportedColKind::UInt32),
        "l" => Ok(ImportedColKind::Int64),
        "L" => Ok(ImportedColKind::UInt64),
        "z" => Ok(ImportedColKind::Binary),
        "Z" => Ok(ImportedColKind::LargeBinary),
        "f" => Ok(ImportedColKind::Float32),
        "g" => Ok(ImportedColKind::Float64),
        "tdD" => Ok(ImportedColKind::Date32),
        "n" => Ok(ImportedColKind::Null),
        "u" => Ok(if is_variant_ext {
            ImportedColKind::VariantJsonUtf8
        } else {
            ImportedColKind::Utf8
        }),
        "U" => Ok(if is_variant_ext {
            ImportedColKind::VariantJsonLargeUtf8
        } else {
            ImportedColKind::LargeUtf8
        }),
        s if s.starts_with("tsu:") => Ok(ImportedColKind::Timestamp {
            unit_scale_to_micros: 1,
            div: 1,
        }),
        s if s.starts_with("tsm:") => Ok(ImportedColKind::Timestamp {
            unit_scale_to_micros: 1_000,
            div: 1,
        }),
        s if s.starts_with("tss:") => Ok(ImportedColKind::Timestamp {
            unit_scale_to_micros: 1_000_000,
            div: 1,
        }),
        s if s.starts_with("tsn:") => Ok(ImportedColKind::Timestamp {
            unit_scale_to_micros: 1,
            div: 1_000,
        }),
        s if s.starts_with("d:") => {
            let parts: Vec<&str> = s[2..].split(',').collect();
            if parts.len() != 2 && parts.len() != 3 {
                exn::bail!(IoError::data_corruption(format!(
                    "Invalid Arrow decimal format string '{s}'"
                )));
            }
            if parts.len() == 3 && parts[2] != "128" {
                exn::bail!(IoError::data_corruption(format!(
                    "Unsupported Arrow decimal bitwidth in '{s}' (only 128-bit supported)"
                )));
            }
            let p: u8 = parts[0].parse().map_err(|_| {
                IoError::data_corruption(format!("Invalid Arrow decimal precision in '{s}'"))
            })?;
            let sc: i8 = parts[1].parse().map_err(|_| {
                IoError::data_corruption(format!("Invalid Arrow decimal scale in '{s}'"))
            })?;
            goose_ir::decimal::decimal_type(p.into(), sc.into()).map_err(|e| {
                exn::Exn::new(IoError::data_corruption(format!(
                    "Invalid Arrow decimal({p},{sc}): {e}"
                )))
            })?;
            Ok(ImportedColKind::Decimal128 {
                precision: p,
                scale: sc,
            })
        }
        other => Err(exn::Exn::new(IoError::data_corruption(format!(
            "Unsupported Arrow C Data Interface format string '{other}'"
        )))),
    }
}

fn column_kind(field: &ArrowSchema, depth: usize) -> exn::Result<ImportedColKind, IoError> {
    if field.format.is_null() || depth > 64 {
        exn::bail!(IoError::data_corruption(
            "Invalid or over-nested Arrow field"
        ));
    }
    // SAFETY: ArrowSchema formats are live NUL-terminated strings.
    let fmt = unsafe { CStr::from_ptr(field.format) }
        .to_str()
        .map_err(|_| IoError::data_corruption("Invalid Arrow field format"))?;
    let kind = match nested::Layout::parse(fmt, field, depth)? {
        Some(layout) => ImportedColKind::Nested(layout),
        None => parse_arrow_field_format(fmt, &parse_arrow_metadata(field.metadata)?)?,
    };
    // SAFETY: A non-null dictionary descriptor belongs to this schema.
    if let Some(dictionary) = unsafe { field.dictionary.as_ref() } {
        if !kind.is_index_integer() {
            exn::bail!(IoError::data_corruption(
                "Arrow dictionary indices must be integers"
            ));
        }
        return Ok(ImportedColKind::Dictionary {
            index: Box::new(kind),
            values: Box::new(column_kind(dictionary, depth + 1)?),
        });
    }
    Ok(kind)
}

fn import_arrow_schema_internal(
    schema: &ArrowSchema,
    named_parameters: bool,
) -> exn::Result<(Schema, Vec<ImportedColKind>), IoError> {
    if schema.format.is_null() {
        exn::bail!(IoError::data_corruption(
            "ArrowSchema has null format pointer"
        ));
    }
    // SAFETY: Caller passed a valid initialized `ArrowSchema` with NUL-terminated `format`.
    let root_fmt = unsafe { CStr::from_ptr(schema.format) }
        .to_str()
        .map_err(|_| IoError::data_corruption("ArrowSchema root format is not UTF-8"))?;
    if root_fmt != "+s" {
        exn::bail!(IoError::data_corruption(format!(
            "Expected Arrow struct schema '+s', got '{root_fmt}'"
        )));
    }
    if schema.n_children < 0 {
        exn::bail!(IoError::data_corruption(
            "ArrowSchema has negative n_children"
        ));
    }
    let n = schema.n_children as usize;
    if n > 0 && schema.children.is_null() {
        exn::bail!(IoError::data_corruption(
            "ArrowSchema has non-zero n_children but null children pointer"
        ));
    }
    let mut fields = Vec::with_capacity(n);
    let mut kinds = Vec::with_capacity(n);
    for i in 0..n {
        // SAFETY: `i < n` and `schema.children` points to `n` valid child pointers per Arrow spec.
        let child_ptr = unsafe { *schema.children.add(i) };
        if child_ptr.is_null() {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowSchema child {i} is null"
            )));
        }
        // SAFETY: `child_ptr` is non-null and valid for the lifetime of `schema`.
        let child = unsafe { &*child_ptr };
        if child.format.is_null() {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowSchema child {i} has null format"
            )));
        }
        if named_parameters
            && (!child.dictionary.is_null() || child.n_children != 0 || child.name.is_null())
        {
            exn::bail!(IoError::invalid_sql(
                "Arrow parameters require named scalar fields without dictionaries"
            ));
        }
        let name = if child.name.is_null() {
            format!("col_{i}")
        } else {
            // SAFETY: NUL-terminated UTF-8 field name per Arrow C Data Interface spec.
            unsafe { CStr::from_ptr(child.name) }
                .to_str()
                .map_err(|_| IoError::data_corruption("ArrowSchema child name is not UTF-8"))?
                .to_owned()
        };
        if named_parameters && name.is_empty() {
            exn::bail!(IoError::invalid_sql(
                "Arrow parameter field names must not be empty"
            ));
        }
        let kind = column_kind(child, 0)?;
        let nullable = ((schema.flags | child.flags) & ARROW_FLAG_NULLABLE) != 0
            || !child.dictionary.is_null();
        fields.push(Field::new(name, kind.data_type(), nullable));
        kinds.push(kind);
    }
    Ok((Schema::new(fields), kinds))
}

/// Imports an Apache Arrow C [`ArrowSchema`] (`+s` struct) into a Goose [`Schema`].
pub fn import_arrow_schema(schema: &ArrowSchema) -> exn::Result<Schema, IoError> {
    Ok(import_arrow_schema_internal(schema, false)?.0)
}

#[inline]
unsafe fn arrow_bit_is_set(buf: *const u8, abs_bit: usize) -> bool {
    // SAFETY: Caller ensures `abs_bit / 8` is within the valid Arrow bitmap buffer.
    let byte = unsafe { *buf.add(abs_bit >> 3) };
    ((byte >> (abs_bit & 7)) & 1) != 0
}

unsafe fn import_arrow_bitmap(buf: *const c_void, offset: usize, len: usize) -> Option<Bitmap> {
    if buf.is_null() || len == 0 {
        return None;
    }
    let bytes_ptr = buf as *const u8;
    let mut mb = MutableBitmap::with_capacity(len);
    let mut any_null = false;
    for i in 0..len {
        // SAFETY: Caller guarantees buffer holds at least `(offset + len).div_ceil(8)` bytes.
        let valid = unsafe { arrow_bit_is_set(bytes_ptr, offset + i) };
        if !valid {
            any_null = true;
        }
        mb.push(valid);
    }
    any_null.then(|| mb.freeze())
}

unsafe fn read_buffer_ptr(array: &ArrowArray, idx: usize) -> exn::Result<*const c_void, IoError> {
    if array.n_buffers < 0 || idx >= array.n_buffers as usize || array.buffers.is_null() {
        exn::bail!(IoError::data_corruption(format!(
            "ArrowArray missing required buffer {idx} (n_buffers={})",
            array.n_buffers
        )));
    }
    // SAFETY: `idx < array.n_buffers` and `array.buffers` is non-null.
    Ok(unsafe { *array.buffers.add(idx) })
}

/// Rejects a null count outside `-1..=length`, where `-1` means the count was not computed.
fn check_null_count(array: &ArrowArray) -> exn::Result<(), IoError> {
    if !(-1..=array.length).contains(&array.null_count) {
        exn::bail!(IoError::data_corruption(format!(
            "ArrowArray null_count {} is outside -1..={}",
            array.null_count, array.length
        )));
    }
    Ok(())
}

/// Imports the validity bitmap for `len` slots starting at `offset`.
///
/// Rejects a positive null count without a bitmap, which would otherwise import every slot as
/// valid.
unsafe fn import_validity(
    array: &ArrowArray,
    offset: usize,
    len: usize,
) -> exn::Result<Option<Bitmap>, IoError> {
    if array.null_count == 0 {
        return Ok(None);
    }
    // SAFETY: Buffer 0 is the validity bitmap of every array that carries one.
    let validity = unsafe { read_buffer_ptr(array, 0)? };
    if validity.is_null() && array.null_count > 0 {
        exn::bail!(IoError::data_corruption(
            "ArrowArray reports nulls without a validity bitmap"
        ));
    }
    // SAFETY: A non-null bitmap covers `(offset + len).div_ceil(8)` bytes.
    Ok(unsafe { import_arrow_bitmap(validity, offset, len) })
}

/// Rejects an offsets buffer whose `offset + len + 1` entries of `O` exceed `isize::MAX` bytes.
fn check_offsets_extent<O>(offset: usize, len: usize) -> exn::Result<(), IoError> {
    if offset
        .checked_add(len)
        .and_then(|n| n.checked_add(1))
        .is_none_or(|n| n > isize::MAX as usize / size_of::<O>())
    {
        exn::bail!(IoError::data_corruption(
            "Arrow offsets buffer extent overflow"
        ));
    }
    Ok(())
}

unsafe fn read_primitive_slice<T: Copy + Default + Send + Sync + 'static>(
    array: &ArrowArray,
    buf_idx: usize,
    offset: usize,
    len: usize,
) -> exn::Result<AlignedBuffer<T>, IoError> {
    if len == 0 {
        return Ok(AlignedBuffer::empty());
    }
    // SAFETY: Bounds checked inside `read_buffer_ptr`.
    let raw = unsafe { read_buffer_ptr(array, buf_idx)? };
    if raw.is_null() {
        exn::bail!(IoError::data_corruption(
            "ArrowArray primitive data buffer is null for non-empty array"
        ));
    }
    if offset
        .checked_add(len)
        .and_then(|n| n.checked_mul(size_of::<T>()))
        .is_none_or(|bytes| bytes > isize::MAX as usize)
    {
        exn::bail!(IoError::data_corruption(
            "Arrow primitive buffer extent overflow"
        ));
    }
    // SAFETY: The producer supplies storage through offset + len and the byte extent fits isize.
    let base = unsafe { raw.cast::<T>().add(offset) };
    if base.is_aligned() {
        // SAFETY: The typed Arrow buffer is aligned and contains len initialized values.
        return Ok(AlignedBuffer::from_slice(unsafe {
            std::slice::from_raw_parts(base, len)
        }));
    }
    let mut out = MutableBuffer::with_capacity(len);
    for i in 0..len {
        // SAFETY: The Arrow C buffer covers each slot even when the producer omits alignment.
        out.push(unsafe { ptr::read_unaligned(base.add(i)) });
    }
    Ok(out.freeze())
}

unsafe fn decode_dictionary_indices<T: Copy + TryInto<u32>>(
    raw: *const c_void,
    offset: usize,
    len: usize,
    nulls: Option<&Bitmap>,
    count: usize,
) -> exn::Result<AlignedBuffer<u32>, IoError> {
    if len != 0 && (raw.is_null() || offset + len > isize::MAX as usize / size_of::<T>()) {
        exn::bail!(IoError::data_corruption(
            "Invalid Arrow dictionary index buffer"
        ));
    }
    let mut result = MutableBuffer::with_capacity(len);
    for i in 0..len {
        if nulls.is_some_and(|b| !b.is_set(i)) {
            result.push(0);
            continue;
        }
        // SAFETY: The integer buffer covers offset + len elements; unaligned input is supported.
        let index = unsafe { raw.cast::<T>().add(offset + i).read_unaligned() }
            .try_into()
            .ok()
            .filter(|index| (*index as usize) < count)
            .ok_or_else(|| IoError::data_corruption("Arrow dictionary index out of bounds"))?;
        result.push(index);
    }
    Ok(result.freeze())
}

unsafe fn import_arrow_column(
    array: &ArrowArray,
    kind: &ImportedColKind,
    start: usize,
    len: usize,
    parent_valid: Option<&Bitmap>,
) -> exn::Result<Vector, IoError> {
    let child_len = usize::try_from(array.length)
        .map_err(|_| IoError::data_corruption("ArrowArray has an invalid length"))?;
    if start.checked_add(len).is_none_or(|end| end > child_len) {
        exn::bail!(IoError::data_corruption(
            "ArrowArray child does not cover the struct slice"
        ));
    }
    let offset = usize::try_from(array.offset)
        .ok()
        .and_then(|offset| offset.checked_add(start))
        .filter(|offset| {
            offset
                .checked_add(len)
                .is_some_and(|end| end <= isize::MAX as usize)
        })
        .ok_or_else(|| IoError::data_corruption("ArrowArray has an invalid offset"))?;
    check_null_count(array)?;
    if matches!(kind, ImportedColKind::Null) {
        return Ok(Vector::new_null(DataType::Null, len));
    }
    // SAFETY: Buffer 0 is the validity bitmap for non-Null Arrow arrays.
    let child_valid = unsafe { import_validity(array, offset, len)? };
    let nulls = match (child_valid, parent_valid) {
        (Some(child), Some(parent)) => Some(child.bitwise_and(parent)),
        (None, Some(parent)) => Some(parent.clone()),
        (child, None) => child,
    };

    macro_rules! direct_prim {
        ($T:ty, $Variant:ident) => {
            FlatVector::$Variant {
                // SAFETY: Buffer 1 holds `$T` elements.
                values: unsafe { read_primitive_slice::<$T>(array, 1, offset, len)? },
                nulls,
            }
        };
    }

    let flat = match kind {
        ImportedColKind::Nested(layout) => {
            // SAFETY: The recursive schema and array descriptors come from the same Arrow batch.
            unsafe { layout.import(array, offset, len, nulls.as_ref())? }
        }
        ImportedColKind::Dictionary { index, values } => {
            // SAFETY: Dictionary descriptors are live for the lifetime of their parent.
            let dictionary = unsafe { array.dictionary.as_ref() }
                .ok_or_else(|| IoError::data_corruption("Missing Arrow dictionary values"))?;
            let count = usize::try_from(dictionary.length)
                .map_err(|_| IoError::data_corruption("Invalid Arrow dictionary length"))?;
            // SAFETY: Dictionary values have their own offset and index validity is independent.
            let values = unsafe { import_arrow_column(dictionary, values, 0, count, None)? };
            // SAFETY: Buffer 1 is the index data with the schema-validated integer width.
            let data = unsafe { read_buffer_ptr(array, 1)? };
            macro_rules! decode {
                ($ty:ty) => {
                    unsafe {
                        decode_dictionary_indices::<$ty>(data, offset, len, nulls.as_ref(), count)?
                    }
                };
            }
            let codes = match index.as_ref() {
                ImportedColKind::Int8 => decode!(i8),
                ImportedColKind::Int16 => decode!(i16),
                ImportedColKind::Int32 => decode!(i32),
                ImportedColKind::Int64 => decode!(i64),
                ImportedColKind::UInt8 => decode!(u8),
                ImportedColKind::UInt16 => decode!(u16),
                ImportedColKind::UInt32 => decode!(u32),
                ImportedColKind::UInt64 => decode!(u64),
                _ => unreachable!("validated Arrow index type"),
            };
            if count == 0 {
                return Ok(Vector::new_null(values.data_type(), len));
            }
            return Vector::from_dictionary(codes, values, nulls).map_err(IoError::from_vector);
        }
        ImportedColKind::Boolean => {
            let mut mb = MutableBitmap::with_capacity(len);
            if len > 0 {
                // SAFETY: Buffer 1 is the boolean bitpacked values buffer.
                let data_ptr = unsafe { read_buffer_ptr(array, 1)? } as *const u8;
                if data_ptr.is_null() {
                    exn::bail!(IoError::data_corruption(
                        "ArrowArray boolean data buffer is null"
                    ));
                }
                for i in 0..len {
                    // SAFETY: Buffer holds `(offset + len).div_ceil(8)` bytes.
                    mb.push(unsafe { arrow_bit_is_set(data_ptr, offset + i) });
                }
            }
            FlatVector::Boolean {
                values: mb.freeze(),
                nulls,
                len,
            }
        }
        ImportedColKind::View { binary, variant } => {
            // SAFETY: The producer supplies the declared view and variadic data buffers.
            let imported = if *binary {
                let (views, buffers) =
                    unsafe { import_views(array, offset, len, nulls.as_ref(), false, BinaryView)? };
                FlatVector::Binary {
                    views,
                    buffers,
                    nulls,
                }
            } else {
                let (views, buffers) = unsafe {
                    import_views(
                        array,
                        offset,
                        len,
                        nulls.as_ref(),
                        true,
                        std::convert::identity,
                    )?
                };
                if *variant {
                    let mut sink = VariantJsonSink {
                        builder: VariantVectorBuilder::with_capacity(len),
                        scratch: VariantBuilder::new(),
                    };
                    for (i, view) in views.iter().enumerate() {
                        if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                            sink.append_null();
                        } else {
                            sink.append_bytes(view.as_bytes(&buffers), "Variant")?;
                        }
                    }
                    return Ok(Vector::Flat(sink.finish()));
                }
                FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls,
                }
            };
            imported.repack_sparse_slabs_opt().unwrap_or(imported)
        }
        ImportedColKind::FixedBinary(width) => {
            let mut out = BinaryViewBuilder::with_capacity(len);
            if len == 0 {
                return Ok(Vector::Flat(out.finish()));
            }
            let data = unsafe { read_buffer_ptr(array, 1)? }.cast::<u8>();
            if (offset + len)
                .checked_mul(*width)
                .is_none_or(|n| n > isize::MAX as usize || n > 0 && data.is_null())
            {
                exn::bail!(IoError::data_corruption("Invalid fixed binary buffer"));
            }
            for i in 0..len {
                if nulls.as_ref().is_some_and(|v| !v.is_set(i)) {
                    out.append_null();
                } else {
                    let bytes = if *width == 0 {
                        &[]
                    } else {
                        unsafe {
                            std::slice::from_raw_parts(data.add((offset + i) * width), *width)
                        }
                    };
                    out.try_append(bytes).map_err(crate::error::from_vector)?;
                }
            }
            out.finish()
        }
        ImportedColKind::Float16 => {
            let raw = unsafe { read_primitive_slice::<u16>(array, 1, offset, len)? };
            let values = raw
                .iter()
                .map(|&bits| {
                    let sign = if bits & 0x8000 == 0 { 1.0 } else { -1.0 };
                    let exponent = (bits >> 10) & 31;
                    let fraction = f32::from(bits & 1023);
                    sign * match exponent {
                        0 => fraction * 2f32.powi(-24),
                        31 if fraction == 0.0 => f32::INFINITY,
                        31 => f32::NAN,
                        e => (1.0 + fraction / 1024.0) * 2f32.powi(i32::from(e) - 15),
                    }
                })
                .collect::<Vec<_>>();
            FlatVector::Float32 {
                values: AlignedBuffer::from_slice(&values),
                nulls,
            }
        }
        ImportedColKind::Date64 => {
            let raw = unsafe { read_primitive_slice::<i64>(array, 1, offset, len)? };
            let values = raw
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    if nulls.as_ref().is_some_and(|b| !b.is_set(i)) {
                        Ok(0)
                    } else {
                        i32::try_from(v.div_euclid(86_400_000))
                            .map_err(|_| IoError::overflow("Arrow date exceeds date range"))
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            FlatVector::Date32 {
                values: AlignedBuffer::from_slice(&values),
                nulls,
            }
        }
        ImportedColKind::Ticks { narrow, scale, div } => {
            let raw = if *narrow {
                let ticks = unsafe { read_primitive_slice::<i32>(array, 1, offset, len)? };
                AlignedBuffer::from_slice(&ticks.iter().map(|&n| i64::from(n)).collect::<Vec<_>>())
            } else {
                unsafe { read_primitive_slice::<i64>(array, 1, offset, len)? }
            };
            let scaled = raw
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    if nulls.as_ref().is_some_and(|b| !b.is_set(i)) {
                        Ok(0)
                    } else {
                        v.checked_mul(*scale)
                            .map(|n| n.div_euclid(*div))
                            .ok_or_else(|| {
                                IoError::overflow("Arrow time exceeds microsecond range")
                            })
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&scaled),
                nulls,
            }
        }
        ImportedColKind::Int32 => direct_prim!(i32, Int32),
        ImportedColKind::Int8 => direct_prim!(i8, Int8),
        ImportedColKind::Int16 => direct_prim!(i16, Int16),
        ImportedColKind::UInt8 => direct_prim!(u8, UInt8),
        ImportedColKind::UInt16 => direct_prim!(u16, UInt16),
        ImportedColKind::UInt32 => direct_prim!(u32, UInt32),
        ImportedColKind::UInt64 => direct_prim!(u64, UInt64),
        ImportedColKind::Int64 => direct_prim!(i64, Int64),
        ImportedColKind::Float32 => direct_prim!(f32, Float32),
        ImportedColKind::Float64 => direct_prim!(f64, Float64),
        ImportedColKind::Date32 => direct_prim!(i32, Date32),
        ImportedColKind::Timestamp {
            unit_scale_to_micros,
            div,
        } => {
            // SAFETY: Buffer 1 holds `i64` timestamp ticks.
            let raw = unsafe { read_primitive_slice::<i64>(array, 1, offset, len)? };
            let values = if *unit_scale_to_micros == 1 && *div == 1 {
                raw
            } else {
                let scaled: Vec<i64> = raw
                    .as_slice()
                    .iter()
                    .enumerate()
                    .map(|(row, &v)| {
                        if nulls.as_ref().is_some_and(|valid| !valid.is_set(row)) {
                            return Ok(0);
                        }
                        v.checked_mul(*unit_scale_to_micros)
                            .map(|ticks| ticks.div_euclid(*div))
                            .ok_or_else(|| {
                                IoError::overflow("Arrow timestamp exceeds microsecond range")
                            })
                    })
                    .collect::<Result<_, _>>()?;
                AlignedBuffer::from_slice(&scaled)
            };
            FlatVector::TimestampMicros { values, nulls }
        }
        ImportedColKind::Decimal128 { precision, scale } => {
            // SAFETY: Buffer 1 holds 128-bit little-endian signed integers.
            let values = unsafe { read_primitive_slice::<i128>(array, 1, offset, len)? };
            let limit = 10i128.pow(u32::from(*precision));
            if values.as_slice().iter().enumerate().any(|(row, &value)| {
                nulls.as_ref().is_none_or(|valid| valid.is_set(row))
                    && (value <= -limit || value >= limit)
            }) {
                exn::bail!(IoError::overflow(
                    "Arrow Decimal128 value exceeds its declared precision"
                ));
            }
            FlatVector::Decimal128 {
                values,
                precision: *precision,
                scale: *scale,
                nulls,
            }
        }
        ImportedColKind::Utf8 | ImportedColKind::VariantJsonUtf8 | ImportedColKind::Binary => {
            // SAFETY: Buffers 1 (i32 offsets) and 2 (value bytes) use Arrow variable-width layout.
            unsafe { import_arrow_bytes::<i32>(array, offset, len, nulls.as_ref(), kind)? }
        }
        ImportedColKind::LargeUtf8
        | ImportedColKind::VariantJsonLargeUtf8
        | ImportedColKind::LargeBinary => {
            // SAFETY: Buffers 1 (i64 offsets) and 2 (value bytes) use Arrow variable-width layout.
            unsafe { import_arrow_bytes::<i64>(array, offset, len, nulls.as_ref(), kind)? }
        }
        ImportedColKind::Null => unreachable!("handled above"),
    };
    Ok(Vector::Flat(flat))
}

trait ArrowOffset: Copy {
    const LABEL: &'static str;
    fn into_non_neg_usize(self) -> Option<usize>;
}

impl ArrowOffset for i32 {
    const LABEL: &'static str = "Utf8";
    fn into_non_neg_usize(self) -> Option<usize> {
        usize::try_from(self).ok()
    }
}

impl ArrowOffset for i64 {
    const LABEL: &'static str = "LargeUtf8";
    fn into_non_neg_usize(self) -> Option<usize> {
        usize::try_from(self).ok()
    }
}

trait ByteColumnSink {
    fn append_null(&mut self);
    fn append_bytes(&mut self, bytes: &[u8], offset_label: &str) -> exn::Result<(), IoError>;
    fn finish(self) -> FlatVector;
}

impl ByteColumnSink for StringViewBuilder {
    fn append_null(&mut self) {
        self.append_null();
    }

    fn append_bytes(&mut self, bytes: &[u8], offset_label: &str) -> exn::Result<(), IoError> {
        let s = std::str::from_utf8(bytes).map_err(|e| {
            IoError::data_corruption(format!("Invalid UTF-8 in Arrow {offset_label}: {e}"))
        })?;
        self.try_append_str(s).map_err(crate::error::from_vector)
    }

    fn finish(self) -> FlatVector {
        self.finish()
    }
}

impl ByteColumnSink for BinaryViewBuilder {
    fn append_null(&mut self) {
        self.append_null();
    }

    fn append_bytes(&mut self, bytes: &[u8], _offset_label: &str) -> exn::Result<(), IoError> {
        self.try_append(bytes).map_err(crate::error::from_vector)
    }

    fn finish(self) -> FlatVector {
        self.finish()
    }
}

struct VariantJsonSink {
    builder: VariantVectorBuilder,
    scratch: VariantBuilder,
}

impl ByteColumnSink for VariantJsonSink {
    fn append_null(&mut self) {
        self.builder.append_null();
    }

    fn append_bytes(&mut self, bytes: &[u8], _offset_label: &str) -> exn::Result<(), IoError> {
        let s = std::str::from_utf8(bytes).map_err(|e| {
            IoError::data_corruption(format!("Invalid UTF-8 in Variant Arrow column: {e}"))
        })?;
        parse_json_into(s, &mut self.scratch).map_err(|e| {
            IoError::data_corruption(format!("Invalid JSON in goose.variant_json column: {e}"))
        })?;
        self.builder
            .try_append_builder(&mut self.scratch)
            .map_err(crate::error::from_vector)
    }

    fn finish(self) -> FlatVector {
        self.builder.finish()
    }
}

/// Copy bytes into the output slabs while the producer owns its variadic buffers.
/// Inline values live in the view descriptor immediately after its length.
struct ViewSlab<'a> {
    bytes: &'a [u8],
    copied: Option<(u32, Option<&'a str>)>,
}

type ImportedViews<T> = (AlignedBuffer<T>, Arc<Vec<StringBuffer>>);

/// Borrows variadic data buffer `k` of a view array.
///
/// # Safety
/// `k` must be below the array's variadic buffer count and `sizes` must hold its sizes.
unsafe fn view_slab<'a>(
    array: &'a ArrowArray,
    sizes: *const i64,
    k: usize,
) -> exn::Result<ViewSlab<'a>, IoError> {
    // SAFETY: The sizes buffer contains one size per variadic buffer.
    let size = usize::try_from(unsafe { sizes.add(k).read_unaligned() })
        .ok()
        .filter(|&v| v <= isize::MAX as usize)
        .ok_or_else(|| IoError::data_corruption("Invalid Arrow byte view buffer size"))?;
    let raw = unsafe { read_buffer_ptr(array, k + 2)? }.cast::<u8>();
    let bytes = if size == 0 {
        &[]
    } else {
        if raw.is_null() {
            exn::bail!(IoError::data_corruption("Missing Arrow byte view data"));
        }
        // SAFETY: The producer supplies size readable bytes through release of this batch.
        unsafe { std::slice::from_raw_parts(raw, size) }
    };
    Ok(ViewSlab {
        bytes,
        copied: None,
    })
}

unsafe fn import_views<T: Copy + Default + Send + Sync + 'static>(
    array: &ArrowArray,
    offset: usize,
    len: usize,
    nulls: Option<&Bitmap>,
    text: bool,
    convert: impl Fn(StringView) -> T,
) -> exn::Result<ImportedViews<T>, IoError> {
    if array.n_buffers < 2 {
        exn::bail!(IoError::data_corruption(
            "Arrow view requires validity and view buffers"
        ));
    }
    let data = unsafe { read_buffer_ptr(array, 1)? }.cast::<u8>();
    if len != 0 && (data.is_null() || offset + len > isize::MAX as usize / 16) {
        exn::bail!(IoError::data_corruption("Invalid Arrow byte view buffer"));
    }
    // Buffers are validity, views, `n` variadic data buffers and their sizes. Inline-only
    // producers may omit the empty sizes buffer. Views address data buffers with an `i32`.
    let n = usize::try_from(array.n_buffers)
        .unwrap_or(0)
        .saturating_sub(3);
    if n > i32::MAX as usize {
        exn::bail!(IoError::data_corruption("Too many Arrow byte view buffers"));
    }
    let sizes = if n > 0 {
        unsafe { read_buffer_ptr(array, n + 2)? }.cast::<i64>()
    } else {
        std::ptr::null()
    };
    if n > 0 && sizes.is_null() {
        exn::bail!(IoError::data_corruption("Missing Arrow byte view sizes"));
    }
    // The declared buffer count is untrusted, so resolve only the buffers that views reference.
    let mut slabs = BTreeMap::<usize, ViewSlab<'_>>::new();
    let mut buffers = Vec::new();
    let mut views = MutableBuffer::with_capacity(len);
    for row in 0..len {
        if nulls.is_some_and(|valid| !valid.is_set(row)) {
            views.push(T::default());
            continue;
        }
        // SAFETY: Every non-null row has a complete, possibly unaligned 16-byte Arrow view.
        let view = unsafe { data.add(16 * (offset + row)) };
        let word = |n: usize| {
            usize::try_from(unsafe { view.add(n * 4).cast::<i32>().read_unaligned() })
                .map_err(|_| IoError::data_corruption("Negative Arrow byte view extent"))
        };
        let size = word(0)?;
        let value = if size <= StringView::INLINE_MAX {
            let bytes = unsafe { std::slice::from_raw_parts(view.add(4), size) };
            if text {
                std::str::from_utf8(bytes)
                    .map_err(|_| IoError::data_corruption("Invalid inline Arrow UTF-8 view"))?;
            }
            StringView::new_inline(bytes)
        } else {
            let k = word(2)?;
            if k >= n {
                exn::bail!(IoError::data_corruption("Missing Arrow byte view buffer"));
            }
            let slab = match slabs.entry(k) {
                btree_map::Entry::Occupied(slab) => slab.into_mut(),
                // SAFETY: `k < n`, so data buffer `k + 2` and size slot `k` exist.
                btree_map::Entry::Vacant(slot) => {
                    slot.insert(unsafe { view_slab(array, sizes, k)? })
                }
            };
            let pos = word(3)?;
            let end = pos
                .checked_add(size)
                .filter(|&v| v <= slab.bytes.len())
                .ok_or_else(|| IoError::data_corruption("Arrow byte view exceeds buffer"))?;
            let (id, utf8) = *slab.copied.get_or_insert_with(|| {
                let id = buffers.len() as u32;
                buffers.push(StringBuffer::Aligned(AlignedBuffer::from_slice(slab.bytes)));
                (
                    id,
                    if text {
                        std::str::from_utf8(slab.bytes).ok()
                    } else {
                        None
                    },
                )
            });
            let bytes = &slab.bytes[pos..end];
            if text
                && !utf8.map_or_else(
                    || std::str::from_utf8(bytes).is_ok(),
                    |s| s.is_char_boundary(pos) && s.is_char_boundary(end),
                )
            {
                exn::bail!(IoError::data_corruption(
                    "Invalid out-of-line Arrow UTF-8 view"
                ));
            }
            StringView::try_new_out_of_line(bytes, id, pos as u32)
                .map_err(crate::error::from_vector)?
        };
        views.push(convert(value));
    }
    Ok((views.freeze(), Arc::new(buffers)))
}

unsafe fn fill_byte_sink<O: ArrowOffset, S: ByteColumnSink>(
    mut sink: S,
    off_ptr: *const O,
    data_ptr: *const u8,
    offset: usize,
    len: usize,
    nulls: Option<&Bitmap>,
) -> exn::Result<FlatVector, IoError> {
    let label = O::LABEL;
    for i in 0..len {
        if nulls.is_some_and(|b| !b.is_set(i)) {
            sink.append_null();
            continue;
        }
        // SAFETY: `offset + i + 1 <= array.offset + array.length`.
        let start = unsafe { ptr::read_unaligned(off_ptr.add(offset + i)) };
        let end = unsafe { ptr::read_unaligned(off_ptr.add(offset + i + 1)) };
        let (Some(start), Some(end)) = (start.into_non_neg_usize(), end.into_non_neg_usize())
        else {
            exn::bail!(IoError::data_corruption(format!(
                "Invalid ArrowArray {label} offset range"
            )));
        };
        if end < start {
            exn::bail!(IoError::data_corruption(format!(
                "Invalid ArrowArray {label} offset range"
            )));
        }
        if end > isize::MAX as usize {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowArray {label} data extent overflow"
            )));
        }
        let slice_len = end - start;
        let bytes = if slice_len == 0 {
            &[][..]
        } else {
            if data_ptr.is_null() {
                exn::bail!(IoError::data_corruption(format!(
                    "ArrowArray {label} data buffer is null for non-empty string"
                )));
            }
            // SAFETY: Offset range is valid within Arrow string data buffer.
            unsafe { std::slice::from_raw_parts(data_ptr.add(start), slice_len) }
        };
        sink.append_bytes(bytes, label)?;
    }
    Ok(sink.finish())
}

unsafe fn import_arrow_bytes<O: ArrowOffset>(
    array: &ArrowArray,
    offset: usize,
    len: usize,
    nulls: Option<&Bitmap>,
    kind: &ImportedColKind,
) -> exn::Result<FlatVector, IoError> {
    let as_variant = matches!(
        kind,
        ImportedColKind::VariantJsonUtf8 | ImportedColKind::VariantJsonLargeUtf8
    );
    let as_binary = matches!(kind, ImportedColKind::Binary | ImportedColKind::LargeBinary);
    if len == 0 {
        return Ok(if as_variant {
            VariantVectorBuilder::with_capacity(0).finish()
        } else if as_binary {
            BinaryViewBuilder::with_capacity(0).finish()
        } else {
            StringViewBuilder::with_capacity(0).finish()
        });
    }
    check_offsets_extent::<O>(offset, len)?;
    // SAFETY: Buffer 1 = `O` offsets (length >= offset + len + 1), Buffer 2 = UTF-8 bytes.
    let off_ptr = unsafe { read_buffer_ptr(array, 1)? } as *const O;
    let data_ptr = unsafe { read_buffer_ptr(array, 2)? } as *const u8;
    if off_ptr.is_null() {
        exn::bail!(IoError::data_corruption(format!(
            "ArrowArray {} offsets buffer is null",
            O::LABEL
        )));
    }
    if as_variant {
        let sink = VariantJsonSink {
            builder: VariantVectorBuilder::with_capacity(len),
            scratch: VariantBuilder::new(),
        };
        // SAFETY: `off_ptr` and `data_ptr` validated above and bounds match Arrow C layout.
        unsafe { fill_byte_sink(sink, off_ptr, data_ptr, offset, len, nulls) }
    } else {
        if as_binary {
            // SAFETY: Buffers and offsets follow Arrow C variable-width layout.
            return unsafe {
                fill_byte_sink(
                    BinaryViewBuilder::with_capacity(len),
                    off_ptr,
                    data_ptr,
                    offset,
                    len,
                    nulls,
                )
            };
        }
        let sink = StringViewBuilder::with_capacity(len);
        // SAFETY: `off_ptr` and `data_ptr` validated above and bounds match Arrow C layout.
        unsafe { fill_byte_sink(sink, off_ptr, data_ptr, offset, len, nulls) }
    }
}

/// Imports a single Apache Arrow C `(ArrowSchema, ArrowArray)` struct pair into a Goose
/// [`RowVector`].
///
/// # Safety
/// The caller guarantees only what the descriptors cannot express themselves:
/// - every non-null `format` and `name` is a NUL-terminated string, and non-null `metadata` follows
///   the interface's encoding up to its pair count or first negative length;
/// - a non-null `children` or `buffers` array holds at least `n_children` or `n_buffers` readable
///   pointers when that count is positive, and every non-null child or dictionary pointer refers to
///   a descriptor that meets these same requirements;
/// - every non-null buffer covers the elements implied by its array's own `offset + length` for the
///   layout its format declares: validity and boolean bits, fixed-width values, one extra offset
///   for variable-width and list layouts, and 16-byte views;
/// - variable-width offsets do not exceed their data buffer, and each declared byte view buffer
///   size does not exceed that buffer.
///
/// Everything else is validated, and a violation returns an error before any out-of-bounds read:
/// - negative or overflowing lengths, offsets, and counts, and `null_count` outside `-1..=length`;
/// - fewer buffers or children than the layout needs, and null required buffers, children, or
///   dictionaries;
/// - negative or decreasing offsets, and nested offsets beyond a child's length;
/// - view lengths, buffer indexes, and extents outside the declared buffers, and dictionary indexes
///   outside the dictionary;
/// - unknown or malformed format strings, invalid UTF-8 names and text, and negative metadata
///   lengths.
pub unsafe fn import_arrow_batch(
    schema: &ArrowSchema,
    array: &ArrowArray,
) -> exn::Result<RowVector, IoError> {
    let (goose_schema, kinds) = import_arrow_schema_internal(schema, false)?;
    // SAFETY: Caller guarantees `array` conforms to `schema`.
    unsafe { import_arrow_array_with_schema(&goose_schema, &kinds, array) }
}

/// One statement-local Arrow table with its independently owned batches.
pub struct ArrowTableArgument {
    pub name: String,
    pub schema: Schema,
    pub batches: Vec<RowVector>,
}

/// Decode scalar arguments, optionally followed by named `LargeList<Struct>` record batches.
///
/// # Safety
/// All descriptors and buffers must conform to the Arrow C Data Interface for this call.
pub unsafe fn import_query_arguments(
    schema: &ArrowSchema,
    row: &ArrowArray,
    mut check_batch: impl FnMut(&RowVector) -> exn::Result<(), IoError>,
) -> exn::Result<(RowVector, Vec<ArrowTableArgument>), IoError> {
    if schema.name.is_null()
        || unsafe { CStr::from_ptr(schema.name) }.to_bytes() != b"goose.query_bindings.v1"
    {
        return unsafe { import_arrow_parameter_row(schema, row) }
            .map(|params| (params, Vec::new()));
    }
    if schema.format.is_null()
        || unsafe { CStr::from_ptr(schema.format) }.to_bytes() != b"+s"
        || schema.n_children < 2
        || schema.n_children != row.n_children
        || schema.children.is_null()
        || row.children.is_null()
        || row.length != 1
        || row.offset != 0
        || row.null_count != 0
    {
        exn::bail!(IoError::invalid_sql(
            "Invalid statement-local Arrow argument struct"
        ));
    }
    let field = |i: usize| -> exn::Result<(&ArrowSchema, &ArrowArray), IoError> {
        // SAFETY: i is within both declared descriptor arrays.
        let s = unsafe { (*schema.children.add(i)).as_ref() };
        let a = unsafe { (*row.children.add(i)).as_ref() };
        s.zip(a)
            .ok_or_else(|| IoError::invalid_sql("Missing Arrow argument field").into())
    };
    let (s, a) = field(0)?;
    let params = unsafe { import_arrow_parameter_row(s, a)? };
    let mut tables = std::collections::BTreeMap::<String, ArrowTableArgument>::new();
    for i in 1..schema.n_children as usize {
        let (s, a) = field(i)?;
        if s.format.is_null()
            || unsafe { CStr::from_ptr(s.format) }.to_bytes() != b"+L"
            || s.name.is_null()
            || s.n_children != 1
            || s.children.is_null()
            || a.n_children != 1
            || a.children.is_null()
            || a.offset != 0
            || a.length != 1
            || a.null_count != 0
        {
            exn::bail!(IoError::invalid_sql(
                "Expected a named list of Arrow table rows"
            ));
        }
        let name = unsafe { CStr::from_ptr(s.name) }
            .to_str()
            .map_err(|_| IoError::invalid_sql("Invalid UTF-8 table name"))?;
        let s = unsafe { (*s.children).as_ref() }
            .ok_or_else(|| IoError::invalid_sql("Missing table schema"))?;
        let child = unsafe { (*a.children).as_ref() }
            .ok_or_else(|| IoError::invalid_sql("Missing table array"))?;
        let offsets = unsafe { read_buffer_ptr(a, 1)? }.cast::<i64>();
        if offsets.is_null()
            || unsafe { offsets.read_unaligned() } != 0
            || child.length < 0
            || unsafe { offsets.add(1).read_unaligned() } != child.length
        {
            exn::bail!(IoError::invalid_sql("Invalid Arrow table batch extent"));
        }
        let logical = import_arrow_schema(s)?;
        let table = tables
            .entry(name.to_owned())
            .or_insert_with(|| ArrowTableArgument {
                name: name.to_owned(),
                schema: logical.clone(),
                batches: Vec::new(),
            });
        if table.schema != logical {
            exn::bail!(IoError::invalid_sql(
                "Arrow table schema changed between batches"
            ));
        }
        if child.length != 0 {
            let batch = unsafe { import_arrow_batch(s, child)? };
            check_batch(&batch)?;
            table.batches.push(batch);
        }
    }
    Ok((params, tables.into_values().collect()))
}

/// Borrows a single valid struct row of named scalar SQL parameters.
///
/// # Safety
/// Both descriptors and their buffers must be live Arrow C Data Interface values.
pub unsafe fn import_arrow_parameter_row(
    schema: &ArrowSchema,
    row: &ArrowArray,
) -> exn::Result<RowVector, IoError> {
    if row.length != 1
        || row.null_count != 0
        || row.n_buffers != 1
        || !row.dictionary.is_null()
        || !schema.dictionary.is_null()
    {
        exn::bail!(IoError::invalid_sql(
            "Expected one non-null Arrow parameter struct row"
        ));
    }
    let (schema, kinds) = import_arrow_schema_internal(schema, true)?;
    let offset = usize::try_from(row.offset)
        .ok()
        .filter(|i| *i < isize::MAX as usize)
        .ok_or_else(|| IoError::invalid_sql("Invalid Arrow parameter offset"))?;
    // SAFETY: The caller supplies the buffer slots and the validity bitmap for this row.
    let validity = unsafe { read_buffer_ptr(row, 0)? };
    if !validity.is_null() && !unsafe { arrow_bit_is_set(validity.cast(), offset) } {
        exn::bail!(IoError::invalid_sql("Arrow parameter struct row is null"));
    }
    if usize::try_from(row.n_children).ok() != Some(kinds.len())
        || (!kinds.is_empty() && row.children.is_null())
    {
        exn::bail!(IoError::invalid_sql("Arrow parameter field count mismatch"));
    }
    for (i, kind) in kinds.iter().enumerate() {
        // SAFETY: The child pointer array contains n_children initialized slots.
        let child = unsafe { (*row.children.add(i)).as_ref() }
            .ok_or_else(|| IoError::invalid_sql("Missing Arrow parameter field"))?;
        let buffers = match kind {
            ImportedColKind::Null => 0,
            ImportedColKind::Utf8
            | ImportedColKind::LargeUtf8
            | ImportedColKind::Binary
            | ImportedColKind::LargeBinary
            | ImportedColKind::VariantJsonUtf8
            | ImportedColKind::VariantJsonLargeUtf8 => 3,
            _ => 2,
        };
        if !child.dictionary.is_null()
            || child.n_children != 0
            || if matches!(kind, ImportedColKind::View { .. }) {
                child.n_buffers < 2
            } else {
                child.n_buffers != buffers
            }
            || child.length < 0
            || !(-1..=child.length).contains(&child.null_count)
        {
            exn::bail!(IoError::invalid_sql("Invalid Arrow parameter field layout"));
        }
        if buffers > 0 && child.null_count > 0 {
            // SAFETY: This non-null scalar type has a validity buffer slot.
            if unsafe { read_buffer_ptr(child, 0)? }.is_null() {
                exn::bail!(IoError::invalid_sql(
                    "Missing Arrow parameter validity bitmap"
                ));
            }
        }
    }
    // SAFETY: The caller borrows the validated struct and scalar arrays for this call.
    unsafe { import_arrow_array_with_schema(&schema, &kinds, row) }
}

unsafe fn import_arrow_array_with_schema(
    schema: &Schema,
    kinds: &[ImportedColKind],
    array: &ArrowArray,
) -> exn::Result<RowVector, IoError> {
    let num_rows = usize::try_from(array.length)
        .map_err(|_| IoError::data_corruption("ArrowArray struct batch has an invalid length"))?;
    let start = usize::try_from(array.offset)
        .ok()
        .filter(|start| {
            start
                .checked_add(num_rows)
                .is_some_and(|end| end <= isize::MAX as usize)
        })
        .ok_or_else(|| IoError::data_corruption("ArrowArray struct batch has an invalid offset"))?;
    check_null_count(array)?;
    // SAFETY: The struct validity bitmap covers its offset and logical length.
    let parent_valid = unsafe { import_validity(array, start, num_rows)? };
    if array.n_children < 0 || array.n_children as usize != kinds.len() {
        exn::bail!(IoError::data_corruption(format!(
            "ArrowArray child count {} does not match schema field count {}",
            array.n_children,
            kinds.len()
        )));
    }
    if !kinds.is_empty() && array.children.is_null() {
        exn::bail!(IoError::data_corruption(
            "ArrowArray has non-zero n_children but null children pointer"
        ));
    }
    let mut columns = Vec::with_capacity(kinds.len());
    for (i, kind) in kinds.iter().enumerate() {
        // SAFETY: `i < array.n_children` and `array.children` is non-null.
        let child_ptr = unsafe { *array.children.add(i) };
        if child_ptr.is_null() {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowArray child {i} is null"
            )));
        }
        // SAFETY: `child_ptr` points to a valid child `ArrowArray`.
        let child = unsafe { &*child_ptr };
        // SAFETY: Child array buffers match the declared kind.
        let vec =
            unsafe { import_arrow_column(child, kind, start, num_rows, parent_valid.as_ref())? };
        columns.push(vec);
    }
    let mut schema = schema.clone();
    if parent_valid.is_some() {
        for field in &mut schema.fields {
            field.nullable = true;
        }
    }
    RowVector::new_with_rows(Arc::new(schema), columns, num_rows).map_err(IoError::from_vector)
}

/// Consumes an external Apache Arrow C [`ArrowArrayStream`], returning the decoded Goose
/// [`Schema`] and [`RowVector`] batches.
///
/// Ownership of `stream` is transferred to this function; its `release` callback is always
/// invoked before returning (even on error).
///
/// # Safety
/// `stream` must be a valid, non-null pointer to an initialized [`ArrowArrayStream`].
pub unsafe fn import_arrow_stream(
    stream: *mut ArrowArrayStream,
) -> exn::Result<(Schema, Vec<RowVector>), IoError> {
    // SAFETY: The caller transfers ownership under the C Stream contract.
    unsafe { import_arrow_stream_checked(stream, |_| Ok(())) }
}

/// Consumes an Arrow C Stream and checks each decoded batch before retaining it.
///
/// # Safety
/// The pointer and its callbacks must satisfy the same contract as [`import_arrow_stream`].
pub unsafe fn import_arrow_stream_checked(
    stream: *mut ArrowArrayStream,
    mut check: impl FnMut(&RowVector) -> exn::Result<(), IoError>,
) -> exn::Result<(Schema, Vec<RowVector>), IoError> {
    if stream.is_null() {
        exn::bail!(IoError::invalid_sql("Null ArrowArrayStream pointer"));
    }
    // Move ownership into a local `ArrowArrayStream` so `Drop` guarantees `release` is called
    // on every return path, leaving the caller's slot marked released
    // (`ArrowArrayStream::empty()`). SAFETY: Caller transferred ownership of a valid
    // `ArrowArrayStream` at `stream`.
    let mut owned = unsafe { ptr::replace(stream, ArrowArrayStream::empty()) };
    if owned.release.is_none() {
        exn::bail!(IoError::invalid_sql(
            "ArrowArrayStream has already been released"
        ));
    }
    let Some(get_schema_fn) = owned.get_schema else {
        exn::bail!(IoError::data_corruption(
            "ArrowArrayStream missing get_schema callback"
        ));
    };
    let Some(get_next_fn) = owned.get_next else {
        exn::bail!(IoError::data_corruption(
            "ArrowArrayStream missing get_next callback"
        ));
    };

    let read_last_err = |st: &mut ArrowArrayStream, rc: c_int| -> String {
        if let Some(err_fn) = st.get_last_error {
            // SAFETY: `st` is a live `ArrowArrayStream`.
            let cptr = unsafe { err_fn(st) };
            if !cptr.is_null() {
                // SAFETY: `get_last_error` returns a valid NUL-terminated C string.
                return unsafe { CStr::from_ptr(cptr) }
                    .to_string_lossy()
                    .into_owned();
            }
        }
        format!("ArrowArrayStream error code {rc}")
    };

    let mut c_schema = ArrowSchema::empty();
    // SAFETY: `owned` is live and `c_schema` is an empty stack-allocated slot.
    let rc = unsafe { get_schema_fn(&mut owned, &mut c_schema) };
    if rc != 0 {
        exn::bail!(IoError::data_corruption(format!(
            "ArrowArrayStream::get_schema failed: {}",
            read_last_err(&mut owned, rc)
        )));
    }
    let (mut schema, kinds) = import_arrow_schema_internal(&c_schema, false)?;
    drop(c_schema);

    let mut batches: Vec<RowVector> = Vec::new();
    loop {
        let mut c_array = ArrowArray::empty();
        // SAFETY: `owned` is live and `c_array` is an empty stack-allocated slot.
        let rc = unsafe { get_next_fn(&mut owned, &mut c_array) };
        if rc != 0 {
            exn::bail!(IoError::data_corruption(format!(
                "ArrowArrayStream::get_next failed: {}",
                read_last_err(&mut owned, rc)
            )));
        }
        if c_array.is_released() {
            break;
        }
        // SAFETY: `c_array` conforms to `schema` returned by `get_schema`.
        let batch = unsafe { import_arrow_array_with_schema(&schema, &kinds, &c_array)? };
        drop(c_array);
        if batch.schema.as_ref() != &schema {
            // A producer may supply a parent validity bitmap only in a later batch.
            schema = batch.schema.as_ref().clone();
            for previous in &mut batches {
                previous.schema = Arc::clone(&batch.schema);
            }
        }
        check(&batch)?;
        batches.push(batch);
    }

    Ok((schema, batches))
}
