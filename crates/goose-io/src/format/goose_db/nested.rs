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

//! Direct Arrow `StructArray` / `ListArray` / `MapArray` reader and writer over native `.goose`
//! files (`FILE_INCOMPAT_NESTED_TYPES = 1 << 0`, `goose.nested_tree.v1`, and `GOF1`
//! `OFFSETS_FLAG_CHILD_SPANS`).
//!
//! Features:
//! - Pre-order physical column tree storage (`Struct` validity-only `Boolean`, `List`/`Map`
//!   non-negative `UInt64` lengths + `GOF1` cumulative child-row page spans).
//! - Sub-field projection pruning: unprojected `Struct` siblings incur zero page reads and zero
//!   byte reads.
//! - Cross-level parent-to-child page pruning: when parent pages are pruned, `List`/`Map` child
//!   chunks read only the child pages overlapping `[c_p, c_{p+1})`, and zero child pages when all
//!   selected parent entries are empty or null.

mod reader;
mod writer;

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_buffer::BooleanBuffer;
use arrow_buffer::NullBuffer;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Fields as ArrowFields;
use arrow_schema::Schema as ArrowSchema;
use arrow_schema::TimeUnit;
use exn::Result;
use goose_format::NestedTree;
use goose_format::schema::GooseField;
use goose_format::schema::GooseLogicalType;
use goose_format::schema::GooseSchema;
use goose_format::schema::PhysicalType;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;

pub use self::reader::NestedGooseReader;
pub use self::reader::NestedReadStats;
pub use self::writer::NestedGooseWriter;
use crate::IoError;
use crate::goose_db::codec::schema::FormatResultExt as _;
use crate::goose_db::codec::schema::goose_field_from_ir;

const META_LARGE_LIST: &str = "goose.arrow.large_list";
const META_LARGE_BYTES: &str = "goose.arrow.large_bytes";
const META_MAP_ENTRIES_NAME: &str = "goose.arrow.map_entries_name";
const META_MAP_KEYS_SORTED: &str = "goose.arrow.map_keys_sorted";

pub(crate) fn arrow_scalar_to_ir(dt: &ArrowDataType) -> Result<(DataType, bool), IoError> {
    let pair = match dt {
        ArrowDataType::Null => (DataType::Null, false),
        ArrowDataType::Boolean => (DataType::Boolean, false),
        ArrowDataType::Int8 => (DataType::Int8, false),
        ArrowDataType::Int16 => (DataType::Int16, false),
        ArrowDataType::Int32 => (DataType::Int32, false),
        ArrowDataType::Int64 => (DataType::Int64, false),
        ArrowDataType::UInt8 => (DataType::UInt8, false),
        ArrowDataType::UInt16 => (DataType::UInt16, false),
        ArrowDataType::UInt32 => (DataType::UInt32, false),
        ArrowDataType::UInt64 => (DataType::UInt64, false),
        ArrowDataType::Float32 => (DataType::Float32, false),
        ArrowDataType::Float64 => (DataType::Float64, false),
        ArrowDataType::Date32 => (DataType::Date32, false),
        ArrowDataType::Timestamp(TimeUnit::Microsecond, None) => (DataType::TimestampMicros, false),
        ArrowDataType::Decimal128(p, s) => (DataType::Decimal(*p, *s), false),
        ArrowDataType::Utf8 => (DataType::Utf8, false),
        ArrowDataType::LargeUtf8 => (DataType::Utf8, true),
        ArrowDataType::Binary => (DataType::Binary, false),
        ArrowDataType::LargeBinary => (DataType::Binary, true),
        other => {
            exn::bail!(IoError::type_mismatch(format!(
                "Unsupported Arrow type {other:?} in nested Goose file"
            )));
        }
    };
    Ok(pair)
}

pub(crate) fn goose_leaf_to_ir_field(field: &GooseField) -> Result<Field, IoError> {
    let dt = match &field.logical_type {
        GooseLogicalType::None | GooseLogicalType::Extension { .. } => match field.physical_type {
            PhysicalType::Null => DataType::Null,
            PhysicalType::Boolean => DataType::Boolean,
            PhysicalType::Int64 => DataType::Int64,
            PhysicalType::UInt64 => DataType::UInt64,
            PhysicalType::Float64 => DataType::Float64,
            PhysicalType::Binary => DataType::Binary,
            PhysicalType::Int128 => {
                exn::bail!(IoError::data_corruption(
                    "Unsupported standalone Int128 leaf in nested Goose file"
                ));
            }
        },
        GooseLogicalType::Int {
            bit_width,
            is_signed,
        } => match (*bit_width, *is_signed) {
            (8, true) => DataType::Int8,
            (16, true) => DataType::Int16,
            (32, true) => DataType::Int32,
            (64, true) => DataType::Int64,
            (8, false) => DataType::UInt8,
            (16, false) => DataType::UInt16,
            (32, false) => DataType::UInt32,
            (64, false) => DataType::UInt64,
            _ => exn::bail!(IoError::data_corruption("Invalid Goose integer leaf type")),
        },
        GooseLogicalType::Float { bit_width } => match *bit_width {
            32 => DataType::Float32,
            64 => DataType::Float64,
            _ => exn::bail!(IoError::data_corruption("Invalid Goose float leaf type")),
        },
        GooseLogicalType::Utf8 => DataType::Utf8,
        GooseLogicalType::Date => DataType::Date32,
        GooseLogicalType::Timestamp { .. } => DataType::TimestampMicros,
        GooseLogicalType::Decimal { precision, scale } => DataType::Decimal(*precision, *scale),
        GooseLogicalType::Variant => DataType::Variant,
        GooseLogicalType::Struct | GooseLogicalType::List | GooseLogicalType::Map => {
            exn::bail!(IoError::internal(
                "Expected primitive leaf GooseField, got nested node"
            ));
        }
    };
    Ok(Field::new(&field.name, dt, field.nullable))
}

fn goose_leaf_to_arrow_type(field: &GooseField) -> Result<ArrowDataType, IoError> {
    let ir = goose_leaf_to_ir_field(field)?;
    let large = field
        .metadata
        .get(META_LARGE_BYTES)
        .is_some_and(|v| v == "true");
    Ok(match ir.data_type {
        DataType::Null => ArrowDataType::Null,
        DataType::Boolean => ArrowDataType::Boolean,
        DataType::Int8 => ArrowDataType::Int8,
        DataType::Int16 => ArrowDataType::Int16,
        DataType::Int32 => ArrowDataType::Int32,
        DataType::Int64 => ArrowDataType::Int64,
        DataType::UInt8 => ArrowDataType::UInt8,
        DataType::UInt16 => ArrowDataType::UInt16,
        DataType::UInt32 => ArrowDataType::UInt32,
        DataType::UInt64 => ArrowDataType::UInt64,
        DataType::Float32 => ArrowDataType::Float32,
        DataType::Float64 => ArrowDataType::Float64,
        DataType::Date32 => ArrowDataType::Date32,
        DataType::TimestampMicros => ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::Decimal(p, s) => ArrowDataType::Decimal128(p, s),
        DataType::Utf8 if large => ArrowDataType::LargeUtf8,
        DataType::Utf8 => ArrowDataType::Utf8,
        DataType::Binary if large => ArrowDataType::LargeBinary,
        DataType::Binary => ArrowDataType::Binary,
        other => {
            exn::bail!(IoError::type_mismatch(format!(
                "Unsupported leaf type {other:?} in nested Goose Arrow schema"
            )));
        }
    })
}

/// Converts an Arrow schema (with arbitrary `Struct`, `List`, `LargeList`, and `Map` nesting) into
/// a flat pre-order [`GooseSchema`] and validated [`NestedTree`].
pub fn arrow_schema_to_goose_nested(
    arrow_schema: &ArrowSchema,
) -> Result<(GooseSchema, NestedTree), IoError> {
    let mut fields = Vec::new();
    let mut child_counts = Vec::new();

    fn push_field(
        af: &ArrowField,
        fields: &mut Vec<GooseField>,
        child_counts: &mut Vec<u32>,
    ) -> Result<(), IoError> {
        let id = (fields.len() + 1) as u32;
        match af.data_type() {
            ArrowDataType::Struct(children) => {
                fields.push(GooseField {
                    id,
                    name: af.name().clone(),
                    physical_type: PhysicalType::Boolean,
                    logical_type: GooseLogicalType::Struct,
                    nullable: af.is_nullable(),
                    metadata: BTreeMap::new(),
                });
                child_counts.push(children.len() as u32);
                for child in children {
                    push_field(child, fields, child_counts)?;
                }
            }
            ArrowDataType::List(item) | ArrowDataType::LargeList(item) => {
                let mut metadata = BTreeMap::new();
                if matches!(af.data_type(), ArrowDataType::LargeList(_)) {
                    metadata.insert(META_LARGE_LIST.to_owned(), "true".to_owned());
                }
                fields.push(GooseField {
                    id,
                    name: af.name().clone(),
                    physical_type: PhysicalType::UInt64,
                    logical_type: GooseLogicalType::List,
                    nullable: af.is_nullable(),
                    metadata,
                });
                child_counts.push(1);
                push_field(item, fields, child_counts)?;
            }
            ArrowDataType::Map(entries_field, sorted) => {
                let ArrowDataType::Struct(kv) = entries_field.data_type() else {
                    exn::bail!(IoError::type_mismatch(
                        "Arrow Map entries field must be a 2-field Struct"
                    ));
                };
                if kv.len() != 2 {
                    exn::bail!(IoError::type_mismatch(
                        "Arrow Map entries Struct must have exactly 2 fields (key, value)"
                    ));
                }
                if kv[0].is_nullable() {
                    exn::bail!(IoError::type_mismatch(
                        "Goose Map key field must be non-nullable"
                    ));
                }
                let mut metadata = BTreeMap::new();
                metadata.insert(
                    META_MAP_ENTRIES_NAME.to_owned(),
                    entries_field.name().clone(),
                );
                if *sorted {
                    metadata.insert(META_MAP_KEYS_SORTED.to_owned(), "true".to_owned());
                }
                fields.push(GooseField {
                    id,
                    name: af.name().clone(),
                    physical_type: PhysicalType::UInt64,
                    logical_type: GooseLogicalType::Map,
                    nullable: af.is_nullable(),
                    metadata,
                });
                child_counts.push(2);
                push_field(&kv[0], fields, child_counts)?;
                push_field(&kv[1], fields, child_counts)?;
            }
            other => {
                let (ir_dt, large) = arrow_scalar_to_ir(other)?;
                let mut gf =
                    goose_field_from_ir(id, &Field::new(af.name(), ir_dt, af.is_nullable()));
                if large {
                    gf.metadata
                        .insert(META_LARGE_BYTES.to_owned(), "true".to_owned());
                }
                fields.push(gf);
                child_counts.push(0);
            }
        }
        Ok(())
    }

    for af in arrow_schema.fields() {
        push_field(af, &mut fields, &mut child_counts)?;
    }
    let schema = GooseSchema {
        fields,
        metadata: BTreeMap::new(),
    };
    schema.validate().into_io()?;
    let tree = NestedTree::from_child_counts(child_counts, &schema).into_io()?;
    Ok((schema, tree))
}

/// Sub-field projection mask over a pre-order [`NestedTree`]. Unprojected `Struct` siblings are
/// marked `false` and incur zero page reads and zero byte reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NestedProjection {
    included: Vec<bool>,
}

impl NestedProjection {
    /// Includes every physical column in `tree`.
    pub fn all(tree: &NestedTree) -> Self {
        Self {
            included: vec![true; tree.child_counts().len()],
        }
    }

    /// Builds a projection from dot-separated field paths (e.g. `&["id", "user.name"]`).
    ///
    /// Selecting a `Struct` sub-field includes all ancestor `Struct` validity nodes on the path
    /// and the full subtree rooted at the target node, leaving unmentioned sibling fields
    /// excluded.
    pub fn from_paths(
        schema: &GooseSchema,
        tree: &NestedTree,
        paths: &[&str],
    ) -> Result<Self, IoError> {
        let mut included = vec![false; schema.fields.len()];
        for &path in paths {
            let segments: Vec<&str> = path.split('.').collect();
            if segments.is_empty() || segments.iter().any(|s| s.is_empty()) {
                exn::bail!(IoError::new(
                    ErrorCode::InvalidRequest,
                    format!("Invalid empty nested projection path '{path}'")
                ));
            }
            let mut cur = tree
                .roots()
                .iter()
                .copied()
                .find(|&idx| schema.fields[idx].name == segments[0])
                .ok_or_else(|| {
                    IoError::new(
                        ErrorCode::InvalidRequest,
                        format!("Unknown root column '{}' in nested projection", segments[0]),
                    )
                })?;
            included[cur] = true;
            for seg in &segments[1..] {
                if schema.fields[cur].logical_type != GooseLogicalType::Struct {
                    exn::bail!(IoError::new(
                        ErrorCode::InvalidRequest,
                        format!(
                            "Cannot project sub-field '{seg}' through non-Struct column '{}'",
                            schema.fields[cur].name
                        )
                    ));
                }
                let next = tree
                    .children(cur)
                    .into_iter()
                    .find(|&c| schema.fields[c].name == *seg)
                    .ok_or_else(|| {
                        IoError::new(
                            ErrorCode::InvalidRequest,
                            format!(
                                "Unknown Struct sub-field '{seg}' in column '{}'",
                                schema.fields[cur].name
                            ),
                        )
                    })?;
                included[next] = true;
                cur = next;
            }
            for idx in tree.subtree_range(cur) {
                included[idx] = true;
            }
        }
        Ok(Self { included })
    }

    #[inline]
    pub fn is_included(&self, col_idx: usize) -> bool {
        self.included.get(col_idx).copied().unwrap_or(false)
    }
}

/// Reconstructs an Arrow [`ArrowSchema`] from `(schema, tree)` under an optional
/// [`NestedProjection`].
pub fn goose_nested_to_arrow_schema(
    schema: &GooseSchema,
    tree: &NestedTree,
    projection: Option<&NestedProjection>,
) -> Result<ArrowSchema, IoError> {
    fn build_field(
        idx: usize,
        schema: &GooseSchema,
        tree: &NestedTree,
        projection: Option<&NestedProjection>,
    ) -> Result<ArrowField, IoError> {
        let gf = &schema.fields[idx];
        let dt = match &gf.logical_type {
            GooseLogicalType::Struct => {
                let mut children = Vec::new();
                for c in tree.children(idx) {
                    if projection.is_none_or(|p| p.is_included(c)) {
                        children.push(Arc::new(build_field(c, schema, tree, projection)?));
                    }
                }
                ArrowDataType::Struct(ArrowFields::from(children))
            }
            GooseLogicalType::List => {
                let child = tree.children(idx)[0];
                let item = Arc::new(build_field(child, schema, tree, projection)?);
                if gf
                    .metadata
                    .get(META_LARGE_LIST)
                    .is_some_and(|v| v == "true")
                {
                    ArrowDataType::LargeList(item)
                } else {
                    ArrowDataType::List(item)
                }
            }
            GooseLogicalType::Map => {
                let kids = tree.children(idx);
                let key = Arc::new(build_field(kids[0], schema, tree, projection)?);
                let val = Arc::new(build_field(kids[1], schema, tree, projection)?);
                let entries_name = gf
                    .metadata
                    .get(META_MAP_ENTRIES_NAME)
                    .map_or("entries", String::as_str);
                let sorted = gf
                    .metadata
                    .get(META_MAP_KEYS_SORTED)
                    .is_some_and(|v| v == "true");
                let entries = Arc::new(ArrowField::new(
                    entries_name,
                    ArrowDataType::Struct(ArrowFields::from(vec![key, val])),
                    false,
                ));
                ArrowDataType::Map(entries, sorted)
            }
            _ => goose_leaf_to_arrow_type(gf)?,
        };
        Ok(ArrowField::new(&gf.name, dt, gf.nullable))
    }

    let mut out = Vec::new();
    for &root in tree.roots() {
        if projection.is_none_or(|p| p.is_included(root)) {
            out.push(Arc::new(build_field(root, schema, tree, projection)?));
        }
    }
    Ok(ArrowSchema::new(out))
}

pub(crate) fn arrow_nulls_to_bitmap(nulls: Option<&NullBuffer>) -> Option<Bitmap> {
    let nb = nulls.filter(|n| n.null_count() > 0)?;
    let len = nb.len();
    let mut bm = MutableBitmap::new_all_set(len);
    for i in 0..len {
        if nb.is_null(i) {
            bm.unset(i);
        }
    }
    Some(bm.freeze())
}

pub(crate) fn bitmap_to_arrow_nulls(bm: Option<&Bitmap>) -> Option<NullBuffer> {
    let bm = bm.filter(|b| !b.all_set())?;
    let mut bits = Vec::with_capacity(bm.len());
    for i in 0..bm.len() {
        bits.push(bm.is_set(i));
    }
    Some(NullBuffer::new(BooleanBuffer::from(bits)))
}
