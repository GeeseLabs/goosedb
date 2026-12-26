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

//! Resolve Iceberg's selected nested schema against the physical Arrow fields before encoding.
use std::collections::HashMap;
use std::collections::VecDeque;

use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::Schema as ArrowSchema;
use goose_ir::VariantValue;
pub use goose_parquet::variant::Child;
pub use goose_parquet::variant::Layout;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use serde_json::Value;

use crate::IoError;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::child_mapping_key;

type Names = HashMap<String, i32>;

struct FallbackNode {
    id: i32,
    children: Vec<usize>,
}

struct FallbackArena {
    nodes: Vec<FallbackNode>,
}

impl FallbackArena {
    /// Assigns 1-based breadth-first positional fallback field IDs matching Iceberg's
    /// `ParquetSchemaUtil.addFallbackIds` / `TypeUtil.assignIncreasingFreshIds`.
    fn from_arrow_schema(schema: &ArrowSchema) -> Self {
        let mut nodes = Vec::new();
        let mut queue: VecDeque<(usize, &Field)> = VecDeque::new();
        let mut next_id = 1i32;
        for field in schema.fields() {
            let idx = nodes.len();
            nodes.push(FallbackNode {
                id: next_id,
                children: Vec::new(),
            });
            next_id = next_id.saturating_add(1);
            queue.push_back((idx, field.as_ref()));
        }
        while let Some((node_idx, field)) = queue.pop_front() {
            let mut child_indices = Vec::new();
            match field.data_type() {
                DataType::Struct(children) => {
                    for child in children {
                        let idx = nodes.len();
                        nodes.push(FallbackNode {
                            id: next_id,
                            children: Vec::new(),
                        });
                        next_id = next_id.saturating_add(1);
                        child_indices.push(idx);
                        queue.push_back((idx, child.as_ref()));
                    }
                }
                DataType::List(elem)
                | DataType::LargeList(elem)
                | DataType::FixedSizeList(elem, _) => {
                    let idx = nodes.len();
                    nodes.push(FallbackNode {
                        id: next_id,
                        children: Vec::new(),
                    });
                    next_id = next_id.saturating_add(1);
                    child_indices.push(idx);
                    queue.push_back((idx, elem.as_ref()));
                }
                DataType::Map(entries, _) => {
                    if let DataType::Struct(kv) = entries.data_type() {
                        for child in kv {
                            let idx = nodes.len();
                            nodes.push(FallbackNode {
                                id: next_id,
                                children: Vec::new(),
                            });
                            next_id = next_id.saturating_add(1);
                            child_indices.push(idx);
                            queue.push_back((idx, child.as_ref()));
                        }
                    }
                }
                _ => {}
            }
            nodes[node_idx].children = child_indices;
        }
        Self { nodes }
    }
}

fn field_has_any_id(field: &Field) -> bool {
    if field.metadata().contains_key(PARQUET_FIELD_ID_META_KEY) {
        return true;
    }
    match field.data_type() {
        DataType::Struct(fields) => fields.iter().any(|f| field_has_any_id(f)),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => field_has_any_id(f),
        _ => false,
    }
}

fn schema_has_any_id(schema: &ArrowSchema) -> bool {
    schema.fields().iter().any(|f| field_has_any_id(f))
}

fn leaf_count(ty: &DataType) -> usize {
    match ty {
        DataType::Struct(fields) => fields.iter().map(|f| leaf_count(f.data_type())).sum(),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => leaf_count(f.data_type()),
        _ => 1,
    }
}

fn physical_id(
    field: &Field,
    parent: i32,
    role: &str,
    file_has_ids: bool,
    names: Option<&Names>,
    fallback_id: Option<i32>,
) -> exn::Result<Option<i32>, IoError> {
    if file_has_ids {
        return match field.metadata().get(PARQUET_FIELD_ID_META_KEY) {
            Some(id) => id
                .parse()
                .map(Some)
                .map_err(|_| IoError::data_corruption("Invalid nested Parquet field ID").into()),
            None => Ok(None),
        };
    }
    if let Some(map) = names {
        return Ok(map.get(&child_mapping_key(parent, role)).copied());
    }
    Ok(fallback_id)
}

fn member_id(ty: &Value, key: &str) -> exn::Result<i32, IoError> {
    ty[key]
        .as_i64()
        .and_then(|v| i32::try_from(v).ok())
        .ok_or_else(|| IoError::data_corruption(format!("Missing Iceberg {key}")).into())
}

/// Restrict the logical schema before resolving stable field IDs and missing defaults.
pub(crate) fn project_struct(ty: &mut Value, paths: &[&[String]]) {
    if paths.iter().any(|path| path.is_empty()) || ty["type"] != "struct" {
        return;
    }
    if let Some(members) = ty["fields"].as_array_mut() {
        members.retain_mut(|child| {
            let selected = paths
                .iter()
                .filter_map(|path| {
                    (child["name"].as_str() == Some(path[0].as_str())).then_some(&path[1..])
                })
                .collect::<Vec<_>>();
            if selected.is_empty() {
                return false;
            }
            project_struct(&mut child["type"], &selected);
            true
        });
    }
}

struct BuildContext<'a> {
    file_has_ids: bool,
    names: Option<&'a Names>,
    fallback: Option<&'a FallbackArena>,
}

#[derive(Debug)]
pub(crate) struct EvolvedField {
    pub(crate) logical: IcebergField,
    pub(crate) names: Option<std::sync::Arc<Names>>,
    pub(crate) leaf_start: usize,
}

impl EvolvedField {
    pub(crate) fn plan(
        &self,
        schema: &ArrowSchema,
        root_idx: usize,
    ) -> exn::Result<(Layout, Vec<usize>), IoError> {
        let file_has_ids = schema_has_any_id(schema);
        let fallback = (!file_has_ids && self.names.is_none())
            .then(|| FallbackArena::from_arrow_schema(schema));
        let ctx = BuildContext {
            file_has_ids,
            names: self.names.as_deref(),
            fallback: fallback.as_ref(),
        };
        let mut leaves = Vec::new();
        let layout = Self::build(
            schema.field(root_idx),
            self.logical.id,
            &self.logical.field_type,
            &ctx,
            fallback.as_ref().map(|_| root_idx),
            self.leaf_start,
            &mut leaves,
        )?;
        Ok((layout, leaves))
    }

    fn build(
        field: &Field,
        id: i32,
        ty: &Value,
        ctx: &BuildContext<'_>,
        fallback_node: Option<usize>,
        start: usize,
        leaves: &mut Vec<usize>,
    ) -> exn::Result<Layout, IoError> {
        let physical = field.data_type();
        if ty.is_string() {
            leaves.extend(start..start + leaf_count(physical));
            return Ok(Layout::Value);
        }
        let fb_children = fallback_node.and_then(|idx| {
            ctx.fallback
                .map(|arena| arena.nodes[idx].children.as_slice())
        });
        match (ty["type"].as_str(), physical) {
            (Some("struct"), DataType::Struct(fields)) => {
                let selected: Vec<IcebergField> = serde_json::from_value(ty["fields"].clone())
                    .map_err(|e| {
                        IoError::data_corruption(format!("Invalid Iceberg struct: {e}"))
                    })?;
                let mut ids = Vec::with_capacity(fields.len());
                let mut offsets = Vec::with_capacity(fields.len());
                let mut offset = start;
                for (i, child) in fields.iter().enumerate() {
                    let fb_id = fb_children
                        .and_then(|c| c.get(i).copied())
                        .and_then(|cidx| ctx.fallback.map(|arena| arena.nodes[cidx].id));
                    ids.push(physical_id(
                        child,
                        id,
                        child.name(),
                        ctx.file_has_ids,
                        ctx.names,
                        fb_id,
                    )?);
                    offsets.push(offset);
                    offset += leaf_count(child.data_type());
                }
                let mut children = Vec::with_capacity(selected.len());
                let previous = leaves.len();
                let mut retained = vec![false; fields.len()];
                for child in selected {
                    let index = fields
                        .iter()
                        .enumerate()
                        .position(|(i, _)| ids[i] == Some(child.id));
                    let choice = if let Some(index) = index {
                        retained[index] = true;
                        let child_fb = fb_children.and_then(|c| c.get(index).copied());
                        Child::Present(
                            index,
                            Self::build(
                                &fields[index],
                                child.id,
                                &child.field_type,
                                ctx,
                                child_fb,
                                offsets[index],
                                leaves,
                            )?,
                        )
                    } else {
                        if child.required && child.initial_default.is_none() {
                            exn::bail!(IoError::data_corruption(format!(
                                "Missing required Iceberg child {} (field ID {})",
                                child.name, child.id
                            )));
                        }
                        let default = child.initial_default.as_ref().unwrap_or(&Value::Null);
                        let v = child.parse_default(default)?;
                        let value = match v
                            .cast_to(&goose_ir::DataType::Variant)
                            .map_err(IoError::from)?
                        {
                            goose_ir::ScalarValue::Variant(value) => value,
                            goose_ir::ScalarValue::Null(_) => VariantValue::json_null(),
                            _ => {
                                return Err(
                                    IoError::internal("Unexpected Iceberg default type").into()
                                );
                            }
                        };
                        Child::Missing(value)
                    };
                    children.push((child.name, choice));
                }
                if leaves.len() == previous && offset > start {
                    leaves.push(start);
                }
                // Arrow returns selected siblings in physical order. Translate each
                // Iceberg child to its index in the narrowed StructArray.
                let mut next = 0;
                let positions: Vec<_> = retained
                    .into_iter()
                    .map(|included| {
                        let idx = next;
                        next += usize::from(included);
                        idx
                    })
                    .collect();
                for (_, choice) in &mut children {
                    if let Child::Present(index, _) = choice {
                        *index = positions[*index];
                    }
                }
                Ok(Layout::Struct(children))
            }
            (
                Some("list"),
                DataType::List(element)
                | DataType::LargeList(element)
                | DataType::FixedSizeList(element, _),
            ) => {
                let selected = member_id(ty, "element-id")?;
                let elem_fb = fb_children.and_then(|c| c.first().copied());
                let elem_fb_id =
                    elem_fb.and_then(|cidx| ctx.fallback.map(|arena| arena.nodes[cidx].id));
                if physical_id(
                    element,
                    id,
                    "element",
                    ctx.file_has_ids,
                    ctx.names,
                    elem_fb_id,
                )?
                .is_some_and(|v| v != selected)
                {
                    exn::bail!(IoError::data_corruption(
                        "Iceberg list element field ID mismatch"
                    ));
                }
                Ok(Layout::Element(Box::new(Self::build(
                    element,
                    selected,
                    &ty["element"],
                    ctx,
                    elem_fb,
                    start,
                    leaves,
                )?)))
            }
            (Some("map"), DataType::Map(entries, _)) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    exn::bail!(IoError::data_corruption("Invalid Iceberg map entries"))
                };
                if fields.len() != 2 {
                    exn::bail!(IoError::data_corruption("Invalid Iceberg map entries"));
                }
                let key_id = member_id(ty, "key-id")?;
                let value_id = member_id(ty, "value-id")?;
                let key_fb = fb_children.and_then(|c| c.first().copied());
                let val_fb = fb_children.and_then(|c| c.get(1).copied());
                let key_fb_id =
                    key_fb.and_then(|cidx| ctx.fallback.map(|arena| arena.nodes[cidx].id));
                let val_fb_id =
                    val_fb.and_then(|cidx| ctx.fallback.map(|arena| arena.nodes[cidx].id));
                if physical_id(
                    &fields[0],
                    id,
                    "key",
                    ctx.file_has_ids,
                    ctx.names,
                    key_fb_id,
                )?
                .is_some_and(|v| v != key_id)
                    || physical_id(
                        &fields[1],
                        id,
                        "value",
                        ctx.file_has_ids,
                        ctx.names,
                        val_fb_id,
                    )?
                    .is_some_and(|v| v != value_id)
                {
                    exn::bail!(IoError::data_corruption("Iceberg map field ID mismatch"));
                }
                let value_start = start + leaf_count(fields[0].data_type());
                leaves.extend(start..value_start);
                Ok(Layout::Element(Box::new(Self::build(
                    &fields[1],
                    value_id,
                    &ty["value"],
                    ctx,
                    val_fb,
                    value_start,
                    leaves,
                )?)))
            }
            _ => Err(IoError::data_corruption(format!(
                "Iceberg nested type does not match Parquet field {}",
                field.name()
            ))
            .into()),
        }
    }
}
