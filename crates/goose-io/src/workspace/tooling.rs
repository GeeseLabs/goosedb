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

use std::collections::BTreeSet;
use std::fmt;

#[cfg(feature = "workspace-schema")]
use schemars::Schema;
#[cfg(feature = "workspace-schema")]
use schemars::SchemaGenerator;
#[cfg(feature = "workspace-schema")]
use schemars::json_schema;
use serde_json::Value;
use serde_json::json;

#[cfg(feature = "workspace-schema")]
use super::SampleDataset;
#[cfg(feature = "workspace-schema")]
use super::TableFormatSpec;
use super::WorkspaceSpec;

impl WorkspaceSpec {
    /// Include profile credentials in the redaction, even before profile selection.
    pub fn redacted(&self) -> Self {
        let mut value = json!(self);
        redact_auth(&mut value);
        if let Some(profiles) = value.get_mut("profiles").and_then(Value::as_object_mut) {
            for profile in profiles.values_mut() {
                redact_auth(profile);
            }
        }
        serde_json::from_value(value).expect("redaction preserves the workspace shape")
    }

    /// Hash the complete configuration, including literal values. File and
    /// environment references are hashed by name without resolving them.
    pub fn canonical_digest(&self) -> String {
        let mut value = json!(self);
        value.sort_all_objects();
        blake3::hash(&serde_json::to_vec(&value).expect("JSON value"))
            .to_hex()
            .to_string()
    }
}

fn redact_auth(section: &mut Value) {
    if let Some(entries) = section.get_mut("auth").and_then(Value::as_object_mut) {
        for fields in entries.values_mut().filter_map(Value::as_object_mut) {
            for literal in fields.values_mut().filter_map(|v| v.get_mut("literal")) {
                *literal = Value::String("***".into());
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeKind {
    Added,
    Modified,
    Removed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub kind: ChangeKind,
    pub section: &'static str,
    pub name: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WorkspaceDiff {
    pub changes: Vec<Change>,
}

impl fmt::Display for WorkspaceDiff {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for change in &self.changes {
            let prefix = match change.kind {
                ChangeKind::Added => '+',
                ChangeKind::Modified => '~',
                ChangeKind::Removed => '-',
            };
            writeln!(
                f,
                "{prefix} {}.{}",
                change.section,
                change.name.escape_default()
            )?;
        }
        Ok(())
    }
}

/// Compare actual values, but never expose them in the change list.
pub fn diff(old: &WorkspaceSpec, new: &WorkspaceSpec) -> WorkspaceDiff {
    let (old_val, new_val) = (json!(old), json!(new));
    let mut changes = Vec::new();
    let include_len = old.include.len().max(new.include.len());
    for idx in 0..include_len {
        let kind = match (old.include.get(idx), new.include.get(idx)) {
            (None, Some(_)) => ChangeKind::Added,
            (Some(_), None) => ChangeKind::Removed,
            (Some(a), Some(b)) if a != b => ChangeKind::Modified,
            _ => continue,
        };
        changes.push(Change {
            kind,
            section: "include",
            name: idx.to_string(),
        });
    }
    for section in [
        "defaults", "limits", "auth", "catalogs", "tables", "views", "profiles",
    ] {
        let keys = [&old_val[section], &new_val[section]]
            .into_iter()
            .filter_map(Value::as_object)
            .flat_map(|map| map.keys())
            .collect::<BTreeSet<_>>();
        for name in keys {
            let kind = match (old_val[section].get(name), new_val[section].get(name)) {
                (None, Some(_)) => ChangeKind::Added,
                (Some(_), None) => ChangeKind::Removed,
                (Some(a), Some(b)) if a != b => ChangeKind::Modified,
                _ => continue,
            };
            changes.push(Change {
                kind,
                section,
                name: name.clone(),
            });
        }
    }
    WorkspaceDiff { changes }
}

#[cfg(feature = "workspace-schema")]
pub(super) fn dataset_schema(_: &mut SchemaGenerator) -> Schema {
    json_schema!({"type":"string","enum":SampleDataset::ALL})
}

#[cfg(feature = "workspace-schema")]
pub(super) fn format_schema(generator: &mut SchemaGenerator) -> Schema {
    json_schema!({"anyOf":[generator.subschema_for::<TableFormatSpec>(),{"enum":["auto","parquet","csv","tsv","jsonl","avro","iceberg","goose"]}]})
}

#[cfg(feature = "workspace-schema")]
pub(super) fn byte_size_schema(_: &mut SchemaGenerator) -> Schema {
    json_schema!({"anyOf":[{"type":"integer","minimum":1,"maximum":u64::MAX},{"type":"string","pattern":r"^\s*[0-9]+(?:\.[0-9]+)?\s*(?:[bB]|[kKmMgGtTpPeE](?:[iI]?[bB])?)?\s*$"},{"type":"null"}]})
}

#[cfg(feature = "workspace-schema")]
pub(super) fn duration_ms_schema(_: &mut SchemaGenerator) -> Schema {
    json_schema!({"anyOf":[{"type":"string","pattern":r"^\s*[0-9]+\s*(?:[mM][sS]|[mM][sS][eE][cC][sS]?|[sS]|[sS][eE][cC][sS]?|[mM]|[mM][iI][nN][sS]?|[hH]|[hH][rR][sS]?|[dD]|[dD][aA][yY][sS]?)\s*$"},{"type":"null"}]})
}

/// Derive the editor schema from the wire types. Profile entries use the same
/// properties with no required fields because the base supplies missing fields.
#[cfg(feature = "workspace-schema")]
pub fn json_schema() -> Value {
    let mut schema = schemars::schema_for!(WorkspaceSpec).to_value();
    let defs = &mut schema["$defs"];
    // Each inferred variant needs a disjoint URI pattern for oneOf.
    if let Some(variants) = defs["CatalogSpec"]["oneOf"].as_array_mut() {
        let mut inferred = Vec::new();
        for variant in variants.iter() {
            let pattern = match variant["properties"]["type"]["const"].as_str() {
                Some("directory") => r"^(?!.*\.goose$)(?!.*[^/]\.[^/]*$)[^:]+$",
                _ => continue,
            };
            let mut implicit = variant.clone();
            implicit["required"] = json!(["uri"]);
            implicit["properties"]["type"] = json!(false);
            implicit["properties"]["uri"]["pattern"] = json!(pattern);
            inferred.push(implicit);
        }
        variants.extend(inferred);
    }
    for (section, ty) in [
        ("auth", "AuthSpec"),
        ("catalogs", "CatalogSpec"),
        ("tables", "TableSpec"),
        ("views", "ViewSpec"),
    ] {
        let mut variants = defs[ty]["oneOf"]
            .as_array()
            .cloned()
            .unwrap_or_else(|| vec![defs[ty].clone()]);
        for variant in &mut variants {
            if let Some(obj) = variant.as_object_mut() {
                obj.remove("required");
            }
        }
        variants.push(json!({"type":"null"}));
        variants.push(json!({"const":{"remove":true}}));
        let entries = &mut defs["ProfileOverlay"]["properties"][section];
        entries["additionalProperties"] = json!({"anyOf":variants});
        entries["propertyNames"] = json!({"pattern":r"\S"});
    }
    for section in ["auth", "catalogs", "tables", "views", "profiles"] {
        schema["properties"][section]["propertyNames"] = json!({"pattern":r"\S"});
    }
    schema
}
