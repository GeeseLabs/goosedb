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

use goose_iceberg_workspace as shared;
pub use goose_iceberg_workspace::Change;
pub use goose_iceberg_workspace::ChangeKind;
pub use goose_iceberg_workspace::WorkspaceDiff;
#[cfg(feature = "workspace-schema")]
use schemars::Schema;
#[cfg(feature = "workspace-schema")]
use schemars::SchemaGenerator;
#[cfg(feature = "workspace-schema")]
use schemars::json_schema;
#[cfg(feature = "workspace-schema")]
use serde_json::Value;
use serde_json::json;

#[cfg(feature = "workspace-schema")]
use crate::workspace::SampleDataset;
#[cfg(feature = "workspace-schema")]
use crate::workspace::TableFormatSpec;
use crate::workspace::WorkspaceSpec;

impl WorkspaceSpec {
    /// Include profile credentials in the redaction, even before profile selection.
    pub fn redacted(&self) -> Self {
        let mut out: Self = shared::WorkspaceSpec::from(self).redacted().into();
        out.dormant_auth = self.dormant_auth.clone();
        out.cas_catalogs = self.cas_catalogs.clone();
        out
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

/// Compare actual values, but never expose them in the change list.
pub fn diff(old: &WorkspaceSpec, new: &WorkspaceSpec) -> WorkspaceDiff {
    shared::diff(
        &shared::WorkspaceSpec::from(old),
        &shared::WorkspaceSpec::from(new),
    )
}

#[cfg(feature = "workspace-schema")]
pub(crate) fn dataset_schema(_: &mut SchemaGenerator) -> Schema {
    json_schema!({"type":"string","enum":SampleDataset::ALL})
}

#[cfg(feature = "workspace-schema")]
pub(crate) fn format_schema(generator: &mut SchemaGenerator) -> Schema {
    json_schema!({"anyOf":[generator.subschema_for::<TableFormatSpec>(),{"enum":["auto","parquet","csv","tsv","jsonl","avro","iceberg","goose"]}]})
}

#[cfg(feature = "workspace-schema")]
pub(crate) fn byte_size_schema(_: &mut SchemaGenerator) -> Schema {
    json_schema!({"anyOf":[{"type":"integer","minimum":1,"maximum":u64::MAX},{"type":"string","pattern":r"^\s*[0-9]+(?:\.[0-9]+)?\s*(?:[bB]|[kKmMgGtTpPeE](?:[iI]?[bB])?)?\s*$"},{"type":"null"}]})
}

#[cfg(feature = "workspace-schema")]
pub(crate) fn duration_ms_schema(_: &mut SchemaGenerator) -> Schema {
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
