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

use std::collections::BTreeMap;

use goose_ir::Schema;

/// Built-in metadata table functions exposed by a sample dataset provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SampleCatalogKind {
    SampleDatasets,
    SampleQueries { dataset: Option<String> },
}

/// Structured specification of a SQL table-function or snapshot scan handed from
/// the SQL binder to a [`crate::SchemaProvider`], keeping transport URI encoding
/// outside the SQL binder.
#[derive(Debug, Clone, PartialEq)]
pub enum TableFunctionSpec {
    Range {
        inclusive: bool,
        start: i64,
        stop: i64,
        step: i64,
        unit: Option<String>,
    },
    Sample {
        dataset: String,
        table: String,
        scale_factor: Option<f64>,
        seed: Option<u64>,
    },
    SampleCatalog(SampleCatalogKind),
    IcebergSnapshot {
        table: String,
        snapshot_id: Option<i64>,
        timestamp_ms: Option<i64>,
    },
    IcebergMetadata {
        table: String,
        metadata_table: String,
    },
    IcebergDiff {
        location: String,
        from_snapshot_id: Option<i64>,
        to_snapshot_id: Option<i64>,
    },
    File {
        format: String,
        location: String,
        snapshot_id: Option<i64>,
        timestamp_ms: Option<i64>,
        options: Vec<(String, String)>,
    },
    CustomFormat {
        driver: String,
        location: String,
        options: BTreeMap<String, String>,
    },
}

/// Canonical scan key and visible/full schemas returned by [`crate::SchemaProvider`]
/// when resolving a table function or fallback catalog source.
#[derive(Debug, Clone)]
pub struct ResolvedTableSource {
    pub table_name: String,
    pub schema: Schema,
    pub scan_schema: Schema,
}

impl ResolvedTableSource {
    pub fn new(table_name: impl Into<String>, schema: Schema) -> Self {
        let scan_schema = schema.clone();
        Self {
            table_name: table_name.into(),
            schema,
            scan_schema,
        }
    }

    pub fn with_scan_schema(mut self, scan_schema: Schema) -> Self {
        self.scan_schema = scan_schema;
        self
    }
}
