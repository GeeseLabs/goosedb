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

mod table_factor;
mod table_fn;
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::fmt;

use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::next_column_id;
pub(crate) use table_fn::PreparedSeries;
pub(crate) use table_fn::SeriesTableFn;
pub use table_fn::TABLE_FUNCTIONS;
pub use table_fn::TableFunctionSignature;
pub(crate) use table_fn::series_table_function;

use crate::binder::declared_name;
use crate::error::SqlError;
use crate::syntax::ast;

/// Built-in metadata table functions exposed by a sample dataset provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SampleCatalogKind {
    SampleDatasets,
    SampleQueries { dataset: Option<String> },
}

/// Time-travel target for an Iceberg snapshot or table-function scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimeTravel {
    SnapshotId(i64),
    TimestampMs(i64),
    Branch(String),
    Tag(String),
}

/// Built-in file format recognized by table functions and `COPY FROM`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanFileFormat {
    Parquet,
    Csv,
    Tsv,
    Jsonl,
    Avro,
    Goose,
    Iceberg,
}

impl ScanFileFormat {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::Csv => "csv",
            Self::Tsv => "tsv",
            Self::Jsonl => "jsonl",
            Self::Avro => "avro",
            Self::Goose => "goose",
            Self::Iceberg => "iceberg",
        }
    }

    pub fn is_delimited(self) -> bool {
        matches!(self, Self::Csv | Self::Tsv)
    }

    pub fn parse_copy_from(name: &str) -> Option<Self> {
        match name {
            "parquet" => Some(Self::Parquet),
            "csv" => Some(Self::Csv),
            "tsv" => Some(Self::Tsv),
            "jsonl" | "ndjson" | "json" => Some(Self::Jsonl),
            "avro" => Some(Self::Avro),
            "goose" => Some(Self::Goose),
            _ => None,
        }
    }

    pub fn infer_from_location(location: &str) -> Option<Self> {
        let clean = location.trim().split(['?', '#']).next().unwrap_or(location);
        let lower = clean.to_ascii_lowercase();
        let stripped = lower
            .strip_suffix(".gz")
            .or_else(|| lower.strip_suffix(".zst"))
            .or_else(|| lower.strip_suffix(".zstd"))
            .unwrap_or(&lower);
        let (_, ext) = stripped.rsplit_once('.')?;
        Self::parse_copy_from(ext)
    }
}

impl fmt::Display for ScanFileFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Iceberg metadata table kind exposed via `iceberg_<kind>(target)` table functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IcebergMetadataTable {
    Snapshots,
    History,
    Files,
    Manifests,
    Partitions,
}

impl IcebergMetadataTable {
    pub const ALL: [Self; 5] = [
        Self::Snapshots,
        Self::History,
        Self::Files,
        Self::Manifests,
        Self::Partitions,
    ];

    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "snapshots" => Some(Self::Snapshots),
            "history" => Some(Self::History),
            "files" => Some(Self::Files),
            "manifests" => Some(Self::Manifests),
            "partitions" => Some(Self::Partitions),
            _ => None,
        }
    }

    pub fn from_table_function(name: &str) -> Option<Self> {
        match name {
            "iceberg_snapshots" => Some(Self::Snapshots),
            "iceberg_history" => Some(Self::History),
            "iceberg_files" => Some(Self::Files),
            "iceberg_manifests" => Some(Self::Manifests),
            "iceberg_partitions" => Some(Self::Partitions),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Snapshots => "snapshots",
            Self::History => "history",
            Self::Files => "files",
            Self::Manifests => "manifests",
            Self::Partitions => "partitions",
        }
    }

    pub const fn table_function_name(self) -> &'static str {
        match self {
            Self::Snapshots => "iceberg_snapshots",
            Self::History => "iceberg_history",
            Self::Files => "iceberg_files",
            Self::Manifests => "iceberg_manifests",
            Self::Partitions => "iceberg_partitions",
        }
    }

    /// Returns a hint such as `"Use iceberg_snapshots('<parent>')"` when a failed table lookup
    /// ends in `.snapshots`/`.files`/`.manifests`/`.history`/`.partitions` or contains
    /// `$snapshots`/`$files`/etc.
    pub fn lookup_hint(name: &str) -> Option<String> {
        let trimmed = name.trim();
        let unquoted = trimmed
            .strip_prefix('\'')
            .and_then(|s| s.strip_suffix('\''))
            .or_else(|| trimmed.strip_prefix('"').and_then(|s| s.strip_suffix('"')))
            .unwrap_or(trimmed);
        let (raw_parent, kind) = if let Some((parent, tail)) = unquoted.rsplit_once('$') {
            let suffix = tail
                .split(['.', '/', '"', '\''])
                .find(|seg| !seg.is_empty())?;
            (parent, Self::parse(&suffix.to_ascii_lowercase())?)
        } else if let Some((parent, suffix)) = unquoted.rsplit_once('.') {
            let clean_suffix = suffix.trim().trim_matches('"').trim_matches('\'');
            (parent, Self::parse(&clean_suffix.to_ascii_lowercase())?)
        } else {
            return None;
        };
        let parent = raw_parent.trim().trim_matches('"').trim_matches('\'');
        if parent.is_empty() {
            return None;
        }
        let escaped = parent.replace('\'', "''");
        Some(format!("Use {}('{escaped}')", kind.table_function_name()))
    }

    /// Appends [`Self::lookup_hint`] to a missing-table diagnostic message when applicable.
    pub fn attach_lookup_hint(mut message: String, name: &str) -> String {
        if let Some(hint) = Self::lookup_hint(name)
            && !message.contains(&hint)
        {
            if message.ends_with(['.', '?']) {
                message.push(' ');
            } else {
                message.push_str(". ");
            }
            message.push_str(&hint);
        }
        message
    }
}

impl fmt::Display for IcebergMetadataTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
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
        time_travel: TimeTravel,
    },
    IcebergMetadata {
        table: String,
        metadata_table: IcebergMetadataTable,
    },
    IcebergDiff {
        location: String,
        from_snapshot_id: Option<i64>,
        to_snapshot_id: Option<i64>,
    },
    File {
        format: ScanFileFormat,
        location: String,
        time_travel: Option<TimeTravel>,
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

pub(crate) fn custom_format_spec(
    driver: &str,
    location: &str,
    options: impl IntoIterator<Item = (String, String)>,
) -> exn::Result<TableFunctionSpec, SqlError> {
    let options: BTreeMap<_, _> = options.into_iter().collect();
    if options.contains_key("uri") || options.contains_key("") {
        exn::bail!(SqlError::invalid_sql("Invalid custom scan option name"));
    }
    Ok(TableFunctionSpec::CustomFormat {
        driver: driver.to_owned(),
        location: location.to_owned(),
        options,
    })
}

pub(crate) fn supports_bool_file_option(format: ScanFileFormat, key: &str) -> bool {
    match key {
        "ignore_errors" => matches!(
            format,
            ScanFileFormat::Csv | ScanFileFormat::Tsv | ScanFileFormat::Jsonl
        ),
        "header" | "all_varchar" | "null_padding" => format.is_delimited(),
        "filename" => matches!(
            format,
            ScanFileFormat::Parquet
                | ScanFileFormat::Avro
                | ScanFileFormat::Csv
                | ScanFileFormat::Tsv
                | ScanFileFormat::Jsonl
        ),
        _ => false,
    }
}

pub(crate) fn validate_single_byte_option(key: &str, raw: &str) -> exn::Result<String, SqlError> {
    let value = if raw == r"\\" {
        "\\"
    } else if key == "delimiter" && raw == r"\t" {
        "\t"
    } else {
        raw
    };
    if value.len() != 1 {
        exn::bail!(SqlError::invalid_sql(format!(
            "'{key}' requires a single-byte string"
        )));
    }
    Ok(value.to_owned())
}

pub(crate) fn validate_sample_size(count: i64) -> exn::Result<String, SqlError> {
    if count <= 0 {
        exn::bail!(SqlError::invalid_sql(
            "sample_size requires a positive integer"
        ));
    }
    Ok(count.to_string())
}

/// A column alias list may rename a prefix of the relation's columns, each to a distinct name.
pub(crate) fn validate_column_aliases(
    names: &[ast::Ident],
    available: usize,
) -> exn::Result<(), SqlError> {
    if let Some(extra) = names.get(available) {
        exn::bail!(
            SqlError::invalid_sql(format!(
                "Column alias list names {} columns, but the relation has {available}",
                names.len()
            ))
            .with_span(extra.span)
        );
    }
    let mut declared = HashSet::new();
    for alias in names {
        let name = declared_name(alias);
        if !declared.insert(name.clone()) {
            exn::bail!(
                SqlError::invalid_sql(format!("Duplicate column alias '{name}'"))
                    .with_span(alias.span)
            );
        }
    }
    Ok(())
}

pub(crate) fn rename_table_columns(
    plan: LogicalPlan,
    names: &[ast::Ident],
) -> exn::Result<LogicalPlan, SqlError> {
    if names.is_empty() {
        return Ok(plan);
    }
    let input = plan.schema();
    validate_column_aliases(names, input.len())?;
    let mut fields = input.fields;
    let mut exprs = Vec::with_capacity(fields.len());
    for (i, f) in fields.iter_mut().enumerate() {
        let expr = col_ref(f);
        if let Some(alias) = names.get(i) {
            f.name = declared_name(alias);
            f.id = next_column_id();
        }
        exprs.push(expr);
    }
    Ok(LogicalPlan::Project {
        input: Box::new(plan),
        exprs,
        schema: Schema::new(fields.into_vec()),
    })
}
