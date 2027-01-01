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

/// Typed scan options shared by built-in file table functions (`read_csv`, `read_parquet`,
/// `read_goose`, etc.) and `COPY FROM`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileScanOptions {
    /// Target table inside a multi-table `.goose` container (`read_goose(..., table => ...)`).
    pub table: Option<String>,
    /// Delimited field separator byte (for example `b','`, `b'\t'`, `b';'`).
    pub delimiter: Option<u8>,
    /// Delimited quote byte.
    pub quote: Option<u8>,
    /// Delimited escape byte.
    pub escape: Option<u8>,
    /// Whether the first line of a delimited file is a header row.
    pub header: Option<bool>,
    /// Read all delimited columns as `Utf8` without type inference.
    pub all_varchar: Option<bool>,
    /// Pad short delimited rows with `NULL`.
    pub null_padding: Option<bool>,
    /// Skip malformed rows (`csv`, `tsv`, `jsonl`).
    pub ignore_errors: Option<bool>,
    /// Append a synthetic `filename` column (`parquet`, `avro`, `csv`, `tsv`, `jsonl`).
    pub filename: Option<bool>,
    /// Number of rows sampled for schema inference (`csv`, `tsv`).
    pub sample_size: Option<u64>,
    /// Literal strings interpreted as `NULL` in delimited files.
    pub null_strings: Vec<String>,
    /// Explicit per-column type overrides (`columns => {'col': 'TYPE'}`).
    pub column_types: Vec<(String, goose_ir::DataType)>,
    /// Soft per-column type hints inferred from `INSERT INTO ... BY NAME` / `COPY FROM`.
    pub column_type_hints: Vec<(String, goose_ir::DataType)>,
    /// Positional column type hints inferred from `INSERT INTO` / `COPY FROM (HEADER false)`.
    pub column_type_positions: Vec<goose_ir::DataType>,
}

impl FileScanOptions {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    pub(crate) fn has_column_type_config(&self) -> bool {
        !self.column_types.is_empty()
            || !self.column_type_hints.is_empty()
            || !self.column_type_positions.is_empty()
    }

    pub(crate) fn set_single_byte(
        &mut self,
        format: ScanFileFormat,
        key: &str,
        raw: &str,
    ) -> exn::Result<(), SqlError> {
        if !format.is_delimited() {
            exn::bail!(SqlError::invalid_sql(format!(
                "Option '{key}' is only supported for delimited formats"
            )));
        }
        let value = if raw == r"\\" {
            "\\"
        } else if key == "delimiter" && raw == r"\t" {
            "\t"
        } else {
            raw
        };
        let [byte] = value.as_bytes() else {
            exn::bail!(SqlError::invalid_sql(format!(
                "'{key}' requires a single-byte string"
            )));
        };
        match key {
            "delimiter" => self.delimiter = Some(*byte),
            "quote" => self.quote = Some(*byte),
            "escape" => self.escape = Some(*byte),
            _ => unreachable!("checked single-byte option key"),
        }
        Ok(())
    }

    pub(crate) fn set_sample_size(
        &mut self,
        format: ScanFileFormat,
        count: i64,
    ) -> exn::Result<(), SqlError> {
        if !format.is_delimited() {
            exn::bail!(SqlError::invalid_sql(
                "Option 'sample_size' is only supported for delimited formats"
            ));
        }
        if count <= 0 {
            exn::bail!(SqlError::invalid_sql(
                "sample_size requires a positive integer"
            ));
        }
        self.sample_size = Some(count as u64);
        Ok(())
    }

    pub(crate) fn set_bool(
        &mut self,
        format: ScanFileFormat,
        key: &str,
        value: bool,
    ) -> exn::Result<(), SqlError> {
        if !supports_bool_file_option(format, key) {
            exn::bail!(SqlError::invalid_sql(format!(
                "Option '{key}' is not supported for format '{format}'"
            )));
        }
        match key {
            "header" => self.header = Some(value),
            "all_varchar" => self.all_varchar = Some(value),
            "null_padding" => self.null_padding = Some(value),
            "ignore_errors" => self.ignore_errors = Some(value),
            "filename" => self.filename = Some(value),
            _ => unreachable!("checked bool option key"),
        }
        Ok(())
    }

    pub(crate) fn apply_target_schema_hints(
        &mut self,
        format: ScanFileFormat,
        target: &Schema,
        by_position: bool,
    ) {
        if !format.is_delimited() || self.all_varchar == Some(true) || self.has_column_type_config()
        {
            return;
        }
        if by_position {
            self.column_type_positions
                .extend(target.fields.iter().map(|f| f.data_type.clone()));
        } else {
            self.column_type_hints.extend(
                target
                    .fields
                    .iter()
                    .map(|f| (f.name.clone(), f.data_type.clone())),
            );
        }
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
        options: FileScanOptions,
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

pub(crate) struct FunctionArgPolicy<'a> {
    pub(crate) require_unquoted_right_arrow: bool,
    pub(crate) allow_null_key: bool,
    pub(crate) bad_eq_lhs: &'a str,
    pub(crate) unsupported_arg: &'a str,
}

/// Unpacks a table-function call argument into `(option_name, expr)`, supporting both
/// `name => expr` / `name := expr` and `name = expr` syntax under one shared parser contract.
pub(crate) fn unpack_function_arg<'a>(
    arg: &'a ast::FunctionArg,
    policy: &FunctionArgPolicy<'_>,
) -> exn::Result<(Option<&'a str>, &'a ast::Expr), SqlError> {
    match arg {
        ast::FunctionArg::Named {
            name,
            arg: ast::FunctionArgExpr::Expr(expr),
            operator,
        } if !policy.require_unquoted_right_arrow
            || (*operator == ast::FunctionArgOperator::RightArrow
                && name.quote_style.is_none()) =>
        {
            Ok((Some(name.value.as_str()), expr))
        }
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(ast::Expr {
            kind:
                ast::ExprKind::BinaryOp {
                    left,
                    op: ast::BinaryOperator::Eq,
                    right,
                },
            ..
        })) => {
            let name = match &left.kind {
                ast::ExprKind::Identifier(id)
                    if !policy.require_unquoted_right_arrow || id.quote_style.is_none() =>
                {
                    id.value.as_str()
                }
                ast::ExprKind::Value(v)
                    if policy.allow_null_key && matches!(v.value, ast::Value::Null) =>
                {
                    "null"
                }
                _ => exn::bail!(SqlError::invalid_sql(policy.bad_eq_lhs)),
            };
            Ok((Some(name), right.as_ref()))
        }
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) => Ok((None, expr)),
        _ => exn::bail!(SqlError::invalid_sql(policy.unsupported_arg)),
    }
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
