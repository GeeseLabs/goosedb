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
use std::collections::HashMap;
use std::sync::Arc;

use goose_io::BuiltinFileFormat;
use goose_io::IcebergTableSource;
use goose_io::TableSource;

use super::SessionContext;
use crate::error::DataFrameError;

const MAX_ADHOC_SOURCES: usize = 64;

pub(in crate::context) fn cache_adhoc_source(
    cache: &mut HashMap<String, Arc<dyn TableSource>>,
    name: &str,
    source: Arc<dyn TableSource>,
) -> Arc<dyn TableSource> {
    if cache.len() >= MAX_ADHOC_SOURCES && !cache.contains_key(name) {
        cache.clear();
    }
    Arc::clone(cache.entry(name.to_owned()).or_insert(source))
}

impl SessionContext {
    fn open_stdin(
        &self,
        name: &str,
        format: Option<goose_io::TextFormat>,
        options: goose_io::TextScanOptions,
    ) -> exn::Result<Arc<dyn TableSource>, goose_io::IoError> {
        if self
            .runtime
            .workspace_posture()
            .is_some_and(|p| *p != goose_io::workspace::TrustPosture::TrustedHost)
        {
            exn::bail!(goose_io::IoError::access_denied(
                "Untrusted workspaces cannot use stdin"
            ));
        }
        let buffer = self.stdin_buffer.as_deref().ok_or_else(|| {
            goose_io::IoError::invalid_sql(
                "Stdin data input is available to local SQL commands and scripts",
            )
        })?;
        Ok(Arc::new(
            goose_io::TextTableSource::open_stdin_with_options(
                name,
                buffer,
                self.config.memory_limit_bytes,
                format,
                options,
            )?,
        ))
    }

    /// Inspects an ad-hoc local path, glob, or cloud URI via `open_any_location` without
    /// mutating the registered catalog or ad-hoc source cache (used by zero-catalog `DESCRIBE`).
    pub fn inspect_adhoc_location(
        &self,
        name: &str,
    ) -> exn::Result<Option<Arc<dyn TableSource>>, goose_io::IoError> {
        let _context = self.enter_context();
        if super::is_information_schema_table(name) {
            return Ok(None);
        }
        let is_scan_fn = name.starts_with("goose_scan://");
        if !is_scan_fn {
            if let Some(source) = self.mounted_table(name)? {
                return Ok(Some(source));
            }
            if !goose_io::looks_like_data_location_with_registry(name, &self.format_registry) {
                return Ok(None);
            }
        }
        let arc: Arc<dyn TableSource> = if is_scan_fn {
            self.open_goose_scan_uri(name)?
        } else if goose_io::is_stdin_location(name) {
            self.open_stdin(name, None, Default::default())?
        } else {
            if self
                .catalog_filter
                .as_ref()
                .is_some_and(|filter| !filter(name, None, Some(name), true))
            {
                exn::bail!(goose_io::IoError::access_denied("Table access denied"));
            }
            self.open_data_location(name, name)?
        };
        Ok(Some(arc))
    }

    fn open_data_location(
        &self,
        name: &str,
        location: &str,
    ) -> exn::Result<Arc<dyn TableSource>, goose_io::IoError> {
        let _context = self.enter_context();
        let location = location.trim();
        if goose_io::is_stdin_location(location) {
            exn::bail!(goose_io::IoError::invalid_sql(
                "Path reads do not accept stdin"
            ));
        }
        self.location_policy().check_read_path(location)?;
        goose_io::open_any_location_with_registry(
            name,
            location,
            self.credentials_for_location(location)?,
            &self.format_registry,
        )
    }

    fn open_data_format(
        &self,
        name: &str,
        format: &str,
        location: &str,
        options: &BTreeMap<String, String>,
    ) -> exn::Result<Arc<dyn TableSource>, goose_io::IoError> {
        let _context = self.enter_context();
        let location = location.trim();
        self.location_policy().check_read_path(location)?;
        goose_io::open_with_format(
            name,
            location,
            format,
            options,
            self.credentials_for_location(location)?,
            &self.format_registry,
        )
    }

    /// Registers an auto-detected location without assigning storage ownership to the catalog.
    pub fn register_location(
        &mut self,
        name: impl Into<String>,
        location: &str,
    ) -> exn::Result<(), DataFrameError> {
        let name = name.into();
        let source = self
            .open_data_location(&name, location)
            .map_err(DataFrameError::from_io)?;
        self.register_table(name, source);
        Ok(())
    }

    pub fn register_format(
        &mut self,
        name: impl Into<String>,
        format: &str,
        location: &str,
    ) -> exn::Result<(), DataFrameError> {
        self.register_format_with_options(name, format, location, &BTreeMap::new())
    }

    pub fn register_format_with_options(
        &mut self,
        name: impl Into<String>,
        format: &str,
        location: &str,
        options: &BTreeMap<String, String>,
    ) -> exn::Result<(), DataFrameError> {
        let name = name.into();
        let source = self
            .open_data_format(&name, format, location, options)
            .map_err(DataFrameError::from_io)?;
        self.register_table(name, source);
        Ok(())
    }

    pub(super) fn resolve_adhoc_uri_source_checked(
        &self,
        name: &str,
    ) -> exn::Result<Option<Arc<dyn TableSource>>, goose_io::IoError> {
        let always_refresh = name.starts_with("goose_scan://iceberg_metadata?")
            || ((name.starts_with("goose_scan://iceberg_snapshot?")
                || name.starts_with("goose_scan://iceberg?"))
                && (name.contains("&branch=") || name.contains("&tag=")));
        if !always_refresh {
            let cached = self.adhoc_sources.read().get(name).cloned();
            if let Some(src) = cached
                && self.mounted_source_current(name, &src)?
            {
                return Ok(Some(src));
            }
        }
        let Some(arc) = self.inspect_adhoc_location(name)? else {
            return Ok(None);
        };
        let mut guard = self.adhoc_sources.write();
        if always_refresh {
            if guard.len() >= MAX_ADHOC_SOURCES && !guard.contains_key(name) {
                guard.clear();
            }
            guard.insert(name.to_owned(), Arc::clone(&arc));
            return Ok(Some(arc));
        }
        let source = cache_adhoc_source(&mut guard, name, arc);
        drop(guard);
        // A table opened in this statement is at its committed snapshot.
        self.mark_mounted_checked(name);
        Ok(Some(source))
    }

    pub(super) fn resolve_adhoc_uri_source(&self, name: &str) -> Option<Arc<dyn TableSource>> {
        self.resolve_adhoc_uri_source_checked(name).ok().flatten()
    }

    /// Clears cached ad-hoc URI/table-function sources so subsequent scans observe freshly
    /// committed files or Iceberg snapshots.
    pub fn clear_adhoc_sources(&self) {
        self.adhoc_sources.write().clear();
    }

    /// Starts a statement. The first use of a cached mounted catalog table in each statement
    /// rereads that table's catalog pointer, so the statement binds and runs against the
    /// latest commit even when another writer advanced, evolved or dropped the table.
    pub fn begin_statement(&self) {
        self.statement_epoch
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }

    fn mark_mounted_checked(&self, name: &str) {
        let epoch = self
            .statement_epoch
            .load(std::sync::atomic::Ordering::Acquire);
        let mut checked = self.adhoc_checked.lock();
        if checked.len() >= 2 * MAX_ADHOC_SOURCES && !checked.contains_key(name) {
            let cached = self.adhoc_sources.read();
            checked.retain(|key, _| cached.contains_key(key));
        }
        checked.insert(name.to_owned(), epoch);
    }

    /// Whether `cached`, the reader of `name`, may serve the current statement. The reader
    /// of a mounted Iceberg catalog table qualifies while the table's catalog pointer still
    /// names the metadata it was opened from; otherwise it is evicted. One read of the
    /// pointer per statement decides: table metadata is never listed, so a metadata file no
    /// commit published is never picked up. A name that is both a table and a view fails
    /// closed. Other sources always qualify.
    fn mounted_source_current(
        &self,
        name: &str,
        cached: &Arc<dyn TableSource>,
    ) -> exn::Result<bool, goose_io::IoError> {
        let Some((mount, namespace, table)) = self.runtime.name_parts(name) else {
            return Ok(true);
        };
        if mount.kind != goose_io::mounts::MountKind::Iceberg {
            return Ok(true);
        }
        let epoch = self
            .statement_epoch
            .load(std::sync::atomic::Ordering::Acquire);
        if self.adhoc_checked.lock().get(name) == Some(&epoch) {
            return Ok(true);
        }
        let _context = self.enter_context();
        let opened = cached
            .as_any()
            .downcast_ref::<IcebergTableSource>()
            .and_then(IcebergTableSource::metadata_location);
        let catalog = goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
            &mount.source,
            self.mount_credentials(mount, &mount.source)?,
        )?;
        let id = super::runtime::directory_table_id(namespace, table);
        let committed = catalog.load_table(&id.namespace, &id.name)?;
        let current = matches!(
            (opened, &committed),
            (Some(opened), Some(loaded))
                if goose_io::same_storage_location(opened, &loaded.pointer.metadata_location)
        );
        if current {
            self.mark_mounted_checked(name);
        } else {
            let mut guard = self.adhoc_sources.write();
            if guard.get(name).is_some_and(|src| Arc::ptr_eq(src, cached)) {
                guard.remove(name);
            }
        }
        Ok(current)
    }

    /// Returns the canonical `goose_scan://` source key used to cache and execute a
    /// structured SQL table function inside this session.
    pub fn table_function_source_key(
        spec: &goose_sql::TableFunctionSpec,
    ) -> exn::Result<String, goose_io::IoError> {
        encode_table_function_uri(spec)
    }

    /// Returns the registered catalog merged with any ad-hoc URI table sources opened during
    /// SQL binding (e.g. `SELECT * FROM 's3://bucket/file.parquet'`).
    pub fn effective_catalog(&self) -> HashMap<String, Arc<dyn TableSource>> {
        let mut merged = self.registered_catalog();
        let adhoc = self.adhoc_sources.read();
        for (k, v) in adhoc.iter() {
            merged.entry(k.clone()).or_insert_with(|| Arc::clone(v));
        }
        merged
    }
}

fn encode_sql_scan_param(raw: &str) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' | b':' => {
                out.push(b as char);
            }
            _ => {
                write!(out, "%{b:02X}").expect("writing to a string cannot fail");
            }
        }
    }
    out
}

pub(super) fn encode_table_function_uri(
    spec: &goose_sql::TableFunctionSpec,
) -> exn::Result<String, goose_io::IoError> {
    use std::fmt::Write;

    use goose_sql::SampleCatalogKind;
    use goose_sql::TableFunctionSpec;

    match spec {
        TableFunctionSpec::Range {
            inclusive,
            start,
            stop,
            step,
            unit,
        } => {
            let kind = if *inclusive {
                "generate_series"
            } else {
                "range"
            };
            let mut uri = format!("goose_scan://{kind}?start={start}&stop={stop}&step={step}");
            if let Some(unit) = unit {
                uri.push_str("&unit=");
                uri.push_str(unit);
            }
            Ok(uri)
        }
        TableFunctionSpec::Sample {
            dataset,
            table,
            scale_factor,
            seed,
        } => {
            let mut uri = format!("goose_scan://sample?dataset={dataset}&table={table}");
            if let Some(sf) = scale_factor {
                write!(uri, "&sf={sf}").expect("writing to a string cannot fail");
            }
            if let Some(seed) = seed {
                write!(uri, "&seed={seed}").expect("writing to a string cannot fail");
            }
            Ok(uri)
        }
        TableFunctionSpec::SampleCatalog(kind) => Ok(match kind {
            SampleCatalogKind::SampleDatasets => "goose_scan://sample_datasets?".to_owned(),
            SampleCatalogKind::SampleQueries { dataset: None } => {
                "goose_scan://sample_queries?".to_owned()
            }
            SampleCatalogKind::SampleQueries {
                dataset: Some(dataset),
            } => format!("goose_scan://sample_queries?dataset={dataset}"),
        }),
        TableFunctionSpec::IcebergSnapshot { table, time_travel } => {
            let mut out = format!(
                "goose_scan://iceberg_snapshot?uri={}",
                encode_sql_scan_param(table)
            );
            match time_travel {
                goose_sql::TimeTravel::SnapshotId(id) => {
                    write!(out, "&snapshot_id={id}").expect("writing to a string cannot fail");
                }
                goose_sql::TimeTravel::TimestampMs(ts) => {
                    write!(out, "&as_of_timestamp_ms={ts}")
                        .expect("writing to a string cannot fail");
                }
                goose_sql::TimeTravel::Branch(branch) => {
                    write!(out, "&branch={}", encode_sql_scan_param(branch))
                        .expect("writing to a string cannot fail");
                }
                goose_sql::TimeTravel::Tag(tag) => {
                    write!(out, "&tag={}", encode_sql_scan_param(tag))
                        .expect("writing to a string cannot fail");
                }
            }
            Ok(out)
        }
        TableFunctionSpec::IcebergMetadata {
            table,
            metadata_table,
        } => Ok(format!(
            "goose_scan://iceberg_metadata?uri={}&metadata_table={}",
            encode_sql_scan_param(table),
            encode_sql_scan_param(metadata_table.as_str()),
        )),
        TableFunctionSpec::IcebergDiff {
            location,
            from_snapshot_id,
            to_snapshot_id,
        } => {
            let mut out = format!(
                "goose_scan://iceberg_diff?uri={}",
                encode_sql_scan_param(location)
            );
            if let Some(id) = from_snapshot_id {
                write!(out, "&from_snapshot_id={id}").expect("writing to a string cannot fail");
            }
            if let Some(id) = to_snapshot_id {
                write!(out, "&to_snapshot_id={id}").expect("writing to a string cannot fail");
            }
            Ok(out)
        }
        TableFunctionSpec::File {
            format,
            location,
            time_travel,
            options,
        } => {
            let mut out = format!(
                "goose_scan://{format}?uri={}",
                encode_sql_scan_param(location)
            );
            match time_travel {
                Some(goose_sql::TimeTravel::SnapshotId(id)) => {
                    write!(out, "&snapshot_id={id}").expect("writing to a string cannot fail");
                }
                Some(goose_sql::TimeTravel::TimestampMs(ts)) => {
                    write!(out, "&as_of_timestamp_ms={ts}")
                        .expect("writing to a string cannot fail");
                }
                Some(goose_sql::TimeTravel::Branch(branch)) => {
                    write!(out, "&branch={}", encode_sql_scan_param(branch))
                        .expect("writing to a string cannot fail");
                }
                Some(goose_sql::TimeTravel::Tag(tag)) => {
                    write!(out, "&tag={}", encode_sql_scan_param(tag))
                        .expect("writing to a string cannot fail");
                }
                None => {}
            }
            for (key, value) in options {
                write!(out, "&{key}={}", encode_sql_scan_param(value))
                    .expect("writing to a string cannot fail");
            }
            Ok(out)
        }
        TableFunctionSpec::CustomFormat {
            driver,
            location,
            options,
        } => {
            if options.contains_key("uri") || options.contains_key("") {
                exn::bail!(goose_io::IoError::invalid_sql(
                    "Invalid custom scan option name"
                ));
            }
            let mut out = format!(
                "goose_scan://{driver}?uri={}",
                encode_sql_scan_param(location)
            );
            for (name, value) in options {
                write!(
                    out,
                    "&{}={}",
                    encode_sql_scan_param(name),
                    encode_sql_scan_param(value)
                )
                .expect("writing to a string cannot fail");
            }
            Ok(out)
        }
    }
}

pub(crate) fn scan_uri_key(
    format: &str,
    location: &str,
    options: &BTreeMap<String, String>,
) -> exn::Result<String, goose_io::IoError> {
    if location.trim().is_empty() || options.keys().any(|key| key.is_empty()) {
        exn::bail!(goose_io::IoError::invalid_sql(
            "Scan location and option keys must not be empty"
        ));
    }
    if options.contains_key("uri") {
        exn::bail!(goose_io::IoError::invalid_sql(
            "The uri scan option is reserved"
        ));
    }
    let mut uri = format!("goose_scan://{format}?uri=");
    push_scan_param(&mut uri, location.trim());
    for (key, value) in options {
        uri.push('&');
        push_scan_param(&mut uri, key);
        uri.push('=');
        push_scan_param(&mut uri, value);
    }
    Ok(uri)
}

fn push_scan_param(out: &mut String, value: &str) {
    use std::fmt::Write;
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            write!(out, "%{byte:02X}").expect("writing a string succeeds");
        }
    }
}

fn parse_custom_scan_query(
    query: &str,
) -> exn::Result<(String, BTreeMap<String, String>), goose_io::IoError> {
    let mut options = BTreeMap::new();
    for pair in query.split('&') {
        let (key, value) = pair
            .split_once('=')
            .ok_or_else(|| goose_io::IoError::invalid_sql("Invalid custom scan option"))?;
        let key = percent_decode_scan_param(key)?;
        if key.is_empty()
            || options
                .insert(key, percent_decode_scan_param(value)?)
                .is_some()
        {
            exn::bail!(goose_io::IoError::invalid_sql(
                "Empty or duplicate custom scan option"
            ));
        }
    }
    let location = options
        .remove("uri")
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| goose_io::IoError::invalid_sql("Missing location for custom scan"))?;
    Ok((location, options))
}

fn percent_decode_scan_param(raw: &str) -> exn::Result<String, goose_io::IoError> {
    goose_io::percent::decode_strict(raw, &[]).map_err(|error| {
        let message = match error {
            goose_io::percent::PercentDecodeError::InvalidUtf8 => "Scan parameter is not UTF-8",
            _ => "Invalid percent escape in scan parameter",
        };
        exn::Exn::new(goose_io::IoError::invalid_sql(message))
    })
}

struct ScanUriOptions {
    uri: String,
    table: Option<String>,
    metadata_table: Option<String>,
    snapshot_id: Option<i64>,
    as_of_timestamp_ms: Option<i64>,
    branch: Option<String>,
    tag: Option<String>,
    from_snapshot_id: Option<i64>,
    to_snapshot_id: Option<i64>,
    text_options: goose_io::TextScanOptions,
}

fn parse_scan_uri_options(
    kind: &str,
    query: &str,
    canonical_name: &str,
) -> exn::Result<ScanUriOptions, goose_io::IoError> {
    let mut uri: Option<String> = None;
    let mut table = None;
    let mut metadata_table = None;
    let mut snapshot_id: Option<i64> = None;
    let mut as_of_timestamp_ms: Option<i64> = None;
    let mut branch: Option<String> = None;
    let mut tag: Option<String> = None;
    let mut from_snapshot_id: Option<i64> = None;
    let mut to_snapshot_id: Option<i64> = None;
    let mut text_options = goose_io::TextScanOptions::default();

    for pair in query.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        match k {
            "uri" => uri = Some(percent_decode_scan_param(v)?),
            "table" if kind == "goose" => table = Some(percent_decode_scan_param(v)?),
            "metadata_table" if kind == "iceberg_metadata" => {
                metadata_table = Some(percent_decode_scan_param(v)?);
            }
            "snapshot_id" => {
                snapshot_id = Some(v.parse::<i64>().map_err(|e| {
                    goose_io::IoError::invalid_sql(format!(
                        "Invalid Iceberg snapshot_id '{v}': {e}"
                    ))
                })?);
            }
            "as_of_timestamp_ms" if matches!(kind, "iceberg" | "iceberg_snapshot") => {
                as_of_timestamp_ms = Some(v.parse::<i64>().map_err(|e| {
                    goose_io::IoError::invalid_sql(format!(
                        "Invalid Iceberg as_of_timestamp_ms '{v}': {e}"
                    ))
                })?);
            }
            "branch" if matches!(kind, "iceberg" | "iceberg_snapshot") => {
                let decoded = percent_decode_scan_param(v)?;
                if decoded.trim().is_empty() {
                    exn::bail!(goose_io::IoError::invalid_sql(
                        "Iceberg branch selector must be non-empty"
                    ));
                }
                branch = Some(decoded);
            }
            "tag" if matches!(kind, "iceberg" | "iceberg_snapshot") => {
                let decoded = percent_decode_scan_param(v)?;
                if decoded.trim().is_empty() {
                    exn::bail!(goose_io::IoError::invalid_sql(
                        "Iceberg tag selector must be non-empty"
                    ));
                }
                tag = Some(decoded);
            }
            "from_snapshot_id" if kind == "iceberg_diff" => {
                from_snapshot_id = Some(v.parse::<i64>().map_err(|e| {
                    goose_io::IoError::invalid_sql(format!(
                        "Invalid Iceberg from_snapshot_id '{v}': {e}"
                    ))
                })?);
            }
            "to_snapshot_id" if kind == "iceberg_diff" => {
                to_snapshot_id = Some(v.parse::<i64>().map_err(|e| {
                    goose_io::IoError::invalid_sql(format!(
                        "Invalid Iceberg to_snapshot_id '{v}': {e}"
                    ))
                })?);
            }
            "delimiter" | "quote" | "escape" if matches!(kind, "csv" | "tsv") => {
                let decoded = percent_decode_scan_param(v)?;
                let [byte] = decoded.as_bytes() else {
                    exn::bail!(goose_io::IoError::invalid_sql(format!(
                        "'{k}' requires a single byte"
                    )));
                };
                match k {
                    "delimiter" => text_options.delimiter = Some(*byte),
                    "escape" => text_options.escape = Some(*byte),
                    _ => text_options.quote = *byte,
                }
            }
            "filename"
                if matches!(
                    kind,
                    "parquet" | "avro" | "csv" | "tsv" | "jsonl" | "ndjson"
                ) =>
            {
                text_options.filename = v
                    .parse()
                    .map_err(|_| goose_io::IoError::invalid_sql("Invalid filename boolean"))?;
            }
            "sample_size" if matches!(kind, "csv" | "tsv") => {
                text_options.sample_size =
                    v.parse::<usize>().ok().filter(|n| *n > 0).ok_or_else(|| {
                        goose_io::IoError::invalid_sql("sample_size requires a positive integer")
                    })?;
            }
            "all_varchar" | "null_padding" if matches!(kind, "csv" | "tsv") => {
                let value = v
                    .parse()
                    .map_err(|_| goose_io::IoError::invalid_sql(format!("Invalid {k} boolean")))?;
                if k == "all_varchar" {
                    text_options.all_varchar = value;
                } else {
                    text_options.null_padding = value;
                }
            }
            "header" if matches!(kind, "csv" | "tsv") => {
                text_options.has_header = Some(
                    v.parse()
                        .map_err(|_| goose_io::IoError::invalid_sql("Invalid header boolean"))?,
                );
            }
            "ignore_errors" if matches!(kind, "csv" | "tsv" | "jsonl" | "ndjson") => {
                text_options.ignore_errors = v
                    .parse()
                    .map_err(|_| goose_io::IoError::invalid_sql("Invalid ignore_errors boolean"))?;
            }
            "nullstr" if matches!(kind, "csv" | "tsv") => text_options
                .null_strings
                .get_or_insert_with(Vec::new)
                .push(percent_decode_scan_param(v)?),
            "column_type" | "column_type_hint" if matches!(kind, "csv" | "tsv") => {
                let decoded = percent_decode_scan_param(v)?;
                let Some((col, ty_str)) = decoded.rsplit_once('=') else {
                    exn::bail!(goose_io::IoError::invalid_sql(format!(
                        "Invalid {k} scan option '{decoded}'"
                    )));
                };
                if col.is_empty() {
                    exn::bail!(goose_io::IoError::invalid_sql(format!(
                        "Empty column name in {k} scan option"
                    )));
                }
                if k == "column_type_hint" {
                    text_options.allow_unmatched_column_types = true;
                }
                text_options.column_types.insert(
                    col.to_owned(),
                    goose_io::TextScanOptions::parse_column_type(ty_str)?,
                );
            }
            "column_type_pos" if matches!(kind, "csv" | "tsv") => {
                let decoded = percent_decode_scan_param(v)?;
                text_options
                    .positional_column_types
                    .push(goose_io::TextScanOptions::parse_column_type(&decoded)?);
            }
            _ => exn::bail!(goose_io::IoError::invalid_sql(format!(
                "Unknown '{kind}' scan option '{k}'"
            ))),
        }
    }

    let selector_count = usize::from(snapshot_id.is_some())
        + usize::from(as_of_timestamp_ms.is_some())
        + usize::from(branch.is_some())
        + usize::from(tag.is_some());
    if selector_count > 1 {
        exn::bail!(goose_io::IoError::invalid_sql(
            "Cannot combine multiple Iceberg time-travel selectors (snapshot_id, as_of_timestamp_ms, branch, tag)"
        ));
    }
    let uri = uri.filter(|u| !u.is_empty()).ok_or_else(|| {
        goose_io::IoError::invalid_sql(format!("Missing uri parameter in '{canonical_name}'"))
    })?;
    Ok(ScanUriOptions {
        uri,
        table,
        metadata_table,
        snapshot_id,
        as_of_timestamp_ms,
        branch,
        tag,
        from_snapshot_id,
        to_snapshot_id,
        text_options,
    })
}

impl SessionContext {
    fn open_goose_scan_uri(
        &self,
        canonical_name: &str,
    ) -> exn::Result<Arc<dyn TableSource>, goose_io::IoError> {
        let rest = canonical_name
            .strip_prefix("goose_scan://")
            .ok_or_else(|| {
                goose_io::IoError::invalid_sql(format!("Invalid goose_scan URI '{canonical_name}'"))
            })?;
        let (kind, query) = rest.split_once('?').ok_or_else(|| {
            goose_io::IoError::invalid_sql(format!("Missing query params in '{canonical_name}'"))
        })?;
        if matches!(kind, "range" | "generate_series") {
            return Ok(Arc::new(goose_io::RangeTableSource::from_scan_query(
                canonical_name,
                kind,
                query,
            )?));
        }
        if matches!(kind, "sample" | "sample_datasets" | "sample_queries")
            && !query.split('&').any(|segment| segment.starts_with("uri="))
        {
            return open_sample_scan(canonical_name, kind, query);
        }
        if self.format_driver(kind).is_some() {
            let (location, options) = parse_custom_scan_query(query)?;
            return self.open_data_format(canonical_name, kind, &location, &options);
        }
        let params = parse_scan_uri_options(kind, query, canonical_name)?;
        let stdin = goose_io::is_stdin_location(&params.uri);
        if stdin && !matches!(kind, "csv" | "tsv" | "jsonl" | "ndjson") {
            exn::bail!(goose_io::IoError::invalid_sql(
                "Stdin only supports text scans"
            ));
        }
        if kind == "iceberg_snapshot" {
            let selector = match (
                params.snapshot_id,
                params.as_of_timestamp_ms,
                params.branch,
                params.tag,
            ) {
                (Some(id), None, None, None) => goose_io::IcebergSnapshotSelector::SnapshotId(id),
                (None, Some(ts), None, None) => goose_io::IcebergSnapshotSelector::TimestampMs(ts),
                (None, None, Some(b), None) => goose_io::IcebergSnapshotSelector::Branch(b),
                (None, None, None, Some(t)) => goose_io::IcebergSnapshotSelector::Tag(t),
                _ => {
                    exn::bail!(goose_io::IoError::invalid_sql(
                        "Missing Iceberg time-travel selector (snapshot_id, as_of_timestamp_ms, branch, or tag)"
                    ));
                }
            };
            let table = match self.registered_source(&params.uri) {
                Some(source) => {
                    self.check_registered_source_policy(&params.uri, source.as_ref())?;
                    source
                }
                None => {
                    let source = self.mounted_table(&params.uri)?.ok_or_else(|| {
                        goose_io::IoError::table_not_found(format!(
                            "Unknown table '{}'",
                            params.uri
                        ))
                    })?;
                    self.check_registered_source_policy(&params.uri, source.as_ref())?;
                    source
                }
            };
            let source = table
                .as_any()
                .downcast_ref::<IcebergTableSource>()
                .ok_or_else(|| {
                    goose_io::IoError::invalid_sql("Iceberg time travel requires an Iceberg table")
                })?;
            return Ok(Arc::new(source.at_selector(canonical_name, selector)?));
        }
        if kind == "iceberg"
            && let Some(selector) = params
                .as_of_timestamp_ms
                .map(goose_io::IcebergSnapshotSelector::TimestampMs)
                .or_else(|| params.branch.map(goose_io::IcebergSnapshotSelector::Branch))
                .or_else(|| params.tag.map(goose_io::IcebergSnapshotSelector::Tag))
        {
            self.location_policy().check_read_path(&params.uri)?;
            let credentials = self.credentials_for_location(&params.uri)?;
            return Ok(Arc::new(IcebergTableSource::open_location_at(
                canonical_name,
                &params.uri,
                selector,
                credentials,
            )?));
        }
        if kind == "iceberg_metadata" {
            let meta_name = params.metadata_table.as_deref().ok_or_else(|| {
                goose_io::IoError::invalid_sql("Missing Iceberg metadata_table parameter")
            })?;
            let meta_kind = goose_io::IcebergMetadataTable::parse(meta_name).ok_or_else(|| {
                goose_io::IoError::invalid_sql(format!(
                    "Unsupported Iceberg metadata table '{meta_name}'"
                ))
            })?;
            let table = match self.registered_source(&params.uri) {
                Some(source) => {
                    self.check_registered_source_policy(&params.uri, source.as_ref())?;
                    source
                }
                None => {
                    let source = self.mounted_table(&params.uri)?.ok_or_else(|| {
                        goose_io::IoError::table_not_found(format!(
                            "Unknown table '{}'",
                            params.uri
                        ))
                    })?;
                    self.check_registered_source_policy(&params.uri, source.as_ref())?;
                    source
                }
            };
            let source = table
                .as_any()
                .downcast_ref::<IcebergTableSource>()
                .ok_or_else(|| {
                    goose_io::IoError::invalid_sql(format!(
                        "Iceberg metadata table '{}' requires an Iceberg table",
                        meta_kind.as_str()
                    ))
                })?;
            return source.open_metadata_table(canonical_name, meta_kind);
        }
        if kind == "iceberg_diff" {
            let named = match self.registered_source(&params.uri) {
                Some(source) => Some(source),
                None => self.mounted_table(&params.uri)?,
            };
            if let Some(table) = named {
                self.check_registered_source_policy(&params.uri, table.as_ref())?;
                let source = table
                    .as_any()
                    .downcast_ref::<IcebergTableSource>()
                    .ok_or_else(|| {
                        goose_io::IoError::invalid_sql("iceberg_diff requires an Iceberg table")
                    })?;
                let meta_loc = source
                    .metadata_location()
                    .unwrap_or_else(|| source.table_location());
                let creds = goose_io::credentials::StorageCredentials::from_wire_entries(
                    source.storage_credentials_wire(),
                )?
                .with_location_policy(self.location_policy().clone());
                let creds = if creds.is_empty() {
                    self.credentials_for_location(meta_loc)?
                } else {
                    creds
                };
                return Ok(Arc::new(goose_io::IcebergDiffTableSource::open_location(
                    canonical_name,
                    meta_loc,
                    params.from_snapshot_id,
                    params.to_snapshot_id,
                    creds,
                )?));
            }
            self.location_policy().check_read_path(&params.uri)?;
            let credentials = self.credentials_for_location(&params.uri)?;
            return Ok(Arc::new(goose_io::IcebergDiffTableSource::open_location(
                canonical_name,
                &params.uri,
                params.from_snapshot_id,
                params.to_snapshot_id,
                credentials,
            )?));
        }
        let credentials = self.credentials_for_location(&params.uri)?;
        let format = BuiltinFileFormat::named(kind).ok_or_else(|| {
            goose_io::IoError::invalid_sql(format!("Unsupported goose_scan kind '{kind}'"))
        })?;
        if let BuiltinFileFormat::Text(text) = format
            && stdin
        {
            return self.open_stdin(canonical_name, text, params.text_options);
        }
        format.open(
            canonical_name,
            &params.uri,
            credentials,
            params.table.as_deref(),
            params.snapshot_id,
            params.text_options,
        )
    }
}

fn open_sample_scan(
    name: &str,
    kind: &str,
    query: &str,
) -> exn::Result<Arc<dyn TableSource>, goose_io::IoError> {
    use goose_io::IoError;
    use goose_sample::DEFAULT_SAMPLE_SEED;
    use goose_sample::SampleDataset;
    use goose_sample::SampleMetadataSource;
    use goose_sample::SampleTableSource;

    let mut args = BTreeMap::new();
    if !query.is_empty() {
        for segment in query.split('&') {
            let (key, value) = segment
                .split_once('=')
                .ok_or_else(|| IoError::invalid_sql("Invalid sample scan argument"))?;
            if args
                .insert(key, percent_decode_scan_param(value)?)
                .is_some()
            {
                exn::bail!(IoError::invalid_sql("Duplicate sample scan argument"));
            }
        }
    }
    let dataset = args
        .remove("dataset")
        .as_deref()
        .map(SampleDataset::parse)
        .transpose()?;
    let source: Arc<dyn TableSource> = match kind {
        "sample" => {
            let dataset = dataset.ok_or_else(|| IoError::invalid_sql("Missing sample dataset"))?;
            let table = args
                .remove("table")
                .ok_or_else(|| IoError::invalid_sql("Missing sample table"))?;
            let sf: f64 = args
                .remove("sf")
                .map(|sf| sf.parse())
                .transpose()
                .map_err(|_| IoError::invalid_sql("Invalid sample scale factor"))?
                .unwrap_or_else(|| dataset.default_sf());
            let seed: u64 = args
                .remove("seed")
                .map(|seed| seed.parse())
                .transpose()
                .map_err(|_| IoError::invalid_sql("Invalid sample seed"))?
                .unwrap_or(DEFAULT_SAMPLE_SEED);
            Arc::new(SampleTableSource::new(name, dataset, &table, sf, seed)?)
        }
        "sample_datasets" if dataset.is_none() => Arc::new(SampleMetadataSource::datasets(name)),
        "sample_queries" => Arc::new(SampleMetadataSource::queries(name, dataset)),
        _ => exn::bail!(IoError::invalid_sql("Unexpected sample scan arguments")),
    };
    if !args.is_empty() {
        exn::bail!(IoError::invalid_sql("Unexpected sample scan arguments"));
    }
    Ok(source)
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn scan_uri_key_for_test(
    format: &str,
    location: &str,
    options: &BTreeMap<String, String>,
) -> exn::Result<String, goose_io::IoError> {
    scan_uri_key(format, location, options)
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
impl SessionContext {
    pub fn inspect_adhoc_location_for_test(
        &self,
        name: &str,
    ) -> exn::Result<Option<Arc<dyn TableSource>>, goose_io::IoError> {
        self.inspect_adhoc_location(name)
    }
}
