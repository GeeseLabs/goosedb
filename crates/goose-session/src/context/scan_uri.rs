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

mod codec;
mod iceberg;

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) use codec::encode_table_function_uri;
use goose_io::TableSource;
use goose_lakehouse::BuiltinFileFormat;
use goose_lakehouse::IcebergTableSource;

use crate::context::SessionContext;
use crate::error::DataFrameError;

const MAX_ADHOC_SOURCES: usize = 64;

pub(crate) fn cache_adhoc_source(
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
            .is_some_and(|p| *p != goose_lakehouse::workspace::TrustPosture::TrustedHost)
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
        if crate::context::is_builtin_metadata_table(name) {
            return Ok(None);
        }
        let is_scan_fn = name.starts_with("goose_scan://");
        if !is_scan_fn {
            if let Some(source) = self.mounted_table(name)? {
                return Ok(Some(source));
            }
            if !goose_lakehouse::looks_like_data_location_with_registry(name, &self.format_registry)
            {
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
        goose_lakehouse::open_any_location_with_registry(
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
        goose_lakehouse::open_with_format(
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

    pub(crate) fn register_format_with_options(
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

    pub(crate) fn resolve_adhoc_uri_source_checked(
        &self,
        name: &str,
    ) -> exn::Result<Option<Arc<dyn TableSource>>, goose_io::IoError> {
        let always_refresh = name.starts_with("goose_scan://iceberg_metadata?")
            || name.starts_with("goose_scan://iceberg_snapshots?")
            || name.starts_with("goose_scan://iceberg_history?")
            || name.starts_with("goose_scan://iceberg_files?")
            || name.starts_with("goose_scan://iceberg_manifests?")
            || name.starts_with("goose_scan://iceberg_partitions?")
            || ((name.starts_with("goose_scan://iceberg_snapshot?")
                || name.starts_with("goose_scan://iceberg?"))
                && (name.contains("&branch=") || name.contains("&tag=")));
        if !always_refresh {
            let cached = self.adhoc_sources.read().get(name).cloned();
            if let Some(src) = cached
                && let Some(current) = self.checked_adhoc_source(name, src)?
            {
                return Ok(Some(current));
            }
        }
        let Some(arc) = self.inspect_adhoc_location(name)? else {
            return Ok(None);
        };
        let arc = if arc.snapshot_files().is_some() {
            arc
        } else {
            self.adhoc_reader(name, arc)?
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

    pub(crate) fn resolve_adhoc_uri_source(&self, name: &str) -> Option<Arc<dyn TableSource>> {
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

    fn adhoc_reader(
        &self,
        name: &str,
        source: Arc<dyn TableSource>,
    ) -> exn::Result<Arc<dyn TableSource>, goose_io::IoError> {
        let root = if let Some(query) = name.strip_prefix("goose_scan://parquet?") {
            Some(codec::parse_scan_uri_options("parquet", query, name)?.uri)
        } else if !name.starts_with("goose_scan://")
            && self.runtime.name_parts(name).is_none()
            && goose_lakehouse::looks_like_data_location_with_registry(name, &self.format_registry)
        {
            Some(name.to_owned())
        } else {
            None
        };
        Ok(source
            .refresh_snapshot(root.as_ref().map(std::slice::from_ref))?
            .unwrap_or(source))
    }

    pub(crate) fn statement_reader(
        &self,
        name: &str,
        source: Arc<dyn TableSource>,
    ) -> exn::Result<Arc<dyn TableSource>, goose_io::IoError> {
        let name = self.resolve_registered_key(name).unwrap_or(name);
        if self.pending_tables.read().contains_key(name) {
            return Ok(source);
        }
        let epoch = self
            .statement_epoch
            .load(std::sync::atomic::Ordering::Acquire);
        if let Some((checked, reader)) = self.file_snapshots.read().get(name)
            && *checked == epoch
        {
            return Ok(reader.clone());
        }
        let fresh = source.refresh_snapshot(self.external_locations(name))?;
        if fresh.is_none() && source.snapshot_files().is_none() {
            return Ok(source);
        }
        let reader = fresh.unwrap_or(source);
        self.check_registered_source_policy(name, reader.as_ref())?;
        self.file_snapshots
            .write()
            .insert(name.to_owned(), (epoch, reader.clone()));
        Ok(reader)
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

    /// Check a cached source once per statement. A changed REST registration
    /// supplies both the new metadata pointer and its matching storage grants.
    fn checked_adhoc_source(
        &self,
        name: &str,
        cached: Arc<dyn TableSource>,
    ) -> exn::Result<Option<Arc<dyn TableSource>>, goose_io::IoError> {
        let epoch = self
            .statement_epoch
            .load(std::sync::atomic::Ordering::Acquire);
        if self.adhoc_checked.lock().get(name) == Some(&epoch) {
            return Ok(Some(cached));
        }
        let _context = self.enter_context();
        let matches = |location: &str| {
            cached
                .snapshot_metadata_location()
                .is_some_and(|old| goose_lakehouse::same_storage_location(old, location))
        };
        let current: Option<Arc<dyn TableSource>> = match self.runtime.name_parts(name) {
            Some(mounted)
                if mounted.mount.kind == goose_lakehouse::mounts::MountKind::IcebergRest =>
            {
                match self.mounted_iceberg_metadata_location(name)? {
                    Some((location, _)) if matches(&location) => Some(cached.clone()),
                    Some((location, credentials)) => Some(Arc::new(
                        IcebergTableSource::open_location(name, &location, None, credentials)?,
                    )),
                    None => None,
                }
            }
            Some(mounted) if mounted.mount.kind == goose_lakehouse::mounts::MountKind::Iceberg => {
                let mount = mounted.mount;
                let catalog =
                    goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open_for_global(
                        self.global_context(),
                        &mount.source,
                        self.mount_credentials(mount, &mount.source)?,
                    )?;
                let mut matched = None;
                for id in mounted.read_table_ids() {
                    if let Some(loaded) = catalog.load_table(&id.namespace, &id.name)? {
                        matched =
                            matches(&loaded.pointer.metadata_location).then(|| cached.clone());
                        break;
                    }
                }
                matched
            }
            _ => Some(self.adhoc_reader(name, cached.clone())?),
        };
        if current
            .as_ref()
            .is_none_or(|src| !Arc::ptr_eq(src, &cached))
        {
            let mut guard = self.adhoc_sources.write();
            if guard.get(name).is_some_and(|src| Arc::ptr_eq(src, &cached)) {
                if let Some(reader) = &current {
                    guard.insert(name.to_owned(), reader.clone());
                } else {
                    guard.remove(name);
                }
            }
        }
        if current.is_some() {
            self.mark_mounted_checked(name);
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
            return iceberg::open_sample_scan(canonical_name, kind, query);
        }
        if self.format_driver(kind).is_some() {
            let (location, options) = codec::parse_custom_scan_query(query)?;
            if self
                .catalog_filter
                .as_ref()
                .is_some_and(|filter| !filter(&location, None, Some(&location), true))
            {
                exn::bail!(goose_io::IoError::access_denied("Table access denied"));
            }
            return self.open_data_format(canonical_name, kind, &location, &options);
        }
        let params = codec::parse_scan_uri_options(kind, query, canonical_name)?;
        let stdin = goose_io::is_stdin_location(&params.uri);
        if stdin && !matches!(kind, "csv" | "tsv" | "jsonl" | "ndjson") {
            exn::bail!(goose_io::IoError::invalid_sql(
                "Stdin only supports text scans"
            ));
        }
        if kind == "iceberg_snapshot" {
            return self.open_iceberg_snapshot_scan(canonical_name, &params);
        }
        if kind == "iceberg"
            && let Some(selector) = params
                .as_of_timestamp_ms
                .map(goose_lakehouse::IcebergSnapshotSelector::TimestampMs)
                .or_else(|| {
                    params
                        .branch
                        .clone()
                        .map(goose_lakehouse::IcebergSnapshotSelector::Branch)
                })
                .or_else(|| {
                    params
                        .tag
                        .clone()
                        .map(goose_lakehouse::IcebergSnapshotSelector::Tag)
                })
        {
            return self.open_iceberg_time_travel_scan(canonical_name, &params.uri, selector);
        }
        if matches!(
            kind,
            "iceberg_metadata"
                | "iceberg_snapshots"
                | "iceberg_history"
                | "iceberg_files"
                | "iceberg_manifests"
                | "iceberg_partitions"
        ) {
            return self.open_iceberg_metadata_scan(canonical_name, kind, &params);
        }
        if kind == "iceberg_diff" {
            return self.open_iceberg_diff_scan(canonical_name, &params);
        }
        if !stdin
            && self
                .catalog_filter
                .as_ref()
                .is_some_and(|filter| !filter(&params.uri, None, Some(&params.uri), true))
        {
            exn::bail!(goose_io::IoError::access_denied("Table access denied"));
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

#[cfg(feature = "test-utils")]
pub fn scan_uri_key_for_test(
    format: &str,
    location: &str,
    options: &BTreeMap<String, String>,
) -> exn::Result<String, goose_io::IoError> {
    codec::scan_uri_key(format, location, options)
}

#[cfg(feature = "test-utils")]
impl SessionContext {
    pub fn inspect_adhoc_location_for_test(
        &self,
        name: &str,
    ) -> exn::Result<Option<Arc<dyn TableSource>>, goose_io::IoError> {
        self.inspect_adhoc_location(name)
    }
}
