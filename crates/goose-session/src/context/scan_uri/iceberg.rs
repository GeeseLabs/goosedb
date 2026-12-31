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

//! Iceberg snapshot/metadata/diff and built-in sample table-function scan openers.

use std::collections::BTreeMap;
use std::sync::Arc;

use goose_io::IoError;
use goose_io::TableSource;
use goose_lakehouse::IcebergTableSource;

use crate::context::SessionContext;
use crate::context::scan_uri::codec::ScanUriOptions;
use crate::context::scan_uri::codec::percent_decode_scan_param;

impl SessionContext {
    pub(crate) fn open_iceberg_snapshot_scan(
        &self,
        canonical_name: &str,
        params: &ScanUriOptions,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        let selector = match (
            params.snapshot_id,
            params.as_of_timestamp_ms,
            params.branch.as_deref(),
            params.tag.as_deref(),
        ) {
            (Some(id), None, None, None) => {
                goose_lakehouse::IcebergSnapshotSelector::SnapshotId(id)
            }
            (None, Some(ts), None, None) => {
                goose_lakehouse::IcebergSnapshotSelector::TimestampMs(ts)
            }
            (None, None, Some(b), None) => {
                goose_lakehouse::IcebergSnapshotSelector::Branch(b.to_owned())
            }
            (None, None, None, Some(t)) => {
                goose_lakehouse::IcebergSnapshotSelector::Tag(t.to_owned())
            }
            _ => {
                exn::bail!(IoError::invalid_sql(
                    "Missing Iceberg time-travel selector (snapshot_id, as_of_timestamp_ms, branch, or tag)"
                ));
            }
        };
        self.with_iceberg_source_checked(
            &params.uri,
            |fmt| {
                format!(
                    "Table '{}' (format '{fmt}') does not support time travel (AT)",
                    params.uri
                )
            },
            |source| {
                Ok(Arc::new(source.at_selector(canonical_name, selector)?) as Arc<dyn TableSource>)
            },
        )?
        .ok_or_else(|| {
            IoError::table_not_found(goose_sql::IcebergMetadataTable::attach_lookup_hint(
                format!("Table '{}' not found", params.uri),
                &params.uri,
            ))
            .into()
        })
    }

    pub(crate) fn open_iceberg_metadata_scan(
        &self,
        canonical_name: &str,
        kind: &str,
        params: &ScanUriOptions,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        let meta_name = match kind {
            "iceberg_snapshots" => "snapshots",
            "iceberg_history" => "history",
            "iceberg_files" => "files",
            "iceberg_manifests" => "manifests",
            "iceberg_partitions" => "partitions",
            _ => params
                .metadata_table
                .as_deref()
                .ok_or_else(|| IoError::invalid_sql("Missing Iceberg metadata_table parameter"))?,
        };
        let meta_kind =
            goose_lakehouse::IcebergMetadataTable::parse(meta_name).ok_or_else(|| {
                IoError::invalid_sql(format!("Unsupported Iceberg metadata table '{meta_name}'"))
            })?;
        let func_name = format!("iceberg_{}", meta_kind.as_str());
        if self.registered_source(&params.uri).is_none()
            && let Some((location, credentials)) =
                self.mounted_iceberg_metadata_location(&params.uri)?
        {
            return IcebergTableSource::open_metadata_table_location(
                canonical_name,
                &location,
                meta_kind,
                credentials,
            );
        }
        if let Some(meta) = self.with_iceberg_source_checked(
            &params.uri,
            |fmt| {
                format!(
                    "Table '{}' (format '{fmt}') does not support {func_name}()",
                    params.uri
                )
            },
            |source| source.open_metadata_table(canonical_name, meta_kind),
        )? {
            return Ok(meta);
        }
        if self
            .catalog_filter
            .as_ref()
            .is_some_and(|filter| !filter(&params.uri, None, Some(&params.uri), true))
        {
            exn::bail!(IoError::access_denied("Table access denied"));
        }
        self.location_policy().check_read_path(&params.uri)?;
        if !goose_io::is_remote_uri(&params.uri)
            && !goose_io::local_path_from_location(&params.uri)?.exists()
        {
            exn::bail!(IoError::table_not_found(
                goose_sql::IcebergMetadataTable::attach_lookup_hint(
                    goose_sql::SchemaProvider::missing_table_message(self, &params.uri),
                    &params.uri,
                )
            ));
        }
        let credentials = self.credentials_for_location(&params.uri)?;
        IcebergTableSource::open_metadata_table_location(
            canonical_name,
            &params.uri,
            meta_kind,
            credentials,
        )
    }

    pub(crate) fn open_iceberg_diff_scan(
        &self,
        canonical_name: &str,
        params: &ScanUriOptions,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        if let Some(diff) = self.with_iceberg_source_checked(
            &params.uri,
            |fmt| {
                format!(
                    "Table '{}' (format '{fmt}') does not support iceberg_diff()",
                    params.uri
                )
            },
            |source| {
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
                Ok(
                    Arc::new(goose_lakehouse::IcebergDiffTableSource::open_location(
                        canonical_name,
                        meta_loc,
                        params.from_snapshot_id,
                        params.to_snapshot_id,
                        creds,
                    )?) as Arc<dyn TableSource>,
                )
            },
        )? {
            return Ok(diff);
        }
        if self
            .catalog_filter
            .as_ref()
            .is_some_and(|filter| !filter(&params.uri, None, Some(&params.uri), true))
        {
            exn::bail!(IoError::access_denied("Table access denied"));
        }
        self.location_policy().check_read_path(&params.uri)?;
        let credentials = self.credentials_for_location(&params.uri)?;
        Ok(Arc::new(
            goose_lakehouse::IcebergDiffTableSource::open_location(
                canonical_name,
                &params.uri,
                params.from_snapshot_id,
                params.to_snapshot_id,
                credentials,
            )?,
        ))
    }

    pub(crate) fn open_iceberg_time_travel_scan(
        &self,
        canonical_name: &str,
        uri: &str,
        selector: goose_lakehouse::IcebergSnapshotSelector,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        if self
            .catalog_filter
            .as_ref()
            .is_some_and(|filter| !filter(uri, None, Some(uri), true))
        {
            exn::bail!(IoError::access_denied("Table access denied"));
        }
        self.location_policy().check_read_path(uri)?;
        let credentials = self.credentials_for_location(uri)?;
        Ok(Arc::new(IcebergTableSource::open_location_at(
            canonical_name,
            uri,
            selector,
            credentials,
        )?))
    }
}

pub(crate) fn open_sample_scan(
    name: &str,
    kind: &str,
    query: &str,
) -> exn::Result<Arc<dyn TableSource>, IoError> {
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
