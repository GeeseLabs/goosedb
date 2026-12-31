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
use std::sync::Arc;

use goose_io::IoError;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_io::TextFormat;
use goose_io::TextScanOptions;
use goose_io::TextTableSource;
use goose_io::credentials::StorageCredentials;
use goose_lakehouse::BuiltinFileFormat;
use goose_lakehouse::workspace::TableFormatSpec;
use goose_lakehouse::workspace::TableSpec;
use goose_lakehouse::workspace::TrustPosture;
use goose_lakehouse::workspace::WorkspaceSpec;

use crate::DataFrameError;
use crate::context::runtime::workspace::ExternalTable;
use crate::context::runtime::workspace::SessionContext;

pub(crate) fn validate_format(format: &TableFormatSpec) -> exn::Result<(), DataFrameError> {
    if let TableFormatSpec::Csv {
        delimiter: Some(c), ..
    } = format
        && (!c.is_ascii() || matches!(c, '\r' | '\n' | '\0'))
    {
        exn::bail!(DataFrameError::invalid_sql(
            "CSV delimiter must be one non-newline byte"
        ));
    }
    if let TableFormatSpec::Csv { compression, .. }
    | TableFormatSpec::Tsv { compression, .. }
    | TableFormatSpec::Jsonl { compression } = format
        && !matches!(compression.as_deref(), None | Some("auto"))
    {
        exn::bail!(DataFrameError::invalid_sql(
            "Explicit text compression is unsupported. Omit compression or use 'auto'."
        ));
    }
    Ok(())
}

impl SessionContext {
    pub(crate) fn bind_external(
        &self,
        name: &str,
        table: &TableSpec,
        spec: &WorkspaceSpec,
        posture: &TrustPosture,
    ) -> exn::Result<ExternalTable, IoError> {
        let locations = table
            .uri
            .as_ref()
            .iter()
            .map(|uri| crate::context::runtime::workspace::location(uri, posture))
            .collect::<exn::Result<Vec<_>, _>>()?;
        let mut credentials =
            StorageCredentials::default().with_location_policy(self.location_policy().clone());
        for uri in &locations {
            self.location_policy().check_read_path(uri)?;
            if self
                .catalog_filter
                .as_ref()
                .is_some_and(|filter| !filter(name, None, Some(uri), true))
            {
                exn::bail!(IoError::access_denied("External table access denied"));
            }
            if let Some(auth) = table.auth.as_deref().filter(|a| *a != "none") {
                let mount = crate::context::runtime::workspace::Binding {
                    spec,
                    posture,
                    policy: self.location_policy(),
                }
                .mount(name, "directory", uri, Some(auth), true)?;
                let grant = self.mount_credentials(&mount, uri)?;
                if !credentials.is_empty() && grant != credentials {
                    exn::bail!(IoError::invalid_sql(
                        "An external table requires a common storage grant"
                    ));
                }
                credentials = grant;
            }
        }
        let source = self.external_source(name, &table.format, &locations, credentials)?;
        Ok(ExternalTable { source, locations })
    }

    fn external_source(
        &self,
        name: &str,
        format: &TableFormatSpec,
        locations: &[String],
        credentials: StorageCredentials,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        let single = || match locations {
            [location] => Ok(location.as_str()),
            _ => Err(IoError::invalid_sql("Expected a single table location")),
        };
        let text = |format,
                    delimiter: Option<char>,
                    header|
         -> exn::Result<Arc<dyn TableSource>, IoError> {
            let options = TextScanOptions {
                delimiter: delimiter.map(|c| c as u8),
                has_header: header,
                ..Default::default()
            };
            let source = TextTableSource::open_locations_with_options(
                name,
                locations.to_vec(),
                format,
                options,
                credentials.clone(),
            )?;
            Ok(Arc::new(source))
        };
        Ok(match format {
            TableFormatSpec::Auto if locations.len() == 1 => {
                goose_lakehouse::open_any_location_with_registry(
                    name,
                    single()?,
                    credentials,
                    &self.format_registry,
                )?
            }
            TableFormatSpec::Auto
                if locations
                    .iter()
                    .all(|uri| goose_io::is_text_data_extension(uri)) =>
            {
                text(None, None, None)?
            }
            TableFormatSpec::Auto | TableFormatSpec::Parquet { .. } => {
                let hive = !matches!(
                    format,
                    TableFormatSpec::Parquet {
                        hive_partitioning: false
                    }
                );
                Arc::new(ParquetTableSource::open_locations_with_hive(
                    name,
                    locations,
                    credentials,
                    hive,
                )?)
            }
            TableFormatSpec::Csv {
                delimiter, header, ..
            } => text(Some(TextFormat::Csv), *delimiter, *header)?,
            TableFormatSpec::Tsv { header, .. } => text(Some(TextFormat::Tsv), None, *header)?,
            TableFormatSpec::Jsonl { .. } => text(Some(TextFormat::Jsonl), None, None)?,
            TableFormatSpec::Iceberg { snapshot_id } => BuiltinFileFormat::Iceberg.open(
                name,
                single()?,
                credentials,
                None,
                *snapshot_id,
                Default::default(),
            )?,
            TableFormatSpec::Goose => BuiltinFileFormat::Goose.open(
                name,
                single()?,
                credentials,
                None,
                None,
                Default::default(),
            )?,
            TableFormatSpec::Avro => goose_lakehouse::open_with_format(
                name,
                single()?,
                "avro",
                &BTreeMap::new(),
                credentials,
                &self.format_registry,
            )?,
            TableFormatSpec::Plugin { driver, options } => {
                let options = options
                    .iter()
                    .map(|(k, v)| Ok((k.clone(), goose_lakehouse::workspace::scalar_text(v)?)))
                    .collect::<exn::Result<_, IoError>>()?;
                goose_lakehouse::open_with_format(
                    name,
                    single()?,
                    driver,
                    &options,
                    credentials,
                    &self.format_registry,
                )?
            }
        })
    }
}

#[cfg(feature = "test-utils")]
impl SessionContext {
    pub fn external_source_for_test(
        &self,
        name: &str,
        format: &TableFormatSpec,
        locations: &[String],
        credentials: StorageCredentials,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        self.external_source(name, format, locations, credentials)
    }
}
