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

//! High-level format-detecting dataset openers and secret-backed cached object readers.

use std::sync::Arc;

use goose_io::AvroTableSource;
use goose_io::CachedObjectReader;
use goose_io::IoError;
use goose_io::IoGlobalContext;
use goose_io::LocationPolicy;
use goose_io::OpenDalObjectStore;
use goose_io::TableSource;
use goose_io::TextFormat;
use goose_io::TextScanOptions;
use goose_io::TextTableSource;
use goose_io::contains_glob;
use goose_io::credentials::StorageCredentials;
use goose_io::dataset_layout;
use goose_io::glob_hive;
use goose_io::is_remote_uri;
use goose_io::is_stdin_location;
use goose_io::is_supported_data_extension;
use goose_io::is_text_data_extension;
use goose_io::local_path_from_location;
use goose_io::opendal_store;
use goose_io::parquet_reader;
use goose_io::redact_uri;
use goose_io::text_source;

use crate::FormatOpenContext;
use crate::FormatRegistry;
use crate::GooseFile;
use crate::GooseTableSource;
use crate::IcebergTableSource;
use crate::LakehouseGlobalContext;
use crate::format_spi;
use crate::goose_db;
use crate::iceberg;
use crate::secrets::SecretRegistry;

/// Resolves scoped object credentials from `secrets` while retaining the caller's path and
/// endpoint policies, then opens a [`CachedObjectReader`].
pub fn open_cached_reader_with_secrets(
    location: impl Into<Arc<str>>,
    secrets: &SecretRegistry,
    policy: &LocationPolicy,
    restricted: bool,
) -> exn::Result<CachedObjectReader, IoError> {
    let location = location.into();
    let credentials = secrets
        .for_object_location(&location, restricted)
        .map(|secret| secret.storage_credentials(&location))
        .transpose()?
        .unwrap_or_default()
        .with_location_policy(policy.clone());
    CachedObjectReader::open(location, credentials)
}

/// Like [`open_cached_reader_with_secrets`], bound to an explicit [`IoGlobalContext`].
pub fn open_cached_reader_with_secrets_in(
    io: Arc<IoGlobalContext>,
    location: impl Into<Arc<str>>,
    secrets: &SecretRegistry,
    policy: &LocationPolicy,
    restricted: bool,
) -> exn::Result<CachedObjectReader, IoError> {
    let location = location.into();
    let credentials = secrets
        .for_object_location(&location, restricted)
        .map(|secret| secret.storage_credentials(&location))
        .transpose()?
        .unwrap_or_default()
        .with_location_policy(policy.clone());
    CachedObjectReader::open_in(io, location, credentials)
}

/// Recognizes path and URI syntax, including extensions registered by this session.
pub fn looks_like_data_location_with_registry(name: &str, registry: &FormatRegistry) -> bool {
    format_spi::FormatCandidates::new(registry).recognizes_extension(name)
        || name.starts_with("goose_scan://")
        || is_remote_uri(name)
        || name
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("file://"))
        || name == "-"
        || contains_glob(name)
        || name.contains('/')
        || std::path::Path::new(name).is_absolute()
        || goose_db::is_goose_location(name)
        || is_supported_data_extension(name)
        || name.to_ascii_lowercase().ends_with(".metadata.json")
}

/// Physical file formats accepted by a built-in scan. Open options are supplied
/// by the SQL binder or by explicit registration; neither path re-detects them.
#[derive(Clone, Copy)]
pub enum BuiltinFileFormat {
    Goose,
    Parquet,
    Avro,
    Text(Option<TextFormat>),
    Iceberg,
}

impl BuiltinFileFormat {
    pub fn named(name: &str) -> Option<Self> {
        match name {
            "goose" => Some(Self::Goose),
            "parquet" => Some(Self::Parquet),
            "avro" => Some(Self::Avro),
            "csv" => Some(Self::Text(Some(TextFormat::Csv))),
            "tsv" => Some(Self::Text(Some(TextFormat::Tsv))),
            "jsonl" | "ndjson" => Some(Self::Text(Some(TextFormat::Jsonl))),
            "iceberg" => Some(Self::Iceberg),
            _ => None,
        }
    }

    pub fn open(
        self,
        name: &str,
        location: &str,
        credentials: StorageCredentials,
        table: Option<&str>,
        snapshot: Option<i64>,
        options: TextScanOptions,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        Ok(match self {
            Self::Goose => {
                if table.is_some() {
                    exn::bail!(IoError::invalid_sql(
                        "Single .goose files contain one table; TABLE option is unsupported"
                    ));
                }
                if !contains_glob(location) && goose_db::is_goose_location(location) {
                    Arc::new(GooseFile::open_location(location, credentials)?.open_table(name))
                } else {
                    let expanded = glob_hive::expand_with_listed_sizes(
                        &[location.to_owned()],
                        &credentials,
                        Some(goose_db::is_goose_location),
                        None,
                    )?;
                    let uris: Vec<String> = expanded.into_iter().map(|f| f.uri).collect();
                    Arc::new(GooseTableSource::open_locations(name, uris, credentials)?)
                }
            }
            Self::Parquet => {
                parquet_reader::ParquetListing::expand(&[location.to_owned()], &credentials)?
                    .open_shared(name, credentials, options.filename)?
            }
            Self::Avro => Arc::new(AvroTableSource::open_locations(
                name,
                vec![location.to_owned()],
                credentials,
                options.filename,
            )?),
            Self::Text(format) => Arc::new(TextTableSource::open_locations_with_options(
                name,
                vec![location.to_owned()],
                format,
                options,
                credentials,
            )?),
            Self::Iceberg => Arc::new(IcebergTableSource::open_location(
                name,
                location,
                snapshot,
                credentials,
            )?),
        })
    }
}

/// Opens a local or remote dataset using built-in formats and `host`'s registered drivers.
pub fn open_any_location_for_host(
    host: &goose_ir::GlobalContext,
    name: impl Into<String>,
    location: &str,
    credentials: StorageCredentials,
) -> exn::Result<Arc<dyn TableSource>, IoError> {
    open_any_location_with_registry(
        name,
        location,
        credentials,
        LakehouseGlobalContext::of(host).format_registry(),
    )
}

/// Opens a dataset with session registrations taking precedence over host registrations.
/// Built-in types remain authoritative for their file extensions and table directories.
pub fn open_any_location_with_registry(
    name: impl Into<String>,
    location: &str,
    credentials: StorageCredentials,
    registry: &FormatRegistry,
) -> exn::Result<Arc<dyn TableSource>, IoError> {
    let trimmed = location.trim();
    credentials.location_policy().check_read_path(trimmed)?;
    let table_name = name.into();
    let clean = glob_hive::data_path(trimmed);

    let open = |format: BuiltinFileFormat| {
        format.open(
            &table_name,
            trimmed,
            credentials.clone(),
            None,
            None,
            TextScanOptions::default(),
        )
    };
    if goose_db::is_goose_location(trimmed) {
        return open(BuiltinFileFormat::Goose);
    }
    if glob_hive::is_parquet_extension(clean) {
        return open(BuiltinFileFormat::Parquet);
    }
    if glob_hive::is_avro_extension(clean) {
        return open(BuiltinFileFormat::Avro);
    }
    if is_text_data_extension(clean) || text_source::is_stdin_location(trimmed) {
        return open(BuiltinFileFormat::Text(None));
    }
    if clean.to_ascii_lowercase().ends_with(".metadata.json") {
        return open(BuiltinFileFormat::Iceberg);
    }

    let candidates = format_spi::FormatCandidates::new(registry);
    let non_glob = !contains_glob(trimmed);
    let is_dir = !candidates.is_empty()
        && (clean.ends_with('/')
            || (!is_remote_uri(trimmed)
                && non_glob
                && local_path_from_location(trimmed)?.is_dir()));
    let custom = (!is_dir && non_glob)
        .then(|| candidates.by_extension(trimmed))
        .flatten();
    if let Some(driver) = custom {
        return driver.open_table(&FormatOpenContext::new(
            &table_name,
            trimmed,
            &Default::default(),
            &credentials,
        ));
    }

    // Direct HTTP object stores do not support catalog directory listings.
    let http_magic_probe = non_glob
        && !is_dir
        && candidates.has_magic_probe()
        && opendal_store::uri::is_http_uri(clean);

    // Iceberg accepts explicit .json metadata as well as table directories.
    if non_glob && (!http_magic_probe || clean.to_ascii_lowercase().ends_with(".json")) {
        let is_iceberg = if is_remote_uri(trimmed) {
            let store = OpenDalObjectStore::from_uri(trimmed, credentials.clone())?;
            iceberg::metadata::find_latest_metadata_location_in_store(&store, trimmed)?.is_some()
        } else {
            iceberg::metadata::try_is_iceberg_table_dir(&local_path_from_location(trimmed)?)?
        };
        if is_iceberg {
            return open(BuiltinFileFormat::Iceberg);
        }
    }

    if !http_magic_probe {
        let mut listed_sizes = std::collections::HashMap::new();
        let BuiltinDirectoryFiles {
            text,
            parquet,
            avro,
            goose,
        } = builtin_directory_files(
            trimmed,
            &credentials,
            non_glob && !is_dir && candidates.has_magic_probe(),
            &mut listed_sizes,
        )?;
        if !parquet.is_empty() {
            return Ok(parquet_reader::ParquetListing {
                files: parquet,
                sizes: listed_sizes,
                has_glob_or_dir: true,
            }
            .open_shared(&table_name, credentials, false)?);
        }
        if !avro.is_empty() {
            return Ok(Arc::new(AvroTableSource::open_expanded(
                table_name,
                avro,
                credentials,
            )?));
        }
        if !goose.is_empty() {
            let uris: Vec<String> = goose.into_iter().map(|f| f.uri).collect();
            return Ok(Arc::new(GooseTableSource::open_locations(
                table_name,
                uris,
                credentials,
            )?));
        }
        if !text.is_empty() {
            return Ok(Arc::new(TextTableSource::open_expanded(
                table_name,
                text,
                credentials,
                text_source::DEFAULT_TEXT_STRIPE_BYTES,
            )?));
        }
    }

    if !is_dir
        && non_glob
        && let Some(driver) = candidates.by_magic(trimmed, &credentials)?
    {
        return driver.open_table(&FormatOpenContext::new(
            &table_name,
            trimmed,
            &Default::default(),
            &credentials,
        ));
    }

    exn::bail!(IoError::table_not_found(format!(
        "No supported data files at '{}'",
        redact_uri(trimmed)
    )))
}

struct BuiltinDirectoryFiles {
    text: Vec<glob_hive::ExpandedFile>,
    parquet: Vec<glob_hive::ExpandedFile>,
    avro: Vec<glob_hive::ExpandedFile>,
    goose: Vec<glob_hive::ExpandedFile>,
}

fn builtin_directory_files(
    trimmed: &str,
    credentials: &StorageCredentials,
    allow_missing: bool,
    listed_sizes: &mut std::collections::HashMap<String, u64>,
) -> exn::Result<BuiltinDirectoryFiles, IoError> {
    let is_data =
        |path: &str| is_supported_data_extension(path) || goose_db::is_goose_location(path);
    let files = match glob_hive::expand_with_listed_sizes(
        &[trimmed.to_owned()],
        credentials,
        Some(is_data),
        Some(listed_sizes),
    ) {
        Ok(files) => files,
        Err(error) if allow_missing && error.code == goose_ir::ErrorCode::TableNotFound => {
            Vec::new()
        }
        Err(error) => return Err(error),
    };
    let mut text = Vec::new();
    let mut parquet = Vec::new();
    let mut avro = Vec::new();
    let mut goose = Vec::new();
    for f in files {
        let in_metadata_dir = f.scan_root.as_ref().is_some_and(|root| {
            f.uri
                .strip_prefix(root.trim_end_matches('/'))
                .is_some_and(|relative| {
                    relative
                        .trim_start_matches('/')
                        .rsplit_once('/')
                        .is_some_and(|(dirs, _)| dirs.split('/').any(|dir| dir == "metadata"))
                })
        });
        if in_metadata_dir {
            continue;
        }
        if goose_db::is_goose_location(&f.uri) {
            goose.push(f);
        } else if is_text_data_extension(&f.uri) {
            text.push(f);
        } else if glob_hive::is_avro_extension(&f.uri) {
            avro.push(f);
        } else if is_supported_data_extension(&f.uri) {
            parquet.push(f);
        }
    }
    Ok(BuiltinDirectoryFiles {
        text,
        parquet,
        avro,
        goose,
    })
}

/// Opens a dataset in an explicitly named built-in or registered format.
pub fn open_with_format(
    name: impl Into<String>,
    location: &str,
    format: &str,
    options: &std::collections::BTreeMap<String, String>,
    credentials: StorageCredentials,
    registry: &FormatRegistry,
) -> exn::Result<Arc<dyn TableSource>, IoError> {
    let location = location.trim();
    credentials.location_policy().check_read_path(location)?;
    if is_stdin_location(location) {
        exn::bail!(IoError::invalid_sql(
            "Explicit format opens do not accept stdin"
        ));
    }
    let name = name.into();
    let format = format.trim().to_ascii_lowercase();
    if let Some(driver) = registry.resolve(&format) {
        return driver.open_table(&FormatOpenContext::new(
            &name,
            location,
            options,
            &credentials,
        ));
    }
    if !options.is_empty() {
        exn::bail!(IoError::invalid_sql("Unsupported explicit format options"));
    }
    BuiltinFileFormat::named(&format)
        .ok_or_else(|| IoError::invalid_sql("Unknown format driver"))?
        .open(
            &name,
            location,
            credentials,
            None,
            None,
            TextScanOptions::default(),
        )
}

/// Converts any persisted [`iceberg::s3_cas_catalog::GenericColumnSpec`] list on a CAS
/// [`iceberg::s3_cas_catalog::GenericTablePointer`] into an authoritative [`goose_ir::Schema`].
pub fn generic_pointer_declared_schema(
    pointer: &iceberg::s3_cas_catalog::GenericTablePointer,
) -> exn::Result<Option<goose_ir::Schema>, IoError> {
    let Some(specs) = pointer.schema() else {
        return Ok(None);
    };
    let mut fields = Vec::with_capacity(specs.len());
    for spec in specs {
        let dt = TextScanOptions::parse_column_type(&spec.data_type).map_err(|_| {
            IoError::data_corruption(format!(
                "Unsupported column type '{}' for column '{}' in generic table pointer",
                spec.data_type, spec.name
            ))
        })?;
        fields.push(goose_ir::Field::new(&spec.name, dt, spec.nullable));
    }
    Ok(Some(goose_ir::Schema::new(fields)))
}

/// Opens a CAS generic table pointer, honoring any persisted [`goose_ir::Schema`] on text
/// formats (`jsonl`, `csv`, `tsv`) and any persisted partition column layout in
/// `pointer.properties`.
pub fn open_cas_generic_table(
    name: impl Into<String>,
    pointer: &iceberg::s3_cas_catalog::GenericTablePointer,
    options: &std::collections::BTreeMap<String, String>,
    credentials: StorageCredentials,
    registry: &FormatRegistry,
) -> exn::Result<Arc<dyn TableSource>, IoError> {
    let cas_partitions = dataset_layout::decode_cas_partition_columns(&pointer.properties);
    if let Some(declared_schema) = generic_pointer_declared_schema(pointer)? {
        let fmt = pointer.format.trim().to_ascii_lowercase();
        if registry.resolve(&fmt).is_none()
            && options.is_empty()
            && let Some(BuiltinFileFormat::Text(forced_format)) = BuiltinFileFormat::named(&fmt)
        {
            let location = pointer.location.trim();
            credentials.location_policy().check_read_path(location)?;
            if is_stdin_location(location) {
                exn::bail!(IoError::invalid_sql(
                    "Explicit format opens do not accept stdin"
                ));
            }
            let mut source = TextTableSource::open_locations_with_schema(
                name,
                vec![location.to_owned()],
                forced_format,
                TextScanOptions::default(),
                declared_schema,
                credentials,
            )?;
            if !cas_partitions.is_empty() {
                source = source.with_declared_partition_columns(&cas_partitions);
            }
            return Ok(Arc::new(source));
        }
    }
    let source = open_with_format(
        name,
        &pointer.location,
        &pointer.format,
        options,
        credentials,
        registry,
    )?;
    if !cas_partitions.is_empty()
        && let Some(rebound) = source.with_declared_partition_columns(&cas_partitions)
    {
        return Ok(rebound);
    }
    Ok(source)
}
