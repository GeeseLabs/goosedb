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

//! Dataset sampling, Hive partition layout discovery, and lazy file length/compression probing.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use goose_ir::Schema;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::dataset_layout::PartitionLayoutSpec;
use crate::dataset_layout::detect_partition_encoding;
use crate::glob_hive::ExpandedFile;
use crate::glob_hive::HivePartitionSpec;
use crate::glob_hive::discover_hive_partitions_with_overrides;
use crate::glob_hive::expand_locations_with_roots;
use crate::glob_hive::physical_hive_value;
use crate::object_store::ObjectStore;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::open_store_for_location_for_host;
use crate::text_source::PhysicalHiveValues;
use crate::text_source::SCHEMA_INFER_SAMPLE_BYTES;
use crate::text_source::SCHEMA_SAMPLE_FILES;
use crate::text_source::TextFileEntry;
use crate::text_source::TextFormat;
use crate::text_source::TextScanOptions;
use crate::text_source::infer::SampleField;
use crate::text_source::options::read_byte_range_in;
use crate::text_source::sample;
use crate::text_stream::TextCompression;

/// Infers the columns of a dataset from a few of its files, and returns the names each of those
/// files stores.
pub(crate) fn sample_dataset(
    host: &goose_ir::GlobalContext,
    io: &Arc<crate::IoGlobalContext>,
    files: &mut [TextFileEntry],
    store: Option<&Arc<dyn ObjectStore>>,
    format: TextFormat,
    options: &mut TextScanOptions,
) -> exn::Result<(Vec<SampleField>, Vec<Schema>), IoError> {
    let samples = files.len().min(SCHEMA_SAMPLE_FILES);
    let byte_budget = SCHEMA_INFER_SAMPLE_BYTES / samples;
    let mut fields: Vec<SampleField> = Vec::new();
    let mut file_schemas = Vec::with_capacity(samples);
    for (n, index) in sampled_indices(files.len()).enumerate() {
        let entry = &mut files[index];
        let Some(schema) = sample::sample_file(
            (host, io),
            entry,
            store,
            format,
            options,
            (byte_budget, samples),
        )?
        else {
            continue;
        };
        file_schemas.push(sampled_names(&schema));
        // Match duplicate names by occurrence, preserving physical column order.
        let mut matched = vec![false; fields.len()];
        for mut field in schema {
            if let Some(i) = fields
                .iter()
                .enumerate()
                .position(|(i, f)| !matched[i] && f.name == field.name)
            {
                matched[i] = true;
                let prior = &mut fields[i];
                prior.nullable |= field.nullable;
                prior.ty = prior.ty.merge_for(field.ty, format == TextFormat::Jsonl);
            } else {
                field.nullable |= n > 0;
                fields.push(field);
                matched.push(true);
            }
        }
        for (field, present) in fields.iter_mut().zip(matched) {
            field.nullable |= !present;
        }
    }
    Ok((fields, file_schemas))
}

/// What the files of an existing text dataset show about its layout.
pub(crate) struct SampledTextLayout {
    /// Columns the files store. A column without any value has the type `Null`.
    pub(crate) physical: Schema,
    /// The physical columns and those only paths carry.
    pub(crate) logical: Schema,
    pub(crate) partitions: PartitionLayoutSpec,
}

/// Samples the dataset in directory `location`, or returns `None` when no file states a column
/// or partition layout.
pub(crate) fn sample_text_layout(
    location: &str,
    format: TextFormat,
    options: TextScanOptions,
    credentials: &StorageCredentials,
) -> exn::Result<Option<SampledTextLayout>, IoError> {
    let filter: fn(&str) -> bool = match format {
        TextFormat::Csv => |p| TextFormat::from_location(p) == Some(TextFormat::Csv),
        TextFormat::Tsv => |p| TextFormat::from_location(p) == Some(TextFormat::Tsv),
        TextFormat::Jsonl => |p| TextFormat::from_location(p) == Some(TextFormat::Jsonl),
    };
    let locations = [location.to_owned()];
    let expanded = match expand_locations_with_roots(&locations, credentials, Some(filter)) {
        Ok(expanded) if !expanded.is_empty() => expanded,
        Ok(_) => return Ok(None),
        Err(err) if err.code == goose_ir::ErrorCode::TableNotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    let host = crate::text_source::ambient_host();
    sample_text_layout_from_expanded(&host, location, &expanded, format, options, credentials)
}

/// Samples an explicit list of already-discovered dataset keys relative to `location`, without
/// re-listing the remote prefix.
pub(crate) fn sample_text_layout_from_keys(
    location: &str,
    keys: &[String],
    format: TextFormat,
    options: TextScanOptions,
    credentials: &StorageCredentials,
) -> exn::Result<Option<SampledTextLayout>, IoError> {
    if keys.is_empty() {
        return Ok(None);
    }
    let expanded: Vec<ExpandedFile> = keys
        .iter()
        .map(|uri| ExpandedFile {
            uri: uri.clone(),
            scan_root: Some(location.to_owned()),
        })
        .collect();
    let host = crate::text_source::ambient_host();
    sample_text_layout_from_expanded(&host, location, &expanded, format, options, credentials)
}

fn sample_text_layout_from_expanded(
    host: &Arc<goose_ir::GlobalContext>,
    location: &str,
    expanded: &[ExpandedFile],
    format: TextFormat,
    mut options: TextScanOptions,
    credentials: &StorageCredentials,
) -> exn::Result<Option<SampledTextLayout>, IoError> {
    let io = crate::IoGlobalContext::of(host);
    let store = is_remote_uri(location)
        .then(|| open_store_for_location_for_host(Arc::clone(host), location, credentials.clone()))
        .transpose()?;
    let mut files: Vec<TextFileEntry> = expanded
        .iter()
        .map(|file| TextFileEntry::new(&file.uri, format))
        .collect();
    let (fields, file_schemas) =
        sample_dataset(host, &io, &mut files, store.as_ref(), format, &mut options)?;
    if fields.is_empty() {
        let hive = discover_text_hive(expanded, &Schema::empty(), &options.column_types)?;
        if hive.partition_columns.is_empty() {
            return Ok(None);
        }
        return Ok(Some(SampledTextLayout {
            physical: Schema::empty(),
            logical: Schema::new(hive.virtual_hive.fields),
            partitions: hive.partition_columns,
        }));
    }
    let physical = Schema::new(
        fields
            .into_iter()
            .enumerate()
            .map(|(idx, field)| {
                let dt = options
                    .column_type_override(&field.name, idx)
                    .unwrap_or_else(|| field.ty.known_type());
                goose_ir::Field::new(field.name, dt, true)
            })
            .collect(),
    );
    let mut hive = discover_text_hive(expanded, &physical, &options.column_types)?;
    hive.partition_columns.encoding = detect_partition_encoding(
        &file_schemas.iter().collect::<Vec<_>>(),
        &hive.partition_columns.columns,
    );
    let mut logical = physical.fields.to_vec();
    logical.extend(hive.virtual_hive.fields);
    Ok(Some(SampledTextLayout {
        physical,
        logical: Schema::new(logical),
        partitions: hive.partition_columns,
    }))
}

/// Indices of the files whose schemas stand for a dataset of `len` files.
pub(crate) fn sampled_indices(len: usize) -> impl Iterator<Item = usize> {
    let samples = len.min(SCHEMA_SAMPLE_FILES);
    (0..samples).map(move |n| n * (len - 1) / (samples - 1).max(1))
}

pub(crate) fn sampled_names(fields: &[SampleField]) -> Schema {
    Schema::new(
        fields
            .iter()
            .map(|f| goose_ir::Field::new(f.name.clone(), goose_ir::DataType::Utf8, true))
            .collect(),
    )
}

pub(crate) struct TextHiveLayout {
    pub(crate) virtual_hive: HivePartitionSpec,
    pub(crate) partition_columns: PartitionLayoutSpec,
    pub(crate) physical_values: Vec<PhysicalHiveValues>,
}

/// Reads the partition directories of a dataset, which must agree on their keys.
pub(crate) fn discover_text_hive(
    files: &[ExpandedFile],
    physical_schema: &Schema,
    column_types: &std::collections::BTreeMap<String, goose_ir::DataType>,
) -> exn::Result<TextHiveLayout, IoError> {
    let discovered = discover_hive_partitions_with_overrides(files, physical_schema, column_types)?;
    let virtual_names: BTreeSet<String> = discovered
        .virtual_hive
        .fields
        .iter()
        .map(|f| f.name.to_ascii_lowercase())
        .collect();
    crate::dataset_layout::validate_hive_key_hierarchy(
        &discovered.per_file_key_order,
        &discovered.per_file_has_duplicate,
        &virtual_names,
    )?;
    let physical_values = files
        .iter()
        .zip(&discovered.raw_per_file)
        .map(|(file, raw)| {
            let mut values = HashMap::new();
            if !raw.is_empty() {
                for (idx, field) in physical_schema.fields().iter().enumerate() {
                    if let Some(value) = raw.get(&field.name.to_ascii_lowercase()) {
                        values.insert(
                            idx,
                            physical_hive_value(value.as_deref(), field, &file.uri)?,
                        );
                    }
                }
            }
            Ok(Arc::new(values))
        })
        .collect::<exn::Result<_, IoError>>()?;
    let canonical_path_keys: Vec<String> = discovered
        .all_path_keys
        .iter()
        .map(|key| {
            physical_schema
                .fields()
                .iter()
                .find(|field| field.name.eq_ignore_ascii_case(key))
                .map_or_else(|| key.clone(), |field| field.name.clone())
        })
        .collect();
    Ok(TextHiveLayout {
        virtual_hive: discovered.virtual_hive,
        partition_columns: PartitionLayoutSpec::merge(&[], &canonical_path_keys, None),
        physical_values,
    })
}

pub(crate) fn resolve_file_len(
    entry: &TextFileEntry,
    store: Option<&Arc<dyn ObjectStore>>,
) -> exn::Result<u64, IoError> {
    if let Some(&len) = entry.file_len.get() {
        return Ok(len);
    }
    let len = if let Some(store) = store.filter(|_| is_remote_uri(&entry.key)) {
        crate::object_store::admitted_file_len(store, &entry.key)?
    } else {
        std::fs::metadata(&entry.key)
            .map_err(|e| crate::local_access_error(Path::new(&entry.key), e))?
            .len()
    };
    let _ = entry.file_len.set(len);
    Ok(len)
}

pub(crate) fn resolve_compression(
    io: &crate::IoGlobalContext,
    entry: &TextFileEntry,
    store: Option<&Arc<dyn ObjectStore>>,
) -> exn::Result<TextCompression, IoError> {
    if let Some(&compression) = entry.compression.get() {
        return Ok(compression);
    }
    let (_, mut compression) = TextCompression::location(&entry.key);
    if compression == TextCompression::None {
        let len = resolve_file_len(entry, store)?;
        let header = read_byte_range_in(io, &entry.key, store, 0, len.min(4) as usize)?;
        compression = TextCompression::detect(&header);
    }
    let _ = entry.compression.set(compression);
    Ok(compression)
}
