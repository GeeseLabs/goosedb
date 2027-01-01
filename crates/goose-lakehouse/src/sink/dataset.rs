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

//! Publication rules for single files and directories of independently encoded parts.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::Schema;

use crate::IoError;
use crate::ParquetTableSource;
use crate::TableSource;
use crate::TextFormat;
use crate::TextScanOptions;
use crate::adaptive_encoder::AdaptiveParquetWriter;
use crate::adaptive_encoder::ParquetEncodeReport;
use crate::dataset_layout::AppendSchemaDecision;
use crate::dataset_layout::PartitionColumnEncoding;
use crate::dataset_layout::PartitionLayoutSpec;
use crate::dataset_layout::text_column_accepts;
use crate::iceberg::metadata::try_is_iceberg_table_dir;
use crate::object_store::ObjectStore;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::redact_uri;
use crate::sink::SinkCommitSummary;
use crate::sink::SinkConfig;
use crate::sink::SinkFormat;
use crate::sink::SinkWriteMode;
use crate::sink::StagedDataFile;
use crate::sink::lock::RemoteDatasetCommit;
use crate::sink::lock::RemoteSingleFileCommit;
use crate::sink::lock::commit_local_dir_atomic;
use crate::sink::lock::commit_local_single_file;
use crate::sink::lock::commit_remote_dataset_files;
use crate::sink::lock::commit_remote_single_file;
use crate::sink::lock::dir_is_empty;
use crate::sink::lock::validate_local_dir_overwrite_target;
use crate::sink::text::TextPartWriter;
use crate::text_source::sample_text_layout;
use crate::text_source::sample_text_layout_from_keys;

/// Check a destination selected for writing during a multi-table load. Publication
/// repeats these checks against the current inventory or committed native catalog.
pub fn validate_sample_target(
    config: &SinkConfig,
    schema: &Schema,
    expected_rows: u64,
) -> exn::Result<(), IoError> {
    let host = crate::object_store::ambient_host();
    validate_sample_target_for_host(&host, config, schema, expected_rows)
}

pub fn validate_sample_target_for_host(
    host: &Arc<goose_ir::GlobalContext>,
    config: &SinkConfig,
    schema: &Schema,
    expected_rows: u64,
) -> exn::Result<(), IoError> {
    let lh = crate::LakehouseGlobalContext::of(host);
    let location = config.target_location();
    config.validate_dataset_target(&location)?;
    crate::sink::validate_partition_columns(config, schema)?;
    match config.format {
        SinkFormat::Iceberg => check_iceberg_directory(host, config, &[], |location| {
            crate::iceberg::writer::preflight_existing_overwrite(
                location,
                &config.credentials,
                schema,
                &config.partition_by,
                &config.iceberg_write_options(),
                expected_rows,
            )
        })?,
        SinkFormat::Parquet | SinkFormat::Goose | SinkFormat::Csv | SinkFormat::Jsonl
            if config.write_mode == SinkWriteMode::Overwrite
                && !config.is_single_file_target_in(&lh) =>
        {
            if crate::is_remote_uri(&location) {
                let store = OpenDalObjectStore::from_uri_for_host(
                    Arc::clone(host),
                    &location,
                    config.credentials.clone(),
                )?;
                existing_keys(config, &store, &crate::canonicalize_remote_uri(&location)?)?;
            } else {
                validate_local_dir_overwrite_target(config)?;
            }
        }
        _ => {}
    }
    Ok(())
}

pub(crate) fn validate_iceberg_overwrite(
    host: &Arc<goose_ir::GlobalContext>,
    config: &SinkConfig,
    staged: &[StagedDataFile],
) -> exn::Result<(), IoError> {
    check_iceberg_directory(host, config, staged, |location| {
        crate::iceberg::writer::resolve_existing_iceberg_write_format(
            location,
            &config.credentials,
            config.iceberg_catalog.as_ref(),
        )
        .map(|format| format.is_some())
    })
}

fn check_iceberg_directory(
    host: &Arc<goose_ir::GlobalContext>,
    config: &SinkConfig,
    staged: &[StagedDataFile],
    existing: impl FnOnce(&str) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    if config.write_mode != SinkWriteMode::Overwrite {
        return Ok(());
    }
    let location = config.target_location();
    let mut occupied = false;
    crate::location::visit_directory(&location, &config.credentials, |name, dir| {
        if !dir || !matches!(name, "metadata" | "data" | ".goose-compaction") {
            exn::bail!(IoError::cas_conflict(
                "Cannot overwrite Iceberg directory containing unrelated entries"
            ));
        }
        occupied = true;
        Ok(())
    })?;
    // DROP TABLE without PURGE keeps the files of a table. Once the catalog confirms that the
    // name is free, they belong to no table and the new one writes beside them, as CREATE does.
    let creates = config
        .iceberg_catalog
        .as_ref()
        .is_some_and(|bound| bound.base.is_none());
    if !occupied || creates || existing(&location)? {
        return Ok(());
    }
    // Remote workers upload under data/ before the coordinator publishes new metadata.
    if crate::is_remote_uri(&location) && !staged.is_empty() {
        let uploads: BTreeSet<_> = staged
            .iter()
            .filter_map(|file| file.remote_uri.as_deref())
            .collect();
        let store = OpenDalObjectStore::from_uri_for_host(
            Arc::clone(host),
            &location,
            config.credentials.clone(),
        )?;
        let io = crate::IoGlobalContext::of(host);
        let entries = crate::object_store::run_io_for_host(host, &io, async move {
            store.list_entries(&location, true).await
        })?;
        if entries
            .iter()
            .all(|entry| entry.is_dir || uploads.contains(entry.uri.as_str()))
        {
            return Ok(());
        }
    }
    exn::bail!(IoError::data_corruption(
        "Cannot overwrite a non-empty directory without Iceberg metadata"
    ))
}

fn existing_keys(
    config: &SinkConfig,
    store: &OpenDalObjectStore,
    target: &str,
) -> exn::Result<Vec<String>, IoError> {
    let io = crate::IoGlobalContext::of(&store.host);
    let st = store.clone();
    let target_c = target.to_owned();
    let entries = match crate::object_store::run_io_for_host(&store.host, &io, async move {
        st.list_entries(&target_c, true).await
    }) {
        Ok(entries) => entries,
        Err(e) if e.code == ErrorCode::TableNotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let prefix = format!("{}/", target.trim_end_matches('/'));
    let extension = config.part_file_extension();
    let overwrite = config.write_mode == SinkWriteMode::Overwrite;
    let mut keys = Vec::new();
    for entry in entries {
        let relative = entry
            .uri
            .strip_prefix(&prefix)
            .ok_or_else(|| IoError::cas_conflict("Listed object is outside the sink directory"))?;
        let entry_kind =
            crate::dataset_layout::classify_relative_entry(relative, entry.is_dir, extension);
        if overwrite {
            let leaf = relative.rsplit('/').next().unwrap_or(relative);
            if leaf.ends_with("$folder$")
                && !crate::dataset_layout::is_benign_folder_marker(
                    leaf,
                    entry.is_dir,
                    entry.content_length,
                )
            {
                exn::bail!(crate::dataset_layout::destructive_entry_error(
                    crate::dataset_layout::DatasetEntryKind::ForeignUnknown,
                    &redact_uri(&entry.uri)
                ));
            }
            if entry_kind.blocks_destructive_write() {
                exn::bail!(crate::dataset_layout::destructive_entry_error(
                    entry_kind,
                    &redact_uri(&entry.uri)
                ));
            }
            if !entry.is_dir {
                keys.push(entry.uri);
            }
            continue;
        }
        if entry.is_dir {
            continue;
        }
        if relative
            .strip_prefix("metadata/")
            .is_some_and(crate::iceberg::metadata::is_metadata_marker)
        {
            exn::bail!(IoError::cas_conflict(
                "Cannot publish dataset files in an Iceberg table"
            ));
        }
        let matches_data = match config.format {
            SinkFormat::Csv => TextFormat::from_location(relative) == Some(TextFormat::Csv),
            SinkFormat::Jsonl => TextFormat::from_location(relative) == Some(TextFormat::Jsonl),
            _ => crate::location::dataset_filename(relative, extension),
        };
        if !crate::dataset_layout::should_skip_relative_path_on_read(relative, false)
            && matches_data
        {
            keys.push(entry.uri);
        }
    }
    Ok(keys)
}

/// How the files of an existing dataset and a new write are combined.
#[derive(Clone, Copy, Default)]
pub(crate) struct PublishRules<'a> {
    /// Leave the files that are already there for the caller to remove.
    pub(crate) keep_existing: bool,
    /// Columns a catalog declares for the dataset. Text files alone do not record types.
    pub(crate) declared: Option<&'a Schema>,
    /// Layout decisions used while staging non-empty append shards.
    pub(crate) staged_layouts: &'a [AppendSchemaDecision],
}

fn resolve_declared_schema<'a>(
    config: &'a SinkConfig,
    explicit: Option<&'a Schema>,
) -> Option<&'a Schema> {
    explicit.or(config.declared_schema.as_ref())
}

fn validate_declared_append(
    declared: &Schema,
    incoming: &Schema,
    label: &str,
) -> exn::Result<(), IoError> {
    if !declared.same_layout(incoming) {
        exn::bail!(IoError::type_mismatch(format!(
            "{label} APPEND schema does not match declared table schema"
        )));
    }
    for (expected, actual) in declared.fields().iter().zip(incoming.fields()) {
        if !expected.nullable && actual.nullable {
            exn::bail!(IoError::type_mismatch(format!(
                "{label} APPEND column '{}' nullability mismatch: expected NOT NULL, got nullable",
                expected.name
            )));
        }
    }
    Ok(())
}

fn format_label(format: &SinkFormat) -> &'static str {
    match format {
        SinkFormat::Parquet => "Parquet",
        SinkFormat::Csv => "CSV",
        SinkFormat::Jsonl => "JSONL",
        SinkFormat::Goose => "Goose",
        _ => "Dataset",
    }
}

fn layouts_match(a: &AppendSchemaDecision, b: &AppendSchemaDecision) -> bool {
    a.strip_partition_columns_in_file == b.strip_partition_columns_in_file
        && a.effective_partition_by.len() == b.effective_partition_by.len()
        && a.effective_partition_by
            .iter()
            .zip(b.effective_partition_by.iter())
            .all(|(lhs, rhs)| lhs.eq_ignore_ascii_case(rhs))
}

fn check_staged_layouts(
    staged_layouts: &[AppendSchemaDecision],
    expected: &AppendSchemaDecision,
) -> exn::Result<(), IoError> {
    if staged_layouts
        .iter()
        .any(|staged| !layouts_match(staged, expected))
    {
        exn::bail!(IoError::cas_conflict(
            "Target dataset layout changed concurrently during append"
        ));
    }
    Ok(())
}

/// The layout of a Parquet, CSV or JSONL dataset, as far as its files show one.
struct ExistingLayout {
    label: &'static str,
    logical: Schema,
    physical: Schema,
    partitions: PartitionLayoutSpec,
    /// Lowercased column names sampled as JSONL wide integers (`Decimal(20, 0)`) without a
    /// declared schema, which cannot safely accept `Decimal(19..=20, 0)` values (`< -i64::MAX`).
    jsonl_inferred_wide_ints: BTreeSet<String>,
}

impl ExistingLayout {
    fn read(
        config: &SinkConfig,
        incoming: &Schema,
        declared: Option<&Schema>,
        explicit_keys: Option<&[String]>,
    ) -> exn::Result<Option<Self>, IoError> {
        let location = config.target_location();
        let (label, format) = match config.format {
            SinkFormat::Parquet => {
                let source = match explicit_keys {
                    Some([]) => return Ok(None),
                    Some(keys) => {
                        let expanded: Vec<crate::glob_hive::ExpandedFile> = keys
                            .iter()
                            .map(|uri| crate::glob_hive::ExpandedFile {
                                uri: uri.clone(),
                                scan_root: Some(location.clone()),
                            })
                            .collect();
                        match ParquetTableSource::open_expanded_locations(
                            "sink_layout_probe",
                            &expanded,
                            &HashMap::new(),
                            config.credentials.clone(),
                            true,
                            true,
                        ) {
                            Ok(source) => source,
                            Err(err) if err.code == ErrorCode::TableNotFound => {
                                exn::bail!(IoError::cas_conflict(
                                    "Target dataset files changed concurrently during append"
                                ));
                            }
                            Err(err) => return Err(err),
                        }
                    }
                    None => match ParquetTableSource::open_locations(
                        "sink_layout_probe",
                        vec![location],
                        config.credentials.clone(),
                    ) {
                        Ok(source) => source,
                        Err(err) if err.code == ErrorCode::TableNotFound => return Ok(None),
                        Err(err) => return Err(err),
                    },
                };
                return Ok(Some(Self {
                    label: "Parquet",
                    logical: source.schema().clone(),
                    physical: source.physical_schema().clone(),
                    partitions: source.partition_layout().clone(),
                    jsonl_inferred_wide_ints: BTreeSet::new(),
                }));
            }
            SinkFormat::Csv => ("CSV", TextFormat::Csv),
            SinkFormat::Jsonl => ("JSONL", TextFormat::Jsonl),
            _ => return Ok(None),
        };
        let mut options = TextScanOptions::default();
        let csv = config.csv_write_options()?;
        if format == TextFormat::Csv {
            options.delimiter = Some(csv.delimiter);
            options.quote = csv.quote;
            options.has_header = Some(csv.header);
        }
        if let Some(declared_schema) = declared {
            for field in declared_schema.fields() {
                options
                    .column_types
                    .insert(field.name.clone(), field.data_type.clone());
            }
            options.allow_unmatched_column_types = true;
        }
        let sampled = match explicit_keys {
            Some(keys) => {
                sample_text_layout_from_keys(&location, keys, format, options, &config.credentials)
            }
            None => sample_text_layout(&location, format, options, &config.credentials),
        };
        let sampled = match sampled {
            Ok(Some(sampled)) => sampled,
            Ok(None) => return Ok(None),
            Err(err) if err.code == ErrorCode::TableNotFound => {
                if explicit_keys.is_some_and(|keys| !keys.is_empty()) {
                    exn::bail!(IoError::cas_conflict(
                        "Target dataset files changed concurrently during append"
                    ));
                }
                return Ok(None);
            }
            Err(err) => return Err(err),
        };
        if sampled.physical.is_empty() && !sampled.partitions.is_empty() {
            let base = declared.unwrap_or(incoming);
            let mut fields: Vec<_> = base
                .fields()
                .iter()
                .map(|field| {
                    let mut field = field.clone();
                    if declared.is_none()
                        && let Some(idx) = sampled.logical.index_of(&field.name)
                    {
                        field.data_type = sampled.logical.field(idx).data_type.clone();
                    }
                    field
                })
                .collect();
            for part_field in sampled.logical.fields() {
                if !fields
                    .iter()
                    .any(|f| f.name.eq_ignore_ascii_case(&part_field.name))
                {
                    fields.push(part_field.clone());
                }
            }
            let settled = settle_text_schema(&Schema::new(fields), incoming, declared, format);
            return Ok(Some(Self {
                label,
                logical: settled.clone(),
                physical: settled,
                partitions: sampled.partitions,
                jsonl_inferred_wide_ints: BTreeSet::new(),
            }));
        }
        let jsonl_inferred_wide_ints = if declared.is_none() && format == TextFormat::Jsonl {
            sampled
                .logical
                .fields()
                .iter()
                .filter(|field| field.data_type == goose_ir::DataType::Decimal(20, 0))
                .map(|field| field.name.to_ascii_lowercase())
                .collect()
        } else {
            BTreeSet::new()
        };
        let mut layout = Self {
            label,
            logical: sampled.logical,
            physical: sampled.physical,
            partitions: sampled.partitions,
            jsonl_inferred_wide_ints,
        };
        if format == TextFormat::Csv && !csv.header {
            layout.name_headerless_columns(declared.unwrap_or(incoming));
        }
        layout.physical = settle_text_schema(&layout.physical, incoming, declared, format);
        layout.logical = settle_text_schema(&layout.logical, incoming, declared, format);
        Ok(Some(layout))
    }

    /// CSV files without a header have only column positions. The number of columns tells whether
    /// they store the partition columns too.
    fn name_headerless_columns(&mut self, incoming: &Schema) {
        let stored =
            crate::dataset_layout::project_non_partition_schema(incoming, &self.partitions.columns);
        let (names, encoding) = if self.physical.len() == incoming.len() {
            (incoming, PartitionColumnEncoding::InFileAndPath)
        } else if self.physical.len() == stored.len() {
            (&stored, PartitionColumnEncoding::PathOnlyHive)
        } else {
            return;
        };
        let physical_len = self.physical.len();
        for (idx, named) in names.fields().iter().enumerate() {
            self.physical.fields[idx].name.clone_from(&named.name);
        }
        let mut logical = self.physical.fields.to_vec();
        logical.extend(
            self.logical
                .fields()
                .iter()
                .skip(physical_len)
                .filter(|field| self.physical.index_of(&field.name).is_none())
                .cloned(),
        );
        self.logical = Schema::new(logical);
        if !self.partitions.is_empty() {
            self.partitions.encoding = Some(encoding);
        }
    }

    fn validate_append(
        &self,
        incoming: &Schema,
        config: &SinkConfig,
    ) -> exn::Result<AppendSchemaDecision, IoError> {
        for field in incoming.fields() {
            if self
                .jsonl_inferred_wide_ints
                .contains(&field.name.to_ascii_lowercase())
                && matches!(field.data_type, goose_ir::DataType::Decimal(19..=20, 0))
            {
                exn::bail!(IoError::type_mismatch(format!(
                    "JSONL APPEND cannot write {} into inferred wide-integer column '{}' without a declared schema",
                    field.data_type.sql_name(),
                    field.name
                )));
            }
        }
        crate::dataset_layout::validate_append_schema(
            &self.logical,
            &self.physical,
            &self.partitions,
            incoming,
            &config.partition_by,
            self.label,
        )
    }
}

/// Gives the columns of a sampled text schema the types and nullability a write may rely on: the
/// declared ones, or those of `incoming` where its values could have produced the sample.
fn settle_text_schema(
    sampled: &Schema,
    incoming: &Schema,
    declared: Option<&Schema>,
    format: TextFormat,
) -> Schema {
    let find = |schema: &Schema, name: &str| {
        schema
            .fields()
            .iter()
            .find(|field| field.name.eq_ignore_ascii_case(name))
            .cloned()
    };
    let mut fields: Vec<_> = sampled
        .fields()
        .iter()
        .map(|field| {
            let mut field = field.clone();
            if let Some(column) = declared.and_then(|schema| find(schema, &field.name)) {
                field.data_type = column.data_type;
                field.nullable = column.nullable;
            } else if let Some(column) = find(incoming, &field.name) {
                field.nullable = column.nullable;
                if text_column_accepts(
                    &field.data_type,
                    &column.data_type,
                    format == TextFormat::Jsonl,
                ) {
                    field.data_type = column.data_type;
                }
            }
            field
        })
        .collect();
    if format == TextFormat::Jsonl {
        // The members of a JSON object have no order.
        let position = |name: &str| {
            incoming
                .fields()
                .iter()
                .position(|field| field.name.eq_ignore_ascii_case(name))
                .unwrap_or(usize::MAX)
        };
        fields.sort_by_key(|field| position(&field.name));
    }
    Schema::new(fields)
}

/// Inspects an existing Parquet, CSV or JSONL directory target (local or remote) to reconcile
/// Hive partition routing and `PathOnlyHive` physical column projection before staging parts.
pub(crate) fn resolve_dataset_existing_layout(
    config: &SinkConfig,
    schema: &Schema,
) -> exn::Result<Option<AppendSchemaDecision>, IoError> {
    if !matches!(
        config.format,
        SinkFormat::Parquet | SinkFormat::Csv | SinkFormat::Jsonl
    ) || config.write_mode == SinkWriteMode::ErrorIfExists
        || config.write_mode == SinkWriteMode::Overwrite && config.partition_by.is_empty()
        || config.is_single_file_target()
    {
        return Ok(None);
    }
    let location = config.target_location();
    if !crate::is_remote_uri(&location) {
        let path = crate::local_path_from_location(&location)?;
        if !path.is_dir()
            || config.format == SinkFormat::Parquet && discover_parquet_files(&path)?.is_empty()
        {
            return Ok(None);
        }
    }
    let declared = resolve_declared_schema(config, None);
    let Some(existing) = ExistingLayout::read(config, schema, declared, None)? else {
        return Ok(None);
    };
    if config.write_mode == SinkWriteMode::Append {
        // Defer incompatible-schema errors to authoritative commit-time validation under the
        // target lock (`commit_local` / `commit_remote`), which cleans up staging atomically.
        return Ok(existing.validate_append(schema, config).ok());
    }
    if matches!(
        existing.partitions.encoding,
        Some(PartitionColumnEncoding::PathOnlyHive | PartitionColumnEncoding::Mixed)
    ) && !config.partition_by.is_empty()
    {
        let non_part =
            crate::dataset_layout::project_non_partition_schema(schema, &config.partition_by);
        return Ok(Some(AppendSchemaDecision {
            effective_partition_by: config.partition_by.clone(),
            strip_partition_columns_in_file: !non_part.is_empty(),
        }));
    }
    Ok(None)
}

fn validate_existing(
    config: &SinkConfig,
    target: &str,
    keys: &[String],
    schema: &Schema,
    declared: Option<&Schema>,
    staged_layouts: &[AppendSchemaDecision],
) -> exn::Result<(), IoError> {
    if keys.is_empty() {
        if config.write_mode == SinkWriteMode::Append {
            if let Some(decl) = declared {
                validate_declared_append(decl, schema, format_label(&config.format))?;
            }
            check_staged_layouts(
                staged_layouts,
                &AppendSchemaDecision {
                    effective_partition_by: config.partition_by.clone(),
                    strip_partition_columns_in_file: false,
                },
            )?;
        }
        return Ok(());
    }
    let goose = config.format == SinkFormat::Goose;
    if config.write_mode == SinkWriteMode::ErrorIfExists {
        let kind = if config.format == SinkFormat::Parquet {
            "Parquet"
        } else if goose {
            "Goose"
        } else {
            "output"
        };
        exn::bail!(IoError::cas_conflict(format!(
            "Target remote path '{}' already contains {kind} files",
            redact_uri(target)
        )));
    }
    if config.write_mode == SinkWriteMode::Append {
        if let Some(decl) = declared {
            validate_declared_append(decl, schema, format_label(&config.format))?;
        }
        if goose {
            let sample = keys
                .iter()
                .max()
                .expect("existing keys are not empty")
                .clone();
            let file =
                crate::goose_db::GooseFile::open_location(&sample, config.credentials.clone())?;
            if !file.schema().same_layout(schema) {
                exn::bail!(IoError::type_mismatch(
                    "Goose APPEND schema does not match the existing remote dataset"
                ));
            }
        } else if let Some(existing) = ExistingLayout::read(config, schema, declared, Some(keys))? {
            let expected = existing.validate_append(schema, config)?;
            check_staged_layouts(staged_layouts, &expected)?;
        } else {
            check_staged_layouts(
                staged_layouts,
                &AppendSchemaDecision {
                    effective_partition_by: config.partition_by.clone(),
                    strip_partition_columns_in_file: false,
                },
            )?;
        }
    }
    Ok(())
}

pub(crate) fn prepare_remote(
    config: &SinkConfig,
    schema: &Schema,
    store: &OpenDalObjectStore,
    target: &str,
) -> exn::Result<(), IoError> {
    let parquet = config.format == SinkFormat::Parquet;
    let goose = config.format == SinkFormat::Goose;
    if config.is_single_file_target() {
        if config.write_mode == SinkWriteMode::Append {
            let ext = config.part_file_extension();
            let hint = if parquet || goose {
                " or Iceberg format"
            } else {
                ""
            };
            exn::bail!(IoError::data_corruption(format!(
                "Cannot APPEND to a single .{ext} file; use a directory target{hint}"
            )));
        }
        if config.write_mode == SinkWriteMode::ErrorIfExists && {
            let io = crate::IoGlobalContext::of(&store.host);
            let st = store.clone();
            let t = target.to_owned();
            crate::object_store::run_io_for_host(
                &store.host,
                &io,
                async move { st.file_len(&t).await },
            )
            .is_ok()
        } {
            let label = if parquet {
                "Parquet file"
            } else if goose {
                "Goose file"
            } else {
                "file"
            };
            exn::bail!(IoError::cas_conflict(format!(
                "Target remote {label} already exists: '{}'",
                redact_uri(target)
            )));
        }
    } else {
        let declared = resolve_declared_schema(config, None);
        validate_existing(
            config,
            target,
            &existing_keys(config, store, target)?,
            schema,
            declared,
            &[],
        )?;
    }
    Ok(())
}

fn empty_append(config: &SinkConfig, target_path: PathBuf) -> SinkCommitSummary {
    SinkCommitSummary {
        target_path,
        format: config.format.clone(),
        write_mode: config.write_mode,
        rows_written: 0,
        files_written: 0,
        bytes_written: 0,
        output_files: Vec::new(),
        snapshot_id: None,
        format_version: None,
        encode_reports: Vec::new(),
    }
}

pub(crate) fn commit_remote(
    host: &Arc<goose_ir::GlobalContext>,
    config: &SinkConfig,
    target_location: &str,
    schema: &Schema,
    staged_files: Vec<StagedDataFile>,
    rules: PublishRules<'_>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let canonical = crate::canonicalize_remote_uri(target_location)?;
    let target_location = canonical.as_str();
    let store = Arc::new(OpenDalObjectStore::from_uri_for_host(
        Arc::clone(host),
        target_location,
        config.credentials.clone(),
    )?);
    let trimmed = target_location.trim_end_matches('/');
    let mut remote_artifacts = RemoteCommitArtifacts::new(Arc::clone(&store));
    let mut preuploaded = BTreeSet::new();
    for uri in staged_files.iter().filter_map(|f| f.remote_uri.as_ref()) {
        preuploaded.insert(uri.clone());
        remote_artifacts.push(uri.clone());
    }
    let parquet = config.format == SinkFormat::Parquet;
    let goose = config.format == SinkFormat::Goose;
    let empty_part = || -> exn::Result<(Vec<u8>, Option<ParquetEncodeReport>), IoError> {
        if parquet {
            let mut writer =
                AdaptiveParquetWriter::new_in_memory(schema, config.encoder.clone(), None)?;
            writer.set_partition_columns(&config.partition_by);
            let (bytes, summary) = writer.finish_to_vec()?;
            Ok((bytes, Some(summary.encode_report)))
        } else if goose {
            let bytes =
                crate::goose_db::empty_goose_file_bytes(schema, &config.goose_write_options())?;
            Ok((bytes, None))
        } else {
            let writer = TextPartWriter::new_in_memory(schema, config)?;
            let (bytes, _, _) = writer.finish_to_vec()?;
            Ok((bytes, None))
        }
    };
    if config.is_single_file_target() {
        return commit_remote_single_file(
            config,
            RemoteSingleFileCommit {
                store: &store,
                target_location,
                trimmed,
                single_label: &format!(".{}", config.part_file_extension()),
                staged_files,
                remote_artifacts,
            },
            || {
                let (bytes, report) = empty_part()?;
                Ok((bytes, report.into_iter().collect()))
            },
        );
    }
    let mut existing_keys = existing_keys(config, &store, trimmed)?;
    existing_keys.retain(|k| !preuploaded.contains(k));
    let declared = resolve_declared_schema(config, rules.declared);
    validate_existing(
        config,
        trimmed,
        &existing_keys,
        schema,
        declared,
        rules.staged_layouts,
    )?;
    if config.write_mode == SinkWriteMode::Append
        && !existing_keys.is_empty()
        && staged_files.is_empty()
    {
        remote_artifacts.disarm();
        return Ok(empty_append(config, PathBuf::from(trimmed)));
    }
    commit_remote_dataset_files(
        config,
        RemoteDatasetCommit {
            store: &store,
            trimmed,
            staged_files,
            existing_keys,
            remote_artifacts,
            allow_empty_part_on_empty: parquet
                || goose
                || config.write_mode != SinkWriteMode::Append,
            keep_encode_reports: parquet,
            keep_existing: rules.keep_existing,
        },
        empty_part,
    )
}

fn first_local_goose_file(dir: &Path) -> exn::Result<Option<PathBuf>, IoError> {
    let mut stack = vec![dir.to_path_buf()];
    let mut found: Option<PathBuf> = None;
    while let Some(cur) = stack.pop() {
        let entries = match crate::local_io::read_dir(&cur) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(crate::local_access_error(&cur, e).into()),
        };
        for entry in entries {
            let entry = entry.map_err(|e| crate::local_access_error(&cur, e))?;
            let path = entry.path();
            let ft = entry
                .file_type()
                .map_err(|e| crate::local_access_error(&path, e))?;
            if entry
                .file_name()
                .to_str()
                .is_some_and(|name| crate::dataset_layout::should_skip_on_read(name, ft.is_dir()))
            {
                continue;
            }
            if ft.is_dir() {
                stack.push(path);
            } else if ft.is_file()
                && path
                    .extension()
                    .and_then(|e| e.to_str())
                    .is_some_and(|e| e.eq_ignore_ascii_case("goose"))
                && found.as_ref().is_none_or(|prev| &path > prev)
            {
                found = Some(path);
            }
        }
    }
    Ok(found)
}

pub(crate) fn commit_local(
    config: &SinkConfig,
    schema: &Schema,
    staged_files: Vec<StagedDataFile>,
    rules: PublishRules<'_>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let target = &config.target_path;
    let parquet = config.format == SinkFormat::Parquet;
    let goose = config.format == SinkFormat::Goose;
    let empty_part = |path: &Path| -> exn::Result<(u64, Option<ParquetEncodeReport>), IoError> {
        if parquet {
            let mut writer = AdaptiveParquetWriter::new(path, schema, config.encoder.clone())?;
            writer.set_partition_columns(&config.partition_by);
            let summary = writer.finish()?;
            Ok((summary.bytes_written, Some(summary.encode_report)))
        } else if goose {
            let summary = crate::goose_db::GooseFile::write_batches(
                path,
                schema,
                &[],
                config.goose_write_options(),
                SinkWriteMode::Overwrite,
            )?;
            Ok((summary.file_bytes, None))
        } else {
            let (_, _, bytes) = TextPartWriter::new_file(path, schema, config)?.finish_file()?;
            Ok((bytes, None))
        }
    };
    if config.is_single_file_target() {
        return commit_local_single_file(
            config,
            staged_files,
            &format!(".{}", config.part_file_extension()),
            |path| {
                let (bytes, report) = empty_part(path)?;
                Ok((bytes, report.into_iter().collect()))
            },
        );
    }
    if try_is_iceberg_table_dir(target)? {
        exn::bail!(IoError::data_corruption(format!(
            "Cannot publish a dataset directory over an Iceberg table: {}",
            target.display()
        )));
    }
    if config.write_mode == SinkWriteMode::ErrorIfExists
        && target.exists()
        && (target.is_file() || !dir_is_empty(target)?)
    {
        exn::bail!(IoError::cas_conflict(format!(
            "Target path already exists and is non-empty: {}",
            target.display()
        )));
    }
    if target.is_file() {
        let message = if (parquet || goose) && config.write_mode == SinkWriteMode::Append {
            "Cannot APPEND to a non-directory file"
        } else {
            "Target directory path is an existing file"
        };
        exn::bail!(IoError::internal(format!(
            "{message}: {}",
            target.display()
        )));
    }
    if config.write_mode == SinkWriteMode::Overwrite {
        validate_local_dir_overwrite_target(config)?;
    }
    if config.write_mode == SinkWriteMode::Append {
        let declared = resolve_declared_schema(config, rules.declared);
        if let Some(decl) = declared {
            validate_declared_append(decl, schema, format_label(&config.format))?;
        }
        let occupied = if !target.exists() {
            check_staged_layouts(
                rules.staged_layouts,
                &AppendSchemaDecision {
                    effective_partition_by: config.partition_by.clone(),
                    strip_partition_columns_in_file: false,
                },
            )?;
            false
        } else if goose {
            let sample = first_local_goose_file(target)?;
            if let Some(sample) = &sample {
                let file = crate::goose_db::GooseFile::open_location(
                    &sample.to_string_lossy(),
                    config.credentials.clone(),
                )?;
                if !file.schema().same_layout(schema) {
                    exn::bail!(IoError::type_mismatch(
                        "Goose APPEND schema does not match the existing dataset"
                    ));
                }
            }
            sample.is_some()
        } else if let Some(existing) = ExistingLayout::read(config, schema, declared, None)? {
            let expected = existing.validate_append(schema, config)?;
            check_staged_layouts(rules.staged_layouts, &expected)?;
            true
        } else {
            check_staged_layouts(
                rules.staged_layouts,
                &AppendSchemaDecision {
                    effective_partition_by: config.partition_by.clone(),
                    strip_partition_columns_in_file: false,
                },
            )?;
            false
        };
        if occupied && staged_files.is_empty() {
            return Ok(empty_append(config, target.clone()));
        }
    }
    commit_local_dir_atomic(
        config,
        staged_files,
        parquet || goose || config.write_mode != SinkWriteMode::Append,
        parquet,
        rules.keep_existing || config.write_mode == SinkWriteMode::Append,
        empty_part,
    )
}

fn collect_local_files_by_extension(
    dir: &Path,
    ext: &str,
    out: &mut Vec<PathBuf>,
) -> exn::Result<(), IoError> {
    let entries = crate::local_io::read_dir(dir).map_err(|e| {
        IoError::internal(format!("Failed to read directory {}: {e}", dir.display()))
    })?;
    for entry in entries {
        let entry = entry.map_err(|e| {
            IoError::internal(format!("Directory entry error in {}: {e}", dir.display()))
        })?;
        let path = entry.path();
        let file_type = entry.file_type().map_err(|e| {
            IoError::internal(format!("Failed to read type of {}: {e}", path.display()))
        })?;
        if entry.file_name().to_str().is_some_and(|name| {
            crate::dataset_layout::should_skip_on_read(name, file_type.is_dir())
        }) {
            continue;
        }
        if file_type.is_dir() {
            collect_local_files_by_extension(&path, ext, out)?;
        } else if file_type.is_file()
            && path
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| crate::dataset_layout::matches_dataset_extension(e, ext))
        {
            out.push(path);
        }
    }
    Ok(())
}

/// Recursively discovers all `.parquet` files under `path` (or returns `[path]` if it is a
/// single `.parquet` file), skipping hidden/staging directories (`.goose-tmp-*`, etc.),
/// in deterministic sorted order.
pub fn discover_parquet_files(path: &Path) -> exn::Result<Vec<PathBuf>, IoError> {
    if !path.exists() {
        return Err(exn::Exn::new(IoError::internal(format!(
            "Path does not exist: {}",
            path.display()
        ))));
    }
    if path.is_file() {
        if path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|e| crate::dataset_layout::matches_dataset_extension(e, "parquet"))
        {
            return Ok(vec![path.to_path_buf()]);
        }
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "File is not a .parquet file: {}",
            path.display()
        ))));
    }
    let mut files = Vec::new();
    collect_local_files_by_extension(path, "parquet", &mut files)?;
    files.sort();
    Ok(files)
}
