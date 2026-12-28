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

//! Snapshot row builders for the built-in read-only `system` metadata views.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::path::Path;

use goose_io::AvroTableSource;
use goose_io::GooseTableSource;
use goose_io::IcebergTableSource;
use goose_io::MemoryTableSource;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_io::TextFormat;
use goose_io::TextTableSource;
use goose_io::iceberg::IcebergTableMetadata;
use goose_io::mounts::MountKind;
use goose_io::mounts::MountSpec;
use goose_io::workspace::TableFormatSpec;
use goose_ir::AggFunc;
use goose_ir::ScalarValue;
use goose_ir::WindowFunc;
use goose_sql::FuncRegistry;
use goose_sql::SinkTableTarget;
use goose_sql::TABLE_FUNCTIONS;

use super::SessionContext;
use super::information_schema::MetadataScanScope;
use super::information_schema::relation_coordinates;
use super::sandbox::SessionSettingRow;
use crate::DataFrameError;

pub(super) fn catalogs_rows(ctx: &SessionContext) -> Vec<Vec<ScalarValue>> {
    let mut rows: Vec<Vec<ScalarValue>> = ctx
        .runtime
        .mounts()
        .catalogs()
        .filter(|mount| ctx.visible_mount(mount))
        .map(|mount| {
            vec![
                ScalarValue::Utf8(mount.alias.clone()),
                ScalarValue::Utf8(mount.catalog_type().to_owned()),
                ScalarValue::Boolean(mount.read_only),
            ]
        })
        .collect();
    if ctx.runtime.mounts().resolve("memory").is_none() {
        rows.push(vec![
            ScalarValue::Utf8("memory".into()),
            ScalarValue::Utf8("memory".into()),
            ScalarValue::Boolean(ctx.is_read_only()),
        ]);
        rows.sort_by(|a, b| match (&a[0], &b[0]) {
            (ScalarValue::Utf8(x), ScalarValue::Utf8(y)) => x.cmp(y),
            _ => std::cmp::Ordering::Equal,
        });
    }
    rows
}

pub(super) fn views_rows(
    ctx: &SessionContext,
    scope: &MetadataScanScope,
) -> exn::Result<Vec<Vec<ScalarValue>>, DataFrameError> {
    let text = ScalarValue::Utf8;
    let mut rows = Vec::new();
    for m in
        ctx.runtime.mounts().catalogs().filter(|m| {
            ctx.visible_mount(m) && scope.catalog.as_deref().is_none_or(|c| m.alias == c)
        })
    {
        let ns_filter = scope.schema.as_deref().map(|s| s.replace('.', "\x1f"));
        let entries = match ctx.catalog_views(&m.alias, ns_filter.as_deref()) {
            Ok(entries) => entries,
            Err(err)
                if scope.schema.is_some() && err.code == goose_ir::ErrorCode::TableNotFound =>
            {
                continue;
            }
            Err(err) if scope.catalog.is_some() => return Err(err),
            Err(_) => continue,
        };
        for (view_name, ns) in entries {
            if !ns.is_empty() {
                rows.push(vec![
                    text(m.alias.clone()),
                    text(ns.replace('\x1f', ".")),
                    text(view_name),
                ]);
            }
        }
    }
    if scope.catalog.as_deref().is_none_or(|c| c == "memory") {
        let metadata =
            ctx.catalog_metadata_scoped(Some("memory"), scope.schema.as_deref(), false)?;
        for (parts, _schema) in metadata.tables {
            let Some((catalog, namespace, table, path)) = relation_coordinates(ctx, &parts) else {
                continue;
            };
            if path.is_empty() && ctx.view_schema(table).is_some() {
                rows.push(vec![
                    text(catalog.to_owned()),
                    text(namespace),
                    text(table.to_owned()),
                ]);
            }
        }
    }
    Ok(rows)
}

pub(super) fn table_format_and_read_only(
    ctx: &SessionContext,
    parts: &[String],
    path: &[String],
    table: &str,
    is_view: bool,
    target: Option<&SinkTableTarget>,
) -> (String, bool) {
    if path.is_empty() {
        let ws_table = ctx
            .runtime
            .workspace()
            .and_then(|spec| spec.tables.get(table));
        let read_only = ctx.is_read_only() || ws_table.is_some_and(|t| t.read_only);
        if is_view {
            return ("view".into(), read_only);
        }
        if let Some(TableFormatSpec::Plugin { driver, .. }) = ws_table.map(|t| &t.format) {
            return (driver.to_ascii_lowercase(), read_only);
        }
        if let Some(target) = target {
            return (target.format.as_str().to_ascii_lowercase(), read_only);
        }
        let format = ctx
            .registered_source(table)
            .map(|src| detect_source_format(ctx, src.as_ref(), None, None))
            .unwrap_or_else(|| "memory".into());
        return (format, read_only);
    }

    let Some((catalog, namespaces)) = path.split_first() else {
        return ("memory".into(), ctx.is_read_only());
    };
    let Some(mount) = ctx.runtime.mounts().resolve(catalog) else {
        return ("custom".into(), ctx.is_read_only());
    };
    let read_only = ctx.is_read_only() || mount.read_only;
    let format = match mount.kind {
        MountKind::IcebergRest => "iceberg".into(),
        MountKind::Iceberg => {
            let ns = (!namespaces.is_empty()).then(|| namespaces.join("\x1f"));
            let id = super::runtime::directory_table_id(ns.as_deref(), table);
            ctx.mount_credentials(mount, &mount.source)
                .and_then(|creds| {
                    goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                        &mount.source,
                        creds,
                    )
                })
                .and_then(|cat| cat.load_table_pointer(&id.namespace, &id.name))
                .ok()
                .flatten()
                .map(|(_, ptr)| ptr.format().to_ascii_lowercase())
                .unwrap_or_else(|| "iceberg".into())
        }
        MountKind::Sample => "sample".into(),
        MountKind::Directory => {
            let ns = (!namespaces.is_empty()).then(|| namespaces.join("."));
            let full = parts.join(".");
            ctx.inspect_mount_table(catalog, ns.as_deref(), table, &full)
                .ok()
                .flatten()
                .map(|resolved| {
                    detect_source_format(
                        ctx,
                        resolved.source.as_ref(),
                        Some(mount),
                        Some(&resolved.location),
                    )
                })
                .unwrap_or_else(|| "directory".into())
        }
    };
    (format, read_only)
}

fn detect_source_format(
    ctx: &SessionContext,
    source: &dyn TableSource,
    mount: Option<&MountSpec>,
    location: Option<&str>,
) -> String {
    let any = source.as_any();
    if any.is::<IcebergTableSource>() {
        return "iceberg".into();
    }
    if any.is::<ParquetTableSource>() {
        return "parquet".into();
    }
    if any.is::<GooseTableSource>() {
        return "goose".into();
    }
    if let Some(text) = any.downcast_ref::<TextTableSource>() {
        return match text.format() {
            TextFormat::Csv => "csv",
            TextFormat::Tsv => "tsv",
            TextFormat::Jsonl => "jsonl",
        }
        .into();
    }
    if any.is::<AvroTableSource>() {
        return "avro".into();
    }
    if mount.is_some_and(|m| m.kind == MountKind::Sample) {
        return "sample".into();
    }
    if let Some(ext) = location.and_then(custom_location_extension) {
        return ctx
            .format_driver(ext)
            .map(|driver| driver.name().to_ascii_lowercase())
            .unwrap_or_else(|| ext.to_ascii_lowercase());
    }
    if any.is::<MemoryTableSource>() {
        return "memory".into();
    }
    "custom".into()
}

fn custom_location_extension(location: &str) -> Option<&str> {
    let leaf = location
        .trim_end_matches(['/', '\\'])
        .rsplit(['/', '\\'])
        .next()?;
    let (_, ext) = leaf.rsplit_once('.')?;
    (!ext.is_empty()
        && !matches!(
            ext.to_ascii_lowercase().as_str(),
            "parquet" | "goose" | "csv" | "tsv" | "jsonl" | "ndjson" | "json" | "avro"
        ))
    .then_some(ext)
}

pub(super) fn table_properties_rows(
    ctx: &SessionContext,
    scope: &MetadataScanScope,
) -> exn::Result<Vec<Vec<ScalarValue>>, DataFrameError> {
    let mut entries: BTreeMap<(String, String, String, String), String> = BTreeMap::new();

    for mount in
        ctx.runtime.mounts().catalogs().filter(|m| {
            ctx.visible_mount(m) && scope.catalog.as_deref().is_none_or(|c| m.alias == c)
        })
    {
        // One unavailable mount must not hide the remaining catalogs.
        let Ok(views) = ctx.catalog_view_properties(&mount.alias) else {
            continue;
        };
        for entry in views {
            for (k, v) in entry.properties {
                entries.insert(
                    (
                        mount.alias.clone(),
                        entry.schema_name.clone(),
                        entry.view_name.clone(),
                        k,
                    ),
                    v,
                );
            }
        }
    }

    let metadata =
        ctx.catalog_metadata_scoped(scope.catalog.as_deref(), scope.schema.as_deref(), true)?;
    for (parts, _schema) in metadata.tables {
        let Some((catalog, schema_name, table, path)) = relation_coordinates(ctx, &parts) else {
            continue;
        };
        if path.is_empty() {
            if ctx.view_schema(table).is_some() {
                continue;
            }
            if let Some(TableFormatSpec::Plugin { options, .. }) = ctx
                .runtime
                .workspace()
                .and_then(|spec| spec.tables.get(table))
                .map(|t| &t.format)
            {
                for (k, v) in options {
                    if let Ok(val) = goose_io::workspace::scalar_text(v) {
                        entries.insert(
                            (
                                catalog.to_owned(),
                                schema_name.clone(),
                                table.to_owned(),
                                k.clone(),
                            ),
                            val,
                        );
                    }
                }
            } else if let Some(target) = ctx.registered_target(table)
                && target.format.custom_driver().is_some()
            {
                for (k, v) in target.options.format_options {
                    entries.insert(
                        (catalog.to_owned(), schema_name.clone(), table.to_owned(), k),
                        v,
                    );
                }
            }
            if let Some(src) = ctx.registered_source(table)
                && let Some(iceberg) = src.as_any().downcast_ref::<IcebergTableSource>()
            {
                for (k, v) in load_iceberg_properties(iceberg) {
                    entries.insert(
                        (catalog.to_owned(), schema_name.clone(), table.to_owned(), k),
                        v,
                    );
                }
            }
            continue;
        }

        let Some((catalog_alias, namespaces)) = path.split_first() else {
            continue;
        };
        let Some(mount) = ctx.runtime.mounts().resolve(catalog_alias) else {
            continue;
        };
        if mount.kind == MountKind::Sample {
            continue;
        }
        let sep = if mount.kind == MountKind::Directory {
            "."
        } else {
            "\x1f"
        };
        let ns = (!namespaces.is_empty()).then(|| namespaces.join(sep));
        if mount.kind == MountKind::Iceberg {
            let id = super::runtime::directory_table_id(ns.as_deref(), table);
            if let Ok(Some((
                _,
                goose_io::iceberg::s3_cas_catalog::CatalogTablePointer::Generic(generic),
            ))) = ctx
                .mount_credentials(mount, &mount.source)
                .and_then(|creds| {
                    goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                        &mount.source,
                        creds,
                    )
                })
                .and_then(|cat| cat.load_table_pointer(&id.namespace, &id.name))
            {
                for (k, v) in generic.properties {
                    entries.insert(
                        (catalog.to_owned(), schema_name.clone(), table.to_owned(), k),
                        v,
                    );
                }
                continue;
            }
        }
        let full = parts.join(".");
        let Ok(Some(resolved)) =
            ctx.inspect_mount_table(catalog_alias, ns.as_deref(), table, &full)
        else {
            continue;
        };
        if let Some(iceberg) = resolved
            .source
            .as_any()
            .downcast_ref::<IcebergTableSource>()
        {
            for (k, v) in load_iceberg_properties(iceberg) {
                entries.insert(
                    (catalog.to_owned(), schema_name.clone(), table.to_owned(), k),
                    v,
                );
            }
        }
    }

    let text = ScalarValue::Utf8;
    Ok(entries
        .into_iter()
        .map(|((catalog, schema_name, table, key), value)| {
            vec![
                text(catalog),
                text(schema_name),
                text(table),
                text(key),
                text(value),
            ]
        })
        .collect())
}

fn load_iceberg_properties(iceberg: &IcebergTableSource) -> HashMap<String, String> {
    let loaded = match (iceberg.object_store(), iceberg.metadata_location()) {
        (Some(store), Some(loc)) => IcebergTableMetadata::load_from_store(store, loc),
        (None, Some(loc)) => IcebergTableMetadata::load_from_file(Path::new(loc)),
        _ => IcebergTableMetadata::load_from_table_dir(iceberg.table_dir()),
    };
    loaded.map(|meta| meta.properties).unwrap_or_default()
}

pub(super) fn settings_rows(ctx: &SessionContext) -> Vec<Vec<ScalarValue>> {
    ctx.session_settings()
        .into_iter()
        .map(SessionSettingRow::into_scalars)
        .collect()
}

pub(super) fn functions_rows() -> Vec<Vec<ScalarValue>> {
    let registry = FuncRegistry::get();
    let mut entries: BTreeMap<(String, &'static str), String> = BTreeMap::new();

    for entry in registry.sql_scalars() {
        for &raw_name in std::iter::once(&entry.sig.name).chain(entry.aliases.iter()) {
            let name = raw_name.to_ascii_lowercase();
            let sig = format_arity_signature(&name, entry.sig.min_args, entry.sig.max_args);
            entries.insert((name, "scalar"), sig);
        }
    }

    for desc in registry.sql_aggregates() {
        for &raw_name in std::iter::once(&desc.name).chain(desc.aliases.iter()) {
            let name = raw_name.to_ascii_lowercase();
            let sig = format_aggregate_signature(&name, desc.func);
            entries.insert((name, "aggregate"), sig);
        }
    }

    for desc in registry.windows().filter(|d| d.func.aggregate().is_none()) {
        for &raw_name in std::iter::once(&desc.name).chain(desc.aliases.iter()) {
            let name = raw_name.to_ascii_lowercase();
            let sig = format_window_signature(&name, desc.func);
            entries.insert((name, "window"), sig);
        }
    }

    for tf in TABLE_FUNCTIONS {
        entries.insert(
            (tf.name.to_ascii_lowercase(), "table"),
            tf.signatures.to_owned(),
        );
    }

    let text = ScalarValue::Utf8;
    entries
        .into_iter()
        .map(|((name, kind), sig)| vec![text(name), text(kind.into()), text(sig)])
        .collect()
}

fn format_arity_signature(name: &str, min_args: usize, max_args: Option<usize>) -> String {
    match max_args {
        Some(0) => format!("{name}()"),
        Some(max) if max == min_args => {
            let args = (1..=min_args)
                .map(|i| format!("arg{i}"))
                .collect::<Vec<_>>()
                .join(", ");
            format!("{name}({args})")
        }
        Some(max) => {
            let mut optional = String::new();
            for i in ((min_args + 1)..=max).rev() {
                let prefix = if i == 1 { "" } else { ", " };
                optional = if optional.is_empty() {
                    format!("[{prefix}arg{i}]")
                } else {
                    format!("[{prefix}arg{i} {optional}]")
                };
            }
            if min_args == 0 {
                format!("{name}({optional})")
            } else {
                let req = (1..=min_args)
                    .map(|i| format!("arg{i}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("{name}({req} {optional})")
            }
        }
        None if min_args == 0 => format!("{name}([arg1, ...])"),
        None => {
            let req = (1..=min_args)
                .map(|i| format!("arg{i}"))
                .collect::<Vec<_>>()
                .join(", ");
            format!("{name}({req} [, ...])")
        }
    }
}

fn format_aggregate_signature(name: &str, func: AggFunc) -> String {
    match func {
        AggFunc::Count => format!("{name}() | {name}(arg1)"),
        AggFunc::StringAgg | AggFunc::ApproxCountDistinct => {
            format_arity_signature(name, 1, Some(2))
        }
        AggFunc::Corr
        | AggFunc::CovarPop
        | AggFunc::CovarSamp
        | AggFunc::ArgMax
        | AggFunc::ArgMin
        | AggFunc::JsonObjectAgg
        | AggFunc::ApproxPercentile
        | AggFunc::ApproxQuantile
        | AggFunc::ApproxQuantiles => format_arity_signature(name, 2, Some(2)),
        AggFunc::PercentileCont | AggFunc::PercentileDisc => {
            format!("{name}(fraction) WITHIN GROUP (ORDER BY arg1)")
        }
        AggFunc::Mode => format!("{name}() WITHIN GROUP (ORDER BY arg1)"),
        _ => format_arity_signature(name, 1, Some(1)),
    }
}

fn format_window_signature(name: &str, func: WindowFunc) -> String {
    let (min, max) = match func {
        WindowFunc::RowNumber
        | WindowFunc::Rank
        | WindowFunc::DenseRank
        | WindowFunc::PercentRank
        | WindowFunc::CumeDist => (0, Some(0)),
        WindowFunc::Ntile | WindowFunc::FirstValue | WindowFunc::LastValue => (1, Some(1)),
        WindowFunc::NthValue => (2, Some(2)),
        WindowFunc::Lag | WindowFunc::Lead => (1, Some(3)),
        _ => (1, Some(1)),
    };
    format_arity_signature(name, min, max)
}
