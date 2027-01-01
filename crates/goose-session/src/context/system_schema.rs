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

use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::WindowFunc;
use goose_lakehouse::iceberg::IcebergTableMetadata;
use goose_lakehouse::mounts::MountKind;
use goose_lakehouse::mounts::MountSpec;
use goose_lakehouse::workspace::TableFormatSpec;
use goose_sql::FuncRegistry;
use goose_sql::SinkTableTarget;
use goose_sql::TABLE_FUNCTIONS;
use goose_vector::source::TableStorage;

use crate::DataFrameError;
use crate::context::SessionContext;
use crate::context::information_schema::MetadataScanScope;
use crate::context::information_schema::relation_coordinates;
use crate::context::runtime::MetadataScanKind;
use crate::context::sandbox::SessionSettingRow;

pub(crate) fn catalogs_rows(ctx: &SessionContext) -> Vec<Vec<ScalarValue>> {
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

pub(crate) fn views_rows(
    ctx: &SessionContext,
    scope: &MetadataScanScope,
) -> exn::Result<Vec<Vec<ScalarValue>>, DataFrameError> {
    let text = ScalarValue::Utf8;
    let metadata = ctx.catalog_metadata_scoped(
        scope.catalog.as_deref(),
        scope.schema.as_deref(),
        MetadataScanKind::ViewsOnly,
    )?;
    let mut rows = Vec::with_capacity(metadata.views.len());
    for parts in metadata.views {
        let Some((catalog, namespace, table, _)) = relation_coordinates(ctx, &parts) else {
            continue;
        };
        rows.push(vec![
            text(catalog.to_owned()),
            text(namespace),
            text(table.to_owned()),
        ]);
    }
    Ok(rows)
}

pub(crate) fn table_format_and_read_only(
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
    if is_view {
        return ("view".into(), read_only);
    }
    let format = match mount.kind {
        MountKind::IcebergRest => "iceberg".into(),
        MountKind::Iceberg => {
            let id = crate::context::runtime::directory_table_id(
                (!namespaces.is_empty()).then_some(namespaces),
                table,
            );
            ctx.mount_credentials(mount, &mount.source)
                .and_then(|creds| {
                    goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open_for_global(
                        ctx.global_context(),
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
            let full = goose_ir::RelationRef::format_parts(parts.iter().map(String::as_str));
            ctx.inspect_mount_table_parts(
                catalog,
                (!namespaces.is_empty()).then_some(namespaces),
                table,
                &full,
            )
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
    let storage = source.storage();
    if !matches!(storage, TableStorage::Memory | TableStorage::External) {
        return storage.format_name().into();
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
    if matches!(storage, TableStorage::Memory) {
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

pub(crate) fn table_properties_rows(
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

    let metadata = ctx.catalog_metadata_scoped(
        scope.catalog.as_deref(),
        scope.schema.as_deref(),
        MetadataScanKind::WithSchemas,
    )?;
    for (parts, _schema) in metadata.tables {
        if metadata.views.contains(&parts) {
            continue;
        }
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
                    if let Ok(val) = goose_lakehouse::workspace::scalar_text(v) {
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
            if let Some(src) = ctx.registered_source(table) {
                for (k, v) in load_iceberg_properties(ctx, src.as_ref()) {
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
        if mount.kind == MountKind::Iceberg {
            let id = crate::context::runtime::directory_table_id(
                (!namespaces.is_empty()).then_some(namespaces),
                table,
            );
            if let Ok(Some((
                _,
                goose_lakehouse::iceberg::s3_cas_catalog::CatalogTablePointer::Generic(generic),
            ))) = ctx
                .mount_credentials(mount, &mount.source)
                .and_then(|creds| {
                    goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open_for_global(
                        ctx.global_context(),
                        &mount.source,
                        creds,
                    )
                })
                .and_then(|cat| cat.load_table_pointer(&id.namespace, &id.name))
            {
                for (k, v) in generic.properties {
                    if goose_io::dataset_layout::is_reserved_generic_table_property(&k) {
                        continue;
                    }
                    entries.insert(
                        (catalog.to_owned(), schema_name.clone(), table.to_owned(), k),
                        v,
                    );
                }
                continue;
            }
        }
        let full = goose_ir::RelationRef::format_parts(parts.iter().map(String::as_str));
        let Ok(Some(resolved)) = ctx.inspect_mount_table_parts(
            catalog_alias,
            (!namespaces.is_empty()).then_some(namespaces),
            table,
            &full,
        ) else {
            continue;
        };
        for (k, v) in load_iceberg_properties(ctx, resolved.source.as_ref()) {
            entries.insert(
                (catalog.to_owned(), schema_name.clone(), table.to_owned(), k),
                v,
            );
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

fn load_iceberg_properties(
    ctx: &SessionContext,
    source: &dyn TableSource,
) -> HashMap<String, String> {
    let TableStorage::Iceberg {
        location,
        metadata_location,
        ..
    } = source.storage()
    else {
        return HashMap::new();
    };
    let target = metadata_location.unwrap_or(location);
    let loaded = if goose_io::is_remote_uri(target) {
        let wire = StorageCredentials::from_wire_entries(source.storage_credentials_wire())
            .ok()
            .map(|c| c.with_location_policy(ctx.location_policy().clone()));
        let creds = match wire {
            Some(c) if !c.is_empty() => Ok(c),
            _ => ctx.credentials_for_location(target),
        };
        creds
            .and_then(|c| goose_io::open_store_for_location(target, c))
            .and_then(|store| IcebergTableMetadata::load_from_store(&store, target))
    } else if let Some(loc) = metadata_location {
        goose_io::local_path_from_location(loc)
            .and_then(|path| IcebergTableMetadata::load_from_file(&path))
    } else {
        goose_io::local_path_from_location(location)
            .and_then(|path| IcebergTableMetadata::load_from_table_dir(&path))
    };
    loaded.map(|meta| meta.properties).unwrap_or_default()
}

pub(crate) fn settings_rows(ctx: &SessionContext) -> Vec<Vec<ScalarValue>> {
    ctx.session_settings()
        .into_iter()
        .map(SessionSettingRow::into_scalars)
        .collect()
}

pub(crate) fn functions_rows() -> Vec<Vec<ScalarValue>> {
    let registry = FuncRegistry::get();
    let mut entries: BTreeMap<(String, &'static str), String> = BTreeMap::new();

    for entry in registry.sql_scalars() {
        for &raw_name in std::iter::once(&entry.sig.name).chain(entry.aliases.iter()) {
            let name = raw_name.to_ascii_lowercase();
            let sig = format_arity_signature(&name, entry.sig.min_args, entry.sig.max_args);
            entries.insert((name, "scalar"), sig);
        }
    }

    for compat in goose_sql::COMPAT_SQL_SCALARS {
        let name = compat.name.to_ascii_lowercase();
        let sig = format_arity_signature(&name, compat.min_args, compat.max_args);
        entries.insert((name, "scalar"), sig);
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

const PG_CATALOG_NAMESPACE_OID: i32 = 11;
const INFO_SCHEMA_NAMESPACE_OID: i32 = 12_000;
const SYSTEM_NAMESPACE_OID: i32 = 12_001;
const PG_DEFAULT_OWNER_OID: i32 = 10;
const PG_HEAP_AM_OID: i32 = 2;
const PG_BTREE_AM_OID: i32 = 403;
const PG_FIRST_NORMAL_OID: u32 = 16_384;
const PG_USER_OID_SPAN: u32 = (i32::MAX as u32) - PG_FIRST_NORMAL_OID;

fn stable_pg_oid(domain: &str, parts: &[&str]) -> i32 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for segment in std::iter::once(&domain).chain(parts.iter()) {
        for &byte in segment.as_bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        hash ^= 0x1f;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let folded = ((hash >> 32) as u32) ^ (hash as u32);
    (PG_FIRST_NORMAL_OID + (folded % PG_USER_OID_SPAN)) as i32
}

fn pg_namespace_oid(nspname: &str) -> i32 {
    match nspname {
        "pg_catalog" => PG_CATALOG_NAMESPACE_OID,
        "information_schema" => INFO_SCHEMA_NAMESPACE_OID,
        "system" => SYSTEM_NAMESPACE_OID,
        other => stable_pg_oid("pg_namespace", &[other]),
    }
}

fn pg_relation_oid(catalog: &str, nspname: &str, relname: &str) -> i32 {
    stable_pg_oid("pg_class", &[catalog, nspname, relname])
}

struct PgTypeSpec {
    oid: i32,
    typname: &'static str,
    typlen: i16,
    typbyval: bool,
    typcategory: &'static str,
    typelem: i32,
    typarray: i32,
}

const PG_TYPES: &[PgTypeSpec] = &[
    PgTypeSpec {
        oid: 16,
        typname: "bool",
        typlen: 1,
        typbyval: true,
        typcategory: "B",
        typelem: 0,
        typarray: 1000,
    },
    PgTypeSpec {
        oid: 17,
        typname: "bytea",
        typlen: -1,
        typbyval: false,
        typcategory: "U",
        typelem: 0,
        typarray: 1001,
    },
    PgTypeSpec {
        oid: 19,
        typname: "name",
        typlen: 64,
        typbyval: false,
        typcategory: "S",
        typelem: 0,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 20,
        typname: "int8",
        typlen: 8,
        typbyval: true,
        typcategory: "N",
        typelem: 0,
        typarray: 1016,
    },
    PgTypeSpec {
        oid: 21,
        typname: "int2",
        typlen: 2,
        typbyval: true,
        typcategory: "N",
        typelem: 0,
        typarray: 1005,
    },
    PgTypeSpec {
        oid: 23,
        typname: "int4",
        typlen: 4,
        typbyval: true,
        typcategory: "N",
        typelem: 0,
        typarray: 1007,
    },
    PgTypeSpec {
        oid: 25,
        typname: "text",
        typlen: -1,
        typbyval: false,
        typcategory: "S",
        typelem: 0,
        typarray: 1009,
    },
    PgTypeSpec {
        oid: 26,
        typname: "oid",
        typlen: 4,
        typbyval: true,
        typcategory: "N",
        typelem: 0,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 114,
        typname: "json",
        typlen: -1,
        typbyval: false,
        typcategory: "U",
        typelem: 0,
        typarray: 199,
    },
    PgTypeSpec {
        oid: 199,
        typname: "_json",
        typlen: -1,
        typbyval: false,
        typcategory: "A",
        typelem: 114,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 700,
        typname: "float4",
        typlen: 4,
        typbyval: true,
        typcategory: "N",
        typelem: 0,
        typarray: 1021,
    },
    PgTypeSpec {
        oid: 701,
        typname: "float8",
        typlen: 8,
        typbyval: true,
        typcategory: "N",
        typelem: 0,
        typarray: 1022,
    },
    PgTypeSpec {
        oid: 705,
        typname: "unknown",
        typlen: -2,
        typbyval: false,
        typcategory: "X",
        typelem: 0,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 1000,
        typname: "_bool",
        typlen: -1,
        typbyval: false,
        typcategory: "A",
        typelem: 16,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 1001,
        typname: "_bytea",
        typlen: -1,
        typbyval: false,
        typcategory: "A",
        typelem: 17,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 1005,
        typname: "_int2",
        typlen: -1,
        typbyval: false,
        typcategory: "A",
        typelem: 21,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 1007,
        typname: "_int4",
        typlen: -1,
        typbyval: false,
        typcategory: "A",
        typelem: 23,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 1009,
        typname: "_text",
        typlen: -1,
        typbyval: false,
        typcategory: "A",
        typelem: 25,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 1015,
        typname: "_varchar",
        typlen: -1,
        typbyval: false,
        typcategory: "A",
        typelem: 1043,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 1016,
        typname: "_int8",
        typlen: -1,
        typbyval: false,
        typcategory: "A",
        typelem: 20,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 1021,
        typname: "_float4",
        typlen: -1,
        typbyval: false,
        typcategory: "A",
        typelem: 700,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 1022,
        typname: "_float8",
        typlen: -1,
        typbyval: false,
        typcategory: "A",
        typelem: 701,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 1042,
        typname: "bpchar",
        typlen: -1,
        typbyval: false,
        typcategory: "S",
        typelem: 0,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 1043,
        typname: "varchar",
        typlen: -1,
        typbyval: false,
        typcategory: "S",
        typelem: 0,
        typarray: 1015,
    },
    PgTypeSpec {
        oid: 1082,
        typname: "date",
        typlen: 4,
        typbyval: true,
        typcategory: "D",
        typelem: 0,
        typarray: 1182,
    },
    PgTypeSpec {
        oid: 1114,
        typname: "timestamp",
        typlen: 8,
        typbyval: true,
        typcategory: "D",
        typelem: 0,
        typarray: 1115,
    },
    PgTypeSpec {
        oid: 1115,
        typname: "_timestamp",
        typlen: -1,
        typbyval: false,
        typcategory: "A",
        typelem: 1114,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 1182,
        typname: "_date",
        typlen: -1,
        typbyval: false,
        typcategory: "A",
        typelem: 1082,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 1184,
        typname: "timestamptz",
        typlen: 8,
        typbyval: true,
        typcategory: "D",
        typelem: 0,
        typarray: 1185,
    },
    PgTypeSpec {
        oid: 1185,
        typname: "_timestamptz",
        typlen: -1,
        typbyval: false,
        typcategory: "A",
        typelem: 1184,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 1231,
        typname: "_numeric",
        typlen: -1,
        typbyval: false,
        typcategory: "A",
        typelem: 1700,
        typarray: 0,
    },
    PgTypeSpec {
        oid: 1700,
        typname: "numeric",
        typlen: -1,
        typbyval: false,
        typcategory: "N",
        typelem: 0,
        typarray: 1231,
    },
    PgTypeSpec {
        oid: 3802,
        typname: "jsonb",
        typlen: -1,
        typbyval: false,
        typcategory: "U",
        typelem: 0,
        typarray: 3807,
    },
    PgTypeSpec {
        oid: 3807,
        typname: "_jsonb",
        typlen: -1,
        typbyval: false,
        typcategory: "A",
        typelem: 3802,
        typarray: 0,
    },
];

fn pg_attr_type_info(dt: &DataType) -> (i32, i16, i32, bool, &'static str, &'static str) {
    match dt {
        DataType::Boolean => (16, 1, -1, true, "c", "p"),
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => (21, 2, -1, true, "s", "p"),
        DataType::Int32 | DataType::UInt16 => (23, 4, -1, true, "i", "p"),
        DataType::Int64 | DataType::UInt32 => (20, 8, -1, true, "d", "p"),
        DataType::Float32 => (700, 4, -1, true, "i", "p"),
        DataType::Float64 => (701, 8, -1, true, "d", "p"),
        DataType::Decimal(p, s) => {
            let typmod = if *s >= 0 {
                ((i32::from(*p) << 16) | i32::from(*s)) + 4
            } else {
                -1
            };
            (1700, -1, typmod, false, "i", "m")
        }
        DataType::UInt64 => (1700, -1, -1, false, "i", "m"),
        DataType::Binary => (17, -1, -1, false, "i", "x"),
        DataType::Variant => (114, -1, -1, false, "i", "x"),
        DataType::Date32 => (1082, 4, -1, true, "i", "p"),
        DataType::TimestampMicros => (1184, 8, -1, true, "d", "p"),
        DataType::Null => (705, -2, -1, false, "c", "p"),
        _ => (25, -1, -1, false, "i", "x"),
    }
}

pub(crate) fn pg_namespace_rows(
    ctx: &SessionContext,
) -> exn::Result<Vec<Vec<ScalarValue>>, DataFrameError> {
    let mut names: std::collections::BTreeSet<String> = [
        "pg_catalog".to_owned(),
        "information_schema".to_owned(),
        "system".to_owned(),
    ]
    .into_iter()
    .collect();

    if match ctx.runtime.database() {
        Some(db) => {
            ctx.runtime.mounts().resolve(db).is_some_and(|m| {
                ctx.visible_mount(m) && m.check_caller(ctx.caller.as_ref()).is_ok()
            })
        }
        None => true,
    } {
        names.insert(ctx.current_schema_name());
    }

    for (_, schema_name) in ctx.catalog_schemas(None)? {
        if !schema_name.is_empty() {
            names.insert(schema_name);
        }
    }

    Ok(names
        .into_iter()
        .map(|nspname| {
            let oid = pg_namespace_oid(&nspname);
            vec![
                ScalarValue::Int32(oid),
                ScalarValue::Utf8(nspname),
                ScalarValue::Int32(PG_DEFAULT_OWNER_OID),
                ScalarValue::Null(DataType::Utf8),
            ]
        })
        .collect())
}

pub(crate) fn pg_type_rows() -> Vec<Vec<ScalarValue>> {
    PG_TYPES
        .iter()
        .map(|spec| {
            vec![
                ScalarValue::Int32(spec.oid),
                ScalarValue::Utf8(spec.typname.to_owned()),
                ScalarValue::Int32(PG_CATALOG_NAMESPACE_OID),
                ScalarValue::Int32(PG_DEFAULT_OWNER_OID),
                ScalarValue::Int16(spec.typlen),
                ScalarValue::Boolean(spec.typbyval),
                ScalarValue::Utf8("b".to_owned()),
                ScalarValue::Utf8(spec.typcategory.to_owned()),
                ScalarValue::Boolean(true),
                ScalarValue::Utf8(",".to_owned()),
                ScalarValue::Int32(0),
                ScalarValue::Int32(spec.typelem),
                ScalarValue::Int32(spec.typarray),
                ScalarValue::Int32(0),
                ScalarValue::Int32(-1),
                ScalarValue::Boolean(false),
            ]
        })
        .collect()
}

pub(crate) fn pg_class_rows(
    ctx: &SessionContext,
) -> exn::Result<Vec<Vec<ScalarValue>>, DataFrameError> {
    let metadata = ctx.catalog_metadata_scoped(None, None, MetadataScanKind::WithSchemas)?;
    let mut rows = Vec::with_capacity(metadata.tables.len());
    for (parts, schema) in metadata.tables {
        let Some((catalog, namespace, table, path)) = relation_coordinates(ctx, &parts) else {
            continue;
        };
        let is_view = metadata.views.contains(&parts);
        let temporary = !is_view
            && path.is_empty()
            && ctx
                .registered_target(table)
                .is_some_and(|t| t.format == goose_ir::SinkFormat::Memory);
        let oid = pg_relation_oid(catalog, &namespace, table);
        let relnamespace = pg_namespace_oid(&namespace);
        let relam = if is_view { 0 } else { PG_HEAP_AM_OID };
        let relpersistence = if temporary { "t" } else { "p" };
        let relkind = if is_view { "v" } else { "r" };
        let relnatts = i16::try_from(schema.len()).unwrap_or(i16::MAX);
        rows.push(vec![
            ScalarValue::Int32(oid),
            ScalarValue::Utf8(table.to_owned()),
            ScalarValue::Int32(relnamespace),
            ScalarValue::Int32(0),
            ScalarValue::Int32(PG_DEFAULT_OWNER_OID),
            ScalarValue::Int32(relam),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Int32(0),
            ScalarValue::Float32(-1.0),
            ScalarValue::Boolean(false),
            ScalarValue::Boolean(false),
            ScalarValue::Utf8(relpersistence.to_owned()),
            ScalarValue::Utf8(relkind.to_owned()),
            ScalarValue::Int16(relnatts),
            ScalarValue::Int16(0),
            ScalarValue::Boolean(is_view),
            ScalarValue::Boolean(false),
            ScalarValue::Boolean(false),
            ScalarValue::Boolean(false),
        ]);
    }
    Ok(rows)
}

pub(crate) fn pg_attribute_rows(
    ctx: &SessionContext,
) -> exn::Result<Vec<Vec<ScalarValue>>, DataFrameError> {
    let metadata = ctx.catalog_metadata_scoped(None, None, MetadataScanKind::WithSchemas)?;
    let mut rows = Vec::new();
    for (parts, schema) in metadata.tables {
        let Some((catalog, namespace, table, _)) = relation_coordinates(ctx, &parts) else {
            continue;
        };
        let attrelid = pg_relation_oid(catalog, &namespace, table);
        for (idx, field) in schema.fields().iter().enumerate() {
            let (atttypid, attlen, atttypmod, attbyval, attalign, attstorage) =
                pg_attr_type_info(&field.data_type);
            let attnum = i16::try_from(idx + 1).unwrap_or(i16::MAX);
            rows.push(vec![
                ScalarValue::Int32(attrelid),
                ScalarValue::Utf8(field.name.clone()),
                ScalarValue::Int32(atttypid),
                ScalarValue::Int32(-1),
                ScalarValue::Int16(attlen),
                ScalarValue::Int16(attnum),
                ScalarValue::Int32(0),
                ScalarValue::Int32(-1),
                ScalarValue::Int32(atttypmod),
                ScalarValue::Boolean(attbyval),
                ScalarValue::Utf8(attalign.to_owned()),
                ScalarValue::Utf8(attstorage.to_owned()),
                ScalarValue::Boolean(!field.nullable),
                ScalarValue::Boolean(false),
                ScalarValue::Boolean(false),
                ScalarValue::Utf8(String::new()),
                ScalarValue::Utf8(String::new()),
                ScalarValue::Boolean(false),
                ScalarValue::Boolean(true),
                ScalarValue::Int32(0),
            ]);
        }
    }
    Ok(rows)
}

pub(crate) fn pg_tables_rows(
    ctx: &SessionContext,
    scope: &MetadataScanScope,
) -> exn::Result<Vec<Vec<ScalarValue>>, DataFrameError> {
    let metadata =
        ctx.catalog_metadata_scoped(None, scope.schema.as_deref(), MetadataScanKind::WithSchemas)?;
    let mut rows = Vec::new();
    for (parts, _) in metadata.tables {
        if metadata.views.contains(&parts) {
            continue;
        }
        let Some((_, namespace, table, _)) = relation_coordinates(ctx, &parts) else {
            continue;
        };
        rows.push(vec![
            ScalarValue::Utf8(namespace),
            ScalarValue::Utf8(table.to_owned()),
            ScalarValue::Utf8("goose".to_owned()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Boolean(false),
            ScalarValue::Boolean(false),
            ScalarValue::Boolean(false),
            ScalarValue::Boolean(false),
        ]);
    }
    Ok(rows)
}

pub(crate) fn pg_views_rows(
    ctx: &SessionContext,
    scope: &MetadataScanScope,
) -> exn::Result<Vec<Vec<ScalarValue>>, DataFrameError> {
    let metadata =
        ctx.catalog_metadata_scoped(None, scope.schema.as_deref(), MetadataScanKind::WithSchemas)?;
    let mut rows = Vec::new();
    for (parts, _) in metadata.tables {
        if !metadata.views.contains(&parts) {
            continue;
        }
        let Some((_, namespace, table, _)) = relation_coordinates(ctx, &parts) else {
            continue;
        };
        rows.push(vec![
            ScalarValue::Utf8(namespace),
            ScalarValue::Utf8(table.to_owned()),
            ScalarValue::Utf8("goose".to_owned()),
            ScalarValue::Null(DataType::Utf8),
        ]);
    }
    Ok(rows)
}

pub(crate) fn pg_am_rows() -> Vec<Vec<ScalarValue>> {
    vec![
        vec![
            ScalarValue::Int32(PG_HEAP_AM_OID),
            ScalarValue::Utf8("heap".to_owned()),
            ScalarValue::Utf8("t".to_owned()),
        ],
        vec![
            ScalarValue::Int32(PG_BTREE_AM_OID),
            ScalarValue::Utf8("btree".to_owned()),
            ScalarValue::Utf8("i".to_owned()),
        ],
    ]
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
