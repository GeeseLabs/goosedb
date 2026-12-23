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
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::TableScanSpec;
use goose_ir::VariantRef;
use goose_ir::WindowFunc;
use goose_sql::FuncRegistry;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::TableSource;
use serde::Serialize;
use serde_json::json;

use super::HttpOut;
use super::ParsedHttpRequest;
use super::request_timeout_ms;
use super::spawn_checked;
use crate::ControlError;
use crate::ControlPlane;
use crate::FieldDto;
use crate::catalog::ResolvedCatalogTable;

pub(super) enum Route {
    Tables,
    LocalFiles,
    Describe(String),
    Sample(String, usize),
    Functions(String, usize, usize),
}

impl Route {
    pub(super) fn parse(req: &ParsedHttpRequest) -> Option<Self> {
        if req.method != "GET" {
            return None;
        }
        let limit = req.query.get("limit").and_then(|s| s.parse::<usize>().ok());
        let offset = req
            .query
            .get("offset")
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(0);
        match req.path.as_str() {
            "/api/v1/tables" => Some(Self::Tables),
            "/api/v1/local-files" => Some(Self::LocalFiles),
            "/api/v1/functions" => Some(Self::Functions(
                req.query.get("search").cloned().unwrap_or_default(),
                offset,
                limit.unwrap_or(100).min(500),
            )),
            path => {
                // The HTTP parser has already percent-decoded the path once.
                let path = path.strip_prefix("/api/v1/tables/")?;
                let (name, action) = path
                    .split_once('/')
                    .map_or((path, None), |(n, a)| (n, Some(a)));
                if name.is_empty() {
                    return None;
                }
                match action {
                    None => Some(Self::Describe(name.into())),
                    Some("sample") => {
                        Some(Self::Sample(name.into(), limit.unwrap_or(5).clamp(1, 50)))
                    }
                    _ => None,
                }
            }
        }
    }

    pub(super) async fn respond(self, req: &ParsedHttpRequest, ctrl: ControlPlane) -> HttpOut {
        if !req.body.is_empty() {
            return HttpOut::error(&ControlError::invalid_request(
                "GET discovery endpoints do not accept a request body; pass parameters in the query string",
            ));
        }
        let workspace = if matches!(self, Self::Functions(..) | Self::LocalFiles) {
            None
        } else if let Some(raw_str) = req.query.get("workspace") {
            let raw = raw_str.as_bytes();
            #[derive(serde::Deserialize)]
            struct Envelope<'a> {
                #[serde(borrow)]
                workspace: &'a serde_json::value::RawValue,
            }
            let Ok(value) = serde_json::from_slice::<&serde_json::value::RawValue>(raw) else {
                return HttpOut::error(&ControlError::invalid_request(
                    "Invalid discovery workspace",
                ));
            };
            let value = serde_json::from_slice::<Envelope>(raw).map_or(value, |e| e.workspace);
            if matches!(value.get(), "null" | "{}") {
                None
            } else {
                match crate::jobs::parse_remote_workspace(value) {
                    Ok(spec) => Some(spec),
                    Err(err) => return HttpOut::error(&err),
                }
            }
        } else {
            None
        };
        let limits = match &workspace {
            Some(spec) => goose_dataframe::context::workspace_limits(spec),
            _ => Default::default(),
        };
        let timeout = request_timeout_ms(req, None)
            .into_iter()
            .chain(limits.timeout_ms)
            .min();
        spawn_checked("Catalog inspection failed", move || {
            let _context = ctrl.global.enter();
            let _tenant = ctrl.enter_tenant();
            let _limits = ctrl.enter_inspection_limits(timeout);
            check_time()?;
            let ctrl = if workspace.is_some() {
                ctrl.session_overlay()
            } else {
                ctrl.catalog_context()
            };
            let budget = ScanByteBudget::tracked(
                ScanByteBudget::current()
                    .remaining()
                    .into_iter()
                    .chain(limits.max_scan_bytes)
                    .min(),
            );
            budget
                .set_read_limits(
                    ctrl.query_read_limits(
                        None,
                        limits
                            .max_inflight_reads
                            .and_then(std::num::NonZeroU32::new),
                    )?,
                )
                .map_err(ControlError::from_io)?;
            let _scan = budget.enter();
            if let Some(spec) = workspace {
                ctrl.authorize_workspace(&spec)?;
                ctrl.apply_remote_workspace(&spec)?;
            }
            let response = match self {
                Self::Tables => tables(&ctrl),
                Self::LocalFiles => local_files(&ctrl),
                Self::Functions(search, offset, limit) => functions(&search, offset, limit),
                Self::Describe(name) => {
                    let table = ctrl.resolve_catalog_table(&name)?;
                    check_time()?;
                    describe(&ctrl, table)?
                }
                Self::Sample(name, limit) => {
                    sample(&ctrl, &ctrl.resolve_catalog_table(&name)?, limit)?
                }
            };
            check_time()?;
            Ok(response)
        })
        .await
        .unwrap_or_else(|error| HttpOut::error(&error))
    }
}

fn check_time() -> exn::Result<(), ControlError> {
    if QueryDeadline::current().remaining_ms() == Some(0) {
        exn::bail!(ControlError::timeout("Catalog inspection timed out"));
    }
    Ok(())
}

fn tables(ctrl: &ControlPlane) -> HttpOut {
    let view = ctrl.catalog_view();
    let mut schemas = BTreeMap::new();
    for (catalog, members) in &view.catalogs {
        let mut groups = BTreeMap::<_, Vec<_>>::new();
        for name in members {
            let rest = name.split_once('.').map_or(name.as_str(), |(_, rest)| rest);
            let schema = rest.rsplit_once('.').map_or("default", |(ns, _)| ns);
            groups.entry(schema).or_default().push(name);
        }
        schemas.insert(catalog, groups);
    }
    HttpOut::json(
        200,
        &json!({"tables": view.tables, "catalogs": view.catalogs, "schemas": schemas}),
    )
}

// Bind the resolved source directly. No request or column name is parsed as SQL.
fn read_rows(
    ctrl: &ControlPlane,
    source: &Arc<dyn TableSource>,
    projection: Option<Vec<usize>>,
    limit: usize,
) -> exn::Result<Vec<RowVector>, ControlError> {
    let budget = ScanByteBudget::tracked(None).with_ambient_limit();
    budget
        .set_read_limits(ctrl.query_read_limits(None, None)?)
        .map_err(ControlError::from_io)?;
    let _budget = budget.enter();
    let _active = ctrl.cluster.begin_query();
    let mut session = ctrl.catalog.read_session().fork_for_discovery(None);
    session.set_tenant(ctrl.tenant());
    session.set_caller_identity(ctrl.caller.clone());
    if let Some(bytes) = ctrl.principal.quota.max_memory_bytes {
        session.clamp_memory_limit(usize::try_from(bytes).unwrap_or(usize::MAX));
    }
    let mut scan = TableScanSpec::new("discovery", source.schema().with_global_ids());
    session.register_table(scan.table_name.clone(), source.clone());
    scan.projection = projection;
    scan.limit = Some(limit);
    let plan = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::TableScan(scan)),
        skip: 0,
        fetch: Some(limit),
    };
    session
        .execute_logical_plan(goose_dataframe::context::StatementPlan::standalone(plan))
        .map(|(rows, _)| rows)
        .map_err(ControlError::from_dataframe)
}

fn authorize_select(
    ctrl: &ControlPlane,
    table: &ResolvedCatalogTable,
) -> exn::Result<(), ControlError> {
    ctrl.authorize_table(
        crate::TableAccess::Select,
        &table.record.name,
        table.mount_alias.as_deref(),
        Some(&table.record.location),
    )
}

fn sample(
    ctrl: &ControlPlane,
    table: &ResolvedCatalogTable,
    limit: usize,
) -> exn::Result<HttpOut, ControlError> {
    authorize_select(ctrl, table)?;
    let (schema, batches) = if let Some(source) = &table.source {
        (
            source.schema().clone(),
            read_rows(ctrl, source, None, limit)?,
        )
    } else {
        let state = ctrl.catalog.read_state();
        let name = &table.record.name;
        let mut session = state.session.fork_for_discovery(None);
        if let Some(bytes) = ctrl.principal.quota.max_memory_bytes {
            session.clamp_memory_limit(usize::try_from(bytes).unwrap_or(usize::MAX));
        }
        let schema = session
            .view_schema(name)
            .ok_or_else(|| ControlError::table_not_found("Table unavailable"))?
            .clone();
        let mut plan = LogicalPlan::Limit {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                name,
                schema.with_global_ids(),
            ))),
            skip: 0,
            fetch: Some(limit),
        };
        goose_sql::SchemaProvider::expand_views(
            &session,
            &mut plan,
            &goose_sql::SqlBinder::new(&session),
        )
        .map_err(ControlError::from_sql)?;
        let statement = goose_sql::SqlStatement::Query(plan);
        ctrl.authorize_statement(&state, &statement)?;
        drop(state);
        let goose_sql::SqlStatement::Query(plan) = statement else {
            unreachable!()
        };
        let _active = ctrl.cluster.begin_query();
        let (batches, _) = session
            .execute_logical_plan(goose_dataframe::context::StatementPlan::standalone(plan))
            .map_err(ControlError::from_dataframe)?;
        (schema, batches)
    };
    let (fields, rows, _, _) = crate::batches_to_json_rows(&schema, &batches, limit);
    let columns: Vec<_> = fields.iter().map(|f| &f.name).collect();
    let types: Vec<_> = fields.iter().map(|f| &f.data_type).collect();
    Ok(HttpOut::json(
        200,
        &json!({
            "table": table.record.name, "columns": columns, "types": types,
            "sampled_rows": rows.len(), "rows": rows
        }),
    ))
}

const OBSERVATION_TIMEOUT_MS: u64 = 1_000;
const OBSERVATION_ROWS: usize = 64;
pub const MAX_PATHS: usize = 64;
const MAX_DEPTH: usize = 6;
const MAX_KEY_BYTES: usize = 256;
const ARRAY_SAMPLE: usize = 16;
pub type Paths = BTreeMap<String, String>;

#[derive(Serialize)]
struct Column<'a> {
    #[serde(flatten)]
    field: &'a FieldDto,
    #[serde(skip_serializing_if = "Option::is_none")]
    observed_paths: Option<Paths>,
}

#[derive(Serialize)]
struct DescribeResponse<'a> {
    table: &'a crate::TableRecord,
    kind: crate::catalog::TableKind,
    columns: Vec<Column<'a>>,
    estimated_rows: Option<u64>,
    estimated_bytes: Option<u64>,
    #[serde(flatten)]
    maintenance: crate::TableMaintenanceReport,
}

fn describe(
    ctrl: &ControlPlane,
    table: ResolvedCatalogTable,
) -> exn::Result<HttpOut, ControlError> {
    let record = table.record.clone();
    let mut columns: Vec<_> = record
        .schema_fields
        .iter()
        .map(|field| Column {
            field,
            observed_paths: None,
        })
        .collect();
    infer_paths(ctrl, &table, &mut columns);
    let maintenance = table.maintenance()?;
    Ok(HttpOut::json(
        200,
        &DescribeResponse {
            table: &record,
            kind: record.kind,
            columns,
            estimated_rows: record.estimated_rows,
            estimated_bytes: record.estimated_bytes,
            maintenance,
        },
    ))
}

fn infer_paths(ctrl: &ControlPlane, table: &ResolvedCatalogTable, columns: &mut [Column<'_>]) {
    let Some(source) = &table.source else { return };
    let indices: Vec<_> = source
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(i, f)| (f.data_type == DataType::Variant).then_some(i))
        .collect();
    // Observing variant paths scans rows. Keep metadata visible with Show alone.
    if indices.is_empty() || authorize_select(ctrl, table).is_err() {
        return;
    }
    let budget_ms = QueryDeadline::current()
        .remaining_ms()
        .map_or(OBSERVATION_TIMEOUT_MS, |rem| {
            rem.min(OBSERVATION_TIMEOUT_MS)
        });
    if budget_ms == 0 {
        return;
    }
    let _deadline = QueryDeadline::after_ms(Some(budget_ms)).enter();
    let Ok(batches) = read_rows(ctrl, source, Some(indices.clone()), OBSERVATION_ROWS) else {
        return;
    };
    for (slot, index) in indices.into_iter().enumerate() {
        let mut paths = Paths::new();
        for batch in &batches {
            for row in batch.active_indices() {
                if let Some(value) = batch.column(slot).variant_at(row) {
                    observe(value, "", 0, &mut paths);
                }
            }
        }
        columns[index].observed_paths = (!paths.is_empty()).then_some(paths);
    }
}

pub fn observe(value: VariantRef<'_>, prefix: &str, depth: usize, paths: &mut Paths) {
    let VariantRef::Object(object) = value else {
        return;
    };
    if depth >= MAX_DEPTH {
        return;
    }
    for (key, child) in object.iter() {
        if QueryDeadline::current().remaining_ms() == Some(0) {
            break;
        }
        if key.len() > MAX_KEY_BYTES {
            continue;
        }
        let path = if key.is_empty() || key.trim() != key || key.contains(['.', '[', '$']) {
            format!("{prefix}[{}]", json!(key))
        } else if prefix.is_empty() {
            key.to_owned()
        } else {
            format!("{prefix}.{key}")
        };
        let ty = observed_type(child);
        if let Some(old) = paths.get_mut(&path) {
            if old == "NULL" {
                old.clone_from(&ty);
            } else if ty != "NULL" && *old != ty {
                *old = "VARIANT".into();
            }
        } else if paths.len() < MAX_PATHS {
            paths.insert(path.clone(), ty);
        } else {
            continue;
        }
        observe(child, &path, depth + 1, paths);
    }
}

fn observed_type(value: VariantRef<'_>) -> String {
    match value {
        VariantRef::JsonNull => "NULL",
        VariantRef::Boolean(_) => "BOOLEAN",
        VariantRef::Int(_) => "BIGINT",
        VariantRef::UInt(n) if i64::try_from(n).is_ok() => "BIGINT",
        VariantRef::UInt(_) => "UINT64",
        VariantRef::Float(_) => "DOUBLE",
        VariantRef::Decimal(..) => "DECIMAL",
        VariantRef::Date32(_) => "DATE",
        VariantRef::TimestampMicros(_) => "TIMESTAMP",
        VariantRef::String(_) => "VARCHAR",
        VariantRef::Binary(_) => "BINARY",
        VariantRef::Object(_) => "OBJECT",
        VariantRef::Array(items) => {
            let mut types = items
                .iter()
                .take(ARRAY_SAMPLE)
                .filter(|v| !v.is_json_null())
                .map(|v| match v {
                    VariantRef::Array(_) => "VARIANT".into(),
                    _ => observed_type(v),
                });
            if let Some(first) = types.next()
                && types.all(|ty| ty == first)
            {
                return format!("ARRAY<{first}>");
            }
            "ARRAY<VARIANT>"
        }
    }
    .into()
}

fn functions(search: &str, offset: usize, limit: usize) -> HttpOut {
    let registry = FuncRegistry::get();
    let search = search.to_ascii_lowercase();
    // Distinct execution implementations can share a SQL name and kind.
    let mut matches = BTreeMap::<_, BTreeSet<_>>::new();
    let mut add = |name: &str, kind: &'static str, call: &str| {
        let name = name.to_ascii_lowercase();
        if name.contains(&search) {
            let over = if kind == "window" { " OVER (...)" } else { "" };
            let signature = format!("{name}{call}{over}");
            matches.entry((name, kind)).or_default().insert(signature);
        }
    };
    for &func in ScalarFunc::ALL {
        let Some(entry) = registry.scalar(func) else {
            continue;
        };
        let sig = &entry.sig;
        match func {
            // Operators and internal calls have no corresponding SQL function.
            ScalarFunc::ConcatStrict
            | ScalarFunc::Like
            | ScalarFunc::SamplePriority
            | ScalarFunc::MakeArray
            | ScalarFunc::ExtractYear
            | ScalarFunc::ExtractMonth
            | ScalarFunc::ExtractDay
            | ScalarFunc::ExtractEpoch
            | ScalarFunc::JsonExtractString
            | ScalarFunc::JsonExtractScalar => continue,
            ScalarFunc::DateBin | ScalarFunc::TimeBucket => {
                add(sig.name, "scalar", "(interval, timestamp[, origin])")
            }
            ScalarFunc::JsonObject => add(sig.name, "scalar", "([key, value, ...])"),
            ScalarFunc::JsonSet => add(
                sig.name,
                "scalar",
                "(value, path, new_value[, path, new_value, ...])",
            ),
            ScalarFunc::JsonRemove => add(sig.name, "scalar", "(value, path[, ...])"),
            ScalarFunc::ArrayConcat => add(sig.name, "scalar", "(array1, array2[, ...])"),
            ScalarFunc::ArraySort => add(sig.name, "scalar", "(array[, direction])"),
            _ => {
                for count in sig.min_args..=sig.max_args.unwrap_or(sig.min_args) {
                    let mut args = (1..=count).map(|i| format!("arg{i}")).collect::<Vec<_>>();
                    if sig.max_args.is_none() {
                        args.push("...".into());
                    }
                    add(sig.name, "scalar", &format!("({})", args.join(", ")));
                }
            }
        }
    }
    for entry in registry.aggregates() {
        let call = match entry.func {
            AggFunc::PercentileCont | AggFunc::PercentileDisc => {
                "(quantile) WITHIN GROUP (ORDER BY value)"
            }
            AggFunc::Mode => "() WITHIN GROUP (ORDER BY value)",
            AggFunc::Corr | AggFunc::CovarPop | AggFunc::CovarSamp => "(x, y)",
            AggFunc::ArgMin | AggFunc::ArgMax => "(value, key)",
            AggFunc::StringAgg => "(value[, separator])",
            AggFunc::ArrayAgg => "(value [IGNORE NULLS] [ORDER BY ...] [LIMIT n])",
            AggFunc::JsonObjectAgg => "(key, value [IGNORE NULLS])",
            AggFunc::ApproxCountDistinct => "(value[, error])",
            AggFunc::ApproxPercentile | AggFunc::ApproxQuantile => "(value, quantile)",
            AggFunc::ApproxQuantiles => "(value, quantiles)",
            AggFunc::Count => "(* | value)",
            _ => "(value)",
        };
        add(entry.name, "aggregate", call);
    }
    for entry in registry.windows() {
        let call = match entry.func {
            WindowFunc::Lag | WindowFunc::Lead => "(value[, offset[, default]]) [IGNORE NULLS]",
            WindowFunc::FirstValue | WindowFunc::LastValue => "(value) [IGNORE NULLS]",
            WindowFunc::NthValue => "(value, n) [IGNORE NULLS]",
            WindowFunc::Ntile => "(buckets)",
            WindowFunc::Count => "(* | value)",
            func if func.is_rank() || func.is_distribution() => "()",
            _ => "(value)",
        };
        add(entry.name, "window", call);
    }
    add("flatten", "table", "(value[, path])");
    let total = matches.len();
    let functions: Vec<_> = matches
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(
            |((name, kind), signatures)| json!({"name": name, "kind": kind, "signatures": signatures}),
        )
        .collect();
    let has_more = offset.saturating_add(functions.len()) < total;
    HttpOut::json(
        200,
        &json!({
            "total": total,
            "offset": offset,
            "has_more": has_more,
            "functions": functions
        }),
    )
}

const MAX_LOCAL_SCAN_DEPTH: usize = 4;
const MAX_LOCAL_SCAN_FILES: usize = 500;
const SKIPPED_DIR_NAMES: &[&str] = &[
    ".git",
    ".hg",
    ".svn",
    "node_modules",
    "target",
    "__pycache__",
    ".venv",
    "venv",
];

/// A single local data file or table directory discovered under a mounted workbench root.
#[derive(Debug, Clone, Serialize)]
pub struct LocalDataFile {
    pub name: String,
    pub rel_path: String,
    pub path: String,
    pub kind: String,
    pub size_bytes: u64,
    pub modified_ms: Option<u64>,
}

/// Response payload for `GET /api/v1/local-files`.
#[derive(Debug, Clone, Serialize)]
pub struct LocalFilesResponse {
    pub enabled: bool,
    pub root: Option<String>,
    pub root_name: Option<String>,
    pub files: Vec<LocalDataFile>,
    pub truncated: bool,
}

fn local_files(ctrl: &ControlPlane) -> HttpOut {
    let Some(root) = ctrl.local_files_root.as_deref() else {
        return HttpOut::json(
            200,
            &LocalFilesResponse {
                enabled: false,
                root: None,
                root_name: None,
                files: Vec::new(),
                truncated: false,
            },
        );
    };
    HttpOut::json(200, &scan_local_data_files(root))
}

fn detect_data_file_kind(path: &Path) -> Option<&'static str> {
    let ext = path.extension()?.to_str()?.to_ascii_lowercase();
    match ext.as_str() {
        "parquet" => Some("parquet"),
        "csv" => Some("csv"),
        "tsv" => Some("tsv"),
        "json" => Some("json"),
        "ndjson" | "jsonl" => Some("ndjson"),
        "goose" => Some("goose"),
        _ => None,
    }
}

fn is_iceberg_table_dir(dir: &Path) -> bool {
    let meta_dir = dir.join("metadata");
    if !meta_dir.is_dir() {
        return false;
    }
    let Ok(entries) = std::fs::read_dir(&meta_dir) else {
        return false;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name == "version-hint.text" || name.ends_with(".metadata.json") {
            return true;
        }
    }
    false
}

fn modified_ms_from_meta(meta: &std::fs::Metadata) -> Option<u64> {
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .and_then(|d| u64::try_from(d.as_millis()).ok())
}

fn dir_shallow_bytes(dir: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    for entry in entries.flatten().take(256) {
        if let Ok(meta) = entry.metadata() {
            if meta.is_file() {
                total = total.saturating_add(meta.len());
            } else if meta.is_dir()
                && matches!(entry.file_name().to_str(), Some("data" | "metadata"))
                && let Ok(sub) = std::fs::read_dir(entry.path())
            {
                for child in sub.flatten().take(256) {
                    if let Ok(cm) = child.metadata()
                        && cm.is_file()
                    {
                        total = total.saturating_add(cm.len());
                    }
                }
            }
        }
    }
    total
}

/// Scans `root` for local analytical data files (`.parquet`, `.csv`, `.tsv`, `.json`, `.ndjson`,
/// `.jsonl`, `.goose`, and Iceberg table directories) while staying strictly inside `root`.
pub fn scan_local_data_files(root: &Path) -> LocalFilesResponse {
    let Ok(canon_root) = root.canonicalize() else {
        return LocalFilesResponse {
            enabled: true,
            root: Some(root.display().to_string()),
            root_name: root.file_name().map(|n| n.to_string_lossy().into_owned()),
            files: Vec::new(),
            truncated: false,
        };
    };
    let root_name = canon_root
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| canon_root.display().to_string());
    let mut files = Vec::new();
    let mut truncated = false;

    fn walk(
        dir: &Path,
        canon_root: &Path,
        depth: usize,
        out: &mut Vec<LocalDataFile>,
        truncated: &mut bool,
    ) {
        if depth > MAX_LOCAL_SCAN_DEPTH || *truncated {
            return;
        }
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        let mut children: Vec<_> = entries.flatten().collect();
        children.sort_by_key(|e| e.file_name());
        for entry in children {
            if out.len() >= MAX_LOCAL_SCAN_FILES {
                *truncated = true;
                return;
            }
            let name_os = entry.file_name();
            let name = name_os.to_string_lossy();
            if name.starts_with('.') || SKIPPED_DIR_NAMES.contains(&name.as_ref()) {
                continue;
            }
            let raw_path = entry.path();
            let Ok(canon) = raw_path.canonicalize() else {
                continue;
            };
            if !canon.starts_with(canon_root) {
                continue;
            }
            let Ok(meta) = std::fs::metadata(&canon) else {
                continue;
            };
            let rel = canon
                .strip_prefix(canon_root)
                .unwrap_or(&canon)
                .to_string_lossy()
                .replace('\\', "/");
            if meta.is_dir() {
                if goose_io::goose_db::is_goose_location(&canon.to_string_lossy()) {
                    out.push(LocalDataFile {
                        name: name.into_owned(),
                        rel_path: rel,
                        path: canon.display().to_string(),
                        kind: "goose".into(),
                        size_bytes: dir_shallow_bytes(&canon),
                        modified_ms: modified_ms_from_meta(&meta),
                    });
                } else if is_iceberg_table_dir(&canon) {
                    out.push(LocalDataFile {
                        name: name.into_owned(),
                        rel_path: rel,
                        path: canon.display().to_string(),
                        kind: "iceberg".into(),
                        size_bytes: dir_shallow_bytes(&canon),
                        modified_ms: modified_ms_from_meta(&meta),
                    });
                } else if depth < MAX_LOCAL_SCAN_DEPTH {
                    walk(&canon, canon_root, depth + 1, out, truncated);
                }
            } else if meta.is_file()
                && let Some(kind) = detect_data_file_kind(&canon)
            {
                out.push(LocalDataFile {
                    name: name.into_owned(),
                    rel_path: rel,
                    path: canon.display().to_string(),
                    kind: kind.into(),
                    size_bytes: meta.len(),
                    modified_ms: modified_ms_from_meta(&meta),
                });
            }
        }
    }

    if is_iceberg_table_dir(&canon_root) {
        if let Ok(meta) = std::fs::metadata(&canon_root) {
            files.push(LocalDataFile {
                name: root_name.clone(),
                rel_path: root_name.clone(),
                path: canon_root.display().to_string(),
                kind: "iceberg".into(),
                size_bytes: dir_shallow_bytes(&canon_root),
                modified_ms: modified_ms_from_meta(&meta),
            });
        }
    } else {
        walk(&canon_root, &canon_root, 0, &mut files, &mut truncated);
    }

    files.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));
    LocalFilesResponse {
        enabled: true,
        root: Some(canon_root.display().to_string()),
        root_name: Some(root_name),
        files,
        truncated,
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn describe_table_for_test<G>(
    ctrl: &ControlPlane,
    name: &str,
    enter: impl FnOnce() -> G,
) -> exn::Result<HttpOut, ControlError> {
    let table = ctrl.resolve_catalog_table(name)?;
    let _guard = enter();
    describe(ctrl, table)
}
