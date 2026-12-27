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

use goose_ir::DataType;
use goose_ir::LogicalPlan;
use goose_ir::TableScanSpec;
use goose_ir::VariantRef;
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
    Describe(String),
}

impl Route {
    pub(super) fn parse(req: &ParsedHttpRequest) -> Option<Self> {
        if req.method != "GET" {
            return None;
        }
        match req.path.as_str() {
            "/api/v1/tables" => Some(Self::Tables),
            path => {
                // The HTTP parser has already percent-decoded the path once.
                let name = path.strip_prefix("/api/v1/tables/")?;
                if name.is_empty() || name.contains('/') {
                    return None;
                }
                Some(Self::Describe(name.into()))
            }
        }
    }

    pub(super) async fn respond(self, req: &ParsedHttpRequest, ctrl: ControlPlane) -> HttpOut {
        if !req.body.is_empty() {
            return HttpOut::error(&ControlError::invalid_request(
                "GET discovery endpoints do not accept a request body; pass parameters in the query string",
            ));
        }
        let workspace = if let Some(raw_str) = req.query.get("workspace") {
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
                .set_read_limits(ctrl.query_read_limits(None, None)?)
                .map_err(ControlError::from_io)?;
            let _scan = budget.enter();
            if let Some(spec) = workspace {
                ctrl.authorize_workspace(&spec)?;
                ctrl.apply_remote_workspace(&spec)?;
            }
            let response = match self {
                Self::Tables => tables(&ctrl),
                Self::Describe(name) => {
                    let table = ctrl.resolve_catalog_table(&name)?;
                    check_time()?;
                    describe(&ctrl, table)?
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
