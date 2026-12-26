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

//! Row-level SQL DML execution (`DELETE FROM`, `UPDATE`, `MERGE INTO`) over Apache Iceberg tables.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use goose_io::IcebergTableSource;
use goose_io::IcebergTableWriter;
use goose_io::credentials::StorageCredentials;
use goose_io::iceberg::CatalogTableTarget;
use goose_io::iceberg::DmlStagingMetadata;
use goose_io::iceberg::IcebergDmlRequest;
use goose_io::iceberg::commit_iceberg_dml_catalog;
use goose_io::iceberg::commit_iceberg_dml_location;
use goose_io::iceberg::is_retryable_physical_replace_conflict;
use goose_io::iceberg::s3_cas_catalog::S3CasTableTarget;
use goose_io::iceberg::stage_dml_batches_with_row_ids;
use goose_io::mounts::MountKind;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::SinkFormat;
use goose_ir::Transformed;
use goose_ir::plan::IcebergCatalogKind;
use goose_ir::plan::IcebergCatalogWrite;
use goose_ir::transform_expr_up_infallible;
use goose_ir::transform_plan_exprs_infallible;
use goose_ir::transform_plan_up_infallible;
use goose_sql::ExplainOptions;
use goose_vector::DecodedRow;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use super::PlannedQuery;
use super::SessionContext;
use super::SqlOutput;
use super::ddl_status_output;
use super::optimize::OptimizeLocation;
use crate::DataFrameError;

const MAX_PHYSICAL_REPLACE_RETRIES: usize = 3;

enum DmlAttempt {
    Done(Box<DmlOutcome>),
    RetryPhysicalReplace(exn::Exn<DataFrameError>),
}

/// Resolved writable Iceberg table target for row-level DML statements.
#[derive(Clone, Debug)]
pub struct DmlTarget {
    pub location: String,
    pub metadata_location: Option<String>,
    pub credentials: StorageCredentials,
    pub catalog: Option<CatalogTableTarget>,
    pub catalog_write: Option<IcebergCatalogWrite>,
}

impl DmlTarget {
    pub fn as_optimize_location(&self) -> OptimizeLocation {
        OptimizeLocation {
            location: self.location.clone(),
            format: SinkFormat::Iceberg,
            credentials: self.credentials.clone(),
            catalog: self.catalog.clone(),
        }
    }
}

/// Row-level Iceberg DML statement kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DmlKind {
    Delete,
    Update,
    Merge,
}

impl DmlKind {
    fn op_upper(self) -> &'static str {
        match self {
            Self::Delete => "DELETE",
            Self::Update => "UPDATE",
            Self::Merge => "MERGE",
        }
    }

    fn past_tense(self) -> &'static str {
        match self {
            Self::Delete => "Deleted",
            Self::Update => "Updated",
            Self::Merge => "Merged",
        }
    }
}

/// Request parameters for [`SessionContext::execute_dml_outcome`].
pub struct DmlExecutionRequest {
    pub kind: DmlKind,
    pub table: String,
    pub file_col: String,
    pub pos_col: String,
    pub row_id_col: Option<String>,
    pub plan: LogicalPlan,
    pub explain: Option<ExplainOptions>,
}

/// Outcome returned by [`SessionContext::execute_dml_outcome`].
pub struct DmlOutcome {
    pub output: SqlOutput,
    pub target: DmlTarget,
    pub affected_rows: u64,
    pub committed: bool,
}

/// RAII cleanup guard ensuring temporary DML catalog entries are always removed,
/// including on error or unwind.
struct TempCatalogGuard<'a> {
    ctx: &'a mut SessionContext,
    aliases: Vec<String>,
}

impl<'a> TempCatalogGuard<'a> {
    fn new(ctx: &'a mut SessionContext) -> Self {
        Self {
            ctx,
            aliases: Vec::new(),
        }
    }

    fn insert(&mut self, alias: String, source: Arc<dyn goose_io::TableSource>) {
        self.ctx.catalog.insert(alias.clone(), source);
        self.aliases.push(alias);
    }
}

impl Drop for TempCatalogGuard<'_> {
    fn drop(&mut self) {
        for alias in self.aliases.drain(..) {
            self.ctx.catalog.remove(&alias);
        }
        self.ctx.flush_pending_tables();
    }
}

struct DmlRebindCtx<'a> {
    table_name: &'a str,
    file_col: &'a str,
    pos_col: &'a str,
    row_id_col: Option<&'a str>,
    target_alias: &'a str,
    subquery_alias: &'a str,
}

#[derive(Default)]
struct DmlRebindState {
    target_matches: usize,
    self_ref_matches: usize,
    rebound_schemas: Vec<Vec<goose_ir::Field>>,
}

/// Recursively rewrites the DML target `TableScan` (carrying synthetic locator columns) to
/// `target_alias` and rewrites any other unpinned scan targeting the same physical Iceberg table
/// (including qualified aliases like `default.t` / `mount.t` and scans inside `ScalarSubquery`,
/// `InSubquery`, `Exists`, and expanded views) to `subquery_alias` so every scan reads the exact
/// same pinned snapshot. Captures the bound visible schema of every rebound scan for drift checks.
fn rebind_dml_scans_inner<F>(
    plan: LogicalPlan,
    ctx: &DmlRebindCtx<'_>,
    is_same_target: &mut F,
    state: &mut DmlRebindState,
) -> LogicalPlan
where
    F: FnMut(&str) -> bool,
{
    transform_plan_up_infallible(plan, &mut |mut node| {
        if let LogicalPlan::TableScan(ref mut spec) = node {
            if spec.table_name == ctx.table_name
                && spec.schema.index_of(ctx.file_col).is_some()
                && spec.schema.index_of(ctx.pos_col).is_some()
                && ctx
                    .row_id_col
                    .is_none_or(|c| spec.schema.index_of(c).is_some())
            {
                state.target_matches += 1;
                let visible = spec
                    .schema
                    .fields
                    .iter()
                    .filter(|f| {
                        f.name != ctx.file_col
                            && f.name != ctx.pos_col
                            && ctx.row_id_col != Some(f.name.as_str())
                    })
                    .cloned()
                    .collect();
                state.rebound_schemas.push(visible);
                spec.table_name = ctx.target_alias.to_owned();
                return Transformed::yes(node);
            }
            if is_same_target(&spec.table_name) {
                state.self_ref_matches += 1;
                state.rebound_schemas.push(spec.schema.fields.clone());
                spec.table_name = ctx.subquery_alias.to_owned();
                return Transformed::yes(node);
            }
        }
        transform_plan_exprs_infallible(node, &mut |expr| {
            transform_expr_up_infallible(expr, &mut |mut e| match &mut e {
                Expr::ScalarSubquery(subquery)
                | Expr::InSubquery { subquery, .. }
                | Expr::Exists { subquery, .. } => {
                    **subquery =
                        rebind_dml_scans_inner(subquery.take(), ctx, is_same_target, state);
                    Transformed::yes(e)
                }
                _ => Transformed::no(e),
            })
        })
    })
    .data
}

fn rebind_dml_scans<F>(
    plan: LogicalPlan,
    ctx: &DmlRebindCtx<'_>,
    mut is_same_target: F,
) -> exn::Result<(LogicalPlan, usize, Vec<Vec<goose_ir::Field>>), DataFrameError>
where
    F: FnMut(&str) -> bool,
{
    let mut state = DmlRebindState::default();
    let rewritten = rebind_dml_scans_inner(plan, ctx, &mut is_same_target, &mut state);
    if state.target_matches != 1 {
        exn::bail!(DataFrameError::internal(format!(
            "Expected exactly 1 DML target scan for '{}', found {}",
            ctx.table_name, state.target_matches
        )));
    }
    Ok((rewritten, state.self_ref_matches, state.rebound_schemas))
}

fn borrow_utf8_row(col: &Vector, row: usize) -> Option<&str> {
    match col.decoded_row(row)? {
        DecodedRow::Constant(ScalarValue::Utf8(s)) => Some(s.as_str()),
        DecodedRow::Flat(FlatVector::Utf8 { views, buffers, .. }, i) => {
            Some(views[i].as_str(buffers))
        }
        _ => None,
    }
}

fn read_i64_row(col: &Vector, row: usize) -> Option<i64> {
    match col.decoded_row(row)? {
        DecodedRow::Constant(ScalarValue::Int64(v)) => Some(*v),
        DecodedRow::Flat(FlatVector::Int64 { values, .. }, i) => Some(values[i]),
        _ => None,
    }
}

fn read_i32_row(col: &Vector, row: usize) -> Option<i32> {
    match col.decoded_row(row)? {
        DecodedRow::Constant(ScalarValue::Int32(v)) => Some(*v),
        DecodedRow::Flat(FlatVector::Int32 { values, .. }, i) => Some(values[i]),
        _ => None,
    }
}

impl SessionContext {
    fn next_temp_alias(&self, prefix: &str, exclude: Option<&str>) -> String {
        let mut suffix = 0usize;
        loop {
            let candidate = if suffix == 0 {
                prefix.to_owned()
            } else {
                format!("{prefix}_{suffix}")
            };
            if !self.catalog.contains_key(&candidate) && exclude != Some(candidate.as_str()) {
                return candidate;
            }
            suffix += 1;
        }
    }

    /// Resolves the physical output location for a row-level DML target during pre-flight
    /// validation, supporting placeholder preview tables in multi-statement scripts.
    pub fn dml_output_location(&self, name: &str) -> exn::Result<Option<String>, DataFrameError> {
        let _context = self.enter_context();
        if let Some(target) = self.registered_target(name)
            && target.format == SinkFormat::Iceberg
            && self
                .registered_source(name)
                .is_some_and(|src| !src.as_any().is::<IcebergTableSource>())
        {
            return Ok(Some(target.path.clone()));
        }
        if let Some(target) = self.resolve_iceberg_dml_target(name, true)? {
            return Ok(Some(target.location));
        }
        Ok(self
            .registered_target(name)
            .filter(|t| t.format == SinkFormat::Iceberg)
            .map(|t| t.path.clone()))
    }

    /// Resolves a named Iceberg table for row-level DML without leaking `OPTIMIZE` diagnostics,
    /// preserving authoritative catalog `metadata_location` pointers for REST and S3-CAS mounts.
    pub fn resolve_iceberg_dml_target(
        &self,
        name: &str,
        require_write: bool,
    ) -> exn::Result<Option<DmlTarget>, DataFrameError> {
        self.resolve_iceberg_dml_target_for(name, require_write, "DML")
    }

    fn resolve_iceberg_dml_target_for(
        &self,
        name: &str,
        require_write: bool,
        op: &str,
    ) -> exn::Result<Option<DmlTarget>, DataFrameError> {
        let _context = self.enter_context();
        let io = DataFrameError::from_io;
        if let Some((mount, namespace, table)) = self.runtime_mount_for_table(name) {
            if require_write && mount.read_only {
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "Cannot {op} on a read-only mount"
                )));
            }
            if mount.kind == MountKind::Iceberg {
                let credentials = self.mount_credentials(mount, &mount.source).map_err(io)?;
                let catalog = goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                    &mount.source,
                    credentials.clone(),
                )
                .map_err(io)?;
                let id = super::runtime::directory_table_id(namespace, table);
                let Some(loaded) = catalog.load_table(&id.namespace, &id.name).map_err(io)? else {
                    return Ok(None);
                };
                if require_write {
                    self.check_owner(
                        name,
                        loaded
                            .metadata
                            .json()
                            .pointer("/properties/goose.managed_by")
                            .and_then(|o| o.as_str()),
                    )
                    .map_err(io)?;
                }
                let location = loaded
                    .metadata
                    .json()
                    .get("location")
                    .and_then(|v| v.as_str())
                    .map(|s| s.trim_end_matches('/').to_owned())
                    .ok_or_else(|| {
                        DataFrameError::invalid_sql("Iceberg S3 table metadata missing location")
                    })?;
                if require_write {
                    if !super::runtime::location_within_directory(&mount.source, &location) {
                        exn::bail!(DataFrameError::access_denied(
                            "Table location is outside its Iceberg mount"
                        ));
                    }
                    self.validate_write_location(&location)?;
                    self.validate_table_boundary(&location).map_err(io)?;
                    credentials
                        .location_policy()
                        .check_write_path(&location)
                        .map_err(io)?;
                }
                let metadata_location = loaded.pointer.metadata_location;
                let warehouse = catalog.warehouse().to_owned();
                let catalog_write = IcebergCatalogWrite {
                    kind: IcebergCatalogKind::S3Cas,
                    warehouse: warehouse.clone(),
                    namespace: id.namespace.clone(),
                    name: id.name.clone(),
                    base: Some((loaded.etag, metadata_location.clone())),
                };
                return Ok(Some(DmlTarget {
                    location,
                    metadata_location: Some(metadata_location),
                    credentials,
                    catalog: Some(CatalogTableTarget::S3Cas(S3CasTableTarget {
                        warehouse,
                        namespace: id.namespace,
                        name: id.name,
                    })),
                    catalog_write: Some(catalog_write),
                }));
            }
            if matches!(mount.kind, MountKind::IcebergRest) {
                if require_write {
                    self.catalog_mutation(name, mount, namespace, table, None)
                        .map_err(io)?;
                }
                let rest = self.rest_table(mount, namespace, table).map_err(io)?;
                let Some(loaded) = rest.load().map_err(io)? else {
                    return Ok(None);
                };
                let catalog_write = rest.bind(Some(&loaded));
                let location = loaded.metadata.location.trim_end_matches('/').to_owned();
                let credentials = self
                    .rest_credentials(mount, &location, loaded.credentials)
                    .map_err(io)?
                    .with_table_publisher(rest.clone());
                if require_write {
                    self.validate_write_location(&location)?;
                    self.validate_table_boundary(&location).map_err(io)?;
                    credentials
                        .location_policy()
                        .check_write_path(&location)
                        .map_err(io)?;
                }
                return Ok(Some(DmlTarget {
                    location,
                    metadata_location: Some(loaded.metadata_location),
                    credentials,
                    catalog: Some(CatalogTableTarget::Rest(Box::new(rest))),
                    catalog_write: Some(catalog_write),
                }));
            }
        }
        if self
            .registered_target(name)
            .is_some_and(|t| t.format != SinkFormat::Iceberg)
        {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Row-level {op} is currently supported only on Iceberg tables"
            )));
        }
        let dir_mount = self
            .runtime_mount_for_table(name)
            .filter(|(mount, _, _)| mount.kind == MountKind::Directory)
            .map(|(mount, _, _)| mount);
        let registered = self.registered_source(name);
        let source = if let Some(source) = registered.clone() {
            source
        } else if let Some((mount, namespace, table)) = self.runtime_mount_for_table(name)
            && mount.kind == MountKind::Directory
        {
            let Some(resolved) = self
                .inspect_mount_table(&mount.alias, namespace, table, name)
                .map_err(io)?
            else {
                return Ok(None);
            };
            resolved.source
        } else if let Some(source) = self.resolve_adhoc_uri_source_checked(name).map_err(io)? {
            source
        } else {
            return Ok(None);
        };
        let Some(iceberg) = source.as_any().downcast_ref::<IcebergTableSource>() else {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Row-level {op} is currently supported only on Iceberg tables"
            )));
        };
        if require_write && registered.is_some() && self.registered_target(name).is_none() {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Row-level {op} requires a writable Iceberg table"
            )));
        }
        let location = iceberg.table_location().to_owned();
        let credentials = if let Some(mount) = dir_mount {
            if !super::runtime::location_within_directory(&mount.source, &location) {
                exn::bail!(DataFrameError::access_denied(
                    "Table location is outside its directory mount"
                ));
            }
            self.mount_credentials(mount, &location).map_err(io)?
        } else {
            StorageCredentials::from_wire_entries(source.storage_credentials_wire())
                .map_err(io)?
                .with_location_policy(self.location_policy().clone())
        };
        if require_write {
            self.validate_write_location(&location)?;
            self.validate_table_boundary(&location).map_err(io)?;
            credentials
                .location_policy()
                .check_write_path(&location)
                .map_err(io)?;
        }
        Ok(Some(DmlTarget {
            location,
            metadata_location: None,
            credentials,
            catalog: None,
            catalog_write: None,
        }))
    }

    pub(super) fn execute_delete(
        &mut self,
        table: String,
        file_col: String,
        pos_col: String,
        plan: LogicalPlan,
        explain: Option<ExplainOptions>,
    ) -> exn::Result<SqlOutput, DataFrameError> {
        self.execute_dml(DmlExecutionRequest {
            kind: DmlKind::Delete,
            table,
            file_col,
            pos_col,
            row_id_col: None,
            plan,
            explain,
        })
    }

    pub(super) fn execute_update(
        &mut self,
        table: String,
        file_col: String,
        pos_col: String,
        row_id_col: String,
        plan: LogicalPlan,
        explain: Option<ExplainOptions>,
    ) -> exn::Result<SqlOutput, DataFrameError> {
        self.execute_dml(DmlExecutionRequest {
            kind: DmlKind::Update,
            table,
            file_col,
            pos_col,
            row_id_col: Some(row_id_col),
            plan,
            explain,
        })
    }

    pub(super) fn execute_merge(
        &mut self,
        table: String,
        file_col: String,
        pos_col: String,
        row_id_col: String,
        plan: LogicalPlan,
        explain: Option<ExplainOptions>,
    ) -> exn::Result<SqlOutput, DataFrameError> {
        self.execute_dml(DmlExecutionRequest {
            kind: DmlKind::Merge,
            table,
            file_col,
            pos_col,
            row_id_col: Some(row_id_col),
            plan,
            explain,
        })
    }

    fn execute_dml(&mut self, req: DmlExecutionRequest) -> exn::Result<SqlOutput, DataFrameError> {
        let outcome = self.execute_dml_outcome(req)?;
        if outcome.committed {
            self.refresh_optimized_target(&outcome.target.as_optimize_location())?;
            self.clear_adhoc_sources();
        }
        Ok(outcome.output)
    }

    /// Executes a bound `DELETE` or `UPDATE` (or its `EXPLAIN`) honoring `self.cancel_flag`
    /// without mutating existing catalog registrations; callers commit-refresh their own catalog
    /// when `outcome.committed` is true.
    ///
    /// When an intervening pure-physical `replace` (`OPTIMIZE`) compacts a targeted data file
    /// between the locator scan and commit, transparently refreshes the target snapshot and
    /// retries up to [`MAX_PHYSICAL_REPLACE_RETRIES`] times. Intervening data mutations never
    /// trigger a blind retry.
    pub fn execute_dml_outcome(
        &mut self,
        req: DmlExecutionRequest,
    ) -> exn::Result<DmlOutcome, DataFrameError> {
        let DmlExecutionRequest {
            kind,
            table,
            file_col,
            pos_col,
            row_id_col,
            plan,
            explain,
        } = req;
        let max_attempts = if explain.is_some() {
            1
        } else {
            MAX_PHYSICAL_REPLACE_RETRIES + 1
        };
        let mut plan = Some(plan);
        for attempt in 0..max_attempts {
            if self
                .cancel_flag
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
            {
                exn::bail!(DataFrameError::new(
                    goose_ir::ErrorCode::Cancelled,
                    format!("{} cancelled", kind.op_upper())
                ));
            }
            if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
                exn::bail!(DataFrameError::new(
                    goose_ir::ErrorCode::Timeout,
                    format!("{} timed out", kind.op_upper())
                ));
            }
            let attempt_plan = if attempt + 1 < max_attempts {
                plan.as_ref().expect("plan available for retry").clone()
            } else {
                plan.take().expect("plan available for final attempt")
            };
            let attempt_req = DmlExecutionRequest {
                kind,
                table: table.clone(),
                file_col: file_col.clone(),
                pos_col: pos_col.clone(),
                row_id_col: row_id_col.clone(),
                plan: attempt_plan,
                explain,
            };
            match self.execute_dml_outcome_once(attempt_req)? {
                DmlAttempt::Done(outcome) => return Ok(*outcome),
                DmlAttempt::RetryPhysicalReplace(err) => {
                    if attempt + 1 == max_attempts {
                        return Err(err);
                    }
                }
            }
        }
        unreachable!("loop returns on final attempt")
    }

    fn execute_dml_outcome_once(
        &mut self,
        req: DmlExecutionRequest,
    ) -> exn::Result<DmlAttempt, DataFrameError> {
        let DmlExecutionRequest {
            kind,
            table,
            file_col,
            pos_col,
            row_id_col,
            plan,
            explain,
        } = req;
        let _context = self.enter_context();
        let op = kind.op_upper();
        let past = kind.past_tense();
        let is_explain = explain.is_some();
        if !is_explain && self.is_read_only() {
            exn::bail!(DataFrameError::access_denied(
                "Mutating SQL is disabled for this session"
            ));
        }
        self.validate_workspace_write(&table)?;
        self.validate_write_mount(Some(&table))?;

        let target = self
            .resolve_iceberg_dml_target_for(&table, !is_explain, op)?
            .ok_or_else(|| DataFrameError::table_not_found(format!("Table '{table}' not found")))?;

        let open_path = target
            .metadata_location
            .as_deref()
            .unwrap_or(&target.location);
        let live_src =
            IcebergTableSource::open_location(&table, open_path, None, target.credentials.clone())
                .map_err(DataFrameError::from_io)?;
        if !is_explain && target.catalog.is_none() {
            self.check_owner(&table, live_src.property("goose.managed_by"))
                .map_err(DataFrameError::from_io)?;
        }
        let base_snapshot_id = live_src.current_snapshot_id();
        let resolved_meta = live_src.metadata_location().map(str::to_owned);

        if !is_explain && kind != DmlKind::Merge && base_snapshot_id.is_none() {
            return Ok(DmlAttempt::Done(Box::new(DmlOutcome {
                output: ddl_status_output(&format!("{past} 0 rows"))?,
                target,
                affected_rows: 0,
                committed: false,
            })));
        }

        let staging_meta = if !is_explain && matches!(kind, DmlKind::Update | DmlKind::Merge) {
            Some(
                DmlStagingMetadata::from_table_source(
                    &live_src,
                    &target.location,
                    &target.credentials,
                    &self.write_origin,
                )
                .map_err(DataFrameError::from_io)?,
            )
        } else {
            None
        };

        let target_alias = self.next_temp_alias("__goose_dml_target", None);
        let subquery_alias = self.next_temp_alias("__goose_dml_self", Some(&target_alias));
        let target_loc_for_match = target.location.clone();
        let rebind_ctx = DmlRebindCtx {
            table_name: &table,
            file_col: &file_col,
            pos_col: &pos_col,
            row_id_col: row_id_col.as_deref(),
            target_alias: &target_alias,
            subquery_alias: &subquery_alias,
        };
        let (rewritten_plan, self_ref_matches, rebound_schemas) =
            rebind_dml_scans(plan, &rebind_ctx, |scan_name| {
                // Never rebind explicit table-function / time-travel / metadata scans.
                if scan_name.starts_with("goose_scan://") {
                    return false;
                }
                if scan_name == table {
                    return true;
                }
                if let Some(src) = self.registered_source(scan_name) {
                    return self.registered_target(scan_name).is_some()
                        && src
                            .as_any()
                            .downcast_ref::<IcebergTableSource>()
                            .is_some_and(|ice| {
                                goose_io::same_storage_location(
                                    ice.table_location(),
                                    &target_loc_for_match,
                                )
                            });
                }
                self.runtime_mount_for_table(scan_name).is_some()
                    && self
                        .resolve_iceberg_dml_target(scan_name, false)
                        .ok()
                        .flatten()
                        .is_some_and(|other| {
                            goose_io::same_storage_location(&other.location, &target_loc_for_match)
                        })
            })?;

        let live_schema = goose_vector::TableSource::schema(&live_src);
        for bound_visible in &rebound_schemas {
            if bound_visible.len() != live_schema.fields.len()
                || bound_visible
                    .iter()
                    .zip(&live_schema.fields)
                    .any(|(b, l)| b.name != l.name || b.data_type != l.data_type)
            {
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "Target table '{table}' schema changed since statement binding; retry statement"
                )));
            }
        }

        let self_ref_src = if self_ref_matches > 0 {
            let self_open = resolved_meta.as_deref().unwrap_or(open_path);
            Some(
                IcebergTableSource::open_location(
                    &table,
                    self_open,
                    base_snapshot_id,
                    target.credentials.clone(),
                )
                .map_err(DataFrameError::from_io)?,
            )
        } else {
            None
        };
        let empty_table_write_config = if base_snapshot_id.is_none() && kind == DmlKind::Merge {
            Some((
                live_src
                    .writable_options()
                    .map_err(DataFrameError::from_io)?
                    .unwrap_or_default(),
                live_src.partition_columns(),
            ))
        } else {
            None
        };
        let locator_src = match row_id_col.as_deref() {
            Some(rid) => live_src
                .with_row_locator_and_lineage_columns(&file_col, &pos_col, rid)
                .map_err(DataFrameError::from_io)?,
            None => live_src
                .with_row_locator_columns(&file_col, &pos_col)
                .map_err(DataFrameError::from_io)?,
        };

        let mut guard = TempCatalogGuard::new(self);
        guard.insert(target_alias, Arc::new(locator_src));
        if let Some(plain_src) = self_ref_src {
            guard.insert(subquery_alias, Arc::new(plain_src));
        }

        if let Some(opts) = explain {
            let plan_text = PlannedQuery {
                ctx: guard.ctx,
                plan: rewritten_plan,
                sink: None,
            }
            .explain(opts.verbose, opts.format)?;
            drop(guard);
            return Ok(DmlAttempt::Done(Box::new(DmlOutcome {
                output: SqlOutput::Explain(plan_text),
                target,
                affected_rows: 0,
                committed: false,
            })));
        }

        let (batches, _profile) = PlannedQuery {
            ctx: guard.ctx,
            plan: rewritten_plan,
            sink: None,
        }
        .collect_with_profile(None)?;
        drop(guard);

        if self
            .cancel_flag
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            exn::bail!(DataFrameError::new(
                goose_ir::ErrorCode::Cancelled,
                format!("{op} cancelled")
            ));
        }
        if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
            exn::bail!(DataFrameError::new(
                goose_ir::ErrorCode::Timeout,
                format!("{op} timed out before commit")
            ));
        }

        let update_schema_arc = staging_meta.as_ref().map(|m| {
            let mut fields = m.schema().fields.clone();
            fields.push(goose_ir::Field::new(
                "_row_id",
                goose_ir::DataType::Int64,
                true,
            ));
            Arc::new(goose_ir::Schema::new(fields))
        });
        let row_id_col_idx = if kind == DmlKind::Merge { 3 } else { 2 };
        let data_offset = match kind {
            DmlKind::Delete => 2,
            DmlKind::Update => 3,
            DmlKind::Merge => 4,
        };
        let expected_cols = data_offset + staging_meta.as_ref().map_or(0, |m| m.schema().len());
        let mut deleted_positions: BTreeMap<String, Vec<u64>> = BTreeMap::new();
        let mut seen_matched_positions: HashMap<String, HashSet<u64>> = HashMap::new();
        let mut staged_batches: Vec<RowVector> = Vec::new();
        let mut merge_deleted = 0u64;
        let mut merge_updated = 0u64;
        let mut merge_inserted = 0u64;
        for raw_batch in batches {
            let batch = if raw_batch.selection.is_some() {
                raw_batch.compact()
            } else {
                raw_batch
            };
            if batch.num_rows == 0 {
                continue;
            }
            if batch.columns.len() != expected_cols {
                exn::bail!(DataFrameError::internal(format!(
                    "{op} locator query returned {} columns, expected {expected_cols}",
                    batch.columns.len()
                )));
            }
            let mut staged_indices: Vec<u32> = Vec::new();
            for r in 0..batch.num_rows {
                let action = if kind == DmlKind::Merge {
                    read_i32_row(&batch.columns[2], r).ok_or_else(|| {
                        DataFrameError::internal("MERGE action column returned non-integer value")
                    })?
                } else if kind == DmlKind::Update {
                    2
                } else {
                    1
                };
                if action == 1 || action == 2 {
                    let path = borrow_utf8_row(&batch.columns[0], r).ok_or_else(|| {
                        DataFrameError::internal(format!(
                            "{op} locator file column returned non-string value"
                        ))
                    })?;
                    let pos = read_i64_row(&batch.columns[1], r).ok_or_else(|| {
                        DataFrameError::internal(format!(
                            "{op} locator pos column returned non-integer value"
                        ))
                    })?;
                    let pos = u64::try_from(pos).map_err(|_| {
                        DataFrameError::internal(format!(
                            "{op} locator returned negative row position"
                        ))
                    })?;
                    if matches!(kind, DmlKind::Update | DmlKind::Merge) {
                        let is_new = if let Some(set) = seen_matched_positions.get_mut(path) {
                            set.insert(pos)
                        } else {
                            let mut set = HashSet::new();
                            set.insert(pos);
                            seen_matched_positions.insert(path.to_owned(), set);
                            true
                        };
                        if !is_new {
                            exn::bail!(DataFrameError::invalid_sql(format!(
                                "{op} matched multiple source rows for the same target row"
                            )));
                        }
                    }
                    if let Some(vec) = deleted_positions.get_mut(path) {
                        vec.push(pos);
                    } else {
                        deleted_positions.insert(path.to_owned(), vec![pos]);
                    }
                }
                match action {
                    1 => merge_deleted += 1,
                    2 => {
                        merge_updated += 1;
                        staged_indices.push(r as u32);
                    }
                    3 => {
                        merge_inserted += 1;
                        staged_indices.push(r as u32);
                    }
                    other => {
                        exn::bail!(DataFrameError::internal(format!(
                            "Unexpected MERGE action tag {other}"
                        )));
                    }
                }
            }
            if let (Some(meta), Some(schema_arc)) = (&staging_meta, &update_schema_arc)
                && !staged_indices.is_empty()
            {
                let data_cols = &batch.columns[data_offset..];
                for (field, col) in meta.schema().fields.iter().zip(data_cols.iter()) {
                    if !field.nullable && staged_indices.iter().any(|&r| col.is_null(r as usize)) {
                        exn::bail!(DataFrameError::invalid_sql(format!(
                            "Cannot assign NULL to NOT NULL column '{}'",
                            field.name
                        )));
                    }
                }
                let mut cols = Vec::with_capacity(data_cols.len() + 1);
                cols.extend_from_slice(data_cols);
                cols.push(batch.columns[row_id_col_idx].clone());
                let data_batch = RowVector::new(Arc::clone(schema_arc), cols)
                    .map_err(|e| DataFrameError::internal(e.to_string()))?;
                let dense_staged = if staged_indices.len() == batch.num_rows {
                    data_batch
                } else {
                    data_batch
                        .with_selection(SelectivityVector::from_sorted_u32_indices(
                            batch.num_rows,
                            &staged_indices,
                        ))
                        .compact()
                };
                staged_batches.push(dense_staged);
            }
        }

        if deleted_positions.is_empty() && staged_batches.is_empty() {
            return Ok(DmlAttempt::Done(Box::new(DmlOutcome {
                output: ddl_status_output(&format!("{past} 0 rows"))?,
                target,
                affected_rows: 0,
                committed: false,
            })));
        }
        let Some(base_snapshot_id) = base_snapshot_id else {
            // Empty-table MERGE with pure WHEN NOT MATCHED THEN INSERT rows.
            let Some(meta) = &staging_meta else {
                return Ok(DmlAttempt::Done(Box::new(DmlOutcome {
                    output: ddl_status_output(&format!("{past} 0 rows"))?,
                    target,
                    affected_rows: 0,
                    committed: false,
                })));
            };
            let staged = stage_dml_batches_with_row_ids(
                meta,
                &staged_batches,
                &target.location,
                &target.credentials,
            )
            .map_err(DataFrameError::from_io)?;
            let (files, _stage_guard) = staged.into_files_with_guard();
            let (mut opts, partition_by) = empty_table_write_config.unwrap_or_default();
            opts.write_origin = self.write_origin.clone();
            opts.iceberg_expected_snapshot = goose_ir::IcebergSnapshotPrecondition::RequireEmpty;
            opts.iceberg_catalog = target.catalog_write.clone().map(Box::new);
            IcebergTableWriter::commit_parquet_files_location_with_options(
                &target.location,
                meta.schema(),
                &partition_by,
                &files,
                goose_io::SinkWriteMode::Append,
                &opts,
                &target.credentials,
            )
            .map_err(DataFrameError::from_io)?;
            let affected_rows = merge_inserted;
            return Ok(DmlAttempt::Done(Box::new(DmlOutcome {
                output: ddl_status_output(&format!("{past} {affected_rows} rows"))?,
                target,
                affected_rows,
                committed: true,
            })));
        };
        let mut req = IcebergDmlRequest::new(base_snapshot_id);
        req.base_spec_id = staging_meta.as_ref().map(DmlStagingMetadata::spec_id);
        req.deleted_positions = deleted_positions;
        req.write_origin = self.write_origin.clone();

        let _stage_guard = if let Some(meta) = &staging_meta
            && !staged_batches.is_empty()
        {
            let staged = stage_dml_batches_with_row_ids(
                meta,
                &staged_batches,
                &target.location,
                &target.credentials,
            )
            .map_err(DataFrameError::from_io)?;
            let (files, guard) = staged.into_files_with_guard();
            req.added_files = files;
            Some(guard)
        } else {
            None
        };

        let commit_res = match target.catalog.clone() {
            Some(catalog_target) => commit_iceberg_dml_catalog(
                &target.location,
                catalog_target,
                req,
                &target.credentials,
            ),
            None => commit_iceberg_dml_location(&target.location, req, &target.credentials),
        };
        let report = match commit_res {
            Ok(report) => report,
            Err(err) if is_retryable_physical_replace_conflict(&err) => {
                return Ok(DmlAttempt::RetryPhysicalReplace(DataFrameError::from_io(
                    err,
                )));
            }
            Err(err) => return Err(DataFrameError::from_io(err)),
        };

        let affected_rows = match kind {
            DmlKind::Delete => report.deleted_rows,
            DmlKind::Update => report.inserted_rows,
            DmlKind::Merge => merge_deleted + merge_updated + merge_inserted,
        };
        Ok(DmlAttempt::Done(Box::new(DmlOutcome {
            output: ddl_status_output(&format!("{past} {affected_rows} rows"))?,
            target,
            affected_rows,
            committed: report.committed,
        })))
    }
}
