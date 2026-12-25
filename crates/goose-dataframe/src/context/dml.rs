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

//! Row-level SQL DML execution (`DELETE FROM`) over Apache Iceberg tables.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use goose_io::IcebergTableSource;
use goose_io::credentials::StorageCredentials;
use goose_io::iceberg::CatalogTableTarget;
use goose_io::iceberg::IcebergDmlRequest;
use goose_io::iceberg::commit_iceberg_dml_catalog;
use goose_io::iceberg::commit_iceberg_dml_location;
use goose_io::iceberg::s3_cas_catalog::S3CasTableTarget;
use goose_io::mounts::MountKind;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::SinkFormat;
use goose_ir::Transformed;
use goose_ir::transform_expr_up_infallible;
use goose_ir::transform_plan_exprs_infallible;
use goose_ir::transform_plan_up_infallible;
use goose_sql::ExplainOptions;
use goose_vector::DecodedRow;
use goose_vector::FlatVector;
use goose_vector::Vector;

use super::PlannedQuery;
use super::SessionContext;
use super::SqlOutput;
use super::ddl_status_output;
use super::optimize::OptimizeLocation;
use crate::DataFrameError;

/// Resolved writable Iceberg table target for row-level DML statements.
#[derive(Clone, Debug)]
pub struct DmlTarget {
    pub location: String,
    pub metadata_location: Option<String>,
    pub credentials: StorageCredentials,
    pub catalog: Option<CatalogTableTarget>,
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

/// Outcome returned by [`SessionContext::execute_delete_outcome`].
pub struct DeleteOutcome {
    pub output: SqlOutput,
    pub target: DmlTarget,
    pub deleted_rows: u64,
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

/// Recursively rewrites the DML target `TableScan` (carrying both synthetic locator columns) to
/// `target_alias` and rewrites any other unpinned scan targeting the same physical Iceberg table
/// (including qualified aliases like `default.t` / `mount.t` and scans inside `ScalarSubquery`,
/// `InSubquery`, `Exists`, and expanded views) to `subquery_alias` so every scan reads the exact
/// same pinned snapshot. Captures the bound visible schema of every rebound scan for drift checks.
#[expect(
    clippy::too_many_arguments,
    reason = "Recursive helper threads target/subquery aliases, matcher closure, and output accumulators"
)]
fn rebind_dml_scans_inner<F>(
    plan: LogicalPlan,
    table_name: &str,
    file_col: &str,
    pos_col: &str,
    target_alias: &str,
    subquery_alias: &str,
    is_same_target: &mut F,
    target_matches: &mut usize,
    self_ref_matches: &mut usize,
    rebound_schemas: &mut Vec<Vec<goose_ir::Field>>,
) -> LogicalPlan
where
    F: FnMut(&str) -> bool,
{
    transform_plan_up_infallible(plan, &mut |mut node| {
        if let LogicalPlan::TableScan(ref mut spec) = node {
            if spec.table_name == table_name
                && spec.schema.index_of(file_col).is_some()
                && spec.schema.index_of(pos_col).is_some()
            {
                *target_matches += 1;
                let visible = spec
                    .schema
                    .fields
                    .iter()
                    .filter(|f| f.name != file_col && f.name != pos_col)
                    .cloned()
                    .collect();
                rebound_schemas.push(visible);
                spec.table_name = target_alias.to_owned();
                return Transformed::yes(node);
            }
            if is_same_target(&spec.table_name) {
                *self_ref_matches += 1;
                rebound_schemas.push(spec.schema.fields.clone());
                spec.table_name = subquery_alias.to_owned();
                return Transformed::yes(node);
            }
        }
        transform_plan_exprs_infallible(node, &mut |expr| {
            transform_expr_up_infallible(expr, &mut |mut e| match &mut e {
                Expr::ScalarSubquery(subquery)
                | Expr::InSubquery { subquery, .. }
                | Expr::Exists { subquery, .. } => {
                    **subquery = rebind_dml_scans_inner(
                        subquery.take(),
                        table_name,
                        file_col,
                        pos_col,
                        target_alias,
                        subquery_alias,
                        is_same_target,
                        target_matches,
                        self_ref_matches,
                        rebound_schemas,
                    );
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
    table_name: &str,
    file_col: &str,
    pos_col: &str,
    target_alias: &str,
    subquery_alias: &str,
    mut is_same_target: F,
) -> exn::Result<(LogicalPlan, usize, Vec<Vec<goose_ir::Field>>), DataFrameError>
where
    F: FnMut(&str) -> bool,
{
    let mut target_matches = 0usize;
    let mut self_ref_matches = 0usize;
    let mut rebound_schemas = Vec::new();
    let rewritten = rebind_dml_scans_inner(
        plan,
        table_name,
        file_col,
        pos_col,
        target_alias,
        subquery_alias,
        &mut is_same_target,
        &mut target_matches,
        &mut self_ref_matches,
        &mut rebound_schemas,
    );
    if target_matches != 1 {
        exn::bail!(DataFrameError::internal(format!(
            "Expected exactly 1 DML target scan for '{table_name}', found {target_matches}"
        )));
    }
    Ok((rewritten, self_ref_matches, rebound_schemas))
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
        let _context = self.enter_context();
        let io = DataFrameError::from_io;
        if let Some((mount, namespace, table)) = self.runtime_mount_for_table(name) {
            if require_write && mount.read_only {
                exn::bail!(DataFrameError::invalid_sql(
                    "Cannot DELETE from a read-only mount"
                ));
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
                return Ok(Some(DmlTarget {
                    location,
                    metadata_location: Some(loaded.pointer.metadata_location),
                    credentials,
                    catalog: Some(CatalogTableTarget::S3Cas(S3CasTableTarget {
                        warehouse: catalog.warehouse().to_owned(),
                        namespace: id.namespace,
                        name: id.name,
                    })),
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
                }));
            }
        }
        if self
            .registered_target(name)
            .is_some_and(|t| t.format != SinkFormat::Iceberg)
        {
            exn::bail!(DataFrameError::invalid_sql(
                "Row-level DELETE is currently supported only on Iceberg tables"
            ));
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
            exn::bail!(DataFrameError::invalid_sql(
                "Row-level DELETE is currently supported only on Iceberg tables"
            ));
        };
        if require_write && registered.is_some() && self.registered_target(name).is_none() {
            exn::bail!(DataFrameError::invalid_sql(
                "Row-level DELETE requires a writable Iceberg table"
            ));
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
        let outcome = self.execute_delete_outcome(table, file_col, pos_col, plan, explain)?;
        if outcome.committed {
            self.refresh_optimized_target(&outcome.target.as_optimize_location())?;
            self.clear_adhoc_sources();
        }
        Ok(outcome.output)
    }

    /// Executes a bound `DELETE` (or `EXPLAIN DELETE`) honoring `self.cancel_flag` without mutating
    /// existing catalog registrations; callers commit-refresh their own catalog when `deleted_rows
    /// > 0`.
    pub fn execute_delete_outcome(
        &mut self,
        table: String,
        file_col: String,
        pos_col: String,
        plan: LogicalPlan,
        explain: Option<ExplainOptions>,
    ) -> exn::Result<DeleteOutcome, DataFrameError> {
        let _context = self.enter_context();
        let is_explain = explain.is_some();
        if !is_explain && self.is_read_only() {
            exn::bail!(DataFrameError::access_denied(
                "Mutating SQL is disabled for this session"
            ));
        }
        self.validate_workspace_write(&table)?;
        self.validate_write_mount(Some(&table))?;

        let target = self
            .resolve_iceberg_dml_target(&table, !is_explain)?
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

        if !is_explain && base_snapshot_id.is_none() {
            return Ok(DeleteOutcome {
                output: ddl_status_output("Deleted 0 rows")?,
                target,
                deleted_rows: 0,
                committed: false,
            });
        }

        let target_alias = self.next_temp_alias("__goose_dml_target", None);
        let subquery_alias = self.next_temp_alias("__goose_dml_self", Some(&target_alias));
        let target_loc_for_match = target.location.clone();
        let (rewritten_plan, self_ref_matches, rebound_schemas) = rebind_dml_scans(
            plan,
            &table,
            &file_col,
            &pos_col,
            &target_alias,
            &subquery_alias,
            |scan_name| {
                // Never rebind explicit table-function / time-travel / metadata / adhoc URI scans.
                if scan_name.starts_with("goose_scan://")
                    || self.adhoc_sources.read().contains_key(scan_name)
                {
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
            },
        )?;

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
        let locator_src = live_src
            .with_row_locator_columns(&file_col, &pos_col)
            .map_err(DataFrameError::from_io)?;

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
            return Ok(DeleteOutcome {
                output: SqlOutput::Explain(plan_text),
                target,
                deleted_rows: 0,
                committed: false,
            });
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
                "DELETE cancelled"
            ));
        }
        if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
            exn::bail!(DataFrameError::new(
                goose_ir::ErrorCode::Timeout,
                "DELETE timed out before commit"
            ));
        }

        let mut deleted_positions: BTreeMap<String, Vec<u64>> = BTreeMap::new();
        for batch in &batches {
            if batch.columns.len() != 2 {
                exn::bail!(DataFrameError::internal(
                    "DELETE locator query must return exactly 2 columns"
                ));
            }
            for r in 0..batch.num_rows {
                if batch.selection.as_ref().is_some_and(|s| !s.is_selected(r)) {
                    continue;
                }
                let path = borrow_utf8_row(&batch.columns[0], r).ok_or_else(|| {
                    DataFrameError::internal("DELETE locator file column returned non-string value")
                })?;
                let pos = read_i64_row(&batch.columns[1], r).ok_or_else(|| {
                    DataFrameError::internal("DELETE locator pos column returned non-integer value")
                })?;
                let pos = u64::try_from(pos).map_err(|_| {
                    DataFrameError::internal("DELETE locator returned negative row position")
                })?;
                if let Some(vec) = deleted_positions.get_mut(path) {
                    vec.push(pos);
                } else {
                    deleted_positions.insert(path.to_owned(), vec![pos]);
                }
            }
        }

        let Some(base_snapshot_id) = base_snapshot_id else {
            return Ok(DeleteOutcome {
                output: ddl_status_output("Deleted 0 rows")?,
                target,
                deleted_rows: 0,
                committed: false,
            });
        };
        if deleted_positions.is_empty() {
            return Ok(DeleteOutcome {
                output: ddl_status_output("Deleted 0 rows")?,
                target,
                deleted_rows: 0,
                committed: false,
            });
        }
        let mut req = IcebergDmlRequest::new(base_snapshot_id);
        req.deleted_positions = deleted_positions;
        req.write_origin = self.write_origin.clone();

        let report = match target.catalog.clone() {
            Some(catalog_target) => commit_iceberg_dml_catalog(
                &target.location,
                catalog_target,
                req,
                &target.credentials,
            )
            .map_err(DataFrameError::from_io)?,
            None => commit_iceberg_dml_location(&target.location, req, &target.credentials)
                .map_err(DataFrameError::from_io)?,
        };

        Ok(DeleteOutcome {
            output: ddl_status_output(&format!("Deleted {} rows", report.deleted_rows))?,
            target,
            deleted_rows: report.deleted_rows,
            committed: report.committed,
        })
    }
}
