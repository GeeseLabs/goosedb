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

//! Binding upstream materialized job results and staged uploads as read-only cell input tables.

use std::sync::Arc;

use goose_sql::SchemaProvider;

use super::JobManager;
use super::JobRequest;
use super::JobState;
use super::PageError;
use super::id::is_valid_job_id;
use super::uploads;
use crate::ControlError;
use crate::ControlPlane;

const MAX_INPUTS_PER_JOB: usize = 32;

fn is_valid_cell_alias(alias: &str) -> bool {
    let mut bytes = alias.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    alias.len() <= 64
        && (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

impl JobManager {
    pub(super) fn bind_job_inputs(
        &self,
        control: &ControlPlane,
        req: &JobRequest,
    ) -> exn::Result<Vec<Arc<uploads::Upload>>, ControlError> {
        let mut pins = Vec::new();
        if req.inputs.is_empty() {
            return Ok(pins);
        }
        if req.inputs.len() > MAX_INPUTS_PER_JOB {
            exn::bail!(ControlError::invalid_sql(format!(
                "Too many cell inputs ({}); maximum is {MAX_INPUTS_PER_JOB}",
                req.inputs.len()
            )));
        }
        // Per-request workspace settings are untrusted: they may only tighten below the server cap.
        let max_rows = req
            .workspace
            .as_ref()
            .and_then(|w| w.limits.max_cell_input_rows)
            .map_or(self.options.max_input_rows, |req_cap| {
                req_cap.min(self.options.max_input_rows)
            });
        let max_bytes = req
            .workspace
            .as_ref()
            .and_then(|w| w.limits.max_cell_input_bytes)
            .map_or(self.options.max_input_bytes, |req_cap| {
                req_cap.min(self.options.max_input_bytes)
            });

        let mut seen_lower = std::collections::HashSet::with_capacity(req.inputs.len());
        let catalog_view = control.catalog_view();
        let active_db = req
            .workspace
            .as_ref()
            .and_then(|w| w.defaults.catalog.as_deref())
            .map(str::to_ascii_lowercase);

        {
            let state = control.catalog.read_state();
            let effective = state.session.effective_catalog();
            let is_sample_qualified = |full: &str, ns: Option<&str>| -> bool {
                let lower = full.to_ascii_lowercase();
                let ns_lower = ns.map(str::to_ascii_lowercase);
                lower.starts_with("sample.")
                    || ns_lower
                        .as_deref()
                        .is_some_and(|n| n == "sample" || n.starts_with("sample."))
            };
            let matches_name = |full: &str, ns: Option<&str>, alias: &str| -> bool {
                if full.eq_ignore_ascii_case(alias) {
                    return true;
                }
                let sample = is_sample_qualified(full, ns);
                if sample {
                    let active_matches = active_db.as_deref().is_some_and(|db| {
                        full.to_ascii_lowercase().starts_with(&format!("{db}."))
                            || ns.is_some_and(|n| n.eq_ignore_ascii_case(db))
                    });
                    if !active_matches {
                        return false;
                    }
                }
                full.rsplit('.')
                    .next()
                    .is_some_and(|leaf| leaf.eq_ignore_ascii_case(alias))
            };

            for alias in req.inputs.keys() {
                if !is_valid_cell_alias(alias) {
                    exn::bail!(ControlError::invalid_sql(format!(
                        "Invalid cell input alias '{alias}': expected SQL identifier [A-Za-z_][A-Za-z0-9_]*"
                    )));
                }
                let lower = alias.to_ascii_lowercase();
                if !seen_lower.insert(lower) {
                    exn::bail!(ControlError::invalid_sql(format!(
                        "Duplicate cell input alias '{alias}' (case-insensitive)"
                    )));
                }
                let conflicts_catalog_view = catalog_view
                    .tables
                    .iter()
                    .any(|t| matches_name(&t.name, t.namespace.as_deref(), alias))
                    || catalog_view.catalogs.iter().any(|(cat, members)| {
                        let cat_sample = cat.eq_ignore_ascii_case("sample")
                            || cat.to_ascii_lowercase().starts_with("sample.");
                        members.iter().any(|m| {
                            let fq = if m.contains('.') {
                                m.clone()
                            } else {
                                format!("{cat}.{m}")
                            };
                            if cat_sample {
                                matches_name(&fq, Some(cat.as_str()), alias)
                            } else {
                                fq.eq_ignore_ascii_case(alias)
                                    || m.rsplit('.')
                                        .next()
                                        .is_some_and(|leaf| leaf.eq_ignore_ascii_case(alias))
                            }
                        })
                    });
                let conflicts = conflicts_catalog_view
                    || state.session.catalog_table_exists(alias).unwrap_or(false)
                    || state.session.table_schema(alias).is_some()
                    || state
                        .registrations
                        .keys()
                        .any(|k| matches_name(k, None, alias))
                    || effective.keys().any(|k| matches_name(k, None, alias));
                if conflicts {
                    exn::bail!(ControlError::invalid_sql(format!(
                        "Cell input alias '{alias}' conflicts with an existing table or view in the workspace/catalog; rename the cell to avoid ambiguity"
                    )));
                }
            }
        }

        let mut total_rows: usize = 0;
        let mut total_bytes: usize = 0;
        // Stage descriptors are replicated to each worker. Charge each alias,
        // even when several aliases refer to the same retained result. Leave
        // space for encoding and decoding under the tighter execution limit.
        let width = control.cluster.healthy_workers().len();
        let mut stage_budget = {
            let session = control.catalog.read_session();
            let config = session.config();
            let broadcast = usize::try_from(config.broadcast_threshold_bytes).unwrap_or(usize::MAX);
            let memory = config.memory_limit_bytes.unwrap_or(usize::MAX);
            self.options
                .max_inline_result_bytes
                .min(broadcast / width.max(1))
                .min(memory / 5)
        };
        // Deduplicate cumulative row/byte accounting when multiple aliases (e.g. `cell_1` and
        // `orders_by_day`) reference the same upstream job_id.
        let mut counted_jobs: std::collections::HashSet<&str> =
            std::collections::HashSet::with_capacity(req.inputs.len());
        let mut bound_sources: Vec<(String, Arc<dyn goose_io::TableSource>)> =
            Vec::with_capacity(req.inputs.len());

        for (alias, upstream_id) in &req.inputs {
            if let Some(id) = upstream_id.strip_prefix("upload:") {
                let upload = self.uploads.lookup(control, id)?;
                bound_sources.push((alias.clone(), upload.open(alias, &self.options)?));
                pins.push(upload);
                continue;
            }
            if !is_valid_job_id(upstream_id) {
                exn::bail!(ControlError::invalid_sql("Invalid upstream job ID"));
            }
            let Some(upstream) = self.store.get(upstream_id) else {
                exn::bail!(ControlError::new(
                    goose_ir::ErrorCode::Expired,
                    format!(
                        "Materialized result for cell '{alias}' (job {upstream_id}) has expired or is no longer retained; re-run the upstream cell"
                    ),
                ));
            };
            if upstream.tenant_id != req.tenant.id()
                || upstream.owner_subject != control.principal.subject
            {
                exn::bail!(ControlError::access_denied(format!(
                    "Upstream job {upstream_id} for cell '{alias}' is not accessible to this caller"
                )));
            }
            if upstream.state != JobState::Succeeded {
                exn::bail!(ControlError::invalid_sql(format!(
                    "Upstream cell '{alias}' (job {upstream_id}) is in state {:?}, expected SUCCEEDED",
                    upstream.state
                )));
            }
            let rows = upstream.total_rows;
            let first_seen = counted_jobs.insert(upstream_id);
            if first_seen {
                total_rows = total_rows.saturating_add(rows);
            }
            if rows > max_rows || total_rows > max_rows {
                exn::bail!(ControlError::invalid_sql(format!(
                    "Upstream cell '{alias}' (job {upstream_id}: {rows} rows, cumulative {total_rows} rows) exceeds cell input row limit ({max_rows} rows). Add a LIMIT, aggregate earlier, or raise the server limit via server Goosefile (`set max_cell_input_rows = ...`) or `goose serve --max-cell-input-rows`."
                )));
            }
            let data = self.results.open(&upstream).map_err(|err| match err {
                PageError::Expired => ControlError::new(
                    goose_ir::ErrorCode::Expired,
                    format!(
                        "Materialized result for cell '{alias}' (job {upstream_id}) has expired; re-run the upstream cell"
                    ),
                ),
                PageError::Io(msg) => ControlError::internal(format!(
                    "Cannot open materialized result for cell '{alias}' (job {upstream_id}): {msg}"
                )),
            })?;
            let bytes = match upstream.result.total_bytes {
                Some(b) => b,
                None if rows == 0 => 0,
                None => data.actual_bytes().ok_or_else(|| {
                    ControlError::invalid_sql(format!(
                        "Cannot determine materialized byte size for upstream cell '{alias}' (job {upstream_id}); refusing to bypass byte limit ({max_bytes} bytes)"
                    ))
                })?,
            };
            if first_seen {
                total_bytes = total_bytes.saturating_add(bytes);
            }
            if bytes > max_bytes || total_bytes > max_bytes {
                exn::bail!(ControlError::invalid_sql(format!(
                    "Upstream cell '{alias}' (job {upstream_id}: {bytes} bytes, cumulative {total_bytes} bytes) exceeds cell input byte limit ({max_bytes} bytes). Add a LIMIT, aggregate earlier, or raise the server limit via server Goosefile (`set max_cell_input_bytes = ...`) or `goose serve --max-cell-input-bytes`."
                )));
            }
            bound_sources.push((
                alias.clone(),
                data.into_table_source(alias.clone(), &mut stage_budget),
            ));
        }

        let mut state = control.catalog.write_state();
        for (alias, source) in bound_sources {
            state.registrations.remove(&alias);
            state.session.register_table(alias, source);
        }
        state.memory_epoch = state.memory_epoch.wrapping_add(1);
        Ok(pins)
    }
}
