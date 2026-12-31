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

//! Alpha-normalized plan fingerprinting, policy/schema hashing, and key computation.

use std::collections::HashMap;

use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::catalog_refresh::FileStamp;
use crate::result_cache::ResultCacheKey;
use crate::result_cache::probe::CacheProbe;
use crate::result_cache::probe::SourceFingerprint;
use crate::result_cache::probe::resolve_source_probe;

fn hash_str(h: &mut blake3::Hasher, value: &str) {
    h.update(&(value.len() as u64).to_le_bytes());
    h.update(value.as_bytes());
}

fn hash_opt_str(h: &mut blake3::Hasher, value: Option<&str>) {
    match value {
        Some(v) => {
            h.update(&[1]);
            hash_str(h, v);
        }
        None => {
            h.update(&[0]);
        }
    }
}

fn hash_opt_i64(h: &mut blake3::Hasher, value: Option<i64>) {
    match value {
        Some(v) => {
            h.update(&[1]);
            h.update(&v.to_le_bytes());
        }
        None => {
            h.update(&[0]);
        }
    }
}

fn hash_opt_u64(h: &mut blake3::Hasher, value: Option<u64>) {
    match value {
        Some(v) => {
            h.update(&[1]);
            h.update(&v.to_le_bytes());
        }
        None => {
            h.update(&[0]);
        }
    }
}

fn hash_opt_digest(h: &mut blake3::Hasher, value: Option<[u8; 32]>) {
    match value {
        Some(digest) => {
            h.update(&[1]);
            h.update(&digest);
        }
        None => {
            h.update(&[0]);
        }
    }
}

pub(crate) fn hash_stamp(h: &mut blake3::Hasher, stamp: &FileStamp) {
    hash_str(h, &stamp.0);
    h.update(&stamp.1.to_le_bytes());
    h.update(&stamp.2.to_le_bytes());
}

fn hash_source_fingerprint(h: &mut blake3::Hasher, name: &str, fp: &SourceFingerprint) {
    hash_str(h, name);
    match fp {
        SourceFingerprint::Iceberg {
            location,
            metadata_location,
            active_snapshot_id,
            current_snapshot_id,
            pinned,
            format_version,
            metadata,
        } => {
            h.update(&[1]);
            hash_str(h, location);
            hash_opt_str(h, metadata_location.as_deref());
            hash_opt_i64(h, *active_snapshot_id);
            hash_opt_i64(h, *current_snapshot_id);
            hash_opt_i64(h, *pinned);
            h.update(&format_version.to_le_bytes());
            match metadata {
                Some(stamp) => {
                    h.update(&[1]);
                    hash_stamp(h, stamp);
                }
                None => {
                    h.update(&[0]);
                }
            }
        }
        SourceFingerprint::Files { kind, stamps } => {
            h.update(&[2]);
            hash_str(h, kind);
            h.update(&(stamps.len() as u64).to_le_bytes());
            for stamp in stamps {
                hash_stamp(h, stamp);
            }
        }
        SourceFingerprint::Memory {
            name,
            revision,
            catalog_revision,
            rows,
            bytes,
        } => {
            h.update(&[3]);
            hash_str(h, name);
            hash_str(h, revision);
            h.update(&catalog_revision.to_le_bytes());
            h.update(&rows.unwrap_or(u64::MAX).to_le_bytes());
            h.update(&bytes.unwrap_or(u64::MAX).to_le_bytes());
        }
        SourceFingerprint::Sample { name, rows, bytes } => {
            h.update(&[4]);
            hash_str(h, name);
            h.update(&rows.unwrap_or(u64::MAX).to_le_bytes());
            h.update(&bytes.unwrap_or(u64::MAX).to_le_bytes());
        }
    }
}

struct PlanNormalizer<'a> {
    fingerprint: &'a mut blake3::Hasher,
    col_ids: HashMap<ColumnId, ColumnId>,
    next_col: u32,
    cte_ids: HashMap<u64, u64>,
    next_cte: u64,
}

impl<'a> PlanNormalizer<'a> {
    fn new(fingerprint: &'a mut blake3::Hasher) -> Self {
        Self {
            fingerprint,
            col_ids: HashMap::new(),
            next_col: 1,
            cte_ids: HashMap::new(),
            next_cte: 1,
        }
    }

    fn map_col(&mut self, id: ColumnId) -> ColumnId {
        if !id.is_bound() {
            return ColumnId::UNBOUND;
        }
        *self.col_ids.entry(id).or_insert_with(|| {
            let assigned = ColumnId(self.next_col);
            self.next_col = self.next_col.saturating_add(1);
            assigned
        })
    }

    fn map_cte(&mut self, id: u64) -> u64 {
        *self.cte_ids.entry(id).or_insert_with(|| {
            let assigned = self.next_cte;
            self.next_cte = self.next_cte.saturating_add(1);
            assigned
        })
    }

    fn normalize_qualifier(&mut self, qualifier: &mut Option<String>) {
        if let Some(raw) = qualifier
            .as_deref()
            .and_then(|q| q.strip_prefix("\u{1}recursive:"))
            .and_then(|id| id.parse::<u64>().ok())
        {
            *qualifier = Some(format!("\u{1}recursive:{}", self.map_cte(raw)));
        }
    }

    fn normalize_schema(&mut self, schema: &mut Schema) {
        let fields = schema
            .fields()
            .iter()
            .map(|f| {
                let mut cloned = f.clone();
                cloned.id = self.map_col(cloned.id);
                self.normalize_qualifier(&mut cloned.qualifier);
                cloned
            })
            .collect();
        *schema = Schema::new(fields);
    }

    fn hash_literal(&mut self, value: &ScalarValue) {
        // Debug renders variants as JSON. The binary encoding retains nested type tags.
        if let ScalarValue::Variant(value) = value {
            let bytes = value.as_bytes();
            self.fingerprint.update(&(bytes.len() as u64).to_le_bytes());
            self.fingerprint.update(bytes);
        }
    }

    fn normalize_expr(&mut self, expr: &mut Expr) {
        match expr {
            Expr::OuterColumn { id, qualifier, .. } | Expr::Column { id, qualifier, .. } => {
                *id = self.map_col(*id);
                self.normalize_qualifier(qualifier);
            }
            Expr::Literal(value) => self.hash_literal(value),
            Expr::ScalarSubquery(sub) | Expr::Exists { subquery: sub, .. } => {
                self.normalize_plan(sub);
            }
            Expr::InSubquery { expr, subquery, .. } => {
                self.normalize_expr(expr);
                self.normalize_plan(subquery);
            }
            Expr::BinaryExpr { left, right, .. } => {
                self.normalize_expr(left);
                self.normalize_expr(right);
            }
            Expr::UnaryExpr { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::TryCast { expr, .. }
            | Expr::Try(expr)
            | Expr::IsNull(expr)
            | Expr::IsNotNull(expr) => {
                self.normalize_expr(expr);
            }
            Expr::Aggregate {
                args,
                order_by,
                filter,
                ..
            } => {
                for arg in args {
                    self.normalize_expr(arg);
                }
                for sort in order_by {
                    self.normalize_expr(&mut sort.expr);
                }
                if let Some(f) = filter {
                    self.normalize_expr(f);
                }
            }
            Expr::ExternalScalar { args, .. } | Expr::ScalarFunction { args, .. } => {
                for arg in args {
                    self.normalize_expr(arg);
                }
            }
            Expr::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                if let Some(op) = operand {
                    self.normalize_expr(op);
                }
                for (w, t) in when_then {
                    self.normalize_expr(w);
                    self.normalize_expr(t);
                }
                if let Some(el) = else_expr {
                    self.normalize_expr(el);
                }
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                self.normalize_expr(expr);
                self.normalize_expr(low);
                self.normalize_expr(high);
            }
            Expr::InList { expr, list, .. } => {
                self.normalize_expr(expr);
                for item in list {
                    self.normalize_expr(item);
                }
            }
        }
    }

    fn normalize_plan(&mut self, plan: &mut LogicalPlan) {
        match plan {
            LogicalPlan::TableScan(scan) => {
                self.normalize_schema(&mut scan.schema);
                for f in &mut scan.filters {
                    self.normalize_expr(f);
                }
            }
            LogicalPlan::Filter { input, predicate } => {
                self.normalize_plan(input);
                self.normalize_expr(predicate);
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                self.normalize_plan(input);
                for e in exprs {
                    self.normalize_expr(e);
                }
                self.normalize_schema(schema);
            }
            LogicalPlan::Aggregate {
                input,
                group_exprs,
                aggr_exprs,
                schema,
                ..
            } => {
                self.normalize_plan(input);
                for e in group_exprs {
                    self.normalize_expr(e);
                }
                for e in aggr_exprs {
                    self.normalize_expr(e);
                }
                self.normalize_schema(schema);
            }
            LogicalPlan::Join {
                left,
                right,
                condition,
                schema,
                ..
            } => {
                self.normalize_plan(left);
                self.normalize_plan(right);
                if let Some(cond) = condition {
                    self.normalize_expr(cond);
                }
                self.normalize_schema(schema);
            }
            LogicalPlan::Sort { input, exprs } => {
                self.normalize_plan(input);
                for s in exprs {
                    self.normalize_expr(&mut s.expr);
                }
            }
            LogicalPlan::Limit { input, .. } => {
                self.normalize_plan(input);
            }
            LogicalPlan::Union { inputs, schema } => {
                for input in inputs {
                    self.normalize_plan(input);
                }
                self.normalize_schema(schema);
            }
            LogicalPlan::Values { schema, rows } => {
                self.normalize_schema(schema);
                for value in rows.iter().flatten() {
                    self.hash_literal(value);
                }
            }
            LogicalPlan::Window {
                input,
                window_exprs,
                schema,
                ..
            } => {
                self.normalize_plan(input);
                for w in window_exprs {
                    for arg in &mut w.args {
                        self.normalize_expr(arg);
                    }
                    for p in &mut w.partition_by {
                        self.normalize_expr(p);
                    }
                    for o in &mut w.order_by {
                        self.normalize_expr(&mut o.expr);
                    }
                    if let Some(f) = &mut w.filter {
                        self.normalize_expr(f);
                    }
                }
                self.normalize_schema(schema);
            }
            LogicalPlan::Unnest {
                outer_on,
                input,
                exprs,
                fields,
                ..
            } => {
                self.normalize_plan(input);
                for e in exprs {
                    self.normalize_expr(e);
                }
                if let Some(cond) = outer_on {
                    self.normalize_expr(cond);
                }
                for f in fields {
                    f.id = self.map_col(f.id);
                    self.normalize_qualifier(&mut f.qualifier);
                }
            }
            LogicalPlan::WithCtes { ctes, body } => {
                for cte in ctes {
                    cte.id = self.map_cte(cte.id);
                    self.normalize_plan(&mut cte.plan);
                }
                self.normalize_plan(body);
            }
            LogicalPlan::CteRef { id, schema } => {
                *id = self.map_cte(*id);
                self.normalize_schema(schema);
            }
        }
    }
}

fn hash_schema_semantic(h: &mut blake3::Hasher, schema: &Schema) {
    h.update(&(schema.fields().len() as u64).to_le_bytes());
    for field in schema.fields() {
        hash_str(h, &field.name);
        hash_str(h, &format!("{:?}", field.data_type));
        h.update(&[u8::from(field.nullable)]);
    }
}

fn hash_location_policy(h: &mut blake3::Hasher, policy: &goose_io::LocationPolicy) {
    match &policy.local {
        goose_io::LocalPathPolicy::Unrestricted => {
            h.update(&[0]);
        }
        goose_io::LocalPathPolicy::Confined { roots } => {
            h.update(&[1]);
            let mut root_strs: Vec<String> = roots
                .iter()
                .map(|p| p.to_string_lossy().into_owned())
                .collect();
            root_strs.sort();
            root_strs.dedup();
            h.update(&(root_strs.len() as u64).to_le_bytes());
            for root in root_strs {
                hash_str(h, &root);
            }
        }
    }
    hash_str(h, &format!("{:?}", policy.http));
    let mut denied_local: Vec<String> = policy
        .denied_local_roots()
        .iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    denied_local.sort();
    denied_local.dedup();
    h.update(&(denied_local.len() as u64).to_le_bytes());
    for root in denied_local {
        hash_str(h, &root);
    }
    let mut denied_remote = policy.denied_remote_prefixes().to_vec();
    denied_remote.sort();
    denied_remote.dedup();
    h.update(&(denied_remote.len() as u64).to_le_bytes());
    for prefix in denied_remote {
        hash_str(h, &prefix);
    }
    h.update(&[u8::from(policy.has_remote_grant_enforcement())]);
    let grants = policy.grants();
    h.update(&(grants.len() as u64).to_le_bytes());
    for grant in grants {
        hash_str(h, &grant.to_string());
    }
    let excluded = policy.excluded_local_grant_roots();
    h.update(&(excluded.len() as u64).to_le_bytes());
    for root in excluded {
        hash_str(h, &root.to_string_lossy());
    }
}

fn hash_access_policy(h: &mut blake3::Hasher, policy: Option<&crate::CatalogAccessPolicy>) {
    match policy {
        None => {
            h.update(&[0]);
        }
        Some(policy) => {
            h.update(&[1, u8::from(policy.default_deny)]);
            h.update(&(policy.catalogs.len() as u64).to_le_bytes());
            for (name, rule) in &policy.catalogs {
                hash_str(h, name);
                h.update(&[u8::from(rule.public)]);
                let mut allow: Vec<&str> = rule.allow_roles.iter().map(String::as_str).collect();
                allow.sort_unstable();
                allow.dedup();
                h.update(&(allow.len() as u64).to_le_bytes());
                for r in allow {
                    hash_str(h, r);
                }
                let mut maintain: Vec<&str> =
                    rule.maintain_roles.iter().map(String::as_str).collect();
                maintain.sort_unstable();
                maintain.dedup();
                h.update(&(maintain.len() as u64).to_le_bytes());
                for r in maintain {
                    hash_str(h, r);
                }
                let mut write: Vec<&str> = rule.write_roles.iter().map(String::as_str).collect();
                write.sort_unstable();
                write.dedup();
                h.update(&(write.len() as u64).to_le_bytes());
                for r in write {
                    hash_str(h, r);
                }
            }
        }
    }
}

fn hash_plan(hasher: &mut blake3::Hasher, mut plan: LogicalPlan) {
    PlanNormalizer::new(hasher).normalize_plan(&mut plan);
    hash_str(hasher, &format!("{plan:?}"));
}

#[cfg(feature = "test-utils")]
pub fn plan_fingerprint(plan: LogicalPlan) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hash_plan(&mut hasher, plan);
    *hasher.finalize().as_bytes()
}

impl CacheProbe {
    /// Phase 2 (lock-free): resolves any pending filesystem/object-store stamps
    /// and hashes all identity, policy, session, plan, and source fingerprints.
    pub(crate) fn compute_key(self) -> Option<ResultCacheKey> {
        let mut source_fps = Vec::with_capacity(self.sources.len());
        for (name, probe) in self.sources {
            let fp = resolve_source_probe(probe)?;
            source_fps.push((name, fp));
        }

        let mut hasher = blake3::Hasher::new();
        hash_str(&mut hasher, "goosedb-result-cache-v3");
        // 1. Tenant, principal & policy domain
        hash_str(&mut hasher, &self.tenant_id);
        hash_str(&mut hasher, &self.principal_subject);
        hasher.update(&(self.principal_scopes.len() as u64).to_le_bytes());
        for scope in &self.principal_scopes {
            hash_str(&mut hasher, scope);
        }
        hasher.update(&(self.principal_roles.len() as u64).to_le_bytes());
        for role in &self.principal_roles {
            hash_str(&mut hasher, role);
        }
        hash_opt_digest(&mut hasher, self.caller_fingerprint);
        hash_location_policy(&mut hasher, &self.location_policy);
        hash_access_policy(&mut hasher, self.access_policy.as_deref());
        // 2. Current catalog / schema & session execution context
        hash_opt_str(&mut hasher, self.database.as_deref());
        hash_opt_str(&mut hasher, self.namespace.as_deref());
        hash_opt_str(&mut hasher, self.workspace_digest.as_deref());
        hash_str(&mut hasher, &self.stage_execution_mode);
        hasher.update(&self.max_recursion_iterations.to_le_bytes());
        hash_opt_u64(&mut hasher, self.memory_limit_bytes.map(|n| n as u64));
        // 3. Normalized output schema & alpha-normalized logical plan fingerprint
        hash_schema_semantic(&mut hasher, &self.out_schema);
        hash_plan(&mut hasher, self.plan);
        // 4. Deterministic referenced source version fingerprints
        hasher.update(&(source_fps.len() as u64).to_le_bytes());
        for (name, fp) in &source_fps {
            hash_source_fingerprint(&mut hasher, name, fp);
        }
        Some(ResultCacheKey::new(
            *hasher.finalize().as_bytes(),
            self.epoch,
        ))
    }
}
