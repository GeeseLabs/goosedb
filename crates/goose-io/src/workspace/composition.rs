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
use std::fmt;
use std::path::Path;
use std::path::PathBuf;

use goose_ir::GlobalContext;
use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Map;
use serde_json::Value;

use super::LintWarning;
use super::TrustPosture;
use super::WorkspaceDefaults;
use super::WorkspaceLimits;
use super::WorkspaceSpec;
use super::codec;
use crate::IoError;
use crate::LocalPathPolicy;

/// A partial resource may refer to a definition in a different document.
/// Its complete shape is checked against the target type after the shallow merge.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Option<Map<String,Value>>")]
pub struct ResourcePatch(pub(super) Map<String, Value>);

impl TryFrom<Option<Map<String, Value>>> for ResourcePatch {
    type Error = IoError;
    fn try_from(fields: Option<Map<String, Value>>) -> Result<Self, Self::Error> {
        let fields =
            fields.unwrap_or_else(|| Map::from_iter([("remove".into(), Value::Bool(true))]));
        if fields.contains_key("remove") && (fields.len() != 1 || fields["remove"] != true) {
            return Err(IoError::invalid_sql("Removal requires only remove = true"));
        }
        Ok(Self(fields))
    }
}

impl fmt::Debug for ResourcePatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResourcePatch")
            .field("fields", &self.0.keys())
            .finish()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "RawProfileOverlay")]
pub struct ProfileOverlay {
    pub defaults: WorkspaceDefaults,
    pub limits: WorkspaceLimits,
    #[schemars(with = "BTreeMap<String,Value>")]
    pub auth: BTreeMap<String, ResourcePatch>,
    #[schemars(with = "BTreeMap<String,Value>")]
    pub catalogs: BTreeMap<String, ResourcePatch>,
    #[schemars(with = "BTreeMap<String,Value>")]
    pub tables: BTreeMap<String, ResourcePatch>,
    #[schemars(with = "BTreeMap<String,Value>")]
    pub views: BTreeMap<String, ResourcePatch>,
}

#[derive(Default, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
#[schemars(rename = "ProfileOverlay")]
struct RawProfileOverlay {
    defaults: WorkspaceDefaults,
    limits: WorkspaceLimits,
    #[schemars(with = "BTreeMap<String,Value>")]
    auth: BTreeMap<String, ResourcePatch>,
    #[schemars(with = "BTreeMap<String,Value>")]
    catalogs: BTreeMap<String, ResourcePatch>,
    #[schemars(with = "BTreeMap<String,Value>")]
    tables: BTreeMap<String, ResourcePatch>,
    #[schemars(with = "BTreeMap<String,Value>")]
    views: BTreeMap<String, ResourcePatch>,
}

impl TryFrom<RawProfileOverlay> for ProfileOverlay {
    type Error = IoError;

    fn try_from(raw: RawProfileOverlay) -> Result<Self, Self::Error> {
        validate_section_patches("auth", &raw.auth)?;
        validate_section_patches("catalogs", &raw.catalogs)?;
        validate_section_patches("tables", &raw.tables)?;
        validate_section_patches("views", &raw.views)?;
        Ok(Self {
            defaults: raw.defaults,
            limits: raw.limits,
            auth: raw.auth,
            catalogs: raw.catalogs,
            tables: raw.tables,
            views: raw.views,
        })
    }
}

fn validate_section_patches(
    section: &str,
    patches: &BTreeMap<String, ResourcePatch>,
) -> Result<(), IoError> {
    for ResourcePatch(fields) in patches.values() {
        if fields.contains_key("remove") {
            continue;
        }
        let allowed: &[&str] = match section {
            "auth" => match fields.get("type").and_then(Value::as_str) {
                Some("s3") => &[
                    "type",
                    "region",
                    "endpoint",
                    "internal",
                    "url_style",
                    "access_key_id",
                    "secret_access_key",
                    "session_token",
                    "scope",
                ],
                Some("aws_chain") => &["type", "profile", "region", "endpoint", "scope"],
                Some("oidc_sts") => &[
                    "type",
                    "role_arn",
                    "region",
                    "sts_endpoint",
                    "role_session_name",
                    "session_policy",
                    "scope",
                ],
                Some("gcs") => &["type", "credential_file", "token", "scope"],
                Some("azure") => &[
                    "type",
                    "account_name",
                    "endpoint",
                    "sas_token",
                    "access_key",
                    "scope",
                ],
                Some("bearer") => &["type", "token"],
                Some("oauth2") => &[
                    "type",
                    "token_url",
                    "client_id",
                    "client_secret",
                    "audience",
                    "scope",
                ],
                Some("passthrough") => &["type", "token_exchange_uri", "audience", "scope"],
                Some(_) => {
                    return Err(IoError::invalid_sql("unknown field in auth profile patch"));
                }
                None => &[
                    "region",
                    "endpoint",
                    "internal",
                    "url_style",
                    "access_key_id",
                    "secret_access_key",
                    "session_token",
                    "scope",
                    "profile",
                    "role_arn",
                    "sts_endpoint",
                    "role_session_name",
                    "session_policy",
                    "credential_file",
                    "token",
                    "account_name",
                    "sas_token",
                    "access_key",
                    "token_url",
                    "client_id",
                    "client_secret",
                    "audience",
                    "token_exchange_uri",
                ],
            },
            "catalogs" => match fields.get("type").and_then(Value::as_str) {
                Some("iceberg_rest") => &[
                    "type",
                    "uri",
                    "warehouse",
                    "prefix",
                    "auth",
                    "read_only",
                    "limits",
                    "allow_roles",
                    "write_roles",
                ],
                Some("remote") => &["type", "compute", "connection", "read_only"],
                Some("iceberg" | "iceberg-s3" | "iceberg_s3" | "directory") => &[
                    "type",
                    "uri",
                    "auth",
                    "read_only",
                    "limits",
                    "allow_roles",
                    "write_roles",
                ],
                Some("sample") => &["type", "dataset", "sf", "seed"],
                Some("plugin") => &[
                    "type",
                    "driver",
                    "uri",
                    "auth",
                    "read_only",
                    "options",
                    "allow_roles",
                    "write_roles",
                ],
                Some(_) => {
                    return Err(IoError::invalid_sql(
                        "unknown field in catalog profile patch",
                    ));
                }
                None => &[
                    "compute",
                    "connection",
                    "uri",
                    "warehouse",
                    "prefix",
                    "auth",
                    "read_only",
                    "limits",
                    "allow_roles",
                    "write_roles",
                    "dataset",
                    "sf",
                    "seed",
                    "driver",
                    "options",
                ],
            },
            "tables" => &[
                "uri",
                "format",
                "auth",
                "read_only",
                "limits",
                "description",
            ],
            "views" => &["sql", "description"],
            _ => &[],
        };
        for key in fields.keys() {
            if section == "catalogs" && key == "description" {
                continue;
            }
            if !allowed.contains(&key.as_str()) {
                return Err(IoError::invalid_sql(format!(
                    "unknown field `{key}` in profile {section} patch"
                )));
            }
        }
    }
    Ok(())
}

impl WorkspaceDefaults {
    fn overlay(&mut self, other: Self) {
        self.database = other.database.or(self.database.take());
        self.timezone = other.timezone.or(self.timezone.take());
        self.stage_execution_mode = other
            .stage_execution_mode
            .or(self.stage_execution_mode.take());
        self.read_only = other.read_only.or(self.read_only);
    }
}
impl WorkspaceLimits {
    fn overlay(&mut self, other: Self) {
        self.timeout_ms = other.timeout_ms.or(self.timeout_ms);
        self.max_scan_bytes = other.max_scan_bytes.or(self.max_scan_bytes);
        self.max_cell_input_rows = other.max_cell_input_rows.or(self.max_cell_input_rows);
        self.max_cell_input_bytes = other.max_cell_input_bytes.or(self.max_cell_input_bytes);
        self.max_inflight_reads = other.max_inflight_reads.or(self.max_inflight_reads);
    }
}

fn patch<T: Serialize + DeserializeOwned>(
    profile: &str,
    section: &str,
    resources: &mut BTreeMap<String, T>,
    changes: BTreeMap<String, ResourcePatch>,
    allow_auth_clear: fn(&Map<String, Value>) -> bool,
) -> exn::Result<(), IoError> {
    for (name, ResourcePatch(mut fields)) in changes {
        if section == "catalogs" {
            if let Some(value) = fields.remove("compute")
                && fields.insert("connection".into(), value).is_some()
            {
                exn::bail!(IoError::invalid_sql("Duplicate remote connection"))
            }
            if matches!(
                fields.get("type").and_then(Value::as_str),
                Some("iceberg_s3" | "iceberg-s3")
            ) {
                fields.insert("type".into(), Value::String("iceberg".into()));
            }
        }
        if name.trim().is_empty() {
            exn::bail!(IoError::invalid_sql("Empty profile resource name"));
        }
        let previous = resources.remove(&name);
        if fields.contains_key("remove") {
            continue;
        }
        let mut base = Map::new();
        if let Some(resource) = previous {
            let value = serde_json::to_value(resource)
                .map_err(|_| IoError::invalid_sql("Invalid workspace resource"))?;
            if let Value::Object(object) = value
                && (!fields.contains_key("type") || fields.get("type") == object.get("type"))
            {
                base = object;
            }
        }
        base.extend(fields);
        if allow_auth_clear(&base) && base.get("auth").is_some_and(|auth| auth == "none") {
            base.remove("auth");
        }
        let resource =
            codec::decode_at(Value::Object(base), &["profiles", profile, section, &name])?;
        resources.insert(name, resource);
    }
    Ok(())
}

fn merge<T>(
    section: &str,
    target: &mut BTreeMap<String, T>,
    mut source: BTreeMap<String, T>,
) -> exn::Result<(), IoError> {
    if let Some(key) = source.keys().find(|k| target.contains_key(*k)) {
        exn::bail!(IoError::invalid_sql(format!(
            "Duplicate {section}.{key} in Goosefile composition"
        )));
    }
    target.append(&mut source);
    Ok(())
}

impl WorkspaceSpec {
    fn merge(&mut self, other: Self) -> exn::Result<(), IoError> {
        self.defaults.overlay(other.defaults);
        self.limits.overlay(other.limits);
        merge("auth", &mut self.auth, other.auth)?;
        merge("catalogs", &mut self.catalogs, other.catalogs)?;
        merge("tables", &mut self.tables, other.tables)?;
        merge("views", &mut self.views, other.views)?;
        merge("profiles", &mut self.profiles, other.profiles)
    }

    /// Consume the profile declarations and return just the active workspace.
    pub fn resolve_profile(mut self, profile: Option<&str>) -> exn::Result<Self, IoError> {
        let mut profiles = std::mem::take(&mut self.profiles);
        if profiles.keys().any(|k| k.trim().is_empty()) {
            exn::bail!(IoError::invalid_sql("Empty profile name"));
        }
        if let Some(name) = profile {
            let overlay = profiles.remove(name).ok_or_else(|| {
                IoError::invalid_sql(format!("Unknown workspace profile '{name}'"))
            })?;
            self.defaults.overlay(overlay.defaults);
            self.limits.overlay(overlay.limits);
            patch(name, "auth", &mut self.auth, overlay.auth, |_| false)?;
            patch(
                name,
                "catalogs",
                &mut self.catalogs,
                overlay.catalogs,
                |obj| obj.get("type").and_then(Value::as_str) != Some("sample"),
            )?;
            patch(name, "tables", &mut self.tables, overlay.tables, |_| true)?;
            patch(name, "views", &mut self.views, overlay.views, |_| false)?;
        }
        let mut inactive_refs = BTreeSet::new();
        for overlay in profiles.values() {
            for patch in overlay.catalogs.values().chain(overlay.tables.values()) {
                if let Some(auth_name) = patch.0.get("auth").and_then(Value::as_str)
                    && !auth_name.eq_ignore_ascii_case("none")
                {
                    inactive_refs.insert(auth_name.to_owned());
                }
            }
        }
        self.dormant_auth = self
            .auth
            .iter()
            .filter_map(|(name, auth)| {
                let active_ref = auth.has_scope()
                    || self.catalogs.values().any(|c| c.auth() == Some(name))
                    || self
                        .tables
                        .values()
                        .any(|t| t.auth.as_deref() == Some(name));
                (!active_ref && inactive_refs.contains(name)).then(|| name.clone())
            })
            .collect();
        Ok(self)
    }
}

// Anchor before merging. A partial profile contributes only its own paths.
pub(super) fn anchor(
    section: &mut Value,
    dir: &Path,
    posture: &TrustPosture,
) -> exn::Result<(), IoError> {
    let join = |value: &mut Value, uri: bool| -> exn::Result<(), IoError> {
        if let Value::String(s) = value
            && !s.trim().is_empty()
            && !(uri && s.contains("://"))
            // `job:<ref>` names a retained job result that the CLI resolves, not a path.
            && !(uri && s.starts_with("job:"))
            && Path::new(s).is_relative()
        {
            // Check relative parent traversal before joining onto a canonicalized directory
            // (Windows verbatim `Path::join` lexically normalizes `sub/../data` away).
            if matches!(posture, TrustPosture::UntrustedProject { .. })
                && Path::new(&*s)
                    .components()
                    .any(|part| part == std::path::Component::ParentDir)
            {
                exn::bail!(super::validate::trust_required(
                    "Project paths must stay inside the project root"
                ));
            }
            *s = dir
                .join(&*s)
                .into_os_string()
                .into_string()
                .map_err(|_| IoError::invalid_sql("Workspace path must be UTF-8"))?;
        }
        Ok(())
    };
    for key in ["tables", "catalogs"] {
        if let Some(entries) = section.get_mut(key).and_then(Value::as_object_mut) {
            for uri in entries.values_mut().filter_map(|v| v.get_mut("uri")) {
                if let Value::Array(items) = uri {
                    for item in items {
                        join(item, true)?;
                    }
                } else {
                    join(uri, true)?;
                }
            }
        }
    }
    if let Some(entries) = section.get_mut("auth").and_then(Value::as_object_mut) {
        for fields in entries.values_mut().filter_map(Value::as_object_mut) {
            if let Some(path) = fields.get_mut("credential_file") {
                join(path, false)?;
            }
            for file in fields.values_mut().filter_map(|v| v.get_mut("file")) {
                join(file, false)?;
            }
        }
    }
    Ok(())
}

/// Field origins use JSON pointers so names containing dots remain unambiguous.
/// Keep only field names and locations here, never credential values.
#[derive(Default)]
struct Origins<'a> {
    profile: Option<&'a str>,
    base: BTreeMap<String, String>,
    overrides: BTreeMap<String, String>,
}

fn visit_fields(value: &Value, prefix: &str, visit: &mut impl FnMut(&str)) {
    if let Some(fields) = value.as_object() {
        for (key, child) in fields {
            if prefix.is_empty() && matches!(key.as_str(), "profiles" | "include") {
                continue;
            }
            let key = if prefix == "/defaults" && key == "database" {
                "use".to_owned()
            } else {
                key.replace('~', "~0").replace('/', "~1")
            };
            visit_fields(child, &format!("{prefix}/{key}"), visit);
        }
    } else if !value.is_null() {
        visit(prefix);
    }
}

impl Origins<'_> {
    fn record(&mut self, document: &Value, path: &Path) {
        let file = path.display().to_string();
        visit_fields(document, "", &mut |key| {
            self.base.insert(key.to_owned(), file.clone());
        });
        if let Some(name) = self.profile
            && let Some(patch) = document.get("profiles").and_then(|p| p.get(name))
        {
            visit_fields(patch, "", &mut |key| {
                self.overrides
                    .insert(key.to_owned(), format!("{file} (profile {name})"));
            });
        }
    }

    fn effective(mut self, spec: &WorkspaceSpec) -> BTreeMap<String, String> {
        self.base.append(&mut self.overrides);
        let mut fields = BTreeMap::new();
        visit_fields(&serde_json::json!(spec.redacted()), "", &mut |key| {
            let origin = self.base.remove(key).unwrap_or_else(|| {
                if key.starts_with("/catalogs/") && key.ends_with("/type") {
                    "inferred from uri".into()
                } else {
                    "default".into()
                }
            });
            fields.insert(key.to_owned(), origin);
        });
        fields
    }
}

fn compose(
    path: &Path,
    posture: &TrustPosture,
    active: &mut BTreeSet<PathBuf>,
    result: &mut WorkspaceSpec,
    mut origins: Option<&mut Origins<'_>>,
) -> exn::Result<(), IoError> {
    posture.check_document(path)?;
    let resolved = LocalPathPolicy::resolve_path(path)?;
    if !active.insert(resolved.clone()) {
        exn::bail!(IoError::invalid_sql(format!(
            "Goosefile include cycle at {}",
            path.display()
        )));
    }
    if active.len() > 64 {
        exn::bail!(IoError::invalid_sql("Goosefile include depth exceeds 64"));
    }
    let dir = resolved
        .parent()
        .ok_or_else(|| IoError::invalid_sql("Missing Goosefile directory"))?;
    let mut document = codec::read_document(path)?;
    // Defer recording until after includes so the parent wins.
    let mut local = origins.as_ref().map(|o| Origins {
        profile: o.profile,
        ..Default::default()
    });
    if let Some(fields) = &mut local {
        fields.record(&document, &resolved);
    }
    codec::infer_catalogs(&mut document);
    anchor(&mut document, dir, posture)?;
    if let Some(profiles) = document.get_mut("profiles").and_then(Value::as_object_mut) {
        for profile in profiles.values_mut() {
            anchor(profile, dir, posture)?;
        }
    }
    let mut spec: WorkspaceSpec = codec::decode(document)?;
    for include in std::mem::take(&mut spec.include) {
        if matches!(posture, TrustPosture::RemoteUntrusted) {
            exn::bail!(IoError::access_denied(
                "Remote workspaces cannot include host files"
            ));
        }
        compose(
            &dir.join(include),
            posture,
            active,
            result,
            origins.as_deref_mut(),
        )?;
    }
    if let (Some(origins), Some(mut local)) = (origins, local) {
        origins.base.append(&mut local.base);
        origins.overrides.append(&mut local.overrides);
    }
    active.remove(&resolved);
    result.merge(spec)
}

#[derive(Debug)]
pub struct LoadedWorkspace {
    pub spec: WorkspaceSpec,
    pub warnings: Vec<LintWarning>,
}

/// Includes are visited in order. Later defaults and limits take precedence,
/// then the declaring document, then the selected profile.
pub fn load_from_path(
    path: impl AsRef<Path>,
    profile: Option<&str>,
    posture: TrustPosture,
) -> exn::Result<LoadedWorkspace, IoError> {
    load(path.as_ref(), profile, posture, None)
}

/// Resolve exactly as for execution, recording origins only when requested.
pub fn load_with_sources(
    path: &Path,
    profile: Option<&str>,
    posture: TrustPosture,
) -> exn::Result<(LoadedWorkspace, BTreeMap<String, String>), IoError> {
    let mut origins = Origins {
        profile,
        ..Default::default()
    };
    let loaded = load(path, profile, posture, Some(&mut origins))?;
    let fields = origins.effective(&loaded.spec);
    Ok((loaded, fields))
}

fn load(
    path: &Path,
    profile: Option<&str>,
    posture: TrustPosture,
    origins: Option<&mut Origins<'_>>,
) -> exn::Result<LoadedWorkspace, IoError> {
    let mut spec = WorkspaceSpec::default();
    compose(path, &posture, &mut BTreeSet::new(), &mut spec, origins)?;
    let spec = spec.resolve_profile(profile)?;
    let warnings = spec.validate(posture)?;
    Ok(LoadedWorkspace { spec, warnings })
}

pub fn discover_in_dir(dir: impl AsRef<Path>) -> exn::Result<Option<PathBuf>, IoError> {
    let mut found = None;
    for file in [
        "Goosefile.toml",
        "Goosefile.yaml",
        "Goosefile.yml",
        "Goosefile.json",
        "Goosefile",
    ] {
        let path = dir.as_ref().join(file);
        match GlobalContext::current().host_file_regular_status(&path) {
            Ok(true) => {
                if let Some(ref first) = found {
                    exn::bail!(IoError::invalid_sql(format!(
                        "Multiple Goosefiles found: {first:?} and {}",
                        path.display()
                    )));
                }
                found = Some(path);
            }
            Ok(false) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(crate::local_access_error(&path, e).into()),
        }
    }
    Ok(found)
}
