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
use std::path::Path;
use std::path::PathBuf;

use goose_iceberg_workspace as shared;
pub use goose_iceberg_workspace::ResourcePatch;
use goose_ir::GlobalContext;
use serde::Deserialize;
use serde::Serialize;
#[cfg(feature = "workspace-schema")]
use serde_json::Value;

use crate::IoError;
use crate::LocalPathPolicy;
use crate::workspace::LintWarning;
use crate::workspace::TrustPosture;
use crate::workspace::WorkspaceDefaults;
use crate::workspace::WorkspaceLimits;
use crate::workspace::WorkspaceSpec;
use crate::workspace::codec::map_workspace_error;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(try_from = "RawProfileOverlay")]
pub struct ProfileOverlay {
    pub defaults: WorkspaceDefaults,
    pub limits: WorkspaceLimits,
    #[cfg_attr(
        feature = "workspace-schema",
        schemars(with = "BTreeMap<String,Value>")
    )]
    pub auth: BTreeMap<String, ResourcePatch>,
    #[cfg_attr(
        feature = "workspace-schema",
        schemars(with = "BTreeMap<String,Value>")
    )]
    pub catalogs: BTreeMap<String, ResourcePatch>,
    #[cfg_attr(
        feature = "workspace-schema",
        schemars(with = "BTreeMap<String,Value>")
    )]
    pub tables: BTreeMap<String, ResourcePatch>,
    #[cfg_attr(
        feature = "workspace-schema",
        schemars(with = "BTreeMap<String,Value>")
    )]
    pub views: BTreeMap<String, ResourcePatch>,
}

#[derive(Default, Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
#[cfg_attr(feature = "workspace-schema", schemars(rename = "ProfileOverlay"))]
struct RawProfileOverlay {
    defaults: WorkspaceDefaults,
    limits: WorkspaceLimits,
    #[cfg_attr(
        feature = "workspace-schema",
        schemars(with = "BTreeMap<String,Value>")
    )]
    auth: BTreeMap<String, ResourcePatch>,
    #[cfg_attr(
        feature = "workspace-schema",
        schemars(with = "BTreeMap<String,Value>")
    )]
    catalogs: BTreeMap<String, ResourcePatch>,
    #[cfg_attr(
        feature = "workspace-schema",
        schemars(with = "BTreeMap<String,Value>")
    )]
    tables: BTreeMap<String, ResourcePatch>,
    #[cfg_attr(
        feature = "workspace-schema",
        schemars(with = "BTreeMap<String,Value>")
    )]
    views: BTreeMap<String, ResourcePatch>,
}

impl TryFrom<RawProfileOverlay> for ProfileOverlay {
    type Error = IoError;

    fn try_from(raw: RawProfileOverlay) -> Result<Self, Self::Error> {
        // Delegate profile patch field validation to the shared SSOT parser.
        let value = serde_json::to_value(&raw)
            .map_err(|_| IoError::invalid_sql("Invalid profile overlay"))?;
        let validated: shared::ProfileOverlay =
            serde_json::from_value(value).map_err(|e| IoError::invalid_sql(e.to_string()))?;
        Ok(validated.into())
    }
}

impl WorkspaceSpec {
    /// Consume the profile declarations and return just the active workspace.
    pub fn resolve_profile(self, profile: Option<&str>) -> exn::Result<Self, IoError> {
        let mut cas = self.cas_catalogs.clone();
        let overlay_catalogs = profile
            .and_then(|p| self.profiles.get(p))
            .map(|o| o.catalogs.clone());
        let mut resolved = shared::WorkspaceSpec::from(&self)
            .resolve_profile(profile)
            .map(Self::from)
            .map_err(|err| map_workspace_error(err, None))?;
        apply_profile_cas_patches(&mut cas, overlay_catalogs.as_ref());
        cas.retain(|name| {
            matches!(
                resolved.catalogs.get(name),
                Some(crate::workspace::CatalogSpec::Iceberg { .. })
            )
        });
        resolved.cas_catalogs = cas;
        Ok(resolved)
    }
}

fn apply_profile_cas_patches(
    cas: &mut std::collections::BTreeSet<String>,
    patches: Option<&BTreeMap<String, ResourcePatch>>,
) {
    let Some(patches) = patches else {
        return;
    };
    for (name, patch) in patches {
        if patch.0.contains_key("remove") {
            cas.remove(name);
        } else if let Some(ty) = patch.0.get("type").and_then(serde_json::Value::as_str) {
            if ty == "cas" {
                cas.insert(name.clone());
            } else {
                cas.remove(name);
            }
        }
    }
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
    let host = crate::workspace::ambient_host();
    load_from_path_for_host(&host, path, profile, posture)
}

/// [`load_from_path`] reading host files through an explicit [`GlobalContext`].
pub fn load_from_path_for_host(
    host: &GlobalContext,
    path: impl AsRef<Path>,
    profile: Option<&str>,
    posture: TrustPosture,
) -> exn::Result<LoadedWorkspace, IoError> {
    let (loaded, _) = load(host, path.as_ref(), profile, posture, false)?;
    Ok(loaded)
}

/// Resolve exactly as for execution, recording origins only when requested.
pub fn load_with_sources(
    path: &Path,
    profile: Option<&str>,
    posture: TrustPosture,
) -> exn::Result<(LoadedWorkspace, BTreeMap<String, String>), IoError> {
    let host = crate::workspace::ambient_host();
    load_with_sources_for_host(&host, path, profile, posture)
}

/// [`load_with_sources`] reading host files through an explicit [`GlobalContext`].
pub fn load_with_sources_for_host(
    host: &GlobalContext,
    path: &Path,
    profile: Option<&str>,
    posture: TrustPosture,
) -> exn::Result<(LoadedWorkspace, BTreeMap<String, String>), IoError> {
    load(host, path, profile, posture, true)
}

fn load(
    host: &GlobalContext,
    path: &Path,
    profile: Option<&str>,
    posture: TrustPosture,
    record_origins: bool,
) -> exn::Result<(LoadedWorkspace, BTreeMap<String, String>), IoError> {
    let options = shared::ComposeOptions {
        reject_parent_dir: matches!(posture, TrustPosture::UntrustedProject { .. }),
        allow_includes: !matches!(posture, TrustPosture::RemoteUntrusted),
        validate: false,
    };
    let hook_err: std::cell::RefCell<Option<exn::Exn<IoError>>> = std::cell::RefCell::new(None);
    let read_docs: std::cell::RefCell<Vec<(crate::workspace::WorkspaceFormat, String)>> =
        std::cell::RefCell::new(Vec::new());
    let mut read_file = |file: &Path| -> shared::Result<String> {
        let bytes = host
            .read_host_file_limited(file, shared::MAX_GOOSEFILE_BYTES + 1)
            .map_err(|err| {
                let io_err = crate::local_access_error(file, err);
                let msg = io_err.message.clone();
                *hook_err.borrow_mut() = Some(io_err.into());
                shared::WorkspaceError::io(msg)
            })?;
        if bytes.len() > shared::MAX_GOOSEFILE_BYTES {
            return Err(shared::WorkspaceError::invalid("Goosefile exceeds 8 MiB"));
        }
        let text = String::from_utf8(bytes)
            .map_err(|_| shared::WorkspaceError::invalid("Goosefile must be UTF-8"))?;
        if let Ok(fmt) = crate::workspace::WorkspaceFormat::from_path(file) {
            read_docs.borrow_mut().push((fmt, text.clone()));
        }
        Ok(text)
    };
    let mut resolve_path = |file: &Path| -> shared::Result<PathBuf> {
        LocalPathPolicy::resolve_path(file).map_err(|err| {
            let msg = err.message.clone();
            *hook_err.borrow_mut() = Some(err);
            shared::WorkspaceError::io(msg)
        })
    };
    let mut check_document = |file: &Path| -> shared::Result<()> {
        posture.check_document(file).map_err(|err| {
            let msg = err.message.clone();
            *hook_err.borrow_mut() = Some(err);
            shared::WorkspaceError::access_denied(msg)
        })
    };

    let (shared_spec, origins) = match shared::load_with_hooks(
        path,
        profile,
        options,
        record_origins,
        &mut read_file,
        &mut resolve_path,
        &mut check_document,
    ) {
        Ok(res) => res,
        Err(err) => {
            return Err(hook_err
                .into_inner()
                .unwrap_or_else(|| map_workspace_error(err, Some(&posture))));
        }
    };

    let mut spec = WorkspaceSpec::from(shared_spec);
    let mut cas = std::collections::BTreeSet::new();
    let parsed_docs: Vec<serde_json::Value> = read_docs
        .into_inner()
        .into_iter()
        .filter_map(|(fmt, text)| crate::workspace::codec::parse_raw_document(&text, fmt))
        .collect();
    for doc in &parsed_docs {
        cas.extend(crate::workspace::codec::declared_cas_catalogs_in_doc(doc));
    }
    if let Some(prof_name) = profile {
        for doc in &parsed_docs {
            if let Some(patches) = doc
                .get("profiles")
                .and_then(|p| p.get(prof_name))
                .and_then(|p| p.get("catalogs"))
                .and_then(serde_json::Value::as_object)
            {
                for (name, patch) in patches {
                    if patch.get("remove").is_some() {
                        cas.remove(name);
                    } else if let Some(ty) = patch.get("type").and_then(serde_json::Value::as_str) {
                        if ty == "cas" {
                            cas.insert(name.clone());
                        } else {
                            cas.remove(name);
                        }
                    }
                }
            }
        }
    }
    cas.retain(|name| {
        matches!(
            spec.catalogs.get(name),
            Some(crate::workspace::CatalogSpec::Iceberg { .. })
        )
    });
    spec.cas_catalogs = cas;
    let warnings = spec.validate(posture.clone())?;
    if matches!(posture, TrustPosture::UntrustedProject { .. }) {
        spec.downgrade_untrusted_writes();
    }
    Ok((LoadedWorkspace { spec, warnings }, origins))
}

pub fn discover_in_dir(dir: impl AsRef<Path>) -> exn::Result<Option<PathBuf>, IoError> {
    let host = crate::workspace::ambient_host();
    discover_in_dir_for_host(&host, dir)
}

pub fn discover_in_dir_for_host(
    host: &GlobalContext,
    dir: impl AsRef<Path>,
) -> exn::Result<Option<PathBuf>, IoError> {
    let mut hook_err: Option<exn::Exn<IoError>> = None;
    let res =
        shared::discover_in_dir_with_check(dir, |path| match host.host_file_regular_status(path) {
            Ok(is_file) => Ok(is_file),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => {
                let io_err = crate::local_access_error(path, e);
                let msg = io_err.message.clone();
                hook_err = Some(io_err.into());
                Err(shared::WorkspaceError::io(msg))
            }
        });
    match res {
        Ok(found) => Ok(found),
        Err(err) => Err(hook_err.unwrap_or_else(|| map_workspace_error(err, None))),
    }
}
