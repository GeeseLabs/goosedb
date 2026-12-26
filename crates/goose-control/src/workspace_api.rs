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

//! Server workspace source abstraction (`WorkspaceSource`) and safe HTTP GET/PUT handlers.

mod redact;
mod source;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;

use goose_io::workspace::ChangeKind;
use goose_io::workspace::TrustPosture;
use goose_io::workspace::WorkspaceSpec;
pub use redact::REDACTED_SECRET_PLACEHOLDER;
use redact::auth_entry_lookup;
use redact::collect_literal_auth_entries;
use redact::contains_redacted_placeholder;
use redact::detect_format;
use redact::parse_pre_profile_spec;
use redact::redact_workspace_content;
use serde::Deserialize;
use serde::Serialize;
pub use source::LocalWorkspaceSource;
use source::MAX_WORKSPACE_BYTES;
pub use source::RemoteWorkspaceSource;
pub use source::WorkspaceLoad;
pub use source::WorkspaceSource;
pub use source::WorkspaceSourceDocument;
use source::strong_etag;
pub use source::workspace_sha256_hex;

use crate::ControlError;
use crate::ControlPlane;
use crate::ReloadSummary;

/// Optional validation hook installed by host entrypoints (`serve`, `ui`, `flock`) to
/// check server-level auth/access downgrade guards and startup-only field changes.
#[derive(Debug, Default, Clone)]
pub struct WorkspaceCandidateCheck {
    pub spec: Option<WorkspaceSpec>,
    pub memory_limit: Option<usize>,
    pub restart_required_fields: Vec<String>,
    pub warnings: Vec<String>,
}

pub type WorkspaceValidator =
    dyn Fn(&str, Option<&Path>) -> exn::Result<WorkspaceCandidateCheck, ControlError> + Send + Sync;

/// Response payload for `GET /api/v1/workspace`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceDocumentResponse {
    pub editable: bool,
    pub path_basename: Option<String>,
    pub content: String,
    pub etag: String,
    pub has_auth_section: bool,
    pub read_only: bool,
    pub has_redacted_secrets: bool,
}

/// Request payload for `PUT /api/v1/workspace`.
#[derive(Debug, Clone, Deserialize)]
pub struct PutWorkspaceRequest {
    pub content: String,
    #[serde(default, alias = "expected_digest")]
    pub expected_etag: String,
}

/// One structured diff entry returned by `PUT /api/v1/workspace`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkspaceChangeDto {
    pub kind: String,
    pub section: String,
    pub name: String,
}

/// Response payload for `PUT /api/v1/workspace` (both `?dry_run=true` and formal save).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PutWorkspaceResponse {
    pub valid: bool,
    pub saved: bool,
    pub dry_run: bool,
    pub etag: String,
    pub changes: Vec<WorkspaceChangeDto>,
    pub diff: String,
    #[serde(flatten)]
    pub reload: ReloadSummary,
}

fn parse_workspace_for_validation(
    raw: &str,
    path: Option<&Path>,
    profile: Option<&str>,
) -> exn::Result<WorkspaceSpec, ControlError> {
    if let Some(file_path) = path {
        let _ctx = goose_ir::GlobalContext::builder_from_host()
            .host_file(file_path, raw)
            .build()
            .enter();
        return goose_io::workspace::load_from_path(file_path, profile, TrustPosture::TrustedHost)
            .map(|loaded| loaded.spec)
            .map_err(|err| {
                ControlError::invalid_request(goose_io::redact_uri_in_text(&err.message)).into()
            });
    }
    let format = detect_format(None, raw);
    let spec = goose_io::workspace::parse_str(raw, format)
        .map_err(|err| ControlError::invalid_request(goose_io::redact_uri_in_text(&err.message)))?
        .resolve_profile(profile)
        .map_err(|err| ControlError::invalid_request(goose_io::redact_uri_in_text(&err.message)))?;
    spec.validate_resources(TrustPosture::RemoteUntrusted)
        .map_err(|err| ControlError::invalid_request(goose_io::redact_uri_in_text(&err.message)))?;
    Ok(spec)
}

fn diff_to_dtos(diff: &goose_io::workspace::WorkspaceDiff) -> Vec<WorkspaceChangeDto> {
    diff.changes
        .iter()
        .map(|change| WorkspaceChangeDto {
            kind: match change.kind {
                ChangeKind::Added => "added".into(),
                ChangeKind::Modified => "modified".into(),
                ChangeKind::Removed => "removed".into(),
            },
            section: change.section.to_owned(),
            name: change.name.clone(),
        })
        .collect()
}

impl ControlPlane {
    fn editor_etag(&self, source: &dyn WorkspaceSource, tag: &str) -> String {
        match self.reloader {
            Some(crate::ReloadHandler::Server(_)) => source.editor_etag(tag),
            _ => tag.to_owned(),
        }
    }
}

pub(crate) fn get_workspace(
    control: &ControlPlane,
) -> exn::Result<WorkspaceDocumentResponse, ControlError> {
    let active = control.reload_lock.lock();
    let read_only = control.jobs.options.read_only;
    let Some(source) = control.workspace_source() else {
        return Ok(WorkspaceDocumentResponse {
            editable: false,
            path_basename: None,
            content: String::new(),
            etag: String::new(),
            has_auth_section: false,
            read_only,
            has_redacted_secrets: false,
        });
    };
    let disk;
    let loaded = match (&control.reloader, &*active) {
        (Some(crate::ReloadHandler::Server(_)), Some(doc)) => doc,
        _ => {
            disk = source.load()?;
            &disk
        }
    };
    let (content, has_auth_section, has_redacted_secrets) =
        redact_workspace_content(&loaded.content, source.local_path());
    Ok(WorkspaceDocumentResponse {
        editable: !read_only && source.is_writable(),
        path_basename: Some(source.basename()),
        content,
        etag: control.editor_etag(&*source, &loaded.etag),
        has_auth_section,
        read_only,
        has_redacted_secrets,
    })
}

pub(crate) fn put_workspace(
    control: &ControlPlane,
    req: PutWorkspaceRequest,
    dry_run: bool,
) -> exn::Result<PutWorkspaceResponse, ControlError> {
    if control.jobs.options.read_only {
        exn::bail!(ControlError::access_denied(
            "Server is running in read-only mode; online workspace edits are disabled"
        ));
    }
    let mut active = control.reload_lock.lock();
    let Some(source) = control.workspace_source() else {
        exn::bail!(ControlError::access_denied(
            "Server workspace is not configured for online editing"
        ));
    };
    if !source.is_writable() {
        exn::bail!(ControlError::access_denied(
            "Server workspace source is not editable"
        ));
    }
    if req.content.len() > MAX_WORKSPACE_BYTES {
        exn::bail!(ControlError::invalid_request("Workspace exceeds 8 MiB"));
    }

    // 1. Read current document and verify optimistic concurrency token (`expected_etag`).
    let current_doc = source.load()?;
    let expected = if source.local_path().is_none() {
        strong_etag(&req.expected_etag).unwrap_or_default()
    } else {
        req.expected_etag.trim()
    };
    let etag = control.editor_etag(&*source, &current_doc.etag);
    if expected.is_empty() || etag != expected {
        exn::bail!(ControlError::conflict(
            "Workspace changed, reload the latest version before saving"
        ));
    }

    // 2. Reject redaction placeholders before doing any deeper work.
    if req.content.contains(REDACTED_SECRET_PLACEHOLDER) {
        exn::bail!(ControlError::invalid_request(
            "Submitted workspace contains redacted secret placeholders; edit inline credentials directly on disk or switch to env/file references"
        ));
    }

    let local_path = source.local_path();
    let profile = control.workspace_profile();
    let format = detect_format(local_path, &req.content);
    let current_format = detect_format(local_path, &current_doc.content);

    // 3. Parse candidate purely in memory (pre-profile, zero `include` expansion) and enforce
    //    immutability of `include`, redacted secrets, `[auth]`, `[profiles.*.auth]`, and URI
    //    credentials BEFORE invoking `validator` or `load_from_path`. Fail closed if parsing fails.
    let cand_raw_spec = parse_pre_profile_spec(&req.content, format)?;
    if contains_redacted_placeholder(&req.content, &cand_raw_spec) {
        exn::bail!(ControlError::invalid_request(
            "Submitted workspace contains redacted secret placeholders; edit inline credentials directly on disk or switch to env/file references"
        ));
    }

    if local_path.is_none() && goose_io::redact_uri_in_text(&req.content) != req.content {
        exn::bail!(ControlError::invalid_request(
            "Cannot save embedded URI credentials"
        ));
    }
    if goose_io::redact_uri_in_text(&current_doc.content) != current_doc.content {
        exn::bail!(ControlError::invalid_request(
            "Current workspace file contains redacted URI credentials; edit the file directly on disk or switch to env/file references"
        ));
    }

    let current_raw_spec = parse_pre_profile_spec(&current_doc.content, current_format).ok();
    if let Some(ref disk_spec) = current_raw_spec {
        if disk_spec.include != cand_raw_spec.include {
            exn::bail!(ControlError::access_denied(
                "Online workspace editing cannot add, modify, or remove include entries; update include directives on disk and trigger reload"
            ));
        }
        let disk_redacted = collect_literal_auth_entries(disk_spec);
        for (section_key, disk_entry) in &disk_redacted {
            let cand_entry = auth_entry_lookup(&cand_raw_spec, section_key);
            if cand_entry.as_ref() != Some(disk_entry) {
                exn::bail!(ControlError::invalid_request(format!(
                    "Cannot overwrite or modify redacted secret section '{section_key}' over HTTP; edit the file directly on disk or switch to env/file references"
                )));
            }
        }
        if disk_spec.auth != cand_raw_spec.auth {
            exn::bail!(ControlError::access_denied(
                "Online workspace editing cannot add, modify, or remove [auth] sections; update [auth] on disk and trigger reload"
            ));
        }
        let disk_profile_auths: BTreeMap<&str, _> = disk_spec
            .profiles
            .iter()
            .filter(|(_, p)| !p.auth.is_empty())
            .map(|(k, p)| (k.as_str(), &p.auth))
            .collect();
        let cand_profile_auths: BTreeMap<&str, _> = cand_raw_spec
            .profiles
            .iter()
            .filter(|(_, p)| !p.auth.is_empty())
            .map(|(k, p)| (k.as_str(), &p.auth))
            .collect();
        if disk_profile_auths != cand_profile_auths {
            exn::bail!(ControlError::access_denied(
                "Online workspace editing cannot add, modify, or remove [profiles.*.auth] sections; update [auth] on disk and trigger reload"
            ));
        }
    } else {
        let (_, disk_has_auth, disk_had_redacted) =
            redact_workspace_content(&current_doc.content, local_path);
        if disk_had_redacted {
            exn::bail!(ControlError::invalid_request(
                "Current workspace file contains redacted inline credentials; edit the file directly on disk or switch to env/file references"
            ));
        }
        if !cand_raw_spec.include.is_empty() {
            exn::bail!(ControlError::access_denied(
                "Online workspace editing cannot add, modify, or remove include entries; update include directives on disk and trigger reload"
            ));
        }
        let cand_has_auth = !cand_raw_spec.auth.is_empty()
            || cand_raw_spec.profiles.values().any(|p| !p.auth.is_empty());
        if disk_has_auth || cand_has_auth {
            exn::bail!(ControlError::access_denied(
                "Online workspace editing cannot add, modify, or remove [auth] sections; update [auth] on disk and trigger reload"
            ));
        }
    }

    // 4. Now that `include` and `[auth]` immutability are verified, run host validation hook
    //    (auth/access downgrade + startup-only fields) and compose the resolved candidate spec.
    let hook_check = if let Some(validator) = control.workspace_validator() {
        validator(&req.content, local_path)?
    } else {
        WorkspaceCandidateCheck::default()
    };

    let candidate_spec = match hook_check.spec {
        Some(spec) => spec,
        None => parse_workspace_for_validation(&req.content, local_path, profile)?,
    };
    if contains_redacted_placeholder(&req.content, &candidate_spec) {
        exn::bail!(ControlError::invalid_request(
            "Submitted workspace contains redacted secret placeholders; edit inline credentials directly on disk or switch to env/file references"
        ));
    }

    let current_resolved = if let Some(validator) = control.workspace_validator() {
        validator(&current_doc.content, local_path)
            .ok()
            .and_then(|check| check.spec)
            .or_else(|| {
                parse_workspace_for_validation(&current_doc.content, local_path, profile).ok()
            })
            .unwrap_or_default()
    } else {
        parse_workspace_for_validation(&current_doc.content, local_path, profile)
            .unwrap_or_default()
    };
    if current_resolved.auth != candidate_spec.auth {
        exn::bail!(ControlError::access_denied(
            "Online workspace editing cannot add, modify, or remove [auth] sections; update [auth] on disk and trigger reload"
        ));
    }

    // 5. Full in-memory baseline preparation (validates mounts, tables, views, auth refs).
    let loader = control.workspace_loader(hook_check.memory_limit);
    let staged_baseline = loader.prepare_baseline(
        control.warehouse_location.as_deref(),
        Some(&candidate_spec),
        local_path.is_none(),
    )?;
    let mounts = staged_baseline.runtime.mounts().iter().count();

    // 6. Compute structured diff and collect warnings (startup-only fields + shadowed relations).
    let workspace_diff = goose_io::workspace::diff(&current_resolved, &candidate_spec);
    let changes = diff_to_dtos(&workspace_diff);
    let diff = workspace_diff.to_string();

    let mut warnings = hook_check.warnings;
    let mut shadowed_seen: BTreeSet<String> = warnings.iter().cloned().collect();
    for warning in control.shadowed_workspace_warnings(&candidate_spec) {
        if shadowed_seen.insert(warning.clone()) {
            warnings.push(warning);
        }
    }
    let restart_required_fields = hook_check.restart_required_fields;

    let auth = control.auth_state();
    let static_tokens = auth.static_count();
    let cluster_tokens = auth.cluster_auth.count();

    if dry_run {
        return Ok(PutWorkspaceResponse {
            valid: true,
            saved: false,
            dry_run: true,
            etag,
            changes,
            diff,
            reload: ReloadSummary {
                reloaded: false,
                mounts,
                static_tokens,
                cluster_tokens,
                restart_required_fields,
                warnings,
            },
        });
    }

    // 7. Atomically save via WorkspaceSource::save_if_match, then trigger live reload.
    let new_etag = source.save_if_match(&req.content, &current_doc.etag)?;
    let reload_result = if control.has_reloader() {
        control.reload_unlocked(Some((&source, &req.content)))
    } else {
        loader
            .reload_workspace_with_summary(
                control.warehouse_location.as_deref(),
                Some(&candidate_spec),
            )
            .map(|mut summary| {
                summary.restart_required_fields = restart_required_fields.clone();
                for w in &warnings {
                    if !summary.warnings.contains(w) {
                        summary.warnings.push(w.clone());
                    }
                }
                summary
            })
    };

    let mut summary = match reload_result {
        Ok(summary) => summary,
        Err(err) => {
            // Best-effort transactional rollback to the prior file contents if reload failed.
            let _ = source.save_if_match(&current_doc.content, &new_etag);
            return Err(err);
        }
    };
    let etag = control.editor_etag(&*source, &new_etag);
    *active = Some(WorkspaceSourceDocument {
        content: req.content,
        etag: new_etag,
    });
    for field in restart_required_fields {
        if !summary.restart_required_fields.contains(&field) {
            summary.restart_required_fields.push(field);
        }
    }
    for warning in warnings {
        if !summary.warnings.contains(&warning) {
            summary.warnings.push(warning);
        }
    }

    Ok(PutWorkspaceResponse {
        valid: true,
        saved: true,
        dry_run: false,
        etag,
        changes,
        diff,
        reload: summary,
    })
}
