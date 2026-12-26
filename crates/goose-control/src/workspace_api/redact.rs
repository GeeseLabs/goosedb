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

//! Secret redaction and pre-profile workspace parsing for the HTTP workspace API.

use std::collections::BTreeMap;
use std::path::Path;

use goose_io::workspace::WorkspaceFormat;
use goose_io::workspace::WorkspaceSpec;
use serde_json::Value;

use crate::ControlError;

/// Sentinel value placed in redacted inline credential fields returned by `GET /api/v1/workspace`.
pub const REDACTED_SECRET_PLACEHOLDER: &str = "<redacted>";

pub(super) fn detect_format(path: Option<&Path>, raw: &str) -> WorkspaceFormat {
    if let Some(p) = path
        && let Some(ext) = p.extension().and_then(|s| s.to_str())
    {
        match ext.to_ascii_lowercase().as_str() {
            "json" => return WorkspaceFormat::Json,
            "toml" => return WorkspaceFormat::Toml,
            "yaml" | "yml" => return WorkspaceFormat::Yaml,
            _ => {}
        }
    }
    WorkspaceFormat::sniff(raw)
}

pub(super) fn collect_literal_auth_entries(spec: &WorkspaceSpec) -> BTreeMap<String, Value> {
    let mut out = BTreeMap::new();
    let value = serde_json::json!(spec);
    if let Some(auth_map) = value.get("auth").and_then(Value::as_object) {
        for (name, entry) in auth_map {
            if auth_entry_has_literal(entry) {
                out.insert(format!("auth.{name}"), entry.clone());
            }
        }
    }
    if let Some(profiles) = value.get("profiles").and_then(Value::as_object) {
        for (profile_name, profile) in profiles {
            if let Some(auth_map) = profile.get("auth").and_then(Value::as_object) {
                for (name, entry) in auth_map {
                    if auth_entry_has_literal(entry) {
                        out.insert(
                            format!("profiles.{profile_name}.auth.{name}"),
                            entry.clone(),
                        );
                    }
                }
            }
        }
    }
    out
}

fn auth_entry_has_literal(entry: &Value) -> bool {
    entry.as_object().is_some_and(|fields| {
        fields
            .values()
            .any(|v| v.as_object().is_some_and(|obj| obj.contains_key("literal")))
    })
}

pub(super) fn auth_entry_lookup(spec: &WorkspaceSpec, key: &str) -> Option<Value> {
    let value = serde_json::json!(spec);
    if let Some(name) = key.strip_prefix("auth.") {
        return value.get("auth")?.get(name).cloned();
    }
    if let Some(rest) = key.strip_prefix("profiles.")
        && let Some((profile_name, auth_name)) = rest.split_once(".auth.")
    {
        return value
            .get("profiles")?
            .get(profile_name)?
            .get("auth")?
            .get(auth_name)
            .cloned();
    }
    None
}

fn replace_literals_with_placeholder(section: &mut Value) {
    if let Some(entries) = section.get_mut("auth").and_then(Value::as_object_mut) {
        for fields in entries.values_mut().filter_map(Value::as_object_mut) {
            for literal in fields.values_mut().filter_map(|v| v.get_mut("literal")) {
                *literal = Value::String(REDACTED_SECRET_PLACEHOLDER.into());
            }
        }
    }
}

fn spec_with_placeholder_redaction(spec: &WorkspaceSpec) -> WorkspaceSpec {
    let mut value = serde_json::json!(spec);
    replace_literals_with_placeholder(&mut value);
    if let Some(profiles) = value.get_mut("profiles").and_then(Value::as_object_mut) {
        for profile in profiles.values_mut() {
            replace_literals_with_placeholder(profile);
        }
    }
    serde_json::from_value(value).expect("redaction preserves the workspace shape")
}

fn strip_toml_limits_memory(raw: &str) -> Option<String> {
    let mut out = String::with_capacity(raw.len());
    let mut in_limits_section = false;
    let mut in_root = true;
    let mut removed = false;

    for chunk in raw.split_inclusive('\n') {
        let (line, ending) = match chunk.strip_suffix('\n') {
            Some(stripped) => (stripped, "\n"),
            None => (chunk, ""),
        };
        let trimmed = line.trim();
        if trimmed.starts_with('[') && !trimmed.starts_with("[[") {
            let header = trimmed
                .split('#')
                .next()
                .unwrap_or("")
                .trim()
                .trim_start_matches('[')
                .trim_end_matches(']')
                .trim();
            in_root = false;
            in_limits_section =
                header == "limits" || header == "\"limits\"" || header == "'limits'";
            out.push_str(chunk);
            continue;
        }
        if trimmed.starts_with("[[") {
            in_root = false;
            in_limits_section = false;
            out.push_str(chunk);
            continue;
        }
        if !trimmed.starts_with('#')
            && let Some((lhs, rhs)) = line.split_once('=')
        {
            let key = lhs.trim();
            let unquoted = key.trim_matches(|c| c == '"' || c == '\'');
            if in_limits_section && unquoted == "memory" {
                removed = true;
                continue;
            }
            if in_root
                && matches!(
                    key,
                    "limits.memory"
                        | "limits.\"memory\""
                        | "limits.'memory'"
                        | "\"limits\".memory"
                        | "\"limits\".\"memory\""
                )
            {
                removed = true;
                continue;
            }
            if in_root && unquoted == "limits" {
                let rhs_no_comment = rhs.split('#').next().unwrap_or("").trim();
                if let Some(inner) = rhs_no_comment
                    .strip_prefix('{')
                    .and_then(|s| s.strip_suffix('}'))
                {
                    let mut kept = Vec::new();
                    let mut stripped_here = false;
                    for entry in inner.split(',') {
                        let e_trim = entry.trim();
                        if e_trim.is_empty() {
                            continue;
                        }
                        let is_mem = e_trim.split_once('=').is_some_and(|(k, _)| {
                            k.trim().trim_matches(|c| c == '"' || c == '\'') == "memory"
                        });
                        if is_mem {
                            stripped_here = true;
                        } else {
                            kept.push(e_trim);
                        }
                    }
                    if stripped_here {
                        removed = true;
                        if !kept.is_empty() {
                            out.push_str(&format!("{lhs}= {{ {} }}{ending}", kept.join(", ")));
                        }
                        continue;
                    }
                }
            }
        }
        out.push_str(chunk);
    }

    removed.then_some(out)
}

fn strip_json_limits_memory(raw: &str) -> Option<String> {
    let mut val: Value = serde_json::from_str(raw).ok()?;
    let removed = val
        .get_mut("limits")
        .and_then(Value::as_object_mut)
        .and_then(|limits| limits.remove("memory"))
        .is_some();
    if !removed {
        return None;
    }
    serde_json::to_string(&val).ok()
}

/// Parses a workspace document purely in memory WITHOUT resolving profiles or reading any
/// `include` files, while tolerating the coordinator-level `limits.memory` field.
pub(super) fn parse_pre_profile_spec(
    raw: &str,
    format: WorkspaceFormat,
) -> exn::Result<WorkspaceSpec, ControlError> {
    match goose_io::workspace::parse_str(raw, format) {
        Ok(spec) => Ok(spec),
        Err(first_err) => {
            let stripped = match format {
                WorkspaceFormat::Toml => strip_toml_limits_memory(raw),
                WorkspaceFormat::Json => strip_json_limits_memory(raw),
                WorkspaceFormat::Yaml => None,
            };
            if let Some(cleaned) = stripped
                && let Ok(spec) = goose_io::workspace::parse_str(&cleaned, format)
            {
                return Ok(spec);
            }
            Err(
                ControlError::invalid_request(goose_io::redact_uri_in_text(&first_err.message))
                    .into(),
            )
        }
    }
}

fn normalized_key(raw: &str) -> String {
    raw.trim()
        .trim_start_matches('-')
        .trim()
        .trim_matches(|c| c == '"' || c == '\'')
        .to_ascii_lowercase()
}

fn is_safe_auth_metadata_key(key: &str) -> bool {
    matches!(
        key,
        "type"
            | "region"
            | "endpoint"
            | "url_style"
            | "scope"
            | "internal"
            | "profile"
            | "role_arn"
            | "sts_endpoint"
            | "role_session_name"
            | "session_policy"
            | "credential_file"
            | "account_name"
            | "token_url"
            | "audience"
            | "token_exchange_uri"
            | "oidc_jwks_uri"
            | "oidc_issuer"
            | "oidc_audience"
            | "hmac_issuer"
            | "hmac_audience"
            | "tenant_claim"
            | "env"
            | "file"
    )
}

fn is_sensitive_key(raw_key: &str) -> bool {
    let key = normalized_key(raw_key);
    let leaf = key.rsplit('.').next().unwrap_or(&key);
    if is_safe_auth_metadata_key(leaf) {
        return false;
    }
    [
        "literal",
        "secret",
        "token",
        "password",
        "access_key",
        "key_id",
        "credential",
        "sas_token",
        "private_key",
    ]
    .iter()
    .any(|kw| leaf.contains(kw))
}

/// Splits a line into `(lhs, separator, rhs)` for TOML (`=`) or YAML/JSON (`:`), without
/// confusing scheme colons (`https://...`) for key separators.
fn split_kv_line(line: &str) -> Option<(&str, char, &str)> {
    let eq_pos = line.find('=');
    let colon_pos = line
        .find(':')
        .filter(|&idx| !line[idx..].starts_with("://") && !line[..idx].contains("://"));
    match (eq_pos, colon_pos) {
        (Some(e), Some(c)) if e < c => Some((&line[..e], '=', &line[e + 1..])),
        (Some(e), None) => Some((&line[..e], '=', &line[e + 1..])),
        (_, Some(c)) => {
            let lhs = &line[..c];
            let key = lhs.trim();
            if key.is_empty() || key.starts_with('[') || key.starts_with('{') {
                None
            } else {
                Some((lhs, ':', &line[c + 1..]))
            }
        }
        (None, None) => None,
    }
}

fn redact_raw_lines(raw: &str) -> (String, bool, bool) {
    let mut out = String::with_capacity(raw.len());
    let mut has_auth = false;
    let mut in_auth_section = false;
    let mut auth_yaml_indent: Option<usize> = None;
    let mut redacted_any = false;
    let mut in_multiline_delim: Option<&'static str> = None;
    let mut redact_until_brace_zero: usize = 0;

    for chunk in raw.split_inclusive('\n') {
        let (line, ending) = match chunk.strip_suffix('\n') {
            Some(stripped) => (stripped, "\n"),
            None => (chunk, ""),
        };
        if let Some(delim) = in_multiline_delim {
            if line.contains(delim) {
                in_multiline_delim = None;
            }
            continue;
        }
        let trimmed = line.trim();
        let lower = trimmed.to_ascii_lowercase();
        let indent = line.len() - line.trim_start().len();

        if redact_until_brace_zero > 0 {
            let opens = line.bytes().filter(|&b| b == b'{').count();
            let closes = line.bytes().filter(|&b| b == b'}').count();
            redact_until_brace_zero = redact_until_brace_zero
                .saturating_add(opens)
                .saturating_sub(closes);
            if let Some((lhs, sep, rhs)) = split_kv_line(line) {
                let leaf = normalized_key(lhs);
                let leaf_name = leaf.rsplit('.').next().unwrap_or(&leaf);
                if matches!(leaf_name, "env" | "file") {
                    out.push_str(chunk);
                    continue;
                }
                let suffix = if rhs.trim_end().ends_with(',') {
                    ","
                } else {
                    ""
                };
                out.push_str(&format!(
                    "{lhs}{sep} \"{REDACTED_SECRET_PLACEHOLDER}\"{suffix}{ending}"
                ));
                redacted_any = true;
            } else if trimmed == "}" || trimmed == "}," {
                out.push_str(chunk);
            } else if !trimmed.is_empty() && !trimmed.starts_with('#') {
                out.push_str(&format!("\"{REDACTED_SECRET_PLACEHOLDER}\"{ending}"));
                redacted_any = true;
            } else {
                out.push_str(chunk);
            }
            continue;
        }

        if trimmed.starts_with('[') && !trimmed.starts_with("[[") {
            in_auth_section = lower.starts_with("[auth")
                || lower.starts_with("[\"auth\"")
                || lower.contains(".auth.")
                || lower.contains(".auth]");
            auth_yaml_indent = None;
            if in_auth_section {
                has_auth = true;
            }
        } else if let Some(base_indent) = auth_yaml_indent
            && !trimmed.is_empty()
            && !trimmed.starts_with('#')
            && indent <= base_indent
            && !trimmed.starts_with('}')
        {
            in_auth_section = false;
            auth_yaml_indent = None;
        }
        if lower.starts_with("auth.")
            || lower.contains(".auth.")
            || lower.starts_with("auth:")
            || lower.starts_with("\"auth\"")
        {
            has_auth = true;
            if lower.starts_with("auth:") || lower.starts_with("\"auth\"") {
                in_auth_section = true;
                auth_yaml_indent = Some(indent);
            }
        }

        let mut processed = goose_io::redact_uri_in_text(line);
        if processed != line {
            redacted_any = true;
        }

        if !trimmed.starts_with('#')
            && let Some((lhs, sep, rhs)) = split_kv_line(&processed)
        {
            let rhs_trim = rhs.trim();
            let rhs_no_comma = rhs_trim.trim_end_matches(',').trim();
            let trailing_comma = if rhs_trim.ends_with(',') { "," } else { "" };
            let key_norm = normalized_key(lhs);
            let leaf = key_norm.rsplit('.').next().unwrap_or(&key_norm);
            let inline_contains_literal = rhs_no_comma.to_ascii_lowercase().contains("literal");
            let opens = rhs_no_comma.bytes().filter(|&b| b == b'{').count();
            let closes = rhs_no_comma.bytes().filter(|&b| b == b'}').count();
            let unclosed_brace = opens > closes;

            if inline_contains_literal && rhs_no_comma.starts_with('{') {
                if unclosed_brace {
                    redact_until_brace_zero = opens - closes;
                }
                processed = if sep == '=' {
                    format!("{lhs}= {{ literal = \"{REDACTED_SECRET_PLACEHOLDER}\" }}")
                } else {
                    format!(
                        "{lhs}: {{ \"literal\": \"{REDACTED_SECRET_PLACEHOLDER}\" }}{trailing_comma}"
                    )
                };
                redacted_any = true;
            } else if is_sensitive_key(lhs) {
                if unclosed_brace {
                    redact_until_brace_zero = opens - closes;
                    // Keep the opening brace line so structure stays readable while inner
                    // lines are redacted fail-closed.
                    if inline_contains_literal {
                        processed =
                            format!("{lhs}{sep} \"{REDACTED_SECRET_PLACEHOLDER}\"{trailing_comma}");
                        redacted_any = true;
                    }
                } else if !rhs_no_comma.starts_with('{') && !rhs_no_comma.is_empty() {
                    if rhs_no_comma.starts_with("\"\"\"") && !rhs_no_comma[3..].contains("\"\"\"") {
                        in_multiline_delim = Some("\"\"\"");
                    } else if rhs_no_comma.starts_with("'''") && !rhs_no_comma[3..].contains("'''")
                    {
                        in_multiline_delim = Some("'''");
                    }
                    processed =
                        format!("{lhs}{sep} \"{REDACTED_SECRET_PLACEHOLDER}\"{trailing_comma}");
                    redacted_any = true;
                }
            } else if in_auth_section
                && !is_safe_auth_metadata_key(leaf)
                && !rhs_no_comma.is_empty()
                && !rhs_no_comma.starts_with('{')
            {
                if rhs_no_comma.starts_with("\"\"\"") && !rhs_no_comma[3..].contains("\"\"\"") {
                    in_multiline_delim = Some("\"\"\"");
                } else if rhs_no_comma.starts_with("'''") && !rhs_no_comma[3..].contains("'''") {
                    in_multiline_delim = Some("'''");
                }
                processed = format!("{lhs}{sep} \"{REDACTED_SECRET_PLACEHOLDER}\"{trailing_comma}");
                redacted_any = true;
            }
        } else if in_auth_section
            && !trimmed.is_empty()
            && !trimmed.starts_with('#')
            && !trimmed.starts_with('[')
            && !matches!(trimmed, "{" | "}" | "},")
        {
            // Fail-closed: unknown bare/continuation value inside a malformed auth section.
            processed = format!("\"{REDACTED_SECRET_PLACEHOLDER}\"");
            redacted_any = true;
        }
        out.push_str(&processed);
        out.push_str(ending);
    }
    (out, has_auth, redacted_any)
}

/// Redacts inline credentials/secrets/tokens and URI passwords before returning workspace
/// text over HTTP. Never leaks plaintext secrets even if the document has syntax errors.
pub(super) fn redact_workspace_content(
    raw: &str,
    path: Option<&Path>,
) -> (
    String,
    bool, /* has_auth_section */
    bool, /* has_redacted_secrets */
) {
    let format = detect_format(path, raw);
    match parse_pre_profile_spec(raw, format) {
        Ok(spec) => {
            let has_auth_section =
                !spec.auth.is_empty() || spec.profiles.values().any(|p| !p.auth.is_empty());
            let literal_entries = collect_literal_auth_entries(&spec);
            let uri_scrubbed = goose_io::redact_uri_in_text(raw);
            let has_uri_creds = uri_scrubbed != raw;
            if literal_entries.is_empty() && !has_uri_creds {
                return (raw.to_owned(), has_auth_section, false);
            }
            let redacted_spec = spec_with_placeholder_redaction(&spec);
            let rendered = goose_io::workspace::to_string(&redacted_spec, format)
                .map(|text| goose_io::redact_uri_in_text(&text))
                .unwrap_or_else(|_| redact_raw_lines(raw).0);
            (rendered, has_auth_section, true)
        }
        Err(_) => redact_raw_lines(raw),
    }
}

pub(super) fn contains_redacted_placeholder(raw: &str, spec: &WorkspaceSpec) -> bool {
    if raw.contains(REDACTED_SECRET_PLACEHOLDER) {
        return true;
    }
    let value = serde_json::json!(spec);
    let check_auth = |section: &Value| -> bool {
        section
            .get("auth")
            .and_then(Value::as_object)
            .is_some_and(|entries| {
                entries.values().any(|entry| {
                    entry.as_object().is_some_and(|fields| {
                        fields.values().any(|v| {
                            v.get("literal").and_then(Value::as_str).is_some_and(|s| {
                                matches!(
                                    s.trim(),
                                    REDACTED_SECRET_PLACEHOLDER | "***" | "[redacted]"
                                ) || s.contains(REDACTED_SECRET_PLACEHOLDER)
                            })
                        })
                    })
                })
            })
    };
    if check_auth(&value) {
        return true;
    }
    value
        .get("profiles")
        .and_then(Value::as_object)
        .is_some_and(|profiles| profiles.values().any(check_auth))
}
