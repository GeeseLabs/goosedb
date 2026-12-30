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

//! Session-introspection and BI compatibility scalar function metadata and setting defaults.

/// Wire-compatible server version string reported by `current_setting('server_version')`.
pub const PG_COMPAT_SERVER_VERSION: &str =
    concat!("15.0 (GooseDB ", env!("CARGO_PKG_VERSION"), ")");

/// Numeric server version string reported by `current_setting('server_version_num')`.
pub const PG_COMPAT_SERVER_VERSION_NUM: &str = "150000";

/// Descriptor for a binder-lowered SQL compatibility scalar function surfaced in
/// `system.functions` and SQL function typo suggestions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompatSqlScalar {
    pub name: &'static str,
    pub min_args: usize,
    pub max_args: Option<usize>,
}

/// Standard session/BI compatibility and syntax-lowered scalar functions surfaced in
/// `system.functions` and SQL function typo suggestions.
pub const COMPAT_SQL_SCALARS: &[CompatSqlScalar] = &[
    CompatSqlScalar {
        name: "ARRAY",
        min_args: 0,
        max_args: None,
    },
    CompatSqlScalar {
        name: "CURRENT_CATALOG",
        min_args: 0,
        max_args: Some(0),
    },
    CompatSqlScalar {
        name: "CURRENT_DATABASE",
        min_args: 0,
        max_args: Some(0),
    },
    CompatSqlScalar {
        name: "CURRENT_SCHEMA",
        min_args: 0,
        max_args: Some(0),
    },
    CompatSqlScalar {
        name: "CURRENT_SCHEMAS",
        min_args: 1,
        max_args: Some(1),
    },
    CompatSqlScalar {
        name: "CURRENT_SETTING",
        min_args: 1,
        max_args: Some(2),
    },
    CompatSqlScalar {
        name: "CURRENT_USER",
        min_args: 0,
        max_args: Some(0),
    },
    CompatSqlScalar {
        name: "SESSION_USER",
        min_args: 0,
        max_args: Some(0),
    },
    CompatSqlScalar {
        name: "USER",
        min_args: 0,
        max_args: Some(0),
    },
    CompatSqlScalar {
        name: "VERSION",
        min_args: 0,
        max_args: Some(0),
    },
];

/// Returns standard BI / driver configuration parameter values synthesized from the session's
/// active schema, read-only posture, and statement timeout ceiling.
pub fn builtin_pg_settings(
    active_schema: &str,
    read_only: bool,
    timeout_ms: Option<u64>,
) -> Vec<(&'static str, String)> {
    let ro_flag = if read_only { "on" } else { "off" };
    let timeout = timeout_ms.map_or_else(|| "0".to_owned(), |ms| format!("{ms}ms"));
    vec![
        ("application_name", String::new()),
        ("bytea_output", "hex".to_owned()),
        ("client_encoding", "UTF8".to_owned()),
        ("DateStyle", "ISO, MDY".to_owned()),
        ("default_transaction_isolation", "read committed".to_owned()),
        ("default_transaction_read_only", ro_flag.to_owned()),
        ("extra_float_digits", "1".to_owned()),
        ("integer_datetimes", "on".to_owned()),
        ("IntervalStyle", "postgres".to_owned()),
        ("is_superuser", "off".to_owned()),
        ("lc_collate", "C".to_owned()),
        ("lc_ctype", "C".to_owned()),
        ("max_identifier_length", "63".to_owned()),
        ("max_index_keys", "32".to_owned()),
        ("search_path", active_schema.to_owned()),
        ("server_encoding", "UTF8".to_owned()),
        ("server_version", PG_COMPAT_SERVER_VERSION.to_owned()),
        (
            "server_version_num",
            PG_COMPAT_SERVER_VERSION_NUM.to_owned(),
        ),
        ("standard_conforming_strings", "on".to_owned()),
        ("statement_timeout", timeout),
        ("TimeZone", "UTC".to_owned()),
        ("transaction_isolation", "read committed".to_owned()),
        ("transaction_read_only", ro_flag.to_owned()),
    ]
}

/// Resolves a configuration parameter by case-insensitive name, preferring live session settings
/// (`system.settings`) before falling back to [`builtin_pg_settings`].
pub fn resolve_current_setting(
    name: &str,
    session_settings: &[(String, String)],
    active_schema: &str,
    read_only: bool,
    timeout_ms: Option<u64>,
) -> Option<String> {
    if let Some((_, val)) = session_settings
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
    {
        return Some(val.clone());
    }
    builtin_pg_settings(active_schema, read_only, timeout_ms)
        .into_iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, val)| val)
}

/// Produces a deduplicated `(lowercase_name, value)` table merging live `session_settings` with
/// [`builtin_pg_settings`] for dynamic (non-constant) `current_setting(...)` evaluation.
pub fn merged_current_settings(
    session_settings: &[(String, String)],
    active_schema: &str,
    read_only: bool,
    timeout_ms: Option<u64>,
) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::with_capacity(session_settings.len() + 24);
    for (k, v) in session_settings {
        let lower = k.to_ascii_lowercase();
        if !out.iter().any(|(existing, _)| existing == &lower) {
            out.push((lower, v.clone()));
        }
    }
    for (k, v) in builtin_pg_settings(active_schema, read_only, timeout_ms) {
        let lower = k.to_ascii_lowercase();
        if !out.iter().any(|(existing, _)| existing == &lower) {
            out.push((lower, v));
        }
    }
    out
}
