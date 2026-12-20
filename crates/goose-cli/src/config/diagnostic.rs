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

//! Redacted TOML diagnostics. Locations and key names are safe to show;
//! parser messages and source snippets may contain credential values.

use std::path::Path;

use toml::de::DeTable;

use super::ServerConfigFile;
use crate::error::CliError;

pub fn parse(text: &str, path: &Path) -> exn::Result<(toml::Table, ServerConfigFile), CliError> {
    let document = DeTable::parse(text).map_err(|error| {
        diagnostic(
            text,
            path,
            error.span().map_or(0, |s| s.start),
            "",
            "invalid TOML syntax",
        )
    })?;
    let fields = document.get_ref();
    for (section, value) in fields {
        let name = section.get_ref().as_ref();
        let members = value.get_ref().as_table().ok_or_else(|| {
            diagnostic(text, path, section.span().start, name, "expected a table")
        })?;
        if name == "connection" {
            for (key, entry) in members {
                if entry.get_ref().as_table().is_none() {
                    return Err(diagnostic(
                        text,
                        path,
                        key.span().start,
                        &format!("connection.{}", key.get_ref()),
                        "expected a named connection table",
                    )
                    .into());
                }
            }
        }
    }
    let invalid = |error: toml::de::Error| {
        let offset = error.span().map_or(0, |s| s.start);
        let key = key_at(fields, offset);
        let mut reason = "invalid field or value".to_owned();
        if let Some((unknown, expected)) = error
            .message()
            .strip_prefix("unknown field `")
            .and_then(|s| s.split_once('`'))
        {
            reason = "unknown field".to_owned();
            if unknown == "tokens"
                && (key == "access" || key == "access.tokens" || key.starts_with("access.tokens."))
            {
                reason = "unknown field; define client tokens under [[auth.tokens]], not [access]"
                    .to_owned();
            } else if unknown == "catalogs"
                && (key == "auth" || key == "auth.catalogs" || key.starts_with("auth.catalogs."))
            {
                reason =
                    "unknown field; define catalog permissions under [access.catalogs], not [auth]"
                        .to_owned();
            } else if let Some((_, suggestion)) = expected
                .split('`')
                .skip(1)
                .step_by(2)
                .map(|k| (levenshtein(unknown, k), k))
                .filter(|(d, _)| *d <= 2)
                .min()
            {
                reason = format!("unknown field; did you mean '{suggestion}'?");
            }
        }
        diagnostic(text, path, offset, &key, &reason)
    };
    let parsed = toml::from_str(text).map_err(invalid)?;
    let table = toml::from_str(text).map_err(invalid)?;
    Ok((table, parsed))
}

fn levenshtein(a: &str, b: &str) -> usize {
    let b_chars: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b_chars.len()).collect();
    let mut curr = vec![0; b_chars.len() + 1];
    for (i, ca) in a.chars().enumerate() {
        curr[0] = i + 1;
        for (j, &cb) in b_chars.iter().enumerate() {
            let cost = usize::from(ca != cb);
            curr[j + 1] = (prev[j + 1] + 1).min(curr[j] + 1).min(prev[j] + cost);
        }
        std::mem::swap(&mut prev, &mut curr);
    }
    prev[b_chars.len()]
}

fn key_at(table: &DeTable<'_>, offset: usize) -> String {
    for (key, value) in table {
        let child = value
            .get_ref()
            .as_table()
            .map(|t| key_at(t, offset))
            .unwrap_or_default();
        if !child.is_empty() {
            return format!("{}.{child}", key.get_ref());
        }
        if key.span().contains(&offset) || value.span().contains(&offset) {
            return key.get_ref().to_string();
        }
    }
    String::new()
}

pub fn diagnostic(text: &str, path: &Path, offset: usize, key: &str, reason: &str) -> CliError {
    let line = 1 + text
        .as_bytes()
        .iter()
        .take(offset)
        .filter(|b| **b == b'\n')
        .count();
    let key = if key.is_empty() {
        String::new()
    } else {
        format!(" {}:", key.escape_debug())
    };
    CliError::invalid_arg(format!(
        "Invalid configuration in {}:{line}:{key} {reason}",
        path.display()
    ))
}

pub(super) fn field_location(text: &str, path: &Path, section: &str, field: &str) -> String {
    let offset = DeTable::parse(text)
        .ok()
        .and_then(|table| {
            let section = table.get_ref().get(section)?.get_ref().as_table()?;
            Some(section.get(field)?.span().start)
        })
        .unwrap_or(0);
    let line = 1 + text
        .as_bytes()
        .iter()
        .take(offset)
        .filter(|b| **b == b'\n')
        .count();
    format!("{}:{line}", path.display())
}
