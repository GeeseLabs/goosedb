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

//! Session statements answered by the listener instead of the SQL engine.
//!
//! Drivers wrap queries in transactions and probe or change session settings. Engine SQL has
//! neither, so these statements end here.

use goose_sql::strip_leading_sql_comments;

use super::protocol::PgError;

/// Drivers choose features by this number.
pub(super) const SERVER_VERSION: &str = concat!("15.0 (GooseDB ", env!("CARGO_PKG_VERSION"), ")");
pub(super) const TRANSACTION_READ_ONLY: &str = "transaction_read_only";
const MAX_SETTING_BYTES: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Command {
    Begin {
        read_only: bool,
    },
    Commit,
    Rollback,
    Savepoint(String),
    Release(String),
    RollbackTo(String),
    SetTransaction {
        read_only: Option<bool>,
    },
    Set {
        local: bool,
        name: String,
        value: Option<String>,
    },
    ResetAll,
    Show(&'static str),
    /// One or more text values selected by a connection probe.
    Constant(Vec<ProbeColumn>),
    /// A driver's search for an extension type, of which the engine has none.
    TypeLookup,
    /// Releases every prepared statement, or the named one.
    Deallocate(Option<String>),
    DiscardAll,
    /// Has nothing to act on; the payload is the completion tag.
    Nothing(&'static str),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ProbeColumn {
    pub probe: Probe,
    pub name: String,
}

impl ProbeColumn {
    pub fn name(&self) -> &str {
        &self.name
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Probe {
    Version,
    Database,
    Schema,
    User,
    /// Connection pools release advisory locks, of which there are none.
    Unlock,
}

impl Command {
    /// Recognizes a session statement. Anything else, including `SHOW TABLES`, is engine SQL.
    pub fn parse(sql: &str) -> Option<Self> {
        let sql = strip_leading_sql_comments(sql)
            .trim()
            .trim_end_matches(';')
            .trim_end();
        // Session statements are short. This keeps large queries from being copied.
        let first = sql.split(|c: char| !c.is_ascii_alphabetic()).next()?;
        const VERBS: [&str; 16] = [
            "ABORT",
            "BEGIN",
            "CLOSE",
            "COMMIT",
            "DEALLOCATE",
            "DISCARD",
            "END",
            "RELEASE",
            "RESET",
            "ROLLBACK",
            "SAVEPOINT",
            "SELECT",
            "SET",
            "SHOW",
            "START",
            "UNLISTEN",
        ];
        if sql.len() > 2 * MAX_SETTING_BYTES
            || !VERBS.iter().any(|verb| verb.eq_ignore_ascii_case(first))
        {
            return None;
        }
        let upper = sql.to_ascii_uppercase();
        let words: Vec<&str> = upper.split_whitespace().collect();
        let last = || sql.split_whitespace().next_back().map(identifier);
        Some(match words.as_slice() {
            ["BEGIN", modes @ ..] | ["START", "TRANSACTION", modes @ ..] => {
                let modes = match modes {
                    ["WORK" | "TRANSACTION", rest @ ..] => rest,
                    all => all,
                };
                Self::Begin {
                    read_only: transaction_modes(modes)? == Some(true),
                }
            }
            ["COMMIT" | "END"] | ["COMMIT" | "END", "WORK" | "TRANSACTION"] => Self::Commit,
            ["ROLLBACK" | "ABORT"] | ["ROLLBACK" | "ABORT", "WORK" | "TRANSACTION"] => {
                Self::Rollback
            }
            ["SET", "TRANSACTION", modes @ ..] => Self::SetTransaction {
                read_only: transaction_modes(modes)?,
            },
            [
                "SET",
                "SESSION",
                "CHARACTERISTICS",
                "AS",
                "TRANSACTION",
                modes @ ..,
            ] => match transaction_modes(modes)? {
                Some(read_only) => Self::Set {
                    local: false,
                    name: "default_transaction_read_only".into(),
                    value: Some(if read_only { "on" } else { "off" }.into()),
                },
                None => Self::Nothing("SET"),
            },
            ["SET", ..] => assignment(sql[first.len()..].trim_start())?,
            ["RESET", "ALL"] => Self::ResetAll,
            ["RESET", name] if !is_sandbox_setting_name(name) => Self::Set {
                local: false,
                name: identifier(name),
                value: None,
            },
            ["SHOW", "TRANSACTION", "ISOLATION", "LEVEL"] => Self::Show("transaction_isolation"),
            ["SHOW", "TIME", "ZONE"] => Self::Show("TimeZone"),
            ["SHOW", name] => Self::Show(definition(name)?.name),
            ["DISCARD", "ALL"] => Self::DiscardAll,
            ["DISCARD", "PLANS" | "SEQUENCES" | "TEMP" | "TEMPORARY"] => Self::Nothing("DISCARD"),
            ["DEALLOCATE", "ALL"] | ["DEALLOCATE", "PREPARE", "ALL"] => Self::Deallocate(None),
            ["DEALLOCATE", _] | ["DEALLOCATE", "PREPARE", _] => Self::Deallocate(Some(last()?)),
            ["SAVEPOINT", _] => Self::Savepoint(last()?),
            ["RELEASE", _] | ["RELEASE", "SAVEPOINT", _] => Self::Release(last()?),
            ["ROLLBACK", "TO", _] | ["ROLLBACK", "TO", "SAVEPOINT", _] => Self::RollbackTo(last()?),
            ["CLOSE", "ALL"] => Self::Nothing("CLOSE CURSOR ALL"),
            ["UNLISTEN", "*"] => Self::Nothing("UNLISTEN"),
            ["SELECT", ..]
                if upper.contains("PG_TYPE")
                    && ["TYPNAME = 'HSTORE'", "TO_REGTYPE("]
                        .iter()
                        .any(|filter| upper.contains(filter)) =>
            {
                Self::TypeLookup
            }
            ["SELECT", ..] => Self::Constant(parse_probe_select(sql[first.len()..].trim_start())?),
            _ => return None,
        })
    }

    pub fn tag(&self) -> &'static str {
        match self {
            Self::Begin { .. } => "BEGIN",
            Self::Commit => "COMMIT",
            Self::Rollback | Self::RollbackTo(_) => "ROLLBACK",
            Self::Savepoint(_) => "SAVEPOINT",
            Self::Release(_) => "RELEASE",
            Self::TypeLookup => "SELECT 0",
            Self::Set { value: None, .. } | Self::ResetAll => "RESET",
            Self::Set { .. } | Self::SetTransaction { .. } => "SET",
            Self::Show(_) => "SHOW",
            Self::Constant(_) => "SELECT 1",
            Self::Deallocate(_) => "DEALLOCATE",
            Self::DiscardAll => "DISCARD ALL",
            Self::Nothing(tag) => tag,
        }
    }

    /// The names of the text columns in the result, for statements that return rows.
    pub fn columns(&self) -> Vec<&str> {
        match self {
            Self::Show(name) => vec![*name],
            Self::Constant(probes) => probes.iter().map(ProbeColumn::name).collect(),
            Self::TypeLookup => vec!["oid"],
            _ => Vec::new(),
        }
    }
}

/// Parses a comma-separated list of known connection probes with optional `pg_catalog.`
/// prefixes and optional `[AS] alias` names. Any unknown expression or SQL clause returns `None`.
fn parse_probe_select(rest: &str) -> Option<Vec<ProbeColumn>> {
    if rest.is_empty() || rest.contains('\'') || rest.contains("--") || rest.contains("/*") {
        return None;
    }
    let mut columns = Vec::new();
    let mut start = 0;
    let mut in_quotes = false;
    let bytes = rest.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                if in_quotes && i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                    i += 2;
                    continue;
                }
                in_quotes = !in_quotes;
            }
            b',' if !in_quotes => {
                columns.push(parse_probe_item(&rest[start..i])?);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    if in_quotes {
        return None;
    }
    columns.push(parse_probe_item(&rest[start..])?);
    Some(columns)
}

fn parse_probe_item(raw: &str) -> Option<ProbeColumn> {
    let text = raw.trim();
    if text.is_empty() {
        return None;
    }
    // Split off the leading probe expression (optional `pg_catalog.` + name + optional `()`).
    let (expr, tail) = split_probe_expr(text)?;
    let normalized = expr.to_ascii_uppercase();
    let bare = normalized
        .strip_prefix("PG_CATALOG.")
        .unwrap_or(normalized.as_str());
    let (probe, default_name) = match bare {
        "VERSION()" => (Probe::Version, "version"),
        "CURRENT_DATABASE()" => (Probe::Database, "current_database"),
        "CURRENT_CATALOG" => (Probe::Database, "current_catalog"),
        "CURRENT_SCHEMA()" | "CURRENT_SCHEMA" => (Probe::Schema, "current_schema"),
        "CURRENT_USER" => (Probe::User, "current_user"),
        "SESSION_USER" => (Probe::User, "session_user"),
        "USER" => (Probe::User, "user"),
        "PG_ADVISORY_UNLOCK_ALL()" => (Probe::Unlock, "pg_advisory_unlock_all"),
        _ => return None,
    };
    let tail = tail.trim_start();
    if tail.is_empty() {
        return Some(ProbeColumn {
            probe,
            name: default_name.to_owned(),
        });
    }
    let (explicit_as, alias_raw) = if tail.len() >= 2
        && tail[..2].eq_ignore_ascii_case("AS")
        && tail[2..].starts_with(char::is_whitespace)
    {
        (true, tail[2..].trim_start())
    } else {
        (false, tail)
    };
    let alias = parse_probe_alias(alias_raw, explicit_as)?;
    Some(ProbeColumn { probe, name: alias })
}

fn split_probe_expr(text: &str) -> Option<(String, &str)> {
    let mut end = 0;
    for (idx, ch) in text.char_indices() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '.') {
            end = idx + ch.len_utf8();
        } else {
            break;
        }
    }
    if end == 0 {
        return None;
    }
    let mut expr = text[..end].to_owned();
    let rest = &text[end..];
    let after_ws = rest.trim_start();
    if let Some(after_open) = after_ws.strip_prefix('(') {
        let after_close = after_open.trim_start().strip_prefix(')')?;
        expr.push_str("()");
        if !after_close.is_empty() && !after_close.starts_with(char::is_whitespace) {
            return None;
        }
        return Some((expr, after_close));
    }
    if !rest.is_empty() && !rest.starts_with(char::is_whitespace) {
        return None;
    }
    Some((expr, rest))
}

fn parse_probe_alias(text: &str, explicit_as: bool) -> Option<String> {
    if text.is_empty() {
        return None;
    }
    if let Some(inner) = text.strip_prefix('"') {
        let bytes = inner.as_bytes();
        let mut i = 0;
        let mut out = String::new();
        while i < bytes.len() {
            if bytes[i] == b'"' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                    out.push('"');
                    i += 2;
                    continue;
                }
                return inner[i + 1..].trim().is_empty().then_some(out);
            }
            let ch = inner[i..].chars().next()?;
            out.push(ch);
            i += ch.len_utf8();
        }
        return None;
    }
    if !text.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        || !text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '$'))
    {
        return None;
    }
    if !explicit_as {
        const CLAUSE_KEYWORDS: &[&str] = &[
            "FROM",
            "WHERE",
            "GROUP",
            "HAVING",
            "ORDER",
            "LIMIT",
            "OFFSET",
            "FETCH",
            "UNION",
            "INTERSECT",
            "EXCEPT",
            "INTO",
            "WINDOW",
            "QUALIFY",
            "FOR",
        ];
        if CLAUSE_KEYWORDS
            .iter()
            .any(|kw| text.eq_ignore_ascii_case(kw))
        {
            return None;
        }
    }
    Some(text.to_ascii_lowercase())
}

/// Unquoted names compare without regard to case.
fn identifier(name: &str) -> String {
    match name.strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
        Some(quoted) => quoted.replace("\"\"", "\""),
        None => name.to_ascii_lowercase(),
    }
}

fn is_sandbox_setting_name(name: &str) -> bool {
    let ident = identifier(name);
    ident.eq_ignore_ascii_case("sandbox") || ident.to_ascii_lowercase().starts_with("sandbox_")
}

/// Returns the last access mode, or `None` for text that is not a list of transaction modes.
fn transaction_modes(words: &[&str]) -> Option<Option<bool>> {
    let mut read_only = None;
    let mut rest = words;
    while !rest.is_empty() {
        let trim = |word: &&str| word.trim_end_matches(',').to_owned();
        let head: Vec<String> = rest.iter().take(4).map(trim).collect();
        let head: Vec<&str> = head.iter().map(String::as_str).collect();
        let used = match head.as_slice() {
            ["READ", "ONLY", ..] => {
                read_only = Some(true);
                2
            }
            ["READ", "WRITE", ..] => {
                read_only = Some(false);
                2
            }
            ["ISOLATION", "LEVEL", "SERIALIZABLE", ..] => 3,
            ["ISOLATION", "LEVEL", "REPEATABLE" | "READ", ..] if head.len() == 4 => 4,
            ["NOT", "DEFERRABLE", ..] => 2,
            ["DEFERRABLE", ..] => 1,
            _ => return None,
        };
        rest = &rest[used..];
    }
    Some(read_only)
}

/// Parses `[SESSION | LOCAL] name { TO | = } value`, `TIME ZONE value` or `NAMES value`.
fn assignment(text: &str) -> Option<Command> {
    let keyword = |text: &str, word: &str| {
        let rest = text.get(word.len()..)?;
        (text[..word.len()].eq_ignore_ascii_case(word) && rest.starts_with(char::is_whitespace))
            .then(|| rest.trim_start().to_owned())
    };
    let local = keyword(text, "LOCAL");
    let is_local = local.is_some();
    let text = local
        .or_else(|| keyword(text, "SESSION"))
        .unwrap_or_else(|| text.to_owned());
    let (name, value) = if let Some(zone) = keyword(&text, "TIME").and_then(|t| keyword(&t, "ZONE"))
    {
        ("TimeZone".to_owned(), zone)
    } else if let Some(encoding) = keyword(&text, "NAMES") {
        ("client_encoding".to_owned(), encoding)
    } else {
        let end = text.find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '_' | '.')))?;
        let (name, rest) = text.split_at(end);
        let rest = rest.trim_start();
        let value = rest
            .strip_prefix('=')
            .map(|v| v.trim_start().to_owned())
            .or_else(|| keyword(rest, "TO"))?;
        (name.to_owned(), value)
    };
    if name.is_empty() || value.is_empty() || is_sandbox_setting_name(&name) {
        return None;
    }
    if name.eq_ignore_ascii_case(TRANSACTION_READ_ONLY) {
        return Some(Command::SetTransaction {
            read_only: Some(switch(value.trim_matches('\''))?),
        });
    }
    let value = match value.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')) {
        // A list such as `'a', 'b'` keeps its quotes.
        Some(inner) if !inner.replace("''", "").contains('\'') => inner.replace("''", "'"),
        _ => value,
    };
    Some(Command::Set {
        local: is_local,
        name,
        value: (!value.eq_ignore_ascii_case("DEFAULT")).then_some(value),
    })
}

struct Definition {
    name: &'static str,
    default: &'static str,
    /// The client is told about changes to this setting.
    reported: bool,
}

const fn setting(name: &'static str, default: &'static str, reported: bool) -> Definition {
    Definition {
        name,
        default,
        reported,
    }
}

const DEFINITIONS: &[Definition] = &[
    setting("server_version", SERVER_VERSION, true),
    setting("server_encoding", "UTF8", true),
    setting("client_encoding", "UTF8", true),
    setting("standard_conforming_strings", "on", true),
    setting("integer_datetimes", "on", true),
    setting("DateStyle", "ISO, MDY", true),
    setting("TimeZone", "UTC", true),
    setting("application_name", "", true),
    setting("server_version_num", "150000", false),
    setting("transaction_isolation", "read committed", false),
    setting("default_transaction_isolation", "read committed", false),
    setting(TRANSACTION_READ_ONLY, "off", false),
    setting("default_transaction_read_only", "off", false),
    setting("max_recursion_depth", "10000", false),
    setting("statement_timeout", "0", false),
    setting("bytea_output", "hex", false),
    setting("extra_float_digits", "1", false),
    setting("search_path", "main", false),
    setting("max_identifier_length", "63", false),
];

fn definition(name: &str) -> Option<&'static Definition> {
    DEFINITIONS
        .iter()
        .find(|d| d.name.eq_ignore_ascii_case(name))
}

/// Session settings. Values that would change how results are encoded are refused.
#[derive(Clone, Debug, Default)]
pub(super) struct Settings {
    changed: Vec<(&'static str, String)>,
    pub read_only: bool,
    pub timeout_ms: Option<u64>,
    pub max_recursion_depth: Option<u64>,
}

impl Settings {
    pub fn get(&self, name: &str) -> &str {
        self.changed
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, value)| value.as_str())
            .or_else(|| definition(name).map(|d| d.default))
            .unwrap_or_default()
    }

    pub fn reported(&self) -> impl Iterator<Item = (&'static str, &str)> {
        DEFINITIONS
            .iter()
            .filter(|d| d.reported)
            .map(|d| (d.name, self.get(d.name)))
    }

    /// Changes a setting, or restores its default when `value` is `None`. Returns the name of
    /// a setting whose new value the client must be told. Unknown settings are ignored.
    pub fn set(
        &mut self,
        name: &str,
        value: Option<&str>,
    ) -> Result<Option<&'static str>, PgError> {
        self.set_with_sandbox(
            name,
            value,
            &goose_dataframe::context::SessionSandbox::default(),
        )
    }

    /// Changes a setting while enforcing a connection-level monotonic [`SessionSandbox`].
    pub fn set_with_sandbox(
        &mut self,
        name: &str,
        value: Option<&str>,
        sandbox: &goose_dataframe::context::SessionSandbox,
    ) -> Result<Option<&'static str>, PgError> {
        let Some(definition) = definition(name) else {
            return Ok(None);
        };
        let name = definition.name;
        let is_reset = value.is_none();
        let value = value.unwrap_or(definition.default);
        let invalid = || {
            Err(PgError::new(
                "22023",
                format!("Unsupported value for parameter \"{name}\""),
            ))
        };
        let denied = |msg: String| Err(PgError::new("42501", msg));
        if value.len() > MAX_SETTING_BYTES {
            return invalid();
        }
        let mut stored = value.to_owned();
        match name {
            "client_encoding" => {
                // Drivers write this as `UTF8`, `utf-8` or a quoted `'utf-8'`.
                let plain: String = value.chars().filter(char::is_ascii_alphanumeric).collect();
                if !["UTF8", "UNICODE"]
                    .iter()
                    .any(|v| v.eq_ignore_ascii_case(&plain))
                {
                    return invalid();
                }
                stored = definition.default.to_owned();
            }
            "DateStyle" => {
                let output = value.split(',').next().unwrap_or_default().trim();
                if !output.eq_ignore_ascii_case("ISO") {
                    return invalid();
                }
                stored = definition.default.to_owned();
            }
            "standard_conforming_strings" if switch(value) != Some(true) => return invalid(),
            "bytea_output" if !value.eq_ignore_ascii_case("hex") => return invalid(),
            "default_transaction_read_only" => match switch(value) {
                Some(on) => {
                    if sandbox.locked && (!on || !sandbox.read_only) {
                        return denied(
                            "Sandbox is locked; cannot modify default_transaction_read_only".into(),
                        );
                    }
                    if sandbox.read_only && !on {
                        return denied(
                            "Cannot relax read-only mode under active session sandbox".into(),
                        );
                    }
                    self.read_only = on || sandbox.read_only;
                    stored = if self.read_only { "on" } else { "off" }.to_owned();
                }
                None => return invalid(),
            },
            "max_recursion_depth" => match value.parse::<u64>() {
                Ok(limit) => {
                    if sandbox.locked {
                        return denied(
                            "Sandbox is locked; cannot modify max_recursion_depth".into(),
                        );
                    }
                    if let Some(cap) = sandbox.max_recursion_depth
                        && (is_reset || limit == 0 || limit > cap)
                    {
                        return denied(format!(
                            "Cannot raise max_recursion_depth above sandbox ceiling {cap}"
                        ));
                    }
                    self.max_recursion_depth = (!is_reset).then_some(limit);
                    stored = limit.to_string();
                }
                Err(_) => return invalid(),
            },
            "statement_timeout" => match milliseconds(value) {
                Some(ms) => {
                    if sandbox.locked {
                        return denied("Sandbox is locked; cannot modify statement_timeout".into());
                    }
                    if let Some(cap) = sandbox.timeout_ms
                        && (is_reset || ms == 0 || ms > cap)
                    {
                        return denied(format!(
                            "Cannot raise statement_timeout above sandbox ceiling {cap}ms"
                        ));
                    }
                    self.timeout_ms = (ms > 0).then_some(ms);
                }
                None => return invalid(),
            },
            TRANSACTION_READ_ONLY
            | "server_version"
            | "server_version_num"
            | "server_encoding"
            | "integer_datetimes"
            | "max_identifier_length"
                if value != definition.default =>
            {
                return Err(PgError::new(
                    "55P02",
                    format!("Parameter \"{name}\" cannot be changed"),
                ));
            }
            _ => {}
        }
        let changed = self.get(name) != stored;
        self.changed.retain(|(n, _)| *n != name);
        if stored != definition.default {
            self.changed.push((name, stored));
        }
        Ok((definition.reported && changed).then_some(name))
    }

    /// Re-applies monotonic sandbox restrictions so `ROLLBACK`, `RESET ALL`, and `DISCARD ALL`
    /// can never relax connection-level sandbox bounds.
    pub fn clamp_to_sandbox(&mut self, sandbox: &goose_dataframe::context::SessionSandbox) {
        if sandbox.read_only {
            self.read_only = true;
            self.changed
                .retain(|(n, _)| *n != "default_transaction_read_only");
            self.changed
                .push(("default_transaction_read_only", "on".to_owned()));
        }
        if let Some(cap) = sandbox.timeout_ms {
            let eff = self.timeout_ms.map_or(cap, |v| v.min(cap));
            self.timeout_ms = Some(eff);
            self.changed.retain(|(n, _)| *n != "statement_timeout");
            self.changed.push(("statement_timeout", format!("{eff}ms")));
        }
        if let Some(cap) = sandbox.max_recursion_depth {
            let eff = self.max_recursion_depth.map_or(cap, |v| v.min(cap));
            self.max_recursion_depth = Some(eff);
            self.changed.retain(|(n, _)| *n != "max_recursion_depth");
            self.changed.push(("max_recursion_depth", eff.to_string()));
        }
    }
}

fn switch(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "on" | "true" | "yes" | "1" => Some(true),
        "off" | "false" | "no" | "0" => Some(false),
        _ => None,
    }
}

fn milliseconds(value: &str) -> Option<u64> {
    let value = value.trim();
    let digits = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    let scale = match value[digits..].trim() {
        "" | "ms" => 1,
        "s" => 1_000,
        "min" => 60_000,
        "h" => 3_600_000,
        _ => return None,
    };
    value[..digits].parse::<u64>().ok()?.checked_mul(scale)
}
