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

use goose_sql::Kind;
use goose_sql::Token;
use goose_sql::lex;
use goose_sql::strip_leading_sql_comments;

use crate::pgwire::protocol::PgError;

/// Drivers choose features by this number.
pub(crate) const SERVER_VERSION: &str = concat!("15.0 (GooseDB ", env!("CARGO_PKG_VERSION"), ")");
pub(crate) const TRANSACTION_READ_ONLY: &str = "transaction_read_only";
const MAX_SETTING_BYTES: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Command {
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
    ShowAll,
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
pub(crate) struct ProbeColumn {
    pub probe: Probe,
    pub name: String,
}

impl ProbeColumn {
    pub fn name(&self) -> &str {
        &self.name
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Probe {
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
        // Keep large engine queries out of the session command parser.
        let sql = strip_leading_sql_comments(sql);
        if sql.len() > 2 * MAX_SETTING_BYTES {
            return None;
        }
        let mut tokens = lex_command(sql)?;
        tokens.retain(|t| t.kind != Kind::Trivia);
        while tokens.last().is_some_and(|t| t.text == ";") {
            tokens.pop();
        }
        let (_, args) = tokens.split_first()?;
        // Match only unquoted keywords and punctuation. Keep the original
        // tokens for identifiers, values and case-sensitive aliases.
        let upper = sql.to_ascii_uppercase();
        let words: Vec<_> = tokens
            .iter()
            .map(|t| match t.kind {
                Kind::Word | Kind::Symbol => &upper[t.span.start..t.span.end],
                _ => "",
            })
            .collect();
        let last = || identifier(*args.last()?);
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
            ["SET", ..] => assignment(args)?,
            ["RESET", "ALL"] => Self::ResetAll,
            ["RESET", ..] => {
                let name = guc_name(args)?;
                if is_sandbox_setting_name(&name) {
                    return None;
                }
                Self::Set {
                    local: false,
                    name,
                    value: None,
                }
            }
            ["SHOW", "TRANSACTION", "ISOLATION", "LEVEL"] => Self::Show("transaction_isolation"),
            ["SHOW", "TIME", "ZONE"] => Self::Show("TimeZone"),
            ["SHOW", "ALL"] => Self::ShowAll,
            ["SHOW", ..] => Self::Show(definition(&guc_name(args)?)?.name),
            ["DISCARD", "ALL"] => Self::DiscardAll,
            ["DISCARD", "PLANS" | "SEQUENCES" | "TEMP" | "TEMPORARY"] => Self::Nothing("DISCARD"),
            ["DEALLOCATE", "ALL"] | ["DEALLOCATE", "PREPARE", "ALL"] => Self::Deallocate(None),
            ["DEALLOCATE", _] | ["DEALLOCATE", "PREPARE", _] => Self::Deallocate(Some(last()?)),
            ["SAVEPOINT", _] => Self::Savepoint(last()?),
            ["RELEASE", _] | ["RELEASE", "SAVEPOINT", _] => Self::Release(last()?),
            ["ROLLBACK", "TO", _] | ["ROLLBACK", "TO", "SAVEPOINT", _] => Self::RollbackTo(last()?),
            ["CLOSE", "ALL"] => Self::Nothing("CLOSE CURSOR ALL"),
            ["UNLISTEN", "*"] => Self::Nothing("UNLISTEN"),
            ["SELECT", ..] if type_lookup(&words, &tokens) => Self::TypeLookup,
            ["SELECT", ..] => Self::Constant(
                args.split(|t| t.text == ",")
                    .map(probe_column)
                    .collect::<Option<_>>()?,
            ),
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
            Self::Show(_) | Self::ShowAll => "SHOW",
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
            Self::ShowAll => vec!["name", "setting", "description"],
            Self::Constant(probes) => probes.iter().map(ProbeColumn::name).collect(),
            Self::TypeLookup => vec!["oid"],
            _ => Vec::new(),
        }
    }
}

fn type_lookup(words: &[&str], tokens: &[Token<'_>]) -> bool {
    let catalog = words.windows(2).any(|w| w == ["FROM", "PG_TYPE"])
        || words
            .windows(4)
            .any(|w| w == ["FROM", "PG_CATALOG", ".", "PG_TYPE"]);
    catalog
        && (words.windows(2).any(|w| w == ["TO_REGTYPE", "("])
            || tokens.windows(3).any(|w| {
                w[0].text.eq_ignore_ascii_case("typname")
                    && w[1].text == "="
                    && w[2].kind == Kind::String
                    && w[2].value().eq_ignore_ascii_case("hstore")
            }))
}

/// One connection probe with an optional schema and alias.
fn probe_column(tokens: &[Token<'_>]) -> Option<ProbeColumn> {
    let tokens = match tokens {
        [schema, dot, rest @ ..]
            if schema.text.eq_ignore_ascii_case("pg_catalog") && dot.text == "." =>
        {
            rest
        }
        _ => tokens,
    };
    let (function, tail) = tokens.split_first()?;
    if function.kind != Kind::Word {
        return None;
    }
    let (call, tail) = match tail {
        [open, close, rest @ ..] if open.text == "(" && close.text == ")" => (true, rest),
        _ => (false, tail),
    };
    let (probe, default_name) = match (function.text.to_ascii_uppercase().as_str(), call) {
        ("VERSION", true) => (Probe::Version, "version"),
        ("CURRENT_DATABASE", true) => (Probe::Database, "current_database"),
        ("CURRENT_CATALOG", false) => (Probe::Database, "current_catalog"),
        ("CURRENT_SCHEMA", _) => (Probe::Schema, "current_schema"),
        ("CURRENT_USER", false) => (Probe::User, "current_user"),
        ("SESSION_USER", false) => (Probe::User, "session_user"),
        ("USER", false) => (Probe::User, "user"),
        ("PG_ADVISORY_UNLOCK_ALL", true) => (Probe::Unlock, "pg_advisory_unlock_all"),
        _ => return None,
    };
    let name = match tail {
        [] => default_name.to_owned(),
        [keyword, alias] if keyword.text.eq_ignore_ascii_case("as") => identifier(*alias)?,
        [alias] => {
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
                .any(|kw| alias.text.eq_ignore_ascii_case(kw))
            {
                return None;
            }
            identifier(*alias)?
        }
        _ => return None,
    };
    Some(ProbeColumn { probe, name })
}

fn identifier(token: Token<'_>) -> Option<String> {
    match token.kind {
        Kind::Word => Some(token.text.to_ascii_lowercase()),
        Kind::Identifier => Some(token.value()),
        _ => None,
    }
}

fn is_sandbox_setting_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("sandbox") || name.to_ascii_lowercase().starts_with("sandbox_")
}

/// Returns the last access mode, or `None` for text that is not a list of transaction modes.
fn transaction_modes(words: &[&str]) -> Option<Option<bool>> {
    let mut read_only = None;
    let mut rest = words;
    while !rest.is_empty() {
        let used = match rest {
            ["READ", "ONLY", ..] => {
                read_only = Some(true);
                2
            }
            ["READ", "WRITE", ..] => {
                read_only = Some(false);
                2
            }
            ["ISOLATION", "LEVEL", "SERIALIZABLE", ..] => 3,
            ["ISOLATION", "LEVEL", "REPEATABLE", "READ", ..]
            | [
                "ISOLATION",
                "LEVEL",
                "READ",
                "COMMITTED" | "UNCOMMITTED",
                ..,
            ] => 4,
            ["NOT", "DEFERRABLE", ..] => 2,
            ["DEFERRABLE", ..] => 1,
            _ => return None,
        };
        rest = &rest[used..];
        rest = rest.strip_prefix(&[","]).unwrap_or(rest);
    }
    Some(read_only)
}

/// Parses an unquoted or double-quoted GUC parameter name (including `prefix.name`).
fn guc_name(tokens: &[Token<'_>]) -> Option<String> {
    let mut parts = Vec::new();
    for part in tokens.split(|t| t.text == ".") {
        let [token] = part else { return None };
        let name = identifier(*token)?;
        if name.is_empty() {
            return None;
        }
        parts.push(name);
    }
    Some(parts.join("."))
}

/// Lexes a session command, allowing a single unquoted duration literal (e.g. `500ms`, `2s`)
/// on `SET` statements that the strict SQL lexer rejects as a glued numeric literal.
fn lex_command(sql: &str) -> Option<Vec<Token<'_>>> {
    match lex(sql) {
        Ok(tokens) => Some(tokens),
        Err(err) => {
            let span = err.span?;
            let text = sql.get(span.start..span.end)?;
            milliseconds(text)?;
            let mut tokens = lex(&sql[..span.start]).ok()?;
            tokens.push(Token {
                kind: Kind::Number,
                text,
                span,
            });
            for mut token in lex(&sql[span.end..]).ok()? {
                token.span.start += span.end;
                token.span.end += span.end;
                tokens.push(token);
            }
            Some(tokens)
        }
    }
}

/// Splits an already-unquoted PostgreSQL GUC list (e.g. `'my-schema, 2026_q1, "a--b"'`)
/// without re-lexing its payload as SQL.
fn parse_guc_string_list(raw: &str) -> Option<Vec<(String, bool)>> {
    let mut rest = raw.trim();
    if rest.is_empty() {
        return Some(Vec::new());
    }
    let mut items = Vec::new();
    loop {
        rest = rest.trim_start();
        if rest.is_empty() {
            return None;
        }
        let (item, double_quoted, after) = if let Some(inner) = rest.strip_prefix('"') {
            let bytes = inner.as_bytes();
            let mut i = 0;
            let mut out = String::new();
            let mut closed = None;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                        out.push('"');
                        i += 2;
                        continue;
                    }
                    closed = Some(&inner[i + 1..]);
                    break;
                }
                let ch = inner[i..].chars().next()?;
                out.push(ch);
                i += ch.len_utf8();
            }
            let after = closed?;
            (out, true, after)
        } else {
            let end = rest.find(',').unwrap_or(rest.len());
            let token = rest[..end].trim_end();
            if token.is_empty() || token.contains('"') {
                return None;
            }
            (token.to_owned(), false, &rest[end..])
        };
        if item.trim().is_empty() {
            return None;
        }
        items.push((item, double_quoted));
        rest = after.trim_start();
        if rest.is_empty() {
            break;
        }
        rest = rest.strip_prefix(',')?;
    }
    Some(items)
}

/// List settings can themselves contain a quoted, comma-separated list.
fn parse_guc_list(raw: &str) -> Option<Vec<(String, bool)>> {
    let is_sql_string = |kind: Kind| {
        matches!(
            kind,
            Kind::String | Kind::EscapedString | Kind::NationalString
        )
    };
    let Ok(mut tokens) = lex(raw) else {
        return (!raw.contains('\'')).then(|| parse_guc_string_list(raw))?;
    };
    tokens.retain(|t| t.kind != Kind::Trivia);
    if let [literal] = tokens.as_slice()
        && is_sql_string(literal.kind)
    {
        return parse_guc_string_list(&literal.value());
    }
    if tokens.iter().any(|t| is_sql_string(t.kind)) {
        return tokens
            .split(|t| t.text == ",")
            .map(|item| {
                let [t] = item else { return None };
                let value = t.value();
                (!value.trim().is_empty()).then_some((value, t.kind == Kind::Identifier))
            })
            .collect();
    }
    parse_guc_string_list(raw)
}

fn format_search_path(schemas: &[String]) -> String {
    schemas
        .iter()
        .map(|schema| {
            let simple = !schema.is_empty()
                && schema
                    .bytes()
                    .next()
                    .is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
                && schema
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
            if simple {
                schema.clone()
            } else {
                format!("\"{}\"", schema.replace('"', "\"\""))
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Resolves the primary active schema from a `search_path` setting value.
pub(crate) fn primary_schema_from_search_path(search_path: &str, user: &str) -> String {
    let Some(items) = parse_guc_list(search_path) else {
        return search_path.trim().to_owned();
    };
    if items.is_empty() {
        return String::new();
    }
    for (idx, (item, double_quoted)) in items.iter().enumerate() {
        let candidate = if *double_quoted {
            item.clone()
        } else {
            item.trim().to_ascii_lowercase()
        };
        if candidate == "$user" {
            if idx + 1 < items.len() {
                continue;
            }
            return if user.is_empty() {
                "default".to_owned()
            } else {
                user.to_owned()
            };
        }
        return candidate;
    }
    "default".to_owned()
}

/// Parses `[SESSION | LOCAL] name { TO | = } value`, `TIME ZONE value` or `NAMES value`.
fn assignment(args: &[Token<'_>]) -> Option<Command> {
    let (local, args) = match args {
        [scope, rest @ ..] if scope.text.eq_ignore_ascii_case("local") => (true, rest),
        [scope, rest @ ..] if scope.text.eq_ignore_ascii_case("session") => (false, rest),
        _ => (false, args),
    };
    let (name, values) = match args {
        [time, zone, rest @ ..]
            if time.text.eq_ignore_ascii_case("time") && zone.text.eq_ignore_ascii_case("zone") =>
        {
            ("TimeZone".to_owned(), rest)
        }
        [names, rest @ ..] if names.text.eq_ignore_ascii_case("names") => {
            ("client_encoding".to_owned(), rest)
        }
        _ => {
            let sep = args
                .iter()
                .position(|t| t.text == "=" || t.text.eq_ignore_ascii_case("to"))?;
            let (key, tail) = args.split_at(sep);
            (guc_name(key)?, tail.split_first()?.1)
        }
    };
    if values.is_empty() || is_sandbox_setting_name(&name) {
        return None;
    }
    if name.eq_ignore_ascii_case(TRANSACTION_READ_ONLY) {
        let [value] = values else { return None };
        return Some(Command::SetTransaction {
            read_only: Some(switch(&value.value())?),
        });
    }
    let value = match values {
        [t] if t.text.eq_ignore_ascii_case("default") => None,
        [t] if matches!(
            t.kind,
            Kind::String | Kind::EscapedString | Kind::NationalString
        ) && !name.eq_ignore_ascii_case("DateStyle")
            && !name.eq_ignore_ascii_case("search_path") =>
        {
            Some(t.value())
        }
        _ => {
            let mut text = String::new();
            let mut end = None;
            for token in values {
                if end.is_some_and(|offset| offset != token.span.start) {
                    text.push(' ');
                }
                text.push_str(token.text);
                end = Some(token.span.end);
            }
            Some(text)
        }
    };
    Some(Command::Set { local, name, value })
}

pub(crate) struct Definition {
    pub name: &'static str,
    pub default: &'static str,
    pub description: &'static str,
    /// The client is told about changes to this setting.
    pub reported: bool,
}

const fn setting(
    name: &'static str,
    default: &'static str,
    reported: bool,
    description: &'static str,
) -> Definition {
    Definition {
        name,
        default,
        description,
        reported,
    }
}

pub(crate) const DEFINITIONS: &[Definition] = &[
    setting(
        "server_version",
        SERVER_VERSION,
        true,
        "Shows the PostgreSQL wire compatibility and GooseDB server version.",
    ),
    setting(
        "server_encoding",
        "UTF8",
        true,
        "Shows the server-side character set encoding.",
    ),
    setting(
        "client_encoding",
        "UTF8",
        true,
        "Sets the client's character set encoding.",
    ),
    setting(
        "standard_conforming_strings",
        "on",
        true,
        "Causes '...' strings to treat backslashes literally.",
    ),
    setting(
        "integer_datetimes",
        "on",
        true,
        "Shows whether datetimes use 64-bit integer representation.",
    ),
    setting(
        "DateStyle",
        "ISO, MDY",
        true,
        "Sets the display format for date and time values.",
    ),
    setting(
        "TimeZone",
        "UTC",
        true,
        "Sets the time zone for displaying and interpreting time stamps.",
    ),
    setting(
        "application_name",
        "",
        true,
        "Sets the application name to be reported in statistics and logs.",
    ),
    setting(
        "server_version_num",
        "150000",
        false,
        "Shows the server version as an integer.",
    ),
    setting(
        "transaction_isolation",
        "read committed",
        false,
        "Sets the current transaction's isolation level.",
    ),
    setting(
        "default_transaction_isolation",
        "read committed",
        false,
        "Sets the transaction isolation level of each new transaction.",
    ),
    setting(
        TRANSACTION_READ_ONLY,
        "off",
        false,
        "Sets the current transaction's read-only status.",
    ),
    setting(
        "default_transaction_read_only",
        "off",
        false,
        "Sets the default read-only status of new transactions.",
    ),
    setting(
        "max_recursion_depth",
        "10000",
        false,
        "Sets the maximum recursion depth for recursive CTE evaluation.",
    ),
    setting(
        "statement_timeout",
        "0",
        false,
        "Sets the maximum allowed duration of any statement.",
    ),
    setting(
        "bytea_output",
        "hex",
        false,
        "Sets the output format for bytea.",
    ),
    setting(
        "extra_float_digits",
        "1",
        false,
        "Sets the number of digits displayed for floating-point values.",
    ),
    setting(
        "search_path",
        "default",
        false,
        "Sets the schema search order for names that are not schema-qualified.",
    ),
    setting(
        "max_identifier_length",
        "63",
        false,
        "Shows the maximum identifier length.",
    ),
];

fn definition(name: &str) -> Option<&'static Definition> {
    DEFINITIONS
        .iter()
        .find(|d| d.name.eq_ignore_ascii_case(name))
}

/// Session settings. Values that would change how results are encoded are refused.
#[derive(Clone, Debug, Default)]
pub(crate) struct Settings {
    changed: Vec<(&'static str, String)>,
    pub read_only: bool,
    pub timeout_ms: Option<u64>,
    pub max_recursion_depth: Option<u64>,
}

impl Settings {
    pub fn explicit(&self, name: &str) -> Option<&str> {
        self.changed
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, value)| value.as_str())
    }

    pub fn clear_explicit(&mut self, name: &str) {
        self.changed.retain(|(n, _)| *n != name);
    }

    pub fn get(&self, name: &str) -> &str {
        self.explicit(name)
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
            &goose_session::context::SessionSandbox::default(),
        )
    }

    /// Changes a setting while enforcing a connection-level monotonic [`SessionSandbox`].
    pub fn set_with_sandbox(
        &mut self,
        name: &str,
        value: Option<&str>,
        sandbox: &goose_session::context::SessionSandbox,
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
                let Some(items) = parse_guc_list(value) else {
                    return invalid();
                };
                if items.is_empty() {
                    return invalid();
                }
                let mut format = None;
                let mut order = None;
                for (raw_part, _) in items {
                    for part in raw_part.split(',') {
                        let token = part.trim();
                        if token.is_empty() {
                            return invalid();
                        }
                        match token.to_ascii_lowercase().as_str() {
                            "iso" => {
                                if format.replace("ISO").is_some_and(|prev| prev != "ISO") {
                                    return invalid();
                                }
                            }
                            "postgres" | "sql" | "german" => return invalid(),
                            "mdy" | "us" | "noneuro" | "noneuropean" => {
                                if order.replace("MDY").is_some_and(|prev| prev != "MDY") {
                                    return invalid();
                                }
                            }
                            "dmy" | "euro" | "european" => {
                                if order.replace("DMY").is_some_and(|prev| prev != "DMY") {
                                    return invalid();
                                }
                            }
                            "ymd" => {
                                if order.replace("YMD").is_some_and(|prev| prev != "YMD") {
                                    return invalid();
                                }
                            }
                            _ => return invalid(),
                        }
                    }
                }
                let current_order = self
                    .get("DateStyle")
                    .split(',')
                    .nth(1)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("MDY");
                stored = format!(
                    "{}, {}",
                    format.unwrap_or("ISO"),
                    order.unwrap_or(current_order)
                );
            }
            "search_path" => {
                let Some(items) = parse_guc_list(value) else {
                    return invalid();
                };
                let normalized: Vec<String> = items
                    .into_iter()
                    .map(|(item, double_quoted)| {
                        if double_quoted {
                            item
                        } else {
                            item.trim().to_ascii_lowercase()
                        }
                    })
                    .collect();
                if normalized.iter().any(|s| s.is_empty() || s.contains('\0')) {
                    return invalid();
                }
                stored = format_search_path(&normalized);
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
        if !is_reset && (stored != definition.default || name == "search_path") {
            self.changed.push((name, stored));
        }
        Ok((definition.reported && changed).then_some(name))
    }

    /// Re-applies monotonic sandbox restrictions so `ROLLBACK`, `RESET ALL`, and `DISCARD ALL`
    /// can never relax connection-level sandbox bounds.
    pub fn clamp_to_sandbox(&mut self, sandbox: &goose_session::context::SessionSandbox) {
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
