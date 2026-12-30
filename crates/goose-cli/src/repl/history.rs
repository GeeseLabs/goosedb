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

//! File-backed history for an interactive session.

use std::collections::VecDeque;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::io::BufRead as _;
use std::io::BufReader;
use std::io::BufWriter;
use std::io::Seek as _;
use std::io::SeekFrom;
use std::io::Write as _;
use std::path::Path;
use std::path::PathBuf;

use crate::error::CliError;

const FILE_VERSION: &str = "#GOOSE_HISTORY_1";
const LEGACY_FILE_VERSION: &str = "#V2";

#[derive(Clone, Debug)]
pub struct ReplHistory {
    entries: VecDeque<String>,
    new_entries: usize,
    limit: usize,
}

impl Default for ReplHistory {
    fn default() -> Self {
        Self::with_limit(crate::repl::DEFAULT_HISTORY_SIZE)
    }
}

impl ReplHistory {
    pub fn with_limit(limit: usize) -> Self {
        Self {
            entries: VecDeque::new(),
            new_entries: 0,
            limit,
        }
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &String> + '_ {
        self.entries.iter()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn get(&self, index: usize) -> Option<&str> {
        self.entries.get(index).map(String::as_str)
    }

    pub fn add(&mut self, line: &str) -> bool {
        self.add_owned(line.to_owned())
    }

    fn add_owned(&mut self, line: String) -> bool {
        if self.limit == 0 || line.is_empty() || line.starts_with(char::is_whitespace) {
            return false;
        }
        if self.entries.back().is_some_and(|prev| prev == &line) {
            return false;
        }
        if self.entries.len() == self.limit {
            self.entries.pop_front();
        }
        self.entries.push_back(line);
        self.new_entries = self.new_entries.saturating_add(1).min(self.entries.len());
        true
    }

    pub fn set_max_len(&mut self, len: usize) {
        self.limit = len;
        while self.entries.len() > len {
            self.entries.pop_front();
        }
        self.new_entries = self.new_entries.min(self.entries.len());
    }

    pub fn clear(&mut self) {
        self.entries.clear();
        self.new_entries = 0;
    }
}

pub fn path(ctx: &goose_ir::GlobalContext) -> Option<PathBuf> {
    resolve_path(ctx, None)
}

/// Where history persists: `GOOSE_HISTORY`, then `configured`, then the home directory. Setting
/// `GOOSE_HISTORY` to `off`, `none`, `false` or `0` keeps it in memory only.
pub(crate) fn resolve_path(
    ctx: &goose_ir::GlobalContext,
    configured: Option<PathBuf>,
) -> Option<PathBuf> {
    let named = match crate::config::non_empty_env_in(ctx, "GOOSE_HISTORY") {
        Some(value)
            if ["off", "none", "false", "0"]
                .iter()
                .any(|off| value.trim().eq_ignore_ascii_case(off)) =>
        {
            return None;
        }
        Some(value) => Some(PathBuf::from(value)),
        None => configured,
    };
    let path = named.or_else(|| ctx.home_dir().map(|home| home.join(".goose_history")))?;
    ctx.absolute_path(path).ok()
}

fn is_connect_command(entry: &str) -> bool {
    entry
        .split_whitespace()
        .next()
        .map(|w| w.trim_end_matches(';'))
        .and_then(crate::repl::registry::lookup_command)
        .is_some_and(|spec| spec.id == crate::repl::registry::CommandId::Connect)
}

pub fn should_persist_history(entry: &str) -> bool {
    if entry.trim().is_empty()
        || entry.starts_with(char::is_whitespace)
        || is_connect_command(entry)
        || crate::workspace::is_declaration(entry)
    {
        return false;
    }
    safe_to_echo_sql(entry)
}

pub(crate) fn safe_to_echo_sql(entry: &str) -> bool {
    if is_connect_command(entry) || goose_io::redact_uri_in_text(entry) != entry {
        return false;
    }
    let upper = entry.to_ascii_uppercase();
    if [
        ".CONNECT",
        "--TOKEN",
        "PASSWORD",
        "ACCESS_KEY",
        "ACCOUNT_KEY",
        "SECRET_KEY",
        "KEY_ID",
        "CLIENT_SECRET",
        "SAS_TOKEN",
        "SESSION_TOKEN",
        "REFRESH_TOKEN",
        "API_KEY",
        "PRIVATE_KEY",
        "BEARER",
        "AUTHORIZATION",
        "X-AMZ-SIGNATURE",
        "X-AMZ-CREDENTIAL",
        "X-GOOG-SIGNATURE",
    ]
    .iter()
    .any(|word| upper.contains(word))
    {
        return false;
    }
    !contains_secret_ddl_or_literal(entry)
}

fn contains_secret_ddl_or_literal(entry: &str) -> bool {
    use crate::repl::syntax::Token;

    let tokens: Vec<(&str, Token)> = crate::repl::syntax::tokens(entry)
        .filter_map(|(start, end, token)| {
            let text = &entry[start..end];
            if token == Token::Comment || (token == Token::Other && text.trim().is_empty()) {
                None
            } else {
                Some((text, token))
            }
        })
        .collect();
    let mut ddl_prefix = false;
    for (idx, &(text, token)) in tokens.iter().enumerate() {
        match token {
            Token::Word if text.eq_ignore_ascii_case("SECRET") => {
                if ddl_prefix
                    || matches!(
                        tokens.get(idx + 1..idx + 4),
                        Some([(_, Token::Word), (_, Token::Word), ("{", _)])
                    )
                {
                    return true;
                }
                match (tokens.get(idx + 1), tokens.get(idx + 2)) {
                    (Some((_, Token::String | Token::OpenString)), _) => {
                        return true;
                    }
                    (Some((op, Token::Other)), _) if matches!(*op, "=" | "(") => {
                        return true;
                    }
                    (Some((_, Token::Word)), Some((op, Token::Other))) if *op == "(" => {
                        return true;
                    }
                    _ => {}
                }
            }
            Token::Word => {
                if ["CREATE", "REPLACE", "ALTER", "DROP"]
                    .iter()
                    .any(|kw| text.eq_ignore_ascii_case(kw))
                {
                    ddl_prefix = true;
                } else if ![
                    "OR",
                    "TEMP",
                    "TEMPORARY",
                    "PERSISTENT",
                    "IF",
                    "NOT",
                    "EXISTS",
                ]
                .iter()
                .any(|kw| text.eq_ignore_ascii_case(kw))
                {
                    ddl_prefix = false;
                }
            }
            Token::Other if text == ";" => ddl_prefix = false,
            _ => {}
        }
    }
    false
}

fn open_private() -> OpenOptions {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let mut opts = OpenOptions::new();
        opts.mode(0o600);
        opts
    }
    #[cfg(not(unix))]
    {
        OpenOptions::new()
    }
}

fn unescape_line(line: &str) -> String {
    if !line.contains('\\') {
        return line.to_owned();
    }
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            match chars.next() {
                Some('n') => out.push('\n'),
                Some('\\') => out.push('\\'),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => return line.to_owned(),
            }
        } else {
            out.push(ch);
        }
    }
    out
}

fn load_into(history: &mut ReplHistory, file: &File) -> io::Result<()> {
    let mut lines = BufReader::new(file).lines();
    let Some(first) = lines.next() else {
        return Ok(());
    };
    let header = first?;
    if header != FILE_VERSION && header != LEGACY_FILE_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Unsupported Goose history format",
        ));
    }
    for line in lines {
        let line = line?;
        if line.is_empty() {
            continue;
        }
        let decoded = unescape_line(&line);
        history.add_owned(decoded);
    }
    Ok(())
}

fn write_entries(file: &File, entries: impl Iterator<Item = impl AsRef<str>>) -> io::Result<()> {
    let mut writer = BufWriter::new(file);
    writer.write_all(FILE_VERSION.as_bytes())?;
    writer.write_all(b"\n")?;
    for entry in entries {
        for ch in entry.as_ref().chars() {
            match ch {
                '\\' => writer.write_all(br"\\")?,
                '\n' => writer.write_all(br"\n")?,
                other => {
                    let mut buf = [0u8; 4];
                    writer.write_all(other.encode_utf8(&mut buf).as_bytes())?;
                }
            }
        }
        writer.write_all(b"\n")?;
    }
    writer.flush()
}

pub fn load(history: &mut ReplHistory, path: &Path) -> io::Result<()> {
    let file = match OpenOptions::new().read(true).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    file.lock_shared()?;
    restrict_permissions(&file)?;
    load_into(history, &file)?;
    history.new_entries = 0;
    Ok(())
}

pub fn save(history: &mut ReplHistory, path: &Path) -> io::Result<()> {
    if history.is_empty() || history.new_entries == 0 {
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = open_private()
        .read(true)
        .write(true)
        .create(true)
        .open(path)?;
    file.lock()?;
    restrict_permissions(&file)?;
    file.seek(SeekFrom::Start(0))?;
    let mut merged = ReplHistory::with_limit(history.limit);
    load_into(&mut merged, &file)?;
    let first_new = history.entries.len().saturating_sub(history.new_entries);
    for entry in history.entries.iter().skip(first_new) {
        merged.add(entry);
    }
    file.set_len(0)?;
    file.seek(SeekFrom::Start(0))?;
    write_entries(&file, merged.entries.iter())?;
    history.new_entries = 0;
    Ok(())
}

pub fn clear(history: &mut ReplHistory, path: Option<&Path>) -> io::Result<()> {
    if let Some(path) = path {
        match OpenOptions::new().read(true).write(true).open(path) {
            Ok(mut file) => {
                file.lock()?;
                restrict_permissions(&file)?;
                let header = b"#GOOSE_HISTORY_1\n";
                file.set_len(0)?;
                file.seek(SeekFrom::Start(0))?;
                file.write_all(header)?;
                file.flush()?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    history.clear();
    Ok(())
}

#[cfg(unix)]
fn restrict_permissions(file: &File) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    if file.metadata()?.permissions().mode() & 0o777 != 0o600 {
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn restrict_permissions(_: &File) -> io::Result<()> {
    Ok(())
}

pub(crate) fn error(action: &str, error: io::Error) -> CliError {
    CliError::transport(format!("Could not {action} history: {error}"))
}
