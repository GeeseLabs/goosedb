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

use rustyline::ColorMode;
use rustyline::Config;
use rustyline::history::History;
use rustyline::history::MemHistory;
use rustyline::history::SearchDirection;
use rustyline::history::SearchResult;

use crate::error::CliError;

const FILE_VERSION: &str = "#GOOSE_HISTORY_1";

#[derive(Default)]
pub struct ReplHistory {
    mem: MemHistory,
    new_entries: usize,
    limit: usize,
}

impl ReplHistory {
    pub fn with_config(config: &Config) -> Self {
        Self {
            mem: MemHistory::with_config(config),
            new_entries: 0,
            limit: config.max_history_size(),
        }
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &String> + '_ {
        (&self.mem).into_iter()
    }
}

impl History for ReplHistory {
    fn get(
        &self,
        index: usize,
        dir: SearchDirection,
    ) -> rustyline::Result<Option<SearchResult<'_>>> {
        self.mem.get(index, dir)
    }

    fn add(&mut self, line: &str) -> rustyline::Result<bool> {
        if self.mem.add(line)? {
            self.new_entries = self.new_entries.saturating_add(1).min(self.len());
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn add_owned(&mut self, line: String) -> rustyline::Result<bool> {
        if self.mem.add_owned(line)? {
            self.new_entries = self.new_entries.saturating_add(1).min(self.len());
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn len(&self) -> usize {
        self.mem.len()
    }

    fn is_empty(&self) -> bool {
        self.mem.is_empty()
    }

    fn set_max_len(&mut self, len: usize) -> rustyline::Result<()> {
        self.mem.set_max_len(len)?;
        self.limit = len;
        self.new_entries = self.new_entries.min(self.len());
        Ok(())
    }

    fn ignore_dups(&mut self, yes: bool) -> rustyline::Result<()> {
        self.mem.ignore_dups(yes)
    }

    fn ignore_space(&mut self, yes: bool) {
        self.mem.ignore_space(yes);
    }

    fn save(&mut self, path: &Path) -> rustyline::Result<()> {
        save(self, path)
    }

    fn append(&mut self, path: &Path) -> rustyline::Result<()> {
        save(self, path)
    }

    fn load(&mut self, path: &Path) -> rustyline::Result<()> {
        load(self, path)
    }

    fn clear(&mut self) -> rustyline::Result<()> {
        self.new_entries = 0;
        self.mem.clear()
    }

    fn search(
        &self,
        term: &str,
        start: usize,
        dir: SearchDirection,
    ) -> rustyline::Result<Option<SearchResult<'_>>> {
        self.mem.search(term, start, dir)
    }

    fn starts_with(
        &self,
        term: &str,
        start: usize,
        dir: SearchDirection,
    ) -> rustyline::Result<Option<SearchResult<'_>>> {
        self.mem.starts_with(term, start, dir)
    }
}

pub fn config(color: bool, limit: usize) -> rustyline::Result<Config> {
    Ok(Config::builder()
        .max_history_size(limit)?
        .history_ignore_dups(true)?
        .history_ignore_space(true)
        .auto_add_history(false)
        .completion_type(rustyline::CompletionType::List)
        .completion_show_all_if_ambiguous(true)
        .completion_prompt_limit(50)
        .bell_style(rustyline::config::BellStyle::None)
        .color_mode(if color {
            ColorMode::Enabled
        } else {
            ColorMode::Disabled
        })
        .build())
}

pub fn path() -> Option<PathBuf> {
    let global = goose_ir::GlobalContext::current();
    let path = crate::config::non_empty_env("GOOSE_HISTORY")
        .map(PathBuf::from)
        .or_else(|| global.home_dir().map(|home| home.join(".goose_history")))?;
    std::path::absolute(path).ok()
}

pub fn should_persist_history(entry: &str) -> bool {
    if entry.trim().is_empty()
        || entry.starts_with(char::is_whitespace)
        || entry
            .split_whitespace()
            .next()
            .is_some_and(|w| w.eq_ignore_ascii_case(".connect"))
        || crate::workspace::is_declaration(entry)
    {
        return false;
    }
    safe_to_echo_sql(entry)
}

pub(crate) fn safe_to_echo_sql(entry: &str) -> bool {
    if goose_io::redact_uri_in_text(entry) != entry {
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
    contains_secret_ddl_or_literal(entry)
}

fn contains_secret_ddl_or_literal(entry: &str) -> bool {
    let tokens: Vec<(&str, super::helper::Token)> = super::helper::tokens(entry)
        .filter_map(|(start, end, token)| {
            let text = &entry[start..end];
            if token == super::helper::Token::Comment
                || (token == super::helper::Token::Other && text.trim().is_empty())
            {
                None
            } else {
                Some((text, token))
            }
        })
        .collect();
    let mut ddl_prefix = false;
    for (idx, &(text, token)) in tokens.iter().enumerate() {
        match token {
            super::helper::Token::Word if text.eq_ignore_ascii_case("SECRET") => {
                if ddl_prefix
                    || matches!(
                        tokens.get(idx + 1..idx + 4),
                        Some([
                            (_, super::helper::Token::Word),
                            (_, super::helper::Token::Word),
                            ("{", _)
                        ])
                    )
                {
                    return false;
                }
                match (tokens.get(idx + 1), tokens.get(idx + 2)) {
                    (
                        Some((_, super::helper::Token::String | super::helper::Token::OpenString)),
                        _,
                    ) => {
                        return false;
                    }
                    (Some((op, super::helper::Token::Other)), _) if matches!(*op, "=" | "(") => {
                        return false;
                    }
                    (
                        Some((_, super::helper::Token::Word)),
                        Some((op, super::helper::Token::Other)),
                    ) if *op == "(" => {
                        return false;
                    }
                    _ => {}
                }
            }
            super::helper::Token::Word => {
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
            super::helper::Token::Other if text == ";" => ddl_prefix = false,
            _ => {}
        }
    }
    true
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

fn load_into(mem: &mut MemHistory, file: &File) -> rustyline::Result<()> {
    let mut lines = BufReader::new(file).lines();
    let Some(first) = lines.next() else {
        return Ok(());
    };
    if first? != FILE_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Unsupported Goose history format",
        )
        .into());
    }
    for line in lines {
        let line = line?;
        if line.is_empty() {
            continue;
        }
        let decoded = unescape_line(&line);
        mem.add_owned(decoded)?;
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

pub fn load(history: &mut ReplHistory, path: &Path) -> rustyline::Result<()> {
    let file = match OpenOptions::new().read(true).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    file.lock_shared()?;
    restrict_permissions(&file)?;
    load_into(&mut history.mem, &file)?;
    history.new_entries = 0;
    Ok(())
}

pub fn save(history: &mut ReplHistory, path: &Path) -> rustyline::Result<()> {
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
    let mut merged = MemHistory::with_config(&config(false, history.limit)?);
    load_into(&mut merged, &file)?;
    let first_new = history.mem.len().saturating_sub(history.new_entries);
    for entry in (&history.mem).into_iter().skip(first_new) {
        merged.add(entry)?;
    }
    file.set_len(0)?;
    file.seek(SeekFrom::Start(0))?;
    write_entries(&file, (&merged).into_iter())?;
    history.new_entries = 0;
    Ok(())
}

pub fn clear(history: &mut ReplHistory, path: Option<&Path>) -> rustyline::Result<()> {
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
            Err(error) => return Err(error.into()),
        }
    }
    history.clear()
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

pub(super) fn error(action: &str, error: rustyline::error::ReadlineError) -> CliError {
    CliError::transport(format!("Could not {action} history: {error}"))
}
