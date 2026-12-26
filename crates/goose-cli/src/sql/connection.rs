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

//! Local and remote SQL REPL/workbench connection management and `.connect` parsing.

use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_dataframe::Database;

use super::local::LocalSql;
use crate::client;
use crate::config;
use crate::error::CliError;
use crate::platform::prepare_local_warehouse;
use crate::repl;

pub(super) enum Connection {
    Local { sql: Arc<LocalSql>, label: String },
    Remote(Box<client::RemoteCatalogCache>),
}

impl Connection {
    pub(super) fn local(sql: Arc<LocalSql>, warehouse: Option<&str>) -> Self {
        let redacted = warehouse
            .filter(|v| !matches!(*v, "" | ":memory:"))
            .map(goose_io::redact_uri)
            .unwrap_or_else(|| "memory".into());
        let name = std::path::Path::new(&redacted)
            .file_name()
            .and_then(|p| p.to_str())
            .unwrap_or(&redacted);
        Self::Local {
            sql,
            label: format!("local:{name}"),
        }
    }

    pub(super) fn remote(sql: client::Remote) -> Self {
        Self::Remote(Box::new(client::RemoteCatalogCache::new(
            sql,
            &tokio::runtime::Handle::current(),
        )))
    }

    pub(super) fn label(&self) -> String {
        let (label, db) = match self {
            Self::Local { sql, label } => {
                let active = sql.session.current_catalog().map(|cat| {
                    match sql.session.current_namespace() {
                        Some(ns) => format!("{cat}.{ns}"),
                        None => cat,
                    }
                });
                (
                    label.clone(),
                    active.or_else(|| sql.session.workspace().defaults.catalog),
                )
            }
            Self::Remote(cache) => (
                format!("remote:{}", cache.remote.label()),
                cache.remote.active_catalog_display(),
            ),
        };
        format!("{label}/{}", db.as_deref().unwrap_or("default"))
            .chars()
            .filter(|c| !c.is_control())
            .collect()
    }

    pub(super) fn catalog(&self) -> repl::CatalogSnapshot {
        match self {
            Self::Local { sql, .. } => sql.catalog_snapshot(),
            Self::Remote(cache) => cache.snapshot(),
        }
    }

    fn open(args: &str, interrupt: &mut repl::Interrupt) -> exn::Result<Self, CliError> {
        let words = connection_words(args)?;
        let (target, flags) = words
            .split_first()
            .ok_or_else(|| CliError::invalid_arg(".connect requires a target"))?;
        let token = match flags {
            [] => None,
            [flag, value] if flag == "--token" => Some(value.clone()),
            [flag, value] if flag == "--token-file" => {
                Some(config::read_token(&repl::expand_path(value))?)
            }
            _ => exn::bail!(CliError::invalid_arg(
                "Expected .connect <target> [--token <token> | --token-file <path>]"
            )),
        };
        if let Some(resolved) = crate::config::client::resolve_remote_target(
            target,
            token.clone(),
            &crate::cli::ConfigFiles::default(),
        )? {
            let remote = client::Remote::from_target(&resolved)?;
            tokio::runtime::Handle::current().block_on(async {
                tokio::select! {
                    result = remote.check_connection() => result,
                    received = interrupt.recv() => { received?; Err(CliError::interrupted().into()) }
                }
            })?;
            return Ok(Self::remote(remote));
        }
        if token.is_some()
            || (target.contains("://") && !goose_sample::is_sample_uri(target))
            || target.is_empty()
        {
            exn::bail!(CliError::invalid_arg(
                "Expected a local path, local, :memory:, http(s)://URL, flock://<name>, or [connection.<name>]"
            ));
        }
        let target_raw = if target.eq_ignore_ascii_case("local") {
            ":memory:"
        } else {
            target.as_str()
        };
        let path = repl::expand_path(target_raw);
        let target = path
            .to_str()
            .ok_or_else(|| CliError::invalid_arg("Expected a UTF-8 database path"))?;
        if target != ":memory:" {
            prepare_local_warehouse(Some(target), true)?;
        }
        let db = Database::open(target, Default::default()).map_err(CliError::from_dataframe)?;
        Ok(Self::local(LocalSql::new(&db)?, Some(target)))
    }

    pub(super) fn execute(
        &mut self,
        text: &str,
        mode: &repl::ReplSettings,
        out: &mut dyn Write,
        interrupt: &mut repl::Interrupt,
    ) -> exn::Result<Option<f64>, CliError> {
        if let Some((_, args)) = text
            .trim()
            .trim_end_matches(';')
            .split_once(char::is_whitespace)
            .filter(|(word, _)| word.eq_ignore_ascii_case(".connect"))
        {
            *self = Self::open(args, interrupt)?;
            return Ok(None);
        }
        if text
            .trim()
            .trim_end_matches(';')
            .eq_ignore_ascii_case(".connect")
        {
            exn::bail!(CliError::invalid_arg(".connect requires a target"));
        }
        match self {
            Self::Local { sql, .. } => {
                if sql.edit_workspace(text, out)? {
                    return Ok(None);
                }
                if let Some((mut remote, remote_sql)) = sql.remote(text)? {
                    let elapsed = tokio::runtime::Handle::current()
                        .block_on(remote.query_timed(&remote_sql, mode, out, Some(interrupt)))?;
                    sql.invalidate_catalog();
                    return Ok(elapsed);
                }
                let result = sql.execute_interruptible(text, mode, interrupt)?;
                mode.render
                    .render_and_export(&result, text, mode.profile, Some((out, mode.explain)))
                    .map_err(repl::output_error)?;
                Ok(Some(result.wall_ms))
            }
            Self::Remote(catalog) => {
                let sql = &mut catalog.remote;
                let result = tokio::runtime::Handle::current().block_on(sql.query_timed(
                    text,
                    mode,
                    out,
                    Some(interrupt),
                ))?;
                if result.is_none()
                    || repl::first_sql_word(text).is_some_and(|w| {
                        ["CREATE", "DROP", "ALTER", "CALL"]
                            .iter()
                            .any(|verb| w.eq_ignore_ascii_case(verb))
                    })
                {
                    catalog.reset();
                }
                Ok(result)
            }
        }
    }
}

pub(crate) fn connection_words(input: &str) -> exn::Result<Vec<String>, CliError> {
    let mut words = Vec::new();
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch.is_whitespace() {
            continue;
        }
        let mut word = String::new();
        if matches!(ch, '\'' | '"') {
            loop {
                match chars.next() {
                    Some(c) if c == ch => break,
                    Some(c) => word.push(c),
                    None => exn::bail!(CliError::invalid_arg("Unclosed quoted argument")),
                }
            }
            if chars.peek().is_some_and(|c| !c.is_whitespace()) {
                exn::bail!(CliError::invalid_arg(
                    "Expected whitespace after quoted argument"
                ));
            }
        } else {
            word.push(ch);
            while let Some(c) = chars.next_if(|c| !c.is_whitespace()) {
                word.push(c);
            }
        }
        words.push(word);
    }
    Ok(words)
}

pub(super) fn connection_catalog_names(connection: &Connection) -> Vec<String> {
    let workspace = match connection {
        Connection::Local { sql, .. } => sql.session.workspace(),
        Connection::Remote(cache) => cache.remote.workspace().clone(),
    };
    let mut names = workspace.catalogs.keys().cloned().collect::<Vec<_>>();
    if !workspace.catalogs.contains_key("sample") {
        names.push("sample".to_owned());
    }
    names
}

pub(super) fn open_connection_cancellable(
    args: &str,
    cancel: &AtomicBool,
) -> exn::Result<Connection, CliError> {
    let words = connection_words(args)?;
    let (target, flags) = words
        .split_first()
        .ok_or_else(|| CliError::invalid_arg(".connect requires a target"))?;
    let token = match flags {
        [] => None,
        [flag, value] if flag == "--token" => Some(value.clone()),
        [flag, value] if flag == "--token-file" => {
            Some(config::read_token(&repl::expand_path(value))?)
        }
        _ => exn::bail!(CliError::invalid_arg(
            "Expected .connect <target> [--token <token> | --token-file <path>]"
        )),
    };
    if cancel.load(Ordering::Acquire) {
        exn::bail!(CliError::interrupted());
    }
    if let Some(resolved) = crate::config::client::resolve_remote_target(
        target,
        token.clone(),
        &crate::cli::ConfigFiles::default(),
    )? {
        let remote = client::Remote::from_target(&resolved)?;
        tokio::runtime::Handle::current().block_on(remote.check_connection())?;
        return Ok(Connection::remote(remote));
    }
    if token.is_some()
        || (target.contains("://") && !goose_sample::is_sample_uri(target))
        || target.is_empty()
    {
        exn::bail!(CliError::invalid_arg(
            "Expected a local path, local, :memory:, http(s)://URL, flock://<name>, or [connection.<name>]"
        ));
    }
    let target_raw = if target.eq_ignore_ascii_case("local") {
        ":memory:"
    } else {
        target.as_str()
    };
    let path = repl::expand_path(target_raw);
    let target = path
        .to_str()
        .ok_or_else(|| CliError::invalid_arg("Expected a UTF-8 database path"))?;
    if target != ":memory:" {
        prepare_local_warehouse(Some(target), true)?;
    }
    let db = Database::open(target, Default::default()).map_err(CliError::from_dataframe)?;
    Ok(Connection::local(LocalSql::new(&db)?, Some(target)))
}
