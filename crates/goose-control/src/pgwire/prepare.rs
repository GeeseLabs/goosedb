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

//! Prepared statement resolution, parameter type inference, statement access classification,
//! and completion tag generation for the PostgreSQL wire gateway.

use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::sync::Arc;

use serde_json::Value;
use serde_json::json;

use crate::ControlError;
use crate::JobRecord;
use crate::JobRequest;
use crate::http_protocol::spawn_checked;
use crate::pgwire::ActiveCommand;
use crate::pgwire::commands::Command;
use crate::pgwire::protocol::Fault;
use crate::pgwire::protocol::Formats;
use crate::pgwire::protocol::Message;
use crate::pgwire::protocol::PgError;
use crate::pgwire::session::MAX_PREPARED;
use crate::pgwire::session::Portal;
use crate::pgwire::session::Prepared;
use crate::pgwire::session::Session;
use crate::pgwire::session::Statement;
use crate::pgwire::types;
use crate::pgwire::types::Column;

/// Prepared statement and portal storage one session may keep.
const MAX_RETAINED_BYTES: usize = 32 << 20;

impl Prepared {
    fn retained_bytes(&self, name: &str) -> usize {
        name.len()
            + self.sql.len()
            + (self.declared.capacity() + self.parameters.capacity()) * size_of::<u32>()
    }
}

fn parameter_bytes(value: &Value) -> usize {
    size_of::<Value>()
        + match value {
            Value::String(text) => text.capacity(),
            Value::Object(map) => map
                .iter()
                .map(|(key, value)| size_of::<String>() + key.capacity() + parameter_bytes(value))
                .sum(),
            Value::Array(items) => items.iter().map(parameter_bytes).sum(),
            _ => 0,
        }
}

impl Session<'_> {
    fn check_capacity(&self, entries: usize, bytes: usize) -> Result<(), PgError> {
        let statements = self
            .statements
            .iter()
            .map(|(name, s)| s.retained_bytes(name));
        let portals = self
            .portals
            .iter()
            .map(|(name, p)| p.prepared.retained_bytes(name) + p.value_bytes);
        if entries >= MAX_PREPARED
            || statements.chain(portals).sum::<usize>() + bytes > MAX_RETAINED_BYTES
        {
            return Err(PgError::new(
                "53400",
                "Too many open prepared statements or portals; close some of them",
            ));
        }
        Ok(())
    }

    pub(crate) fn parse(&mut self, mut message: Message) -> Result<(), Fault> {
        let (name, sql) = (message.text()?, message.text()?);
        let count = message.count()?;
        let mut declared = Vec::with_capacity(count);
        for _ in 0..count {
            declared.push(message.int32()? as u32);
        }
        if name.is_empty() {
            self.statements.remove("");
        } else if self.statements.contains_key(&name) {
            return Err(PgError::new("42P05", "The prepared statement already exists").into());
        }
        let ranges = goose_sql::split_sql_statement_ranges(&sql);
        let statement = match ranges.as_slice() {
            [] => Statement::Empty,
            [_] => Command::parse(&sql).map_or(Statement::Query, Statement::Session),
            _ => {
                return Err(PgError::new(
                    "42601",
                    "A prepared statement must contain a single command",
                )
                .into());
            }
        };
        if !matches!(statement, Statement::Empty) {
            let command = match &statement {
                Statement::Session(command) => Some(command),
                _ => None,
            };
            self.check_transaction(command)?;
            let used = goose_sql::max_positional_parameter(&sql)
                .map_err(|e| Fault::from(ControlError::from_sql(e)).locate(&sql, 0))?;
            if used > usize::from(u16::MAX) {
                return Err(PgError::new("54023", "Too many parameters").into());
            }
            declared.resize(used.max(declared.len()), 0);
        }
        let prepared = Prepared {
            statement,
            sql: sql.into(),
            parameters: declared.clone(),
            declared,
            described: None,
            announced: false,
        };
        self.check_capacity(self.statements.len(), prepared.retained_bytes(&name))?;
        self.statements.insert(name, prepared);
        self.wire.send(b'1', |_| {});
        Ok(())
    }

    pub(crate) async fn bind(&mut self, mut message: Message) -> Result<(), Fault> {
        let _ = self.plane().await?;
        let (portal, name) = (message.text()?, message.text()?);
        let mut prepared = self
            .statements
            .get(&name)
            .cloned()
            .ok_or_else(unknown_statement)?;
        if portal.is_empty() {
            self.portals.remove("");
        } else if self.portals.contains_key(&portal) {
            return Err(PgError::new("42P03", "The portal already exists").into());
        }
        let formats = Formats::read(&mut message)?;
        let count = message.count()?;
        if count != prepared.parameters.len() || !formats.accepts(count) {
            return Err(PgError::protocol(format!(
                "The statement takes {} parameters but {count} were bound",
                prepared.parameters.len()
            ))
            .into());
        }
        if prepared.parameters.contains(&0) {
            self.resolve(&mut prepared).await?;
            self.statements.insert(name, prepared.clone());
        }
        let row_counts = goose_sql::row_count_parameters(&prepared.sql);
        let mut values = BTreeMap::new();
        let mut value_bytes = 0;
        for i in 0..count {
            let raw = message.value()?;
            let binary = formats.binary(i);
            let mut oid = prepared.parameters[i];
            if prepared.declared[i] == 0 && !prepared.announced && !binary {
                let refined = types::refine_inferred(oid, raw.as_deref());
                if refined != oid {
                    oid = refined;
                    prepared.parameters[i] = refined;
                    prepared.described = None;
                }
            }
            let mut value = types::decode_parameter(oid, binary, raw.as_deref())?;
            if row_counts.contains(&(i + 1))
                && (prepared.declared[i] == 0
                    || matches!(oid, types::INT2 | types::INT4 | types::INT8))
            {
                value = types::row_count(value);
            }
            let key = (i + 1).to_string();
            let payload = parameter_bytes(&value).max(raw.as_ref().map_or(0, |v| v.len()));
            value_bytes += size_of::<String>() + key.capacity() + payload;
            values.insert(key, value);
        }
        crate::jobs::bind_params("", &values).map_err(|e| PgError::from(&*e).with_code("22P02"))?;
        self.check_capacity(
            self.portals.len(),
            prepared.retained_bytes(&portal) + value_bytes,
        )?;
        let formats = Formats::read(&mut message)?;
        self.portals.insert(
            portal,
            Portal {
                prepared,
                values,
                value_bytes,
                formats,
                results: None,
            },
        );
        self.wire.send(b'2', |_| {});
        Ok(())
    }

    pub(crate) async fn describe(&mut self, mut message: Message) -> Result<(), Fault> {
        let (target, name) = (message.byte()?, message.text()?);
        let (columns, formats) = match target {
            b'S' => {
                let mut prepared = self
                    .statements
                    .get(&name)
                    .cloned()
                    .ok_or_else(unknown_statement)?;
                self.resolve(&mut prepared).await?;
                prepared.announced = true;
                let types = prepared.parameters.clone();
                let columns = prepared.described.clone();
                self.statements.insert(name, prepared);
                self.wire.send(b't', |out| {
                    out.extend_from_slice(&(types.len() as u16).to_be_bytes());
                    for oid in types {
                        out.extend_from_slice(&oid.to_be_bytes());
                    }
                });
                (columns, Formats::default())
            }
            b'P' => {
                let mut portal = self.portals.remove(&name).ok_or_else(unknown_portal)?;
                self.resolve(&mut portal.prepared).await?;
                let columns = portal.prepared.described.clone();
                let formats = portal.formats.clone();
                self.portals.insert(name, portal);
                (columns, formats)
            }
            _ => return Err(PgError::protocol("Invalid Describe target").into()),
        };
        match columns {
            Some(columns) if !columns.is_empty() => {
                check_formats(&formats, columns.len())?;
                self.wire.row_description(&columns, &formats);
            }
            _ => self.wire.send(b'n', |_| {}),
        }
        Ok(())
    }

    /// Resolves open parameter types and the result columns without running the statement.
    async fn resolve(&mut self, prepared: &mut Prepared) -> Result<(), Fault> {
        if prepared.described.is_some() {
            return Ok(());
        }
        if !matches!(prepared.statement, Statement::Query) {
            let columns = match &prepared.statement {
                Statement::Session(command) => {
                    command.columns().into_iter().map(Column::text).collect()
                }
                _ => Vec::new(),
            };
            prepared.described = Some(Arc::new(columns));
            return Ok(());
        }
        self.check_transaction(None)?;
        let active = self.registration.begin();
        let row_counts = goose_sql::row_count_parameters(&prepared.sql);
        if prepared.parameters.contains(&0) {
            self.infer_parameters(&active, &prepared.sql, &mut prepared.parameters)
                .await?;
        }
        // Bare NULLs bind anywhere, so each open type is found independently of the others.
        let mut values = BTreeMap::new();
        for (i, oid) in prepared.parameters.iter_mut().enumerate() {
            let value = if row_counts.contains(&(i + 1)) && *oid == 0 {
                *oid = types::INT8;
                json!(1)
            } else if row_counts.contains(&(i + 1))
                && matches!(*oid, types::INT2 | types::INT4 | types::INT8)
            {
                json!(1)
            } else if *oid == 0 {
                Value::Null
            } else {
                types::placeholder(*oid)?
            };
            values.insert((i + 1).to_string(), value);
        }
        for i in 0..prepared.parameters.len() {
            if prepared.parameters[i] != 0 {
                continue;
            }
            for oid in types::INFERRED {
                values.insert((i + 1).to_string(), types::placeholder(oid)?);
                match self.preview(&active, &prepared.sql, values.clone()).await {
                    Ok(_) => {
                        prepared.parameters[i] = oid;
                        break;
                    }
                    Err(Fault::Error(err)) if err.is_typing() => {}
                    Err(fault) => return Err(fault.locate(&prepared.sql, 0)),
                }
            }
            if prepared.parameters[i] == 0 {
                // Report the failure below with the type that was tried first.
                let [first, ..] = types::INFERRED;
                prepared.parameters[i] = first;
                values.insert((i + 1).to_string(), types::placeholder(first)?);
            }
        }
        let mut columns = self
            .preview(&active, &prepared.sql, values)
            .await
            .map_err(|fault| fault.locate(&prepared.sql, 0))?;
        if !prepared.parameters.is_empty() {
            // The precision of a decimal can depend on the values bound later.
            for column in &mut columns {
                column.modifier = -1;
            }
        }
        prepared.described = Some(Arc::new(columns));
        Ok(())
    }

    /// Prefer explicit casts and unambiguous column types over trial binding. A typed
    /// text NULL can be cast to almost anything, even when a binary value cannot.
    async fn infer_parameters(
        &mut self,
        active: &ActiveCommand,
        sql: &str,
        parameters: &mut [u32],
    ) -> Result<(), Fault> {
        // NUL cannot occur in a wire SQL string. Mark only lexer-recognized parameters
        // so quoted text and comments cannot supply spurious type hints.
        let marked =
            goose_sql::bind_positional_literals(sql, |index| Ok(format!("\0{}\0", index - 1)))
                .map_err(ControlError::from_sql)?;
        let parts: Vec<_> = marked.split('\0').collect();
        let uses = || {
            parts.windows(3).step_by(2).map(|p| {
                let i = p[1].parse::<usize>().expect("marked parameter index");
                (i, p[0], p[2])
            })
        };
        for (i, before, after) in uses() {
            if parameters[i] == 0
                && let Some(oid) = cast_hint(before, after)
            {
                parameters[i] = oid;
            }
        }
        if !parameters.contains(&0) {
            return Ok(());
        }
        let Ok(sources) = goose_sql::statement_sources(sql) else {
            return Ok(());
        };
        let [goose_sql::StatementSource::Table(path)] = sources.sources.as_slice() else {
            return Ok(());
        };
        let table = path
            .iter()
            .map(|s| format!("\"{}\"", s.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(".");
        let schema = format!("SELECT * FROM {table}");
        let columns = match self.preview(active, &schema, BTreeMap::new()).await {
            Ok(columns) => columns,
            // A write-only principal may still be able to prepare the original statement.
            Err(Fault::Error(_)) => return Ok(()),
            Err(fault) => return Err(fault),
        };
        if goose_sql::strip_leading_sql_comments(sql)
            .split_whitespace()
            .next()
            .is_some_and(|s| s.eq_ignore_ascii_case("insert"))
        {
            insert_hints(&marked, &columns, parameters);
        } else {
            for (i, before, after) in uses() {
                if parameters[i] == 0
                    && let Some(name) = comparison_column(before, after)
                    && let Some(oid) = column_oid(&columns, name)
                {
                    parameters[i] = oid;
                }
            }
        }
        Ok(())
    }

    /// Plans a statement and returns its result columns.
    async fn preview(
        &mut self,
        active: &ActiveCommand,
        sql: &str,
        params: BTreeMap<String, Value>,
    ) -> Result<Vec<Column>, Fault> {
        let plane = self.plane().await?;
        let mut refusal = self.write_refusal(&plane);
        let request = self.request(refusal.as_ref(), sql, params);
        let global = Arc::clone(&plane.global);
        let planned = spawn_checked(&global, "Query planning failed", move || {
            let access = Access::classify(&request)?;
            if request.read_only && access.is_write() {
                return Ok(None);
            }
            let preview = plane.jobs.dry_run(&plane, request)?;
            Ok(Some(match access {
                Access::Read => types::columns(&preview.schema),
                Access::WriteReturningRows if !preview.schema.fields.is_empty() => {
                    types::columns(&preview.schema)
                }
                Access::Write | Access::WriteReturningRows => Vec::new(),
            }))
        });
        let planned = tokio::select! {
            res = planned => res?,
            () = self.wire.disconnected() => {
                return Err(Fault::Io(ErrorKind::ConnectionAborted.into()));
            }
        };
        if active.cancelled() {
            return Err(PgError::cancelled().into());
        }
        planned.ok_or_else(|| refusal.take().unwrap_or_else(PgError::cancelled).into())
    }
}

pub(crate) fn check_formats(formats: &Formats, columns: usize) -> Result<(), PgError> {
    if formats.accepts(columns) {
        Ok(())
    } else {
        Err(PgError::protocol(format!(
            "Expected 0, 1 or {columns} result format codes"
        )))
    }
}

pub(crate) fn unknown_statement() -> PgError {
    PgError::new("26000", "The prepared statement does not exist")
}

pub(crate) fn unknown_portal() -> PgError {
    PgError::new("34000", "The portal does not exist")
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
    Read,
    Write,
    WriteReturningRows,
}

impl Access {
    pub(crate) fn is_write(self) -> bool {
        !matches!(self, Self::Read)
    }

    /// Invalid SQL counts as a read, and the job then reports the error.
    pub(crate) fn classify(request: &JobRequest) -> exn::Result<Self, ControlError> {
        let sql = crate::jobs::bind_params(&request.sql, &request.params)?;
        let write = goose_sql::validate_read_only_sql(&sql).is_err()
            && goose_sql::validate_sql_syntax(&sql).is_ok();
        Ok(if !write {
            Self::Read
        } else if goose_sql::sql_write_returns_rows(&sql) {
            Self::WriteReturningRows
        } else {
            Self::Write
        })
    }
}

/// The completion tag of a statement that changes data.
pub(crate) fn write_tag(sql: &str, job: &JobRecord) -> String {
    let rows = job.sink_summary.as_ref().map_or(0, |s| s.rows_written);
    let mut words = goose_sql::strip_leading_sql_comments(sql)
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .filter(|word| !word.is_empty())
        .map(str::to_ascii_uppercase);
    let verb = words.next().unwrap_or_default();
    match verb.as_str() {
        "INSERT" => format!("INSERT 0 {rows}"),
        "COPY" | "UPDATE" | "DELETE" | "MERGE" => format!("{verb} {rows}"),
        "CREATE" | "DROP" | "ALTER" => {
            let object = words
                .find(|word| !matches!(word.as_str(), "OR" | "REPLACE" | "TEMP" | "TEMPORARY"))
                .unwrap_or_default();
            format!("{verb} {object}")
        }
        _ => verb,
    }
}

fn column_oid(columns: &[Column], name: &str) -> Option<u32> {
    let name = name.trim().trim_matches('"');
    columns
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(name))
        .map(|c| c.oid)
}

fn comparison_column<'a>(before: &'a str, after: &'a str) -> Option<&'a str> {
    let op = ['=', '<', '>', '!'];
    let boundary = |c: char| c.is_whitespace() || matches!(c, ',' | '(' | ')' | ';');
    let before = before.trim_end();
    let after = after.trim_start();
    let column = if before.ends_with(op) {
        before
            .trim_end_matches(op)
            .trim_end()
            .rsplit(boundary)
            .next()?
    } else if after.starts_with(op) {
        after
            .trim_start_matches(op)
            .trim_start()
            .split(boundary)
            .next()?
    } else {
        return None;
    };
    column.rsplit('.').next()
}

/// Match direct VALUES fields by position while respecting quotes, comments and nested parens.
fn insert_hints(marked: &str, columns: &[Column], parameters: &mut [u32]) {
    let Some((head, rows)) = split_top_level_values(marked) else {
        return;
    };
    let head_lists = parenthesized_lists(head);
    let targets: Vec<_> = match head_lists.as_slice() {
        [names, ..] => names.iter().map(|name| column_oid(columns, name)).collect(),
        [] => columns.iter().map(|c| Some(c.oid)).collect(),
    };
    for fields in parenthesized_lists(rows) {
        if fields.len() != targets.len() {
            continue;
        }
        for (field, target) in fields.into_iter().zip(&targets) {
            if let Some(index) = field
                .trim()
                .strip_prefix('\0')
                .and_then(|s| s.strip_suffix('\0'))
                && let Ok(i) = index.parse::<usize>()
                && parameters[i] == 0
                && let Some(oid) = target
            {
                parameters[i] = *oid;
            }
        }
    }
}

fn skip_quoted_or_comment(bytes: &[u8], mut i: usize) -> Option<usize> {
    match bytes.get(i)? {
        q @ (b'\'' | b'"' | b'`') => {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == *q {
                    i += 1;
                    if bytes.get(i) == Some(q) {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            Some(i)
        }
        b'-' if bytes.get(i + 1) == Some(&b'-') => {
            i += 2;
            while i < bytes.len() && !matches!(bytes[i], b'\n' | b'\r') {
                i += 1;
            }
            Some(i)
        }
        b'/' if bytes.get(i + 1) == Some(&b'*') => {
            i += 2;
            let mut depth = 1usize;
            while i + 1 < bytes.len() && depth > 0 {
                match &bytes[i..i + 2] {
                    b"/*" => {
                        depth += 1;
                        i += 2;
                    }
                    b"*/" => {
                        depth -= 1;
                        i += 2;
                    }
                    _ => i += 1,
                }
            }
            Some(i)
        }
        _ => None,
    }
}

fn split_top_level_values(sql: &str) -> Option<(&str, &str)> {
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut depth = 0usize;
    while i < bytes.len() {
        if let Some(next) = skip_quoted_or_comment(bytes, i) {
            i = next;
            continue;
        }
        match bytes[i] {
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            b if depth == 0 && (b.is_ascii_alphabetic() || b == b'_') => {
                let start = i;
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'$'))
                {
                    i += 1;
                }
                if sql[start..i].eq_ignore_ascii_case("VALUES") {
                    return Some((&sql[..start], &sql[i..]));
                }
            }
            _ => i += 1,
        }
    }
    None
}

fn parenthesized_lists(sql: &str) -> Vec<Vec<&str>> {
    let bytes = sql.as_bytes();
    let mut lists = Vec::new();
    let mut current = Vec::new();
    let mut item_start = 0usize;
    let mut depth = 0usize;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(next) = skip_quoted_or_comment(bytes, i) {
            i = next;
            continue;
        }
        match bytes[i] {
            b'(' => {
                depth += 1;
                if depth == 1 {
                    current.clear();
                    item_start = i + 1;
                }
                i += 1;
            }
            b',' if depth == 1 => {
                current.push(&sql[item_start..i]);
                item_start = i + 1;
                i += 1;
            }
            b')' if depth > 0 => {
                if depth == 1 {
                    current.push(&sql[item_start..i]);
                    lists.push(std::mem::take(&mut current));
                }
                depth -= 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    lists
}

fn cast_hint(mut before: &str, mut after: &str) -> Option<u32> {
    loop {
        let next_after = goose_sql::strip_leading_sql_comments(after);
        if let Some(rest_after) = next_after.strip_prefix(')')
            && let Some(rest_before) = before.trim_end().strip_suffix('(')
        {
            before = rest_before;
            after = rest_after;
        } else {
            after = next_after;
            break;
        }
    }
    let ty = if let Some(name) = after.strip_prefix("::") {
        name
    } else {
        let function = before.trim_end().strip_suffix('(')?.trim_end();
        let function = function
            .rsplit(|c: char| !c.is_alphanumeric() && c != '_')
            .next()?;
        if !matches!(function.to_ascii_uppercase().as_str(), "CAST" | "TRY_CAST") {
            return None;
        }
        let rest = after.get(2..)?;
        if !after[..2].eq_ignore_ascii_case("as")
            || rest
                .chars()
                .next()
                .is_none_or(|c| c.is_alphanumeric() || c == '_')
        {
            return None;
        }
        rest
    };
    types::cast_oid(
        goose_sql::strip_leading_sql_comments(ty)
            .split(|c: char| !c.is_ascii_alphanumeric())
            .next()?,
    )
}
