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

use std::borrow::Cow;
use std::io;
use std::io::BufRead;
use std::io::Write;

use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;
use goose_dataframe::Session;
use goose_dataframe::SessionOptions;
use goose_vector::ScanByteBudget;
use serde::Deserialize;
use serde_json::Value;
use serde_json::json;

use crate::client::Remote;
use crate::config;
use crate::config::ByteSize;
use crate::error::CliError;
use crate::internal_sql::InternalSelect;
use crate::internal_sql::RelationSource;
use crate::repl::ident::quote_string_literal;
use crate::workspace;

/// Maximum accepted JSON-RPC line length over stdio (4 MiB) to bound memory on malformed streams.
pub(crate) const MAX_MCP_LINE_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_SUMMARIZE_MAX_SCAN_ROWS: u64 = 100_000;
const MAX_SUMMARIZE_MAX_SCAN_ROWS: u64 = 10_000_000;
const DEFAULT_SAMPLE_ROWS: u8 = 10;
const MAX_SAMPLE_ROWS: u8 = 50;

#[derive(Debug, PartialEq, Eq)]
pub enum LineRead {
    Eof,
    Line(Vec<u8>),
    TooLong,
}

/// Reads one newline-delimited frame without allocating more than `limit` bytes.
/// Oversized lines are drained to the next newline (or EOF) so subsequent valid requests recover.
pub fn read_bounded_line(reader: &mut impl BufRead, limit: usize) -> io::Result<LineRead> {
    let mut buf = Vec::new();
    let mut exceeded = false;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok(if exceeded {
                LineRead::TooLong
            } else if buf.is_empty() {
                LineRead::Eof
            } else {
                LineRead::Line(buf)
            });
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            if !exceeded {
                if buf.len() + pos <= limit {
                    buf.extend_from_slice(&available[..pos]);
                } else {
                    exceeded = true;
                    buf.clear();
                }
            }
            reader.consume(pos + 1);
            return Ok(if exceeded {
                LineRead::TooLong
            } else {
                LineRead::Line(buf)
            });
        }
        let len = available.len();
        if !exceeded {
            if buf.len() + len <= limit {
                buf.extend_from_slice(available);
            } else {
                exceeded = true;
                buf.clear();
            }
        }
        reader.consume(len);
    }
}

#[derive(Debug, clap::Args)]
#[command(after_help = r#"Examples:
  goose mcp -w Goosefile.toml --profile dev --max-scan-bytes 64MiB
  goose mcp --connect http://127.0.0.1:8080 --token-file ./client.token"#)]
pub struct Options {
    /// Local Goosefile (otherwise discover in the current directory)
    #[arg(short = 'w', long, conflicts_with = "connect")]
    workspace: Option<String>,
    /// Goosefile profile (env: GOOSE_PROFILE)
    #[arg(long, conflicts_with = "connect")]
    profile: Option<String>,
    #[command(flatten)]
    remote: crate::cli::ConnectionArgs,
    /// Reject SQL writes (default)
    #[arg(long, conflicts_with = "allow_writes")]
    read_only: bool,
    /// Permit DDL and DML subject to workspace and server policy
    #[arg(long)]
    allow_writes: bool,
    /// Per-query scan ceiling (env: GOOSE_DEFAULT_MAX_SCAN)
    #[arg(long)]
    max_scan_bytes: Option<ByteSize>,
    /// Maximum rows per result (1 to 1000)
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..=1000))]
    max_rows: u32,
    /// Maximum encoded tool reply including JSON-RPC framing
    #[arg(long, default_value_t = 32768, value_parser = clap::value_parser!(u32).range(256..))]
    max_output_bytes: u32,
}

enum Backend {
    Local(Box<Session>),
    Remote(Box<Remote>),
}

struct Server {
    ctx: std::sync::Arc<goose_ir::GlobalContext>,
    backend: Backend,
    source: &'static str,
    profile: Option<String>,
    read_only: bool,
    scan: Option<u64>,
    rows: usize,
    bytes: usize,
}

pub(crate) async fn run(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    opts: Options,
    files: &crate::cli::ConfigFiles,
) -> exn::Result<(), CliError> {
    let read_only = opts.read_only || !opts.allow_writes;
    let mut scan =
        crate::platform::resolve_size(ctx, opts.max_scan_bytes, "GOOSE_DEFAULT_MAX_SCAN", None)?
            .map(ByteSize::as_u64);
    if scan == Some(0) {
        exn::bail!(CliError::invalid_arg("Scan limit must be positive"));
    }
    let (backend, source, profile) = if let Some(target_spec) = opts.remote.connect {
        let token = config::resolve_bearer_credential(
            ctx,
            opts.remote.token.as_deref(),
            opts.remote.token_file.as_deref(),
            || Ok(None),
        )?;
        let resolved = config::client::resolve_remote_target(ctx, &target_spec, token, files)?
            .ok_or_else(|| {
                CliError::invalid_arg(format!(
                    "Unknown connection '{target_spec}' (expected http(s)://URL or [connection.<name>])"
                ))
            })?;
        let remote = Remote::from_target(ctx, &resolved)?;
        (Backend::Remote(Box::new(remote)), "remote", None)
    } else {
        if opts.remote.token.is_some() || opts.remote.token_file.is_some() {
            exn::bail!(CliError::invalid_arg(
                "Explicit credentials require --connect (-C) to select a coordinator"
            ));
        }
        let explicit =
            opts.workspace.is_some() || config::non_empty_env_in(ctx, "GOOSE_WORKSPACE").is_some();
        let path =
            workspace::location_in(ctx, opts.workspace, None, workspace::Fallback::Discovered)?;
        let posture = crate::sql::local_workspace_posture(path.is_some(), explicit)?;
        let spec = workspace::load_with_profile(
            ctx,
            path.as_deref(),
            opts.profile.as_deref(),
            posture.clone(),
        )
        .await?;
        scan = scan.into_iter().chain(spec.limits.max_scan_bytes).min();
        let db = Database::open(
            ":memory:",
            DatabaseOptions::new()
                .with_workspace_spec(spec)
                .with_trust_posture(posture),
        )
        .map_err(CliError::from_dataframe)?;
        let session = db
            .session(SessionOptions::new().with_read_only(read_only))
            .map_err(CliError::from_dataframe)?;
        session.set_stdin_available(false);
        let source = if path.is_some() {
            "Goosefile"
        } else {
            "memory"
        };
        let profile = path.and_then(|_| workspace::profile(ctx, opts.profile.as_deref()));
        (Backend::Local(Box::new(session)), source, profile)
    };
    let server = Server {
        ctx: std::sync::Arc::clone(ctx),
        backend,
        source,
        profile,
        read_only,
        scan,
        rows: opts.max_rows as usize,
        bytes: opts.max_output_bytes as usize,
    };
    loop {
        let read = {
            let mut stdin = io::stdin().lock();
            read_bounded_line(&mut stdin, MAX_MCP_LINE_BYTES)
        }
        .map_err(|e| CliError::transport(e.to_string()))?;
        let reply = match read {
            LineRead::Eof => break,
            LineRead::TooLong => Some(error(
                &Value::Null,
                -32600,
                "Request exceeds maximum line length",
            )),
            LineRead::Line(line) => match serde_json::from_slice(&line) {
                Ok(request) => server.dispatch(request).await,
                Err(_) => Some(error(&Value::Null, -32700, "Parse error")),
            },
        };
        if let Some(reply) = reply {
            let mut out = io::stdout().lock();
            writeln!(out, "{reply}")
                .and_then(|_| out.flush())
                .map_err(CliError::from_output)?;
        }
    }
    Ok(())
}

fn error(id: &Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}

fn tool_annotations(read_only: bool, destructive: bool, idempotent: bool) -> Value {
    json!({
        "readOnlyHint": read_only,
        "destructiveHint": destructive,
        "idempotentHint": idempotent,
        "openWorldHint": false,
    })
}

fn tools(read_only: bool) -> Value {
    let string = json!({"type":"string","minLength":1});
    let tool = |name: &str,
                description: &str,
                properties: Value,
                required: &[&str],
                annotations: Value| {
        json!({
            "name": name,
            "description": description,
            "inputSchema": {
                "type": "object",
                "properties": properties,
                "required": required,
                "additionalProperties": false
            },
            "annotations": annotations,
        })
    };
    let ro = tool_annotations(true, false, true);
    let query_annotations = tool_annotations(read_only, !read_only, read_only);
    json!({"tools":[
        tool(
            "list_catalogs",
            "List mounted catalogs, kinds and schemas.",
            json!({}),
            &[],
            ro.clone(),
        ),
        tool(
            "list_tables",
            "List tables and views. Pattern uses SQL LIKE (% and _).",
            json!({"catalog":string,"schema":string,"pattern":string}),
            &[],
            ro.clone(),
        ),
        tool(
            "describe_table",
            "Get column types, nullability and optional sample rows for a qualified table.",
            json!({"table":string,"sample_rows":{"type":"integer","minimum":0,"maximum":5}}),
            &["table"],
            ro.clone(),
        ),
        tool(
            "summarize_table",
            "Profile a table's columns (min, max, approx_unique, avg, std, q25, q50, q75, count, null_percentage) in one call.",
            json!({
                "table": string,
                "max_scan_rows": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": MAX_SUMMARIZE_MAX_SCAN_ROWS,
                    "default": DEFAULT_SUMMARIZE_MAX_SCAN_ROWS,
                }
            }),
            &["table"],
            ro.clone(),
        ),
        tool(
            "sample_table",
            "Return representative sampled rows from a table using TABLESAMPLE.",
            json!({
                "table": string,
                "rows": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": MAX_SAMPLE_ROWS,
                    "default": DEFAULT_SAMPLE_ROWS,
                },
                "seed": {"type": "integer", "minimum": 0},
            }),
            &["table"],
            ro.clone(),
        ),
        tool(
            "explain_query",
            "Plan a query without running it. Inspect scans and pruning.",
            json!({"sql":string}),
            &["sql"],
            ro.clone(),
        ),
        tool(
            "query",
            "Execute one SQL statement and return a bounded result.",
            json!({"sql":string}),
            &["sql"],
            query_annotations,
        ),
        tool(
            "workspace_status",
            "Show source, profile, catalogs and limits without credentials.",
            json!({}),
            &[],
            ro,
        )
    ]})
}

fn default_summarize_max_scan_rows() -> u64 {
    DEFAULT_SUMMARIZE_MAX_SCAN_ROWS
}

fn default_sample_rows() -> u8 {
    DEFAULT_SAMPLE_ROWS
}

fn first_sql_token_starts_query(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let mut i = 0;
    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i += 2;
            let mut depth = 1usize;
            while i + 1 < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if depth > 0 {
                return false;
            }
            continue;
        }
        break;
    }
    let rest = &sql[i..];
    if rest.starts_with('(') {
        return true;
    }
    let end = rest
        .bytes()
        .position(|b| !(b.is_ascii_alphanumeric() || b == b'_' || b == b'$'))
        .unwrap_or(rest.len());
    let head = &rest[..end];
    head.eq_ignore_ascii_case("SELECT")
        || head.eq_ignore_ascii_case("FROM")
        || head.eq_ignore_ascii_case("WITH")
        || head.eq_ignore_ascii_case("VALUES")
        || head.eq_ignore_ascii_case("SUMMARIZE")
        || head.eq_ignore_ascii_case("PIVOT")
        || head.eq_ignore_ascii_case("UNPIVOT")
}

fn validate_explainable_query(sql: &str) -> exn::Result<String, CliError> {
    let invalid = || CliError::invalid_arg("Expected one query without EXPLAIN or ANALYZE");
    let ranges = goose_control::split_sql_statement_ranges(sql);
    let [range] = ranges.as_slice() else {
        exn::bail!(invalid());
    };
    let trimmed = &sql[range.clone()];
    if !first_sql_token_starts_query(trimmed) {
        exn::bail!(invalid());
    }
    if let Err(err) = goose_control::validate_read_only_sql(trimmed) {
        let stripped = err
            .message
            .strip_prefix("Read-only guardrail: ")
            .unwrap_or(&err.message);
        if crate::diagnostic::is_sql_syntax_error(stripped) {
            exn::bail!(CliError::new(
                goose_ir::ErrorCode::InvalidSql,
                stripped.to_owned(),
            ));
        }
        exn::bail!(invalid());
    }
    let explain = format!("EXPLAIN {trimmed}");
    if goose_control::validate_read_only_sql(&explain).is_err() {
        exn::bail!(invalid());
    }
    Ok(explain)
}

fn is_tablesample_unsupported(err: &CliError) -> bool {
    err.code == goose_ir::ErrorCode::InvalidSql
        && err.message.to_ascii_lowercase().contains("tablesample")
}

#[derive(Deserialize)]
#[serde(
    tag = "name",
    content = "arguments",
    rename_all = "snake_case",
    deny_unknown_fields
)]
enum Tool {
    ListCatalogs {},
    ListTables {
        catalog: Option<String>,
        schema: Option<String>,
        pattern: Option<String>,
    },
    DescribeTable {
        table: String,
        #[serde(default)]
        sample_rows: u8,
    },
    SummarizeTable {
        table: String,
        #[serde(default = "default_summarize_max_scan_rows")]
        max_scan_rows: u64,
    },
    SampleTable {
        table: String,
        #[serde(default = "default_sample_rows")]
        rows: u8,
        #[serde(default)]
        seed: Option<u64>,
    },
    ExplainQuery {
        sql: String,
    },
    Query {
        sql: String,
    },
    WorkspaceStatus {},
}

impl Server {
    async fn dispatch(&self, mut request: Value) -> Option<Value> {
        let params = request.as_object_mut().and_then(|r| r.remove("params"));
        let id = &request["id"];
        if request["jsonrpc"] != "2.0"
            || !request["method"].is_string()
            || !(id.is_null() || id.is_string() || id.is_number())
        {
            return Some(error(&Value::Null, -32600, "Invalid request"));
        }
        request.get("id")?;
        let invalid = || Some(error(id, -32602, "Invalid params"));
        let mut params = params.unwrap_or_else(|| json!({}));
        if !params.is_object() {
            return invalid();
        }
        let result = match request["method"].as_str()? {
            "initialize" => {
                let version = match params["protocolVersion"].as_str() {
                    Some("2024-11-05") => "2024-11-05",
                    Some(_) => "2025-03-26",
                    None => return invalid(),
                };
                let mode = if self.read_only {
                    "read-only (writes blocked; start with --allow-writes to permit DDL/DML)"
                } else {
                    "read-write (--allow-writes enabled)"
                };
                let instructions = format!(
                    "GooseDB SQL analytics server ({mode}). \
                     Discover data with list_catalogs, list_tables, describe_table, \
                     summarize_table (single-call column statistics), sample_table (representative rows), \
                     or read-only metadata views (system.catalogs, system.tables, system.columns, system.table_properties). \
                     Use explain_query to inspect scans before large queries. \
                     GooseDB runs standard analytical SQL including SELECT ... FROM ..., WITH CTEs, \
                     QUALIFY, ASOF JOIN, AT (VERSION => ...), and SUMMARIZE."
                );
                json!({
                    "protocolVersion": version,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "goosedb", "version": env!("CARGO_PKG_VERSION")},
                    "instructions": instructions,
                })
            }
            "ping" => json!({}),
            "tools/list" => tools(self.read_only),
            "tools/call" => {
                if params.get("arguments").is_none() {
                    params["arguments"] = json!({});
                }
                let Some(args) = params["arguments"].as_object_mut() else {
                    return invalid();
                };
                args.retain(|key, value| {
                    !(value.is_null()
                        && matches!(
                            key.as_str(),
                            "catalog"
                                | "schema"
                                | "pattern"
                                | "sample_rows"
                                | "max_scan_rows"
                                | "rows"
                                | "seed"
                        ))
                });
                if args.iter().any(|(key, value)| match key.as_str() {
                    "sample_rows" => value.as_u64().is_none_or(|n| n > 5),
                    "max_scan_rows" => value
                        .as_u64()
                        .is_none_or(|n| n == 0 || n > MAX_SUMMARIZE_MAX_SCAN_ROWS),
                    "rows" => value
                        .as_u64()
                        .is_none_or(|n| !(1..=u64::from(MAX_SAMPLE_ROWS)).contains(&n)),
                    "seed" => value.as_u64().is_none(),
                    _ => value.as_str().is_none_or(|s| s.trim().is_empty()),
                }) {
                    return invalid();
                }
                params.as_object_mut()?.remove("_meta");
                let Ok(tool) = serde_json::from_value(params) else {
                    return invalid();
                };
                return Some(self.reply(id, tool).await);
            }
            _ => return Some(error(id, -32601, "Method not found")),
        };
        Some(json!({"jsonrpc":"2.0","id":id,"result":result}))
    }

    async fn reply(&self, id: &Value, tool: Tool) -> Value {
        let encode = |data: &Value, failed: bool| {
            json!({"jsonrpc":"2.0","id":id,"result":{
                "content":[{"type":"text","text":data.to_string()}],"isError":failed
            }})
        };
        let overflow = encode(
            &json!({"error":{"code":"output_limit","message":"Reply too large","hint":"Increase --max-output-bytes."}}),
            true,
        );
        if overflow.to_string().len() >= self.bytes {
            return error(&Value::Null, -32600, "Request id too long");
        }
        let outcome = self.call(tool).await;
        let failed = outcome.is_err();
        let mut data = outcome.unwrap_or_else(|e| {
            let message = goose_io::redact_uri_in_text(&e.message);
            let message = message.lines().next().unwrap_or_default();
            let message = message
                .strip_prefix("Read-only guardrail: ")
                .filter(|s| crate::diagnostic::is_sql_syntax_error(s))
                .unwrap_or(message);
            let (code, hint) = crate::diagnostic::classify_agent_error(e.code, message, false);
            let hint = if message.contains("max_scan") || message.contains("scan budget") {
                "Use explain_query, project fewer columns or filter partitions before increasing --max-scan-bytes."
            } else if message.starts_with("Read-only guardrail:") {
                "Writes are blocked in read-only mode; start with --allow-writes to permit DDL and DML."
            } else {
                hint.as_deref().unwrap_or("Check the SQL and workspace with list_tables and describe_table.")
            };
            json!({"error":{"code":code,"message":message,"hint":hint}})
        });
        // Include both layers of JSON escaping, the request id and the newline.
        loop {
            let reply = encode(&data, failed);
            if reply.to_string().len() < self.bytes {
                return reply;
            }
            data["truncated"] = json!(true);
            if let Some(key) = ["rows", "columns", "schemas", "catalogs"]
                .into_iter()
                .find(|&key| {
                    (key != "columns" || data.get("column_count").is_some())
                        && data[key].as_array().is_some_and(|a| !a.is_empty())
                })
            {
                let rows = data[key].as_array_mut().unwrap();
                rows.truncate(rows.len() / 2);
                if key == "rows" {
                    data["row_count"] = json!(rows.len());
                } else if key == "columns" {
                    data["column_count"] = json!(rows.len());
                }
            } else if let Some(plan) = data["plan"].as_str().filter(|s| !s.is_empty()) {
                data["plan"] = json!(&plan[..plan.floor_char_boundary(plan.len() / 2)]);
            } else {
                return overflow;
            }
        }
    }

    async fn call(&self, tool: Tool) -> exn::Result<Value, CliError> {
        let sql = match tool {
            Tool::WorkspaceStatus {} | Tool::ListCatalogs {} => {
                let mut data = self
                    .execute("SHOW CATALOGS")
                    .await
                    .map_err(|e| CliError::new(e.code, "Unable to list catalogs"))?;
                // Never forward the location column, even for local catalogs.
                let rows = data["rows"]
                    .as_array()
                    .ok_or_else(|| CliError::internal("Invalid catalog response"))?;
                let names: Vec<&str> = data["columns"]
                    .as_array()
                    .map(|cols| cols.iter().filter_map(|c| c["name"].as_str()).collect())
                    .unwrap_or_default();
                let column = |keys: &[&str], fallback: Option<usize>| {
                    names
                        .iter()
                        .position(|name| keys.contains(name))
                        .or(fallback.filter(|_| names.is_empty()))
                };
                let name_at = column(&["name", "catalog_name"], Some(0));
                let kind_at = column(&["kind", "catalog_type"], Some(1));
                let read_only_at = column(&["read_only"], Some(2));
                let default_at = column(&["is_default"], None);
                let cell =
                    |row: &Value, at: Option<usize>| at.map_or(Value::Null, |i| row[i].clone());
                let detected_default = self.active_default_catalog().await;
                let has_detected = rows.iter().any(|row| {
                    cell(row, name_at)
                        .as_str()
                        .is_some_and(|n| n.eq_ignore_ascii_case(&detected_default))
                });
                let effective_default = if has_detected {
                    detected_default.as_str()
                } else {
                    "memory"
                };
                let catalogs: Vec<_> = rows
                    .iter()
                    .map(|row| {
                        let name_val = cell(row, name_at);
                        let is_memory = name_val
                            .as_str()
                            .is_some_and(|n| n.eq_ignore_ascii_case("memory"));
                        let read_only_val = match cell(row, read_only_at).as_bool() {
                            Some(ro) => json!(ro || (is_memory && self.read_only)),
                            None if is_memory => json!(self.read_only),
                            None => Value::Null,
                        };
                        let is_default = cell(row, default_at).as_bool().unwrap_or_else(|| {
                            name_val
                                .as_str()
                                .is_some_and(|n| n.eq_ignore_ascii_case(effective_default))
                        });
                        json!({
                            "name": name_val,
                            "kind": cell(row, kind_at),
                            "read_only": read_only_val,
                            "is_default": is_default,
                        })
                    })
                    .collect();
                let mut summary = json!({"catalogs":catalogs,"truncated":data["truncated"]});
                if matches!(tool, Tool::WorkspaceStatus {}) {
                    summary["source"] = json!(self.source);
                    summary["profile"] = json!(self.profile);
                    summary["read_only"] = json!(self.read_only);
                    summary["max_scan_bytes"] = json!(self.scan);
                    summary["max_rows"] = json!(self.rows);
                    summary["max_output_bytes"] = json!(self.bytes);
                } else {
                    data = self.execute("SHOW SCHEMAS").await?;
                    summary["schemas"] = data["rows"].take();
                    summary["truncated"] =
                        json!(summary["truncated"] == true || data["truncated"] == true);
                }
                return Ok(summary);
            }
            Tool::ListTables {
                catalog,
                schema,
                pattern,
            } => {
                let mut filter = String::from("TRUE");
                for (predicate, value) in [
                    ("table_catalog =", catalog),
                    ("table_schema =", schema),
                    ("table_name LIKE", pattern),
                ] {
                    if let Some(value) = value {
                        filter.push_str(&format!(
                            " AND {predicate} {}",
                            quote_string_literal(&value)
                        ));
                    }
                }
                InternalSelect::tables(true)
                    .filter(filter)
                    .order_by("1, 2, 3")
                    .to_sql()
            }
            Tool::DescribeTable { table, sample_rows } => {
                let table = self.resolve_mcp_table(&table).await?;
                table.all().limit(usize::from(sample_rows)).to_sql()
            }
            Tool::SummarizeTable {
                table,
                max_scan_rows,
            } => {
                let quoted = self.resolve_mcp_table(&table).await?;
                let summary = quoted
                    .all()
                    .checked_limit(max_scan_rows)?
                    .subquery("_goose_summary");
                let sql = format!("SUMMARIZE {summary}");
                let data = self.execute(&sql).await?;
                let col_names: Vec<&str> = data["columns"]
                    .as_array()
                    .ok_or_else(|| CliError::internal("Invalid summary response"))?
                    .iter()
                    .filter_map(|c| c["name"].as_str())
                    .collect();
                let rows = data["rows"]
                    .as_array()
                    .ok_or_else(|| CliError::internal("Invalid summary response"))?;
                let profile: Vec<Value> = rows
                    .iter()
                    .filter_map(|row| row.as_array())
                    .map(|vals| {
                        let mut obj = serde_json::Map::with_capacity(col_names.len());
                        for (name, val) in col_names.iter().zip(vals.iter()) {
                            obj.insert((*name).to_owned(), val.clone());
                        }
                        Value::Object(obj)
                    })
                    .collect();
                return Ok(json!({
                    "table": table,
                    "max_scan_rows": max_scan_rows,
                    "columns": profile,
                    "column_count": profile.len(),
                    "truncated": data["truncated"],
                    "elapsed_ms": data["elapsed_ms"],
                    "bytes_scanned": data["bytes_scanned"],
                }));
            }
            Tool::SampleTable { table, rows, seed } => {
                let quoted = self.resolve_mcp_table(&table).await?;
                let limit = usize::from(rows);
                let sample_sql = quoted.sample(rows, seed).all().limit(limit).to_sql();
                return match self.execute(&sample_sql).await {
                    Ok(result) => Ok(result),
                    Err(err) if is_tablesample_unsupported(&err) => {
                        let fallback = quoted.all().limit(limit).to_sql();
                        self.execute(&fallback).await
                    }
                    Err(err) => Err(err),
                };
            }
            Tool::ExplainQuery { sql } => validate_explainable_query(&sql)?,
            Tool::Query { sql } => sql,
        };
        self.execute(&sql).await
    }

    async fn execute(&self, sql: &str) -> exn::Result<Value, CliError> {
        let ranges = goose_control::split_sql_statement_ranges(sql);
        let [range] = ranges.as_slice() else {
            exn::bail!(CliError::invalid_arg("Expected exactly one SQL statement"));
        };
        let sql = &sql[range.clone()];
        if self.read_only
            && let Err(err) = goose_control::validate_read_only_sql(sql)
        {
            let stripped = err
                .message
                .strip_prefix("Read-only guardrail: ")
                .unwrap_or(&err.message);
            let is_write_guardrail = matches!(
                stripped,
                "expected a query without writes or locks"
                    | "sample loads write tables"
                    | "session operation cannot be applied"
            );
            if is_write_guardrail {
                exn::bail!(CliError::new(
                    goose_ir::ErrorCode::AccessDenied,
                    err.message.clone(),
                ));
            }
            exn::bail!(CliError::new(
                goose_ir::ErrorCode::InvalidSql,
                stripped.to_owned(),
            ));
        }
        let start = self.ctx.monotonic_ns();
        let (schema, batches, total, scanned, plan) = match &self.backend {
            Backend::Local(session) => {
                let _budget = ScanByteBudget::new(self.scan).enter();
                let mut stream = session.query(sql, &[]).map_err(CliError::from_dataframe)?;
                let mut batches = Vec::new();
                let mut count = 0;
                while let Some(batch) = stream.next_batch().map_err(CliError::from_dataframe)? {
                    count += batch.active_rows();
                    batches.push(batch);
                    if count > self.rows {
                        break;
                    }
                }
                (
                    stream.schema().clone(),
                    batches,
                    count,
                    stream.profile().map_or_else(
                        || session.progress().bytes_scanned,
                        goose_control::aggregate_bytes_scanned,
                    ),
                    stream.explain_text().map(str::to_owned),
                )
            }
            Backend::Remote(remote) => {
                let result = remote.query_page(sql, self.scan, self.rows).await?;
                (
                    result.schema,
                    result.batches,
                    result.total_rows,
                    result.bytes_scanned,
                    result.explain_text,
                )
            }
        };
        if let Some(plan) = plan {
            return Ok(json!({"plan":plan,"truncated":false}));
        }
        let columns = goose_control::catalog::schema_to_field_dtos(&schema);
        // Convert only the prefix we can send, even for repeated wide values.
        let rows = batches.into_iter().flat_map(|batch| {
            let batch = batch.into_compact();
            (0..batch.num_rows).map(move |i| {
                batch
                    .get_row(i)
                    .iter()
                    .map(goose_control::scalar_to_json)
                    .collect()
            })
        });
        let (rows, clipped) = bound_mcp_rows(rows.take(self.rows), self.bytes);
        Ok(
            json!({"columns":columns,"rows":rows,"row_count":rows.len(),"truncated":clipped || total > rows.len(),
            "elapsed_ms":self.ctx.monotonic_ns().saturating_sub(start) as f64 / 1e6,"bytes_scanned":scanned}),
        )
    }

    async fn query_remote_rows(
        &self,
        remote: &Remote,
        sql: &str,
        limit: usize,
    ) -> exn::Result<Vec<Vec<String>>, CliError> {
        let result = remote.query_page(sql, self.scan, limit).await?;
        let mut rows = Vec::new();
        for batch in result.batches {
            if rows.len() >= limit {
                break;
            }
            let batch = batch.into_compact();
            for row_idx in 0..batch.num_rows {
                if rows.len() >= limit {
                    break;
                }
                rows.push(
                    batch
                        .get_row(row_idx)
                        .iter()
                        .map(|val| match goose_control::scalar_to_json(val) {
                            Value::String(s) => s,
                            Value::Null => String::new(),
                            other => other.to_string(),
                        })
                        .collect(),
                );
            }
        }
        Ok(rows)
    }

    async fn lookup_remote_tables(
        &self,
        remote: &Remote,
        predicate: &str,
        limit: usize,
    ) -> exn::Result<Vec<(String, String, String)>, CliError> {
        let sql = InternalSelect::tables(false)
            .filter(predicate)
            .limit(limit)
            .to_sql();
        Ok(self
            .query_remote_rows(remote, &sql, limit)
            .await?
            .into_iter()
            .filter_map(|row| {
                (row.len() >= 3).then(|| (row[0].clone(), row[1].clone(), row[2].clone()))
            })
            .collect())
    }

    async fn remote_catalog_exists(
        &self,
        remote: &Remote,
        catalog: &str,
    ) -> exn::Result<bool, CliError> {
        let sql = InternalSelect::catalog(catalog).to_sql();
        Ok(!self.query_remote_rows(remote, &sql, 1).await?.is_empty())
    }

    async fn resolve_remote_parts(
        &self,
        remote: &Remote,
        parts: &[String],
        raw_table: &str,
    ) -> exn::Result<Option<RelationSource>, CliError> {
        let lit = quote_string_literal;
        let format_resolved = |cat: &str, schema: &str, tbl: &str| {
            if cat == "memory" && (schema.is_empty() || schema == "default") {
                RelationSource::qualified(&["memory", "default", tbl])
            } else if schema.is_empty() {
                RelationSource::qualified(&[cat, tbl])
            } else {
                let mut segs = vec![cat];
                segs.extend(schema.split('.'));
                segs.push(tbl);
                RelationSource::qualified(&segs)
            }
        };
        let active_cat_and_schema = async || -> (String, String) {
            if let Ok(rows) = self
                .query_remote_rows(remote, "SELECT current_database(), current_schema()", 1)
                .await
                && let Some(row) = rows.first()
                && row.len() >= 2
                && !row[0].is_empty()
            {
                let schema = if row[1].is_empty() {
                    "default".to_owned()
                } else {
                    row[1].clone()
                };
                return (row[0].clone(), schema);
            }
            (self.active_default_catalog().await, "default".to_owned())
        };

        match parts {
            [name] => {
                let (cur_cat, cur_schema) = active_cat_and_schema().await;
                let schema_pred = if cur_schema == "default" {
                    "(table_schema = 'default' OR table_schema = '')".to_owned()
                } else {
                    format!("table_schema = {}", lit(&cur_schema))
                };
                let mut rows = self
                    .lookup_remote_tables(
                        remote,
                        &format!(
                            "table_catalog = {} AND {schema_pred} AND table_name = {}",
                            lit(&cur_cat),
                            lit(name),
                        ),
                        1,
                    )
                    .await?;
                if rows.is_empty() && cur_cat != "memory" {
                    rows = self
                        .lookup_remote_tables(
                            remote,
                            &format!(
                                "table_catalog = 'memory' AND table_schema = 'default' AND table_name = {}",
                                lit(name),
                            ),
                            1,
                        )
                        .await?;
                }
                rows.first()
                    .map(|(_, _, tbl)| RelationSource::qualified(&[tbl]))
                    .transpose()
            }
            [qualifier, name] => {
                // Built-in `memory` uses 3-part `memory.default.<table>`; 2-part `memory.<table>`
                // does not resolve to a temp table unless an explicit catalog is mounted there.
                if qualifier.eq_ignore_ascii_case("memory") {
                    return Ok(None);
                }
                if self.remote_catalog_exists(remote, qualifier).await? {
                    let root_or_default = self
                        .lookup_remote_tables(
                            remote,
                            &format!(
                                "table_catalog = {} AND table_schema IN ('', 'default') AND table_name = {}",
                                lit(qualifier),
                                lit(name),
                            ),
                            1,
                        )
                        .await?;
                    if let Some((cat, _, tbl)) = root_or_default.first() {
                        return RelationSource::qualified(&[cat, tbl]).map(Some);
                    }
                    let matches = self
                        .lookup_remote_tables(
                            remote,
                            &format!(
                                "table_catalog = {} AND table_name = {}",
                                lit(qualifier),
                                lit(name),
                            ),
                            2,
                        )
                        .await?;
                    return match matches.as_slice() {
                        [] => Ok(None),
                        [(cat, schema, tbl)] => format_resolved(cat, schema, tbl).map(Some),
                        _ => exn::bail!(CliError::invalid_arg(format!(
                            "Table '{raw_table}' is ambiguous across multiple schemas in catalog '{qualifier}'; specify catalog.schema.table"
                        ))),
                    };
                }
                let (cur_cat, _) = active_cat_and_schema().await;
                let rows = self
                    .lookup_remote_tables(
                        remote,
                        &format!(
                            "table_catalog = {} AND table_schema = {} AND table_name = {}",
                            lit(&cur_cat),
                            lit(qualifier),
                            lit(name),
                        ),
                        1,
                    )
                    .await?;
                rows.first()
                    .map(|(cat, schema, tbl)| format_resolved(cat, schema, tbl))
                    .transpose()
            }
            [catalog, middle @ .., name] => {
                let schema = middle.join(".");
                let rows = self
                    .lookup_remote_tables(
                        remote,
                        &format!(
                            "table_catalog = {} AND table_schema = {} AND table_name = {}",
                            lit(catalog),
                            lit(&schema),
                            lit(name),
                        ),
                        1,
                    )
                    .await?;
                rows.first()
                    .map(|(cat, schema, tbl)| format_resolved(cat, schema, tbl))
                    .transpose()
            }
            [] => Ok(None),
        }
    }

    /// Validates and resolves a catalog table reference for MCP table tools without ever falling
    /// back to ad-hoc local file scanning (e.g. `labels.csv` or `system."labels.csv"`).
    ///
    /// Local backends delegate directly to [`Session::catalog_table_exists`], sharing the SQL
    /// binder's single source of truth for exact-before-folded lookup, built-in metadata views,
    /// `memory.default.<table>`, directory root precedence, and multi-level directory namespaces.
    async fn resolve_mcp_table(&self, table: &str) -> exn::Result<RelationSource, CliError> {
        if table.bytes().any(|b| b == 0 || b == b'\r' || b == b'\n') {
            exn::bail!(CliError::invalid_arg(
                "Table name cannot contain NUL or newline characters"
            ));
        }
        let invalid =
            || CliError::invalid_arg("Expected a table name with nonempty identifier segments");
        let segments = crate::repl::parse_dotted_segments(table.trim()).ok_or_else(invalid)?;
        if segments.is_empty() || segments.iter().any(|segment| segment.text.is_empty()) {
            exn::bail!(invalid());
        }
        let exact: Vec<String> = segments.iter().map(|s| s.text.clone()).collect();
        let folded: Vec<String> = segments
            .into_iter()
            .map(|segment| {
                if segment.was_quoted {
                    segment.text
                } else {
                    segment.text.to_ascii_lowercase()
                }
            })
            .collect();

        match &self.backend {
            Backend::Local(session) => {
                let _budget = ScanByteBudget::new(self.scan).enter();
                let exact_name = exact.join(".");
                if session
                    .catalog_table_exists(&exact_name)
                    .map_err(CliError::from_dataframe)?
                {
                    return RelationSource::qualified(&exact);
                }
                let folded_name = folded.join(".");
                if folded_name != exact_name
                    && session
                        .catalog_table_exists(&folded_name)
                        .map_err(CliError::from_dataframe)?
                {
                    return RelationSource::qualified(&folded);
                }
                exn::bail!(CliError::new(
                    goose_ir::ErrorCode::TableNotFound,
                    format!("Table '{table}' not found in catalog"),
                ));
            }
            Backend::Remote(remote) => {
                if folded.len() == 2 {
                    let candidate = format!("{}.{}", folded[0], folded[1]);
                    if goose_session::context::is_builtin_metadata_table(&candidate) {
                        return RelationSource::qualified(&folded);
                    }
                }
                if let Some(resolved) = self.resolve_remote_parts(remote, &exact, table).await? {
                    return Ok(resolved);
                }
                if folded != exact
                    && let Some(resolved) =
                        self.resolve_remote_parts(remote, &folded, table).await?
                {
                    return Ok(resolved);
                }
                exn::bail!(CliError::new(
                    goose_ir::ErrorCode::TableNotFound,
                    format!("Table '{table}' not found in catalog"),
                ));
            }
        }
    }

    async fn active_default_catalog(&self) -> String {
        match &self.backend {
            Backend::Local(session) => session
                .current_catalog()
                .or_else(|| {
                    session
                        .workspace()
                        .defaults
                        .catalog
                        .as_deref()
                        .and_then(|cat| cat.split('.').next())
                        .filter(|cat| !cat.is_empty())
                        .map(str::to_owned)
                })
                .unwrap_or_else(|| "memory".to_owned()),
            Backend::Remote(remote) => {
                if let Some(active) = remote
                    .active_catalog_display()
                    .as_deref()
                    .and_then(|cat| cat.split('.').next())
                    .filter(|cat| !cat.is_empty())
                {
                    return active.to_owned();
                }
                if let Ok(resp) = remote
                    .query_ephemeral("SELECT current_catalog", false)
                    .await
                    && let Some(cat) = resp["rows"]
                        .get(0)
                        .and_then(|r| r.get(0))
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                {
                    return cat.to_owned();
                }
                if let Ok(preview) = remote
                    .call(
                        reqwest::Method::POST,
                        "/api/v1/query",
                        Some(&json!({"sql": "SHOW TABLES", "dry_run": true})),
                    )
                    .await
                    && let Some(summary) = preview["plan_summary"].as_str()
                    && let Some(cat) = extract_catalog_from_show_tables_plan(summary)
                {
                    return cat;
                }
                "memory".to_owned()
            }
        }
    }
}

fn extract_catalog_from_show_tables_plan(plan: &str) -> Option<String> {
    let (_, after) = plan.split_once("catalog_name = '")?;
    let (catalog, _) = after.split_once("')")?;
    (!catalog.is_empty()).then(|| catalog.to_owned())
}

const MCP_MAX_VALUE_CHARS: usize = 512;

fn truncate_mcp_str(text: &str) -> (Cow<'_, str>, bool) {
    let total = text.chars().count();
    if total > MCP_MAX_VALUE_CHARS {
        let prefix: String = text.chars().take(MCP_MAX_VALUE_CHARS).collect();
        (
            Cow::Owned(format!("{prefix}...[truncated, {total} chars]")),
            true,
        )
    } else {
        (Cow::Borrowed(text), false)
    }
}

fn truncate_mcp_value(value: Value) -> (Value, bool) {
    match value {
        Value::String(s) => match truncate_mcp_str(&s) {
            (Cow::Owned(truncated), true) => (Value::String(truncated), true),
            _ => (Value::String(s), false),
        },
        Value::Array(_) | Value::Object(_) => {
            let serialized = serde_json::to_string(&value).unwrap_or_default();
            match truncate_mcp_str(&serialized) {
                (Cow::Owned(truncated), true) => (Value::String(truncated), true),
                _ => (value, false),
            }
        }
        other => (other, false),
    }
}

fn bound_mcp_rows(
    rows: impl IntoIterator<Item = Vec<Value>>,
    max_bytes: usize,
) -> (Vec<Vec<Value>>, bool) {
    let rows = rows.into_iter();
    let mut bounded = Vec::with_capacity(rows.size_hint().0);
    let mut truncated = false;
    let mut used_bytes = 0usize;
    for row in rows {
        let mut clipped_row = Vec::with_capacity(row.len());
        let mut row_clipped = false;
        for cell in row {
            let (cell, did_clip) = truncate_mcp_value(cell);
            row_clipped |= did_clip;
            clipped_row.push(cell);
        }
        let row_bytes = serde_json::to_string(&clipped_row).map_or(0, |s| s.len());
        if !bounded.is_empty() && used_bytes.saturating_add(row_bytes) > max_bytes {
            truncated = true;
            break;
        }
        used_bytes = used_bytes.saturating_add(row_bytes);
        truncated |= row_clipped;
        bounded.push(clipped_row);
    }
    (bounded, truncated)
}
