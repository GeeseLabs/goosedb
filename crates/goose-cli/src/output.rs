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

//! Buffered result formatting for local and remote SQL commands.

pub(crate) mod cell;
pub(crate) mod grid;
pub(crate) mod human;
pub(crate) mod profile;
pub(crate) mod structured;

use std::io;
use std::io::Write;
use std::path::Path;

use goose_control::ProfileNodeDto;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::display::TreePrefix;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde_json::json;

pub use self::cell::OutputColumn;
#[cfg(feature = "test-utils")]
pub use self::cell::clipped;
pub(crate) use self::grid::GridCell;
pub(crate) use self::grid::GridCellKind;
pub(crate) use self::grid::GridColumn;
pub use self::human::HumanRows;
pub use self::human::render_human;
pub(crate) use self::structured::print_jsonl;
use crate::cli::OutputFormat;
use crate::error::CliError;

fn scaled_count(value: u64, base: u64, units: &[&str]) -> String {
    let mut divisor = 1;
    let mut unit = units[0];
    for next in &units[1..] {
        if value / divisor < base {
            break;
        }
        divisor *= base;
        unit = next;
    }
    if divisor == 1 {
        format!("{value}{unit}")
    } else {
        format!("{:.1}{unit}", value as f64 / divisor as f64)
    }
}

pub(crate) fn bytes(value: u64) -> String {
    scaled_count(
        value,
        1024,
        &[" B", " KiB", " MiB", " GiB", " TiB", " PiB", " EiB"],
    )
}

pub(crate) fn memory_limit(limit: Option<usize>) -> String {
    limit.map_or_else(|| "unlimited".to_owned(), |n| bytes(n as u64))
}

#[derive(Clone)]
pub struct RenderOptions {
    pub(crate) ctx: std::sync::Arc<goose_ir::GlobalContext>,
    pub(crate) no_sql: bool,
    pub(crate) drafts: Option<std::path::PathBuf>,
    pub(crate) profile_export: Option<std::path::PathBuf>,
    pub format: OutputFormat,
    /// Whether `format` came from an explicit user setting (`--format`, `GOOSE_FORMAT`, or
    /// `[client].format`) rather than the implicit non-TTY piped TSV default.
    pub explicit_format: bool,
    pub ascii: bool,
    /// Report statement errors as single-line JSON envelopes instead of human text.
    pub json_errors: bool,
    pub(crate) max_rows: usize,
    pub max_width: usize,
    pub max_col_width: Option<usize>,
    pub headers: bool,
    pub show_types: bool,
    pub expanded: crate::config::ExpandedMode,
    pub float_digits: Option<usize>,
    pub terminal: bool,
    pub color: bool,
    pub null_value: Option<String>,
    pub table_pattern: Option<String>,
}

impl RenderOptions {
    pub(crate) fn export_artifacts(
        &self,
        result: &QueryOutput,
        sql: &str,
        enabled: bool,
    ) -> io::Result<Option<std::path::PathBuf>> {
        let mut silent_err = io::sink();
        self.render_and_export_with_err(result, sql, enabled, None, &mut silent_err)
    }

    pub(crate) fn render_and_export(
        &self,
        result: &QueryOutput,
        sql: &str,
        enabled: bool,
        output: Option<(&mut dyn Write, bool)>,
    ) -> io::Result<()> {
        let mut stderr = io::stderr().lock();
        let _ = self.render_and_export_with_err(result, sql, enabled, output, &mut stderr)?;
        Ok(())
    }

    fn render_and_export_with_err(
        &self,
        result: &QueryOutput,
        sql: &str,
        enabled: bool,
        output: Option<(&mut dyn Write, bool)>,
        err_out: &mut dyn Write,
    ) -> io::Result<Option<std::path::PathBuf>> {
        let drafts = self
            .drafts
            .as_deref()
            .filter(|_| !result.schema.fields.is_empty());
        let refusal = if drafts.is_some() {
            validate_batch_widths(&result.schema, &result.batches)?;
            crate::drilldown::check_result(sql, result).err()
        } else {
            None
        };
        if let Some((out, explain)) = output {
            // Do not advertise a scratch ID for a filtered result.
            let filtered;
            let options = if refusal.is_some() {
                filtered = Self {
                    drafts: None,
                    ..self.clone()
                };
                &filtered
            } else {
                self
            };
            render_sql_output(result, options, explain, enabled, out, err_out)?;
            out.flush()?;
        }
        if let Some(error) = refusal {
            writeln!(err_out, "warning: scratch result skipped: {error}")?;
        } else if let Some(dir) = drafts {
            crate::drilldown::save(&self.ctx, dir, result)?;
            writeln!(err_out, "scratch: {}.goose", result.query_id)?;
        }
        let mut exported_profile = None;
        if let Some(path) = self.profile_export.as_deref() {
            crate::profile::export::operator_report(path, result, sql, self.no_sql)?;
            writeln!(err_out, "Exported profile report: {}", path.display())?;
            exported_profile = Some(path.to_path_buf());
        }
        Ok(exported_profile)
    }

    pub fn new(ctx: &std::sync::Arc<goose_ir::GlobalContext>, format: OutputFormat) -> Self {
        Self {
            ctx: std::sync::Arc::clone(ctx),
            drafts: None,
            profile_export: None,
            no_sql: false,
            format,
            explicit_format: true,
            ascii: false,
            json_errors: false,
            max_rows: 0,
            max_width: 0,
            max_col_width: None,
            headers: true,
            show_types: true,
            expanded: crate::config::ExpandedMode::Off,
            float_digits: None,
            terminal: false,
            color: true,
            null_value: None,
            table_pattern: None,
        }
    }

    pub(crate) fn human_null(&self) -> &str {
        self.null_value.as_deref().unwrap_or("NULL")
    }

    pub(crate) fn delimited_null(&self) -> &str {
        self.null_value.as_deref().unwrap_or("")
    }
}

pub(crate) fn stdout_line(
    args: std::fmt::Arguments<'_>,
) -> exn::Result<(), crate::error::CliError> {
    let mut out = io::stdout().lock();
    writeln!(out, "{args}").map_err(crate::repl::output_error)?;
    out.flush().map_err(crate::repl::output_error)?;
    Ok(())
}

pub(crate) fn stderr_line(
    args: std::fmt::Arguments<'_>,
) -> exn::Result<(), crate::error::CliError> {
    let mut err = io::stderr().lock();
    writeln!(err, "{args}").map_err(crate::repl::output_error)?;
    err.flush().map_err(crate::repl::output_error)?;
    Ok(())
}

pub(crate) fn tty_columns(
    ctx: &goose_ir::GlobalContext,
    tty: bool,
    stderr: bool,
    fallback: usize,
) -> usize {
    #[cfg(not(unix))]
    let _ = (tty, stderr);
    #[cfg(unix)]
    if tty {
        let mut size = libc::winsize {
            ws_row: 0,
            ws_col: 0,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        // SAFETY: TIOCGWINSZ writes a winsize to the valid, initialized pointer.
        if unsafe {
            libc::ioctl(
                if stderr {
                    libc::STDERR_FILENO
                } else {
                    libc::STDOUT_FILENO
                },
                libc::TIOCGWINSZ,
                &mut size,
            )
        } == 0
            && size.ws_col != 0
        {
            return usize::from(size.ws_col);
        }
    }
    ctx.env_var("COLUMNS")
        .and_then(|width| width.parse::<usize>().ok())
        .filter(|width| *width > 0)
        .unwrap_or(fallback)
}

fn validate_batch_widths(schema: &Schema, batches: &[RowVector]) -> io::Result<()> {
    if batches
        .iter()
        .any(|batch| batch.columns.len() != schema.fields.len())
    {
        return Err(io::Error::other(
            "Result batch column count does not match output schema",
        ));
    }
    Ok(())
}

fn filter_tables(schema: &Schema, batches: &[RowVector], pattern: &str) -> Vec<RowVector> {
    let Some((target_name, column)) = ["table_name", "view_name", "schema_name"]
        .into_iter()
        .find_map(|target| {
            schema
                .fields
                .iter()
                .position(|field| field.name == target)
                .map(|idx| (target, idx))
        })
    else {
        return batches.to_vec();
    };
    let qualifier_col = if pattern.contains('.') {
        let qual_field = if target_name == "schema_name" {
            "catalog_name"
        } else {
            "schema_name"
        };
        schema
            .fields
            .iter()
            .position(|field| field.name == qual_field)
    } else {
        None
    };
    batches
        .iter()
        .map(|batch| {
            let mut selected = goose_vector::MutableBitmap::with_capacity(batch.num_rows);
            for row in 0..batch.num_rows {
                let matches = batch
                    .selection
                    .as_ref()
                    .is_none_or(|mask| mask.is_selected(row))
                    && match cell::cell(&batch.columns[column], row) {
                        cell::Cell::Text(name) => {
                            crate::repl::table_matches(name, pattern)
                                || qualifier_col.is_some_and(|q_idx| {
                                    matches!(
                                        cell::cell(&batch.columns[q_idx], row),
                                        cell::Cell::Text(qual)
                                            if crate::repl::table_matches(
                                                &format!("{qual}.{name}"),
                                                pattern,
                                            )
                                    )
                                })
                        }
                        _ => false,
                    };
                selected.push(matches);
            }
            batch
                .clone()
                .with_selection(goose_vector::SelectivityVector::from_bitmap(
                    selected.freeze(),
                ))
        })
        .collect()
}

/// Where a query ran, shown in human result footers and agent cost summaries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Placement {
    /// Executed in-process inside this CLI.
    #[default]
    Local,
    /// Executed on a coordinator, named after its local Flock or endpoint host.
    Remote {
        name: String,
        distributed: bool,
        workers: usize,
    },
}

impl std::fmt::Display for Placement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Local => f.write_str("local"),
            Self::Remote {
                name,
                distributed: false,
                ..
            } => write!(f, "{name} (coordinator)"),
            Self::Remote {
                name, workers: 0, ..
            } => write!(f, "{name} (workers)"),
            Self::Remote { name, workers, .. } => write!(
                f,
                "{name} ({workers} worker{})",
                if *workers == 1 { "" } else { "s" }
            ),
        }
    }
}

pub struct QueryOutput {
    pub placement: Placement,
    pub query_id: String,
    pub wall_ms: f64,
    pub schema: Schema,
    pub batches: Vec<RowVector>,
    pub routing_mode: goose_control::RoutingMode,
    pub total_rows: usize,
    /// Decoded in-memory bytes produced by scans.
    pub bytes_scanned: u64,
    /// Physical storage bytes read by completed scan ranges (compressed file or object bytes),
    /// when the execution path reports them.
    pub io_bytes: Option<u64>,
    pub pruned_files: u64,
    pub file_counts_incomplete: bool,
    pub pruned_row_groups: u64,
    pub plans: String,
    pub profile: Option<ProfileNodeDto>,
    pub sink_summary: Option<goose_io::SinkCommitSummary>,
    pub explain_text: Option<String>,
}

impl QueryOutput {
    pub(crate) fn metadata(
        &self,
        count: usize,
        returned: usize,
        truncated: bool,
    ) -> serde_json::Value {
        json!({
            "version": 1,
            "schema": goose_control::catalog::schema_to_field_dtos(&self.schema),
            "row_count": count,
            "returned_rows": returned,
            "truncated": truncated,
            "summary": {
                "query_id": self.query_id,
                "wall_ms": self.wall_ms,
                "bytes_scanned": self.bytes_scanned,
                "routing_mode": self.routing_mode,
                "pruned_files": self.pruned_files,
                "pruned_row_groups": self.pruned_row_groups,
                "rows_written": self.sink_summary.as_ref().map(|s| s.rows_written),
            }
        })
    }
}

impl From<goose_control::QueryExecutionResponse> for QueryOutput {
    fn from(res: goose_control::QueryExecutionResponse) -> Self {
        Self {
            plans: format!(
                "== Logical Plan ==\n{}\n== Optimized Logical Plan ==\n{}\n== Physical Plan ({:?}) ==\n{}",
                res.logical_plan, res.optimized_plan, res.routing_mode, res.physical_plan
            ),
            placement: Placement::Local,
            query_id: res.query_id,
            wall_ms: res.wall_ms,
            schema: res.schema,
            batches: res.batches,
            routing_mode: res.routing_mode,
            total_rows: res.total_rows,
            bytes_scanned: res.bytes_scanned,
            io_bytes: None,
            pruned_files: res.pruned_files,
            file_counts_incomplete: res.file_counts_incomplete,
            pruned_row_groups: res.pruned_row_groups,
            profile: res.profile,
            sink_summary: res.sink_summary,
            explain_text: res.explain_text,
        }
    }
}

pub fn render_sql_output(
    res: &QueryOutput,
    options: &RenderOptions,
    show_explain: bool,
    show_profile: bool,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> io::Result<()> {
    if show_explain && !res.plans.is_empty() {
        out.flush()?;
        writeln!(err, "{}", res.plans)?;
        err.flush()?;
    }

    if let Some(ref explain_txt) = res.explain_text
        && !(options.explicit_format
            && matches!(
                options.format,
                OutputFormat::Csv | OutputFormat::Tsv | OutputFormat::Jsonl | OutputFormat::Json
            ))
    {
        writeln!(out, "{explain_txt}")?;
        return Ok(());
    }

    // EXPLAIN carries its plan outside the data batches. Render it as one result cell.
    let plan;
    let (schema, rows) = if let Some(text) = &res.explain_text {
        let field = goose_ir::Field::new("explain", goose_ir::DataType::Utf8, false);
        let column = Vector::new_constant(ScalarValue::Utf8(text.clone()), 1);
        plan = RowVector::new(Schema::new(vec![field]).into(), vec![column])
            .map_err(io::Error::other)?;
        (plan.schema.as_ref(), std::slice::from_ref(&plan))
    } else {
        (&res.schema, res.batches.as_slice())
    };
    validate_batch_widths(schema, rows)?;
    let filtered;
    let batches = if let Some(pattern) = options.table_pattern.as_deref().filter(|p| !p.is_empty())
    {
        filtered = filter_tables(schema, rows, pattern);
        filtered.as_slice()
    } else {
        rows
    };
    let format = options.format;
    match format {
        OutputFormat::Table | OutputFormat::Markdown => {
            let result = HumanRows::from_batches(batches, options.max_rows);
            let columns: Vec<_> = schema
                .fields
                .iter()
                .map(|field| {
                    let data_type = goose_control::catalog::format_data_type(&field.data_type);
                    OutputColumn::new(&field.name, &data_type)
                })
                .collect();
            render_human(
                out,
                &columns,
                &result,
                options,
                Some((res.wall_ms, &res.placement)),
            )?;
        }
        OutputFormat::Csv | OutputFormat::Tsv => {
            structured::print_delimited(out, schema, batches, options)?;
        }
        OutputFormat::Jsonl => {
            print_jsonl(out, schema, batches)?;
        }
        OutputFormat::Json => {
            let (cols, rows, total_rows, _) =
                goose_control::batches_to_json_rows(schema, batches, usize::MAX);
            let encode_report = res
                .sink_summary
                .as_ref()
                .and_then(|s| s.aggregated_encode_report(res.wall_ms));
            let mut response = json!({
                "query_id": res.query_id,
                "routing_mode": res.routing_mode,
                "wall_ms": res.wall_ms,
                "total_rows": total_rows,
                "columns": cols,
                "rows": rows,
                "sink_summary": res.sink_summary,
                "encode_report": encode_report,
                "profile": if show_profile { serde_json::to_value(&res.profile).ok() } else { None },
            });
            if let Some(id) = crate::profile::capture_id() {
                response["capture_id"] = id.into();
            }
            if options.drafts.is_some() {
                response["scratch_id"] = res.query_id.clone().into();
            }
            // Keep one complete JSON document per statement, including in scripts.
            writeln!(out, "{response}")?;
        }
    }

    if options.terminal
        && options.table_pattern.as_deref() == Some("")
        && res.total_rows == 0
        && res
            .schema
            .fields
            .first()
            .is_some_and(|field| field.name == "table_name")
    {
        out.flush()?;
        writeln!(
            err,
            "Hint: no tables in the default session; try 'SHOW TABLES FROM sample' or 'use sample.tpch'."
        )?;
    }

    if let Some(sink) = res.sink_summary.as_ref().filter(|_| {
        show_profile
            || options.expanded == crate::config::ExpandedMode::On
            || (options.explicit_format
                && matches!(
                    format,
                    OutputFormat::Csv | OutputFormat::Tsv | OutputFormat::Json
                ))
    }) {
        let mut meta = vec![
            format!("format={:?}", sink.format),
            format!("mode={:?}", sink.write_mode),
            format!("rows={}", sink.rows_written),
            format!("files={}", sink.files_written),
            format!(
                "bytes={} ({:.2} MiB)",
                sink.bytes_written,
                sink.bytes_written as f64 / (1024.0 * 1024.0)
            ),
            format!("wall={:.2} ms", res.wall_ms),
        ];
        if let Some(v) = sink.format_version {
            meta.push(format!("iceberg=v{v}"));
        }
        if let Some(sid) = sink.snapshot_id {
            meta.push(format!("snapshot_id={sid}"));
        }
        let summary = meta.join(", ");
        out.flush()?;
        writeln!(err, "ETL Sink Commit [{summary}]")?;
    }

    if show_profile && format != OutputFormat::Json {
        out.flush()?;
        let pruned_files = if res.file_counts_incomplete {
            "unknown".to_owned()
        } else {
            res.pruned_files.to_string()
        };
        let io_bytes = res
            .io_bytes
            .filter(|&n| n > 0)
            .map(|n| format!(", io_bytes={n}"))
            .unwrap_or_default();
        writeln!(
            err,
            "\nWhite-Box Profile [routing={:?}, wall={:.2} ms, rows={}, decoded_bytes={}{io_bytes}, pruned_rgs={}, pruned_files={pruned_files}]:",
            res.routing_mode, res.wall_ms, res.total_rows, res.bytes_scanned, res.pruned_row_groups
        )?;
        if let Some(ref root) = res.profile {
            profile::print_profile_node(root, TreePrefix::default(), err)?;
        }
        if let Some(ref rep) = res
            .sink_summary
            .as_ref()
            .and_then(|s| s.aggregated_encode_report(res.wall_ms))
        {
            profile::print_adaptive_encode_report(rep, err)?;
        }
    }
    err.flush()
}

/// Infers a text [`OutputFormat`] from an output file's extension.
pub(crate) fn format_from_output_path(path: &Path) -> Option<OutputFormat> {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("csv") => Some(OutputFormat::Csv),
        Some("tsv") => Some(OutputFormat::Tsv),
        Some("json") => Some(OutputFormat::Json),
        Some("jsonl" | "ndjson") => Some(OutputFormat::Jsonl),
        Some("md" | "markdown") => Some(OutputFormat::Markdown),
        _ => None,
    }
}

struct StagingFile(Option<std::path::PathBuf>);

impl Drop for StagingFile {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Writes `output` directly to a binary columnar file (`.goose` or `.parquet`) via a sibling
/// temporary file and atomic rename so failed writes never leave partial files behind.
pub(crate) fn write_binary_output(
    output: &QueryOutput,
    dest: &Path,
    fmt: &str,
) -> exn::Result<(), CliError> {
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if parent != Path::new(".") {
        std::fs::create_dir_all(parent).map_err(|e| {
            CliError::invalid_arg(format!(
                "Cannot create parent directory '{}': {e}",
                parent.display()
            ))
        })?;
    }
    let staged_path = parent.join(format!(".goose-out-{}.{fmt}", goose_io::new_run_id()));
    let mut staged = StagingFile(Some(staged_path.clone()));
    if fmt == "goose" {
        goose_io::write_goose_file(
            &staged_path,
            &output.schema,
            &output.batches,
            goose_io::GooseWriteOptions::default(),
            &[],
            goose_io::SinkWriteMode::Overwrite,
        )
        .map_err(CliError::from_io)?;
    } else if fmt == "parquet" {
        goose_io::write_adaptive_parquet_file(
            &staged_path,
            &output.schema,
            &output.batches,
            goose_io::AdaptiveEncoderConfig::default(),
        )
        .map_err(CliError::from_io)?;
    } else {
        exn::bail!(CliError::invalid_arg(format!(
            "Unsupported binary output format '{fmt}'"
        )));
    }
    std::fs::rename(&staged_path, dest).map_err(CliError::from_output)?;
    staged.0 = None;
    Ok(())
}
