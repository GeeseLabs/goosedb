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

//! Unified `goose copy <src> <dst>` supporting file ↔ file, stdio (`-`), and local/remote table
//! copies and format conversions.

mod plan;
mod text_writer;

use std::io;
use std::io::IsTerminal;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;
use plan::CopyDest;
use plan::CopyFileTarget;
use plan::CopySourceBias;
use plan::CopySourceKind;
use plan::CopyTextFormatOptions;
use plan::build_copy_options;
use plan::build_select_sql;
use plan::classify_copy_source;
use plan::classify_destination;
pub use plan::compile_copy_sql;
use plan::file_reader_expr;
use plan::format_reader_expr;
use plan::has_text_compression_suffix;
use plan::local_dataset;
use plan::local_path_or_file_uri;
use plan::local_source_expr;
use plan::reject_overlapping_dir_destination;
use plan::reject_query_source;
use plan::resolve_copy_coordinator_target;
use plan::resolve_source_dry_run;
use plan::table_dml_prefix;
use text_writer::stream_text_stdout;
use text_writer::write_batches_as_text;
use text_writer::write_batches_to_local_text_file;

use crate::cli::CopyArgs;
use crate::cli::CopyFormat;
use crate::cli::SqlArgs;
use crate::cli::SqlOptions;
use crate::client;
use crate::config;
use crate::error::CliError;
use crate::internal_sql::RelationSource;
use crate::platform::prepare_local_warehouse;
use crate::repl::ident::quote_string_literal;
use crate::stdin_sniff;

pub(crate) async fn run(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    mut args: CopyArgs,
    udf_registry: std::sync::Arc<goose_exec::UdfRegistry>,
) -> exn::Result<(), CliError> {
    args.source = crate::dataset::normalize_file_uri(&args.source)?;
    args.target = crate::dataset::normalize_file_uri(&args.target)?;
    reject_query_source(&args.source)?;
    if args
        .idempotency_key
        .as_deref()
        .is_some_and(|key| key.trim().is_empty())
    {
        exn::bail!(CliError::invalid_arg("--idempotency-key cannot be empty"));
    }
    let text_opts = CopyTextFormatOptions::from_args(&args)?;
    let settings = config::layers::Settings::load_in(ctx, &args.remote.files, false)?.file;
    let has_remote_connect = args.remote.connect.is_some()
        || config::non_empty_env_in(ctx, "GOOSE_CONNECT").is_some()
        || settings.client.connect.is_some();
    let has_catalog = args.catalog.is_some()
        || config::non_empty_env_in(ctx, "GOOSE_CATALOG").is_some()
        || settings.client.catalog.is_some();
    let has_workspace = crate::workspace::location_in(
        ctx,
        args.workspace.clone(),
        settings.client.workspace.clone(),
        crate::workspace::Fallback::new(args.no_workspace, true),
    )?
    .is_some();
    let has_table_context = has_remote_connect || has_catalog || has_workspace || args.append;

    let dest = classify_destination(&args, has_table_context)?;

    match dest {
        CopyDest::Table { quoted } => {
            run_copy_to_table(ctx, args, quoted, text_opts, udf_registry).await
        }
        CopyDest::Stdout(format) => {
            let target = CopyFileTarget {
                location: None,
                format,
                is_remote: false,
            };
            run_copy_to_file_or_stdout(ctx, args, target, text_opts, udf_registry).await
        }
        CopyDest::File {
            location,
            format,
            is_remote,
        } => {
            let target = CopyFileTarget {
                location: Some(location),
                format,
                is_remote,
            };
            run_copy_to_file_or_stdout(ctx, args, target, text_opts, udf_registry).await
        }
    }
}

async fn run_copy_to_table(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    mut args: CopyArgs,
    quoted_target: String,
    text_opts: CopyTextFormatOptions,
    udf_registry: std::sync::Arc<goose_exec::UdfRegistry>,
) -> exn::Result<(), CliError> {
    if args.compression.is_some() {
        exn::bail!(CliError::invalid_arg(
            "--compression is only supported for file destinations (parquet or goose)"
        ));
    }
    if args.to_format.is_some() {
        exn::bail!(CliError::invalid_arg(
            "--to-format is only supported for file or stdout destinations"
        ));
    }
    let prefix = table_dml_prefix(&quoted_target, args.append, args.overwrite);
    let remote_target = resolve_copy_coordinator_target(ctx, &args)?;
    let source_bias = if remote_target.is_some() {
        CopySourceBias::Remote
    } else {
        CopySourceBias::Local
    };
    let source_kind = classify_copy_source(&args, source_bias);

    if args.show_sql {
        let src_expr = resolve_source_dry_run(&args, text_opts, source_bias)?;
        let select = build_select_sql(&src_expr, args.filter.as_deref(), args.limit)?;
        return crate::output::stdout_line(format_args!("{prefix} {select};"));
    }

    let source_is_local_dir = source_kind == CopySourceKind::LocalDir;
    let is_local_upload = matches!(
        source_kind,
        CopySourceKind::Stdin | CopySourceKind::LocalFile | CopySourceKind::LocalDir
    );
    let is_remote_src = source_kind == CopySourceKind::RemoteUri;

    if is_local_upload {
        let source_path = Path::new(&args.source);
        if args.source != "-" && !source_path.is_file() && !source_is_local_dir {
            if source_path.exists() {
                crate::dataset::ensure_regular_file(source_path)?;
            }
            exn::bail!(CliError::invalid_arg(format!(
                "Source file '{}' does not exist",
                args.source
            )));
        }

        if remote_target.is_some() && (text_opts.delimiter.is_some() || !text_opts.include_headers)
        {
            exn::bail!(CliError::invalid_arg(
                "--delimiter and --no-header are not supported when uploading a local file to a remote coordinator; convert locally first or copy via SQL"
            ));
        }

        let local_data = if args.source != "-" {
            let data = local_dataset(&args)?;
            let _ = data.sql_path()?;
            Some(data)
        } else {
            None
        };
        let is_avro_file = local_data
            .as_ref()
            .is_some_and(|data| !source_is_local_dir && data.reader == "read_avro");

        // When targeting a local table with explicit CSV delimiter/header options, a directory
        // dataset, or a local Avro file (including stdin), read directly via SQL table functions
        // so options and directory/Avro semantics are preserved faithfully.
        if remote_target.is_none()
            && (text_opts.delimiter.is_some()
                || !text_opts.include_headers
                || source_is_local_dir
                || is_avro_file)
        {
            let mut _staged_stdin: Option<stdin_sniff::StagedStdin> = None;
            let reader = if args.source == "-" {
                let staged = stdin_sniff::stage_stdin_data(
                    args.from_format.map(CopyFormat::to_input_format),
                    None,
                )?;
                let detected_fmt = args
                    .from_format
                    .unwrap_or_else(|| CopyFormat::from_stdin_format(staged.format));
                let expr = format_reader_expr(
                    &staged.path().to_string_lossy(),
                    Some(detected_fmt),
                    text_opts,
                );
                _staged_stdin = Some(staged);
                expr
            } else {
                let abs = ctx
                    .absolute_path(Path::new(&args.source))
                    .map_err(|_| CliError::invalid_arg("Invalid local input path"))?;
                args.source = abs.to_string_lossy().into_owned();
                local_source_expr(&args, text_opts)?
            };
            let select = build_select_sql(&reader, args.filter.as_deref(), args.limit)?;
            let sql = SqlArgs {
                command: Some(format!("{prefix} {select}")),
                write_origin: args.write_origin,
                idempotency_key: args.idempotency_key,
                options: SqlOptions {
                    remote: args.remote,
                    workspace: args.workspace,
                    no_workspace: args.no_workspace,
                    profile: args.profile,
                    catalog: args.catalog,
                    ..Default::default()
                },
                ..Default::default()
            };
            return crate::sql::run_sql_with_upload(ctx, sql, None, None, udf_registry).await;
        }

        let mut _staged_stdin: Option<stdin_sniff::StagedStdin> = None;
        let mut _packed: Option<tempfile::NamedTempFile> = None;
        let (upload_src, fmt) = if source_is_local_dir {
            let data = local_data.expect("local directory validated above");
            if args.append && matches!(data.reader, "read_csv" | "read_tsv") {
                // Keep raw CSV/TSV directory so `run_sql_with_upload` describes the remote target
                // table and stages a typed Parquet file preserving VARCHAR/DECIMAL columns.
                let text_fmt = if data.reader == "read_tsv" {
                    CopyFormat::Tsv
                } else {
                    CopyFormat::Csv
                };
                (args.source.clone(), text_fmt)
            } else {
                let file = data.pack()?;
                let upload = file.path().to_string_lossy().into_owned();
                _packed = Some(file);
                (upload, CopyFormat::Goose)
            }
        } else if is_avro_file {
            let data = local_data.expect("local avro file validated above");
            let file = data.pack()?;
            let upload = file.path().to_string_lossy().into_owned();
            _packed = Some(file);
            (upload, CopyFormat::Goose)
        } else if args.source == "-" {
            let staged = stdin_sniff::stage_stdin_data(
                args.from_format.map(CopyFormat::to_input_format),
                None,
            )?;
            let detected_fmt = args
                .from_format
                .unwrap_or_else(|| CopyFormat::from_stdin_format(staged.format));
            let staged_path = staged.path().to_string_lossy().into_owned();
            _staged_stdin = Some(staged);
            (staged_path, detected_fmt)
        } else {
            let fmt = crate::sql::copy_upload_input_format(&args.source, args.from_format)?;
            (args.source.clone(), fmt)
        };

        let tail = build_select_sql(
            &RelationSource::table("__goose_upload")?,
            args.filter.as_deref(),
            args.limit,
        )?;
        let sql = SqlArgs {
            command: Some(format!("{prefix} {tail}")),
            inputs: vec![format!("__goose_upload={upload_src}")],
            write_origin: args.write_origin,
            idempotency_key: args.idempotency_key,
            options: SqlOptions {
                remote: args.remote,
                workspace: args.workspace,
                no_workspace: args.no_workspace,
                profile: args.profile,
                catalog: args.catalog,
                ..Default::default()
            },
            ..Default::default()
        };
        return crate::sql::run_sql_with_upload(
            ctx,
            sql,
            Some(fmt),
            args.append.then_some(quoted_target.as_str()),
            udf_registry,
        )
        .await;
    }

    // Table -> Table or Remote URI -> Table (local or via --connect)
    let src_expr = if is_remote_src {
        file_reader_expr(&args, text_opts)
    } else {
        RelationSource::table(&args.source)?
    };
    let tail = build_select_sql(&src_expr, args.filter.as_deref(), args.limit)?;
    let sql = SqlArgs {
        command: Some(format!("{prefix} {tail}")),
        write_origin: args.write_origin,
        idempotency_key: args.idempotency_key,
        options: SqlOptions {
            remote: args.remote,
            workspace: args.workspace,
            no_workspace: args.no_workspace,
            profile: args.profile,
            catalog: args.catalog,
            ..Default::default()
        },
        ..Default::default()
    };
    crate::sql::run_sql_with_upload(ctx, sql, None, None, udf_registry).await
}

async fn run_copy_to_file_or_stdout(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    args: CopyArgs,
    dst: CopyFileTarget,
    text_opts: CopyTextFormatOptions,
    udf_registry: std::sync::Arc<goose_exec::UdfRegistry>,
) -> exn::Result<(), CliError> {
    let to_stdout = dst.location.is_none();

    if let Some(ref dst_loc) = dst.location
        && matches!(dst.format, CopyFormat::Tsv | CopyFormat::Json)
        && has_text_compression_suffix(dst_loc)
    {
        exn::bail!(CliError::invalid_arg(
            "Compressed .gz/.zst output is supported for csv and jsonl destinations (or use --compression with parquet/goose)"
        ));
    }

    if dst.is_remote && dst.format == CopyFormat::Json {
        exn::bail!(CliError::invalid_arg(
            "Remote JSON array output is not supported; use a .jsonl destination or pass --to-format jsonl"
        ));
    }

    // Check if `--connect` routes source reads through a remote coordinator. Local file <->
    // file/URI copies stay local even when GOOSE_CONNECT or [client].connect is set unless
    // `--connect` is explicitly passed on the command line.
    let remote_target = if args.remote.connect.is_some() {
        resolve_copy_coordinator_target(ctx, &args)?
    } else {
        let ambient_src_is_local = matches!(
            classify_copy_source(&args, CopySourceBias::AmbientRemoteProbe),
            CopySourceKind::Stdin | CopySourceKind::LocalFile | CopySourceKind::LocalDir
        );
        if !ambient_src_is_local {
            resolve_copy_coordinator_target(ctx, &args)?
        } else {
            if args.remote.token.is_some() || args.remote.token_file.is_some() {
                exn::bail!(CliError::invalid_arg(
                    "Explicit credentials require --connect (-C) to select a coordinator"
                ));
            }
            None
        }
    };
    let source_bias = if remote_target.is_some() {
        CopySourceBias::Remote
    } else {
        CopySourceBias::Local
    };
    let source_kind = classify_copy_source(&args, source_bias);
    let src_is_local = matches!(
        source_kind,
        CopySourceKind::Stdin | CopySourceKind::LocalFile | CopySourceKind::LocalDir
    );

    if remote_target.is_some() && src_is_local {
        exn::bail!(CliError::invalid_arg(
            "Remote --connect copy to a file requires a remote table or URI source, not a local file, directory, or stdin"
        ));
    }

    if args.show_sql {
        let src_expr = resolve_source_dry_run(&args, text_opts, source_bias)?;
        let plan = compile_copy_sql(&args, &src_expr, dst.location.as_deref(), dst.format)?;
        let sql = plan.copy_sql.unwrap_or(plan.select_sql);
        return crate::output::stdout_line(format_args!("{sql};"));
    }

    if to_stdout && dst.format.is_binary() && io::stdout().is_terminal() && !args.force {
        exn::bail!(CliError::invalid_arg(
            "Refusing to write raw binary output to a terminal; redirect stdout or pass --force"
        ));
    }

    if let Some(ref dst_loc) = dst.location
        && !dst.is_remote
        && !args.overwrite
        && Path::new(dst_loc).exists()
    {
        exn::bail!(CliError::invalid_arg(format!(
            "Destination '{dst_loc}' already exists; pass --overwrite to replace it"
        )));
    }

    if let Some(target) = remote_target {
        return run_remote_copy_to_file(ctx, args, target, dst, text_opts, udf_registry).await;
    }

    if args.idempotency_key.is_some() {
        exn::bail!(CliError::invalid_arg(
            "--idempotency-key applies to remote jobs; select a coordinator with --connect (-C) <TARGET>"
        ));
    }

    // Pure local file / stdin / stdout copies that do not reference a workspace catalog relation
    // or remote URI must not auto-discover an untrusted `./Goosefile.toml` in the working
    // directory (which would confine paths to CWD, reject stdin, and mark the session read-only).
    let pure_local_file_or_stdio = !dst.is_remote && args.catalog.is_none() && src_is_local;
    let selection = crate::workspace::WorkspaceSelection {
        files: &args.remote.files,
        workspace: args.workspace.as_deref(),
        no_workspace: args.no_workspace,
        profile: args.profile.as_deref(),
    };
    let opts = selection
        .local_options_in(ctx, !pure_local_file_or_stdio)
        .await?
        .with_udf_registry(udf_registry);

    let mut _staged_stdin: Option<stdin_sniff::StagedStdin> = None;
    let source_expr = match source_kind {
        CopySourceKind::Stdin => {
            if opts
                .trust_posture
                .as_ref()
                .is_some_and(|p| *p != goose_io::workspace::TrustPosture::TrustedHost)
            {
                exn::bail!(CliError::new(
                    goose_ir::ErrorCode::AccessDenied,
                    "Untrusted workspaces cannot use stdin",
                ));
            }
            let staged = stdin_sniff::stage_stdin_data(
                args.from_format.map(CopyFormat::to_input_format),
                None,
            )?;
            let fmt = args
                .from_format
                .unwrap_or_else(|| CopyFormat::from_stdin_format(staged.format));
            let expr = if text_opts.delimiter.is_some() || !text_opts.include_headers {
                format_reader_expr(&staged.path().to_string_lossy(), Some(fmt), text_opts)
            } else {
                staged.source_sql.clone()
            };
            _staged_stdin = Some(staged);
            expr
        }
        CopySourceKind::RemoteUri => file_reader_expr(&args, text_opts),
        CopySourceKind::LocalDir => {
            if let Some(ref dst_loc) = dst.location
                && let Some(dst_local) = local_path_or_file_uri(dst_loc)
            {
                reject_overlapping_dir_destination(Path::new(&args.source), &dst_local)?;
            }
            local_source_expr(&args, text_opts)?
        }
        CopySourceKind::LocalFile => {
            let exists = Path::new(&args.source)
                .try_exists()
                .map_err(|e| CliError::invalid_arg(format!("Cannot read source: {e}")))?;
            if !exists {
                exn::bail!(CliError::invalid_arg(format!(
                    "Source file '{}' does not exist",
                    args.source
                )));
            }
            local_source_expr(&args, text_opts)?
        }
        CopySourceKind::Table => RelationSource::table(&args.source)?,
    };

    let settings_file = config::layers::Settings::load_in(ctx, &args.remote.files, false)?.file;
    let warehouse = args
        .catalog
        .clone()
        .or_else(|| config::non_empty_env_in(ctx, "GOOSE_CATALOG"))
        .or(settings_file.client.catalog);
    prepare_local_warehouse(warehouse.as_deref(), true)?;

    let db = Database::open(warehouse.as_deref().unwrap_or(":memory:"), opts)
        .map_err(CliError::from_dataframe)?;

    execute_local_db_copy(&db, &args, &source_expr, &dst, text_opts)
}

async fn run_remote_copy_to_file(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    args: CopyArgs,
    target: config::CoordinatorTarget,
    dst: CopyFileTarget,
    text_opts: CopyTextFormatOptions,
    udf_registry: std::sync::Arc<goose_exec::UdfRegistry>,
) -> exn::Result<(), CliError> {
    let selection = crate::workspace::WorkspaceSelection {
        files: &args.remote.files,
        workspace: args.workspace.as_deref(),
        no_workspace: args.no_workspace,
        profile: args.profile.as_deref(),
    };
    let mut remote =
        selection
            .connect_in(ctx, &target)
            .await?
            .with_job_options(client::JobOptions {
                write_origin: args.write_origin.clone(),
                idempotency_key: args.idempotency_key.clone(),
            });

    let source_kind = classify_copy_source(&args, CopySourceBias::Remote);
    if matches!(
        source_kind,
        CopySourceKind::Stdin | CopySourceKind::LocalFile | CopySourceKind::LocalDir
    ) {
        exn::bail!(CliError::invalid_arg(
            "Remote --connect copy to a file requires a remote table or URI source, not a local file, directory, or stdin"
        ));
    }
    let src_expr = if source_kind == CopySourceKind::RemoteUri {
        file_reader_expr(&args, text_opts)
    } else {
        RelationSource::table(&args.source)?
    };

    if dst.is_remote {
        let plan = compile_copy_sql(&args, &src_expr, dst.location.as_deref(), dst.format)?;
        let copy_sql = plan.copy_sql.expect("remote URI produces COPY SQL");
        let cancel = AtomicBool::new(false);
        remote
            .execute_structured(&copy_sql, &cancel, &mut |_, _, _| {})
            .await?;
        return Ok(());
    }

    // Fetch query results from the remote coordinator, then materialize locally in the requested
    // format (including binary Parquet/Goose, compressed text, TSV, JSON, JSONL, or stdout).
    let plan = compile_copy_sql(&args, &src_expr, None, dst.format)?;
    let cancel = AtomicBool::new(false);
    let output = match remote
        .execute_structured(&plan.select_sql, &cancel, &mut |_, _, _| {})
        .await?
    {
        client::RemoteStructuredOutcome::Output(out) => *out,
        client::RemoteStructuredOutcome::Message(_) => {
            exn::bail!(CliError::invalid_arg(
                "Remote copy source did not return a query result"
            ));
        }
    };

    let needs_engine_writer = dst.format.is_binary()
        || dst
            .location
            .as_deref()
            .is_some_and(has_text_compression_suffix);

    if !needs_engine_writer {
        if let Some(ref dst_loc) = dst.location {
            write_batches_to_local_text_file(
                Path::new(dst_loc),
                &output.schema,
                &output.batches,
                dst.format,
                text_opts,
                args.overwrite,
            )?;
        } else {
            let mut out = io::BufWriter::with_capacity(64 * 1024, io::stdout().lock());
            write_batches_as_text(
                &mut out,
                &output.schema,
                &output.batches,
                dst.format,
                text_opts,
            )?;
            out.flush().map_err(CliError::from_output)?;
        }
        return Ok(());
    }

    // Stage remote result as a temporary local `.goose` file and invoke the local engine's
    // `COPY (...) TO ...` so every binary codec and compression option stays single-sourced.
    let tmp_dir = tempfile::Builder::new()
        .prefix(".goose-copy-remote-")
        .tempdir()
        .map_err(crate::repl::output_error)?;
    crate::drilldown::save(ctx, tmp_dir.path(), &output).map_err(crate::repl::output_error)?;
    let staged_goose = tmp_dir.path().join(format!("{}.goose", output.query_id));
    let staged_src = RelationSource::file(&staged_goose.to_string_lossy(), Some("read_goose"));
    let db = Database::open(
        ":memory:",
        DatabaseOptions::default().with_udf_registry(udf_registry),
    )
    .map_err(CliError::from_dataframe)?;
    // Filter and limit were already applied remotely on the coordinator.
    let local_args = CopyArgs {
        filter: None,
        limit: None,
        ..args
    };
    let local_dst = CopyFileTarget {
        is_remote: false,
        ..dst
    };
    execute_local_db_copy(&db, &local_args, &staged_src, &local_dst, text_opts)
}

fn query_local_copy_db(
    db: &std::sync::Arc<Database>,
    write_origin: Option<&crate::cli::WriteOriginArg>,
    sql: &str,
) -> exn::Result<goose_dataframe::QueryStream, CliError> {
    let session = db
        .session(goose_dataframe::SessionOptions::default())
        .map_err(CliError::from_dataframe)?;
    if let Some(origin) = write_origin {
        session.set_write_origin(origin.to_wire());
    }
    session.query(sql, &[]).map_err(CliError::from_dataframe)
}

fn execute_local_db_copy(
    db: &std::sync::Arc<Database>,
    args: &CopyArgs,
    source_expr: &RelationSource,
    dst: &CopyFileTarget,
    text_opts: CopyTextFormatOptions,
) -> exn::Result<(), CliError> {
    if let Some(ref dst_loc) = dst.location {
        if !dst.is_remote && matches!(dst.format, CopyFormat::Tsv | CopyFormat::Json) {
            let plan = compile_copy_sql(args, source_expr, None, dst.format)?;
            let mut stream = query_local_copy_db(db, args.write_origin.as_ref(), &plan.select_sql)?;
            let schema = stream.schema().clone();
            let dst_path = Path::new(dst_loc);
            let parent = dst_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            let temp = tempfile::Builder::new()
                .prefix(".goose-copy-")
                .tempfile_in(parent)
                .map_err(crate::repl::output_error)?;
            {
                let mut writer = io::BufWriter::with_capacity(64 * 1024, temp.as_file());
                stream_text_stdout(&mut writer, &schema, &mut stream, dst.format, text_opts)?;
                writer.flush().map_err(CliError::from_output)?;
            }
            if args.overwrite {
                temp.persist(dst_path)
                    .map_err(|e| CliError::from_output(e.error))?;
            } else {
                temp.persist_noclobber(dst_path)
                    .map_err(|e| CliError::from_output(e.error))?;
            }
            return Ok(());
        }
        let plan = compile_copy_sql(args, source_expr, Some(dst_loc), dst.format)?;
        let sql = plan.copy_sql.expect("destination path produces COPY SQL");
        let mut stream = query_local_copy_db(db, args.write_origin.as_ref(), &sql)?;
        while stream
            .next_batch()
            .map_err(CliError::from_dataframe)?
            .is_some()
        {}
        return Ok(());
    }

    if dst.format.is_binary() {
        let suffix = match dst.format {
            CopyFormat::Parquet => ".parquet",
            CopyFormat::Goose => ".goose",
            _ => unreachable!(),
        };
        let temp = tempfile::Builder::new()
            .prefix(".goose-copy-")
            .suffix(suffix)
            .tempfile()
            .map_err(crate::repl::output_error)?;
        let temp_path = temp
            .path()
            .to_str()
            .ok_or_else(|| CliError::invalid_arg("Temporary path is not valid UTF-8"))?
            .to_owned();
        let copy_opts = build_copy_options(
            dst.format,
            text_opts,
            args.compression.as_deref(),
            true,
            true,
        )?;
        let plan = compile_copy_sql(args, source_expr, None, dst.format)?;
        let target = quote_string_literal(&temp_path);
        let copy_sql = format!("COPY ({}) TO {target} WITH ({copy_opts})", plan.select_sql);
        let mut stream = query_local_copy_db(db, args.write_origin.as_ref(), &copy_sql)?;
        while stream
            .next_batch()
            .map_err(CliError::from_dataframe)?
            .is_some()
        {}
        let mut file = std::fs::File::open(temp.path()).map_err(crate::repl::output_error)?;
        let mut out = io::stdout().lock();
        io::copy(&mut file, &mut out).map_err(CliError::from_output)?;
        out.flush().map_err(CliError::from_output)?;
        return Ok(());
    }

    let plan = compile_copy_sql(args, source_expr, None, dst.format)?;
    let mut stream = query_local_copy_db(db, args.write_origin.as_ref(), &plan.select_sql)?;
    let schema = stream.schema().clone();
    let mut out = io::BufWriter::with_capacity(64 * 1024, io::stdout().lock());
    stream_text_stdout(&mut out, &schema, &mut stream, dst.format, text_opts)?;
    out.flush().map_err(CliError::from_output)?;
    Ok(())
}
