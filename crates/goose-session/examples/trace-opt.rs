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

//! Diagnostic CLI for tracing logical optimizer passes (`cargo x trace-opt "<SQL>"`).

use std::env;
use std::fs;
use std::process::ExitCode;

use goose_lakehouse::workspace::TrustPosture;
use goose_optimizer::Optimizer;
use goose_optimizer::TraceOptions;
use goose_session::SessionContext;

const USAGE: &str = "\
Usage: cargo x trace-opt [OPTIONS] <SQL>
       cargo x trace-opt [OPTIONS] --file <path.sql>

Trace logical optimization passes for a SQL query (initial -> [pass + facts] -> final).
If <SQL> contains multiple semicolon-separated statements, leading DDL/DML statements
execute first as setup and the final statement is traced.

Options:
  --setup <SQL>                Execute setup SQL statements before tracing (repeatable)
  --setup-file <path.sql>      Execute setup SQL file before tracing (repeatable)
  --file <path.sql>            Read SQL script from file
  --tpch <sf>                  Mount built-in TPC-H sample dataset at scale factor <sf>
  --tpcds <sf>                 Mount built-in TPC-DS sample dataset at scale factor <sf>
  --all-passes                 Print unchanged and skipped passes in addition to applied passes
  --facts                      Annotate plan trees with derived LogicalProperties facts
  --verify, --verify-each      Verify plan & canonical invariants on input, after every applied pass, and on output
  --stop-on-verify-error       Halt optimization immediately after the first failing pass (implies --verify)
  --why-not <rule|all>         Explain why <rule> (or every unchanged rule) did not fire
  --without-rule <name>        Skip one named optimizer rule across all stages
  --workers <n>                Worker count for topology-aware JoinReorder (default: 1)
  --broadcast-threshold <B>    Broadcast byte threshold for JoinReorder (default: 0)
  --physical                   Also render the final Physical Plan tree
  -h, --help                   Show this help";

struct CliArgs {
    sql: Option<String>,
    file: Option<String>,
    setup_sqls: Vec<String>,
    tpch_sf: Option<String>,
    tpcds_sf: Option<String>,
    without_rule: Option<String>,
    workers: usize,
    broadcast_threshold: u64,
    show_physical: bool,
    trace_options: TraceOptions,
    show_help: bool,
}

impl Default for CliArgs {
    fn default() -> Self {
        Self {
            sql: None,
            file: None,
            setup_sqls: Vec::new(),
            tpch_sf: None,
            tpcds_sf: None,
            without_rule: None,
            workers: 1,
            broadcast_threshold: 0,
            show_physical: false,
            trace_options: TraceOptions::default(),
            show_help: false,
        }
    }
}

fn next_value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("missing value for {flag}\n\n{USAGE}"))
}

fn parse_args(args: impl IntoIterator<Item = String>) -> Result<CliArgs, String> {
    let mut cli = CliArgs::default();
    let mut iter = args.into_iter();
    let mut positionals = Vec::new();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                cli.show_help = true;
                return Ok(cli);
            }
            "--all-passes" => cli.trace_options.all_passes = true,
            "--facts" => cli.trace_options.include_facts = true,
            "--verify" | "--verify-each" | "-verify-each" => {
                cli.trace_options.verify_each_pass = true;
            }
            "--stop-on-verify-error" => {
                cli.trace_options.verify_each_pass = true;
                cli.trace_options.stop_on_verify_error = true;
            }
            "--physical" => cli.show_physical = true,
            "--why-not" => {
                cli.trace_options.why_not_rule = Some(next_value(&mut iter, "--why-not")?);
            }
            "--without-rule" => {
                cli.without_rule = Some(next_value(&mut iter, "--without-rule")?);
            }
            "--setup" => {
                cli.setup_sqls.push(next_value(&mut iter, "--setup")?);
            }
            "--setup-file" => {
                let path = next_value(&mut iter, "--setup-file")?;
                let content = fs::read_to_string(&path)
                    .map_err(|e| format!("failed to read --setup-file {path}: {e}"))?;
                cli.setup_sqls.push(content);
            }
            "--file" | "-f" => {
                cli.file = Some(next_value(&mut iter, &arg)?);
            }
            "--tpch" => {
                cli.tpch_sf = Some(next_value(&mut iter, "--tpch")?);
            }
            "--tpcds" => {
                cli.tpcds_sf = Some(next_value(&mut iter, "--tpcds")?);
            }
            "--workers" => {
                let raw = next_value(&mut iter, "--workers")?;
                cli.workers = raw
                    .parse::<usize>()
                    .map_err(|e| format!("invalid --workers {raw:?}: {e}"))?
                    .max(1);
            }
            "--broadcast-threshold" => {
                let raw = next_value(&mut iter, "--broadcast-threshold")?;
                cli.broadcast_threshold = raw
                    .parse::<u64>()
                    .map_err(|e| format!("invalid --broadcast-threshold {raw:?}: {e}"))?;
            }
            "--" => {
                positionals.extend(iter);
                break;
            }
            other if other.starts_with('-') => {
                return Err(format!("unknown option: {other}\n\n{USAGE}"));
            }
            _ => positionals.push(arg),
        }
    }
    if !positionals.is_empty() {
        cli.sql = Some(positionals.join(" "));
    }
    Ok(cli)
}

fn run_setup_script(ctx: &mut SessionContext, script: &str) -> Result<(), String> {
    for stmt in goose_sql::split_sql_statements(script) {
        let trimmed = stmt.trim();
        if trimmed.is_empty() {
            continue;
        }
        ctx.execute_etl_sql(trimmed)
            .map_err(|e| format!("setup statement failed ({trimmed}): {e}"))?;
    }
    Ok(())
}

fn execute(cli: CliArgs) -> Result<bool, String> {
    if cli.show_help {
        println!("{USAGE}");
        return Ok(true);
    }

    let script = match (&cli.sql, &cli.file) {
        (Some(sql), None) => sql.clone(),
        (None, Some(path)) => {
            fs::read_to_string(path).map_err(|e| format!("failed to read --file {path}: {e}"))?
        }
        (Some(_), Some(_)) => {
            return Err(format!("pass either <SQL> or --file, not both\n\n{USAGE}"));
        }
        (None, None) => return Err(format!("missing <SQL> or --file\n\n{USAGE}")),
    };

    let mut ctx = SessionContext::new();
    if let Some(sf) = &cli.tpch_sf {
        ctx.apply_workspace_text(
            &format!(
                "[catalogs.tpch]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = {sf}\n\n[defaults]\ncatalog = \"tpch\"\n"
            ),
            TrustPosture::TrustedHost,
        )
        .map_err(|e| format!("failed to mount TPC-H sample (sf={sf}): {e}"))?;
    }
    if let Some(sf) = &cli.tpcds_sf {
        ctx.apply_workspace_text(
            &format!(
                "[catalogs.tpcds]\ntype = \"sample\"\ndataset = \"tpcds\"\nsf = {sf}\n\n[defaults]\ncatalog = \"tpcds\"\n"
            ),
            TrustPosture::TrustedHost,
        )
        .map_err(|e| format!("failed to mount TPC-DS sample (sf={sf}): {e}"))?;
    }
    for setup in &cli.setup_sqls {
        run_setup_script(&mut ctx, setup)?;
    }

    let statements: Vec<String> = goose_sql::split_sql_statements(&script)
        .into_iter()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect();
    let Some((target_sql, leading)) = statements.split_last() else {
        return Err("no SQL statement to trace".to_owned());
    };
    for stmt in leading {
        ctx.execute_etl_sql(stmt)
            .map_err(|e| format!("leading statement failed ({stmt}): {e}"))?;
    }

    let bound = ctx
        .query_logical_plan(target_sql)
        .map_err(|e| format!("failed to bind query: {e}"))?;
    ctx.prepare_statistics(&bound)
        .map_err(|e| format!("failed to prepare table statistics: {e}"))?;

    let mut optimizer = Optimizer::for_worker_pool(cli.workers, cli.broadcast_threshold);
    if let Some(rule) = cli.without_rule {
        optimizer = optimizer.without_rule(rule);
    }

    let result = optimizer
        .optimize_with_trace_options((*bound).clone(), Some(&ctx), &cli.trace_options)
        .map_err(|e| format!("optimization failed: {e}"))?;

    print!("{}", result.render_trace(&cli.trace_options));

    if cli.show_physical {
        let physical = ctx
            .physical_plan_display_for_optimized(&result.plan, cli.workers)
            .map_err(|e| format!("physical planning failed: {e}"))?;
        println!("\n== Physical Plan ==\n{physical}");
    }

    if cli.trace_options.verify_each_pass
        && let Some((pass, err)) = result.first_verify_error()
    {
        eprintln!("plan verification failed at {pass}: {err}");
        return Ok(false);
    }

    Ok(true)
}

fn main() -> ExitCode {
    let args = env::args().skip(1);
    match parse_args(args).and_then(execute) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(msg) => {
            eprintln!("{msg}");
            ExitCode::FAILURE
        }
    }
}
