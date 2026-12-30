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

use api::cli::Command;
use api::cli::JobCommand;
use api::cli::WorkerOutputFormat;
use api::cli::WriteOriginArg;
use api::cli::parse_cli_from;
use api::config::ServerConfigFile;
use api::job::render_job_detail;
use api::job::render_job_table;
use goose_cli::test_utils as api;
use serde_json::json;

#[test]
fn job_table_formats_empty_complete_and_truncated_listings() {
    assert_eq!(render_job_table(&json!({ "jobs": [] })), "No jobs.\n");

    let long_sql = format!("SELECT\n  {}\nFROM sample.tpch.orders", "x, ".repeat(30));
    let listing = json!({
        "total_count": 5,
        "returned_count": 2,
        "truncated": true,
        "jobs": [
            {
                "job_id": "job_alpha",
                "state": "SUCCEEDED",
                "wall_ms": 12.34,
                "total_rows": 42,
                "bytes_scanned": 2048,
                "sql": "SELECT 1\n  AS n"
            },
            {
                "job_id": "job_beta",
                "state": "RUNNING",
                "total_rows": 0,
                "sql": long_sql
            }
        ]
    });
    let rendered = render_job_table(&listing);
    let lines: Vec<&str> = rendered.lines().collect();
    assert!(lines[0].starts_with("JOB_ID"), "{rendered}");
    assert!(
        lines[0].contains("STATE")
            && lines[0].contains("WALL")
            && lines[0].contains("SCANNED")
            && lines[0].ends_with("SQL"),
        "{rendered}"
    );
    assert!(
        lines[1].contains("job_alpha")
            && lines[1].contains("SUCCEEDED")
            && lines[1].contains("12.3ms")
            && lines[1].contains("2.0 KiB")
            && lines[1].ends_with("SELECT 1 AS n"),
        "{rendered}"
    );
    assert!(
        lines[2].contains("job_beta") && lines[2].contains("RUNNING") && lines[2].ends_with('…'),
        "{rendered}"
    );
    assert_eq!(lines[3], "(2 of 5 jobs shown)", "{rendered}");
}

#[test]
fn write_origin_idempotency_and_job_list_flags_parse_across_cli_forms() {
    assert_eq!(
        WriteOriginArg::parse("adhoc").unwrap().to_json(),
        json!("adhoc")
    );
    assert_eq!(
        WriteOriginArg::parse(" OVERRIDE ").unwrap().to_json(),
        json!("override")
    );
    assert_eq!(
        WriteOriginArg::parse("managed:gooseflow")
            .unwrap()
            .to_json(),
        json!({ "managed": "gooseflow" })
    );
    for invalid in ["", "   ", "managed", "managed:", "managed:   ", "system:x"] {
        assert!(
            WriteOriginArg::parse(invalid).is_err(),
            "expected invalid write origin for {invalid:?}"
        );
    }

    let shorthand = parse_cli_from([
        "goose",
        "-C",
        "prod",
        "--token-file",
        "maint.tok",
        "--write-origin",
        "managed:gooseflow",
        "--idempotency-key",
        "daily-2026-12-27",
        "OPTIMIZE TABLE lake.core.daily_kpi",
    ])
    .unwrap();
    let Command::Sql(sql) = shorthand.command else {
        panic!("expected sql command");
    };
    assert_eq!(
        sql.write_origin,
        Some(WriteOriginArg::Managed("gooseflow".to_owned()))
    );
    assert_eq!(sql.idempotency_key.as_deref(), Some("daily-2026-12-27"));
    assert_eq!(
        sql.sql.as_deref(),
        Some("OPTIMIZE TABLE lake.core.daily_kpi")
    );

    let job_ls = parse_cli_from(["goose", "-C", "prod", "job", "list", "--format", "table"])
        .expect("job list --format table");
    let Command::Job(job_args) = job_ls.command else {
        panic!("expected job command");
    };
    assert_eq!(job_args.remote.connect.as_deref(), Some("prod"));
    assert!(matches!(
        job_args.operation,
        JobCommand::Ls {
            format: Some(WorkerOutputFormat::Table)
        }
    ));

    let job_show = parse_cli_from([
        "goose", "-C", "prod", "-v", "job", "show", "job_01", "--format", "table",
    ])
    .expect("job show --format table");
    let Command::Job(show_args) = job_show.command else {
        panic!("expected job command");
    };
    assert!(show_args.verbose);
    assert!(matches!(
        show_args.operation,
        JobCommand::Show {
            ref reference,
            format: Some(WorkerOutputFormat::Table),
        } if reference == "job_01"
    ));

    let agent_show = parse_cli_from(["goose", "--agent", "job", "status", "@last"])
        .expect("goose --agent job status @last");
    let Command::Job(agent_job) = agent_show.command else {
        panic!("expected job command");
    };
    assert!(agent_job.agent);
}

#[test]
fn job_detail_table_renders_summary_error_and_verbose_explain() {
    let record = json!({
        "job_id": "job_019abc",
        "state": "FAILED",
        "owner_subject": "alice",
        "tenant_id": "analytics",
        "write_origin": { "managed": "gooseflow" },
        "routing_mode": "LOCAL_SCALE_UP",
        "stage_execution_mode": "batch",
        "wall_ms": 18.44,
        "total_rows": 120,
        "bytes_scanned": 4096,
        "progress": { "completed_scan_bytes": 2048 },
        "sql": "SELECT *\nFROM lake.core.sales",
        "error_code": "TABLE_NOT_FOUND",
        "error": "Table 'lake.core.sales' not found",
        "physical_plan": "TableScan [lake.core.sales]"
    });

    let compact = render_job_detail(&record, false);
    for expected in [
        "job_id        job_019abc",
        "state         FAILED",
        "owner         alice",
        "tenant        analytics",
        "write_origin  managed:gooseflow",
        "routing       LOCAL_SCALE_UP (batch)",
        "wall          18.4ms",
        "rows          120",
        "scanned       4.0 KiB",
        "io_bytes      2.0 KiB",
        "sql           SELECT *\n              FROM lake.core.sales",
        "error         [TABLE_NOT_FOUND] Table 'lake.core.sales' not found",
    ] {
        assert!(
            compact.contains(expected),
            "missing {expected:?} in:\n{compact}"
        );
    }
    assert!(!compact.contains("explain"), "{compact}");

    let verbose = render_job_detail(&record, true);
    assert!(
        verbose.contains("explain       Physical Plan:\n              TableScan [lake.core.sales]"),
        "{verbose}"
    );
}

#[test]
fn static_auth_tokens_default_tenant_to_default_when_omitted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("goose.toml");
    std::fs::write(
        &path,
        r#"
[[auth.tokens]]
subject = "single-tenant-admin"
token = "secret-1"

[[auth.tokens]]
subject = "team-reader"
tenant = "analytics"
token = "secret-2"
"#,
    )
    .unwrap();
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let parsed = ServerConfigFile::load_from_path(&host, &path).unwrap();
    assert_eq!(parsed.auth.tokens.len(), 2);
    assert_eq!(parsed.auth.tokens[0].tenant, "default");
    assert_eq!(parsed.auth.tokens[1].tenant, "analytics");
}
