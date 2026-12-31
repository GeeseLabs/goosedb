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

use api::cli::OutputFormat;
use api::output::*;
use goose_cli::test_utils as api;
use unicode_width::UnicodeWidthStr;

fn render(
    format: OutputFormat,
    columns: &[OutputColumn],
    rows: &HumanRows<'_>,
    options: impl FnOnce(&mut RenderOptions),
) -> String {
    let ctx = goose_ir::GlobalContext::isolated().build();
    render_in(&ctx, format, columns, rows, options)
}

fn render_in(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    format: OutputFormat,
    columns: &[OutputColumn],
    rows: &HumanRows<'_>,
    options: impl FnOnce(&mut RenderOptions),
) -> String {
    let mut out = Vec::new();
    let mut settings = RenderOptions::new(ctx, format);
    options(&mut settings);
    render_human(
        &mut out,
        columns,
        rows,
        &settings,
        Some((1.84, &Placement::Local)),
    )
    .unwrap();
    String::from_utf8(out).unwrap()
}

#[test]
fn grids_align_unicode_numbers_and_visible_control_escapes() {
    let columns = [
        OutputColumn::new("名", "UTF8"),
        OutputColumn::new("n", "INT64"),
        OutputColumn::new("a|b", "BOOLEAN"),
    ];
    let mut rows = HumanRows::new(0);
    rows.push(|| vec![Some("漢👩‍💻\n\r\t".into()), Some("1".into()), None]);
    rows.push(|| vec![Some("山".into()), Some("12345".into()), Some("true".into())]);

    // `table` renders Unicode box on TTY (unless `--ascii`) and ASCII grid otherwise.
    for (format, terminal, ascii) in [
        (OutputFormat::Table, true, false),
        (OutputFormat::Table, false, false),
        (OutputFormat::Table, true, true),
        (OutputFormat::Markdown, false, false),
    ] {
        let grid = render(format, &columns, &rows, |opts| {
            opts.terminal = terminal;
            opts.ascii = ascii;
            opts.color = false;
            opts.null_value = Some("·空".to_owned());
            opts.max_width = 80;
        });
        assert!(grid.contains(r"漢👩‍💻\n\r\t"), "{grid}");
        assert!(grid.contains("    1 "), "{grid}");
        assert!(grid.contains("·空"), "{grid}");
        assert!(grid.contains("12345 "), "{grid}");
        let widths: Vec<_> = grid
            .lines()
            .filter(|line| line.starts_with(['┌', '│', '├', '└', '+', '|']))
            .map(|line| line.width())
            .collect();
        assert!(widths.iter().all(|width| *width == widths[0]), "{grid}");
        if format == OutputFormat::Table && terminal && !ascii {
            assert!(grid.contains('┌'), "{grid}");
        } else if format == OutputFormat::Table {
            assert!(grid.contains('+'), "{grid}");
            assert!(!grid.contains('┌'), "{grid}");
        }
        if format == OutputFormat::Markdown {
            assert!(grid.contains(r"a\|b"), "{grid}");
            assert!(grid.contains("----:"), "{grid}");
        }
    }
    let enabled = goose_ir::GlobalContext::isolated().build();
    let grid = render_in(&enabled, OutputFormat::Table, &columns, &rows, |opts| {
        opts.terminal = true;
        opts.max_width = 80;
    });
    assert!(grid.contains("\x1b[1m名\x1b[0m"));
    assert!(grid.contains("\x1b[2mvarchar\x1b[0m"));
    assert!(grid.contains("\x1b[2mNULL\x1b[0m"));
    let empty_no_color = goose_ir::GlobalContext::isolated()
        .env("NO_COLOR", "")
        .build();
    assert!(api::repl::color_enabled(&empty_no_color));
    let no_color = goose_ir::GlobalContext::isolated()
        .env("NO_COLOR", "1")
        .build();
    let plain = render_in(&no_color, OutputFormat::Table, &columns, &rows, |opts| {
        opts.terminal = true
    });
    assert!(!plain.contains('\x1b'));
}

#[test]
fn unicode_clipping_preserves_display_width_and_emoji_sequences() {
    assert_eq!(clipped("❤️a", 2, false), ("", "…", 1));
    assert_eq!(clipped("❤️❤️❤️", 4, false), ("❤️", "…", 1));
    assert_eq!(clipped("👩‍💻xy", 3, false), ("👩‍💻", "…", 0));
    assert_eq!(clipped("e\u{0301}xy", 2, false), ("e\u{0301}", "…", 0));

    let columns = [OutputColumn::new("emoji", "UTF8")];
    let mut rows = HumanRows::new(0);
    for value in ["❤️a", "❤️❤️❤️", "👩‍💻xy"] {
        rows.push(|| vec![Some(value.to_owned())]);
    }
    for (format, terminal, width) in [
        (OutputFormat::Table, true, 7),
        (OutputFormat::Table, false, 6),
        (OutputFormat::Markdown, false, 8),
    ] {
        let grid = render(format, &columns, &rows, |opts| {
            opts.terminal = terminal;
            opts.color = false;
            opts.max_width = width;
        });
        for line in grid
            .lines()
            .filter(|line| line.starts_with(['┌', '│', '├', '└', '+', '|']))
        {
            assert_eq!(line.width(), width, "{grid}");
        }
    }
}

#[test]
fn human_output_elides_middle_rows_and_proportionally_shrinks_columns() {
    let columns = [
        OutputColumn::new("first", "INT64"),
        OutputColumn::new("wider", "UTF8"),
        OutputColumn::new("third", "INT64"),
        OutputColumn::new("fourth", "INT64"),
        OutputColumn::new("last", "INT64"),
    ];
    let mut rows = HumanRows::new(40);
    for i in 0..1000 {
        rows.push(|| {
            vec![
                Some(i.to_string()),
                Some("字👩‍💻 long cell".repeat(8)),
                Some("middle".to_owned()),
                Some("further".to_owned()),
                Some(i.to_string()),
            ]
        });
    }
    let grid = render(OutputFormat::Table, &columns, &rows, |opts| {
        opts.terminal = true;
        opts.color = false;
        opts.max_width = 70
    });
    assert!(
        grid.contains("1000 rows (40 shown) · 5 columns · 1.84 ms · local"),
        "{grid}"
    );
    assert!(grid.contains(" 19 "), "{grid}");
    assert!(!grid.contains(" 20 "), "{grid}");
    assert!(!grid.contains(" 979 "), "{grid}");
    assert!(grid.contains(" 980 "), "{grid}");
    assert!(grid.contains(" 999 "), "{grid}");
    assert_eq!(
        grid.lines().filter(|line| line.starts_with('│')).count(),
        43
    );
    assert!(
        grid.lines()
            .any(|line| line.starts_with('│') && line.contains('·'))
    );
    assert!(
        grid.lines()
            .filter(|line| line.starts_with('│'))
            .all(|line| line.width() <= 70)
    );

    let narrow = render(OutputFormat::Table, &columns, &rows, |opts| {
        opts.terminal = true;
        opts.color = false;
        opts.max_width = 16
    });
    assert!(narrow.contains("5 columns (2 shown)"), "{narrow}");
    assert!(narrow.contains('…'));
    assert!(!narrow.contains("middle"));
    assert!(
        narrow
            .lines()
            .filter(|line| line.starts_with('│'))
            .all(|line| line.width() <= 16)
    );
}

#[test]
fn grid_uses_a_placeholder_when_even_one_cell_cannot_fit() {
    let columns = [OutputColumn::new("n", "INT64")];
    let mut rows = HumanRows::new(0);
    rows.push(|| vec![Some("17".to_owned())]);
    let markdown = render(OutputFormat::Markdown, &columns, &rows, |opts| {
        opts.max_width = 5
    });
    assert_eq!(markdown, "…\n");
    let table = render(OutputFormat::Table, &columns, &rows, |opts| {
        opts.terminal = true;
        opts.max_width = 1
    });
    assert_eq!(table, "…\n");
}

#[test]
fn expanded_mode_honors_headers_and_the_row_limit() {
    let columns = [OutputColumn::new("tag", "UTF8")];
    let mut rows = HumanRows::new(3);
    for value in [Some("first"), Some("second"), Some("skipped"), None] {
        rows.push(|| vec![value.map(str::to_owned)]);
    }
    let labeled = render(OutputFormat::Table, &columns, &rows, |opts| {
        opts.expanded = api::config::ExpandedMode::On;
        opts.max_width = 40;
    });
    assert!(labeled.contains("──[ Row 1 ]"), "{labeled}");
    assert!(labeled.contains("tag (varchar) │ first"), "{labeled}");
    assert!(labeled.contains("tag (varchar) │ second"), "{labeled}");
    assert!(labeled.contains("1 row elided"), "{labeled}");
    assert!(labeled.contains("tag (varchar) │ NULL"), "{labeled}");
    let plain = render(OutputFormat::Table, &columns, &rows, |opts| {
        opts.expanded = api::config::ExpandedMode::On;
        opts.headers = false;
        opts.null_value = Some("empty".to_owned());
        opts.max_width = 40;
    });
    assert!(!plain.contains("tag (varchar)"), "{plain}");
    assert!(plain.contains("first"), "{plain}");
    assert!(plain.contains("empty"), "{plain}");
}

#[test]
fn water_filling_protects_short_column_headers_from_wide_outlier_values() {
    let columns = [
        OutputColumn::new("id", "INT64"),
        OutputColumn::new("status", "UTF8"),
        OutputColumn::new("payload", "UTF8"),
        OutputColumn::new("region", "UTF8"),
        OutputColumn::new("amount", "DOUBLE"),
    ];
    let mut rows = HumanRows::new(0);
    rows.push(|| {
        vec![
            Some("1042".to_owned()),
            Some("paid".to_owned()),
            Some(
                "{\"items\":[{\"sku\":\"abc-123\",\"qty\":2}],\"note\":\"very long payload\"}"
                    .repeat(4),
            ),
            Some("us-east".to_owned()),
            Some("129.50".to_owned()),
        ]
    });
    let grid = render(OutputFormat::Table, &columns, &rows, |opts| {
        opts.terminal = true;
        opts.color = false;
        opts.max_width = 76;
    });
    for header in ["id", "status", "payload", "region", "amount"] {
        assert!(
            grid.contains(header),
            "expected short column header '{header}' to stay readable:\n{grid}"
        );
    }
    assert!(
        grid.lines()
            .filter(|line| line.starts_with(['┌', '│', '├', '└']))
            .all(|line| line.width() <= 76),
        "{grid}"
    );

    // A 16-column schema on 100 cols with one tiny `a` column must still elide middle
    // columns cleanly rather than crushing every remaining header down to `l…`.
    let wide_cols: Vec<OutputColumn> = std::iter::once(OutputColumn::new("a", "INT64"))
        .chain((1..16).map(|i| OutputColumn::new(&format!("metric_col_{i:02}"), "INT64")))
        .collect();
    let mut wide_rows = HumanRows::new(0);
    wide_rows.push(|| (0..16).map(|i| Some((i * 1000).to_string())).collect());
    let wide_grid = render(OutputFormat::Table, &wide_cols, &wide_rows, |opts| {
        opts.terminal = true;
        opts.color = false;
        opts.max_width = 100;
    });
    assert!(wide_grid.contains("16 columns (8 shown)"), "{wide_grid}");
    assert!(wide_grid.contains("metric_co"), "{wide_grid}");
    assert!(
        wide_grid
            .lines()
            .filter(|line| line.starts_with(['┌', '│', '├', '└']))
            .all(|line| line.width() <= 100),
        "{wide_grid}"
    );
}

#[test]
fn show_types_and_max_col_width_and_expanded_cards_work() {
    let columns = [
        OutputColumn::new("id", "INT64"),
        OutputColumn::new("payload", "VARIANT"),
        OutputColumn::new("note", "UTF8"),
    ];
    let mut rows = HumanRows::new(0);
    rows.push(|| {
        vec![
            Some("1".to_owned()),
            Some(r#"{"order":42,"items":["a","b"]}"#.to_owned()),
            Some("line one\nline two".to_owned()),
        ]
    });

    let no_types = render(OutputFormat::Table, &columns, &rows, |opts| {
        opts.terminal = true;
        opts.color = false;
        opts.show_types = false;
        opts.max_col_width = Some(14);
        opts.max_width = 100;
    });
    assert!(!no_types.contains("int64"), "{no_types}");
    assert!(!no_types.contains("variant"), "{no_types}");
    assert!(no_types.contains("…"), "{no_types}");

    let expanded = render(OutputFormat::Table, &columns, &rows, |opts| {
        opts.expanded = api::config::ExpandedMode::On;
        opts.max_width = 80;
    });
    assert!(expanded.contains("──[ Row 1 ]"), "{expanded}");
    assert!(expanded.contains("     id (int64)   │ 1"), "{expanded}");
    assert!(expanded.contains("payload (variant) │ {"), "{expanded}");
    assert!(expanded.contains("  \"order\": 42"), "{expanded}");
    assert!(
        expanded.contains("   note (varchar) │ line one\n                  │ line two"),
        "{expanded}"
    );

    let auto_expanded = render(OutputFormat::Table, &columns, &rows, |opts| {
        opts.terminal = true;
        opts.color = false;
        opts.expanded = api::config::ExpandedMode::Auto;
        opts.max_width = 24;
    });
    assert!(auto_expanded.contains("──[ Row 1 ]"), "{auto_expanded}");
    assert!(auto_expanded.contains("expanded (auto)"), "{auto_expanded}");
}

#[test]
fn placement_renders_in_human_footers_and_agent_cost_summaries() {
    let ctx = goose_ir::GlobalContext::isolated().build();
    let columns = [OutputColumn::new("n", "INT64")];
    let mut rows = HumanRows::new(0);
    rows.push(|| vec![Some("1".to_owned())]);

    let cases = [
        (Placement::Local, " · 1.84 ms · local\n"),
        (
            Placement::Remote {
                name: "flock analytics".to_owned(),
                distributed: false,
                workers: 0,
            },
            " · 1.84 ms · flock analytics (coordinator)\n",
        ),
        (
            Placement::Remote {
                name: "flock analytics".to_owned(),
                distributed: true,
                workers: 1,
            },
            " · 1.84 ms · flock analytics (1 worker)\n",
        ),
        (
            Placement::Remote {
                name: "flock analytics".to_owned(),
                distributed: true,
                workers: 4,
            },
            " · 1.84 ms · flock analytics (4 workers)\n",
        ),
        (
            Placement::Remote {
                name: "127.0.0.1:8080".to_owned(),
                distributed: true,
                workers: 0,
            },
            " · 1.84 ms · 127.0.0.1:8080 (workers)\n",
        ),
    ];

    for (placement, expected_suffix) in &cases {
        let mut out = Vec::new();
        let mut opts = RenderOptions::new(&ctx, OutputFormat::Table);
        opts.terminal = true;
        opts.color = false;
        opts.max_width = 80;
        render_human(&mut out, &columns, &rows, &opts, Some((1.84, placement))).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(
            text.ends_with(expected_suffix),
            "expected suffix {expected_suffix:?}, got:\n{text}"
        );
    }

    // Expanded card footer also includes placement.
    let mut exp_out = Vec::new();
    let mut exp_opts = RenderOptions::new(&ctx, OutputFormat::Table);
    exp_opts.expanded = api::config::ExpandedMode::On;
    exp_opts.color = false;
    exp_opts.max_width = 80;
    let flock_coord = Placement::Remote {
        name: "flock analytics".to_owned(),
        distributed: false,
        workers: 0,
    };
    render_human(
        &mut exp_out,
        &columns,
        &rows,
        &exp_opts,
        Some((2.50, &flock_coord)),
    )
    .unwrap();
    let exp_text = String::from_utf8(exp_out).unwrap();
    assert!(
        exp_text.contains(" · 2.50 ms · flock analytics (coordinator)"),
        "{exp_text}"
    );

    // Implicit piped TSV (headers=false, explicit_format=false) emits raw EXPLAIN text without
    // borders, footers, or stderr chatter.
    let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
        "n",
        goose_ir::DataType::Int64,
        false,
    )]);
    let qout = QueryOutput {
        placement: Placement::Remote {
            name: "flock analytics".to_owned(),
            distributed: true,
            workers: 2,
        },
        query_id: "job_p".to_owned(),
        wall_ms: 3.2,
        schema,
        batches: Vec::new(),
        routing_mode: goose_control::RoutingMode::DistributedCluster,
        total_rows: 0,
        bytes_scanned: 0,
        io_bytes: None,
        pruned_files: 0,
        file_counts_incomplete: false,
        pruned_row_groups: 0,
        plans: String::new(),
        profile: None,
        sink_summary: None,
        explain_text: Some("TableScan [t]".to_owned()),
    };
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let mut pipe_opts = RenderOptions::new(&ctx, OutputFormat::Tsv);
    pipe_opts.headers = false;
    pipe_opts.explicit_format = false;
    render_sql_output(&qout, &pipe_opts, false, false, &mut stdout, &mut stderr).unwrap();
    assert_eq!(String::from_utf8(stdout).unwrap(), "TableScan [t]\n");
    assert!(stderr.is_empty());
}

#[test]
fn sandbox_and_grant_errors_emit_one_line_copy_pasteable_fixes_without_secrets() {
    let remote_local = api::error::CliError::new(
        goose_ir::ErrorCode::AccessDenied,
        "HTTP 403 Forbidden: Local path is outside the configured roots. Grant explicit access with --grant \"r:/srv/data\" or declare it in Goosefile.toml.",
    );
    let human = api::diagnostic::format_human_error(&remote_local);
    assert!(
        human.contains("goose serve --grant \"r:/srv/data\""),
        "{human}"
    );
    assert!(human.contains("--input data=<local_path>"), "{human}");
    assert!(human.contains("Goosefile.toml"), "{human}");
    let agent: serde_json::Value =
        serde_json::from_str(&api::diagnostic::format_agent_error(&remote_local)).unwrap();
    let agent_hint = agent["error"]["hint"].as_str().unwrap();
    assert!(agent_hint.contains("goose serve --grant \"r:/srv/data\""));

    let remote_uri = api::error::CliError::new(
        goose_ir::ErrorCode::AccessDenied,
        "Remote location is outside the configured grants. Grant explicit access with --grant \"rw:s3://lake/exports/*\" or declare it in Goosefile.toml.",
    );
    let uri_human = api::diagnostic::format_human_error(&remote_uri);
    assert!(
        uri_human.contains("goose serve --grant \"rw:s3://lake/exports/*\""),
        "{uri_human}"
    );

    // Unsafe grant tokens (e.g. containing query strings / credentials) must never be echoed.
    let tainted = api::error::CliError::new(
        goose_ir::ErrorCode::AccessDenied,
        "Remote location is outside the configured grants. Grant explicit access with --grant \"r:s3://user:secret@bucket/p?sig=xyz\" or declare it in Goosefile.toml.",
    );
    let safe_human = api::diagnostic::format_human_error(&tainted);
    let (_, safe_hint) = safe_human.split_once("\n  hint: ").unwrap();
    assert!(!safe_hint.contains("sig=xyz"), "{safe_hint}");
    assert!(!safe_hint.contains("user:secret"), "{safe_hint}");
    assert!(
        safe_hint.contains("goose serve --grant \"r:s3://<bucket>/<prefix>/*\""),
        "{safe_hint}"
    );
}
