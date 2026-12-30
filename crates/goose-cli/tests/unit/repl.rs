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

use std::fs::File;
use std::io;
use std::io::Write;

use api::cli::OutputFormat;
use api::error::CliError;
use api::repl::*;
use goose_cli::test_utils as api;

#[test]
fn repl_stops_on_output_errors_and_preserves_the_error_kind() {
    for kind in [
        std::io::ErrorKind::BrokenPipe,
        std::io::ErrorKind::StorageFull,
    ] {
        let mut queries = 0;
        let err = run(
            &b"SELECT 1; SELECT 2;\n"[..],
            Vec::new(),
            ReplSettings::new(
                &goose_ir::GlobalContext::builder_from_host().build(),
                OutputFormat::Table,
                false,
                false,
                false,
            ),
            |_, _, _| {
                queries += 1;
                Err(output_error(std::io::Error::from(kind)).into())
            },
        )
        .unwrap_err();
        assert_eq!(queries, 1);
        assert!(err.is_output_error());
        assert_eq!(err.is_broken_pipe(), kind == std::io::ErrorKind::BrokenPipe);
        assert!(err.message.contains("Could not write output"));
    }
}

#[test]
fn file_output_failure_allows_later_statements_to_use_stdout() {
    let path = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::write(&path, b"existing").unwrap();
    let mut session = Session::new(
        ReplSettings::new(
            &goose_ir::GlobalContext::builder_from_host().build(),
            OutputFormat::Table,
            false,
            false,
            true,
        ),
        None,
    );
    session.once = Some(OutputFile {
        file: File::open(&path).unwrap(),
        path: path.clone(),
    });
    let mut bytes = Vec::new();
    let mut execute = |sql: &str, _: &ReplSettings, out: &mut dyn Write| {
        writeln!(out, "{sql}").map_err(output_error)?;
        Ok(None)
    };

    let err = session
        .execute("SELECT 1", None, &mut bytes, &mut execute)
        .unwrap_err();
    assert!(!err.is_output_error());
    assert!(err.message.contains(&*path.to_string_lossy()));
    session
        .execute("SELECT 2", None, &mut bytes, &mut execute)
        .unwrap();
    assert_eq!(bytes, b"SELECT 2\n");
    std::fs::remove_file(path).unwrap();
}

#[test]
fn piped_repl_flushes_sql_and_supports_mode_timer_and_read() {
    let path = std::env::temp_dir().join(format!("{}.sql", goose_io::new_run_id()));
    std::fs::write(&path, "SELECT 7; SELECT 'from file'").unwrap();
    let input = format!(
        ".mode csv\n.timer on\n.read {}\nSELECT ';'; SELECT 2; /*\ncomment ; */ SELECT 3",
        path.display()
    );
    let mut out = Vec::new();
    let mut seen = Vec::new();
    run(
        input.as_bytes(),
        &mut out,
        ReplSettings::new(
            &goose_ir::GlobalContext::builder_from_host().build(),
            OutputFormat::Table,
            false,
            false,
            false,
        ),
        |sql, mode, _| {
            assert_eq!(mode.render.format, OutputFormat::Csv);
            seen.push(sql.to_owned());
            Ok(Some(1.25))
        },
    )
    .unwrap();
    std::fs::remove_file(path).unwrap();
    assert_eq!(
        seen,
        [
            "SELECT 7",
            "SELECT 'from file'",
            "SELECT ';'",
            "SELECT 2",
            "/*\ncomment ; */ SELECT 3"
        ]
    );
    assert!(out.is_empty());
}

#[test]
fn interactive_failure_is_kept_when_the_reader_closes_later() {
    let mut seen = Vec::new();
    let err = run(
        &b"SELECT bad;\nSELECT 2;\nSELECT 3;\n"[..],
        Vec::new(),
        ReplSettings::new(
            &goose_ir::GlobalContext::builder_from_host().build(),
            OutputFormat::Table,
            false,
            false,
            true,
        ),
        |sql, _, _| {
            seen.push(sql.to_owned());
            if sql == "SELECT bad" {
                return Err(CliError::invalid_arg("bad query").into());
            }
            Err(output_error(std::io::Error::from(std::io::ErrorKind::BrokenPipe)).into())
        },
    )
    .unwrap_err();
    assert_eq!(seen, ["SELECT bad", "SELECT 2"]);
    assert!(!err.is_broken_pipe());
    assert!(err.reported);
    assert!(err.message.contains("bad query"), "{}", err.message);
}

#[test]
fn piped_declarations_and_sql_on_one_line_run_separately() {
    let input = "use sample.tpch; SELECT 1; SELECT 2;\nset timezone = 'UTC'; SELECT 3\n";
    let mut seen = Vec::new();
    run(
        input.as_bytes(),
        Vec::new(),
        ReplSettings::new(
            &goose_ir::GlobalContext::builder_from_host().build(),
            OutputFormat::Table,
            false,
            false,
            false,
        ),
        |sql, _, _| {
            seen.push(sql.to_owned());
            Ok(None)
        },
    )
    .unwrap();
    assert_eq!(
        seen,
        [
            "use sample.tpch;",
            "SELECT 1",
            "SELECT 2",
            "set timezone = 'UTC';",
            "SELECT 3",
        ]
    );
    assert!(helper::is_complete("use db; SELECT 1;"));
    assert!(!helper::is_complete("use db; SELECT 1"));
    assert!(!helper::is_complete("use db; set timezone='UTC"));
    assert!(helper::is_complete("set a = \"x;y\""));
    assert_eq!(helper::declaration_prefix("use db; SELECT ';'", false), 7);
    assert_eq!(
        helper::declaration_prefix("set a = \"x;y\"; use b;", false),
        14
    );
}

#[test]
fn interruption_in_a_piped_catalog_command_stops_the_script() {
    let mut seen = Vec::new();
    let error = run(
        &b".tables\nSELECT 2;"[..],
        Vec::new(),
        ReplSettings::new(
            &goose_ir::GlobalContext::builder_from_host().build(),
            OutputFormat::Table,
            false,
            false,
            false,
        ),
        |sql, _, _| {
            seen.push(sql.to_owned());
            Err(CliError::interrupted().into())
        },
    )
    .unwrap_err();
    assert!(error.is_interrupted());
    assert_eq!(seen, ["SHOW TABLES"]);
}

#[test]
fn interactive_errors_continue_reading_and_exit_cleanly_on_normal_termination() {
    let mut seen = Vec::new();
    let result = run(
        &b".unknown\nSELECT bad; SELECT ok"[..],
        Vec::new(),
        ReplSettings::new(
            &goose_ir::GlobalContext::builder_from_host().build(),
            OutputFormat::Table,
            false,
            false,
            true,
        ),
        |sql, _, _| {
            seen.push(sql.to_owned());
            if sql == "SELECT bad" {
                return Err(CliError::invalid_arg("bad query").into());
            }
            Ok(None)
        },
    );
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(seen, ["SELECT bad", "SELECT ok"]);

    // Non-interactive batch/piped execution still fails on the first error.
    let batch_err = run(
        &b"SELECT bad; SELECT ok"[..],
        Vec::new(),
        ReplSettings::new(
            &goose_ir::GlobalContext::builder_from_host().build(),
            OutputFormat::Table,
            false,
            false,
            false,
        ),
        |sql, _, _| {
            if sql == "SELECT bad" {
                return Err(CliError::invalid_arg("bad query").into());
            }
            Ok(None)
        },
    )
    .unwrap_err();
    assert!(batch_err.message.contains("bad query"));
}

#[test]
fn workspace_input_and_help_groups() {
    let help = commands::help("").unwrap();
    assert!(help.contains("Catalog & Exploration"), "{help}");
    assert!(help.contains("Workspace & Connection"), "{help}");
    assert!(help.contains("Execution & I/O"), "{help}");
    assert!(help.contains("Display"), "{help}");
    assert!(help.contains("Session"), "{help}");
    assert!(
        help.contains(".catalogs")
            && help.contains(".use <catalog[.ns]>")
            && help.contains(".summarize")
            && help.contains(".quit"),
        "{help}"
    );
    let dsl = r#"set timezone = "UTC""#;
    assert!(!helper::is_complete(dsl.trim_end_matches('"')));
    assert!(helper::is_complete(dsl));
    let mut received = Vec::new();
    run(
        dsl.as_bytes(),
        Vec::new(),
        ReplSettings::new(
            &goose_ir::GlobalContext::builder_from_host().build(),
            api::cli::OutputFormat::Table,
            false,
            false,
            false,
        ),
        |input, _, _| {
            received.push(input.to_owned());
            Ok(None)
        },
    )
    .unwrap();
    assert_eq!(received, [dsl]);
}

#[test]
fn echo_flushes_sql_before_execution_writes_to_stderr() {
    #[derive(Clone)]
    struct SharedSink(std::sync::Arc<parking_lot::Mutex<Vec<u8>>>);
    impl Write for SharedSink {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let sink = std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
    let mut settings = ReplSettings::new(
        &goose_ir::GlobalContext::builder_from_host().build(),
        OutputFormat::Table,
        false,
        false,
        false,
    );
    settings.echo = true;
    run(
        &b"SELECT 42;\n"[..],
        SharedSink(sink.clone()),
        settings,
        |sql, _, out| {
            let flushed = String::from_utf8(sink.lock().clone()).unwrap();
            assert_eq!(flushed, "SELECT 42\n");
            writeln!(out, "ok:{sql}").map_err(output_error)?;
            Ok(None)
        },
    )
    .unwrap();
    assert_eq!(
        String::from_utf8(sink.lock().clone()).unwrap(),
        "SELECT 42\nok:SELECT 42\n"
    );
}

#[test]
fn headers_toggle_and_registry_typo_suggestions() {
    let mut out = Vec::new();
    let mut header_states = Vec::new();
    run(
        b".headers\n.headers off\n.headers\nSELECT 1;\n.set headers on\nSELECT 2;\n"[..].as_ref(),
        &mut out,
        ReplSettings::new(
            &goose_ir::GlobalContext::builder_from_host().build(),
            OutputFormat::Tsv,
            false,
            false,
            false,
        ),
        |_, mode, _| {
            header_states.push(mode.render.headers);
            Ok(None)
        },
    )
    .unwrap();
    assert_eq!(String::from_utf8(out).unwrap(), "on\noff\n");
    assert_eq!(header_states, [false, true]);
    for topic in [".headers", "headers"] {
        let text = commands::help(topic).unwrap();
        assert!(text.contains(".headers [on|off]"), "{topic}: {text}");
    }
    let err = commands::help(".header").unwrap_err().to_string();
    assert!(err.contains("Did you mean '.headers'?"), "{err}");
}

#[test]
fn echo_dot_command_toggles_setting_and_help() {
    let mut out = Vec::new();
    let mut echo_states = Vec::new();
    run(
        b".echo\n.echo on\n.echo\nSELECT 1;\n.echo off\n.echo\nSELECT 2;\n"[..].as_ref(),
        &mut out,
        ReplSettings::new(
            &goose_ir::GlobalContext::builder_from_host().build(),
            OutputFormat::Tsv,
            false,
            false,
            false,
        ),
        |_, mode, _| {
            echo_states.push(mode.echo);
            Ok(None)
        },
    )
    .unwrap();
    assert_eq!(String::from_utf8(out).unwrap(), "off\non\nSELECT 1\noff\n");
    assert_eq!(echo_states, [true, false]);
    for topic in [".echo", "echo"] {
        let text = commands::help(topic).unwrap();
        assert!(text.contains(".echo [on|off]"), "{topic}: {text}");
    }
}

#[test]
fn repl_read_enforces_depth_16_recursion_guard_while_allowing_sequential_reads() {
    let dir =
        std::env::temp_dir().join(format!("goose-repl-read-depth-{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();

    // Self-recursive script must fail cleanly at depth 16 instead of overflowing the stack.
    let self_ref = dir.join("loop.sql");
    std::fs::write(&self_ref, format!(".read {}\n", self_ref.display())).unwrap();
    let err = run(
        format!(".read {}\n", self_ref.display()).as_bytes(),
        Vec::new(),
        ReplSettings::new(
            &goose_ir::GlobalContext::builder_from_host().build(),
            OutputFormat::Table,
            false,
            false,
            false,
        ),
        |_, _, _| Ok(None),
    )
    .unwrap_err();
    assert!(
        err.message
            .contains(".read nesting depth exceeded (max 16)"),
        "{}",
        err.message
    );

    // >16 sequential (non-nested) `.read` calls must still succeed.
    let leaf = dir.join("leaf.sql");
    std::fs::write(&leaf, "SELECT 1;\n").unwrap();
    let seq_input: String = (0..18)
        .map(|_| format!(".read {}\n", leaf.display()))
        .collect();
    let mut count = 0usize;
    run(
        seq_input.as_bytes(),
        Vec::new(),
        ReplSettings::new(
            &goose_ir::GlobalContext::builder_from_host().build(),
            OutputFormat::Table,
            false,
            false,
            false,
        ),
        |_, _, _| {
            count += 1;
            Ok(None)
        },
    )
    .unwrap();
    assert_eq!(count, 18);

    // Line-mode `.read` aborts remaining SQL after a failed `USE` context switch (including `#`
    // and `//` declaration comment prefixes) and rejects inline backslash commands (`\c`).
    for (idx, body) in [
        "/* switch */ USE missing\nDROP TABLE users;\n",
        "# header\nUSE missing;\nDROP TABLE users;\n",
        "// header\nUSE missing;\nDROP TABLE users;\n",
    ]
    .into_iter()
    .enumerate()
    {
        let bad_use = dir.join(format!("bad_use_{idx}.sql"));
        std::fs::write(&bad_use, body).unwrap();
        let mut seen_sql = Vec::new();
        let err = run(
            format!(".read {}\n", bad_use.display()).as_bytes(),
            Vec::new(),
            ReplSettings::new(
                &goose_ir::GlobalContext::builder_from_host().build(),
                OutputFormat::Table,
                false,
                false,
                false,
            ),
            |sql, _, _| {
                seen_sql.push(sql.to_owned());
                if sql.to_ascii_uppercase().contains("USE") {
                    return Err(api::error::CliError::invalid_arg("unknown catalog").into());
                }
                Ok(None)
            },
        )
        .unwrap_err();
        assert!(err.message.contains("unknown catalog"), "{}", err.message);
        assert_eq!(
            seen_sql.len(),
            1,
            "DROP TABLE must not run after failed USE in .read ({body:?}): {seen_sql:?}"
        );
    }

    let inline_c = dir.join("inline_c.sql");
    std::fs::write(
        &inline_c,
        "SELECT 1; /* note */ \\c other.goose; DROP TABLE users;\n",
    )
    .unwrap();
    let mut inline_seen = Vec::new();
    let err = run(
        format!(".read {}\n", inline_c.display()).as_bytes(),
        Vec::new(),
        ReplSettings::new(
            &goose_ir::GlobalContext::builder_from_host().build(),
            OutputFormat::Table,
            false,
            false,
            false,
        ),
        |sql, _, _| {
            inline_seen.push(sql.to_owned());
            Ok(None)
        },
    )
    .unwrap_err();
    assert!(
        err.message.contains("own line"),
        "inline \\c must be rejected before executor: {}",
        err.message
    );
    assert_eq!(
        inline_seen,
        ["SELECT 1"],
        "rejected inline \\c must abort follow-up DROP TABLE: {inline_seen:?}"
    );

    std::fs::remove_dir_all(dir).unwrap();
}
