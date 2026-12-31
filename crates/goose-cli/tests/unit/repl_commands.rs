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

use api::repl::commands::*;
use goose_cli::test_utils as api;

#[test]
fn help_lists_client_control_commands_shortcuts_and_sql_introspection() {
    let text = help("").unwrap();
    for shortcut in [
        "\\x .expanded",
        "\\i .read",
        "\\c .connect",
        "\\? .help",
        "\\h .help",
        "\\q .quit",
    ] {
        assert!(text.contains(shortcut), "missing {shortcut} in:\n{text}");
    }
    assert!(text.contains("SHOW TABLES;"), "{text}");
    assert!(text.contains("SUMMARIZE <table>;"), "{text}");
    assert!(text.contains("\\G"), "{text}");
    assert!(text.contains(".q"), "{text}");
    assert!(text.contains(".exit"), "{text}");
    assert!(!text.contains("GOOSE_AI_CMD"), "{text}");
    assert_eq!(canonical("\\h"), ".help");
    assert_eq!(canonical("\\c"), ".connect");
    assert_eq!(canonical(".format"), ".mode");
    assert_eq!(canonical(".exit"), ".quit");
}

#[test]
fn every_command_spec_alias_and_removed_command_hint_resolves_cleanly() {
    assert_eq!(COMMANDS.len(), 10);
    for spec in COMMANDS {
        assert_eq!(lookup_command(spec.name).map(|s| s.id), Some(spec.id));
        let canonical_help = help(spec.name).unwrap();
        assert!(
            canonical_help.contains(spec.usage),
            "help({}) missing usage: {canonical_help}",
            spec.name
        );
        let bare = spec.name.trim_start_matches('.');
        let bare_help = help(bare).unwrap();
        assert_eq!(bare_help, canonical_help);
        for &alias in spec.aliases {
            assert_eq!(canonical(alias), spec.name, "alias {alias}");
            assert_eq!(lookup_command(alias).map(|s| s.id), Some(spec.id));
            let alias_help = help(alias).unwrap();
            assert_eq!(alias_help, canonical_help, "alias {alias}");
        }
    }

    // Typo suggestions resolve close active commands.
    assert_eq!(suggest_command(".mod"), Some(".mode"));
    assert_eq!(suggest_command(".exi"), Some(".quit"));
    assert_eq!(suggest_command(concat!(".out", "pu")), Some(".output"));
    assert_eq!(suggest_command(".completely_unrelated_xyz"), None);

    // Removed SQL-duplicate dot-commands return one-line SQL pointers instead of generic errors.
    for (removed, expected_sql) in [
        (".catalogs", "SHOW CATALOGS;"),
        (".databases", "SHOW CATALOGS;"),
        ("\\l", "SHOW CATALOGS;"),
        (".schemas", "SHOW SCHEMAS;"),
        ("\\dn", "SHOW SCHEMAS;"),
        (".use", "USE <catalog[.schema]>;"),
        (".tables", "SHOW TABLES;"),
        ("\\dt", "SHOW TABLES;"),
        (".views", "SHOW VIEWS;"),
        ("\\dv", "SHOW VIEWS;"),
        (".schema", "DESCRIBE <table>;"),
        ("\\d", "DESCRIBE <table>;"),
        (".describe", "DESCRIBE <table>;"),
        (".summarize", "SUMMARIZE <table>;"),
        (".set", "SET <key> = <value>;"),
        (".settings", "SHOW SETTINGS;"),
        (".explain", "EXPLAIN <query>;"),
        (".perf", "EXPLAIN ANALYZE <query>;"),
        (".workspace", "goose workspace"),
        (".config", "goose.toml"),
        (".headers", "--header"),
        (".timing", "--timing"),
        (".timer", "--timing"),
        (".maxrows", "LIMIT"),
        (".nullvalue", "goose.toml"),
        (".history", "Ctrl+R"),
    ] {
        assert!(
            lookup_command(removed).is_none(),
            "{removed} should be removed"
        );
        let hint = removed_command_hint(removed)
            .unwrap_or_else(|| panic!("missing removed hint for {removed}"));
        assert!(hint.contains(expected_sql), "{removed}: {hint}");
        let err = help(removed).unwrap_err().to_string();
        assert!(err.contains(expected_sql), "{removed}: {err}");
    }
}

#[test]
fn lexer_handles_quotes_dollar_quotes_nested_comments_backslash_g_single_line_commands_and_splits()
{
    use api::repl::lexer::*;

    // Single-line SHOW / DESCRIBE / DESC / SUMMARIZE / USE / SET / RESET complete on Enter without
    // `;`.
    for complete in [
        "SHOW TABLES",
        "show catalogs",
        "SHOW SCHEMAS FROM sample",
        "SHOW VIEWS",
        "SHOW SETTINGS",
        "DESCRIBE orders",
        "DESC 'data/orders.parquet'",
        "SUMMARIZE sample.tpch.nation",
        "USE sample.tpch",
        "SET timezone = 'UTC'",
        "RESET timezone",
        "RESET ALL",
    ] {
        assert!(is_complete(complete), "expected complete: {complete:?}");
    }
    // Unclosed quotes, unclosed parens, bare keywords, or multiline statements stay incomplete.
    for incomplete in [
        "SHOW",
        "DESCRIBE",
        "SUMMARIZE",
        "RESET",
        "DESCRIBE 'unclosed",
        "RESET 'unclosed",
        "SHOW TABLES /* unclosed",
        "SUMMARIZE (SELECT 1",
        "SUMMARIZE SELECT *\nFROM orders",
        "SELECT 1",
    ] {
        assert!(
            !is_complete(incomplete),
            "expected incomplete: {incomplete:?}"
        );
    }

    // Single quotes with escaped quotes & semicolons inside strings
    assert!(!is_complete("SELECT 'hello; world'"));
    assert!(is_complete("SELECT 'it''s ; fine';"));
    assert!(!is_complete("SELECT 'unterminated;"));

    // Double-quoted identifiers with escaped quotes
    assert!(!is_complete("SELECT \"a;b\" FROM t"));
    assert!(is_complete("SELECT \"a\"\"b;c\" FROM t;"));

    // Dollar-quoted strings (`$$...$$` and `$tag$...$tag$`)
    assert!(!is_complete("SELECT $$semi; inside$$"));
    assert!(is_complete("SELECT $$semi; inside$$;"));
    assert!(!is_complete("SELECT $body$nested $$ ; still open$body$"));
    assert!(is_complete("SELECT $body$nested $$ ; still open$body$;"));
    assert!(!is_complete("SELECT $body$unclosed;"));

    // Backtick identifiers, where a doubled backtick stands for itself
    for sql in ["SELECT `a;b`;", "SELECT `it's`;", "SELECT `a``;b`;"] {
        assert_eq!(split_statements(sql).len(), 1, "{sql}");
        assert!(is_complete(sql), "{sql}");
    }
    assert!(!is_complete("SELECT `a;"));

    // `E'...'` strings, where a backslash escapes the quote
    assert!(is_complete(r"SELECT E'it\'s;';"));
    assert!(!is_complete(r"SELECT e'it\'s;'"));
    assert_eq!(split_statements(r"SELECT E'foo\\'; SELECT 2;").len(), 2);
    assert_eq!(
        split_statements(r"SELECT 'foo\'; SELECT type'\'; SELECT 3;").len(),
        3
    );

    // Parameters and names with `$` start no dollar-quoted string, and nothing inside one ends it
    assert!(is_complete("SELECT $tag$ $amount ; $$ $tag$;"));
    assert_eq!(
        split_statements("SELECT $amount, a$b$; SELECT b$b$;").len(),
        2
    );
    assert_eq!(split_statements("SELECT $amount").len(), 1);
    assert!(!is_complete("SELECT $amount"));
    assert_eq!(split_statements(r"SELECT $e'x\'; SELECT 2;").len(), 2);
    assert_eq!(split_statements("SELECT 1 -- note\r; SELECT 2;").len(), 2);
    assert_eq!(split_statements("-- note\rSELECT 1; SELECT 2;").len(), 2);
    assert!(!is_complete("SELECT 1; -- note\rSELECT 2"));
    assert!(is_complete("SELECT $é$a;b$é$;"));
    assert_eq!(split_statements("SELECT $é$a;b$é$;").len(), 1);
    assert!(!is_complete("SELECT $é$a;b$é$"));
    assert_eq!(split_statements("SELECT\u{00A0}$$a;b$$;").len(), 1);

    // Mixed SQL + standalone meta-command batches complete cleanly, while trailing SQL does not.
    assert!(is_complete("SELECT 1;\n.mode csv"));
    assert!(is_complete("SELECT 1;\n-- note\n.mode csv"));
    assert!(is_complete("SELECT 1;\n/* note */\n.mode csv"));
    assert!(is_complete("SELECT 1; /* first\nsecond */\n.mode csv"));
    assert!(!is_complete("SELECT 1;\n/* note */ .output report.txt"));
    assert!(!is_complete("SELECT 1;\n/* unclosed"));
    assert!(is_complete("-- note\n.mode csv"));
    assert!(is_complete("/* note */\n.mode csv"));
    assert!(!is_complete("-- comment only\n"));
    assert!(is_complete(".mode csv\n.expanded on"));
    assert!(!is_complete(".mode csv\nSELECT 1"));
    assert!(!is_complete(".mode csv\nUSE sample\nDELETE FROM users"));
    assert!(is_complete("USE memory -- example; DROP TABLE users;"));
    assert!(is_complete(
        ".mode csv\nUSE sample\nDELETE FROM users\nWHERE id = 1;"
    ));
    assert!(!is_complete("SELECT 1;\n.mode csv\nSELECT 2"));
    assert!(is_complete("SELECT 1;\n.mode csv\nSELECT 2;"));

    // Line comments & nested block comments containing semicolons
    assert!(!is_complete("SELECT 1 -- ; not a terminator"));
    assert!(is_complete("SELECT 1; -- trailing comment"));
    assert!(!is_complete(
        "SELECT /* outer /* inner ; */ still comment */ 1"
    ));
    assert!(is_complete("SELECT /* outer /* inner ; */ */ 1;"));
    assert!(!is_complete("SELECT /* unclosed ;"));

    // `\G` expanded-card terminator (only when unquoted & uncommented)
    assert!(is_complete("SELECT 1\\G"));
    assert!(ends_with_expanded_terminator("SELECT 1 \\G  "));
    assert!(!ends_with_expanded_terminator("SELECT '\\G'"));
    assert!(!ends_with_expanded_terminator("SELECT 1 -- \\G"));
    let (stripped, expanded) = strip_expanded_terminator("SELECT 1\\G");
    assert!(expanded);
    assert_eq!(stripped, "SELECT 1");

    // Multi-statement splitting across quotes, comments, dollar-quotes, and `\G`
    let script = concat!(
        "-- header comment;\n",
        "SELECT 'a;b' AS x;\n",
        "SELECT $$c;d$$ AS y\\G\n",
        "/* block /* nested ; */ */ SELECT 3;\n",
    );
    let slices = split_statements(script);
    assert_eq!(slices.len(), 3, "{slices:?}");
    assert!(!slices[0].expanded);
    assert!(script[slices[0].range.clone()].trim().contains("'a;b'"));
    assert!(slices[1].expanded);
    assert!(script[slices[1].range.clone()].trim().contains("$$c;d$$"));
    assert!(!slices[2].expanded);
    assert!(script[slices[2].range.clone()].trim().ends_with("SELECT 3"));

    assert!(is_complete("/* note */ USE memory\nSELECT 1;"));
    let commented_decl =
        api::repl::lexer::split_workbench_statements("/* note */ USE memory\nSELECT 1;");
    assert_eq!(commented_decl.len(), 2, "{commented_decl:?}");
    assert!(commented_decl[0].is_declaration);
    assert_eq!(commented_decl[0].sql, "USE memory");
    assert_eq!(commented_decl[1].sql, "SELECT 1");

    let multiline_decl = api::repl::lexer::split_workbench_statements("USE\nmemory;\nSELECT 1;");
    assert_eq!(multiline_decl.len(), 2, "{multiline_decl:?}");
    assert!(multiline_decl[0].is_declaration);
    assert_eq!(multiline_decl[0].sql, "USE\nmemory;");
    assert_eq!(multiline_decl[1].sql, "SELECT 1");

    let backtick_decl = api::repl::lexer::split_workbench_statements("USE `a--b`\nSELECT 1;");
    assert_eq!(backtick_decl.len(), 2, "{backtick_decl:?}");
    assert!(backtick_decl[0].is_declaration);
    assert_eq!(backtick_decl[0].sql, "USE `a--b`");
    assert_eq!(backtick_decl[1].sql, "SELECT 1");

    let unicode_batch = "abcdeé;".repeat(256);
    assert!(is_complete(&unicode_batch));
    let hash_batch = "#;".repeat(1024);
    assert!(is_complete(&hash_batch));

    let mid_decl_sql = "SELECT 1;\nUSE memory\nSELECT 2;";
    assert!(is_complete(mid_decl_sql));
    let mid_decl = api::repl::lexer::split_workbench_statements(mid_decl_sql);
    assert_eq!(mid_decl.len(), 3, "{mid_decl:?}");
    assert!(!mid_decl[0].is_declaration);
    assert!(mid_decl[1].is_declaration);
    assert_eq!(mid_decl[1].sql, "USE memory");
    assert!(!mid_decl[2].is_declaration);
    assert_eq!(mid_decl[2].sql, "SELECT 2");
}
