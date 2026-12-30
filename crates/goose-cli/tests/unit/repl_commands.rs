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
fn table_patterns_keep_snake_case_searches_literal() {
    assert!(table_matches("lake.user_events", "USER_EVENTS"));
    assert!(table_matches("user_events_v2", "user_events"));
    assert!(!table_matches("userXevents", "user_events"));
    assert!(table_matches("lake.user_events", "*.user_events"));
    assert!(!table_matches("lake.userXevents", "*.user_events"));
    assert!(table_matches("userXevents_v2", "user_events%"));
    assert!(table_matches("user_events", "user?events"));
}

#[test]
fn help_lists_backslash_shortcuts_and_routes_bare_question_mark_to_ai_hint() {
    let text = help("").unwrap();
    for shortcut in [
        "\\l .catalogs",
        "\\dn .schemas",
        "\\dt .tables",
        "\\dv .views",
        "\\d .schema",
        "\\c .connect",
        "\\? .help",
        "\\h .help",
        "\\q .quit",
    ] {
        assert!(text.contains(shortcut), "missing {shortcut} in:\n{text}");
    }
    assert!(text.contains("\\G"), "{text}");
    assert!(text.contains(".q"), "{text}");
    assert!(text.contains(".exit"), "{text}");
    // Bare `?` must NOT be captured by `.help`, so the `? <question>` AI hint is reachable.
    assert!(lookup_command("?").is_none());
    assert_eq!(canonical("\\h"), ".help");
    assert_eq!(canonical("\\dn"), ".schemas");
    assert_eq!(canonical("\\dv"), ".views");
    assert_eq!(canonical("\\c"), ".connect");
    assert_eq!(canonical(".exit"), ".quit");
}

#[test]
fn every_command_spec_and_alias_resolves_through_registry_help() {
    assert!(!COMMANDS.is_empty());
    assert_eq!(SETTINGS.len(), 18);
    for spec in COMMANDS {
        // Canonical name lookup + help
        assert_eq!(lookup_command(spec.name).map(|s| s.id), Some(spec.id));
        let canonical_help = help(spec.name).unwrap();
        assert!(
            canonical_help.contains(spec.usage),
            "help({}) missing usage: {canonical_help}",
            spec.name
        );
        // Bare name without leading dot
        let bare = spec.name.trim_start_matches('.');
        let bare_help = help(bare).unwrap();
        assert_eq!(bare_help, canonical_help);
        // Every registered alias resolves to the exact same spec and help text
        for &alias in spec.aliases {
            assert_eq!(canonical(alias), spec.name, "alias {alias}");
            assert_eq!(lookup_command(alias).map(|s| s.id), Some(spec.id));
            let alias_help = help(alias).unwrap();
            assert_eq!(alias_help, canonical_help, "alias {alias}");
        }
    }
    // Typo suggestions resolve close matches
    assert_eq!(suggest_command(".tbles"), Some(".tables"));
    assert_eq!(suggest_command(".catalogz"), Some(".catalogs"));
    assert_eq!(suggest_command(".header"), Some(".headers"));
    assert_eq!(suggest_command(".completely_unrelated_xyz"), None);

    // Every setting in SETTINGS resolves via lookup_setting
    for spec in SETTINGS {
        assert_eq!(lookup_setting(spec.key).map(|s| s.key), Some(spec.key));
    }
}

#[test]
fn lexer_handles_quotes_dollar_quotes_nested_comments_backslash_g_and_splits() {
    use api::repl::lexer::*;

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
    // Elsewhere a backslash is an ordinary character, and `e` can end a name.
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
    // EOF right after a `$name` parameter must never panic when checking for a dollar-quote tag.
    assert_eq!(split_statements("SELECT $amount").len(), 1);
    assert!(!is_complete("SELECT $amount"));
    assert_eq!(split_statements(r"SELECT $e'x\'; SELECT 2;").len(), 2);
    assert_eq!(split_statements("SELECT 1 -- note\r; SELECT 2;").len(), 2);
    // Bare CR ends line comments in `is_only_ws_or_comments` and `is_complete`.
    assert_eq!(split_statements("-- note\rSELECT 1; SELECT 2;").len(), 2);
    assert!(!is_complete("SELECT 1; -- note\rSELECT 2"));
    // Unicode dollar-quote tags and Unicode whitespace separators match `goose-parser`.
    assert!(is_complete("SELECT $é$a;b$é$;"));
    assert_eq!(split_statements("SELECT $é$a;b$é$;").len(), 1);
    assert!(!is_complete("SELECT $é$a;b$é$"));
    assert_eq!(split_statements("SELECT\u{00A0}$$a;b$$;").len(), 1);
    // Mixed SQL + standalone meta-command batches complete cleanly, while trailing SQL does not.
    assert!(is_complete("SELECT 1;\n.timer off"));
    assert!(is_complete("SELECT 1;\n-- note\n.timer off"));
    assert!(is_complete("SELECT 1;\n/* note */\n.timer off"));
    assert!(is_complete("SELECT 1; /* first\nsecond */\n.timer off"));
    assert!(!is_complete("SELECT 1;\n/* note */ .output report.txt"));
    assert!(!is_complete("SELECT 1;\n/* unclosed"));
    assert!(is_complete("-- note\n.timer on"));
    assert!(is_complete("/* note */\n.timer on"));
    assert!(is_complete("SELECT 1;\n.nullvalue it's"));
    assert!(!is_complete("-- comment only\n"));
    assert!(is_complete(".timer on\n.mode json"));
    assert!(!is_complete(".timer on\nSELECT 1"));
    assert!(!is_complete(".timer on\nUSE sample\nDELETE FROM users"));
    assert!(is_complete("USE memory -- example; DROP TABLE users;"));
    assert!(is_complete(
        ".timer on\nUSE sample\nDELETE FROM users\nWHERE id = 1;"
    ));
    assert!(is_complete(
        ".timer on\nSELECT 1\\G -- note\n.use staging;\nDROP TABLE users;"
    ));
    assert!(!is_complete(
        ".timer on\nSELECT 1\\G -- note\n.use staging;\nDROP TABLE users"
    ));
    assert!(!is_complete("SELECT 1;\n.timer off\nSELECT 2"));
    assert!(is_complete("SELECT 1;\n.timer off\nSELECT 2;"));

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

    // Commented declarations, multiline declarations, backtick-quoted declarations, and Unicode
    // prefixes agree between `is_complete` and `split_workbench_statements`.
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

    // Repeated multibyte UTF-8 input near byte 6 and repeated `#;` without newlines stay linear.
    let unicode_batch = "abcdeé;".repeat(256);
    assert!(is_complete(&unicode_batch));
    let hash_batch = "#;".repeat(1024);
    assert!(is_complete(&hash_batch));

    // Mid-batch declarations agree between `is_complete` and `split_workbench_statements`.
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

#[test]
fn quote_sql_identifier_preserves_quoted_spaces_and_never_treats_names_as_file_paths() {
    use api::repl::commands::quote_sql_identifier;

    assert_eq!(quote_sql_identifier("orders").unwrap(), "\"orders\"");
    assert_eq!(
        quote_sql_identifier("lake.sales.orders").unwrap(),
        "\"lake\".\"sales\".\"orders\""
    );
    assert_eq!(
        quote_sql_identifier("lake.a.b.orders").unwrap(),
        "\"lake\".\"a\".\"b\".\"orders\""
    );
    assert_eq!(
        quote_sql_identifier("\" a \".\"b\"\"c\"").unwrap(),
        "\" a \".\"b\"\"c\""
    );
    assert_eq!(quote_sql_identifier("\"a.b\".c").unwrap(), "\"a.b\".\"c\"");
    // Single-quoted file path literals are quoted as SQL identifiers, never file paths.
    assert_eq!(
        quote_sql_identifier("'/tmp/secret.csv'").unwrap(),
        "\"'/tmp/secret\".\"csv'\""
    );
    for invalid in [
        "",
        "   ",
        "a..b",
        "a.",
        ".a",
        "\"\"",
        "\"unclosed",
        "\"a\" \"b\"",
        "\"a\"b",
        "foo\"bar\"",
    ] {
        assert!(
            quote_sql_identifier(invalid).is_err(),
            "expected error for {invalid:?}"
        );
    }
}
