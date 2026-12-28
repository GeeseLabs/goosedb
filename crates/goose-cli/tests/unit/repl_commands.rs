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
}
