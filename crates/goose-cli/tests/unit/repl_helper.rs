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
use api::repl::ReplSettings;
use api::repl::helper::*;
use api::sql::LocalSql;
use api::tui::Theme;
use api::tui::WorkbenchApp;
use api::tui::highlight_sql_line;
use crossterm::event::KeyCode;
use crossterm::event::KeyEvent;
use crossterm::event::KeyModifiers;
use goose_cli::test_utils as api;
use goose_dataframe::Database;

#[test]
fn validator_keeps_multiline_sql_until_all_statements_are_complete() {
    assert!(is_complete("set note = '{'"));
    assert!(!is_complete("set timezone = 'UTC"));
    assert!(is_complete("set timezone = 'UTC'"));
    for input in [
        "",
        " \t",
        ".tables;",
        "\\dt;",
        "quit;",
        "EXIT",
        "help;",
        "clear",
        ";",
        "/* comment */ ;",
        "-- comment\n; -- trailing comment",
        "SELECT 1; -- ;",
        "SELECT ';';",
        "SELECT 1; /* ; */",
        "SELECT 1; -- ;\n",
        "SELECT\n1; SELECT\n2;",
    ] {
        assert!(is_complete(input), "{input:?}");
    }
    for input in [
        "SELECT ';'",
        "SELECT 1; /* ;",
        "SELECT 1 -- ;",
        "-- step 1; details",
        "/* step 1; details */",
        "SELECT 1; SELECT 'open;",
        "SELECT -- ;\n1",
        "SELECT 1; SELECT",
        "SELECT 1; /* closed */\nSELECT 2",
        ".tables\nSELECT",
    ] {
        assert!(!is_complete(input), "{input:?}");
    }
}

fn replacements(catalog: &CatalogSnapshot, text: &str) -> Vec<String> {
    let ctx = goose_ir::GlobalContext::isolated().build();
    replacements_in(&ctx, catalog, text)
}

fn replacements_in(
    ctx: &goose_ir::GlobalContext,
    catalog: &CatalogSnapshot,
    text: &str,
) -> Vec<String> {
    complete_sql(ctx, text, catalog)
        .1
        .into_iter()
        .map(|pair| pair.replacement)
        .collect()
}

#[test]
fn completion_uses_context_case_and_the_live_catalog() {
    let mut catalog = CatalogSnapshot::new(
        vec!["Cat".to_owned()],
        vec![("Cat.MixedTable".to_owned(), vec!["MixedColumn".to_owned()])],
    );
    assert_eq!(replacements(&catalog, "sel"), ["select"]);
    assert_eq!(replacements(&catalog, "SELECT COAL"), ["COALESCE"]);
    assert!(replacements(&catalog, "CALL DBG").is_empty());
    assert_eq!(replacements(&catalog, "CALL LOAD_S"), ["LOAD_SAMPLE"]);
    assert_eq!(
        replacements(&catalog, "CALL SAMPLE_Q"),
        ["SAMPLE_QUERIES", "SAMPLE_QUERY"]
    );
    assert!(replacements(&catalog, "SELECT * FROM TPCH_Q").is_empty());
    assert_eq!(
        replacements(&catalog, "SELECT * FROM SAMPLE_Q"),
        ["SAMPLE_QUERIES"]
    );
    assert_eq!(
        replacements(&catalog, "SELECT * FROM READ_A"),
        ["READ_AVRO"]
    );
    assert_eq!(replacements(&catalog, "select coal"), ["coalesce"]);
    assert_eq!(
        replacements(&catalog, "SELECT * FROM Cat.M"),
        ["Cat.MixedTable"]
    );
    assert_eq!(
        replacements(&catalog, "SELECT Cat.MixedTable.mi"),
        ["Cat.MixedTable.MixedColumn"]
    );
    assert_eq!(
        replacements(&catalog, "SELECT mixedtable.mi"),
        ["mixedtable.MixedColumn"]
    );
    assert_eq!(replacements(&catalog, "SELECT MixedC"), ["MixedColumn"]);
    assert_eq!(replacements(&catalog, "SELECT * FROM Mix"), ["MixedTable"]);
    assert_eq!(replacements(&catalog, ".mode ma"), ["markdown"]);
    assert_eq!(replacements(&catalog, ".format ma"), ["markdown"]);
    assert_eq!(replacements(&catalog, "USE C"), ["Cat"]);
    assert_eq!(replacements(&catalog, "UNMOUNT C"), ["Cat"]);
    assert!(replacements(&catalog, "SELECT * FROM rece").is_empty());

    catalog = CatalogSnapshot::new(
        vec!["Cat".to_owned()],
        vec![
            ("Cat.MixedTable".to_owned(), vec!["MixedColumn".to_owned()]),
            ("recent".to_owned(), vec!["NewColumn".to_owned()]),
        ],
    );
    assert_eq!(replacements(&catalog, "SELECT * FROM rece"), ["recent"]);
}

#[test]
fn remote_completion_includes_catalog_only_tables() {
    let view = serde_json::json!({
        "rows": [
            ["catalog", "sample", "", "", "", "sample", 0],
            ["schema", "sample", "tpch", "", "", "", 0],
            ["table", "sample", "tpch", "lineitem", "", "sample", 0]
        ]
    });
    let catalog = CatalogSnapshot::remote(&view);
    for prefix in ["SELECT * FROM lin", "SELECT * FROM sample.tpch.lin"] {
        assert_eq!(replacements(&catalog, prefix), ["sample.tpch.lineitem"]);
    }
}

#[test]
fn local_completion_supplies_the_catalog_when_matching_a_table_leaf() {
    let db = goose_dataframe::Database::open(":memory:", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    session
        .set_workspace("[defaults]\ncatalog='sample'")
        .unwrap();
    let snapshot = CatalogSnapshot::local(&session);
    assert_eq!(
        replacements(&snapshot, "select * from nat"),
        ["sample.tpch.nation"]
    );
}

#[test]
fn qualified_completion_preserves_the_short_qualifier_across_catalogs() {
    let catalog = CatalogSnapshot::new(
        vec!["cat1".into(), "cat2".into()],
        [
            ("cat1.orders".into(), vec!["id".into(), "price".into()]),
            ("cat2.orders".into(), vec!["id".into(), "quantity".into()]),
        ],
    );
    assert_eq!(
        replacements(&catalog, "SELECT orders."),
        ["orders.id", "orders.price", "orders.quantity"]
    );
}

#[test]
fn first_sql_word_skips_leading_comments() {
    assert_eq!(
        first_sql_word("  -- migration\n /* outer /* inner */ */ CREATE TABLE t AS SELECT 1"),
        Some("CREATE")
    );
    assert_eq!(first_sql_word("/* incomplete CREATE"), None);
    assert_eq!(first_sql_word("'CREATE'"), None);
}

#[test]
fn completion_expands_home_for_sql_strings_and_meta_paths() {
    let home = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(home.join("folder")).unwrap();
    std::fs::write(home.join("file.sql"), "SELECT 1;").unwrap();
    let global = goose_ir::GlobalContext::isolated()
        .home_dir(home.clone())
        .build();
    let catalog = CatalogSnapshot::default();
    let sql = "SELECT * FROM READ_CSV('~/fi";
    let (start, candidates) = complete_sql(&global, sql, &catalog);
    assert_eq!(&sql[start..], "~/fi");
    assert_eq!(candidates[0].replacement, "~/file.sql");
    assert_eq!(
        replacements_in(&global, &catalog, "\\i ~/fol"),
        ["~/folder/"]
    );
    std::fs::create_dir(home.join("it's here")).unwrap();
    std::fs::write(home.join("it's here/test.sql"), "SELECT 2;").unwrap();
    assert_eq!(
        replacements_in(&global, &catalog, ".read '~/it''s here/te"),
        ["~/it''s here/test.sql"]
    );
    assert_eq!(
        replacements_in(&global, &catalog, ".output stdo"),
        ["stdout"]
    );
    std::fs::remove_dir_all(home).unwrap();
}

#[test]
fn highlighting_respects_unicode_identifiers_and_mono_theme() {
    let sql = "SELECT (表达select + 1), '🐕' -- comment";
    let open = sql.find('(').unwrap();
    let close = sql.find(')').unwrap();

    let dark = Theme::studio_dark();
    let spans = highlight_sql_line(sql, 0, Some((open, close)), 0, 120, dark);
    let rendered: String = spans.iter().map(|s| s.content.as_ref()).collect();
    assert_eq!(rendered, sql);
    assert!(
        spans
            .iter()
            .any(|s| s.content == "SELECT" && s.style.fg == Some(dark.syn_kw))
    );
    assert!(
        spans
            .iter()
            .any(|s| s.content == "(" && s.style.bg == Some(dark.selection_bg))
    );
    assert!(
        spans
            .iter()
            .any(|s| s.content.contains("表达select") && s.style.fg == Some(dark.ink))
    );
    assert!(
        spans
            .iter()
            .any(|s| s.content == "1" && s.style.fg == Some(dark.syn_num))
    );
    assert!(
        spans
            .iter()
            .any(|s| s.content == "'🐕'" && s.style.fg == Some(dark.syn_str))
    );
    assert!(
        spans
            .iter()
            .any(|s| s.content == "-- comment" && s.style.fg == Some(dark.syn_com))
    );

    let mono = Theme::mono();
    let mono_spans = highlight_sql_line(sql, 0, Some((open, close)), 0, 120, mono);
    let mono_rendered: String = mono_spans.iter().map(|s| s.content.as_ref()).collect();
    assert_eq!(mono_rendered, sql);
    assert!(mono_spans.iter().all(|s| s.style.fg.is_none()));
}

#[test]
fn expanded_terminator_and_context_aware_completion_work() {
    assert!(is_complete("SELECT 1\\G"));
    assert!(is_complete("SELECT 1\\G  "));
    assert!(ends_with_expanded_terminator("SELECT 1\\G"));
    assert!(!ends_with_expanded_terminator("SELECT '\\G'"));

    let catalog = CatalogSnapshot::new(
        vec!["lake".to_owned()],
        [
            (
                "lake.orders".to_owned(),
                vec!["order_id".to_owned(), "total_price".to_owned()],
            ),
            (
                "lake.customers".to_owned(),
                vec!["customer_id".to_owned(), "email".to_owned()],
            ),
        ],
    );

    assert_eq!(
        replacements(&catalog, "SELECT * FROM lake.orders o WHERE o.tot"),
        ["o.total_price"]
    );
    assert_eq!(
        replacements(&catalog, "SELECT * FROM lake.orders AS o WHERE o.ord"),
        ["o.order_id"]
    );
    assert_eq!(
        replacements(&catalog, "SELECT * FROM lake.orders WHERE price"),
        ["total_price"]
    );
    let from_cands = replacements(&catalog, "SELECT * FROM ord");
    assert_eq!(from_cands, ["orders"]);

    let ctx = goose_ir::GlobalContext::isolated().build();
    let multiline = "SELECT *\nFROM lake.orders o\nWHERE o.tot";
    let (start, items) = complete_sql(&ctx, multiline, &catalog);
    assert_eq!(&multiline[start..], "o.tot");
    assert_eq!(
        items.into_iter().map(|p| p.replacement).collect::<Vec<_>>(),
        ["o.total_price"]
    );

    assert_eq!(replacements(&catalog, ".expanded a"), ["auto"]);
    assert_eq!(replacements(&catalog, ".format ma"), ["markdown"]);
    assert_eq!(replacements(&catalog, ".mode ma"), ["markdown"]);
    assert_eq!(replacements(&catalog, ".connect lo"), ["local"]);
}

#[test]
fn completion_inspects_local_file_columns_for_csv_parquet_and_goose() {
    let dir = tempfile::tempdir().unwrap();
    let csv_path = dir.path().join("sales.csv");
    std::fs::write(&csv_path, "order_id,customer_city,amount\n1,NYC,42\n").unwrap();

    let parquet_path = dir.path().join("metrics.parquet");
    let schema = std::sync::Arc::new(goose_ir::Schema::new(vec![
        goose_ir::Field::new("device_id", goose_ir::DataType::Int64, false),
        goose_ir::Field::new("temperature", goose_ir::DataType::Float64, true),
    ]));
    let batch = goose_vector::RowVector::new(
        schema.clone(),
        vec![
            goose_vector::Vector::from_scalars(
                &goose_ir::DataType::Int64,
                &[goose_ir::ScalarValue::Int64(1)],
            )
            .unwrap(),
            goose_vector::Vector::from_scalars(
                &goose_ir::DataType::Float64,
                &[goose_ir::ScalarValue::Float64(21.5)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    goose_io::write_parquet_file(&parquet_path, &schema, &[batch], 1024).unwrap();

    let ctx = goose_ir::GlobalContext::isolated().build();
    let catalog = CatalogSnapshot::default();
    let csv_sql = format!("FROM '{}' WHERE cust", csv_path.display());
    assert_eq!(replacements_in(&ctx, &catalog, &csv_sql), ["customer_city"]);
    let alias_sql = format!("SELECT * FROM '{}' AS s WHERE s.ord", csv_path.display());
    assert_eq!(replacements_in(&ctx, &catalog, &alias_sql), ["s.order_id"]);
    let pq_sql = format!(
        "SELECT * FROM read_parquet('{}') m WHERE m.temp",
        parquet_path.display()
    );
    assert_eq!(replacements_in(&ctx, &catalog, &pq_sql), ["m.temperature"]);
}

#[test]
fn path_completion_caps_large_directories_but_still_finds_matching_prefix() {
    let dir = std::env::temp_dir().join(format!("goose-path-cap-{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    for i in 0..320 {
        std::fs::write(dir.join(format!("item_{i:04}.txt")), "").unwrap();
    }
    std::fs::write(dir.join("zzz_target.sql"), "SELECT 1;").unwrap();

    let ctx = goose_ir::GlobalContext::isolated().build();
    let catalog = CatalogSnapshot::default();
    let dir_path = format!("{}/", dir.display().to_string().replace('\\', "/"));
    let dir_prefix = format!(".read {dir_path}");
    let (_, all_items) = complete_sql(&ctx, &dir_prefix, &catalog);
    assert_eq!(all_items.len(), 256);

    let specific_prefix = format!("{dir_prefix}zzz_");
    assert_eq!(
        replacements(&catalog, &specific_prefix),
        [format!("{dir_path}zzz_target.sql")]
    );

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn hierarchical_completion_expands_level_by_level_instead_of_flattening() {
    let catalog = CatalogSnapshot::new(
        vec!["sample".to_owned(), "lake".to_owned()],
        [
            (
                "sample.tpch.lineitem".to_owned(),
                vec!["l_orderkey".to_owned(), "l_partkey".to_owned()],
            ),
            (
                "sample.tpch.nation".to_owned(),
                vec!["n_nationkey".to_owned(), "n_name".to_owned()],
            ),
            ("sample.nyc.trips".to_owned(), vec!["trip_id".to_owned()]),
            ("local_events".to_owned(), vec!["event_id".to_owned()]),
        ],
    );

    let ctx = goose_ir::GlobalContext::isolated().build();
    // Level 1: FROM shows top-level namespaces (`sample.`) and unqualified tables, not flattened
    // leaves.
    let (_, top_items) = complete_sql(&ctx, "SELECT * FROM ", &catalog);
    assert!(
        top_items.iter().any(|c| c.replacement == "sample."
            && c.kind == CompletionKind::Namespace
            && c.expandable),
        "{top_items:?}"
    );
    assert!(
        top_items
            .iter()
            .any(|c| c.replacement == "local_events" && c.kind == CompletionKind::Table),
        "{top_items:?}"
    );
    assert!(
        !top_items.iter().any(|c| c.replacement.contains(".tpch.")),
        "top level must not flatten nested schemas/tables: {top_items:?}"
    );

    // Level 2: `sample.` expands only direct child namespaces (`nyc.`, `tpch.`), not leaf tables.
    let (_, level2) = complete_sql(&ctx, "SELECT * FROM sample.", &catalog);
    let level2_reps: Vec<&str> = level2.iter().map(|c| c.replacement.as_str()).collect();
    assert_eq!(level2_reps, ["sample.nyc.", "sample.tpch."]);
    assert!(
        level2
            .iter()
            .all(|c| c.kind == CompletionKind::Namespace && c.expandable)
    );
    assert_eq!(level2[0].display, "nyc.");
    assert_eq!(level2[1].display, "tpch.");

    // Level 3: `sample.tpch.` expands direct child tables with short display labels.
    let (_, level3) = complete_sql(&ctx, "SELECT * FROM sample.tpch.", &catalog);
    let level3_reps: Vec<&str> = level3.iter().map(|c| c.replacement.as_str()).collect();
    assert_eq!(level3_reps, ["sample.tpch.lineitem", "sample.tpch.nation"]);
    assert_eq!(level3[0].display, "lineitem");
    assert_eq!(level3[1].display, "nation");

    // Level 4: `sample.tpch.nation.` expands columns with short display labels.
    let (_, level4) = complete_sql(&ctx, "SELECT sample.tpch.nation.", &catalog);
    let level4_reps: Vec<&str> = level4.iter().map(|c| c.replacement.as_str()).collect();
    assert_eq!(
        level4_reps,
        [
            "sample.tpch.nation.n_name",
            "sample.tpch.nation.n_nationkey"
        ]
    );
    assert_eq!(level4[0].display, "n_name");

    // Direct leaf shortcut still works when typing a known leaf prefix.
    assert_eq!(replacements(&catalog, "SELECT * FROM nat"), ["nation"]);

    // `.mode` is marked expandable into output formats.
    let (_, mode_cmds) = complete_sql(&ctx, ".mo", &catalog);
    assert_eq!(mode_cmds.len(), 1);
    assert_eq!(mode_cmds[0].replacement, ".mode");
    assert!(mode_cmds[0].expandable);
}

#[test]
fn scope_pipeline_completion_tracks_columns_and_highlights_keywords() {
    let catalog = CatalogSnapshot::new(
        vec!["lake".to_owned()],
        [(
            "lake.orders".to_owned(),
            vec![
                "order_id".to_owned(),
                "status".to_owned(),
                "total_price".to_owned(),
            ],
        )],
    );

    // After a leading-FROM table, ScopeQL stage keywords are offered.
    let stage_cands = replacements(&catalog, "FROM lake.orders ");
    for kw in [
        "WHERE",
        "SELECT",
        "GROUP BY",
        "AGGREGATE",
        "WINDOW",
        "DISTINCT ON",
        "SAMPLE",
        "SUMMARIZE",
        "INSERT INTO",
    ] {
        assert!(
            stage_cands.iter().any(|c| c == kw),
            "expected `{kw}` in {stage_cands:?}"
        );
    }

    // Completed SELECT replaces active columns and excludes dropped columns.
    let after_select = replacements(
        &catalog,
        "FROM lake.orders SELECT order_id, total_price * 2 AS doubled WHERE ",
    );
    assert!(
        after_select.iter().any(|c| c == "order_id"),
        "{after_select:?}"
    );
    assert!(
        after_select.iter().any(|c| c == "doubled"),
        "{after_select:?}"
    );
    assert!(
        !after_select.iter().any(|c| c == "status"),
        "dropped column `status` should not be prioritized: {after_select:?}"
    );
    assert!(
        !replacements(&catalog, "FROM lake.orders SELECT order_id WHERE sta")
            .iter()
            .any(|c| c == "status")
    );

    // Wildcard EXCLUDE and RENAME update the tracked pipeline columns.
    let after_wildcard = replacements(
        &catalog,
        "FROM lake.orders SELECT * EXCLUDE (status) RENAME (total_price AS amount) WHERE ",
    );
    assert!(
        after_wildcard.iter().any(|c| c == "amount"),
        "{after_wildcard:?}"
    );
    assert!(
        after_wildcard.iter().any(|c| c == "order_id"),
        "{after_wildcard:?}"
    );
    assert!(
        !after_wildcard.iter().any(|c| c == "status"),
        "{after_wildcard:?}"
    );
    assert!(
        !after_wildcard.iter().any(|c| c == "total_price"),
        "{after_wildcard:?}"
    );

    // GROUP BY + AGGREGATE exposes group keys + aggregate aliases.
    let after_agg = replacements(
        &catalog,
        "FROM lake.orders GROUP BY status AGGREGATE count() AS cnt WHERE ",
    );
    assert!(after_agg.iter().any(|c| c == "status"), "{after_agg:?}");
    assert!(after_agg.iter().any(|c| c == "cnt"), "{after_agg:?}");
    assert!(!after_agg.iter().any(|c| c == "order_id"), "{after_agg:?}");

    // WINDOW preserves existing columns and appends window aliases.
    let after_win = replacements(
        &catalog,
        "FROM lake.orders GROUP BY status WITHIN GROUP ORDER BY order_id WINDOW row_number() AS rn WHERE ",
    );
    assert!(after_win.iter().any(|c| c == "order_id"), "{after_win:?}");
    assert!(after_win.iter().any(|c| c == "rn"), "{after_win:?}");

    // Syntax highlighting recognizes ScopeQL keywords and COUNT_DISTINCT.
    let dark = Theme::studio_dark();
    let sql = "FROM orders SAMPLE 10 PERCENT GROUP BY status WITHIN GROUP ORDER BY id AGGREGATE COUNT_DISTINCT(id)";
    let spans = highlight_sql_line(sql, 0, None, 0, 140, dark);
    for kw in ["SAMPLE", "WITHIN", "AGGREGATE"] {
        assert!(
            spans
                .iter()
                .any(|s| s.content == kw && s.style.fg == Some(dark.syn_kw)),
            "expected `{kw}` to be highlighted as keyword in {spans:?}"
        );
    }
    assert!(
        spans
            .iter()
            .any(|s| s.content == "COUNT_DISTINCT" && s.style.fg == Some(dark.syn_fn)),
        "expected COUNT_DISTINCT to be highlighted as function in {spans:?}"
    );

    // TUI editor auto-triggers completion after ScopeQL pipeline clauses (`GROUP BY `, `AGGREGATE
    // `).
    let ctx = goose_ir::GlobalContext::builder_from_host().build();
    let db = Database::open(":memory:", Default::default()).unwrap();
    let local = LocalSql::new(&ctx, &db).unwrap();
    let snapshot = local.catalog_snapshot();
    let mut settings = ReplSettings::new(&ctx, OutputFormat::Table, false, false, true);
    settings.editor.history_file = None;
    let mut app = WorkbenchApp::new(
        "local:memory/default".to_owned(),
        "local".to_owned(),
        vec!["sample".to_owned()],
        snapshot,
        settings,
    );
    app.handle_paste("FROM sample.tpch.nation GROUP BY");
    app.handle_key(KeyEvent::new(KeyCode::Char(' '), KeyModifiers::NONE), 10);
    let popup = app
        .editor
        .completion
        .as_ref()
        .expect("GROUP BY <space> should auto-trigger ScopeQL column completion");
    assert!(
        popup.items.iter().any(|c| c.replacement == "n_nationkey"),
        "{:?}",
        popup.items
    );
    app.editor.clear();
    app.handle_paste("FROM sample.tpch.nation AGGREGATE");
    app.handle_key(KeyEvent::new(KeyCode::Char(' '), KeyModifiers::NONE), 20);
    let agg_popup = app
        .editor
        .completion
        .as_ref()
        .expect("AGGREGATE <space> should auto-trigger aggregate function completion");
    assert!(
        agg_popup
            .items
            .iter()
            .any(|c| c.replacement == "COUNT_DISTINCT"),
        "{:?}",
        agg_popup.items
    );
}
