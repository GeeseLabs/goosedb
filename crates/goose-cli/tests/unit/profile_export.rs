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

use std::io;
use std::io::Write;

use api::profile::export::charts::Chart;
use api::profile::export::*;
use goose_cli::test_utils as api;
use serde_json::json;

#[test]
fn report_preserves_sample_counts_and_keeps_data_in_the_json_element() {
    let dir = tempfile::tempdir().unwrap();
    let put = |name: &str, data| {
        std::fs::write(dir.path().join(name), serde_json::to_vec(&data).unwrap()).unwrap()
    };
    put(
        "result.json",
        json!({"query_id":"job_42","wall_ms":1.5,"rows":[["private result row"]],"profile":null}),
    );
    put(
        "trace.json",
        json!({"traceEvents":[
        {"ph":"X","pid":7,"tid":2,"ts":3,"dur":2,"name":"Scan","cat":"compute","args":{}},
        {"ph":"M","pid":7,"tid":2,"name":"thread_name","args":{"name":"worker 2"}}
    ],"dropped":0}),
    );
    put(
        "profile.json",
        json!({"pid":7,"query_id":"7-test","query_wall_ns":1500000,"groups":[
            {"tid":2, "operator":"Scan", "state":"compute", "wall_ns":2000, "cpu_ns_per_row":0.9536887756179641}
        ]}),
    );
    let frame = "leaf</script>&滤波\u{0002}";
    put(
        "cpu.json",
        json!({"libs":[{"name":"engine"}],"threads":[{
            "samples":{"stack":[1,1,0,null],"weight":[2,1,1,4]},
            "stackTable":{"prefix":[null,0],"frame":[0,1]},
            "frameTable":{"func":[0,1]},"funcTable":{"name":[0,1],"resource":[-1,0]},"resourceTable":{"lib":[0]},"stringArray":["main",frame]
        }]}),
    );
    from_capture(dir.path(), &dir.path().join("profile.html"), false).unwrap();
    from_capture(dir.path(), &dir.path().join("profile.svg"), false).unwrap();
    let html = std::fs::read_to_string(dir.path().join("profile.html")).unwrap();
    let charset = b"<meta charset=\"UTF-8\"";
    assert!(
        html.as_bytes()[..1024]
            .windows(charset.len())
            .any(|w| w == charset)
    );
    let (_, content) = html
        .split_once("<script id=\"goose-profile\" type=\"application/json\">")
        .unwrap();
    let (data, _) = content.split_once("</script>").unwrap();
    let data: serde_json::Value = serde_json::from_str(data).unwrap();
    assert_eq!(data["charts"][0]["lanes"][0]["name"], "worker 2 (2)");
    assert_eq!(
        data["groups"][0]["cpu_ns_per_row"].as_f64(),
        Some(0.9536887756179641)
    );
    let flame = &data["charts"][1];
    assert_eq!(flame["extent"], 4.0);
    assert_eq!(flame["lanes"][1]["bars"][0]["width"], 3.0);
    assert_eq!(
        flame["lanes"][1]["bars"][0]["label"],
        format!("engine · {frame}")
    );
    assert!(!html.contains("private result row"));
    let svg = std::fs::read_to_string(dir.path().join("profile.svg")).unwrap();
    assert!(svg.contains("leaf&lt;/script&gt;&amp;滤波"));
    assert!(!svg.contains('\u{0002}'));
}

#[test]
fn keeps_old_output_when_exact_summaries_exceed_the_budget() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("report.html");
    let mut report = Report::default();
    report.sql = Some("x".repeat(LIMIT));
    std::fs::write(&path, b"previous report").unwrap();
    assert!(
        write_report(&path, report, false)
            .unwrap_err()
            .to_string()
            .contains("--no-sql")
    );
    assert_eq!(std::fs::read(path).unwrap(), b"previous report");
    let mut cpu = Report::default();
    cpu.charts.push(Chart {
        title: "Sampled CPU stacks",
        unit: "samples",
        extent: 1.0,
        lanes: vec![charts::Lane {
            name: "stack".into(),
            bars: vec![charts::Bar {
                label: "cpu".repeat(LIMIT / 3),
                width: 1.0,
                ..Default::default()
            }],
        }],
    });
    for svg in [false, true] {
        let why = oversize_message(&cpu, svg).unwrap();
        assert!(why.contains("Sampled CPU stacks") && why.contains("samply load"));
        assert!(!why.contains("--no-sql"));
    }
    let mut writer = Limited {
        data: vec![0; LIMIT - 1],
    };
    writer.write_all(&[1]).unwrap();
    assert_eq!(
        writer.write_all(&[2]).unwrap_err().kind(),
        io::ErrorKind::FileTooLarge
    );
}

#[test]
fn same_named_nodes_keep_distinct_ids_and_legacy_trees_stay_unattributed() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let put = |name: &str, data| {
        std::fs::write(dir.join(name), serde_json::to_vec(&data).unwrap()).unwrap()
    };
    let id = u64::MAX;
    let second = id - 1;
    let metrics = goose_control::MetricsDto::default();
    let node = |id: u64| json!({"operator":"Scan (secret-literal)","metrics":metrics,"local_operator_ids":[id.to_string()],"children":[]});
    let tree = json!({"operator":"Join","metrics":metrics,"children":[node(id),node(second)]});
    let out = dir.join("safe.html");
    std::fs::write(dir.join("query.sql"), "SELECT 'secret-literal'").unwrap();
    put(
        "profile.json",
        json!({"pid":11,"query_id":"11-a","query_wall_ns":10000,"groups":[
            {"tid":1,"operator":"Scan","operator_id":id,"state":"exchange input","wall_ns":2000,"input_rows":0},
            {"tid":2,"operator":"Scan","operator_id":second,"state":"downstream","wall_ns":4000}
        ]}),
    );
    put(
        "trace.json",
        json!({"traceEvents":[{"name":"Scan","ph":"X","cat":"exchange input","pid":11,"tid":1,"ts":0,"dur":2,"args":{"operator_id":id,"input_rows":0}}],"dropped":3}),
    );
    let payload = || {
        let text = std::fs::read_to_string(&out).unwrap();
        let (_, tail) = text
            .split_once("<script id=\"goose-profile\" type=\"application/json\">")
            .unwrap();
        serde_json::from_str::<serde_json::Value>(tail.split_once("</script>").unwrap().0).unwrap()
    };
    put("result.json", json!({"capture_id":"11-a","profile":tree}));
    from_capture(dir, &out, true).unwrap();
    let data = payload();
    assert_eq!(data["charts"].as_array().unwrap().len(), 1);
    assert_eq!(data["dropped_intervals"], 3);
    assert!(!data.to_string().contains("secret-literal"));
    assert_eq!(data["groups"][0]["operator_id"], id.to_string());
    assert_eq!(data["groups"][1]["operator_id"], second.to_string());
    assert_eq!(
        data["profile"]["children"][1]["local_operator_ids"][0],
        second.to_string()
    );
    assert_eq!(data["groups"][0]["input_rows"], 0);
    assert!(data["groups"][1]["input_rows"].is_null());
    assert_eq!(
        data["charts"][0]["lanes"][0]["bars"][0]["details"]["operator_id"],
        id.to_string()
    );
    put("result.json", json!({"profile":tree}));
    from_capture(dir, &out, false).unwrap();
    assert!(
        payload()["profile"]["children"][0]
            .get("local_operator_ids")
            .is_none()
    );
    assert_eq!(payload()["sql"], "SELECT 'secret-literal'");
    put(
        "result.json",
        json!({"capture_id":"11-other","profile":tree}),
    );
    assert!(
        from_capture(dir, &out, false)
            .unwrap_err()
            .to_string()
            .contains("different capture")
    );
    std::fs::remove_file(dir.join("result.json")).unwrap();
    from_capture(dir, &out, true).unwrap();
    assert!(payload()["profile"].is_null());
}

#[test]
fn exports_memory_timeline_with_vm_hwm_warning_to_html_and_svg() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let put =
        |name, value| std::fs::write(dir.join(name), serde_json::to_vec(&value).unwrap()).unwrap();
    put(
        "profile.json",
        json!({"pid":7,"query_id":"7-mem","query_wall_ns":20_000_000,"groups":[]}),
    );
    put(
        "trace.json",
        json!({"traceEvents":[
            {"ph":"M","name":"process_name","pid":7,"tid":0,"args":{"name":"SQL 7-mem"}},
            {"ph":"X","name":"HashAgg","cat":"compute","pid":7,"tid":1,"ts":5000.0,"dur":10000.0,"args":{"operator_id":5,"phase":"radix_finalize"}}
        ],"dropped":0}),
    );
    let mib = 1024u64 * 1024;
    put(
        "memory.json",
        json!({
            "pid": 7,
            "interval_ms": 15,
            "vm_hwm_bytes": 120 * mib,
            "samples": [
                {"t_ns": 0, "rss_bytes": 40 * mib, "allocated_bytes": 20 * mib, "active_bytes": 22 * mib, "resident_bytes": 30 * mib, "retained_bytes": 50 * mib},
                {"t_ns": 10_000_000, "rss_bytes": 100 * mib, "allocated_bytes": 60 * mib, "active_bytes": 65 * mib, "resident_bytes": 80 * mib, "retained_bytes": 110 * mib}
            ]
        }),
    );
    let html_path = dir.join("out.html");
    let svg_path = dir.join("out.svg");
    from_capture(dir, &html_path, true).unwrap();
    from_capture(dir, &svg_path, true).unwrap();

    let html = std::fs::read_to_string(&html_path).unwrap();
    let (_, tail) = html
        .split_once("<script id=\"goose-profile\" type=\"application/json\">")
        .unwrap();
    let data: serde_json::Value =
        serde_json::from_str(tail.split_once("</script>").unwrap().0).unwrap();
    assert_eq!(data["memory"]["between_samples_warning"], true);
    assert_eq!(
        data["memory"]["peak_rss"]["breakdown"]["non_jemalloc_rss_bytes"],
        20 * mib
    );
    assert_eq!(
        data["memory"]["peak_rss"]["active_operators"][0]["operator"],
        "HashAgg"
    );

    let svg = std::fs::read_to_string(&svg_path).unwrap();
    assert!(svg.contains("Memory timeline"));
    assert!(svg.contains("Peak may have occurred between samples"));
    assert!(svg.contains("HashAgg / radix_finalize (1t)"));
}

#[test]
fn export_capture_to_goose_profile_v1_and_back_to_html() {
    let dir_guard = tempfile::tempdir().unwrap();
    let dir = dir_guard.path();
    let put = |name: &str, data| {
        std::fs::write(dir.join(name), serde_json::to_vec(&data).unwrap()).unwrap()
    };
    std::fs::write(dir.join("query.sql"), "SELECT 'secret_token_99'").unwrap();
    put(
        "result.json",
        json!({
            "query_id": "job_v1_roundtrip",
            "capture_id": "7-v1",
            "wall_ms": 4.2,
            "profile": {
                "operator": "Projection ('secret_token_99')",
                "local_operator_ids": ["11"],
                "metrics": {
                    "wall_time_ms": 4.2,
                    "rows_in": 1,
                    "rows_out": 1,
                    "batches_in": 1,
                    "batches_out": 1,
                    "morsels_processed": 1,
                    "bytes_scanned": 0,
                    "pruned_row_groups": 0,
                    "pruned_files": 0
                },
                "children": []
            }
        }),
    );
    put(
        "trace.json",
        json!({"traceEvents":[
            {"ph":"X","pid":7,"tid":2,"ts":0,"dur":100,"name":"Projection","cat":"compute","args":{}},
            {"ph":"M","pid":7,"tid":2,"name":"thread_name","args":{"name":"worker 2"}}
        ],"dropped":0}),
    );
    put(
        "profile.json",
        json!({"pid":7,"query_id":"7-v1","query_wall_ns":4200000,"groups":[]}),
    );

    let full_v1 = dir.join("out.gprof.jsonl");
    let redacted_v1 = dir.join("out-redacted.gprof.jsonl");
    let rebuilt_html = dir.join("from-v1.html");

    from_capture(dir, &full_v1, false).unwrap();
    from_capture(dir, &redacted_v1, true).unwrap();
    from_capture(&full_v1, &rebuilt_html, false).unwrap();

    let raw_full = std::fs::read_to_string(&full_v1).unwrap();
    let doc = goose_control::profile_v1::ProfileDocument::from_ndjson(&raw_full).unwrap();
    assert_eq!(doc.header.format, "goose-profile-v1");
    assert_eq!(doc.header.schema_version, 1);
    assert!(!doc.header.redacted);
    assert_eq!(
        doc.header.query.sql.as_deref(),
        Some("SELECT 'secret_token_99'")
    );
    assert_eq!(doc.header.nodes.len(), 1);
    assert_eq!(doc.lanes.len(), 1);

    let raw_redacted = std::fs::read_to_string(&redacted_v1).unwrap();
    assert!(!raw_redacted.contains("secret_token_99"));
    let doc_redacted =
        goose_control::profile_v1::ProfileDocument::from_ndjson(&raw_redacted).unwrap();
    assert!(doc_redacted.header.redacted);
    assert_eq!(doc_redacted.header.nodes[0].label, "Projection");

    let html = std::fs::read_to_string(&rebuilt_html).unwrap();
    let (_, content) = html
        .split_once("<script id=\"goose-profile\" type=\"application/json\">")
        .unwrap();
    let (data, _) = content.split_once("</script>").unwrap();
    let parsed: serde_json::Value = serde_json::from_str(data).unwrap();
    assert_eq!(parsed["query_id"], "7-v1");
    assert_eq!(
        parsed["profile"]["operator"],
        "Projection ('secret_token_99')"
    );
    assert_eq!(parsed["charts"][0]["lanes"][0]["name"], "worker 2 (2)");
}

#[test]
fn operator_report_and_empty_svg_always_have_positive_height_and_escaped_xml() {
    use api::output::QueryOutput;
    use goose_control::MetricsDto;
    use goose_control::ProfileNodeDto;
    use goose_control::RoutingMode;
    use goose_ir::Schema;

    fn parse_svg_height(svg: &str) -> usize {
        let (_, after_h) = svg.split_once(r#"height=""#).expect("svg height attribute");
        let (h_str, _) = after_h.split_once('"').unwrap();
        let height: usize = h_str.parse().expect("numeric height");
        assert!(
            svg.contains(&format!(r#"viewBox="0 0 1200 {height}""#)),
            "viewBox must match height={height} in:\n{svg}"
        );
        assert!(svg.starts_with("<svg ") && svg.trim_end().ends_with("</svg>"));
        height
    }

    let dir = tempfile::tempdir().unwrap();

    // 1. Completely empty Report::default() and zero-operator DDL QueryOutput never emit height=0.
    let empty_svg_path = dir.path().join("empty.svg");
    write_report(&empty_svg_path, Report::default(), true).unwrap();
    let empty_svg = std::fs::read_to_string(&empty_svg_path).unwrap();
    assert!(parse_svg_height(&empty_svg) > 0, "{empty_svg}");
    assert!(
        empty_svg.contains("No operator breakdown recorded"),
        "{empty_svg}"
    );

    let ddl_out = QueryOutput {
        placement: api::output::Placement::Local,
        query_id: "job_ddl_1".to_owned(),
        wall_ms: f64::NAN,
        schema: Schema::new(Vec::new()),
        batches: Vec::new(),
        routing_mode: RoutingMode::LocalScaleUp,
        total_rows: 0,
        bytes_scanned: 0,
        io_bytes: None,
        pruned_files: 0,
        file_counts_incomplete: false,
        pruned_row_groups: 0,
        plans: String::new(),
        profile: None,
        sink_summary: None,
        explain_text: None,
    };
    let ddl_svg_path = dir.path().join("ddl.svg");
    operator_report(
        &ddl_svg_path,
        &ddl_out,
        "CREATE TABLE \"t<1>\" (a INT)",
        false,
    )
    .unwrap();
    let ddl_svg = std::fs::read_to_string(&ddl_svg_path).unwrap();
    assert!(parse_svg_height(&ddl_svg) > 0, "{ddl_svg}");
    assert!(ddl_svg.contains("&quot;t&lt;1&gt;&quot;"), "{ddl_svg}");
    assert!(!ddl_svg.contains("NaN"), "{ddl_svg}");

    // 2. Multi-operator profile with XML special chars `<>&"'`, control bytes, spill/scan metrics,
    //    and non-finite / zero durations.
    let profile_tree = ProfileNodeDto {
        query_timing_ns: None,
        pipelines: Vec::new(),
        stage_memory: Vec::new(),
        omitted_stage_memory_count: 0,
        shuffle: None,
        local_operator_ids: Vec::new(),
        operator: "HashJoin (a < 5 & b > \"x\" 'y' \u{0000}\u{0002}</svg></script>)".to_owned(),
        metrics: MetricsDto {
            wall_time_ms: 3.75,
            rows_in: 120,
            rows_out: 42,
            spilled_bytes: 4096,
            ..MetricsDto::default()
        },
        children: vec![
            ProfileNodeDto {
                query_timing_ns: None,
                pipelines: Vec::new(),
                stage_memory: Vec::new(),
                omitted_stage_memory_count: 0,
                shuffle: None,
                local_operator_ids: Vec::new(),
                operator: "ParquetScan ('orders&2026.parquet')".to_owned(),
                metrics: MetricsDto {
                    wall_time_ms: 1.25,
                    rows_in: 0,
                    rows_out: 120,
                    bytes_scanned: 8192,
                    ..MetricsDto::default()
                },
                children: Vec::new(),
            },
            ProfileNodeDto {
                query_timing_ns: None,
                pipelines: Vec::new(),
                stage_memory: Vec::new(),
                omitted_stage_memory_count: 0,
                shuffle: None,
                local_operator_ids: Vec::new(),
                operator: "ValuesExec".to_owned(),
                metrics: MetricsDto {
                    wall_time_ms: 0.0,
                    rows_in: 0,
                    rows_out: 1,
                    ..MetricsDto::default()
                },
                children: Vec::new(),
            },
        ],
    };
    let query_out = QueryOutput {
        query_id: "job_xml_7".to_owned(),
        wall_ms: 4.5,
        routing_mode: RoutingMode::DistributedCluster,
        total_rows: 42,
        bytes_scanned: 8192,
        profile: Some(profile_tree),
        ..ddl_out
    };

    let full_svg_path = dir.path().join("full.svg");
    let sql = "SELECT * FROM \"t&1\" WHERE note = '<tag>' AND q = \"double\"";
    operator_report(&full_svg_path, &query_out, sql, false).unwrap();
    let full_svg = std::fs::read_to_string(&full_svg_path).unwrap();
    assert!(parse_svg_height(&full_svg) > 200, "{full_svg}");
    assert!(full_svg.contains("Operator wall time"), "{full_svg}");
    assert!(full_svg.contains("Operator output rows"), "{full_svg}");
    assert!(full_svg.contains("3 operators"), "{full_svg}");
    assert!(
        full_svg.contains("&lt; 5 &amp; b &gt; &quot;x&quot; &apos;y&apos;"),
        "{full_svg}"
    );
    assert!(!full_svg.contains("</script>"), "{full_svg}");
    assert_eq!(full_svg.matches("</svg>").count(), 1, "{full_svg}");
    assert!(!full_svg.contains('\u{0000}') && !full_svg.contains('\u{0002}'));

    // 3. `--no-sql` (`no_sql = true`) strips both SQL preview and operator expressions.
    let redacted_svg_path = dir.path().join("redacted.svg");
    operator_report(
        &redacted_svg_path,
        &query_out,
        "SELECT 'top_secret_42'",
        true,
    )
    .unwrap();
    let redacted_svg = std::fs::read_to_string(&redacted_svg_path).unwrap();
    assert!(parse_svg_height(&redacted_svg) > 200, "{redacted_svg}");
    assert!(!redacted_svg.contains("top_secret_42"), "{redacted_svg}");
    assert!(!redacted_svg.contains("orders&amp;2026"), "{redacted_svg}");
    assert!(redacted_svg.contains("HashJoin"), "{redacted_svg}");
    assert!(redacted_svg.contains("ParquetScan"), "{redacted_svg}");
}
