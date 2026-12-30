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

use std::fs;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use goose_control::ControlPlane;
use goose_control::JobOptions;
use goose_control::JobRecord;
use goose_control::JobRequest;
use goose_control::JobStore;
use goose_control::MemoryJobStore;
use goose_control::history::*;
use goose_exec::ExecutionProfile;
use goose_exec::ExecutionProfileNode;
use goose_exec::MetricsSnapshot;
use goose_exec::ProfileOperatorKind;
use goose_ir::DataType;
use goose_ir::ScalarValue;

#[test]
fn json_cells_distinguish_nulls_and_preserve_large_integers() {
    let wire_variant = |json| {
        scalar_to_wire_json(&ScalarValue::Variant(
            goose_ir::variant::parse_json(json).unwrap(),
        ))
    };
    assert!(scalar_to_wire_json(&ScalarValue::Null(DataType::Variant)).is_null());
    assert_eq!(wire_variant("null"), "null");
    assert_eq!(wire_variant(r#""null""#), r#""null""#);
    assert_eq!(
        scalar_to_wire_json(&ScalarValue::Int64(i64::MIN)),
        i64::MIN.to_string()
    );
    assert_eq!(
        scalar_to_wire_json(&ScalarValue::UInt64(u64::MAX)),
        u64::MAX.to_string()
    );
    assert_eq!(
        scalar_to_wire_json(&ScalarValue::Int64((1 << 53) - 1)),
        (1_i64 << 53) - 1
    );
    // Raw `scalar_to_json` stays unquoted for JSONL exports (`COPY ... TO '*.jsonl'`).
    assert_eq!(
        scalar_to_json(&ScalarValue::Variant(
            goose_ir::variant::parse_json(r#""hello""#).unwrap()
        )),
        "hello"
    );
    assert!(
        scalar_to_json(&ScalarValue::Variant(
            goose_ir::variant::parse_json("null").unwrap()
        ))
        .is_null()
    );
}

#[test]
fn incomplete_file_counts_survive_exchange_aggregation_and_profile_json() {
    let mut profile = ExecutionProfile {
        root: Some(ExecutionProfileNode {
            kind: ProfileOperatorKind::ExchangeSource { exchange_id: 1 },
            operator: "exchange".into(),
            rf_meta: Default::default(),
            metrics: Default::default(),
            children: vec![],
        }),
        ..Default::default()
    };
    assert!(!profile.aggregate_file_counts_incomplete());
    profile.exchange_profiles.insert(
        1,
        ExecutionProfileNode {
            kind: ProfileOperatorKind::Scan {
                table_name: "t".into(),
            },
            operator: "scan".into(),
            rf_meta: Default::default(),
            metrics: MetricsSnapshot {
                pruned_files: 2,
                file_counts_incomplete: true,
                ..Default::default()
            },
            children: vec![],
        },
    );
    assert_eq!(profile.aggregate_pruned_files(), 2);
    assert!(profile.aggregate_file_counts_incomplete());

    let json = serde_json::to_value(execution_profile_to_dto(&profile).unwrap()).unwrap();
    assert!(json["metrics"].get("file_counts_incomplete").is_none());
    let scan = &json["children"][0]["metrics"];
    assert_eq!(scan["pruned_files"], 2);
    assert_eq!(scan["file_counts_incomplete"], true);
    let restored: ProfileNodeDto = serde_json::from_value(json).unwrap();
    assert!(!restored.metrics.file_counts_incomplete);
    assert!(restored.children[0].metrics.file_counts_incomplete);
}

/// Every TopN counter reaches exported profile JSON and reads back; nodes without TopN
/// work omit the object, and profiles written before it existed still parse.
#[test]
fn topn_counters_survive_profile_json() {
    let counters = goose_exec::TopNCounters {
        ingest_ns: 11,
        merge_ns: 12,
        comparisons: 13,
        replacements: 14,
        payload_copies: 15,
        pruned_splits: 16,
    };
    let profile = ExecutionProfile {
        root: Some(ExecutionProfileNode {
            kind: ProfileOperatorKind::TopN,
            operator: "TopNExec (fetch=10)".into(),
            rf_meta: Default::default(),
            metrics: MetricsSnapshot {
                topn: counters,
                ..Default::default()
            },
            children: vec![ExecutionProfileNode {
                kind: ProfileOperatorKind::Scan {
                    table_name: "t".into(),
                },
                operator: "scan".into(),
                rf_meta: Default::default(),
                metrics: Default::default(),
                children: vec![],
            }],
        }),
        ..Default::default()
    };
    let json = serde_json::to_value(execution_profile_to_dto(&profile).unwrap()).unwrap();
    let topn = &json["metrics"]["topn"];
    for (field, value) in [
        ("ingest_ns", 11),
        ("merge_ns", 12),
        ("comparisons", 13),
        ("replacements", 14),
        ("payload_copies", 15),
        ("pruned_splits", 16),
    ] {
        assert_eq!(topn[field], value, "{field}");
    }
    assert!(json["children"][0]["metrics"].get("topn").is_none());
    let restored: ProfileNodeDto = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(
        restored.metrics.topn,
        Some(TopNDto {
            ingest_ns: 11,
            merge_ns: 12,
            comparisons: 13,
            replacements: 14,
            payload_copies: 15,
            pruned_splits: 16,
        })
    );
    assert_eq!(restored.children[0].metrics.topn, None);

    // An older profile without the object, and a partial one, still parse.
    let mut older = json;
    older["metrics"].as_object_mut().unwrap().remove("topn");
    let restored: ProfileNodeDto = serde_json::from_value(older.clone()).unwrap();
    assert_eq!(restored.metrics.topn, None);
    older["metrics"]["topn"] = serde_json::json!({ "pruned_splits": 3 });
    let restored: ProfileNodeDto = serde_json::from_value(older).unwrap();
    assert_eq!(
        restored.metrics.topn,
        Some(TopNDto {
            pruned_splits: 3,
            ..Default::default()
        })
    );
}

mod task_tails {
    use goose_exec::ExecutionProfile;
    use goose_exec::ExecutionProfileNode;
    use goose_exec::ProfileOperatorKind;
    use goose_exec::metrics::shuffle::ShuffleEdge;
    use goose_exec::metrics::shuffle::ShuffleMetric;
    use goose_exec::metrics::shuffle::ShuffleProfile;
    use goose_exec::metrics::tails::Attempt;
    use goose_exec::metrics::tails::TaskStage;
    use goose_exec::metrics::tails::TaskTails;

    const STAGE_BYTES: usize = 16 * 1024;
    const QUERY_BYTES: usize = 1024 * 1024 - 512;

    fn size(value: &impl serde::Serialize) -> usize {
        serde_json::to_vec(value).unwrap().len()
    }
    #[test]
    fn combined_stage_and_capture_budgets_preserve_dense_shuffle_totals() {
        let mut edges = ShuffleProfile::default();
        let mut tails = TaskTails::default();
        let counts = ShuffleMetric::ALL
            .iter()
            .map(|m| (*m, u64::MAX))
            .collect::<std::collections::BTreeMap<_, _>>();
        for exchange in 1..=24 {
            let mut s = TaskStage {
                exchange: Some(exchange),
                ..Default::default()
            };
            let a = Attempt {
                id: Some(u64::MAX),
                shard: usize::MAX,
                worker: "w".repeat(128),
                start_ns: 10,
                end_ns: 16,
                parts: [2, 1, 1, 1, 1, 0],
                rest_breakdown: goose_ir::task_path::RestBreakdown {
                    residual_ns: 1,
                    ..Default::default()
                },
                first_frame_ns: None,
                skew: None,
                success: true,
                input_rows: Some(u64::MAX),
                replay: false,
            };
            s.slowest = vec![a.clone(); 5];
            s.detail = vec![a; 24];
            tails.stages.insert(exchange, s);
            for peer in 0..8 {
                edges.edges.insert(
                    ShuffleEdge {
                        exchange,
                        sender: Some(peer),
                        receiver: Some(u32::MAX),
                    },
                    counts.clone(),
                );
            }
        }
        let profile = ExecutionProfile {
            root: Some(ExecutionProfileNode {
                kind: ProfileOperatorKind::Other,
                rf_meta: Default::default(),
                metrics: Default::default(),
                children: Vec::new(),
                operator: "漢".repeat(400_000),
            }),
            task_tails: Some(tails),
            shuffle: Some(edges),
            ..Default::default()
        };
        let root = goose_control::execution_profile_to_dto(&profile).unwrap();
        assert!(size(&root) <= QUERY_BYTES);
        let shuffle = root.shuffle.unwrap();
        assert!(shuffle.truncated);
        for stage in &shuffle.stages {
            let id = stage["stage"].as_str().unwrap();
            let peers = shuffle
                .edges
                .iter()
                .filter(|e| e.exchange == id)
                .map(|e| size(e) + 1)
                .sum::<usize>();
            assert!(size(stage) + peers + 4 <= STAGE_BYTES);
        }
        assert_eq!(shuffle.edges.len(), 192);
        assert!(
            shuffle
                .edges
                .iter()
                .all(|e| e.counters.len() == counts.len())
        );
    }

    #[test]
    fn query_timing_rest_breakdown_and_ttff_serialize_cleanly() {
        let mut tails = TaskTails::default();
        let mut stage = TaskStage {
            exchange: None,
            is_root: true,
            ..Default::default()
        };
        let bd = goose_ir::task_path::RestBreakdown {
            rpc_overhead_ns: 100,
            stage_setup_ns: 20,
            scan_io_ns: 30,
            pool_queue_wait_ns: 40,
            os_off_cpu_ns: 15,
            exchange_finish_ns: 5,
            residual_ns: 2,
        };
        let rest_sum: u64 = bd.as_array().into_iter().sum();
        let att = Attempt {
            id: Some(1),
            shard: 0,
            worker: "127.0.0.1:9001".into(),
            start_ns: 10,
            end_ns: 10 + 50 + rest_sum,
            input_rows: Some(10),
            success: true,
            replay: false,
            parts: [40, 10, 0, 0, rest_sum, 0],
            rest_breakdown: bd,
            first_frame_ns: Some(77),
            skew: None,
        };
        stage.slowest = vec![att.clone()];
        stage.detail = vec![att];
        tails.stages.insert(1, stage);
        let profile = ExecutionProfile {
            root: Some(ExecutionProfileNode {
                kind: ProfileOperatorKind::Other,
                rf_meta: Default::default(),
                metrics: Default::default(),
                children: Vec::new(),
                operator: "Root".into(),
            }),
            query_timing: Some(goose_exec::metrics::QueryTiming {
                planning_ns: 1_000,
                open_job_ns: 200,
                final_stage_ns: 500,
                result_collect_ns: 50,
                clear_job_ns: 150,
                post_exec_ns: 25,
            }),
            task_tails: Some(tails),
            shuffle: Some(ShuffleProfile::default()),
            ..Default::default()
        };
        let root = goose_control::execution_profile_to_dto(&profile).unwrap();
        let qt = root.query_timing_ns.expect("query_timing_ns present");
        assert_eq!(qt.planning_ns, 1_000);
        assert_eq!(qt.clear_job_ns, 150);
        let st = &root.shuffle.unwrap().stages[0];
        assert_eq!(st["is_root"], true);
        assert!(st["rest_breakdown"].is_object());
        let att = &st["details"][0];
        assert_eq!(att["first_frame_ns"], 77);
        let bd_json = att["rest_breakdown"].as_object().unwrap();
        let sum: u64 = bd_json.values().map(|v| v.as_u64().unwrap()).sum();
        assert_eq!(sum, att["phase_ns"][4].as_u64().unwrap());
    }
}

#[test]
fn restart_restores_queries_tenants_and_both_id_sources() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryJobStore::new(4));
    let start = || {
        ControlPlane::new(Default::default())
            .with_job_store(
                store.clone(),
                JobOptions {
                    scratch_dir: Some(dir.path().into()),
                    ..Default::default()
                },
            )
            .unwrap()
    };
    let control = start();
    control.jobs.execute(&control, "SELECT 42", None).unwrap();
    let other = control
        .clone()
        .with_tenant(goose_ir::TenantTag::new("analytics", 17).unwrap());
    other
        .execute_sql("SELECT * FROM missing_table", None)
        .unwrap_err();
    assert_eq!(
        other
            .execute_sql_with_cancel("SELECT 1", None, Arc::new(AtomicBool::new(true)))
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::Cancelled
    );
    drop(other);
    let before = control.history.list(10);
    assert_eq!(
        before.iter().map(|r| r.status).collect::<Vec<_>>(),
        [
            QueryStatus::Cancelled,
            QueryStatus::Failed,
            QueryStatus::Succeeded
        ]
    );
    drop(control);
    let control = start();
    assert_eq!(
        serde_json::to_value(control.history.list(10)).unwrap(),
        serde_json::to_value(&before).unwrap()
    );
    let rows = control.history.page_for_test(10, Some("analytics"), None);
    assert_eq!(rows.len(), 2);
    assert!(
        rows.iter()
            .all(|r| r.tenant_id == "analytics" && r.tenant_weight == 17)
    );
    assert!(control.history.next_id() > before[0].query_id);
    drop(control);

    let job = JobRecord::new_for_test(
        goose_control::jobs::new_job_id(),
        &JobRequest::sql("SELECT 2"),
    );
    store.create(&job).unwrap();
    assert!(start().history.next_id() > job.job_id);
}

#[test]
fn recovery_repairs_torn_tail_before_next_append_and_bounds_updates() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("queries.jsonl");
    let open = || QueryHistory::open(dir.path(), 3).unwrap();
    let source = ControlPlane::new(Default::default());
    source.execute_sql("SELECT 1", None).unwrap();
    let mut row = source.history.list(1).pop().unwrap();
    let mut ids = Vec::new();
    for i in 0..10 {
        let history = open();
        assert!(QueryHistory::open(dir.path(), 3).is_err());
        assert!(
            history
                .list(10)
                .iter()
                .map(|r| &r.query_id)
                .eq(ids.iter().rev().take(3))
        );
        row.query_id = history.next_id();
        ids.push(row.query_id.clone());
        history.record(row.clone());
        drop(history);
        let raw = fs::read_to_string(&path).unwrap();
        assert!(raw.lines().count() <= 6);
        assert!(
            raw.lines()
                .all(|line| serde_json::from_str::<QueryRecord>(line).is_ok())
        );
        if i == 2 {
            fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap()
                .write_all(b"{\"sql\":\"torn\xff")
                .unwrap();
        }
    }
    let history = open();
    row.query_id = ids[8].clone();
    row.rows_out = 17;
    history.record(row.clone());
    row.query_id = ids[0].clone();
    history.record(row);
    drop(history);
    let history = open();
    assert_eq!(history.get(&ids[8]).unwrap().rows_out, 17);
    assert!(
        history
            .list(10)
            .iter()
            .map(|r| &r.query_id)
            .eq(ids.iter().rev().take(3))
    );
}

#[test]
fn history_scrubs_sql_and_nested_metadata_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let source = ControlPlane::new(Default::default());
    source.execute_sql("SELECT 1", None).unwrap();
    let mut row = source.history.list(1).pop().unwrap();
    let uri = "https://fixture:private-value@example.test/data?view=private-value";
    row.sql = format!("SELECT '{uri}'");
    row.error = Some("Authorization: Bearer private-value".into());
    row.logical_plan = Some("password = 'private-value'".into());
    row.rbo_trace.push(RboTraceDto {
        iteration: 0,
        rule_name: "scan".into(),
        changed: false,
        plan_tree: uri.into(),
    });
    let history = QueryHistory::open(dir.path(), 1).unwrap();
    history.record(row);
    drop(history);
    let raw = fs::read_to_string(dir.path().join("queries.jsonl")).unwrap();
    assert!(!raw.contains("private-value") && !raw.contains("fixture"));
    let row: QueryRecord = serde_json::from_str(&raw).unwrap();
    assert_eq!(row.sql, "SELECT 'https://example.test/data'");
    assert_eq!(
        row.rbo_trace.last().unwrap().plan_tree,
        "https://example.test/data"
    );
}
