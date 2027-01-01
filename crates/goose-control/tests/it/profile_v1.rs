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

use std::sync::Arc;

use goose_control::BearerToken;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::JobOptions;
use goose_control::JobStoreTier;
use goose_control::MemoryJobStore;
use goose_control::history::MetricsDto;
use goose_control::history::ProfileNodeDto;
use goose_control::history::QueryTimingDto;
use goose_control::http_request;
use goose_control::profile_v1;
use serde_json::Value;
use serde_json::json;

use crate::common::TestHttpServer;

#[test]
fn profile_v1_ndjson_roundtrip_and_forward_compat() {
    let root = ProfileNodeDto {
        pipelines: vec![goose_control::history::PipelineDto {
            id: 2,
            operator_ids: vec![8],
            compute_cpu_ns: Some(123456),
            input_rows: 1000,
            tiles: 16,
            sampled_tiles: 1,
            driver_scratch_bytes: 4096,
            ..Default::default()
        }],
        query_timing_ns: Some(QueryTimingDto {
            planning_ns: 100,
            open_job_ns: 200,
            final_stage_ns: 300,
            result_collect_ns: 400,
            clear_job_ns: 50,
            post_exec_ns: 25,
        }),
        stage_memory: Vec::new(),
        omitted_stage_memory_count: 0,
        shuffle: None,
        local_operator_ids: vec!["9007199254740993".into()],
        operator: "HashAgg (group_by=[k], secret_literal='abc')".into(),
        metrics: MetricsDto {
            wall_time_ms: 12.5,
            plan_id: Some(8),
            pipeline_id: Some(2),
            sampled_fused_cpu_ns: Some(123456),
            phases: [
                ("finalize_cpu_ns".into(), 202),
                ("wait_spill_ns".into(), 17),
            ]
            .into(),
            active_reserved_bytes: 512,
            peak_reserved_bytes: 32768,
            spilled_bytes: 1234,
            spill_files: 2,
            rows_in: 1000,
            rows_out: 10,
            ..Default::default()
        },
        children: vec![ProfileNodeDto {
            pipelines: vec![],
            query_timing_ns: None,
            stage_memory: Vec::new(),
            omitted_stage_memory_count: 0,
            shuffle: None,
            local_operator_ids: vec!["42".into()],
            operator: "ParquetScan (table=orders)".into(),
            metrics: MetricsDto {
                wall_time_ms: 8.0,
                rows_out: 1000,
                bytes_scanned: 65536,
                ..Default::default()
            },
            children: Vec::new(),
        }],
    };

    let (nodes, operators) = profile_v1::flatten_profile_tree(&root, false);
    assert_eq!(nodes.len(), 2);
    assert_eq!(nodes[0].id, "op_0");
    assert_eq!(nodes[0].plan_id, Some(8));
    assert_eq!(nodes[0].pipeline, Some(2));
    assert_eq!(nodes[0].kind, "HashAgg");
    assert_eq!(nodes[0].children, vec!["op_1"]);
    assert_eq!(nodes[1].id, "op_1");
    assert_eq!(nodes[1].parent_id.as_deref(), Some("op_0"));

    let mut doc = profile_v1::ProfileDocument {
        header: profile_v1::ProfileHeader {
            format: profile_v1::FORMAT.to_owned(),
            schema_version: profile_v1::SCHEMA_VERSION,
            capabilities: Vec::new(),
            redacted: false,
            synthetic: false,
            query: profile_v1::ProfileQueryMeta {
                id: "job_rt_1".into(),
                hash: profile_v1::hash_query_text("SELECT 1"),
                sql: Some("SELECT 1".into()),
                routing_mode: Some("local".into()),
                started_at_ms: Some(1_766_570_000_000),
                engine_version: Some("1.0.0".into()),
                build_commit: None,
                sample_ms: Some(20),
                workers: vec!["w0".into()],
            },
            nodes,
            plans: None,
        },
        ticks: vec![profile_v1::ProfileTick {
            t_ms: 20.0,
            worker: "w0".into(),
            ops: vec![profile_v1::ProfileTickOp(
                "op_1".into(),
                1000,
                1000,
                65536,
                32768,
            )],
            mem_bytes: 1_048_576,
            disk_bytes: 0,
            s3_bytes_read: 0,
            prefetch_bytes: None,
            cpu_busy: 0.75,
            threads: vec![profile_v1::ProfileThreadSample {
                id: "goose-worker-0".into(),
                cpu_busy: 0.75,
                op: Some("op_1".into()),
            }],
        }],
        mem_samples: vec![profile_v1::ProfileMemSample {
            t_ms: 15.0,
            worker: Some("w0".into()),
            rss_bytes: Some(8_388_608),
            allocated_bytes: Some(2_097_152),
            active_bytes: None,
            resident_bytes: None,
            retained_bytes: None,
            mapped_bytes: None,
            top_ops: vec!["op_0".into()],
        }],
        lanes: vec![profile_v1::ProfileLanes {
            title: "Thread timeline".into(),
            unit: "us".into(),
            extent: 12_500.0,
            window_us: Some(50.0),
            lanes: vec![json!({"name": "worker 0", "bars": []})],
        }],
        summary: Some(profile_v1::ProfileSummary {
            status: "succeeded".into(),
            wall_ms: 12.5,
            error: None,
            query_timing_ns: root.query_timing_ns,
            operators,
            shuffle: None,
            pipelines: root.pipelines.clone(),
            stage_memory: Vec::new(),
            omitted_stage_memory_count: 0,
            memory_summary: None,
            groups: Vec::new(),
            driver_intervals: Vec::new(),
            dropped_intervals: 0,
            window_us: Some(50.0),
            compaction: None,
        }),
    };
    doc.refresh_capabilities();
    assert!(doc.header.capabilities.iter().any(|c| c == "dag"));
    assert!(doc.header.capabilities.iter().any(|c| c == "flow"));
    assert!(doc.header.capabilities.iter().any(|c| c == "memory"));
    assert!(doc.header.capabilities.iter().any(|c| c == "timeline"));

    // Append an unknown future record kind to prove forward-compatibility.
    let mut ndjson = doc.to_ndjson().unwrap();
    ndjson.push_str("{\"t\":\"future_extension\",\"payload\":{\"x\":123}}\n");

    let parsed = profile_v1::ProfileDocument::from_ndjson(&ndjson).unwrap();
    assert_eq!(parsed.header.format, profile_v1::FORMAT);
    assert_eq!(parsed.header.schema_version, 1);
    assert_eq!(parsed.ticks.len(), 1);
    assert_eq!(parsed.mem_samples.len(), 1);
    assert_eq!(parsed.lanes.len(), 1);

    let rebuilt = parsed.to_profile_node_dto().unwrap();
    assert_eq!(rebuilt.operator, root.operator);
    assert_eq!(rebuilt.query_timing_ns, root.query_timing_ns);
    assert_eq!(rebuilt.local_operator_ids, vec!["9007199254740993"]);
    assert_eq!(rebuilt.children.len(), 1);
    assert_eq!(rebuilt.children[0].metrics.bytes_scanned, 65536);
    assert_eq!(rebuilt.metrics.plan_id, Some(8));
    assert_eq!(rebuilt.pipelines, root.pipelines);
    assert!(rebuilt.children[0].pipelines.is_empty());
    assert_eq!(rebuilt.metrics.pipeline_id, Some(2));
    assert_eq!(rebuilt.metrics.sampled_fused_cpu_ns, Some(123456));
    assert_eq!(rebuilt.metrics.phases["finalize_cpu_ns"], 202);
    assert_eq!(rebuilt.metrics.phases["wait_spill_ns"], 17);
    assert!(!rebuilt.metrics.phases.contains_key("ingest_cpu_ns"));
    assert_eq!(rebuilt.metrics.active_reserved_bytes, 512);
    assert_eq!(rebuilt.metrics.peak_reserved_bytes, 32768);
    assert_eq!(rebuilt.metrics.spilled_bytes, 1234);
    assert_eq!(rebuilt.metrics.spill_files, 2);
    assert_eq!(rebuilt.children[0].metrics.peak_reserved_bytes, 0);

    let mut old = serde_json::to_value(&rebuilt.metrics).unwrap();
    let fields = old.as_object_mut().unwrap();
    fields.remove("active_reserved_bytes");
    fields.remove("peak_reserved_bytes");
    let restored: MetricsDto = serde_json::from_value(old).unwrap();
    assert_eq!(restored.active_reserved_bytes, 0);
    assert_eq!(restored.peak_reserved_bytes, 0);
    assert_eq!(restored.spilled_bytes, 1234);

    // Redaction strips SQL literals from operator labels.
    let (redacted_nodes, _) = profile_v1::flatten_profile_tree(&root, true);
    assert_eq!(redacted_nodes[0].label, "HashAgg");
    assert_eq!(redacted_nodes[1].label, "ParquetScan");
}

#[test]
fn profile_v1_rejects_invalid_headers() {
    assert!(matches!(
        profile_v1::ProfileDocument::from_ndjson("  \n"),
        Err(profile_v1::ProfileV1Error::EmptyInput)
    ));
    assert!(matches!(
        profile_v1::ProfileDocument::from_ndjson(
            "{\"t\":\"summary\",\"status\":\"succeeded\",\"wall_ms\":1.0}\n"
        ),
        Err(profile_v1::ProfileV1Error::MissingHeader)
    ));
    assert!(matches!(
        profile_v1::ProfileDocument::from_ndjson(
            "{\"t\":\"header\",\"format\":\"goose-flow-v0\",\"schema_version\":1,\"query\":{\"id\":\"1\",\"hash\":\"0\"}}\n"
        ),
        Err(profile_v1::ProfileV1Error::UnsupportedFormat(_))
    ));
    assert!(matches!(
        profile_v1::ProfileDocument::from_ndjson(
            "{\"t\":\"header\",\"format\":\"goose-profile-v1\",\"schema_version\":99,\"query\":{\"id\":\"1\",\"hash\":\"0\"}}\n"
        ),
        Err(profile_v1::ProfileV1Error::UnsupportedSchemaVersion(99))
    ));
}

#[tokio::test]
async fn http_get_job_profile_exports_goose_profile_v1_and_redacts() {
    let dir = tempfile::tempdir().unwrap();
    let opts = JobOptions {
        job_store_tier: JobStoreTier::Scratch,
        scratch_dir: Some(dir.path().to_path_buf()),
        auth: Some(BearerToken::new("profile-test-token".into()).unwrap()),
        ..Default::default()
    };
    let control = ControlPlane::new(ControlPlaneConfig {
        num_threads: 1,
        allowed_local_roots: vec![dir.path().to_path_buf()],
        ..Default::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(50)), opts)
    .unwrap();

    let server = TestHttpServer::start(control).await;
    let base = server.url();
    let auth = "Bearer profile-test-token";

    let submit = http_request(
        "POST",
        &format!("{base}/api/v1/jobs"),
        Some(br#"{"sql":"SELECT 42 AS secret_answer","wait_ms":5000}"#),
        &[
            ("Authorization", auth),
            ("Content-Type", "application/json"),
        ],
    )
    .await
    .unwrap();
    let submit_body = String::from_utf8(submit.body).unwrap();
    assert_eq!(submit.status, 200, "{submit_body}");
    let job: Value = serde_json::from_str(&submit_body).unwrap();
    let job_id = job["job_id"].as_str().unwrap();

    // Full profile download
    let resp = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{job_id}/profile"),
        None,
        &[("Authorization", auth)],
    )
    .await
    .unwrap();
    let resp_body = String::from_utf8(resp.body).unwrap();
    assert_eq!(resp.status, 200, "{resp_body}");
    let content_type = resp
        .headers
        .get("content-type")
        .map(String::as_str)
        .unwrap_or("");
    assert!(
        content_type
            .to_ascii_lowercase()
            .starts_with("application/x-ndjson"),
        "unexpected content-type: {content_type}"
    );
    let doc = profile_v1::ProfileDocument::from_ndjson(&resp_body).unwrap();
    assert_eq!(doc.header.query.id, job_id);
    assert_eq!(
        doc.header.query.sql.as_deref(),
        Some("SELECT 42 AS secret_answer")
    );
    assert!(!doc.header.redacted);
    assert!(!doc.header.nodes.is_empty());
    assert_eq!(
        doc.summary.as_ref().map(|s| s.status.as_str()),
        Some("succeeded")
    );

    // Redacted profile download omits SQL and plans
    let redacted_resp = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{job_id}/profile?redacted=true"),
        None,
        &[("Authorization", auth)],
    )
    .await
    .unwrap();
    let redacted_body = String::from_utf8(redacted_resp.body).unwrap();
    assert_eq!(redacted_resp.status, 200, "{redacted_body}");
    assert!(!redacted_body.contains("secret_answer"));
    let redacted_doc = profile_v1::ProfileDocument::from_ndjson(&redacted_body).unwrap();
    assert!(redacted_doc.header.redacted);
    assert!(redacted_doc.header.query.sql.is_none());
    assert!(redacted_doc.header.plans.is_none());
    assert_eq!(redacted_doc.header.query.hash, doc.header.query.hash);

    // Missing job returns 404
    let missing = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/job_nonexistent_999/profile"),
        None,
        &[("Authorization", auth)],
    )
    .await
    .unwrap();
    assert_eq!(missing.status, 404);

    // Invalid max_bytes returns 400; valid tight max_bytes returns 200
    let bad_budget = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{job_id}/profile?max_bytes=notanumber"),
        None,
        &[("Authorization", auth)],
    )
    .await
    .unwrap();
    assert_eq!(bad_budget.status, 400);

    let tight = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{job_id}/profile?max_bytes=16384"),
        None,
        &[("Authorization", auth)],
    )
    .await
    .unwrap();
    assert_eq!(tight.status, 200);
    assert!(tight.body.len() <= 16384);
}

#[test]
fn profile_v1_compact_to_budget_decimates_and_preserves_endpoints() {
    let ticks: Vec<profile_v1::ProfileTick> = (0..600)
        .map(|i| profile_v1::ProfileTick {
            t_ms: (i as f64) * 20.0,
            worker: "w0".into(),
            ops: vec![profile_v1::ProfileTickOp(
                "op_0".into(),
                i * 100,
                i * 100,
                i * 1024,
                i * 1024,
            )],
            mem_bytes: 1_000_000 + i * 1024,
            disk_bytes: 0,
            s3_bytes_read: i * 512,
            prefetch_bytes: None,
            cpu_busy: 0.75,
            threads: vec![profile_v1::ProfileThreadSample {
                id: "goose-worker-0".into(),
                cpu_busy: 0.75,
                op: Some("op_0".into()),
            }],
        })
        .collect();
    let mem_samples: Vec<profile_v1::ProfileMemSample> = (0..200)
        .map(|i| profile_v1::ProfileMemSample {
            t_ms: (i as f64) * 15.0,
            worker: Some("w0".into()),
            rss_bytes: Some(if i == 137 {
                999_999_999
            } else {
                10_000_000 + i * 1000
            }),
            allocated_bytes: Some(5_000_000),
            active_bytes: None,
            resident_bytes: None,
            retained_bytes: None,
            mapped_bytes: None,
            top_ops: vec!["op_0".into()],
        })
        .collect();

    let mut doc = profile_v1::ProfileDocument {
        header: profile_v1::ProfileHeader {
            format: profile_v1::FORMAT.to_owned(),
            schema_version: profile_v1::SCHEMA_VERSION,
            capabilities: Vec::new(),
            redacted: false,
            synthetic: false,
            query: profile_v1::ProfileQueryMeta {
                id: "job_big".into(),
                hash: profile_v1::hash_query_text("SELECT * FROM big"),
                sql: Some("SELECT * FROM big".into()),
                routing_mode: Some("local".into()),
                started_at_ms: None,
                engine_version: Some("1.0.0".into()),
                build_commit: None,
                sample_ms: Some(20),
                workers: vec!["w0".into()],
            },
            nodes: vec![profile_v1::ProfilePlanNode {
                plan_id: None,
                id: "op_0".into(),
                parent_id: None,
                children: Vec::new(),
                kind: "ParquetScan".into(),
                label: "ParquetScan (big)".into(),
                table: Some("big".into()),
                pipeline: Some(0),
                stage_id: None,
                local_operator_ids: Vec::new(),
            }],
            plans: None,
        },
        ticks,
        mem_samples,
        lanes: Vec::new(),
        summary: Some(profile_v1::ProfileSummary {
            status: "succeeded".into(),
            wall_ms: 12_000.0,
            ..Default::default()
        }),
    };
    doc.refresh_capabilities();

    let raw_before = doc.to_ndjson().unwrap();
    assert!(raw_before.len() > 64 * 1024);

    let budget = 24 * 1024;
    let bounded = doc.to_ndjson_bounded(budget).unwrap();
    assert!(
        bounded.len() <= budget,
        "expected <= {budget}, got {}",
        bounded.len()
    );

    let parsed = profile_v1::ProfileDocument::from_ndjson(&bounded).unwrap();
    assert_eq!(parsed.header.nodes.len(), 1);
    let comp = parsed
        .summary
        .as_ref()
        .and_then(|s| s.compaction.as_ref())
        .expect("compaction metadata present");
    assert_eq!(comp.budget_bytes, budget);
    assert!(comp.original_bytes > budget);
    assert!(comp.final_bytes <= budget);
    assert!(comp.dropped_ticks > 0);
    // First and last ticks preserved when ticks remain.
    if !parsed.ticks.is_empty() {
        assert_eq!(parsed.ticks.first().unwrap().t_ms, 0.0);
        assert_eq!(parsed.ticks.last().unwrap().t_ms, 599.0 * 20.0);
    }
    // Peak RSS sample preserved when mem_samples remain.
    if !parsed.mem_samples.is_empty() {
        assert!(
            parsed
                .mem_samples
                .iter()
                .any(|m| m.rss_bytes == Some(999_999_999))
        );
    }
}
