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

use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::ShuffleMode;
use goose_exec::StageExecutionMode;
use goose_io::ensure_wire_chunk_compression;
use goose_io::io_storage_provider_with_spill_dir;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::parquet_fixture::assert_dir_empty_or_missing;
use crate::parquet_fixture::high_entropy_tag;
use crate::parquet_fixture::make_batch;
use crate::parquet_fixture::run_sql_with_profile;
use crate::parquet_fixture::sorted_canonical_rows;
use crate::parquet_fixture::write_aqe_join_inputs;
use crate::parquet_fixture::write_parquet_file;
use crate::test_dir::TestDir;
use crate::worker_fixture::local_worker;
use crate::worker_fixture::start_worker;

#[test]
fn iceberg_join_merges_shared_and_worker_local_file_pruning() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("iceberg-worker-pruning");
    let config = ExecutionConfig {
        num_drivers: 1,
        aqe_enabled: false,
        pipeline_overlap_enabled: false,
        ..ExecutionConfig::default()
    };
    let mut local = SessionContext::with_config(config.clone());
    local
        .execute_etl_sql(&format!(
            "CREATE TABLE readings(id BIGINT NOT NULL ENCODING 'plain')
             USING iceberg LOCATION '{}' WITH (row_group_rows=1024);
             INSERT INTO readings SELECT id FROM range(4096) r(id);
             INSERT INTO readings SELECT id+4096 FROM range(4096) r(id);
             INSERT INTO readings SELECT id+8192 FROM range(4096) r(id)",
            dir.path().display()
        ))
        .unwrap();

    // Both workers see the broadcast key. Only the owner of the last file
    // should count its exclusion, even though neither worker opens the file.
    let [mut first, mut second] = std::array::from_fn(|_| local_worker(config.clone()));
    let mut dist =
        SessionContext::with_config(config.with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: vec![first.addr(), second.addr()],
        }));
    dist.register_iceberg("readings", dir.path(), None).unwrap();
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let batch = make_batch(&schema, [vec![ScalarValue::Int64(5100)]]);
    dist.register_memory("keys", schema, vec![batch]);
    let SqlOutput::Explain(text) = dist
        .execute_etl_sql(
            "EXPLAIN ANALYZE VERBOSE SELECT r.id FROM readings r
             JOIN keys d ON r.id = d.k WHERE r.id >= 4096",
        )
        .unwrap()
    else {
        panic!("expected the merged execution profile");
    };
    assert!(text.contains("runtime filters: id"), "{text}");
    assert_eq!(
        text.matches(
            "planned_pruned_files=1/3   executed_pruned_files=2   executed_pruned_row_groups=3"
        )
        .count(),
        1,
        "{text}"
    );
    assert!(text.lines().any(|line| line == "Output rows: 1"), "{text}");
    first.stop();
    second.stop();
}

#[test]
fn union_branches_complete_default_groups_on_their_own_exchange_owners() {
    ensure_wire_chunk_compression();
    let config = ExecutionConfig {
        num_drivers: 1,
        aqe_enabled: false,
        ..ExecutionConfig::default()
    };
    let mut workers: Vec<_> = (0..4).map(|_| local_worker(config.clone())).collect();
    let schema = Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
    ]);
    let table = |rows: i64| {
        let column = |m| (0..rows).map(|i| ScalarValue::Int64(i % m)).collect();
        vec![make_batch(&schema, [column(7), column(5)])]
    };
    // The union stage reads a gathered exchange and a hash exchange. Only the
    // owner of each empty grouping set's hash bucket may add its default row.
    let total = "SELECT COUNT(*) AS a, COUNT(*) AS c FROM t1";
    let sets = "SELECT a, COUNT(*) AS c FROM t2 GROUP BY GROUPING SETS ((a), (), (), (), ())";
    let queries = [
        format!("{total} UNION ALL {sets}"),
        format!("{sets} UNION ALL {total}"),
    ];
    for t2_rows in [40, 0] {
        let mut local = SessionContext::with_config(config.clone());
        let mut dist = SessionContext::with_config(config.clone().with_execution_mode(
            ExecutionMode::DistributedTcp {
                worker_addrs: workers.iter().map(|w| w.addr()).collect(),
            },
        ));
        for ctx in [&mut local, &mut dist] {
            ctx.register_memory("t1", schema.clone(), table(30));
            ctx.register_memory("t2", schema.clone(), table(t2_rows));
        }
        for sql in &queries {
            let (expected, _) = run_sql_with_profile(&local, sql).unwrap();
            let (actual, _) = run_sql_with_profile(&dist, sql).unwrap();
            assert_eq!(
                sorted_canonical_rows(&actual),
                sorted_canonical_rows(&expected),
                "{sql} over {t2_rows} rows"
            );
        }
    }
    for w in &mut workers {
        w.stop();
    }
}

#[test]
fn spillable_shuffle_queue_and_exchange_stream_under_tight_inbox_limit() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("inbox_spill");
    let left_path = dir.path().join("left.parquet");
    let right_path = dir.path().join("right.parquet");
    let w1_spill = dir.path().join("w1_spill");
    let w2_spill = dir.path().join("w2_spill");

    let l_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, true),
        Field::new("lid", DataType::Int64, false),
        Field::new("pad", DataType::Utf8, false),
    ]);
    let r_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, true),
        Field::new("rid", DataType::Int64, false),
        Field::new("rtag", DataType::Utf8, false),
    ]);

    let n = 20_000usize;
    let mut l_ks = Vec::with_capacity(n);
    let mut l_ids = Vec::with_capacity(n);
    let mut l_pads = Vec::with_capacity(n);
    let mut r_ks = Vec::with_capacity(n);
    let mut r_ids = Vec::with_capacity(n);
    let mut r_tags = Vec::with_capacity(n);
    for i in 0..n {
        l_ks.push(if i.is_multiple_of(53) {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64((i % 2_500) as i64)
        });
        l_ids.push(ScalarValue::Int64(i as i64));
        l_pads.push(ScalarValue::Utf8(high_entropy_tag(i as u64 + 10_000, 96)));

        r_ks.push(if i.is_multiple_of(47) {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64(((i * 3) % 2_500) as i64)
        });
        r_ids.push(ScalarValue::Int64(i as i64));
        r_tags.push(ScalarValue::Utf8(high_entropy_tag(i as u64 + 90_000, 64)));
    }
    write_parquet_file(
        &left_path,
        &l_schema,
        4_096,
        &[make_batch(&l_schema, vec![l_ks, l_ids, l_pads])],
    );
    write_parquet_file(
        &right_path,
        &r_schema,
        4_096,
        &[make_batch(&r_schema, vec![r_ks, r_ids, r_tags])],
    );

    let worker_cfg = ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        worker_inbox_limit_bytes: 128 * 1024,
        broadcast_threshold_bytes: 0,
        aqe_broadcast_join_threshold_bytes: 0,
        aqe_target_stage_bytes_per_worker: 64 * 1024,
        pipeline_overlap_enabled: false,
        ..ExecutionConfig::default()
    };
    let mut w1 = start_worker(
        worker_cfg.clone(),
        io_storage_provider_with_spill_dir(Some(w1_spill.clone())),
    );
    let mut w2 = start_worker(
        worker_cfg.clone(),
        io_storage_provider_with_spill_dir(Some(w2_spill.clone())),
    );

    let mut oracle = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        ..ExecutionConfig::default()
    });
    oracle
        .register_parquet("l", vec![left_path.clone()])
        .unwrap();
    oracle
        .register_parquet("r", vec![right_path.clone()])
        .unwrap();

    let mut dist = SessionContext::with_config(ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: vec![w1.addr(), w2.addr()],
        },
        ..worker_cfg.clone()
    });
    dist.register_parquet("l", vec![left_path]).unwrap();
    dist.register_parquet("r", vec![right_path]).unwrap();

    // Multi-stage partitioned HashJoin: exceeds 128 KiB inbox limit and spills cleanly.
    let join_sql = "SELECT l.lid, r.rid, l.lk, l.pad, r.rtag \
                    FROM l INNER JOIN r ON l.lk = r.rk \
                    WHERE l.lid < 12000 AND r.rid < 2500";
    let (oracle_join, _) = run_sql_with_profile(&oracle, join_sql).unwrap();
    let (dist_join, join_prof) = run_sql_with_profile(&dist, join_sql).unwrap();
    assert!(
        join_prof.spilled_bytes > 0 && join_prof.spill_files > 0,
        "expected WorkerInbox to spill under 128 KiB limit (spilled_bytes={}, spill_files={})",
        join_prof.spilled_bytes,
        join_prof.spill_files
    );
    assert_eq!(
        sorted_canonical_rows(&dist_join),
        sorted_canonical_rows(&oracle_join)
    );

    // Virtual-bucket HashAgg ROLLUP (with default_groups) over partitioned ExchangeStream.
    let rollup_sql = "SELECT g1, g2, COUNT(*) AS cnt, MAX(pad) AS mp \
                      FROM (SELECT l.lk % 17 AS g1, r.rid % 3 AS g2, l.pad \
                            FROM l INNER JOIN r ON l.lk = r.rk \
                            WHERE l.lk IS NOT NULL AND l.lid < 12000 AND r.rid < 2500) sub \
                      GROUP BY ROLLUP(g1, g2)";
    let (oracle_rollup, _) = run_sql_with_profile(&oracle, rollup_sql).unwrap();
    let (dist_rollup, rollup_prof) = run_sql_with_profile(&dist, rollup_sql).unwrap();
    assert!(rollup_prof.spilled_bytes > 0 && rollup_prof.spill_files > 0);
    assert_eq!(
        sorted_canonical_rows(&dist_rollup),
        sorted_canonical_rows(&oracle_rollup)
    );

    w1.stop();
    w2.stop();
    assert_dir_empty_or_missing(&w1_spill);
    assert_dir_empty_or_missing(&w2_spill);
}

#[test]
fn inter_stage_aqe_dynamic_broadcast_coalescing_and_skew_split() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe");

    // 3a: Selective build side triggers runtime Dynamic Broadcast Join + probe-shuffle elision.
    let (probe_path, build_path) = write_aqe_join_inputs(dir.path());

    let worker_cfg = ExecutionConfig {
        num_drivers: 2,
        batch_size: 2_048,
        morsel_size: 4_096,
        ..ExecutionConfig::default()
    };
    let [mut w1, mut w2, mut w3] = std::array::from_fn(|_| local_worker(worker_cfg.clone()));
    let addrs = vec![w1.addr(), w2.addr(), w3.addr()];

    let mut oracle = SessionContext::with_config(worker_cfg.clone());
    oracle
        .register_parquet("probe", vec![probe_path.clone()])
        .unwrap();
    oracle
        .register_parquet("build", vec![build_path.clone()])
        .unwrap();

    let dist_cfg = ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        },
        broadcast_threshold_bytes: 0,
        aqe_enabled: true,
        aqe_broadcast_join_threshold_bytes: 16 * 1024 * 1024,
        pipeline_overlap_enabled: false,
        ..worker_cfg.clone()
    };
    let mut dist = SessionContext::with_config(dist_cfg.clone());
    dist.register_parquet("probe", vec![probe_path.clone()])
        .unwrap();
    dist.register_parquet("build", vec![build_path.clone()])
        .unwrap();

    let aqe_join_queries = [
        (
            "inner",
            "SELECT p.pid, p.k, b.bid, b.b_note \
             FROM probe p INNER JOIN build b ON p.k = b.k \
             WHERE b.b_flag = 'HOT'",
        ),
        (
            "left",
            "SELECT p.pid, p.k, b.bid, b.b_note \
             FROM probe p LEFT JOIN build b ON p.k = b.k AND b.b_flag = 'HOT' \
             WHERE p.pid < 5000",
        ),
        (
            "left_semi",
            "SELECT p.pid, p.k FROM probe p \
             WHERE EXISTS (SELECT 1 FROM build b WHERE b.k = p.k AND b.b_flag = 'HOT')",
        ),
        (
            "left_anti",
            "SELECT p.pid, p.k FROM probe p \
             WHERE NOT EXISTS (SELECT 1 FROM build b WHERE b.k = p.k AND b.b_flag = 'HOT')",
        ),
    ];

    for (label, sql) in aqe_join_queries {
        let (oracle_batches, _) = run_sql_with_profile(&oracle, sql).unwrap();
        let (dist_batches, dist_prof) = run_sql_with_profile(&dist, sql).unwrap();
        assert_eq!(
            dist_prof.exchange_profiles.len(),
            1,
            "AQE dynamic broadcast must elide probe shuffle on {label} join, got {:?}",
            dist_prof.exchange_profiles.keys().collect::<Vec<_>>()
        );
        assert_eq!(
            sorted_canonical_rows(&dist_batches),
            sorted_canonical_rows(&oracle_batches),
            "AQE dynamic broadcast mismatch on {label}"
        );
    }

    // Keep the hash edge and observe the probe producer, before the join can remove rows.
    let mut partitioned = SessionContext::with_config(ExecutionConfig {
        aqe_broadcast_join_threshold_bytes: 0,
        ..dist_cfg.clone()
    });
    partitioned
        .register_parquet("probe", vec![probe_path.clone()])
        .unwrap();
    partitioned
        .register_parquet("build", vec![build_path.clone()])
        .unwrap();
    let sql = aqe_join_queries[0].1;
    let (rows, profile) = run_sql_with_profile(&partitioned, sql).unwrap();
    let (answer, _) = run_sql_with_profile(&oracle, sql).unwrap();
    assert_eq!(sorted_canonical_rows(&rows), sorted_canonical_rows(&answer));
    assert_eq!(profile.exchange_profiles.len(), 2);
    let probe = profile
        .exchange_profiles
        .values()
        .find(|p| matches!(&p.kind, goose_exec::ProfileOperatorKind::Scan { table_name } if table_name == "probe"))
        .unwrap();
    assert!(
        probe.metrics.rows_out > 0 && probe.metrics.rows_out < 500,
        "{probe:?}"
    );

    // The final aggregate can inherit the join's hash layout on k. A different
    // grouping key installs a fresh hash exchange and leaves the join free to broadcast.
    for (group, expected_groups, elided) in [("p.k", 62, 0), ("p.pid % 7", 7, 1)] {
        let sql = format!(
            "SELECT {group}, count(*) FROM probe p JOIN build b ON p.k = b.k
             WHERE b.b_flag = 'HOT' GROUP BY {group} HAVING count(*) > 4"
        );
        let (answer, _) = run_sql_with_profile(&oracle, &sql).unwrap();
        let (rows, adaptive) = run_sql_with_profile(&dist, &sql).unwrap();
        let (_, hashed) = run_sql_with_profile(&partitioned, &sql).unwrap();
        let answer = sorted_canonical_rows(&answer);
        assert_eq!(answer.len(), expected_groups);
        assert_eq!(
            sorted_canonical_rows(&rows),
            answer,
            "{sql}\n{}",
            adaptive.format_tree()
        );
        assert_eq!(
            adaptive.exchange_profiles.len() + elided,
            hashed.exchange_profiles.len(),
            "{sql}"
        );
    }

    // A narrow partitioned join larger than a morsel per worker retains its CPUs
    // even though both exchanges together are well below the default byte target.
    let sql = "SELECT p.pid, b.bid FROM probe p JOIN build b ON p.k = b.k";
    let (rows, profile) = run_sql_with_profile(&partitioned, sql).unwrap();
    let (answer, _) = run_sql_with_profile(&oracle, sql).unwrap();
    assert_eq!(sorted_canonical_rows(&rows), sorted_canonical_rows(&answer));
    assert_eq!(profile.exchange_profiles.len(), 2);
    assert_eq!(
        profile.stage_telemetry.last().unwrap().worker_samples.len(),
        addrs.len(),
        "{:?}",
        profile.stage_telemetry
    );

    // Soundness guard: Distinct / Window above HashJoin sets must_keep_hash = true, preserving
    // both co-partitioned shuffles and exact oracle parity.
    let must_keep_hash_queries = [
        (
            "distinct_above_join",
            "SELECT DISTINCT p.k, b.b_flag \
             FROM probe p INNER JOIN build b ON p.k = b.k \
             WHERE b.b_flag = 'HOT'",
        ),
        (
            "window_above_join",
            "SELECT k, pid, ROW_NUMBER() OVER (PARTITION BY k ORDER BY pid) AS rn \
             FROM (SELECT p.k, p.pid FROM probe p INNER JOIN build b ON p.k = b.k WHERE b.b_flag = 'HOT') t",
        ),
    ];
    for (label, sql) in must_keep_hash_queries {
        let (oracle_batches, _) = run_sql_with_profile(&oracle, sql).unwrap();
        let (dist_batches, dist_prof) = run_sql_with_profile(&dist, sql).unwrap();
        assert_eq!(
            dist_prof.exchange_profiles.len(),
            2,
            "expected must_keep_hash to retain both join shuffles on {label}"
        );
        assert_eq!(
            sorted_canonical_rows(&dist_batches),
            sorted_canonical_rows(&oracle_batches),
            "must_keep_hash parity mismatch on {label}"
        );
    }

    // 3b: Virtual Bucket Coalescing / Worker Right-Sizing (non-empty + empty ROLLUP).
    for (label, sql) in [
        (
            "rollup_non_empty",
            "SELECT g1, g2, COUNT(*) AS c \
             FROM (SELECT k % 11 AS g1, k % 5 AS g2 FROM probe WHERE k IS NOT NULL AND pid < 256) sub \
             GROUP BY ROLLUP(g1, g2)",
        ),
        (
            "rollup_empty",
            "SELECT g1, g2, COUNT(*) AS c \
             FROM (SELECT k % 11 AS g1, k % 5 AS g2 FROM probe WHERE k < -999999) sub \
             GROUP BY ROLLUP(g1, g2)",
        ),
    ] {
        let (oracle_batches, _) = run_sql_with_profile(&oracle, sql).unwrap();
        let (dist_batches, dist_prof) = run_sql_with_profile(&dist, sql).unwrap();
        assert_eq!(
            dist_prof
                .stage_telemetry
                .last()
                .expect("stage telemetry recorded")
                .worker_samples
                .len(),
            1,
            "AQE bucket coalescing must right-size final {label} stage to 1 worker"
        );
        assert_eq!(
            sorted_canonical_rows(&dist_batches),
            sorted_canonical_rows(&oracle_batches),
            "AQE coalescing ROLLUP parity mismatch on {label}"
        );
    }

    // Skewed probe buckets on retained TCP and object storage for Inner and Left joins.
    let skew_probe_path = dir.path().join("skew_probe.parquet");
    let skew_build_path = dir.path().join("skew_build.parquet");
    let shuffle_dir = dir.path().join("obj_shuffle");
    std::fs::create_dir_all(&shuffle_dir).unwrap();

    let sp_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("pid", DataType::Int64, false),
        Field::new("ppad", DataType::Utf8, false),
    ]);
    let sb_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("bid", DataType::Int64, false),
        Field::new("btag", DataType::Utf8, false),
    ]);

    let sp_rows = 24_000usize;
    let sp_ks: Vec<ScalarValue> = (0..sp_rows)
        .map(|i| {
            if i.is_multiple_of(10) {
                ScalarValue::Int64(((i / 10) % 200 + 1) as i64)
            } else {
                ScalarValue::Int64(0)
            }
        })
        .collect();
    let sp_ids: Vec<ScalarValue> = (0..sp_rows).map(|i| ScalarValue::Int64(i as i64)).collect();
    let sp_pads: Vec<ScalarValue> = (0..sp_rows)
        .map(|i| ScalarValue::Utf8(high_entropy_tag(i as u64 + 70_000, 64)))
        .collect();
    write_parquet_file(
        &skew_probe_path,
        &sp_schema,
        2_048,
        &[make_batch(&sp_schema, vec![sp_ks, sp_ids, sp_pads])],
    );

    let sb_rows = 1_000usize;
    let sb_ks: Vec<ScalarValue> = (0..sb_rows)
        .map(|i| {
            if i.is_multiple_of(125) {
                ScalarValue::Null(DataType::Int64)
            } else if i == 1 {
                ScalarValue::Int64(0)
            } else if i <= 201 {
                ScalarValue::Int64((i - 1) as i64)
            } else {
                ScalarValue::Int64((1_000 + i) as i64)
            }
        })
        .collect();
    let sb_ids: Vec<ScalarValue> = (0..sb_rows).map(|i| ScalarValue::Int64(i as i64)).collect();
    let sb_tags: Vec<ScalarValue> = (0..sb_rows)
        .map(|i| ScalarValue::Utf8(format!("btag_{}", i % 17)))
        .collect();
    write_parquet_file(
        &skew_build_path,
        &sb_schema,
        1_024,
        &[make_batch(&sb_schema, vec![sb_ks, sb_ids, sb_tags])],
    );

    let skew_cfg = ExecutionConfig {
        num_drivers: 2,
        batch_size: 2_048,
        morsel_size: 4_096,
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        },
        shuffle_mode: ShuffleMode::ObjectStore,
        shuffle_uri: Some(shuffle_dir.to_string_lossy().into_owned()),
        broadcast_threshold_bytes: 0,
        aqe_enabled: true,
        aqe_broadcast_join_threshold_bytes: 0,
        aqe_skew_bucket_min_bytes: 64 << 20,
        aqe_skew_factor: 2,
        pipeline_overlap_enabled: false,
        ..ExecutionConfig::default()
    };
    let mut skew_oracle = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 2_048,
        morsel_size: 4_096,
        ..ExecutionConfig::default()
    });
    skew_oracle
        .register_parquet("skew_probe", vec![skew_probe_path.clone()])
        .unwrap();
    skew_oracle
        .register_parquet("skew_build", vec![skew_build_path.clone()])
        .unwrap();

    for (mode, budget, split) in [
        (ShuffleMode::ObjectStore, 64 << 10, true),
        (ShuffleMode::DirectTcp, 64 << 10, true),
        (ShuffleMode::ObjectStore, 1, false),
        (ShuffleMode::DirectTcp, 1, false),
    ] {
        let mut config = skew_cfg.clone();
        config.aqe_target_stage_bytes_per_worker = budget;
        config.shuffle_mode = mode;
        if mode == ShuffleMode::DirectTcp {
            config.shuffle_uri = None;
        }
        let mut skew_dist = SessionContext::with_config(config);
        skew_dist
            .register_parquet("skew_probe", vec![skew_probe_path.clone()])
            .unwrap();
        skew_dist
            .register_parquet("skew_build", vec![skew_build_path.clone()])
            .unwrap();

        for (label, sql) in [
            (
                "skew_inner",
                "SELECT p.pid, p.ppad, b.bid, b.btag \
             FROM skew_probe p INNER JOIN skew_build b ON p.k = b.k",
            ),
            (
                "skew_left",
                "SELECT p.pid, p.ppad, b.bid, b.btag \
             FROM skew_probe p LEFT JOIN skew_build b ON p.k = b.k",
            ),
        ] {
            let (oracle_batches, _) = run_sql_with_profile(&skew_oracle, sql).unwrap();
            let (dist_batches, dist_prof) = run_sql_with_profile(&skew_dist, sql).unwrap();
            let last_stage = dist_prof
                .stage_telemetry
                .last()
                .expect("join stage telemetry recorded");
            // All cold rows together account for at most one tenth of the probe.
            let workers_with_hot_rows = last_stage
                .worker_samples
                .iter()
                .filter(|w| w.rows_out > (sp_rows / 10) as u64)
                .count();
            assert_eq!(
                workers_with_hot_rows >= 2,
                split,
                "unexpected hot-bucket placement with {budget} bytes on {mode:?} {label}: {:?}",
                last_stage.worker_samples
            );
            assert_eq!(
                sorted_canonical_rows(&dist_batches),
                sorted_canonical_rows(&oracle_batches),
                "AQE skew split parity mismatch on {label}"
            );
        }
    }
    w1.stop();
    w2.stop();
    w3.stop();
}

#[test]
fn credit_windowed_pipeline_overlap_zero_disk_tight_inbox() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("pipeline_overlap");
    let overlap_path = dir.path().join("overlap.parquet");
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("pad", DataType::Utf8, false),
    ]);

    let n = 40_000usize;
    let ks: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let pads: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(high_entropy_tag(i as u64 + 123_456, 80)))
        .collect();
    write_parquet_file(
        &overlap_path,
        &schema,
        8_192,
        &[make_batch(&schema, vec![ks, pads])],
    );

    let worker_cfg = ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        worker_inbox_limit_bytes: 512 * 1024,
        ..ExecutionConfig::default()
    };
    let [mut w1, mut w2] = std::array::from_fn(|_| local_worker(worker_cfg.clone()));
    let addrs = vec![w1.addr(), w2.addr()];

    let sql = "SELECT k, MAX(pad) AS mp, COUNT(*) AS cnt FROM overlap GROUP BY k";

    let mut oracle = SessionContext::with_config(ExecutionConfig {
        num_drivers: 2,
        batch_size: 4_096,
        morsel_size: 8_192,
        ..ExecutionConfig::default()
    });
    oracle
        .register_parquet("overlap", vec![overlap_path.clone()])
        .unwrap();
    let (oracle_batches, _) = run_sql_with_profile(&oracle, sql).unwrap();
    let oracle_rows = sorted_canonical_rows(&oracle_batches);
    assert_eq!(oracle_rows.len(), n);

    // Without pipeline overlap, buffering >3 MiB of partial groups into a zero-disk 512 KiB
    // inbox must fail cleanly with MemoryLimitExceeded.
    let mut no_overlap_ctx = SessionContext::with_config(ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        },
        stage_execution_mode: StageExecutionMode::Batch,
        pipeline_overlap_enabled: true,
        ..worker_cfg.clone()
    });
    no_overlap_ctx
        .register_parquet("overlap", vec![overlap_path.clone()])
        .unwrap();
    let err = run_sql_with_profile(&no_overlap_ctx, sql).unwrap_err();
    assert_eq!(
        err.code,
        ErrorCode::MemoryLimitExceeded,
        "expected MemoryLimitExceeded without pipeline overlap, got {err:?}"
    );

    // With credit-windowed pipeline overlap enabled, the producer streams incrementally into the
    // running consumer stage with zero disk spill and full oracle parity.
    let mut overlap_ctx = SessionContext::with_config(ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        },
        stage_execution_mode: StageExecutionMode::Interactive,
        pipeline_overlap_enabled: false,
        exchange_credit_window_bytes: 192 * 1024,
        ..worker_cfg.clone()
    });
    overlap_ctx
        .register_parquet("overlap", vec![overlap_path])
        .unwrap();
    let execute_tracked = |session: &SessionContext| {
        let plan = session
            .physical_query_plan(&session.query_logical_plan(sql).unwrap())
            .unwrap();
        let budget = goose_vector::ScanByteBudget::tracked(None);
        let _scope = budget.enter();
        let (batches, profile) = session.execute_physical(&plan).unwrap();
        (batches, profile, budget.fragment_attempts())
    };
    let (overlap_batches, overlap_prof, attempts) = execute_tracked(&overlap_ctx);
    assert!(attempts.is_empty());
    assert_eq!(overlap_prof.spilled_bytes, 0);
    assert_eq!(overlap_prof.spill_files, 0);
    assert_eq!(sorted_canonical_rows(&overlap_batches), oracle_rows);

    // A second gather places the large grouped exchange below the terminal stage.
    // Its input cannot fit in either inbox unless the interior consumer is live.
    let nested = "SELECT MAX(mp), SUM(cnt) FROM (SELECT k, MAX(pad) AS mp, COUNT(*) AS cnt FROM overlap GROUP BY k) grouped";
    let nested_plan = overlap_ctx
        .physical_query_plan(&overlap_ctx.query_logical_plan(nested).unwrap())
        .unwrap();
    let gather = nested_plan.map_plan(|plan| goose_exec::PhysicalPlan::Exchange {
        input: Box::new(plan),
        partitioning: goose_ir::Partitioning::Single,
    });
    let (actual, nested_profile) = overlap_ctx.execute_physical(&gather).unwrap();
    let (expected, _) = run_sql_with_profile(&oracle, nested).unwrap();
    assert_eq!(
        sorted_canonical_rows(&actual),
        sorted_canonical_rows(&expected)
    );
    assert_eq!(nested_profile.spilled_bytes, 0);

    let mut auto = SessionContext::with_config(ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        },
        stage_execution_mode: StageExecutionMode::Auto,
        ..worker_cfg
    });
    auto.register_parquet("overlap", vec![dir.path().join("overlap.parquet")])
        .unwrap();
    let budget = goose_vector::ScanByteBudget::tracked(None);
    let (auto_rows, profile) = {
        let _scope = budget.enter();
        auto.execute_physical(&gather).unwrap()
    };
    assert_eq!(
        sorted_canonical_rows(&auto_rows),
        sorted_canonical_rows(&expected)
    );
    assert_eq!(profile.spilled_bytes, 0);
    assert!(
        budget
            .fragment_attempts()
            .iter()
            .any(|a| a.committed && a.output_chunks > 0)
    );

    // With one admission slot per worker the same plan must materialize before
    // starting its consumer. A bounded deadline also catches a producer/consumer deadlock.
    let one_seat = ExecutionConfig {
        memory_limit_bytes: Some(usize::MAX),
        worker_inbox_limit_bytes: 64 * 1024 * 1024,
        num_drivers: 2,
        ..ExecutionConfig::default()
    };
    let mut limited_a = local_worker(one_seat.clone());
    let mut limited_b = local_worker(one_seat);
    let mut limited = SessionContext::with_config(ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: vec![limited_a.addr(), limited_b.addr()],
        },
        pipeline_overlap_enabled: true,
        query_deadline: goose_vector::QueryDeadline::after_ms(Some(15000)),
        num_drivers: 2,
        ..Default::default()
    });
    limited
        .register_parquet("overlap", vec![dir.path().join("overlap.parquet")])
        .unwrap();
    let (batches, _, attempts) = execute_tracked(&limited);
    assert!(attempts.iter().any(|a| a.committed && a.output_chunks > 0));
    assert_eq!(sorted_canonical_rows(&batches), oracle_rows);
    limited_a.stop();
    limited_b.stop();
    w1.stop();
    w2.stop();
}

#[test]
fn short_direct_exchange_retains_its_successful_input_after_observed_overrun() {
    use goose_exec::PhysicalPlan;
    use goose_ir::Partitioning;
    use goose_ir::TableScanSpec;

    let dir = TestDir::new("short_direct");
    let cfg = ExecutionConfig {
        num_drivers: 2,
        batch_size: 32,
        ..ExecutionConfig::default()
    };
    let [mut a, mut b] = std::array::from_fn(|_| local_worker(cfg.clone()));
    let config = cfg.with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: vec![a.addr(), b.addr()],
    });
    let schema = Schema::new(vec![Field::new("payload", DataType::Utf8, false)]);
    for (name, width, first) in [
        ("small", 4, Partitioning::RoundRobin(2)),
        ("underestimated", 8192, Partitioning::RoundRobin(2)),
        ("retained_wide", 8192, Partitioning::Single),
    ] {
        let values: Vec<_> = (0..128)
            .map(|i| ScalarValue::Utf8(format!("{i:04}{}", "x".repeat(width))))
            .collect();
        let batch = make_batch(&schema, vec![values]);
        let path = dir.path().join(format!("{name}.parquet"));
        write_parquet_file(&path, &schema, 32, std::slice::from_ref(&batch));
        let mut ctx = SessionContext::with_config(config.clone());
        ctx.register_parquet(name, vec![path]).unwrap();
        let edge = PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new(name, schema.clone()),
            }),
            partitioning: first,
        };
        let edge = PhysicalPlan::Exchange {
            input: Box::new(edge),
            partitioning: Partitioning::RoundRobin(2),
        };
        let edge = PhysicalPlan::Exchange {
            input: Box::new(edge),
            partitioning: Partitioning::RoundRobin(2),
        };
        let plan = PhysicalPlan::Union {
            inputs: vec![edge.clone(), edge],
            schema: schema.clone(),
        };
        let budget = goose_vector::ScanByteBudget::tracked(None);
        let _scope = budget.enter();
        let (rows, profile) = ctx
            .execute_physical(goose_dataframe::context::StatementPlan::standalone(&plan))
            .unwrap();
        assert_eq!(
            sorted_canonical_rows(&rows),
            sorted_canonical_rows(&[batch.clone(), batch])
        );
        // Under unified pull shuffle, every materialized stage retains its partitions in
        // ShufflePartitionStore without falling back to non-replayable direct push.
        assert!(
            profile
                .exchange_profiles
                .values()
                .all(|p| !p.operator.contains("0 retained"))
        );
        assert!(
            budget
                .fragment_attempts()
                .iter()
                .any(|a| a.committed && a.output_chunks > 0)
        );
    }
    a.stop();
    b.stop();
}

#[test]
fn auto_shuffle_mode_offloads_heavy_tight_memory_stages_and_keeps_light_queries_direct() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("auto_shuffle_offload");
    let shuffle_dir = dir.path().join("shuffle_store");
    let shuffle_uri = format!("file://{}", shuffle_dir.display());
    let big_l_path = dir.path().join("big_l.parquet");
    let big_r_path = dir.path().join("big_r.parquet");
    let tiny_path = dir.path().join("tiny.parquet");

    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
        Field::new("v2", DataType::Int64, false),
        Field::new("v3", DataType::Int64, false),
        Field::new("pad", DataType::Utf8, false),
    ]);
    let write_tbl = |path: &std::path::Path, rows: usize, salt: u64| {
        let mut ks = Vec::with_capacity(rows);
        let mut vs = Vec::with_capacity(rows);
        let mut v2s = Vec::with_capacity(rows);
        let mut v3s = Vec::with_capacity(rows);
        let mut pads = Vec::with_capacity(rows);
        for i in 0..rows {
            ks.push(if i % 43 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(((i as u64 + salt) % 10_000) as i64)
            });
            vs.push(ScalarValue::Int64((i as i64) * 3 + salt as i64));
            v2s.push(ScalarValue::Int64((i as i64) * 5 + salt as i64));
            v3s.push(ScalarValue::Int64((i as i64) * 7 + salt as i64));
            pads.push(ScalarValue::Utf8(high_entropy_tag(
                i as u64 + salt * 100_000,
                64,
            )));
        }
        write_parquet_file(
            path,
            &schema,
            4_096,
            &[make_batch(&schema, vec![ks, vs, v2s, v3s, pads])],
        );
    };
    // 80k rows * ~48B nominal ~= 3.84 MiB total (~960 KiB/worker): comfortably fits in a 64 MiB
    // pool (Tier-1 memory), drains to local spill disk under a 2 MiB worker cap when healthy local
    // spill is configured (Tier-2), and dynamically overflows to object storage under a 2 MiB cap
    // when local spill is unavailable (Tier-3).
    write_tbl(&big_l_path, 80_000, 1);
    write_tbl(&big_r_path, 80_000, 2);
    write_tbl(&tiny_path, 32, 3);

    let worker_cfg = ExecutionConfig {
        num_drivers: 1,
        batch_size: 2_048,
        morsel_size: 4_096,
        broadcast_threshold_bytes: 0,
        aqe_broadcast_join_threshold_bytes: 0,
        ..ExecutionConfig::default()
    };
    let mut workers: Vec<_> = (0..4)
        .map(|i| {
            start_worker(
                ExecutionConfig {
                    memory_limit_bytes: Some(2 << 20),
                    ..worker_cfg.clone()
                },
                io_storage_provider_with_spill_dir(Some(dir.path().join(format!("w{i}_spill")))),
            )
        })
        .collect();
    let addrs: Vec<String> = workers.iter().map(|w| w.addr()).collect();

    let mut oracle = SessionContext::with_config(ExecutionConfig {
        num_drivers: 1,
        ..ExecutionConfig::default()
    });
    oracle
        .register_parquet("big_l", vec![big_l_path.clone()])
        .unwrap();
    oracle
        .register_parquet("big_r", vec![big_r_path.clone()])
        .unwrap();
    oracle
        .register_parquet("tiny", vec![tiny_path.clone()])
        .unwrap();

    // 1. Tier-1 (memory direct): light query stays in memory with zero object-store offloads.
    let mut light_ctx = SessionContext::with_config(ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        },
        shuffle_mode: ShuffleMode::Auto,
        shuffle_uri: Some(shuffle_uri.clone()),
        memory_limit_bytes: Some(64 << 20),
        remote_stage_memory_limit_bytes: Some(64 << 20),
        stage_execution_mode: StageExecutionMode::Batch,
        ..worker_cfg.clone()
    });
    light_ctx
        .register_parquet("tiny", vec![tiny_path.clone()])
        .unwrap();
    let light_sql = "SELECT k, COUNT(*), SUM(v) FROM tiny GROUP BY k";
    let (oracle_light, _) = run_sql_with_profile(&oracle, light_sql).unwrap();
    let (dist_light, light_prof) = run_sql_with_profile(&light_ctx, light_sql).unwrap();
    assert_eq!(
        sorted_canonical_rows(&dist_light),
        sorted_canonical_rows(&oracle_light)
    );
    assert!(
        light_prof
            .exchange_profiles
            .values()
            .all(|p| !p.operator.contains("[auto object-store offload]")),
        "light query must not offload to object storage: {:?}",
        light_prof
            .exchange_profiles
            .values()
            .map(|p| p.operator.as_str())
            .collect::<Vec<_>>()
    );
    assert_dir_empty_or_missing(&shuffle_dir);

    // 2. Tier-2 (local spill): heavy tight-memory query under ShuffleMode::Auto without remote
    //    `shuffle_uri` drains cleanly to healthy local spill disks with exact parity and zero
    //    object-store writes.
    let mut local_spill_ctx = SessionContext::with_config(ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        },
        shuffle_mode: ShuffleMode::Auto,
        shuffle_uri: None,
        memory_limit_bytes: Some(2 << 20),
        remote_stage_memory_limit_bytes: Some(2 << 20),
        stage_execution_mode: StageExecutionMode::Auto,
        ..worker_cfg.clone()
    });
    local_spill_ctx
        .register_parquet("big_l", vec![big_l_path.clone()])
        .unwrap();
    local_spill_ctx
        .register_parquet("tiny", vec![tiny_path.clone()])
        .unwrap();

    // Mixed stage: heavy big_l joined with tiny (LEFT JOIN prevents runtime-filter shrinkage and
    // MIN(l.pad) keeps the wide string column across the exchange).
    let mixed_sql = "SELECT l.k % 128 AS g, COUNT(*), SUM(l.v + l.v2 + l.v3), SUM(r.v), MIN(l.pad) \
                     FROM big_l l LEFT JOIN tiny r ON l.k = r.k \
                     GROUP BY l.k % 128";
    let (oracle_mixed, _) = run_sql_with_profile(&oracle, mixed_sql).unwrap();
    let (dist_local_mixed, local_mixed_prof) =
        run_sql_with_profile(&local_spill_ctx, mixed_sql).unwrap();
    assert_eq!(
        sorted_canonical_rows(&dist_local_mixed),
        sorted_canonical_rows(&oracle_mixed)
    );
    assert!(
        local_mixed_prof
            .exchange_profiles
            .values()
            .all(|p| !p.operator.contains("[auto object-store offload]")),
        "local-only Auto without shuffle_uri must stay on local spill: {:?}",
        local_mixed_prof
            .exchange_profiles
            .values()
            .map(|p| p.operator.as_str())
            .collect::<Vec<_>>()
    );
    assert_dir_empty_or_missing(&shuffle_dir);

    for mut w in workers.drain(..) {
        w.stop();
    }

    // 3. Tier-3 (deterministic dynamic object-store overflow): dedicated workers with a 512 KiB
    //    shuffle pool (`worker_inbox_limit_bytes`, `332 KiB` high watermark), a 16 MiB operator
    //    pool so in-memory HashJoin/HashAgg run cleanly without a local scratch dir, and NO local
    //    spill disk (`spill_dir = None`) MUST overflow heavy exchanges to object storage regardless
    //    of disk speed or scheduling order, emit `[auto object-store offload]`, match the oracle,
    //    and leave zero objects after cleanup.
    let mut overflow_workers: Vec<_> = (0..4)
        .map(|_| {
            start_worker(
                ExecutionConfig {
                    memory_limit_bytes: Some(16 << 20),
                    worker_inbox_limit_bytes: 512 << 10,
                    ..worker_cfg.clone()
                },
                io_storage_provider_with_spill_dir(None),
            )
        })
        .collect();
    let overflow_addrs: Vec<String> = overflow_workers.iter().map(|w| w.addr()).collect();
    let mut offload_ctx = SessionContext::with_config(ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: overflow_addrs,
        },
        shuffle_mode: ShuffleMode::Auto,
        shuffle_uri: Some(shuffle_uri),
        memory_limit_bytes: Some(16 << 20),
        remote_stage_memory_limit_bytes: Some(16 << 20),
        stage_execution_mode: StageExecutionMode::Auto,
        ..worker_cfg
    });
    offload_ctx
        .register_parquet("big_l", vec![big_l_path])
        .unwrap();
    offload_ctx
        .register_parquet("big_r", vec![big_r_path])
        .unwrap();
    offload_ctx
        .register_parquet("tiny", vec![tiny_path])
        .unwrap();

    let (dist_mixed, mixed_prof) = run_sql_with_profile(&offload_ctx, mixed_sql).unwrap();
    assert_eq!(
        sorted_canonical_rows(&dist_mixed),
        sorted_canonical_rows(&oracle_mixed)
    );
    assert!(
        mixed_prof
            .exchange_profiles
            .values()
            .any(|p| p.operator.contains("[auto object-store offload]")),
        "expected auto object-store offload on heavy tight-memory exchange: {:?}",
        mixed_prof
            .exchange_profiles
            .values()
            .map(|p| p.operator.as_str())
            .collect::<Vec<_>>()
    );
    assert_dir_empty_or_missing(&shuffle_dir);

    // Dual-heavy stage: both big_l and big_r overflow to object storage and join with exact parity.
    let dual_sql = "SELECT l.k % 128 AS g, COUNT(*), SUM(l.v + l.v2 + l.v3 + r.v + r.v2 + r.v3), \
                    MIN(l.pad), MAX(r.pad) \
                    FROM big_l l INNER JOIN big_r r ON l.k = r.k \
                    GROUP BY l.k % 128";
    let (oracle_dual, _) = run_sql_with_profile(&oracle, dual_sql).unwrap();
    let (dist_dual, dual_prof) = run_sql_with_profile(&offload_ctx, dual_sql).unwrap();
    assert_eq!(
        sorted_canonical_rows(&dist_dual),
        sorted_canonical_rows(&oracle_dual)
    );
    let offload_count = dual_prof
        .exchange_profiles
        .values()
        .filter(|p| p.operator.contains("[auto object-store offload]"))
        .count();
    assert!(
        offload_count >= 2,
        "expected both heavy exchanges to auto-offload (got {offload_count}): {:?}",
        dual_prof
            .exchange_profiles
            .values()
            .map(|p| p.operator.as_str())
            .collect::<Vec<_>>()
    );
    assert_dir_empty_or_missing(&shuffle_dir);

    for mut w in overflow_workers.drain(..) {
        w.stop();
    }
}

#[test]
fn object_store_two_tier_shuffle_coalescing_4w_e2e_parity_and_cleanup() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("obj_two_tier_coalesce");
    let shuffle_dir = dir.path().join("shuffle_store");
    let shuffle_uri = format!("file://{}", shuffle_dir.display());
    let l_path = dir.path().join("l.parquet");
    let r_path = dir.path().join("r.parquet");

    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]);
    let write_tbl = |path: &std::path::Path, rows: usize, salt: u64| {
        let mut ks = Vec::with_capacity(rows);
        let mut vs = Vec::with_capacity(rows);
        let mut tags = Vec::with_capacity(rows);
        for i in 0..rows {
            ks.push(if i % 37 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(((i as u64 * 3 + salt) % 256) as i64)
            });
            vs.push(ScalarValue::Int64((i as i64) + salt as i64));
            tags.push(ScalarValue::Utf8(format!("t_{}", (i + salt as usize) % 31)));
        }
        write_parquet_file(
            path,
            &schema,
            1_024,
            &[make_batch(&schema, vec![ks, vs, tags])],
        );
    };
    write_tbl(&l_path, 8_000, 5);
    write_tbl(&r_path, 4_000, 11);

    let worker_cfg = ExecutionConfig {
        num_drivers: 1,
        batch_size: 1_024,
        morsel_size: 2_048,
        broadcast_threshold_bytes: 0,
        aqe_broadcast_join_threshold_bytes: 0,
        ..ExecutionConfig::default()
    };
    let mut workers: Vec<_> = (0..4)
        .map(|i| {
            start_worker(
                worker_cfg.clone(),
                io_storage_provider_with_spill_dir(Some(dir.path().join(format!("w{i}_spill")))),
            )
        })
        .collect();
    let addrs: Vec<String> = workers.iter().map(|w| w.addr()).collect();

    let mut oracle = SessionContext::with_config(ExecutionConfig {
        num_drivers: 1,
        ..ExecutionConfig::default()
    });
    oracle.register_parquet("l", vec![l_path.clone()]).unwrap();
    oracle.register_parquet("r", vec![r_path.clone()]).unwrap();

    let mut dist = SessionContext::with_config(ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        },
        shuffle_mode: ShuffleMode::ObjectStore,
        shuffle_uri: Some(shuffle_uri),
        object_store_coalesce_min_producers: 4,
        ..worker_cfg
    });
    dist.register_parquet("l", vec![l_path]).unwrap();
    dist.register_parquet("r", vec![r_path]).unwrap();

    let sql = "SELECT l.k, COUNT(*), SUM(l.v + r.v) \
               FROM l INNER JOIN r ON l.k = r.k \
               GROUP BY l.k";
    let (oracle_rows, _) = run_sql_with_profile(&oracle, sql).unwrap();
    let (dist_rows, prof) = run_sql_with_profile(&dist, sql).unwrap();
    assert_eq!(
        sorted_canonical_rows(&dist_rows),
        sorted_canonical_rows(&oracle_rows)
    );
    assert!(
        prof.exchange_profiles
            .values()
            .any(|p| p.operator.contains("[coalesced 4->2 segments]")),
        "expected two-tier object-store coalescing (4->2 segments): {:?}",
        prof.exchange_profiles
            .values()
            .map(|p| p.operator.as_str())
            .collect::<Vec<_>>()
    );
    assert_dir_empty_or_missing(&shuffle_dir);

    for mut w in workers.drain(..) {
        w.stop();
    }
}

#[test]
fn streaming_distributed_global_order_by_uses_sampled_range_parallel_sort() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("stream_global_sort");
    let path = dir.path().join("unsorted.parquet");
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let n = 12_000usize;
    let ks: Vec<_> = (0..n)
        .map(|i| ScalarValue::Int64(((i * 7_919 + 13) % n) as i64))
        .collect();
    let vs: Vec<_> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    write_parquet_file(&path, &schema, 2_048, &[make_batch(&schema, vec![ks, vs])]);

    let worker_cfg = ExecutionConfig {
        num_drivers: 2,
        batch_size: 1_024,
        morsel_size: 2_048,
        pipeline_overlap_enabled: true,
        ..ExecutionConfig::default()
    };
    let mut w1 = local_worker(worker_cfg.clone());
    let mut w2 = local_worker(worker_cfg.clone());

    let mut dist = SessionContext::with_config(ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: vec![w1.addr(), w2.addr()],
        },
        ..worker_cfg
    });
    dist.register_parquet("unsorted", vec![path]).unwrap();

    use crate::sql_fixture::SqlFixture as _;
    let planned = dist
        .fixture_query("SELECT k, v FROM unsorted ORDER BY k ASC, v ASC")
        .unwrap();
    let mut streamed = Vec::with_capacity(n);
    for batch in planned.execute_stream().unwrap() {
        let batch = batch.unwrap();
        for r in 0..batch.active_rows() {
            let ScalarValue::Int64(k) = batch.column(0).get_scalar(r) else {
                panic!("expected Int64 k");
            };
            let ScalarValue::Int64(v) = batch.column(1).get_scalar(r) else {
                panic!("expected Int64 v");
            };
            streamed.push((k, v));
        }
    }
    assert_eq!(streamed.len(), n);
    assert!(
        streamed.windows(2).all(|w| w[0] <= w[1]),
        "streaming distributed ORDER BY output must be globally sorted"
    );
    let mut expected: Vec<(i64, i64)> = (0..n)
        .map(|i| (((i * 7_919 + 13) % n) as i64, i as i64))
        .collect();
    expected.sort_unstable();
    assert_eq!(streamed, expected);

    w1.stop();
    w2.stop();
}
