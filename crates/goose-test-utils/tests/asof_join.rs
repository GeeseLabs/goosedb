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

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::ExecutionProfileNode;
use goose_exec::ProfileOperatorKind;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::StageExecutionMode;
use goose_session::SessionContext;
use goose_test_utils::fixtures::TestDir;
use goose_test_utils::fixtures::TestWorkerCluster;
use goose_test_utils::fixtures::collect_formatted;
use goose_test_utils::sql_fixture::SqlFixture;
use goose_vector::RowVector;
use goose_vector::Vector;

fn register(
    session: &mut SessionContext,
    name: &str,
    k: DataType,
    t: DataType,
    rows: Vec<[ScalarValue; 3]>,
) {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", k, true),
        Field::new("t", t, true),
    ]);
    let cols = schema
        .fields
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let values = rows.iter().map(|r| r[i].clone()).collect::<Vec<_>>();
            Vector::from_scalars(&f.data_type, &values).unwrap()
        })
        .collect();
    let batch = RowVector::new_with_rows(Arc::new(schema.clone()), cols, rows.len()).unwrap();
    session.register_memory(name, schema, vec![batch]);
}

fn ctx_with_fixtures(config: ExecutionConfig) -> SessionContext {
    use ScalarValue::Float64 as F;
    use ScalarValue::Int64 as I;
    use ScalarValue::Null as N;

    let mut ctx = SessionContext::with_config(config);
    register(
        &mut ctx,
        "probe",
        DataType::Int64,
        DataType::Float64,
        vec![
            [I(1), I(1), F(5.0)],
            [I(2), I(2), F(1.0)],
            [I(3), I(1), F(3.0)],
            [I(4), I(1), F(f64::NAN)],
            [I(5), I(2), N(DataType::Float64)],
            [I(6), N(DataType::Int64), F(3.0)],
            [I(7), I(2), F(9.0)],
            [I(8), I(1), F(-0.0)],
            [I(9), I(4), F(2.0)],
        ],
    );
    register(
        &mut ctx,
        "history",
        DataType::Int64,
        DataType::Float64,
        vec![
            [I(101), I(1), F(5.0)],
            [I(102), I(1), F(f64::NAN)],
            [I(103), I(1), F(3.0)],
            [I(103), I(1), F(3.0)],
            [I(104), I(1), F(0.0)],
            [I(105), I(2), F(2.0)],
            [I(106), I(2), N(DataType::Float64)],
            [I(107), N(DataType::Int64), F(3.0)],
            [I(108), I(2), F(7.0)],
            [I(109), I(2), F(f64::NAN)],
        ],
    );
    ctx
}

fn compare_with_oracle(local: &SessionContext, execution: &SessionContext, sql: &str) {
    if let Err(err) = goose_test_utils::fixtures::compare_with_oracle(local, &[execution], sql) {
        panic!("{err}");
    }
}

#[test]
fn all_asof_directions_and_join_types_match_the_oracle() {
    let ctx = ctx_with_fixtures(
        ExecutionConfig::default()
            .with_num_drivers(3)
            .with_batch_size(2),
    );
    for kind in [
        "ASOF JOIN",
        "LEFT OUTER ASOF JOIN",
        "ASOF INNER JOIN",
        "ASOF LEFT JOIN",
    ] {
        for op in [">=", ">", "<=", "<"] {
            for keys in ["", "l.k = r.k AND "] {
                compare_with_oracle(
                    &ctx,
                    &ctx,
                    &format!(
                        "SELECT l.id, r.id FROM probe l {kind} history r
                     ON {keys} l.t {op} r.t ORDER BY l.id",
                    ),
                );
            }
        }
    }

    let sql = "SELECT l.id, r.id FROM probe l LEFT ASOF JOIN history r
               ON l.k = r.k AND r.t <= l.t ORDER BY l.id";
    let frame = ctx.fixture_query(sql).unwrap();
    let text = frame.explain().unwrap();
    assert!(text.contains("AsofJoinExec (Left)"), "{text}");
    assert!(!text.contains("WindowExec"), "{text}");
    assert_eq!(
        collect_formatted(&ctx, sql),
        vec![
            vec!["1", "101"],
            vec!["2", "NULL"],
            vec!["3", "103"],
            vec!["4", "102"], // Matching NaN timestamps in partition 1.
            vec!["5", "NULL"],
            vec!["6", "NULL"],
            vec!["7", "108"],
            vec!["8", "104"],
            vec!["9", "NULL"],
        ]
    );
}

#[test]
fn asof_match_condition_self_join_and_filter_rules() {
    let ctx = ctx_with_fixtures(ExecutionConfig::default().with_batch_size(2));
    for kind in [
        "ASOF JOIN",
        "ASOF LEFT JOIN",
        "ASOF INNER JOIN",
        "LEFT ASOF JOIN",
    ] {
        compare_with_oracle(
            &ctx,
            &ctx,
            &format!(
                "WITH t AS (SELECT id, k, t FROM probe)
             SELECT l.id, r.id FROM t l {kind} t r MATCH_CONDITION(l.t >= r.t)
             ON l.k = r.k WHERE l.id >= 2 ORDER BY l.id",
            ),
        );
    }
    let right_filter = "SELECT l.id, r.id FROM probe l ASOF JOIN history r
        ON l.k = r.k AND l.t >= r.t WHERE l.id = 1 AND r.id = 103";
    assert!(collect_formatted(&ctx, right_filter).is_empty());
    compare_with_oracle(&ctx, &ctx, right_filter);

    for (on, expected) in [
        (
            "l.k = r.k",
            "ASOF requires one inequality comparing the left and right inputs",
        ),
        (
            "l.t >= r.t AND l.id > r.id",
            "ASOF requires one inequality comparing the left and right inputs",
        ),
        (
            "l.t > l.id",
            "ASOF inequality must compare expressions from opposite inputs",
        ),
    ] {
        let sql = format!("SELECT l.id FROM probe l ASOF JOIN history r ON {on}");
        let err = ctx
            .fixture_query(&sql)
            .err()
            .expect("invalid ASOF was accepted");
        assert_eq!(err.code, ErrorCode::InvalidSql);
        assert!(err.message.contains(expected), "{err}");
    }
}

#[test]
fn asof_equi_and_time_comparisons_are_exact_for_wide_integers() {
    use ScalarValue::Float64 as F;
    use ScalarValue::Int64 as I;
    const EXACT: i64 = 9_007_199_254_740_992;
    let mut ctx = SessionContext::new();
    register(
        &mut ctx,
        "a",
        DataType::Int64,
        DataType::Int64,
        vec![
            [I(1), I(EXACT + 1), I(EXACT + 1)],
            [I(2), I(EXACT), I(EXACT + 1)],
        ],
    );
    register(
        &mut ctx,
        "b",
        DataType::Float64,
        DataType::Float64,
        vec![
            [I(10), F(EXACT as f64), F(EXACT as f64)],
            [I(11), F(EXACT as f64), F((EXACT + 2) as f64)],
        ],
    );
    let sql = "SELECT a.id, b.id FROM a LEFT ASOF JOIN b ON a.k = b.k AND a.t > b.t ORDER BY a.id";
    compare_with_oracle(&ctx, &ctx, sql);
    assert_eq!(
        collect_formatted(&ctx, sql),
        vec![vec!["1", "NULL"], vec!["2", "10"]]
    );
}

#[test]
fn asof_sort_spills_with_small_query_pool_and_stream_stops_at_limit() {
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(128)
        .with_morsel_size(512)
        .with_memory_limit_bytes(Some(256 * 1024));
    let without_spill = SessionContext::with_config(config.clone());
    let sql = "SELECT count(*), sum(r.id)
        FROM range(20000) l(id) ASOF JOIN range(0, 20000, 2) r(id) ON l.id >= r.id";
    let err = without_spill
        .fixture_query(sql)
        .unwrap()
        .collect()
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);

    let disk = TestDir::new("asof_join_spill");
    let ctx = SessionContext::with_config(config).with_spill_dir(disk.path());
    let (batches, profile) = ctx
        .fixture_query(sql)
        .unwrap()
        .collect_with_profile()
        .unwrap();
    assert_eq!(batches[0].get_row(0)[0], ScalarValue::Int64(20000));
    assert_eq!(batches[0].get_row(0)[1].to_string(), "199980000");
    assert!(profile.aggregate_spilled_bytes() > 0);
    assert!(profile.peak_memory_bytes <= 256 * 1024);
    fn find_asof(node: &ExecutionProfileNode) -> Option<&ExecutionProfileNode> {
        if node.kind == ProfileOperatorKind::AsofJoin {
            Some(node)
        } else {
            node.children.iter().find_map(find_asof)
        }
    }
    let asof = find_asof(profile.root.as_ref().unwrap()).unwrap();
    assert_eq!(asof.metrics.rows_in, 30000);
    assert_eq!(asof.metrics.rows_out, 20000);

    let frame = ctx
        .fixture_query(
            "SELECT l.id, r.id
        FROM range(20000) l(id) LEFT ASOF JOIN range(0, 20000, 2) r(id) ON l.id >= r.id LIMIT 3",
        )
        .unwrap();
    let mut stream = frame.execute_stream().unwrap();
    assert_eq!(stream.next().unwrap().unwrap().num_rows, 3);
    assert!(stream.next().is_none());
}

#[test]
fn distributed_asof_broadcast_hash_and_single_match_local_oracle() {
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(3);
    let local = ctx_with_fixtures(config.clone());
    let workers =
        TestWorkerCluster::with_storage(2, &config, &goose_lakehouse::io_storage_provider());
    let tcp = config.with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: workers.addresses(),
    });
    let broadcast = ctx_with_fixtures(tcp.clone());
    let mut no_broadcast = tcp;
    no_broadcast.broadcast_threshold_bytes = 0;
    let shuffle = ctx_with_fixtures(no_broadcast);
    let equi = "SELECT l.id AS lid, r.id AS rid FROM probe l
        LEFT ASOF JOIN history r ON l.k = r.k AND l.t < r.t ORDER BY lid";
    let single = "SELECT l.id AS lid, r.id AS rid FROM probe l
        LEFT ASOF JOIN history r ON l.t >= r.t ORDER BY lid";
    compare_with_oracle(&local, &broadcast, equi);
    compare_with_oracle(&local, &shuffle, equi);
    compare_with_oracle(&local, &shuffle, single);
    for (ctx, sql, expected) in [
        (&broadcast, equi, "Broadcast"),
        (&shuffle, equi, "Hash"),
        (&shuffle, single, "Single"),
    ] {
        let explain = ctx.fixture_query(sql).unwrap().explain().unwrap();
        assert!(explain.contains("AsofJoinExec"), "{explain}");
        assert!(explain.contains(expected), "{explain}");
    }
}

#[test]
fn asof_with_unbounded_pool_keeps_sorted_inputs_in_memory() {
    let host = goose_ir::GlobalContext::builder_from_host()
        .cgroup_memory_limit_bytes(None)
        .build();
    let _host = host.enter();
    let dir = TestDir::new("asof_unbounded_pool");
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(64);
    let ctx =
        SessionContext::with_config_for_host(config, Arc::clone(&host)).with_spill_dir(dir.path());
    let (_, profile) = ctx
        .fixture_query(
            "SELECT l.id, r.id FROM range(512) l(id)
              ASOF JOIN range(0, 512, 2) r(id) ON l.id >= r.id",
        )
        .unwrap()
        .collect_with_profile()
        .unwrap();
    assert_eq!(profile.aggregate_spilled_bytes(), 0);
    assert_eq!(profile.aggregate_spill_files(), 0);
}

#[test]
fn distributed_asof_ties_preserve_build_order_across_shards() {
    let config = ExecutionConfig::default()
        .with_num_drivers(3)
        .with_batch_size(1);
    let workers =
        TestWorkerCluster::with_storage(2, &config, &goose_lakehouse::io_storage_provider());
    // With strided VALUES shards, each shard carries the later row for a
    // different timestamp. Concatenating the shards in either order is wrong.
    let history = "(VALUES (900,7,10), (800,7,20), (100,7,20), (200,7,10))";
    let probe = "(VALUES (7,10),(7,20)) p(k,t)";
    let expected = [["10", "900"], ["20", "800"]];
    for mode in [
        ExecutionMode::DistributedInProcess { num_workers: 2 },
        ExecutionMode::DistributedTcp {
            worker_addrs: workers.addresses(),
        },
    ] {
        for (threshold, stage_mode) in [
            (0, StageExecutionMode::Batch),
            (0, StageExecutionMode::Interactive),
            (1 << 20, StageExecutionMode::Auto),
        ] {
            let mut config = config.clone().with_execution_mode(mode.clone());
            config.broadcast_threshold_bytes = threshold;
            config.stage_execution_mode = stage_mode;
            let ctx = SessionContext::with_config(config);
            for condition in ["p.t >= h.t", "p.k = h.k AND p.t >= h.t"] {
                let sql = format!(
                    "SELECT p.t, h.id FROM {probe} LEFT ASOF JOIN
                    {history} h(id,k,t) ON {condition} ORDER BY p.t"
                );
                assert_eq!(collect_formatted(&ctx, &sql), expected, "{mode:?} {sql}");
            }
            // Once the build groups by the equality keys plus time, distributed
            // producers can run in parallel because there is only one choice.
            let unique = format!(
                "SELECT p.t, h.id FROM {probe} LEFT ASOF JOIN
                (SELECT k,t,MIN(id) AS id FROM {history} r(id,k,t) GROUP BY k,t) h
                ON p.k = h.k AND p.t >= h.t ORDER BY p.t"
            );
            let plan = ctx.fixture_query(&unique).unwrap().explain().unwrap();
            assert!(!plan.contains("OrderedProducerExec"), "{plan}");
            assert_eq!(
                collect_formatted(&ctx, &unique),
                [["10", "200"], ["20", "100"]]
            );
            let shared = format!(
                "WITH h AS (SELECT * FROM {history} r(id,k,t))
                SELECT p.t,h.id FROM (SELECT DISTINCT t FROM h) p LEFT ASOF JOIN h
                ON p.t >= h.t ORDER BY p.t"
            );
            assert_eq!(
                collect_formatted(&ctx, &shared),
                expected,
                "{mode:?} {shared}"
            );
        }
    }
}
