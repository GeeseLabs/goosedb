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

//! Minimal-case differential matrix across execution fast-path toggles:
//! witness joins (`<`/`>`/`<>` Semi/Anti/stacked), high-cardinality
//! aggregation under memory pressure, AQE / batch size,
//! and 2-worker distributed TCP shuffle modes.

use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::ExecutionProfile;
use goose_exec::ExecutionProfileNode;
use goose_exec::ShuffleWireCompression;
use goose_exec::StageExecutionMode;
use goose_io::ParquetTableSource;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::TestDir;
use goose_test_utils::fixtures::TestWorkerCluster;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::sql_fixture::SqlFixture;
use goose_vector::RowVector;
use goose_vector::Vector;

fn collect_profile_ops(node: &ExecutionProfileNode, out: &mut Vec<String>) {
    out.push(node.operator.clone());
    for child in &node.children {
        collect_profile_ops(child, out);
    }
}

fn profile_ops(profile: &ExecutionProfile) -> Vec<String> {
    let mut ops = Vec::new();
    if let Some(root) = &profile.root {
        collect_profile_ops(root, &mut ops);
    }
    for node in profile.exchange_profiles.values() {
        collect_profile_ops(node, &mut ops);
    }
    ops
}

fn run_sql(ctx: &SessionContext, sql: &str) -> (Vec<Vec<ScalarValue>>, ExecutionProfile) {
    let query = ctx
        .fixture_query(sql)
        .unwrap_or_else(|e| panic!("bind failed for `{sql}`: {e:?}"));
    let schema = query.schema();
    let (batches, profile) = query
        .collect_with_profile()
        .unwrap_or_else(|e| panic!("exec failed for `{sql}`: {e:?}"));
    let rows = concat_batches_to_rows(Arc::new(schema), &batches)
        .unwrap_or_else(|e| panic!("concat failed for `{sql}`: {e:?}"));
    (rows, profile)
}

fn register_all(
    config: ExecutionConfig,
    tables: &[(&str, Arc<ParquetTableSource>)],
) -> SessionContext {
    let mut ctx = SessionContext::with_config(config);
    for (name, src) in tables {
        ctx.register_table((*name).to_owned(), Arc::clone(src) as _);
    }
    ctx
}

#[test]
fn optimization_toggle_and_fast_path_differential_matrix() {
    let dir = TestDir::new("opt_toggle_diff");

    // 1. `events` (4,096 rows, Parquet-backed so integer_bounds enable witness joins & RF):
    //    - `id` unique Int32 primary key
    //    - `grp` skewed Int32 join/group key with NULLs
    //    - `ts` Int32 ordered timestamp-like witness column (strictly within i32 bounds)
    //    - `tag` Int32 with duplicates and NULLs for `<>` witness joins
    //    - `val` Int64 payload
    let events_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("grp", DataType::Int32, true),
        Field::new("ts", DataType::Int32, true),
        Field::new("tag", DataType::Int32, true),
        Field::new("val", DataType::Int64, false),
    ]);
    let n_events = 4_096usize;
    let e_id: Vec<ScalarValue> = (0..n_events)
        .map(|i| ScalarValue::Int32(i as i32))
        .collect();
    let e_grp: Vec<ScalarValue> = (0..n_events)
        .map(|i| {
            if i % 37 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else if i % 5 == 0 {
                ScalarValue::Int32(1) // hot skew key
            } else {
                ScalarValue::Int32((i % 250) as i32)
            }
        })
        .collect();
    let e_ts: Vec<ScalarValue> = (0..n_events)
        .map(|i| {
            if i % 41 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32(((i * 7) % 500) as i32 - 100)
            }
        })
        .collect();
    let e_tag: Vec<ScalarValue> = (0..n_events)
        .map(|i| {
            if i % 29 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32((i % 7) as i32)
            }
        })
        .collect();
    let e_val: Vec<ScalarValue> = (0..n_events)
        .map(|i| ScalarValue::Int64((i as i64 % 97) - 40))
        .collect();
    let events_batch = RowVector::new_with_rows(
        Arc::new(events_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int32, &e_id).unwrap(),
            Vector::from_scalars(&DataType::Int32, &e_grp).unwrap(),
            Vector::from_scalars(&DataType::Int32, &e_ts).unwrap(),
            Vector::from_scalars(&DataType::Int32, &e_tag).unwrap(),
            Vector::from_scalars(&DataType::Int64, &e_val).unwrap(),
        ],
        n_events,
    )
    .unwrap();
    let events_path = dir.join("events.parquet");
    write_parquet_file(&events_path, &events_schema, &[events_batch], 2048).unwrap();
    let events_src = Arc::new(ParquetTableSource::open("events", vec![events_path]).unwrap());

    // 2. `probe` (256 rows): smaller side for witness joins, Semi/Anti, and skewed joins.
    let probe_schema = Schema::new(vec![
        Field::new("grp", DataType::Int32, true),
        Field::new("ts", DataType::Int32, true),
        Field::new("tag", DataType::Int32, true),
        Field::new("weight", DataType::Int64, false),
    ]);
    let n_probe = 256usize;
    let p_grp: Vec<ScalarValue> = (0..n_probe)
        .map(|i| {
            if i % 23 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32((i % 200) as i32)
            }
        })
        .collect();
    let p_ts: Vec<ScalarValue> = (0..n_probe)
        .map(|i| {
            if i % 31 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32(((i * 11) % 400) as i32 - 50)
            }
        })
        .collect();
    let p_tag: Vec<ScalarValue> = (0..n_probe)
        .map(|i| {
            if i % 19 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32((i % 4) as i32)
            }
        })
        .collect();
    let p_weight: Vec<ScalarValue> = (0..n_probe)
        .map(|i| ScalarValue::Int64((i % 13) as i64 + 1))
        .collect();
    let probe_batch = RowVector::new_with_rows(
        Arc::new(probe_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int32, &p_grp).unwrap(),
            Vector::from_scalars(&DataType::Int32, &p_ts).unwrap(),
            Vector::from_scalars(&DataType::Int32, &p_tag).unwrap(),
            Vector::from_scalars(&DataType::Int64, &p_weight).unwrap(),
        ],
        n_probe,
    )
    .unwrap();
    let probe_path = dir.join("probe.parquet");
    write_parquet_file(&probe_path, &probe_schema, &[probe_batch], 256).unwrap();
    let probe_src = Arc::new(ParquetTableSource::open("probe", vec![probe_path]).unwrap());

    let tables: Vec<(&str, Arc<ParquetTableSource>)> =
        vec![("events", events_src), ("probe", probe_src)];

    let cluster = TestWorkerCluster::with_storage(
        2,
        &ExecutionConfig::default().with_num_drivers(2),
        &goose_io::io_storage_provider(),
    );

    let local_1 = register_all(ExecutionConfig::default().with_num_drivers(1), &tables);
    let local_4 = register_all(ExecutionConfig::default().with_num_drivers(4), &tables);
    let mut spill_cfg = ExecutionConfig::default().with_num_drivers(4);
    spill_cfg.memory_limit_bytes = Some(384 << 10);
    spill_cfg.batch_size = 512;
    let local_tight = register_all(spill_cfg, &tables).with_spill_dir(dir.join("spill"));

    let mut no_aqe_cfg = ExecutionConfig::default().with_num_drivers(4);
    no_aqe_cfg.batch_size = 128;
    no_aqe_cfg.aqe_enabled = false;
    no_aqe_cfg.pipeline_overlap_enabled = false;
    let local_no_aqe = register_all(no_aqe_cfg, &tables);

    let mut tcp_batch_cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: cluster.addresses().to_vec(),
        });
    tcp_batch_cfg.stage_execution_mode = StageExecutionMode::Batch;
    tcp_batch_cfg.shuffle_wire_compression = ShuffleWireCompression::Auto;
    let tcp_batch = register_all(tcp_batch_cfg, &tables);

    let mut tcp_interactive_cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: cluster.addresses().to_vec(),
        });
    tcp_interactive_cfg.stage_execution_mode = StageExecutionMode::Interactive;
    tcp_interactive_cfg.shuffle_wire_compression = ShuffleWireCompression::Always;
    let tcp_interactive = register_all(tcp_interactive_cfg, &tables);

    let contexts: [(&str, &SessionContext); 6] = [
        ("local_1driver", &local_1),
        ("local_4drivers", &local_4),
        ("local_tight_mem", &local_tight),
        ("local_small_batch_no_aqe", &local_no_aqe),
        ("tcp_2w_batch_auto_comp", &tcp_batch),
        ("tcp_2w_interactive_always_on", &tcp_interactive),
    ];

    // Every query returns one row or specifies a total order.
    let queries = [
        (
            "witness_semi_lt",
            "SELECT COUNT(*), SUM(p.weight) FROM probe p \
             WHERE EXISTS (SELECT 1 FROM events e WHERE e.grp = p.grp AND e.ts < p.ts)",
        ),
        (
            "witness_anti_gt",
            "SELECT COUNT(*), SUM(p.weight) FROM probe p \
             WHERE NOT EXISTS (SELECT 1 FROM events e WHERE e.grp = p.grp AND e.ts > p.ts)",
        ),
        (
            "witness_stacked_semi_and_anti_neq",
            "SELECT COUNT(*), SUM(p.weight) FROM probe p \
             WHERE EXISTS (SELECT 1 FROM events e1 WHERE e1.grp = p.grp AND e1.tag <> p.tag) \
               AND NOT EXISTS (SELECT 1 FROM events e2 WHERE e2.grp = p.grp AND e2.tag <> p.tag AND e2.val > 30)",
        ),
        (
            "witness_empty_right_semi_anti",
            "SELECT COUNT(*) FROM probe p \
             WHERE NOT EXISTS (SELECT 1 FROM events e WHERE e.grp = p.grp AND e.ts > 100000)",
        ),
        (
            "hash_agg_high_cardinality",
            "SELECT COUNT(*), SUM(s) FROM ( \
                 SELECT id, SUM(val) AS s FROM events GROUP BY id \
             ) t",
        ),
        (
            "hash_agg_skew_distinct_nulls",
            "SELECT grp, COUNT(*), COUNT(DISTINCT tag), SUM(val) \
             FROM events GROUP BY grp ORDER BY grp NULLS LAST LIMIT 30",
        ),
        (
            "skewed_join_agg_topn",
            "SELECT e.grp, COUNT(*) AS c, SUM(e.val * p.weight) AS wsum \
             FROM events e JOIN probe p ON e.grp = p.grp \
             GROUP BY e.grp ORDER BY wsum DESC, e.grp ASC LIMIT 25",
        ),
    ];

    let mut saw_witness_op = false;
    let mut spill_bytes = 0;

    for (name, sql) in queries {
        let bound = local_1.fixture_query(sql).unwrap();
        let expected = eval_oracle(bound.logical_plan(), &local_1)
            .unwrap_or_else(|e| panic!("oracle failed for {name}: {e:?}"));

        for (cfg_name, ctx) in contexts {
            let (rows, profile) = run_sql(ctx, sql);
            assert_eq!(rows, expected, "{name}: {cfg_name} diverged from oracle");
            if cfg_name == "local_tight_mem" {
                spill_bytes += profile.aggregate_spilled_bytes();
            }
            if cfg_name == "local_4drivers" && name.starts_with("witness_") {
                saw_witness_op |= profile_ops(&profile)
                    .iter()
                    .any(|op| op.contains("candidate extrema"));
            }
        }
    }

    assert!(spill_bytes > 0, "local_tight_mem did not spill");
    assert!(
        saw_witness_op,
        "expected witness join fast path to fire in local_4drivers profile"
    );
}
