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

use std::time::Duration;

use fastant::Instant;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::MemoryPool;
use goose_exec::config::StageExecutionMode;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::TestDir;
use goose_test_utils::fixtures::TestWorkerCluster;

const GROUPS: &str = "SELECT k, COUNT(*) AS n, SUM(id) AS s FROM facts
    GROUP BY k ORDER BY n DESC, k LIMIT 101";
const EARLY: &str = "SELECT 1 FROM facts GROUP BY k LIMIT 1";

#[test]
fn execution_topologies_match_row_oracle() {
    let config = ExecutionConfig {
        num_drivers: 4,
        batch_size: 512,
        morsel_size: 2048,
        broadcast_threshold_bytes: 0,
        aqe_enabled: false,
        ..ExecutionConfig::default()
    };
    let mut reference = SessionContext::with_config(config.clone());
    for (name, sql) in [
        (
            "facts",
            "SELECT value AS id, CASE WHEN value <= 8192 THEN 0 ELSE value END AS k,
            CAST(value % 137 AS VARCHAR) AS label FROM generate_series(1,32768) t(value)",
        ),
        (
            "probes",
            "SELECT value AS p FROM generate_series(0,2) t(value)",
        ),
    ] {
        let plan = reference.query_logical_plan(sql).unwrap();
        let schema = plan.schema();
        let (batches, _) = reference.execute_logical_plan(plan).unwrap();
        reference.register_memory(name, schema, batches);
    }
    let scratch = TestDir::new("exec_topologies");
    let workers = TestWorkerCluster::start(2, &config);
    let mut spill = config.clone().with_memory_limit_bytes(Some(2 << 20));
    spill.memory_pool = Some(MemoryPool::new(2 << 20));
    let tcp = |mode| ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: workers.addresses(),
        },
        stage_execution_mode: mode,
        pipeline_overlap_enabled: mode == StageExecutionMode::Interactive,
        ..config.clone()
    };
    let contexts = [
        config.clone(),
        spill,
        config
            .clone()
            .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 }),
        tcp(StageExecutionMode::Batch),
        tcp(StageExecutionMode::Interactive),
    ]
    .map(|cfg| {
        let mut ctx = SessionContext::with_config(cfg).with_spill_dir(scratch.path());
        for (name, table) in reference.catalog() {
            ctx.register_table(name, table.clone());
        }
        ctx
    });
    let queries = [
        GROUPS,
        "SELECT p, EXISTS (SELECT 1 FROM facts WHERE k=p AND id>8191+p) AS hit FROM probes ORDER BY p",
        "SELECT p, (SELECT id FROM facts WHERE k=p AND id>8191+p) AS v FROM probes ORDER BY p",
        "SELECT label, id FROM facts WHERE id <= 8192 ORDER BY label DESC, id",
        "SELECT label, id FROM facts ORDER BY label DESC, id LIMIT 5000",
        "SELECT id FROM facts WHERE id <= 4096 QUALIFY ROW_NUMBER() OVER (PARTITION BY id % 17 ORDER BY label, id) <= 3 ORDER BY id",
        "SELECT id FROM facts WHERE id <= 4096 QUALIFY RANK() OVER (PARTITION BY id % 17 ORDER BY label) <= 3 ORDER BY id",
        "SELECT id FROM facts WHERE id <= 4096 QUALIFY DENSE_RANK() OVER (PARTITION BY id % 17 ORDER BY label) <= 3 ORDER BY id",
        "SELECT id % 41 AS x FROM facts WHERE id <= 256 UNION SELECT id % 43 FROM facts WHERE id <= 256 ORDER BY x",
        "SELECT id % 43 AS x FROM facts WHERE id <= 256 EXCEPT SELECT id % 41 FROM facts WHERE id <= 256 ORDER BY x",
        "SELECT id % 43 AS x FROM facts WHERE id <= 256 INTERSECT SELECT id % 41 FROM facts WHERE id <= 256 ORDER BY x",
        "WITH grouped AS (SELECT k, COUNT(*) AS n FROM facts GROUP BY k)
            SELECT COUNT(*) FROM grouped UNION ALL SELECT COUNT(*) FROM grouped WHERE n>1 ORDER BY 1",
        EARLY,
    ];
    for sql in queries {
        let plan = reference.query_logical_plan(sql).unwrap();
        let expected = eval_oracle(&plan, &reference).unwrap_or_else(|e| panic!("{sql}: {e}"));
        for ctx in &contexts {
            let mode = &ctx.config().execution_mode;
            let started = Instant::now();
            let plan = ctx.query_logical_plan(sql).unwrap();
            let (batches, profile) = ctx
                .execute_logical_plan(plan)
                .unwrap_or_else(|e| panic!("{mode:?} {sql}: {e}"));
            if sql == EARLY {
                assert!(
                    started.elapsed() < Duration::from_secs(10),
                    "{mode:?} LIMIT stalled"
                );
            }
            let actual = batches
                .iter()
                .flat_map(|b| b.active_indices().map(|i| b.get_row(i)))
                .collect::<Vec<_>>();
            assert_eq!(actual.len(), expected.len(), "{mode:?} {sql}");
            for (i, (row, want)) in actual.iter().zip(&expected).enumerate() {
                assert_eq!(row, want, "{mode:?} {sql} row {i}");
            }
            if sql == GROUPS {
                if ctx.config().memory_pool.is_some() {
                    assert!(profile.aggregate_spilled_bytes() > 0);
                }
                if matches!(mode, ExecutionMode::DistributedTcp { .. }) {
                    assert!(!profile.exchange_profiles.is_empty());
                }
            }
            drop((batches, profile));
            if let Some(pool) = &ctx.config().memory_pool {
                assert!(pool.peak_bytes() > 0);
                assert_eq!(pool.reserved_bytes(), 0, "{sql}");
            }
        }
    }
}
