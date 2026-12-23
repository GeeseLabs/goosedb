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

//! Routing of joins whose small build sides leave little of a large fact table to read.

use std::path::Path;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::PoolConfig;
use goose_control::RoutingMode;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::common;
use crate::common::test_dir::TestDir;
use crate::parquet_fixture::rows_from_columns;

const WORKERS: usize = 4;
const DRIVERS: usize = 2;
const ITEMS: i64 = 2_000;
const DAYS: i64 = 2_000;
const THRESHOLD: u64 = 512 << 10;

/// Few items and one month of days select the inventory. Sales only has to prove that each item
/// was sold, so its scan ends once every item has matched.
const SELECTIVE: &str = "SELECT i_id, i_price FROM item, inventory, day_dim, sales \
     WHERE i_maker = 7 AND inv_item = i_sk AND inv_day = d_sk AND d_seq BETWEEN 1000 AND 1030 \
       AND s_item = i_sk \
     GROUP BY i_id, i_price ORDER BY i_id";

fn write_table(
    dir: &Path,
    name: &str,
    row_group: usize,
    rows: i64,
    columns: &[(&str, &dyn Fn(i64) -> i64)],
) {
    let schema = Schema::new(
        columns
            .iter()
            .map(|(name, _)| Field::new(*name, DataType::Int64, false))
            .collect(),
    );
    let values: Vec<Vec<_>> = columns
        .iter()
        .map(|(_, value)| (0..rows).map(|i| ScalarValue::Int64(value(i))).collect())
        .collect();
    let columns: Vec<_> = values.iter().map(Vec::as_slice).collect();
    let batch = rows_from_columns(&schema, &columns);
    write_parquet_file(
        &dir.join(format!("{name}.parquet")),
        &schema,
        &[batch],
        row_group,
    )
    .unwrap();
}

/// `inventory` is clustered by day. `sales` spreads every item over all of its row groups.
fn write_star(dir: &Path) {
    write_table(
        dir,
        "item",
        4_096,
        ITEMS,
        &[
            ("i_sk", &|i| i + 1),
            ("i_id", &|i| 10_000 + i),
            ("i_maker", &|i| i % 250),
            ("i_price", &|i| i % 97),
        ],
    );
    write_table(
        dir,
        "day_dim",
        4_096,
        DAYS,
        &[("d_sk", &|i| 50_000 + i), ("d_seq", &|i| i)],
    );
    write_table(
        dir,
        "inventory",
        500,
        200_000,
        &[
            ("inv_day", &|i| 50_000 + i * DAYS / 200_000),
            ("inv_item", &|i| (i * 7) % ITEMS + 1),
            ("inv_quantity", &|i| i % 1_000),
        ],
    );
    write_table(
        dir,
        "sales",
        8_192,
        400_000,
        &[
            ("s_item", &|i| (i * 1_237) % ITEMS + 1),
            ("s_amount", &|i| i % 1_009),
        ],
    );
}

fn control(dir: &Path, threshold: u64) -> ControlPlane {
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        num_threads: DRIVERS,
        scale_out_threshold_bytes: threshold,
        ..Default::default()
    });
    for table in ["item", "day_dim", "inventory", "sales"] {
        control
            .catalog
            .register_parquet(table, vec![dir.join(format!("{table}.parquet"))])
            .unwrap();
    }
    control
}

#[test]
fn joins_that_leave_little_to_read_stay_on_the_coordinator() {
    let dir = TestDir::new("small_join_routing");
    write_star(&dir);
    let mut workers: Vec<_> = (0..WORKERS)
        .map(|_| common::start_local_worker(DRIVERS))
        .collect();
    let register = |control: &ControlPlane| {
        for (id, worker) in workers.iter().enumerate() {
            control
                .register_worker(format!("w{id}"), worker.addr(), None, DRIVERS)
                .unwrap();
        }
    };

    let cfg = PoolConfig {
        scale_out_threshold_bytes: THRESHOLD,
        target_bytes_per_worker: THRESHOLD,
        ..Default::default()
    };
    let pooled = control(&dir, THRESHOLD);
    let _pool = pooled.cluster.start_pool(cfg.clone()).unwrap();
    register(&pooled);
    let automatic = control(&dir, THRESHOLD);
    register(&automatic);
    // A zero threshold sends every distributable plan to the workers.
    let forced = control(&dir, 0);
    register(&forced);

    let run = |control: &ControlPlane, sql: &str, expected: RoutingMode| {
        assert_eq!(
            control.explain_sql(sql).unwrap().recommended_routing,
            expected,
            "{sql}"
        );
        let result = control.execute_sql(sql, Some(1_000)).unwrap();
        assert_eq!(result.routing_mode, expected, "{sql}");
        result.rows
    };

    // The static estimate alone is far above the threshold.
    let estimate = pooled.explain_sql(SELECTIVE).unwrap().estimated_scan_bytes;
    assert!(estimate > 8 * THRESHOLD, "{estimate}");
    assert_eq!(pooled.estimate_needed_workers(SELECTIVE, &cfg).unwrap(), 0);
    let local = run(&pooled, SELECTIVE, RoutingMode::LocalScaleUp);
    assert_eq!(local.len(), 8);
    assert_eq!(run(&automatic, SELECTIVE, RoutingMode::LocalScaleUp), local);
    assert_eq!(
        run(&forced, SELECTIVE, RoutingMode::DistributedCluster),
        local
    );

    // A hard local scan limit still counts everything the scans may read.
    let limited = PoolConfig {
        max_local_scan_bytes: Some(THRESHOLD),
        ..cfg.clone()
    };
    assert!(pooled.estimate_needed_workers(SELECTIVE, &limited).unwrap() > 1);

    let scale_out = [
        // No join.
        "SELECT SUM(s_amount), COUNT(DISTINCT s_item) FROM sales",
        // The same star without selective dimensions.
        "SELECT d_seq % 7 AS w, SUM(inv_quantity) FROM inventory, day_dim, item \
         WHERE inv_day = d_sk AND inv_item = i_sk GROUP BY d_seq % 7 ORDER BY w",
        // Few keys, but each of them occurs in every row group and all matches are needed.
        "SELECT i_id, SUM(s_amount) FROM sales, item WHERE s_item = i_sk AND i_maker = 7 \
         GROUP BY i_id ORDER BY i_id",
        // More keys than an exact pruning list holds.
        "SELECT SUM(inv_quantity) FROM inventory, day_dim \
         WHERE inv_day = d_sk AND d_seq BETWEEN 100 AND 1500",
        // Days lie outside the sales key range, so the probe can never stop early.
        "SELECT d_seq FROM day_dim, sales WHERE s_item = d_sk AND d_seq < 8 \
         GROUP BY d_seq ORDER BY d_seq",
    ];
    for sql in scale_out {
        assert!(
            pooled.estimate_needed_workers(sql, &cfg).unwrap() > 1,
            "{sql}"
        );
        let distributed = run(&pooled, sql, RoutingMode::DistributedCluster);
        let single = control(&dir, THRESHOLD);
        assert_eq!(run(&single, sql, RoutingMode::LocalScaleUp), distributed);
    }

    for worker in &mut workers {
        worker.stop();
    }
}
