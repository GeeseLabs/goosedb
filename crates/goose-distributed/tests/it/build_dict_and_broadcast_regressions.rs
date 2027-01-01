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

//! Targeted regressions for:
//! 1. Build-side dictionary encoding recovery and unique-bypass column checks when a hash-join
//!    build table is backed by `TupleContainer` (or stays columnar for narrow varlen builds).
//! 2. Preserving direct static Broadcast for small native `.goose` dimension joins while keeping
//!    skewed multi-row builds fail-closed under AQE.
//! 3. Skipping redundant Mode B coordinator morsel scans when Mode A stripe listing already
//!    confirmed the scan has `<= threshold` stripes.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_distributed::cluster::Coordinator;
use goose_distributed::cluster::WorkerNode;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::ExecutionProfileNode;
use goose_exec::FastPath;
use goose_exec::FastPathSet;
use goose_exec::HashAggMode;
use goose_exec::PhysicalPlan;
use goose_exec::planner::BuildSide;
use goose_io::credentials::StorageCredentials;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::count_star;
use goose_ir::lit;
use goose_lakehouse::GooseFile;
use goose_lakehouse::GooseWriteOptions;
use goose_lakehouse::SinkWriteMode;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::StringViewBuilder;
use goose_vector::TableSource;
use goose_vector::Vector;

use super::rows::make_batch;

fn batch_from_rows(schema: &Schema, rows: &[Vec<ScalarValue>]) -> RowVector {
    let ncols = schema.len();
    let mut cols: Vec<Vec<ScalarValue>> =
        (0..ncols).map(|_| Vec::with_capacity(rows.len())).collect();
    for r in rows {
        for (c, v) in r.iter().enumerate() {
            cols[c].push(v.clone());
        }
    }
    make_batch(schema, cols)
}

fn collect_sorted_rows(schema: &Schema, batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    if batches.is_empty() {
        return Vec::new();
    }
    let combined = RowVector::concat(Arc::new(schema.clone()), batches).unwrap();
    let mut rows: Vec<Vec<ScalarValue>> = (0..combined.num_rows)
        .map(|i| combined.get_row(i))
        .collect();
    rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    rows
}

fn binary(left: Expr, op: BinaryOp, right: Expr) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(left),
        op,
        right: Box::new(right),
        data_type: DataType::Boolean,
    }
}

fn profile_contains(node: &ExecutionProfileNode, needle: &str) -> bool {
    node.operator.contains(needle) || node.children.iter().any(|c| profile_contains(c, needle))
}

#[test]
fn tuple_store_build_side_dictionary_encoding_recovers_and_matches_oracle() {
    // Build a 4-column plain Utf8 dimension table with 20,000 rows (> 16,384, >= 4 cols) so
    // `HashJoinTable` packs it into `TupleContainer`, joined with 100,000 probe rows (>= 4x build)
    // and grouped by low-cardinality build strings (`p_brand`, `p_type`, `p_size`).
    let build_rows = 20_000usize;
    let probe_rows = 160_000usize;

    let part_schema = Schema::new(vec![
        Field::new("p_partkey", DataType::Int64, false),
        Field::new("p_brand", DataType::Utf8, false),
        Field::new("p_type", DataType::Utf8, false),
        Field::new("p_size", DataType::Int32, false),
    ])
    .with_global_ids();
    let ps_schema = Schema::new(vec![
        Field::new("ps_partkey", DataType::Int64, false),
        Field::new("ps_suppkey", DataType::Int64, false),
    ])
    .with_global_ids();

    let brands: Vec<String> = (1..=25).map(|i| format!("Brand#{i:02}")).collect();
    let types: Vec<String> = (0..50)
        .map(|i| format!("ECONOMY POLISHED TYPE_{i:02}"))
        .collect();

    let mut part_batches = Vec::new();
    let chunk = 2_500usize;
    for b in 0..(build_rows / chunk) {
        let base = b * chunk;
        let keys: Vec<i64> = (0..chunk).map(|i| (base + i) as i64).collect();
        let sizes: Vec<i32> = (0..chunk).map(|i| ((base + i) % 10 + 1) as i32).collect();
        let mut brand_b = StringViewBuilder::with_capacity(chunk);
        let mut type_b = StringViewBuilder::with_capacity(chunk);
        for i in 0..chunk {
            let idx = base + i;
            brand_b.append_str(&brands[idx % brands.len()]);
            type_b.append_str(&types[idx % types.len()]);
        }
        part_batches.push(
            RowVector::new(
                Arc::new(part_schema.clone()),
                vec![
                    Vector::Flat(FlatVector::Int64 {
                        values: AlignedBuffer::from_slice(&keys),
                        nulls: None,
                    }),
                    Vector::Flat(brand_b.finish()),
                    Vector::Flat(type_b.finish()),
                    Vector::Flat(FlatVector::Int32 {
                        values: AlignedBuffer::from_slice(&sizes),
                        nulls: None,
                    }),
                ],
            )
            .unwrap(),
        );
    }

    let ps_keys: Vec<i64> = (0..probe_rows).map(|i| (i % build_rows) as i64).collect();
    let ps_supps: Vec<i64> = (0..probe_rows).map(|i| (i % 500) as i64).collect();
    let ps_batch = RowVector::new(
        Arc::new(ps_schema.clone()),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&ps_keys),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&ps_supps),
                nulls: None,
            }),
        ],
    )
    .unwrap();

    let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    cat.insert(
        "part".into(),
        Arc::new(MemoryTableSource::new(
            "part",
            part_schema.clone(),
            part_batches,
        )),
    );
    cat.insert(
        "partsupp".into(),
        Arc::new(MemoryTableSource::new(
            "partsupp",
            ps_schema.clone(),
            vec![ps_batch],
        )),
    );

    let join_schema = ps_schema.merge(&part_schema);
    let agg_schema = Schema::new(vec![
        part_schema.field(1).clone(),
        part_schema.field(2).clone(),
        part_schema.field(3).clone(),
        Field::new("cnt", DataType::Int64, false).with_id(goose_ir::next_column_id()),
    ]);
    let ps_partkey = goose_ir::col_ref(ps_schema.field(0));
    let p_partkey = goose_ir::col_ref(part_schema.field(0));
    let p_brand = goose_ir::col_ref(part_schema.field(1));
    let p_type = goose_ir::col_ref(part_schema.field(2));
    let p_size = goose_ir::col_ref(part_schema.field(3));
    let mut plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("partsupp", ps_schema),
            }),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("part", part_schema),
            }),
            join_type: JoinType::Inner,
            on: vec![(ps_partkey, p_partkey)],
            null_equals_null: vec![false],
            filter: None,
            schema: join_schema,
            build_side: BuildSide::Right,
            output_projection: None,
        }),
        group_exprs: vec![p_brand, p_type, p_size],
        aggr_exprs: vec![count_star()],
        default_groups: Vec::new(),
        default_key_positions: Vec::new(),
        schema: agg_schema.clone(),
        mode: HashAggMode::Single,
    };
    goose_exec::planner::grouping::prepare(&mut plan, &cat);

    let coord = Coordinator::default();
    let cfg_enabled = ExecutionConfig::default().with_num_drivers(4);
    let cfg_disabled = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_disabled_fast_paths(FastPathSet::default().with(FastPath::AggGroupDictionary));

    let (got, prof) = coord.execute_plan(&plan, &cfg_enabled, &cat).unwrap();
    let (oracle, _) = coord.execute_plan(&plan, &cfg_disabled, &cat).unwrap();

    assert_eq!(
        collect_sorted_rows(&agg_schema, &got),
        collect_sorted_rows(&agg_schema, &oracle),
        "TupleContainer build-side dictionary encoding must match oracle"
    );
    let root = prof.root.as_ref().expect("local execution profile root");
    assert!(
        profile_contains(root, "dictionary group key=p_brand")
            && profile_contains(root, "dictionary group key=p_type"),
        "expected build-side dictionary encoding on TupleContainer build (`p_brand`, `p_type`), got profile:\n{root:#?}"
    );

    // Tight bounded pool guard: enough memory to hold the TupleContainer build + HashAgg, but
    // not enough for the transient peak of materializing TupleContainer back to columnar
    // `build_batch`. Must cleanly decline materialization (no OOM) and match oracle exactly.
    let cfg_tight = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_memory_limit_bytes(Some(2_350_000));
    let (tight_got, tight_prof) = coord.execute_plan(&plan, &cfg_tight, &cat).unwrap();
    assert_eq!(
        collect_sorted_rows(&agg_schema, &tight_got),
        collect_sorted_rows(&agg_schema, &oracle),
        "tight memory pool must decline TupleContainer materialization cleanly and match oracle"
    );
    let tight_root = tight_prof.root.as_ref().expect("tight profile root");
    assert!(
        !profile_contains(tight_root, "dictionary group key=p_brand"),
        "tight memory pool must not bypass peak reservation to materialize TupleContainer:\n{tight_root:#?}"
    );
}

#[test]
fn tuple_store_unique_bypass_proves_unique_and_catches_duplicates() {
    use goose_ir::col_ref;
    use goose_ir::next_column_id;
    use goose_ir::sum;

    let run = |duplicate_last: bool| -> (Vec<Vec<ScalarValue>>, ExecutionProfileNode) {
        let f_sk = Field::new("f_sk", DataType::Int32, false).with_id(next_column_id());
        let f_amt = Field::new("f_amt", DataType::Float64, false).with_id(next_column_id());
        let fact_schema = Schema::new(vec![f_sk.clone(), f_amt.clone()]);

        // 4 columns + 20,000 rows forces `TupleContainer` on the build side.
        let d_sk = Field::new("d_sk", DataType::Int32, false).with_id(next_column_id());
        let d_id = Field::new("d_id", DataType::Utf8, false).with_id(next_column_id());
        let d_pad1 = Field::new("d_pad1", DataType::Utf8, false).with_id(next_column_id());
        let d_pad2 = Field::new("d_pad2", DataType::Int64, false).with_id(next_column_id());
        let dim_schema = Schema::new(vec![d_sk.clone(), d_id.clone(), d_pad1, d_pad2]);

        let n = 20_000usize;
        let d_keys: Vec<i32> = (0..n as i32).collect();
        let d_nums: Vec<i64> = (0..n as i64).collect();
        let mut id_b = StringViewBuilder::with_capacity(n);
        let mut pad_b = StringViewBuilder::with_capacity(n);
        for i in 0..n {
            if duplicate_last && i == 1 {
                id_b.append_str("CUST_000000");
            } else {
                id_b.append_str(&format!("CUST_{i:06}"));
            }
            pad_b.append_str(&format!("pad_{i:06}"));
        }
        let dim_batch = RowVector::new(
            Arc::new(dim_schema.clone()),
            vec![
                Vector::Flat(FlatVector::Int32 {
                    values: AlignedBuffer::from_slice(&d_keys),
                    nulls: None,
                }),
                Vector::Flat(id_b.finish()),
                Vector::Flat(pad_b.finish()),
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&d_nums),
                    nulls: None,
                }),
            ],
        )
        .unwrap();

        let fact_rows = vec![
            vec![ScalarValue::Int32(0), ScalarValue::Float64(10.0)],
            vec![ScalarValue::Int32(0), ScalarValue::Float64(15.0)],
            vec![ScalarValue::Int32(1), ScalarValue::Float64(7.0)],
            vec![ScalarValue::Int32(2), ScalarValue::Float64(30.0)],
        ];
        let fact_batch = batch_from_rows(&fact_schema, &fact_rows);

        let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        cat.insert(
            "fact".into(),
            Arc::new(MemoryTableSource::new(
                "fact",
                fact_schema.clone(),
                vec![fact_batch],
            )),
        );
        cat.insert(
            "dim".into(),
            Arc::new(MemoryTableSource::new(
                "dim",
                dim_schema.clone(),
                vec![dim_batch],
            )),
        );

        let p_sum = Field::new("p_sum", DataType::Float64, true).with_id(next_column_id());
        let partial_schema = Schema::new(vec![f_sk.clone(), p_sum.clone()]);
        let join_schema = partial_schema.merge(&dim_schema);
        let proj_schema = Schema::new(vec![d_id.clone(), p_sum.clone()]);
        let final_sum = Field::new("total", DataType::Float64, true).with_id(next_column_id());
        let final_schema = Schema::new(vec![d_id.clone(), final_sum]);

        let sum_expr = sum(col_ref(&f_amt));
        let mut plan = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(PhysicalPlan::Project {
                input: Box::new(PhysicalPlan::HashJoin {
                    left: Box::new(PhysicalPlan::HashAgg {
                        grouping_plan: Default::default(),
                        input: Box::new(PhysicalPlan::Scan {
                            spec: TableScanSpec::new("fact", fact_schema),
                        }),
                        group_exprs: vec![col_ref(&f_sk)],
                        aggr_exprs: vec![sum_expr.clone()],
                        default_groups: Vec::new(),
                        default_key_positions: Vec::new(),
                        schema: partial_schema,
                        mode: HashAggMode::Partial,
                    }),
                    right: Box::new(PhysicalPlan::Scan {
                        spec: TableScanSpec::new("dim", dim_schema),
                    }),
                    join_type: JoinType::Inner,
                    on: vec![(col_ref(&f_sk), col_ref(&d_sk))],
                    null_equals_null: vec![false],
                    filter: None,
                    schema: join_schema,
                    build_side: BuildSide::Right,
                    output_projection: None,
                }),
                exprs: vec![col_ref(&d_id), col_ref(&p_sum)],
                schema: proj_schema,
            }),
            group_exprs: vec![col_ref(&d_id)],
            aggr_exprs: vec![sum_expr],
            default_groups: Vec::new(),
            default_key_positions: Vec::new(),
            schema: final_schema.clone(),
            mode: HashAggMode::Final,
        };
        goose_exec::planner::grouping::prepare(&mut plan, &cat);

        let coord = Coordinator::default();
        let cfg = ExecutionConfig::default()
            .with_num_drivers(4)
            .with_memory_limit_bytes(Some(256 * 1024 * 1024));
        let (batches, prof) = coord.execute_plan(&plan, &cfg, &cat).unwrap();
        (
            collect_sorted_rows(&final_schema, &batches),
            prof.root.unwrap(),
        )
    };

    let (unique_rows, unique_prof) = run(false);
    assert_eq!(
        unique_rows,
        vec![
            vec![
                ScalarValue::Utf8("CUST_000000".into()),
                ScalarValue::Float64(25.0)
            ],
            vec![
                ScalarValue::Utf8("CUST_000001".into()),
                ScalarValue::Float64(7.0)
            ],
            vec![
                ScalarValue::Utf8("CUST_000002".into()),
                ScalarValue::Float64(30.0)
            ],
        ]
    );
    assert!(
        profile_contains(&unique_prof, "unique_bypass=proved"),
        "expected unique_bypass=proved on TupleContainer build, got:\n{unique_prof:#?}"
    );

    let (dup_rows, dup_prof) = run(true);
    assert_eq!(
        dup_rows,
        vec![
            vec![
                ScalarValue::Utf8("CUST_000000".into()),
                ScalarValue::Float64(32.0)
            ],
            vec![
                ScalarValue::Utf8("CUST_000002".into()),
                ScalarValue::Float64(30.0)
            ],
        ]
    );
    assert!(
        profile_contains(&dup_prof, "unique_bypass=fallback(duplicate)"),
        "expected unique_bypass=fallback(duplicate) on TupleContainer duplicate build, got:\n{dup_prof:#?}"
    );
}

#[test]
fn native_goose_small_dim_join_preserves_static_broadcast_and_rejects_skewed_build() {
    let dir = tempfile::tempdir().unwrap();
    let w_cfg = ExecutionConfig::default().with_num_drivers(2);
    let mut w1 = WorkerNode::start_with_storage(
        "127.0.0.1:0",
        w_cfg.clone(),
        goose_lakehouse::io_storage_provider(),
    )
    .unwrap();
    let mut w2 = WorkerNode::start_with_storage(
        "127.0.0.1:0",
        w_cfg,
        goose_lakehouse::io_storage_provider(),
    )
    .unwrap();
    let addrs = vec![w1.addr(), w2.addr()];
    let coord = Coordinator::default();

    // 1. Native `.goose` small dimension `nation` (25 rows < 32, so integer PK is not dict-encoded
    //    and reports `Estimate::Upper { source: Provenance::NativeCatalog }`) joined with
    //    `customer` (1,200 rows) as a static Broadcast build for `orders` (4,000 rows).
    let nat_schema = Schema::new(vec![
        Field::new("n_nationkey", DataType::Int64, false),
        Field::new("n_name", DataType::Utf8, false),
    ])
    .with_global_ids();
    let cust_schema = Schema::new(vec![
        Field::new("c_custkey", DataType::Int64, false),
        Field::new("c_nationkey", DataType::Int64, false),
    ])
    .with_global_ids();
    let ord_schema = Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("o_custkey", DataType::Int64, false),
    ])
    .with_global_ids();

    let nat_rows: Vec<Vec<ScalarValue>> = (0..25i64)
        .map(|i| {
            vec![
                ScalarValue::Int64(i),
                ScalarValue::Utf8(format!("NAT_{i:02}")),
            ]
        })
        .collect();
    let cust_rows: Vec<Vec<ScalarValue>> = (0..1_200i64)
        .map(|i| vec![ScalarValue::Int64(i), ScalarValue::Int64(i % 25)])
        .collect();
    let ord_rows: Vec<Vec<ScalarValue>> = (0..4_000i64)
        .map(|i| vec![ScalarValue::Int64(i), ScalarValue::Int64(i % 1_200)])
        .collect();

    let nat_path = dir.path().join("nation.goose");
    let cust_path = dir.path().join("customer.goose");
    let ord_path = dir.path().join("orders.goose");
    GooseFile::write_batches(
        &nat_path,
        &nat_schema,
        &[batch_from_rows(&nat_schema, &nat_rows)],
        GooseWriteOptions::default(),
        SinkWriteMode::Overwrite,
    )
    .unwrap();
    GooseFile::write_batches(
        &cust_path,
        &cust_schema,
        &[batch_from_rows(&cust_schema, &cust_rows)],
        GooseWriteOptions::default(),
        SinkWriteMode::Overwrite,
    )
    .unwrap();
    GooseFile::write_batches(
        &ord_path,
        &ord_schema,
        &[batch_from_rows(&ord_schema, &ord_rows)],
        GooseWriteOptions::default(),
        SinkWriteMode::Overwrite,
    )
    .unwrap();

    let nat_file =
        GooseFile::open_location(&nat_path.to_string_lossy(), StorageCredentials::default())
            .unwrap();
    let cust_file =
        GooseFile::open_location(&cust_path.to_string_lossy(), StorageCredentials::default())
            .unwrap();
    let ord_file =
        GooseFile::open_location(&ord_path.to_string_lossy(), StorageCredentials::default())
            .unwrap();

    let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    cat.insert("nation".into(), Arc::new(nat_file.open_table("nation")));
    cat.insert(
        "customer".into(),
        Arc::new(cust_file.open_table("customer")),
    );
    cat.insert("orders".into(), Arc::new(ord_file.open_table("orders")));

    let n_nationkey = goose_ir::col_ref(nat_schema.field(0));
    let c_custkey = goose_ir::col_ref(cust_schema.field(0));
    let c_nationkey = goose_ir::col_ref(cust_schema.field(1));
    let o_custkey = goose_ir::col_ref(ord_schema.field(1));
    let cust_nat_schema = cust_schema.merge(&nat_schema);
    let out_schema = ord_schema.merge(&cust_nat_schema);
    let nat_filtered = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("nation", nat_schema),
        }),
        predicate: binary(
            n_nationkey.clone(),
            BinaryOp::Lt,
            lit(ScalarValue::Int64(2)),
        ),
    };
    let local_plan = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("orders", ord_schema.clone()),
        }),
        right: Box::new(PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("customer", cust_schema.clone()),
            }),
            right: Box::new(nat_filtered.clone()),
            join_type: JoinType::Inner,
            on: vec![(c_nationkey.clone(), n_nationkey.clone())],
            null_equals_null: vec![false],
            filter: None,
            schema: cust_nat_schema.clone(),
            build_side: BuildSide::Right,
            output_projection: None,
        }),
        join_type: JoinType::Inner,
        on: vec![(o_custkey.clone(), c_custkey.clone())],
        null_equals_null: vec![false],
        filter: None,
        schema: out_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let dist_plan = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("orders", ord_schema),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::HashJoin {
                left: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("customer", cust_schema),
                }),
                right: Box::new(PhysicalPlan::Exchange {
                    input: Box::new(nat_filtered),
                    partitioning: Partitioning::Broadcast,
                }),
                join_type: JoinType::Inner,
                on: vec![(c_nationkey, n_nationkey)],
                null_equals_null: vec![false],
                filter: None,
                schema: cust_nat_schema,
                build_side: BuildSide::Right,
                output_projection: None,
            }),
            partitioning: Partitioning::Broadcast,
        }),
        join_type: JoinType::Inner,
        on: vec![(o_custkey, c_custkey)],
        null_equals_null: vec![false],
        filter: None,
        schema: out_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };

    let cfg_local = ExecutionConfig::default().with_num_drivers(2);
    let mut cfg_tcp = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        });
    cfg_tcp.aqe_enabled = true;
    // 256 KiB comfortably holds `customer` (1,200 rows * ~48 B = 57 KiB) while catching a
    // cartesian-product overestimate (`1,200 * 25 * 48 B = 1.44 MiB >> 256 KiB`).
    cfg_tcp.aqe_broadcast_join_threshold_bytes = 256 * 1024;

    let (lb, _) = coord.execute_plan(&local_plan, &cfg_local, &cat).unwrap();
    let (db, prof) = coord.execute_plan(&dist_plan, &cfg_tcp, &cat).unwrap();
    assert_eq!(
        collect_sorted_rows(&out_schema, &db),
        collect_sorted_rows(&out_schema, &lb),
        "native .goose small-dimension broadcast parity mismatch"
    );
    assert_eq!(
        prof.aqe.broadcast_declines, 0,
        "native .goose customer JOIN nation must not trigger cartesian-product Broadcast downgrade"
    );
    assert_eq!(
        prof.aqe.broadcast_promotions, 0,
        "native .goose customer JOIN nation must remain direct static Broadcast"
    );

    // 2. Negative guard: skewed native `.goose` table (2,000 rows, only 20 distinct keys ->
    //    `Estimate::Capped { point: 20 }`) joined with a 20-row dim must still be treated as
    //    low-confidence and decline Broadcast when runtime output exceeds `broadcast_limit`.
    let skewed_schema = Schema::new(vec![
        Field::new("sk", DataType::Int64, false),
        Field::new("spad", DataType::Utf8, false),
    ])
    .with_global_ids();
    let skewed_rows: Vec<Vec<ScalarValue>> = (0..2_000i64)
        .map(|i| {
            vec![
                ScalarValue::Int64(i % 20),
                ScalarValue::Utf8(format!("skewed_payload_padding_{i:06}_bytes")),
            ]
        })
        .collect();
    let skewed_path = dir.path().join("skewed.goose");
    GooseFile::write_batches(
        &skewed_path,
        &skewed_schema,
        &[batch_from_rows(&skewed_schema, &skewed_rows)],
        GooseWriteOptions::default(),
        SinkWriteMode::Overwrite,
    )
    .unwrap();
    let skewed_file = GooseFile::open_location(
        &skewed_path.to_string_lossy(),
        StorageCredentials::default(),
    )
    .unwrap();
    cat.insert("skewed".into(), Arc::new(skewed_file.open_table("skewed")));

    let dim_schema = Schema::new(vec![
        Field::new("dk", DataType::Int64, false),
        Field::new("dv", DataType::Int64, false),
    ])
    .with_global_ids();
    let dim_rows: Vec<Vec<ScalarValue>> = (0..20i64)
        .map(|i| vec![ScalarValue::Int64(i), ScalarValue::Int64(i)])
        .collect();
    let dim_path = dir.path().join("dim.goose");
    GooseFile::write_batches(
        &dim_path,
        &dim_schema,
        &[batch_from_rows(&dim_schema, &dim_rows)],
        GooseWriteOptions::default(),
        SinkWriteMode::Overwrite,
    )
    .unwrap();
    let dim_file =
        GooseFile::open_location(&dim_path.to_string_lossy(), StorageCredentials::default())
            .unwrap();
    cat.insert("dim".into(), Arc::new(dim_file.open_table("dim")));

    let probe_schema =
        Schema::new(vec![Field::new("pk", DataType::Int64, false)]).with_global_ids();
    let probe_rows: Vec<Vec<ScalarValue>> = (0..40i64)
        .map(|i| vec![ScalarValue::Int64(i % 20)])
        .collect();
    cat.insert(
        "probe".into(),
        Arc::new(MemoryTableSource::new(
            "probe",
            probe_schema.clone(),
            vec![batch_from_rows(&probe_schema, &probe_rows)],
        )),
    );

    let pk_col = goose_ir::col_ref(probe_schema.field(0));
    let dk_col = goose_ir::col_ref(dim_schema.field(0));
    let sk_col = goose_ir::col_ref(skewed_schema.field(0));
    let sub_schema = dim_schema.merge(&skewed_schema);
    let skewed_out_schema = probe_schema.merge(&sub_schema);
    let skewed_filter = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("skewed", skewed_schema),
        }),
        predicate: binary(sk_col.clone(), BinaryOp::GtEq, lit(ScalarValue::Int64(0))),
    };
    let skewed_local = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("probe", probe_schema.clone()),
        }),
        right: Box::new(PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("dim", dim_schema.clone()),
            }),
            right: Box::new(skewed_filter.clone()),
            join_type: JoinType::Inner,
            on: vec![(dk_col.clone(), sk_col.clone())],
            null_equals_null: vec![false],
            filter: None,
            schema: sub_schema.clone(),
            build_side: BuildSide::Right,
            output_projection: None,
        }),
        join_type: JoinType::Inner,
        on: vec![(pk_col.clone(), dk_col.clone())],
        null_equals_null: vec![false],
        filter: None,
        schema: skewed_out_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let skewed_dist = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("probe", probe_schema),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::HashJoin {
                left: Box::new(PhysicalPlan::Exchange {
                    input: Box::new(PhysicalPlan::Scan {
                        spec: TableScanSpec::new("dim", dim_schema),
                    }),
                    partitioning: Partitioning::Hash(vec![dk_col.clone()], addrs.len()),
                }),
                right: Box::new(PhysicalPlan::Exchange {
                    input: Box::new(skewed_filter),
                    partitioning: Partitioning::Hash(vec![sk_col.clone()], addrs.len()),
                }),
                join_type: JoinType::Inner,
                on: vec![(dk_col.clone(), sk_col)],
                null_equals_null: vec![false],
                filter: None,
                schema: sub_schema,
                build_side: BuildSide::Right,
                output_projection: None,
            }),
            partitioning: Partitioning::Broadcast,
        }),
        join_type: JoinType::Inner,
        on: vec![(pk_col, dk_col)],
        null_equals_null: vec![false],
        filter: None,
        schema: skewed_out_schema.clone(),
        build_side: BuildSide::Right,
        output_projection: None,
    };
    let mut cfg_small_limit = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        });
    cfg_small_limit.aqe_enabled = true;
    cfg_small_limit.aqe_broadcast_join_threshold_bytes = 32 * 1024;

    let (slb, _) = coord.execute_plan(&skewed_local, &cfg_local, &cat).unwrap();
    let (sdb, sprof) = coord
        .execute_plan(&skewed_dist, &cfg_small_limit, &cat)
        .unwrap();
    assert_eq!(
        collect_sorted_rows(&skewed_out_schema, &sdb),
        collect_sorted_rows(&skewed_out_schema, &slb),
        "skewed .goose build decline parity mismatch"
    );
    assert!(
        sprof.aqe.broadcast_declines >= 1,
        "skewed .goose table must still decline Broadcast when runtime size exceeds limit, got {:?}",
        sprof.aqe
    );

    w1.stop();
    w2.stop();
}

#[test]
fn work_lease_mode_a_stripe_listing_below_threshold_skips_mode_b() {
    struct CountingStripeTable {
        inner: Arc<dyn TableSource>,
        mode_b_calls: Arc<AtomicUsize>,
    }

    impl TableSource for CountingStripeTable {
        fn encode_stage_source(&self, filters: &[Expr]) -> exn::Result<Option<Vec<u8>>, IoError> {
            self.inner.encode_stage_source(filters)
        }
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn schema(&self) -> &Schema {
            self.inner.schema()
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.inner.estimated_size_bytes()
        }
        fn host_page_cache(&self) -> bool {
            true
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn plan_morsels(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            if req.drivers.is_some() {
                self.mode_b_calls.fetch_add(1, Ordering::Relaxed);
            }
            self.inner.plan_morsels(req)
        }
        fn plan_worker_files(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
            shared_filters: usize,
            assign: &mut goose_vector::source::FileOwners<'_>,
        ) -> exn::Result<Option<(Vec<IoMorsel>, ScanPlanStats)>, IoError> {
            self.inner.plan_worker_files(req, shared_filters, assign)
        }
        fn read_morsel(
            &self,
            morsel: &IoMorsel,
            batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, IoError> {
            self.inner.read_morsel(morsel, batch_size)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let rows: Vec<Vec<ScalarValue>> = (0..1_200i64)
        .map(|i| vec![ScalarValue::Int64(i), ScalarValue::Int64(i * 3)])
        .collect();
    let path = dir.path().join("stripes.goose");
    GooseFile::write_batches(
        &path,
        &schema,
        &[batch_from_rows(&schema, &rows)],
        GooseWriteOptions {
            stripe_rows: Some(200),
            ..GooseWriteOptions::default()
        },
        SinkWriteMode::Overwrite,
    )
    .unwrap();
    let gf =
        GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap();
    let mode_b_calls = Arc::new(AtomicUsize::new(0));
    let wrapped: Arc<dyn TableSource> = Arc::new(CountingStripeTable {
        inner: Arc::new(gf.open_table("stripes")),
        mode_b_calls: Arc::clone(&mode_b_calls),
    });

    let w_cfg = ExecutionConfig::default().with_num_drivers(2);
    let mut w1 = WorkerNode::start_with_storage(
        "127.0.0.1:0",
        w_cfg.clone(),
        goose_lakehouse::io_storage_provider(),
    )
    .unwrap();
    let mut w2 = WorkerNode::start_with_storage(
        "127.0.0.1:0",
        w_cfg,
        goose_lakehouse::io_storage_provider(),
    )
    .unwrap();
    let addrs = vec![w1.addr(), w2.addr()];

    let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    cat.insert("stripes".into(), wrapped);

    let agg_schema = Schema::new(vec![Field::new("cnt", DataType::Int64, false)]);
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::HashAgg {
                grouping_plan: Default::default(),
                input: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("stripes", schema.clone()),
                }),
                group_exprs: Vec::new(),
                aggr_exprs: vec![count_star()],
                default_groups: Vec::new(),
                default_key_positions: Vec::new(),
                schema: agg_schema.clone(),
                mode: HashAggMode::Partial,
            }),
            partitioning: Partitioning::Single,
        }),
        group_exprs: Vec::new(),
        aggr_exprs: vec![count_star()],
        default_groups: Vec::new(),
        default_key_positions: Vec::new(),
        schema: agg_schema.clone(),
        mode: HashAggMode::Final,
    };

    let mut cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs,
        });
    cfg.dynamic_work_lease_threshold = 100;

    let coord = Coordinator::default();
    let (batches, _) = coord.execute_plan(&plan, &cfg, &cat).unwrap();
    assert_eq!(
        collect_sorted_rows(&agg_schema, &batches),
        vec![vec![ScalarValue::Int64(1_200)]],
        "stripe scan count mismatch"
    );
    assert_eq!(
        mode_b_calls.load(Ordering::Relaxed),
        0,
        "coordinator must skip Mode B plan_morsels_for_drivers when Mode A already listed <= threshold stripes"
    );

    // Tighter threshold where Bloom-pruned sub-stripe splitting (`min(6, 7) + 8 = 14 > 10`) can
    // exceed `threshold` MUST still allow Mode B to inspect morsels.
    let mut cfg_tight_threshold = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: vec![w1.addr(), w2.addr()],
        });
    cfg_tight_threshold.dynamic_work_lease_threshold = 10;
    let (tight_batches, _) = coord
        .execute_plan(&plan, &cfg_tight_threshold, &cat)
        .unwrap();
    assert_eq!(
        collect_sorted_rows(&agg_schema, &tight_batches),
        vec![vec![ScalarValue::Int64(1_200)]],
        "stripe scan count mismatch under tight work-lease threshold"
    );
    assert!(
        mode_b_calls.load(Ordering::Relaxed) >= 1,
        "coordinator must allow Mode B when sub-stripe split bound exceeds threshold"
    );

    // Local multi-file Parquet (`4` files <= threshold `8`, each with 4 row groups -> 16 morsels
    // > threshold `8`) must NOT early-return in Mode A so Mode B row-group leasing stays active.
    let mut pq_paths = Vec::new();
    for file_idx in 0..4i64 {
        let mut file_batches = Vec::new();
        for rg in 0..4i64 {
            let base = (file_idx * 4 + rg) * 64;
            let rg_rows: Vec<Vec<ScalarValue>> = (0..64i64)
                .map(|j| vec![ScalarValue::Int64(base + j), ScalarValue::Int64(1)])
                .collect();
            file_batches.push(batch_from_rows(&schema, &rg_rows));
        }
        let p = dir.path().join(format!("multi_rg_{file_idx}.parquet"));
        goose_io::write_parquet_file(&p, &schema, &file_batches, 64).unwrap();
        pq_paths.push(p);
    }
    let pq_mode_b_calls = Arc::new(AtomicUsize::new(0));
    let pq_wrapped: Arc<dyn TableSource> = Arc::new(CountingStripeTable {
        inner: Arc::new(goose_io::ParquetTableSource::open("pq_multi", pq_paths).unwrap()),
        mode_b_calls: Arc::clone(&pq_mode_b_calls),
    });
    cat.insert("pq_multi".into(), pq_wrapped);
    let pq_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::HashAgg {
                grouping_plan: Default::default(),
                input: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("pq_multi", schema),
                }),
                group_exprs: Vec::new(),
                aggr_exprs: vec![count_star()],
                default_groups: Vec::new(),
                default_key_positions: Vec::new(),
                schema: agg_schema.clone(),
                mode: HashAggMode::Partial,
            }),
            partitioning: Partitioning::Single,
        }),
        group_exprs: Vec::new(),
        aggr_exprs: vec![count_star()],
        default_groups: Vec::new(),
        default_key_positions: Vec::new(),
        schema: agg_schema.clone(),
        mode: HashAggMode::Final,
    };
    let mut cfg_pq = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(64)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: vec![w1.addr(), w2.addr()],
        });
    cfg_pq.dynamic_work_lease_threshold = 8;
    let (pq_batches, _) = coord.execute_plan(&pq_plan, &cfg_pq, &cat).unwrap();
    assert_eq!(
        collect_sorted_rows(&agg_schema, &pq_batches),
        vec![vec![ScalarValue::Int64(1_024)]],
        "local multi-file Parquet count mismatch"
    );
    assert!(
        pq_mode_b_calls.load(Ordering::Relaxed) >= 1,
        "local multi-file Parquet (<= threshold files, > threshold row groups) must still enter Mode B"
    );

    w1.stop();
    w2.stop();
}
