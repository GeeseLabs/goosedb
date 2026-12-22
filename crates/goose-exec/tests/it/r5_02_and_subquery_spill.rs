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

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;
use goose_dataframe::SessionOptions;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::ExecutionProfileNode;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::config::StageSplitPolicy;
use goose_exec::config::WorkLeaseSpec;
use goose_exec::config::WorkLeaseUnitKind;
use goose_exec::distributed::work_lease::LeaseConfig;
use goose_exec::distributed::work_lease::WorkLeaseQueue;
use goose_exec::distributed::work_lease::WorkLeaseServer;
use goose_exec::engine::execute_physical_plan;
use goose_exec::planner::BuildSide;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_vector::CustomMorsel;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;

use crate::common::make_batch;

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
    rows.sort_by(|a, b| {
        for (x, y) in a.iter().zip(b.iter()) {
            let ord = format!("{x:?}").cmp(&format!("{y:?}"));
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        std::cmp::Ordering::Equal
    });
    rows
}

fn has_grace_spill_node(node: &goose_exec::metrics::ExecutionProfileNode) -> bool {
    node.operator.contains("grace-spill") || node.children.iter().any(has_grace_spill_node)
}

fn total_spilled_bytes(node: &goose_exec::metrics::ExecutionProfileNode) -> u64 {
    node.metrics.spilled_bytes + node.children.iter().map(total_spilled_bytes).sum::<u64>()
}

#[test]
fn r5_02_multi_subdivision_parquet_rf_vs_no_rf_work_lease_parity() {
    // Write a single Parquet file with 1 large Row Group (16,384 rows) that subdivides into
    // >= 4 morsels under `morsel_size = 1024`, `target_drivers = 4`.
    let dir = tempfile::tempdir().unwrap();
    let probe_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("pad", DataType::Utf8, false),
    ]);
    let probe_rows_rg0: Vec<Vec<ScalarValue>> = (0..16_384i64)
        .map(|i| {
            vec![
                ScalarValue::Int64(i),
                ScalarValue::Int64(i),
                ScalarValue::Utf8(format!("row_{i:05}")),
            ]
        })
        .collect();
    let probe_rows_rg1: Vec<Vec<ScalarValue>> = (100_000..116_384i64)
        .map(|i| {
            vec![
                ScalarValue::Int64(i),
                ScalarValue::Int64(i),
                ScalarValue::Utf8(format!("row_{i:06}")),
            ]
        })
        .collect();
    let probe_batch_rg0 = batch_from_rows(&probe_schema, &probe_rows_rg0);
    let probe_batch_rg1 = batch_from_rows(&probe_schema, &probe_rows_rg1);
    let pq_path = dir.path().join("multi_subdivision_rg.parquet");
    goose_io::write_parquet_file(
        &pq_path,
        &probe_schema,
        &[probe_batch_rg0, probe_batch_rg1],
        16_384,
    )
    .unwrap();

    let pq_src = Arc::new(goose_io::ParquetTableSource::open("fact", vec![pq_path]).unwrap());
    let morsel_size = 1024;
    let target_drivers = 4;
    let (shared_inv, _) = pq_src
        .plan_morsels_for_drivers(None, &[], &[], morsel_size, target_drivers)
        .unwrap();
    // Confirm RG0 is subdivided into >= 4 lease slots sharing the exact same storage group key.
    let rg0_key = shared_inv[0].locality_key().expect("parquet locality key");
    let rg0_slots: Vec<usize> = shared_inv
        .iter()
        .enumerate()
        .filter(|(_, m)| {
            m.locality_key() == Some(rg0_key)
                && matches!(m, IoMorsel::Custom(c) if c.locality_sub_id() == 0)
        })
        .map(|(i, _)| i)
        .collect();
    assert!(
        rg0_slots.len() >= 4,
        "expected >= 4 subdivisions in Parquet RG0, got {} (total={})",
        rg0_slots.len(),
        shared_inv.len()
    );
    let total_units = shared_inv.len() as u32;

    // Build side has 20,000 rows filtered to `bk < 4000` (selectivity 0.20 < RF_MAX_SELECTIVITY),
    // ensuring the Inner join emits a real local RuntimeFilter onto `fact` that prunes RG1 while
    // RG0's subdivisions are split across the RF worker and the non-RF peer.
    let build_schema = Schema::new(vec![
        Field::new("bk", DataType::Int64, false),
        Field::new("bv", DataType::Int64, false),
    ]);
    let build_rows: Vec<Vec<ScalarValue>> = (0..20_000i64)
        .map(|k| vec![ScalarValue::Int64(k), ScalarValue::Int64(k * 3)])
        .collect();
    let build_src = Arc::new(MemoryTableSource::new(
        "dim",
        build_schema.clone(),
        vec![batch_from_rows(&build_schema, &build_rows)],
    ));

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert("fact".to_owned(), pq_src);
    catalog.insert("dim".to_owned(), build_src);

    let filtered_dim = || {
        Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("dim", build_schema.clone()),
            }),
            predicate: Expr::BinaryExpr {
                left: Box::new(col("bk")),
                op: BinaryOp::Lt,
                right: Box::new(Expr::Literal(ScalarValue::Int64(4_000))),
                data_type: DataType::Boolean,
            },
        })
    };

    let join_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("pad", DataType::Utf8, false),
        Field::new("bk", DataType::Int64, false),
        Field::new("bv", DataType::Int64, false),
    ]);
    let left_join_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("pad", DataType::Utf8, false),
        Field::new("bk", DataType::Int64, true),
        Field::new("bv", DataType::Int64, true),
    ]);
    let plan_rf = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("fact", probe_schema.clone()),
        }),
        right: filtered_dim(),
        on: vec![(col("k"), col("bk"))],
        null_equals_null: vec![],
        join_type: JoinType::Inner,
        filter: None,
        build_side: BuildSide::Right,
        output_projection: None,
        schema: join_schema,
    };
    // A Left join never emits a probe-side local RuntimeFilter; filtering `bk IS NOT NULL` yields
    // the exact same result as the Inner join while simulating a peer worker whose RF was skipped.
    let plan_no_rf = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("fact", probe_schema),
            }),
            right: filtered_dim(),
            on: vec![(col("k"), col("bk"))],
            null_equals_null: vec![],
            join_type: JoinType::Left,
            filter: None,
            build_side: BuildSide::Right,
            output_projection: None,
            schema: left_join_schema,
        }),
        predicate: Expr::IsNotNull(Box::new(col("bk"))),
    };

    let server = WorkLeaseServer::start("127.0.0.1:0", None).unwrap();
    let expected_ids: Vec<i64> = (0..4_000i64).collect();

    // Test both lease-slot permutations across 2 workers where one applies a local RuntimeFilter
    // and the other skips local RuntimeFilter (simulating a spilled join build):
    // - `rf_owns_slot_zero = true`: RF worker claims slot 0 + even slots; before R5-02 fix, slot 0
    //   swallowed all subdivisions causing duplicate rows with the non-RF worker.
    // - `rf_owns_slot_zero = false`: non-RF worker claims slot 0 + even slots; before R5-02 fix, RF
    //   worker's odd slots were empty causing dropped/missing rows.
    for (stage_id, rf_owns_slot_zero) in [(1u64, true), (2u64, false)] {
        let even_slots: Vec<u32> = (0..total_units).filter(|u| u % 2 == 0).collect();
        let odd_slots: Vec<u32> = (0..total_units).filter(|u| u % 2 == 1).collect();
        let (rf_initial, no_rf_initial) = if rf_owns_slot_zero {
            (even_slots, odd_slots)
        } else {
            (odd_slots, even_slots)
        };
        // Register an exhausted queue so the two workers execute their disjoint initial leases
        // deterministically without stealing.
        let queue = WorkLeaseQueue::new(Vec::<(usize, u32)>::new(), 2, LeaseConfig::default());
        server.registry().register(100, stage_id, queue);

        let cfg = ExecutionConfig::default()
            .with_num_drivers(target_drivers)
            .with_morsel_size(morsel_size);

        let make_policy = |initial_units: Vec<u32>| StageSplitPolicy {
            worker_ring: Arc::from([0u64, 1u64]),
            replay_off_owner: false,
            all_loopback: true,
            base_morsel_size: morsel_size,
            target_morsel_bytes: 0,
            target_drivers,
            work_lease: Some(WorkLeaseSpec {
                server_addr: server.addr().to_owned(),
                job_id: 100,
                stage_id,
                unit_kind: WorkLeaseUnitKind::Morsels,
                total_units,
                initial_units,
                is_static: false,
            }),
            extended_scan_blooms: Vec::new(),
            result_page_inline_threshold_bytes: None,
        };

        let mut ctx_rf = ExecutionContext::local(&cfg, &catalog);
        ctx_rf.worker_shard = Some((0, 2));
        ctx_rf.stage_split_policy = Some(make_policy(rf_initial));

        let mut ctx_no_rf = ExecutionContext::local(&cfg, &catalog);
        ctx_no_rf.worker_shard = Some((1, 2));
        ctx_no_rf.stage_split_policy = Some(make_policy(no_rf_initial));

        let (batches_rf, _) = execute_physical_plan(&plan_rf, &ctx_rf).unwrap();
        let (batches_no_rf, _) = execute_physical_plan(&plan_no_rf, &ctx_no_rf).unwrap();

        let mut combined_ids: Vec<i64> = Vec::new();
        for batch in batches_rf.into_iter().chain(batches_no_rf) {
            let dense = batch.compact();
            for r in 0..dense.num_rows {
                let ScalarValue::Int64(id) = dense.column(0).get_scalar(r) else {
                    unreachable!();
                };
                combined_ids.push(id);
            }
        }
        combined_ids.sort_unstable();
        assert_eq!(
            combined_ids, expected_ids,
            "multi-subdivision Parquet RF/non-RF work lease mismatch (rf_owns_slot_zero={rf_owns_slot_zero})"
        );
    }
}

#[derive(Debug)]
struct RangeSubdivisionMorsel {
    file: String,
    rg_id: u64,
    start: usize,
    len: usize,
    batch: RowVector,
    read_counter: Arc<AtomicUsize>,
}

impl CustomMorsel for RangeSubdivisionMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn estimated_rows(&self) -> usize {
        self.len
    }

    fn locality_key(&self) -> Option<&str> {
        Some(&self.file)
    }

    fn locality_sub_id(&self) -> u64 {
        self.rg_id
    }

    fn locality_offset(&self) -> u64 {
        self.start as u64
    }
}

/// Synthetic storage source with 2 subdivided row groups (`rg0`: keys `0..1024`, `rg1`: keys
/// `10000..11024`):
/// - Without local RF: both `rg0` and `rg1` emit 4 subdivisions of 256 rows each (8 total leases).
/// - With local RF: `rg1` is completely pruned (0 morsels), while `rg0` changes subdivision
///   boundaries to 2 shifted spans (`[0..600)` and `[600..1024)`).
struct ShiftedSubdivisionSource {
    schema: Schema,
    rg0_batch: RowVector,
    rg1_batch: RowVector,
    rg1_reads: Arc<AtomicUsize>,
}

impl TableSource for ShiftedSubdivisionSource {
    fn name(&self) -> &str {
        "shifted_fact"
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(64 * 1024)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        batch_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_morsels_for_drivers(projection, filters, &[], batch_size, 1)
    }

    fn plan_morsels_for_drivers(
        &self,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        _morsel_size: usize,
        _target_drivers: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let mut morsels = Vec::new();
        if runtime_filters.is_empty() {
            for (rg_id, batch) in [(0u64, &self.rg0_batch), (1u64, &self.rg1_batch)] {
                for start in (0..1024usize).step_by(256) {
                    morsels.push(IoMorsel::Custom(Arc::new(RangeSubdivisionMorsel {
                        file: "shifted.parquet".to_owned(),
                        rg_id,
                        start,
                        len: 256,
                        batch: batch.slice(start, 256).into_compact(),
                        read_counter: Arc::clone(&self.rg1_reads),
                    })));
                }
            }
        } else {
            // Local RF prunes `rg1` completely AND alters `rg0` subdivision spans to `[0..600)`
            // and `[600..1024)` (different count & boundaries from the 4x256 shared inventory).
            for (start, len) in [(0usize, 600usize), (600usize, 424usize)] {
                morsels.push(IoMorsel::Custom(Arc::new(RangeSubdivisionMorsel {
                    file: "shifted.parquet".to_owned(),
                    rg_id: 0,
                    start,
                    len,
                    batch: self.rg0_batch.slice(start, len).into_compact(),
                    read_counter: Arc::clone(&self.rg1_reads),
                })));
            }
        }
        Ok((morsels, ScanPlanStats::default()))
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        _batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let IoMorsel::Custom(c) = morsel else {
            unreachable!();
        };
        let m = c
            .as_any()
            .downcast_ref::<RangeSubdivisionMorsel>()
            .expect("RangeSubdivisionMorsel");
        if m.rg_id == 1 {
            m.read_counter.fetch_add(1, Ordering::AcqRel);
        }
        Ok(vec![m.batch.clone()])
    }
}

#[test]
fn r5_02_shifted_subdivision_boundaries_fallback_preserves_rg_pruning_and_exact_parity() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
    ]);
    let rg0_rows: Vec<Vec<ScalarValue>> = (0..1024i64)
        .map(|i| vec![ScalarValue::Int64(i), ScalarValue::Int64(i)])
        .collect();
    let rg1_rows: Vec<Vec<ScalarValue>> = (10_000..11_024i64)
        .map(|i| vec![ScalarValue::Int64(i), ScalarValue::Int64(i)])
        .collect();
    let rg1_reads = Arc::new(AtomicUsize::new(0));
    let fact_src = Arc::new(ShiftedSubdivisionSource {
        schema: schema.clone(),
        rg0_batch: batch_from_rows(&schema, &rg0_rows),
        rg1_batch: batch_from_rows(&schema, &rg1_rows),
        rg1_reads: Arc::clone(&rg1_reads),
    });

    let build_schema = Schema::new(vec![Field::new("bk", DataType::Int64, false)]);
    // 4,000 rows filtered to `200 <= bk < 800` (selectivity 0.15 < RF_MAX_SELECTIVITY) so the
    // Inner join reliably emits a local RuntimeFilter onto `shifted_fact`.
    let build_rows: Vec<Vec<ScalarValue>> =
        (0..4_000i64).map(|k| vec![ScalarValue::Int64(k)]).collect();
    let build_src = Arc::new(MemoryTableSource::new(
        "dim",
        build_schema.clone(),
        vec![batch_from_rows(&build_schema, &build_rows)],
    ));

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert("shifted_fact".to_owned(), fact_src);
    catalog.insert("dim".to_owned(), build_src);

    let filtered_dim = || {
        Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("dim", build_schema.clone()),
            }),
            predicate: Expr::BinaryExpr {
                left: Box::new(Expr::BinaryExpr {
                    left: Box::new(col("bk")),
                    op: BinaryOp::GtEq,
                    right: Box::new(Expr::Literal(ScalarValue::Int64(200))),
                    data_type: DataType::Boolean,
                }),
                op: BinaryOp::And,
                right: Box::new(Expr::BinaryExpr {
                    left: Box::new(col("bk")),
                    op: BinaryOp::Lt,
                    right: Box::new(Expr::Literal(ScalarValue::Int64(800))),
                    data_type: DataType::Boolean,
                }),
                data_type: DataType::Boolean,
            },
        })
    };

    let join_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("bk", DataType::Int64, false),
    ]);
    let left_join_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("bk", DataType::Int64, true),
    ]);
    let plan_rf = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("shifted_fact", schema.clone()),
        }),
        right: filtered_dim(),
        on: vec![(col("k"), col("bk"))],
        null_equals_null: vec![],
        join_type: JoinType::Inner,
        filter: None,
        build_side: BuildSide::Right,
        output_projection: None,
        schema: join_schema,
    };
    let plan_no_rf = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("shifted_fact", schema),
            }),
            right: filtered_dim(),
            on: vec![(col("k"), col("bk"))],
            null_equals_null: vec![],
            join_type: JoinType::Left,
            filter: None,
            build_side: BuildSide::Right,
            output_projection: None,
            schema: left_join_schema,
        }),
        predicate: Expr::IsNotNull(Box::new(col("bk"))),
    };

    let server = WorkLeaseServer::start("127.0.0.1:0", None).unwrap();
    let expected_ids: Vec<i64> = (200..800i64).collect();

    for (stage_id, rf_initial, no_rf_initial) in [
        (10u64, vec![0, 2, 4, 5, 6, 7], vec![1, 3]),
        (11u64, vec![1, 3, 4, 5, 6, 7], vec![0, 2]),
    ] {
        rg1_reads.store(0, Ordering::Release);
        let queue = WorkLeaseQueue::new(Vec::<(usize, u32)>::new(), 2, LeaseConfig::default());
        server.registry().register(200, stage_id, queue);

        let cfg = ExecutionConfig::default()
            .with_num_drivers(2)
            .with_morsel_size(256);

        let make_policy = |initial_units: Vec<u32>| StageSplitPolicy {
            worker_ring: Arc::from([0u64, 1u64]),
            replay_off_owner: false,
            all_loopback: true,
            base_morsel_size: 256,
            target_morsel_bytes: 0,
            target_drivers: 2,
            work_lease: Some(WorkLeaseSpec {
                server_addr: server.addr().to_owned(),
                job_id: 200,
                stage_id,
                unit_kind: WorkLeaseUnitKind::Morsels,
                total_units: 8,
                initial_units,
                is_static: false,
            }),
            extended_scan_blooms: Vec::new(),
            result_page_inline_threshold_bytes: None,
        };

        let mut ctx_rf = ExecutionContext::local(&cfg, &catalog);
        ctx_rf.worker_shard = Some((0, 2));
        ctx_rf.stage_split_policy = Some(make_policy(rf_initial));

        let mut ctx_no_rf = ExecutionContext::local(&cfg, &catalog);
        ctx_no_rf.worker_shard = Some((1, 2));
        ctx_no_rf.stage_split_policy = Some(make_policy(no_rf_initial));

        let (b_rf, _) = execute_physical_plan(&plan_rf, &ctx_rf).unwrap();
        let (b_no_rf, _) = execute_physical_plan(&plan_no_rf, &ctx_no_rf).unwrap();

        // RF worker owned all 4 leases of `rg1` (slots 4..8) and must have pruned them (0 reads).
        assert_eq!(
            rg1_reads.load(Ordering::Acquire),
            0,
            "RF-pruned subdivided row group must not be read"
        );

        let mut combined_ids: Vec<i64> = Vec::new();
        for batch in b_rf.into_iter().chain(b_no_rf) {
            let dense = batch.compact();
            for r in 0..dense.num_rows {
                let ScalarValue::Int64(id) = dense.column(0).get_scalar(r) else {
                    unreachable!();
                };
                combined_ids.push(id);
            }
        }
        combined_ids.sort_unstable();
        assert_eq!(combined_ids, expected_ids);
    }
}

#[test]
fn subquery_join_grace_spill_all_modes_tight_memory_parity() {
    let dir = tempfile::tempdir().unwrap();
    let spill_rt: Arc<dyn goose_vector::SpillRuntime> =
        Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));

    let left_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_id(ColumnId(1)),
        Field::new("d", DataType::Int64, true).with_id(ColumnId(2)),
        Field::new("k", DataType::Int64, true).with_id(ColumnId(3)),
        Field::new("v", DataType::Int64, false).with_id(ColumnId(4)),
    ]);
    let right_schema = Schema::new(vec![
        Field::new("rd", DataType::Int64, true).with_id(ColumnId(5)),
        Field::new("rk", DataType::Int64, true).with_id(ColumnId(6)),
        Field::new("rv", DataType::Int64, false).with_id(ColumnId(7)),
        Field::new("payload", DataType::Utf8, true).with_id(ColumnId(8)),
    ]);

    // 1,200 probe rows covering matched, unmatched, NULL keys, and multiple correlation domains.
    let probe_rows: Vec<Vec<ScalarValue>> = (0..1200i64)
        .map(|i| {
            let d = match i % 5 {
                0 => ScalarValue::Int64(1),   // domain 1: has NULL rk on build
                1 => ScalarValue::Int64(2),   // domain 2: no NULL rk on build
                2 => ScalarValue::Int64(999), // domain 999: empty on build
                3 => ScalarValue::Null(DataType::Int64),
                _ => ScalarValue::Int64(3 + (i % 40)),
            };
            let k = if i % 11 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(i % 250)
            };
            vec![ScalarValue::Int64(i), d, k, ScalarValue::Int64(i % 100)]
        })
        .collect();
    let probe_batches: Vec<RowVector> = probe_rows
        .chunks(256)
        .map(|c| batch_from_rows(&left_schema, c))
        .collect();

    // 6,000 wide build rows (~600 KiB uncompressed) so a 160 KiB pool forces Grace spill.
    let build_rows_with_null: Vec<Vec<ScalarValue>> = (0..6000i64)
        .map(|i| {
            let rd = match i % 4 {
                0 => ScalarValue::Int64(1),
                1 => ScalarValue::Int64(2),
                2 => ScalarValue::Int64(3 + (i % 40)),
                _ => ScalarValue::Int64(200 + (i % 500)),
            };
            let rk = if i == 0 || (i % 4 == 0 && i == 40) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((i % 150) * 2) // even keys 0..298 -> partial match
            };
            vec![
                rd,
                rk,
                ScalarValue::Int64(50 + (i % 80)),
                ScalarValue::Utf8(format!("payload_{i:06}_{:048}", i)),
            ]
        })
        .collect();
    let build_rows_no_null: Vec<Vec<ScalarValue>> = build_rows_with_null
        .iter()
        .enumerate()
        .map(|(idx, r)| {
            let mut row = r.clone();
            if matches!(row[1], ScalarValue::Null(_)) {
                row[1] = ScalarValue::Int64(10_000 + idx as i64);
            }
            row
        })
        .collect();

    // Unique-domain build side for valid correlated Single (at most 1 row per rd).
    let single_valid_rows: Vec<Vec<ScalarValue>> = (0..4000i64)
        .map(|i| {
            vec![
                ScalarValue::Int64(i + 1), // covers domains 1, 2, 3..42; skips 999
                ScalarValue::Int64(i),
                ScalarValue::Int64(i),
                ScalarValue::Utf8(format!("scalar_val_{i:06}_{:048}", i)),
            ]
        })
        .collect();

    // Duplicate-domain build side for correlated Single cardinality error.
    let mut single_dup_rows = single_valid_rows.clone();
    single_dup_rows.push(vec![
        ScalarValue::Int64(2),
        ScalarValue::Int64(9999),
        ScalarValue::Int64(9999),
        ScalarValue::Utf8(format!("duplicate_domain_2_{:048}", 2)),
    ]);

    let make_mem =
        |name: &str, schema: &Schema, rows: &[Vec<ScalarValue>]| -> Arc<dyn TableSource> {
            let batches: Vec<RowVector> = rows
                .chunks(256)
                .map(|c| batch_from_rows(schema, c))
                .collect();
            Arc::new(MemoryTableSource::new(name, schema.clone(), batches))
        };

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "l".to_owned(),
        Arc::new(MemoryTableSource::new(
            "l",
            left_schema.clone(),
            probe_batches,
        )),
    );
    catalog.insert(
        "r_null".to_owned(),
        make_mem("r_null", &right_schema, &build_rows_with_null),
    );
    catalog.insert(
        "r_nonull".to_owned(),
        make_mem("r_nonull", &right_schema, &build_rows_no_null),
    );
    catalog.insert(
        "r_single".to_owned(),
        make_mem("r_single", &right_schema, &single_valid_rows),
    );
    catalog.insert(
        "r_single_dup".to_owned(),
        make_mem("r_single_dup", &right_schema, &single_dup_rows),
    );

    let mark_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("d", DataType::Int64, true),
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
        Field::new("__mark", DataType::Boolean, true),
    ]);
    let single_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("d", DataType::Int64, true),
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
        Field::new("__scalar", DataType::Utf8, true),
    ]);

    let make_join = |right_tbl: &str,
                     right_proj: Option<Vec<usize>>,
                     join_type: JoinType,
                     on: Vec<(Expr, Expr)>,
                     filter: Option<Expr>,
                     out_schema: Schema| {
        let mut r_spec = TableScanSpec::new(right_tbl, right_schema.clone());
        r_spec.projection = right_proj;
        PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("l", left_schema.clone()),
            }),
            right: Box::new(PhysicalPlan::Scan { spec: r_spec }),
            on,
            null_equals_null: vec![],
            join_type,
            filter,
            build_side: BuildSide::Right,
            output_projection: None,
            schema: out_schema,
        }
    };

    let cases: Vec<(&str, PhysicalPlan, Schema)> = vec![
        (
            "uncorrelated_mark_in_with_null",
            make_join(
                "r_null",
                None,
                JoinType::LeftMarkIn,
                vec![(col("k"), col("rk"))],
                None,
                mark_schema.clone(),
            ),
            mark_schema.clone(),
        ),
        (
            "uncorrelated_mark_in_no_null",
            make_join(
                "r_nonull",
                None,
                JoinType::LeftMarkIn,
                vec![(col("k"), col("rk"))],
                None,
                mark_schema.clone(),
            ),
            mark_schema.clone(),
        ),
        (
            "correlated_mark_in_with_null_and_empty_domain",
            make_join(
                "r_null",
                None,
                JoinType::LeftMarkIn,
                vec![(col("d"), col("rd")), (col("k"), col("rk"))],
                None,
                mark_schema.clone(),
            ),
            mark_schema.clone(),
        ),
        (
            "correlated_exists_left_mark_with_residual",
            make_join(
                "r_null",
                None,
                JoinType::LeftMark,
                vec![(col("d"), col("rd"))],
                Some(Expr::BinaryExpr {
                    left: Box::new(goose_ir::col_with_id(
                        ColumnId(4),
                        None,
                        "v",
                        DataType::Int64,
                    )),
                    op: BinaryOp::Lt,
                    right: Box::new(goose_ir::col_with_id(
                        ColumnId(7),
                        None,
                        "rv",
                        DataType::Int64,
                    )),
                    data_type: DataType::Boolean,
                }),
                mark_schema.clone(),
            ),
            mark_schema.clone(),
        ),
        (
            "correlated_single_valid",
            make_join(
                "r_single",
                Some(vec![3, 0]), // payload first (scalar column 0), rd second
                JoinType::Single,
                vec![(col("d"), col("rd"))],
                None,
                single_schema.clone(),
            ),
            single_schema.clone(),
        ),
    ];

    let cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(256);

    for (label, plan, out_schema) in cases {
        let oracle_ctx = ExecutionContext::local(&cfg, &catalog);
        let (expected_batches, _) = execute_physical_plan(&plan, &oracle_ctx).unwrap();
        let expected = collect_sorted_rows(&out_schema, &expected_batches);

        let tight_pool = MemoryPool::new(256 * 1024);
        let spill_ctx = ExecutionContext::local(&cfg, &catalog)
            .with_memory_pool(Arc::clone(&tight_pool))
            .with_spill_runtime(Arc::clone(&spill_rt));
        let (actual_batches, profile) = execute_physical_plan(&plan, &spill_ctx).unwrap();
        let root = profile.root.as_ref().expect("root profile");
        assert!(
            has_grace_spill_node(root),
            "{label}: expected grace-spill fallback, got profile: {root:?}"
        );
        assert!(
            total_spilled_bytes(root) > 0,
            "{label}: expected non-zero spilled bytes"
        );
        let actual = collect_sorted_rows(&out_schema, &actual_batches);
        assert_eq!(actual, expected, "{label}: spilled output mismatch");
        drop(actual_batches);
        assert_eq!(
            tight_pool.reserved_bytes(),
            0,
            "{label}: memory reservation leaked"
        );
    }

    // Correlated Single with duplicate match under tight memory must raise `InvalidSql` and
    // release all reservations.
    let dup_plan = make_join(
        "r_single_dup",
        Some(vec![3, 0]),
        JoinType::Single,
        vec![(col("d"), col("rd"))],
        None,
        single_schema,
    );
    let tight_pool = MemoryPool::new(256 * 1024);
    let spill_ctx = ExecutionContext::local(&cfg, &catalog)
        .with_memory_pool(Arc::clone(&tight_pool))
        .with_spill_runtime(Arc::clone(&spill_rt));
    let err = execute_physical_plan(&dup_plan, &spill_ctx).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql);
    assert!(
        err.message.contains("more than one row"),
        "unexpected Single error: {}",
        err.message
    );
    assert_eq!(tight_pool.reserved_bytes(), 0);
}

#[test]
fn subquery_join_grace_spill_end_to_end_sql_tight_memory() {
    let db_dir = tempfile::tempdir().unwrap();
    let scratch_dir = tempfile::tempdir().unwrap();
    let db = Database::open(
        db_dir.path().to_str().unwrap(),
        DatabaseOptions::default()
            .with_num_threads(2)
            .with_scratch_dir(scratch_dir.path()),
    )
    .unwrap();

    let setup_sql = [
        "CREATE TABLE l AS SELECT i AS id, (i % 5) AS d, CASE WHEN i % 10 = 0 THEN NULL ELSE (i % 200) END AS k, (i % 50) AS v FROM range(400) AS t(i)",
        "CREATE TABLE r_null AS SELECT (i % 4) AS d, CASE WHEN i = 0 THEN NULL ELSE ((i % 120) * 2) END AS k, (25 + (i % 60)) AS v, repeat('x', 80) || CAST(i AS VARCHAR) AS payload FROM range(30000) AS t(i)",
        "CREATE TABLE r_nonull AS SELECT (i % 4) AS d, ((i % 120) * 2) AS k, (25 + (i % 60)) AS v, repeat('y', 80) || CAST(i AS VARCHAR) AS payload FROM range(30000) AS t(i)",
        "CREATE TABLE r_single AS SELECT (i + 1) AS d, repeat('s', 80) || CAST(i AS VARCHAR) AS payload FROM range(6000) AS t(i)",
        "CREATE TABLE r_single_dup AS SELECT d, payload FROM r_single UNION ALL SELECT 2 AS d, repeat('d', 80) AS payload",
    ];
    for sql in setup_sql {
        db.query(sql, &[]).unwrap().collect_with_profile().unwrap();
    }

    let oracle_sess = db.session(SessionOptions::default()).unwrap();
    let tight_sess = db
        .session(SessionOptions::default().with_memory_limit_bytes(256 * 1024))
        .unwrap();

    let collect_sql = |sess: &goose_dataframe::Session, sql: &str| {
        let (batches, profile) = sess
            .query(sql, &[])
            .unwrap()
            .collect_with_profile()
            .unwrap_or_else(|e| panic!("SQL failed ({sql}): {e}"));
        let mut rows = Vec::new();
        for batch in &batches {
            let dense = batch.compact();
            for r in 0..dense.num_rows {
                rows.push(
                    dense
                        .columns
                        .iter()
                        .map(|c| c.get_scalar(r))
                        .collect::<Vec<_>>(),
                );
            }
        }
        rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        (rows, profile)
    };

    let queries = [
        "SELECT id, k IN (SELECT k FROM r_null) AS m FROM l",
        "SELECT id, k NOT IN (SELECT k FROM r_null) AS m FROM l",
        "SELECT id, k NOT IN (SELECT k FROM r_nonull) AS m FROM l",
        "SELECT id FROM l WHERE k NOT IN (SELECT k FROM r_null)",
        "SELECT id FROM l WHERE k NOT IN (SELECT k FROM r_nonull)",
        "SELECT id, EXISTS (SELECT 1 FROM r_null r WHERE r.d = l.d AND r.v > l.v) AS m FROM l",
        "SELECT id, (SELECT r.payload FROM r_single r WHERE r.d = l.d) AS p FROM l",
    ];
    for sql in queries {
        let (expected, _) = collect_sql(&oracle_sess, sql);
        let (actual, tight_profile) = collect_sql(&tight_sess, sql);
        assert_eq!(
            actual, expected,
            "SQL parity mismatch under tight memory: {sql}"
        );
        let root = tight_profile.root.as_ref().expect("SQL root profile");
        assert!(
            total_spilled_bytes(root) > 0,
            "expected tight-memory SQL query to spill: {sql} (profile={root:?})"
        );
    }

    // Correlated scalar subquery with duplicate match must fail cleanly with InvalidSql.
    let dup_sql = "SELECT id, (SELECT r.payload FROM r_single_dup r WHERE r.d = l.d) AS p FROM l";
    let dup_res = tight_sess
        .query(dup_sql, &[])
        .and_then(|s| s.collect_with_profile());
    assert!(
        dup_res.is_err(),
        "duplicate correlated scalar subquery must error under tight memory"
    );
}

fn has_profile_operator_containing(node: &ExecutionProfileNode, needle: &str) -> bool {
    node.operator.contains(needle)
        || node
            .children
            .iter()
            .any(|c| has_profile_operator_containing(c, needle))
}

fn find_profile_node_containing<'a>(
    node: &'a ExecutionProfileNode,
    needle: &str,
) -> Option<&'a ExecutionProfileNode> {
    if node.operator.contains(needle) {
        return Some(node);
    }
    node.children
        .iter()
        .find_map(|c| find_profile_node_containing(c, needle))
}

/// Source supporting unprojected exact runtime filters (`BuiltJoin::ElidedExactRf`) whose
/// `rg0` shifts subdivision boundaries under a local exact RF while `rg1` is fully pruned.
struct ElidedExactShiftedSource {
    schema: Schema,
    rg0_batch: RowVector,
    rg1_batch: RowVector,
    rg1_reads: Arc<AtomicUsize>,
}

impl TableSource for ElidedExactShiftedSource {
    fn name(&self) -> &str {
        "elided_shifted_fact"
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(64 * 1024)
    }

    fn supports_unprojected_filters(&self) -> bool {
        true
    }

    fn supports_exact_runtime_filter(&self, _rf: &RuntimeFilter) -> bool {
        true
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        batch_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_morsels_for_drivers(projection, filters, &[], batch_size, 1)
    }

    fn plan_morsels_for_drivers(
        &self,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        _morsel_size: usize,
        _target_drivers: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let project_slice = |batch: &RowVector, start: usize, len: usize| -> RowVector {
            let sliced = batch.slice(start, len).into_compact();
            match projection {
                Some(cols) => RowVector::new(
                    Arc::new(self.schema.project(cols).unwrap()),
                    cols.iter()
                        .map(|&idx| sliced.columns[idx].clone())
                        .collect(),
                )
                .unwrap(),
                None => sliced,
            }
        };
        let mut morsels = Vec::new();
        if runtime_filters.is_empty() {
            for (rg_id, batch) in [(0u64, &self.rg0_batch), (1u64, &self.rg1_batch)] {
                for start in (0..1024usize).step_by(256) {
                    morsels.push(IoMorsel::Custom(Arc::new(RangeSubdivisionMorsel {
                        file: "elided_shifted.parquet".to_owned(),
                        rg_id,
                        start,
                        len: 256,
                        batch: project_slice(batch, start, 256),
                        read_counter: Arc::clone(&self.rg1_reads),
                    })));
                }
            }
        } else {
            // Exact RF prunes `rg1` completely and shifts `rg0` boundaries to 2 spans so
            // `WorkLeaseUnitKind::Morsels` enters `replan_slots` and sets `needs_stream_rf = true`.
            for (start, len) in [(0usize, 600usize), (600usize, 424usize)] {
                morsels.push(IoMorsel::Custom(Arc::new(RangeSubdivisionMorsel {
                    file: "elided_shifted.parquet".to_owned(),
                    rg_id: 0,
                    start,
                    len,
                    batch: project_slice(&self.rg0_batch, start, len),
                    read_counter: Arc::clone(&self.rg1_reads),
                })));
            }
        }
        Ok((morsels, ScanPlanStats::default()))
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        _batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let IoMorsel::Custom(c) = morsel else {
            unreachable!();
        };
        let m = c
            .as_any()
            .downcast_ref::<RangeSubdivisionMorsel>()
            .expect("RangeSubdivisionMorsel");
        if m.rg_id == 1 {
            m.read_counter.fetch_add(1, Ordering::AcqRel);
        }
        Ok(vec![m.batch.clone()])
    }
}

#[test]
fn r5_02_elided_exact_rf_morsels_replan_slots_no_unmatched_leak() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
    ]);
    let rg0_rows: Vec<Vec<ScalarValue>> = (0..1024i64)
        .map(|i| vec![ScalarValue::Int64(i), ScalarValue::Int64(i)])
        .collect();
    let rg1_rows: Vec<Vec<ScalarValue>> = (10_000..11_024i64)
        .map(|i| vec![ScalarValue::Int64(i), ScalarValue::Int64(i)])
        .collect();
    let rg1_reads = Arc::new(AtomicUsize::new(0));
    let fact_src = Arc::new(ElidedExactShiftedSource {
        schema: schema.clone(),
        rg0_batch: batch_from_rows(&schema, &rg0_rows),
        rg1_batch: batch_from_rows(&schema, &rg1_rows),
        rg1_reads: Arc::clone(&rg1_reads),
    });

    let build_schema = Schema::new(vec![Field::new("bk", DataType::Int64, false)]);
    let build_rows: Vec<Vec<ScalarValue>> =
        (0..4_000i64).map(|k| vec![ScalarValue::Int64(k)]).collect();
    let build_src = Arc::new(MemoryTableSource::new(
        "dim",
        build_schema.clone(),
        vec![batch_from_rows(&build_schema, &build_rows)],
    ));

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert("elided_shifted_fact".to_owned(), fact_src);
    catalog.insert("dim".to_owned(), build_src);

    let filtered_dim = || {
        Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("dim", build_schema.clone()),
            }),
            predicate: Expr::BinaryExpr {
                left: Box::new(Expr::BinaryExpr {
                    left: Box::new(col("bk")),
                    op: BinaryOp::GtEq,
                    right: Box::new(Expr::Literal(ScalarValue::Int64(200))),
                    data_type: DataType::Boolean,
                }),
                op: BinaryOp::And,
                right: Box::new(Expr::BinaryExpr {
                    left: Box::new(col("bk")),
                    op: BinaryOp::Lt,
                    right: Box::new(Expr::Literal(ScalarValue::Int64(800))),
                    data_type: DataType::Boolean,
                }),
                data_type: DataType::Boolean,
            },
        })
    };

    // LeftSemi projecting ONLY `id` (dropping join key `k`): triggers `BuiltJoin::ElidedExactRf`.
    let out_schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let plan_elided = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("elided_shifted_fact", schema.clone()),
        }),
        right: filtered_dim(),
        on: vec![(col("k"), col("bk"))],
        null_equals_null: vec![],
        join_type: JoinType::LeftSemi,
        filter: None,
        build_side: BuildSide::Right,
        output_projection: Some((vec![0], vec![])),
        schema: out_schema.clone(),
    };

    // Non-RF peer uses Left + IsNotNull(bk) + Project(id) so it receives zero local RFs.
    let left_join_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("bk", DataType::Int64, true),
    ]);
    let plan_no_rf = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::HashJoin {
                left: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("elided_shifted_fact", schema),
                }),
                right: filtered_dim(),
                on: vec![(col("k"), col("bk"))],
                null_equals_null: vec![],
                join_type: JoinType::Left,
                filter: None,
                build_side: BuildSide::Right,
                output_projection: None,
                schema: left_join_schema,
            }),
            predicate: Expr::IsNotNull(Box::new(col("bk"))),
        }),
        exprs: vec![col("id")],
        schema: out_schema,
    };

    let server = WorkLeaseServer::start("127.0.0.1:0", None).unwrap();
    let expected_ids: Vec<i64> = (200..800i64).collect();

    for (stage_id, rf_initial, no_rf_initial) in [
        (30u64, vec![0, 2, 4, 5, 6, 7], vec![1, 3]),
        (31u64, vec![1, 3, 4, 5, 6, 7], vec![0, 2]),
    ] {
        rg1_reads.store(0, Ordering::Release);
        let queue = WorkLeaseQueue::new(Vec::<(usize, u32)>::new(), 2, LeaseConfig::default());
        server.registry().register(300, stage_id, queue);

        let cfg = ExecutionConfig::default()
            .with_num_drivers(2)
            .with_morsel_size(256);

        let make_policy = |initial_units: Vec<u32>| StageSplitPolicy {
            worker_ring: Arc::from([0u64, 1u64]),
            replay_off_owner: false,
            all_loopback: true,
            base_morsel_size: 256,
            target_morsel_bytes: 0,
            target_drivers: 2,
            work_lease: Some(WorkLeaseSpec {
                server_addr: server.addr().to_owned(),
                job_id: 300,
                stage_id,
                unit_kind: WorkLeaseUnitKind::Morsels,
                total_units: 8,
                initial_units,
                is_static: false,
            }),
            extended_scan_blooms: Vec::new(),
            result_page_inline_threshold_bytes: None,
        };

        let mut ctx_rf = ExecutionContext::local(&cfg, &catalog);
        ctx_rf.worker_shard = Some((0, 2));
        ctx_rf.stage_split_policy = Some(make_policy(rf_initial));

        let mut ctx_no_rf = ExecutionContext::local(&cfg, &catalog);
        ctx_no_rf.worker_shard = Some((1, 2));
        ctx_no_rf.stage_split_policy = Some(make_policy(no_rf_initial));

        let (b_rf, prof_rf) = execute_physical_plan(&plan_elided, &ctx_rf).unwrap();
        let (b_no_rf, _) = execute_physical_plan(&plan_no_rf, &ctx_no_rf).unwrap();

        let root_rf = prof_rf.root.as_ref().expect("RF worker profile");
        assert!(
            has_profile_operator_containing(root_rf, "elided-exact-rf"),
            "expected BuiltJoin::ElidedExactRf on RF worker, got profile: {root_rf:?}"
        );
        assert!(
            has_profile_operator_containing(root_rf, "RuntimeFilterExec"),
            "expected StreamStep::RuntimeFilter on replanned slots, got profile: {root_rf:?}"
        );
        assert_eq!(
            rg1_reads.load(Ordering::Acquire),
            0,
            "RF-pruned subdivided row group must not be read"
        );

        let mut combined_ids: Vec<i64> = Vec::new();
        for batch in b_rf.into_iter().chain(b_no_rf) {
            let dense = batch.compact();
            for r in 0..dense.num_rows {
                let ScalarValue::Int64(id) = dense.column(0).get_scalar(r) else {
                    unreachable!();
                };
                combined_ids.push(id);
            }
        }
        combined_ids.sort_unstable();
        assert_eq!(
            combined_ids, expected_ids,
            "ElidedExactRf replan_slots leaked unmatched rows or dropped matched rows"
        );
    }
}

#[derive(Debug)]
struct ExactBatchMorsel {
    idx: usize,
    batch: RowVector,
}

impl CustomMorsel for ExactBatchMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn estimated_rows(&self) -> usize {
        self.batch.num_rows
    }

    fn locality_offset(&self) -> u64 {
        self.idx as u64
    }
}

/// Emits pre-built batches in exact order without morsel sub-splitting.
struct ExactBatchesSource {
    name: &'static str,
    schema: Schema,
    batches: Vec<RowVector>,
}

impl TableSource for ExactBatchesSource {
    fn name(&self) -> &str {
        self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(
            self.batches
                .iter()
                .map(|b| b.approx_memory_bytes() as u64)
                .sum(),
        )
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn plan_morsels(
        &self,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
        _batch_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let morsels = self
            .batches
            .iter()
            .enumerate()
            .map(|(idx, batch)| {
                IoMorsel::Custom(Arc::new(ExactBatchMorsel {
                    idx,
                    batch: batch.clone(),
                }))
            })
            .collect();
        Ok((morsels, ScanPlanStats::default()))
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        _batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let IoMorsel::Custom(c) = morsel else {
            unreachable!();
        };
        let m = c
            .as_any()
            .downcast_ref::<ExactBatchMorsel>()
            .expect("ExactBatchMorsel");
        Ok(vec![m.batch.clone()])
    }
}

#[test]
fn subquery_join_mid_probe_oom_transitions_to_grace_spill_parity() {
    let dir = tempfile::tempdir().unwrap();
    let spill_rt: Arc<dyn goose_vector::SpillRuntime> =
        Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));

    // Use exact un-split fixed-width Int64 batches so `MemoryPool` headroom is deterministic:
    // - Build (`r_mid`): 1 single batch of 16 Int64 cols * 1,000 rows = 128 KiB (fits cleanly in
    //   192 KiB with zero concat overhead).
    // - Probe (`l_mid`): 24 Int64 cols:
    //   * Batch 0: 16 rows (~3 KiB) -> succeeds in-memory probe and emits into `output`.
    //   * Batch 1 & 2: 500 rows each (~96 KiB each) -> 128 KiB + 96 KiB > 192 KiB, triggering
    //     `MemoryLimitExceeded` mid-probe on batch 1 AFTER batch 0 was already emitted.
    let mut left_fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, true),
    ];
    for c in 0..22 {
        left_fields.push(Field::new(format!("lp{c}"), DataType::Int64, false));
    }
    let left_schema = Schema::new(left_fields);

    let mut right_fields = vec![Field::new("rk", DataType::Int64, true)];
    for c in 0..15 {
        right_fields.push(Field::new(format!("rp{c}"), DataType::Int64, false));
    }
    let right_schema = Schema::new(right_fields);

    let mut out_fields = left_schema.fields.clone();
    out_fields.push(Field::new("__mark", DataType::Boolean, true));
    let out_schema = Schema::new(out_fields);

    let build_rows: Vec<Vec<ScalarValue>> = (0..1_000i64)
        .map(|i| {
            let mut row = Vec::with_capacity(16);
            row.push(if i == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((i % 200) * 2)
            });
            for c in 0..15i64 {
                row.push(ScalarValue::Int64(i * 17 + c));
            }
            row
        })
        .collect();
    let build_src = Arc::new(ExactBatchesSource {
        name: "r_mid",
        schema: right_schema.clone(),
        batches: vec![batch_from_rows(&right_schema, &build_rows)],
    });

    let make_probe_batch = |base_id: i64, count: i64| -> RowVector {
        let rows: Vec<Vec<ScalarValue>> = (0..count)
            .map(|j| {
                let id = base_id + j;
                let mut row = Vec::with_capacity(24);
                row.push(ScalarValue::Int64(id));
                row.push(if id % 13 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64(id % 400)
                });
                for c in 0..22i64 {
                    row.push(ScalarValue::Int64(id * 31 + c));
                }
                row
            })
            .collect();
        batch_from_rows(&left_schema, &rows)
    };
    let probe_src = Arc::new(ExactBatchesSource {
        name: "l_mid",
        schema: left_schema.clone(),
        batches: vec![
            make_probe_batch(0, 16),
            make_probe_batch(16, 500),
            make_probe_batch(516, 500),
        ],
    });

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert("l_mid".to_owned(), probe_src);
    catalog.insert("r_mid".to_owned(), build_src);

    let plan = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("l_mid", left_schema),
        }),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("r_mid", right_schema),
        }),
        on: vec![(col("k"), col("rk"))],
        null_equals_null: vec![],
        join_type: JoinType::LeftMarkIn,
        filter: None,
        build_side: BuildSide::Right,
        output_projection: None,
        schema: out_schema,
    };

    // Single driver guarantees batch 0 (16 rows) is probed in-memory before batch 1 (500 rows,
    // ~96 KiB) arrives as a single probe batch.
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(1_024);

    let oracle_ctx = ExecutionContext::local(&cfg, &catalog);
    let projected_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("__mark", DataType::Boolean, true),
    ]);
    // Project `(id, __mark)` above the join so `ResultCollect` stays compact while the join
    // probe receives the full wide batches and hits OOM mid-probe on batch 1.
    let wrapped_plan = PhysicalPlan::Project {
        input: Box::new(plan),
        exprs: vec![col("id"), col("__mark")],
        schema: projected_schema.clone(),
    };
    let (expected_proj_batches, _) = execute_physical_plan(&wrapped_plan, &oracle_ctx).unwrap();
    let expected_proj = collect_sorted_rows(&projected_schema, &expected_proj_batches);
    assert_eq!(expected_proj.len(), 1_016);

    let tight_pool = MemoryPool::new(192 * 1024);
    let spill_ctx = ExecutionContext::local(&cfg, &catalog)
        .with_memory_pool(Arc::clone(&tight_pool))
        .with_spill_runtime(Arc::clone(&spill_rt));
    let (actual_batches, profile) = execute_physical_plan(&wrapped_plan, &spill_ctx).unwrap();
    let root = profile.root.as_ref().expect("root profile");
    let grace_node = find_profile_node_containing(root, "(grace-spill)").unwrap_or_else(|| {
        panic!(
            "expected mid-probe grace-spill transition (peak={} limit={}), got {root:?}",
            tight_pool.peak_bytes(),
            tight_pool.limit_bytes()
        )
    });
    assert!(
        total_spilled_bytes(root) > 0,
        "expected non-zero spilled bytes"
    );
    assert_eq!(
        grace_node.metrics.rows_out, 1_016,
        "rows_out must count prior in-memory + Grace rows exactly once (no double counting)"
    );
    let actual_proj = collect_sorted_rows(&projected_schema, &actual_batches);
    assert_eq!(
        actual_proj, expected_proj,
        "mid-probe Grace spill output mismatch"
    );
    drop(actual_batches);
    assert_eq!(
        tight_pool.reserved_bytes(),
        0,
        "memory reservation leaked after mid-probe Grace spill"
    );
}
