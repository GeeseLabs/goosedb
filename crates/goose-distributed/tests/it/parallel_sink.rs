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

use goose_distributed::Coordinator;
use goose_distributed::WorkerNode;
use goose_exec::*;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::lit;

use crate::common::make_test_catalog;

mod custom_sink_tests {
    use std::collections::HashMap;
    use std::path::Path;
    use std::path::PathBuf;
    use std::sync::Arc;

    use goose_ir::Partitioning;
    use goose_ir::SinkFormat;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;
    use goose_vector::IoError;
    use goose_vector::MemoryTableSource;
    use goose_vector::RowVector;
    use goose_vector::SinkCommitInfo;
    use goose_vector::SinkDriverWriter;
    use goose_vector::SinkRuntime;
    use goose_vector::Vector;
    use parking_lot::Mutex;

    use super::*;

    #[derive(Default)]
    struct RecordingRuntime {
        events: Mutex<Vec<&'static str>>,
        fail_commit: bool,
        require_serial: bool,
    }

    struct RecordingWriter {
        rows: u64,
        require_serial: bool,
    }

    impl SinkDriverWriter for RecordingWriter {
        fn prepare_shared_batch(
            &mut self,
            batch: &RowVector,
        ) -> exn::Result<Option<goose_vector::SinkEncodeTask>, IoError> {
            assert!(
                !self.require_serial,
                "budgeted COPY requested a deferred encoder"
            );
            self.write_batch(batch)?;
            Ok(None)
        }

        fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
            self.rows += batch.active_rows() as u64;
            Ok(())
        }

        fn finish(self: Box<Self>) -> exn::Result<Vec<u8>, IoError> {
            Ok(self.rows.to_le_bytes().to_vec())
        }
    }

    impl SinkRuntime for RecordingRuntime {
        fn is_single_file_target(&self, spec: &SinkSpec) -> bool {
            spec.target_path.ends_with(".recording")
        }

        fn new_run_id(&self) -> String {
            "test-run".into()
        }

        fn validate_run_id(&self, _: &str) -> exn::Result<(), IoError> {
            Ok(())
        }

        fn staging_dir_for(&self, _: &str, _: &str) -> PathBuf {
            PathBuf::new()
        }

        fn cleanup_staging_dir(&self, _: &Path) {}

        fn prepare_remote_sink(&self, _: &SinkSpec, _: &Schema) -> exn::Result<(), IoError> {
            self.events.lock().push("prepare");
            Ok(())
        }

        fn cleanup_aborted_remote_sink(&self, _: &SinkSpec, run_id: &str) {
            assert_eq!(run_id, "test-run");
            self.events.lock().push("abort");
        }

        fn open_driver_writer(
            &self,
            _: &SinkSpec,
            _: &Schema,
            _: &Path,
            worker: usize,
            driver: usize,
        ) -> exn::Result<Box<dyn SinkDriverWriter>, IoError> {
            assert_eq!((worker, driver), (0, 0));
            self.events.lock().push("open");
            Ok(Box::new(RecordingWriter {
                rows: 0,
                require_serial: self.require_serial,
            }))
        }

        fn encode_worker_outcomes(&self, _: &[Vec<u8>]) -> exn::Result<Vec<u8>, IoError> {
            unreachable!()
        }

        fn commit_sink_local(
            &self,
            spec: &SinkSpec,
            _: &Schema,
            outcomes: &[Vec<u8>],
        ) -> exn::Result<SinkCommitInfo, IoError> {
            self.events.lock().push("commit");
            if self.fail_commit {
                exn::bail!(IoError::internal("Injected commit failure"));
            }
            assert_eq!(outcomes.len(), 1);
            Ok(SinkCommitInfo {
                target_path: spec.target_path.clone(),
                format: spec.format.clone(),
                write_mode: spec.write_mode,
                rows_written: u64::from_le_bytes(outcomes[0].as_slice().try_into().unwrap()),
                files_written: 1,
                bytes_written: 0,
                output_files: vec![spec.target_path.clone()],
                snapshot_id: None,
                format_version: None,
                detail_summary: None,
                payload: None,
            })
        }

        fn commit_sink_distributed(
            &self,
            _: &SinkSpec,
            _: &Schema,
            _: &Path,
            _: &[(usize, Vec<u8>)],
        ) -> exn::Result<SinkCommitInfo, IoError> {
            unreachable!()
        }
    }

    #[test]
    fn runtime_single_file_sink_preserves_all_exchange_partitions() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
        let values = (0..200).map(ScalarValue::Int64).collect::<Vec<_>>();
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
        )
        .unwrap();
        let table = MemoryTableSource::new("input", schema.clone(), vec![batch]);
        let catalog =
            HashMap::from([("input".to_owned(), Arc::new(table) as Arc<dyn TableSource>)]);
        let scan = PhysicalPlan::Scan {
            spec: TableScanSpec::new("input", schema),
        };
        let sink = |input, target| PhysicalPlan::Sink {
            input: Box::new(input),
            spec: SinkSpec::new(
                target,
                SinkFormat::Custom("recording".into()),
                SinkWriteMode::Overwrite,
            ),
        };
        let plan = sink(
            PhysicalPlan::Exchange {
                input: Box::new(scan.clone()),
                partitioning: Partitioning::Hash(vec![col("k")], 2),
            },
            "out.recording",
        );
        let config = ExecutionConfig::default()
            .with_num_drivers(4)
            .with_morsel_size(16)
            .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 });
        let runtime = Arc::new(RecordingRuntime::default());
        let (_, profile) =
            Coordinator::execute_with_sink_runtime(&plan, &config, &catalog, runtime.clone())
                .unwrap();
        assert_eq!(profile.sink_summary.unwrap().rows_written, 200);
        assert_eq!(*runtime.events.lock(), ["prepare", "open", "commit"]);

        let budgeted = Arc::new(RecordingRuntime {
            require_serial: true,
            ..Default::default()
        });
        let (_, profile) = Coordinator::execute_with_sink_runtime(
            &plan,
            &config.clone().with_memory_limit_bytes(Some(1 << 20)),
            &catalog,
            budgeted,
        )
        .unwrap();
        assert_eq!(profile.sink_summary.unwrap().rows_written, 200);

        let runtime = Arc::new(RecordingRuntime {
            fail_commit: true,
            ..Default::default()
        });
        let error = Coordinator::execute_with_sink_runtime(
            &sink(scan, "s3://bucket/out.recording"),
            &config.with_execution_mode(ExecutionMode::Local),
            &catalog,
            runtime.clone(),
        )
        .unwrap_err();
        assert_eq!(error.message, "Injected commit failure");
        assert_eq!(
            *runtime.events.lock(),
            ["prepare", "open", "commit", "abort"]
        );
    }
}

#[test]
fn test_streaming_parallel_sink_parquet_hive_iceberg_v3_and_distributed() {
    use goose_distributed::protocol::BufReader;
    use goose_distributed::protocol::BufWriter;
    use goose_distributed::protocol::decode_physical_plan;
    use goose_distributed::protocol::encode_physical_plan;
    use goose_io::ParquetTableSource;
    use goose_ir::ParquetEncoderProfile;
    use goose_ir::SinkFormat;
    use goose_ir::SinkOptions;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;
    use goose_lakehouse::IcebergTableSource;
    use goose_lakehouse::discover_parquet_files;

    let dir = std::env::temp_dir().join(format!(
        "goose_exec_sink_test_{}_{}",
        std::process::id(),
        goose_ir::GlobalContext::current()
            .now_system_time()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let cat = make_test_catalog();
    let l_schema = cat["lineitem"].schema().clone();
    let o_schema = cat["orders"].schema().clone();
    let cfg = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_morsel_size(1024);

    // 1. Join + Project -> Parallel Streaming Parquet Dir Sink (verifies prune_join_outputs keeps
    //    all sink cols)
    let pq_dir = dir.join("joined_pq");
    let join_proj_schema = Schema::new(vec![
        Field::new("l_orderkey", DataType::Int64, false),
        Field::new("l_qty", DataType::Float64, false),
        Field::new("l_flag", DataType::Utf8, false),
        Field::new("o_seg", DataType::Utf8, false),
    ]);
    let join_proj = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Join {
            left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "lineitem",
                l_schema.clone(),
            ))),
            right: Box::new(LogicalPlan::Filter {
                input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "orders",
                    o_schema.clone(),
                ))),
                predicate: col("o_seg").eq(lit("BUILDING")),
            }),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col("l_orderkey").eq(col("o_orderkey"))),
            schema: l_schema.merge(&o_schema),
        }),
        exprs: vec![col("l_orderkey"), col("l_qty"), col("l_flag"), col("o_seg")],
        schema: join_proj_schema.clone(),
    };
    let sink_spec = SinkSpec {
        target_path: pq_dir.to_string_lossy().to_string(),
        table_name: None,
        format: SinkFormat::Parquet,
        write_mode: SinkWriteMode::Overwrite,
        partition_by: vec![],
        options: SinkOptions::new().with_profile(ParquetEncoderProfile::Balanced),
    };
    let sink_logical = goose_ir::test_support::bind_test_plan(join_proj);
    let sink_phys = PhysicalPlanner::new(&cfg, &cat)
        .plan_sink(&sink_logical, &sink_spec)
        .unwrap();
    assert!(sink_phys.display_tree().contains("SinkExec:"));
    assert_eq!(sink_phys.schema(), SinkSpec::output_schema());

    // Wire codec round-trip check for PhysicalPlan::Sink
    let mut bw = BufWriter::new();
    encode_physical_plan(&mut bw, &sink_phys);
    let mut br = BufReader::new(&bw.buf);
    let decoded = decode_physical_plan(&mut br).unwrap();
    assert_eq!(sink_phys.display_tree(), decoded.display_tree());

    let sink_ctx = || {
        ExecutionContext::local(&cfg, &cat).with_sink_runtime(goose_lakehouse::io_sink_runtime())
    };
    let (summary, profile) = execute_sink_plan(&sink_phys, &sink_ctx()).unwrap();
    let rich_summary = goose_lakehouse::SinkCommitSummary::from_commit_info(&summary);
    assert_eq!(summary.rows_written, 5000);
    assert!(summary.files_written >= 1);
    assert!(summary.bytes_written > 0);
    assert!(!rich_summary.encode_reports.is_empty());
    assert!(profile.format_tree().contains("Sink Commit Summary"));

    let written_files = discover_parquet_files(&pq_dir).unwrap();
    let src = ParquetTableSource::open("joined_pq", written_files).unwrap();
    assert_eq!(
        src.estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(5000)
    );
    assert_eq!(src.schema().len(), 4);

    // 2. Single-file `.parquet` target with 4 parallel drivers -> exactly 1 file
    let single_file = dir.join("single.parquet");
    let single_logical = goose_ir::test_support::bind_test_plan(LogicalPlan::TableScan(
        TableScanSpec::new("lineitem", l_schema.clone()),
    ));
    let single_spec = SinkSpec::new(
        single_file.to_string_lossy().to_string(),
        SinkFormat::Parquet,
        SinkWriteMode::Overwrite,
    );
    let single_phys = PhysicalPlanner::new(&cfg, &cat)
        .plan_sink(&single_logical, &single_spec)
        .unwrap();
    let (single_batches, single_prof) = Coordinator::execute_with_sink_runtime(
        &single_phys,
        &cfg,
        &cat,
        goose_lakehouse::io_sink_runtime(),
    )
    .unwrap();
    assert_eq!(single_batches[0].get_row(0)[0], ScalarValue::Int64(10_000));
    assert_eq!(single_batches[0].get_row(0)[1], ScalarValue::Int64(1));
    assert_eq!(single_prof.sink_summary.as_ref().unwrap().files_written, 1);
    assert!(single_file.is_file());

    // 3. Hive PARTITION BY (l_flag)
    let hive_dir = dir.join("hive_out");
    let mut hive_spec = SinkSpec::new(
        hive_dir.to_string_lossy().to_string(),
        SinkFormat::Parquet,
        SinkWriteMode::Overwrite,
    );
    hive_spec.partition_by = vec!["l_flag".into()];
    let hive_logical = goose_ir::test_support::bind_test_plan(LogicalPlan::TableScan(
        TableScanSpec::new("lineitem", l_schema.clone()),
    ));
    let hive_phys = PhysicalPlanner::new(&cfg, &cat)
        .plan_sink(&hive_logical, &hive_spec)
        .unwrap();
    let (hive_sum, _) = execute_sink_plan(&hive_phys, &sink_ctx()).unwrap();
    assert_eq!(hive_sum.rows_written, 10_000);
    assert!(hive_dir.join("l_flag=A").is_dir());
    assert!(hive_dir.join("l_flag=N").is_dir());
    assert!(hive_dir.join("l_flag=R").is_dir());
    let hive_src =
        ParquetTableSource::open("hive", discover_parquet_files(&hive_dir).unwrap()).unwrap();
    assert_eq!(
        hive_src
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(10_000)
    );

    // 4. Iceberg v3 default Overwrite + Append
    let ice_dir = dir.join("ice_v3");
    let ice_overwrite = goose_ir::test_support::bind_test_plan(LogicalPlan::Filter {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "lineitem",
            l_schema.clone(),
        ))),
        predicate: col("l_flag").eq(lit("A")),
    });
    let ice_p1 = PhysicalPlanner::new(&cfg, &cat)
        .plan_sink(
            &ice_overwrite,
            &SinkSpec::new(
                ice_dir.to_string_lossy().to_string(),
                SinkFormat::Iceberg,
                SinkWriteMode::Overwrite,
            ),
        )
        .unwrap();
    let (ice_s1, _) = execute_sink_plan(&ice_p1, &sink_ctx()).unwrap();
    assert_eq!(ice_s1.format_version, Some(3));
    assert!(ice_s1.snapshot_id.is_some());

    let ice_append = goose_ir::test_support::bind_test_plan(LogicalPlan::Filter {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "lineitem",
            l_schema.clone(),
        ))),
        predicate: col("l_flag").eq(lit("N")),
    });
    let ice_p2 = PhysicalPlanner::new(&cfg, &cat)
        .plan_sink(
            &ice_append,
            &SinkSpec::new(
                ice_dir.to_string_lossy().to_string(),
                SinkFormat::Iceberg,
                SinkWriteMode::Append,
            ),
        )
        .unwrap();
    let (ice_s2, _) = execute_sink_plan(&ice_p2, &sink_ctx()).unwrap();
    assert_eq!(ice_s2.format_version, Some(3));
    assert_ne!(ice_s1.snapshot_id, ice_s2.snapshot_id);
    let ice_src = IcebergTableSource::open("ice_v3", &ice_dir, None).unwrap();
    assert_eq!(ice_src.format_version(), 3);
    assert_eq!(
        ice_src
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(ice_s1.rows_written + ice_s2.rows_written)
    );

    // 5. 0-row sink emits valid 0-row Parquet
    let empty_path = dir.join("empty.parquet");
    let empty_logical = goose_ir::test_support::bind_test_plan(LogicalPlan::Filter {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "lineitem",
            l_schema.clone(),
        ))),
        predicate: col("l_orderkey").lt(lit(0_i64)),
    });
    let empty_phys = PhysicalPlanner::new(&cfg, &cat)
        .plan_sink(
            &empty_logical,
            &SinkSpec::new(
                empty_path.to_string_lossy().to_string(),
                SinkFormat::Parquet,
                SinkWriteMode::Overwrite,
            ),
        )
        .unwrap();
    let (empty_sum, _) = execute_sink_plan(&empty_phys, &sink_ctx()).unwrap();
    assert_eq!(empty_sum.rows_written, 0);
    assert_eq!(empty_sum.files_written, 1);
    let empty_src = ParquetTableSource::open("empty", vec![empty_path]).unwrap();
    assert_eq!(
        empty_src
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(0)
    );

    // 6. DistributedInProcess + DistributedTcp sharded sink
    let dist_inproc_dir = dir.join("dist_inproc");
    let cfg_inproc = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 });
    let dist_logical = goose_ir::test_support::bind_test_plan(LogicalPlan::TableScan(
        TableScanSpec::new("lineitem", l_schema.clone()),
    ));
    let dist_phys = PhysicalPlanner::new(&cfg_inproc, &cat)
        .plan_sink(
            &dist_logical,
            &SinkSpec::new(
                dist_inproc_dir.to_string_lossy().to_string(),
                SinkFormat::Parquet,
                SinkWriteMode::Overwrite,
            ),
        )
        .unwrap();
    let (d_batches, d_prof) = Coordinator::execute_with_sink_runtime(
        &dist_phys,
        &cfg_inproc,
        &cat,
        goose_lakehouse::io_sink_runtime(),
    )
    .unwrap();
    assert_eq!(d_batches[0].get_row(0)[0], ScalarValue::Int64(10_000));
    assert_eq!(d_prof.sink_summary.as_ref().unwrap().rows_written, 10_000);

    let dist_tcp_dir = dir.join("dist_tcp_ice");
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
    let cfg_tcp = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: vec![w1.addr(), w2.addr()],
        });
    let tcp_logical = goose_ir::test_support::bind_test_plan(LogicalPlan::TableScan(
        TableScanSpec::new("lineitem", l_schema),
    ));
    let tcp_phys = PhysicalPlanner::new(&cfg_tcp, &cat)
        .plan_sink(
            &tcp_logical,
            &SinkSpec::new(
                dist_tcp_dir.to_string_lossy().to_string(),
                SinkFormat::Iceberg,
                SinkWriteMode::Overwrite,
            ),
        )
        .unwrap();
    let (t_batches, t_prof) = Coordinator::execute_with_sink_runtime(
        &tcp_phys,
        &cfg_tcp,
        &cat,
        goose_lakehouse::io_sink_runtime(),
    )
    .unwrap();
    assert_eq!(t_batches[0].get_row(0)[0], ScalarValue::Int64(10_000));
    let t_sum = t_prof.sink_summary.as_ref().unwrap();
    assert_eq!(t_sum.format_version, Some(3));
    assert_eq!(t_sum.rows_written, 10_000);
    let t_ice = IcebergTableSource::open("dist_tcp_ice", &dist_tcp_dir, None).unwrap();
    assert_eq!(
        t_ice
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(10_000)
    );
    // The second worker has no storage provider configured for this sink stage. The first
    // worker can still finish and return staged output before the error is collected.
    let mut missing = WorkerNode::start(
        "127.0.0.1:0",
        ExecutionConfig::default().with_num_drivers(1),
    )
    .unwrap();
    let failing_config = cfg_tcp
        .clone()
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: vec![w1.addr(), missing.addr()],
        });
    assert!(
        Coordinator::execute_with_sink_runtime(
            &tcp_phys,
            &failing_config,
            &cat,
            goose_lakehouse::io_sink_runtime(),
        )
        .is_err()
    );
    assert_eq!(
        IcebergTableSource::open("retained", &dist_tcp_dir, None)
            .unwrap()
            .current_snapshot_id(),
        t_sum.snapshot_id
    );
    assert!(std::fs::read_dir(&dir).unwrap().all(|entry| {
        !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".goose-tmp-")
    }));
    missing.stop();
    w1.stop();
    w2.stop();

    let _ = std::fs::remove_dir_all(&dir);
}
