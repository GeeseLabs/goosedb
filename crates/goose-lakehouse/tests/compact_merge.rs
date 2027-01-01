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

use std::path::Path;
use std::sync::Arc;

use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::CompactionGroupTask;
use goose_lakehouse::DataCompactionConfig;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::execute_compaction_group;
use goose_lakehouse::iceberg::compact::CompactionRun;
use goose_lakehouse::plan_data_compaction;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::Vector;

fn key(i: usize) -> (Option<i64>, &'static str) {
    let k = (!i.is_multiple_of(13)).then_some((i % 37) as i64);
    (
        k,
        if i.is_multiple_of(3) {
            "long label for the first category"
        } else {
            "other"
        },
    )
}

fn fixture(root: &Path, rows: usize) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("label", DataType::Utf8, false),
        Field::new("seq", DataType::Int64, false),
    ]));
    let columns = schema
        .fields
        .iter()
        .enumerate()
        .map(|(column, f)| {
            let data = (0..rows)
                .map(|i| match column {
                    0 => key(i)
                        .0
                        .map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64),
                    1 => ScalarValue::Utf8(key(i).1.into()),
                    _ => ScalarValue::Int64(i as i64),
                })
                .collect::<Vec<_>>();
            Vector::from_scalars(&f.data_type, &data).unwrap()
        })
        .collect();
    let batch = RowVector::new(schema.clone(), columns).unwrap();
    IcebergTableWriter::write_table_v3(root, &schema, &[batch], None, 8192, &[(0, vec![1])])
        .unwrap();
}

fn compact(root: &Path, memory: usize, rows: usize, verify: bool) -> u64 {
    let host = GlobalContext::builder_from_host()
        .cgroup_memory_limit_bytes(Some(memory))
        .build();
    let _guard = host.enter();
    let config = DataCompactionConfig {
        sort_by: vec!["k".into(), "label".into()],
        force_rewrite_all: true,
        ..Default::default()
    };
    let plan = plan_data_compaction(root, &config).unwrap();
    assert_eq!(plan.groups.len(), 1);
    let group = &plan.groups[0];
    let run = CompactionRun::start(root, true).unwrap().unwrap();
    let task = CompactionGroupTask {
        table_dir: root.to_owned(),
        table_location: None,
        base_metadata_location: None,
        storage_credentials: vec![],
        base_snapshot_id: plan.base_snapshot_id,
        group_id: group.group_id,
        partition_spec_id: group.partition_spec_id,
        input_file_paths: group.input_file_paths.clone(),
        target_file_size_bytes: config.target_file_size_bytes,
        sort_by: config.sort_by,
        encoder: config.encoder,
        staging_dir: run.staging_dir().to_owned(),
        run_id: run.run_id().into(),
        worker_id: 0,
    };
    let budget = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    let _scope = budget.enter();
    let start = fastant::Instant::now();
    let result = execute_compaction_group(&task).unwrap();
    let elapsed = start.elapsed();
    let spilled = budget.stage_progress().2;
    eprintln!(
        "limit={memory} rows={} elapsed={elapsed:?} rows/s={:.0} spilled={spilled}",
        result.rows_written,
        result.rows_written as f64 / elapsed.as_secs_f64()
    );
    assert_eq!(result.rows_written, rows as u64 - 1);
    assert_eq!(result.outputs.len(), 1);
    for entry in std::fs::read_dir(run.staging_dir()).unwrap() {
        let path = entry.unwrap().path();
        assert!(!path.is_dir() && !path.extension().is_some_and(|e| e == "gsf"));
    }
    if verify {
        let source =
            ParquetTableSource::open("out", vec![result.outputs[0].staged_path.clone()]).unwrap();
        let (splits, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 8192))
            .unwrap();
        let mut expected = (0..rows).filter(|&i| i != 1).collect::<Vec<_>>();
        expected.sort_by_key(|&i| key(i));
        let mut at = 0;
        for split in splits {
            for batch in source.read_morsel(&split, 8192).unwrap() {
                for i in 0..batch.num_rows {
                    let original = expected[at];
                    assert_eq!(
                        batch.column(2).get_scalar(i),
                        ScalarValue::Int64(original as i64)
                    );
                    assert_eq!(
                        batch.column(1).get_scalar(i),
                        ScalarValue::Utf8(key(original).1.into())
                    );
                    assert_eq!(
                        batch.column(0).get_scalar(i),
                        key(original)
                            .0
                            .map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)
                    );
                    at += 1;
                }
            }
        }
        assert_eq!(at, expected.len());
    }
    spilled
}

#[test]
fn compaction_merge_preserves_ties_nulls_and_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let rows = 262_144;
    fixture(dir.path(), rows);
    assert!(compact(dir.path(), 32 << 20, rows, true) > 0);
    assert_eq!(compact(dir.path(), 4096usize << 20, rows, true), 0);
}

#[test]
#[ignore = "release compaction memory and throughput measurement"]
fn measure_compaction() {
    // Prepare the fixture outside the measured process so its allocations
    // do not contribute to the peak RSS of either compaction.
    let rows = 1_048_576;
    let root = std::env::current_dir().unwrap();
    if root.join(".compaction-fixture").is_file() {
        let limit = std::fs::read_to_string(root.join(".compaction-fixture"))
            .unwrap()
            .parse()
            .unwrap();
        compact(&root, limit, rows, false);
        if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
            eprintln!(
                "{}",
                status
                    .lines()
                    .find(|line| line.starts_with("VmHWM"))
                    .unwrap_or_default()
            );
        }
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    fixture(dir.path(), rows);
    for limit in [8192u64 << 20, 128 << 20] {
        std::fs::write(dir.path().join(".compaction-fixture"), limit.to_string()).unwrap();
        assert!(
            std::process::Command::new(std::env::current_exe().unwrap())
                .current_dir(dir.path())
                .args(["--ignored", "--exact", "measure_compaction", "--nocapture"])
                .status()
                .unwrap()
                .success()
        );
    }
}
