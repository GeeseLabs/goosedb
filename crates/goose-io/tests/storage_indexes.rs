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

#[path = "common/simulated_store.rs"]
mod simulated_store;

use std::path::Path;
use std::sync::Arc;

use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::Schema;
use goose_io::EarlyPredicate;
use goose_io::ObjectStore;
use goose_io::ParquetTableSource;
use goose_io::SimulatedObjectStore;
use goose_io::TableSource;
use goose_io::test_utils::parquet_reader::CachedParquetFileTestExt;
use goose_io::test_utils::parquet_reader::ParquetTableSourceTestExt;
use goose_io::test_utils::parquet_reader::bloom;
use goose_ir::col;
use goose_ir::lit;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::BloomFilterPosition;
use parquet::file::properties::WriterProperties;

fn write(path: &Path, name: &str, groups: usize, position: BloomFilterPosition) {
    let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, false)]));
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_bloom_filter_enabled(true)
        .set_bloom_filter_position(position)
        .set_bloom_filter_max_ndv(8192)
        .set_data_page_row_count_limit(512)
        .set_write_batch_size(512)
        .build();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(path).unwrap(),
        schema.clone(),
        Some(props),
    )
    .unwrap();
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from_iter_values(0..8192))],
    )
    .unwrap();
    for _ in 0..groups {
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
}

#[test]
fn parsed_footer_reuses_only_the_current_version() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let _host_guard = host.enter();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("value.parquet");
    let store = Arc::new(SimulatedObjectStore::new(simulated_store::unthrottled()));
    let open = |remote| {
        let source = if remote {
            ParquetTableSource::open_with_object_store(
                "t",
                vec![path.clone()],
                store.clone(),
                Default::default(),
            )
        } else {
            ParquetTableSource::open("t", vec![path.clone()])
        }
        .unwrap();
        source.files_ref()[0].metadata.clone()
    };
    for remote in [true, false] {
        write(&path, "a", 1, BloomFilterPosition::End);
        let before = open(remote);
        let size = path.metadata().unwrap().len();
        assert!(Arc::ptr_eq(&before, &open(remote)), "remote={remote}");
        let replacement = dir.path().join("other.parquet");
        write(&replacement, "b", 1, BloomFilterPosition::End);
        std::fs::remove_file(&path).unwrap();
        std::fs::rename(replacement, &path).unwrap();
        assert_eq!(path.metadata().unwrap().len(), size);
        let after = open(remote);
        assert!(!Arc::ptr_eq(&before, &after));
        assert_eq!(after.file_metadata().schema_descr().column(0).name(), "b");
    }
}

#[test]
fn batch_index_reads_across_row_groups() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("groups.parquet");
    for position in [BloomFilterPosition::End, BloomFilterPosition::AfterRowGroup] {
        write(&path, "k", 16, position);
        let store = Arc::new(SimulatedObjectStore::new(simulated_store::unthrottled()));
        let open = || {
            ParquetTableSource::open_with_object_store(
                "t",
                vec![path.clone()],
                store.clone(),
                Default::default(),
            )
            .unwrap()
        };
        let serial = open();
        let table = open();
        let metrics = store.metrics().unwrap();
        let file = &serial.files_ref()[0];
        let predicates = [(
            0,
            vec![EarlyPredicate::Cmp {
                op: goose_ir::BinaryOp::Eq,
                lit: goose_ir::ScalarValue::Int64(4097),
            }],
        )];
        let state = bloom::BloomProbeState::for_columns(1);
        metrics.reset();
        for group in 0..16 {
            assert!(
                !bloom::excludes(
                    file,
                    group,
                    &predicates,
                    serial.object_store_ref(),
                    Default::default(),
                    &state
                )
                .unwrap()
            );
            assert!(
                file.plan_pages(
                    group,
                    &[0],
                    &predicates,
                    serial.object_store_ref(),
                    Default::default(),
                    None
                )
                .unwrap()
                .is_some()
            );
        }
        let baseline = metrics.snapshot();
        metrics.reset();
        let (morsels, stats) = table
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(&[0]),
                &[col("k").eq(lit(4097i64))],
                8192,
            ))
            .unwrap();
        let io = metrics.snapshot();
        eprintln!(
            "planning GETs={} bytes={}",
            io.get_requests, io.bytes_transferred
        );
        assert_eq!(stats.pruned_row_groups, 0);
        assert_eq!(morsels.len(), 16);
        eprintln!(
            "{position:?} serial GETs={} bytes={}",
            baseline.get_requests, baseline.bytes_transferred
        );
        assert!(io.bytes_transferred <= baseline.bytes_transferred);
        if matches!(position, BloomFilterPosition::End) {
            assert!(io.get_requests * 4 <= baseline.get_requests && io.get_requests > 0);
        } else {
            // Interleaved filters are separated by payloads. Do not overfetch them.
            assert!(io.get_requests <= baseline.get_requests);
        }
        for split in &morsels {
            let batches = table.read_morsel(split, 8192).unwrap();
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].num_rows, 1);
            assert_eq!(
                batches[0].columns[0].get_scalar(0),
                goose_ir::ScalarValue::Int64(4097)
            );
        }
    }
}

#[test]
fn dense_dictionary_reuses_values_until_payload_changes() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let _host_guard = host.enter();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dictionary.parquet");
    let write_values = |first: &str| {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        // Use enough distinct entries (> 4096 compressed dictionary bytes) so this test exercises
        // the global `decoded_cache` reuse and payload-invalidation path rather than the tiny-dict
        // local-decode bypass.
        let mut dict: Vec<String> = Vec::with_capacity(256);
        dict.push(first.to_owned());
        for i in 1..256usize {
            dict.push(format!("entry_{i:04}_string_longer_than_an_inline_view"));
        }
        let strings = arrow_array::StringArray::from_iter_values(
            (0..4096usize).map(|i| dict[i % dict.len()].as_str()),
        );
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(strings)]).unwrap();
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        path.metadata().unwrap().len()
    };
    let scan = || {
        let table = ParquetTableSource::open("t", vec![path.clone()]).unwrap();
        let (splits, _) = table
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4096))
            .unwrap();
        table.read_morsel(&splits[0], 4096).unwrap()[0].columns[0].clone()
    };
    let original = "first_0000_string_longer_than_an_inline_view";
    let replacement = "other_0000_string_longer_than_an_inline_view";
    let len = write_values(original);
    let cold = scan();
    let warm = scan();
    let mut ids = Vec::new();
    cold.visit_allocations(&mut |id, _| ids.push(id));
    let mut shared = false;
    warm.visit_allocations(&mut |id, _| shared |= ids.contains(&id));
    assert!(shared);
    assert_eq!(
        cold.get_scalar(0),
        goose_ir::ScalarValue::Utf8(original.into())
    );
    std::fs::remove_file(&path).unwrap();
    assert_eq!(write_values(replacement), len);
    assert_eq!(
        scan().get_scalar(0),
        goose_ir::ScalarValue::Utf8(replacement.into())
    );
}
