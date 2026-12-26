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

use goose_control::jobs::results::ResultData;
use goose_control::jobs::view::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

fn sample_entry(job_id: &str, filter_id: usize, bytes: usize) -> CachedView {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    CachedView {
        key: ViewCacheKey {
            job_id: job_id.into(),
            filters: vec![(0, ResultFilterOp::Eq, Some(filter_id.to_string()))],
            sort: None,
        },
        schema,
        batches: Arc::new(Vec::new()),
        total_rows: 1,
        bytes,
    }
}

#[test]
fn view_cache_enforces_max_entries_and_lru_order() {
    let mut cache = ViewCache::new(MAX_VIEW_CACHE_ENTRIES, 1024 * 1024);
    for i in 0..MAX_VIEW_CACHE_ENTRIES {
        cache.insert(sample_entry("job_1", i, 100));
    }
    assert_eq!(cache.len(), MAX_VIEW_CACHE_ENTRIES);
    assert_eq!(cache.bytes(), MAX_VIEW_CACHE_ENTRIES * 100);

    // Touch entry 0 so entry 1 becomes the LRU victim.
    let key0 = sample_entry("job_1", 0, 100).key;
    assert!(cache.get(&key0).is_some());

    // Insert 10 more distinct views beyond MAX_VIEW_CACHE_ENTRIES.
    for i in MAX_VIEW_CACHE_ENTRIES..(MAX_VIEW_CACHE_ENTRIES + 10) {
        cache.insert(sample_entry("job_1", i, 100));
        assert!(cache.len() <= MAX_VIEW_CACHE_ENTRIES);
        assert!(cache.bytes() <= MAX_VIEW_CACHE_ENTRIES * 100);
    }
    assert_eq!(cache.len(), MAX_VIEW_CACHE_ENTRIES);
    // Entry 0 was refreshed before inserts 16..26, so entries 1..=10 were evicted while 0
    // stays!
    assert!(cache.get(&key0).is_some());
    for evicted in 1..=10 {
        let k = sample_entry("job_1", evicted, 100).key;
        assert!(
            cache.get(&k).is_none(),
            "expected LRU eviction of {evicted}"
        );
    }
}

#[test]
fn view_cache_enforces_max_bytes_and_skips_oversized_entries() {
    let mut cache = ViewCache::new(16, 1000);
    for i in 0..5 {
        cache.insert(sample_entry("job_1", i, 400));
        assert!(cache.bytes() <= 1000);
    }
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.bytes(), 800);

    // Single entry exceeding max_bytes must be ignored without clearing existing entries.
    cache.insert(sample_entry("job_1", 99, 1500));
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.bytes(), 800);

    // Removing a job frees its cached bytes.
    cache.insert(sample_entry("job_2", 0, 150));
    assert_eq!(cache.bytes(), 950);
    cache.remove_job("job_1");
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.bytes(), 150);
}

#[test]
fn execute_view_rejects_rows_and_bytes_exceeding_limits() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let scalars: Vec<ScalarValue> = (1..=5).map(ScalarValue::Int64).collect();
    let col = Vector::from_scalars(&DataType::Int64, &scalars).unwrap();
    let batch = RowVector::new(Arc::clone(&schema), vec![col]).unwrap();
    let batch_bytes = batch.approx_memory_bytes();
    let compiled = compile_view(
        "job_7",
        &schema,
        &[],
        Some(&ResultSortSpec {
            column_index: Some(0),
            column: None,
            direction: SortDirection::Desc,
        }),
    )
    .unwrap();

    let data_rows = ResultData::from_inline(Arc::clone(&schema), Arc::new(vec![batch.clone()]));
    let row_err = execute_view(data_rows, &compiled, 5, Some(batch_bytes), 3, 1024 * 1024)
        .err()
        .expect("must reject over row limit");
    assert!(
        row_err.message.contains("5 rows") && row_err.message.contains("3 rows"),
        "unexpected row limit message: {}",
        row_err.message
    );

    let data_bytes = ResultData::from_inline(Arc::clone(&schema), Arc::new(vec![batch]));
    let byte_err = execute_view(data_bytes, &compiled, 5, None, 100, 1)
        .err()
        .expect("must reject over byte limit");
    assert!(
        byte_err.message.contains("byte limit (1 bytes)"),
        "unexpected byte limit message: {}",
        byte_err.message
    );
}
