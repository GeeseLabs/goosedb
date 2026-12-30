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

use goose_exec::ExecutionConfig;
use goose_exec::test_utils::ext::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_vector::Vector;

use super::*;

#[test]
fn streaming_partial_driver_cap_scales_with_memory_capacity() {
    let cases: &[(Option<usize>, usize)] = &[
        (Some(256 << 20), 32 << 20),
        (Some(2 << 30), 32 << 20),
        #[cfg(target_pointer_width = "64")]
        (Some(8 << 30), 128 << 20),
        #[cfg(target_pointer_width = "64")]
        (Some(16 << 30), 256 << 20),
        (None, 64 << 20),
    ];
    for &(capacity, cap) in cases {
        let host = goose_ir::GlobalContext::isolated()
            .cgroup_memory_limit_bytes(capacity)
            .build();
        assert_eq!(streaming_partial_driver_cap(&host), cap);
    }
}

#[test]
fn streaming_partial_caps_its_table_and_flushes_under_pool_pressure() {
    use goose_exec::memory_pool::MemoryPool;

    let host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(None)
        .build();
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let count = goose_ir::count_star();
    let spec = crate::operators::hash_agg::AggSpec::from_expr(&count, &schema).unwrap();
    let mut fields = vec![Field::new("k", DataType::Int64, false)];
    fields.extend(spec.partial_fields(0));
    let exec = Arc::new(
        HashAggExec::new(
            vec![goose_ir::col("k")],
            &[count],
            &schema,
            HashAggMode::Partial,
            Arc::new(Schema::new(fields)),
            1,
            OperatorMetrics::new_arc(),
        )
        .unwrap(),
    );
    let schema = Arc::new(schema);
    let keys = |start: i64| {
        let values: Vec<_> = (start..start + 1000).map(ScalarValue::Int64).collect();
        RowVector::new(
            schema.clone(),
            vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
        )
        .unwrap()
    };
    let cfg = ExecutionConfig::for_host(&host);
    let catalog = std::collections::HashMap::new();
    let emitted = Arc::new(parking_lot::Mutex::new(0usize));
    let sink = |pool: &Arc<MemoryPool>| {
        let emitted = emitted.clone();
        PhysicalPullSink::for_output(
            Arc::new(move |batch: RowVector| {
                *emitted.lock() += batch.active_rows();
                Ok(())
            }),
            pool.clone(),
            Arc::default(),
        )
    };

    // A large worker budget no longer lets each driver hold half of it.
    let large = MemoryPool::for_host(1 << 40, Arc::clone(&host));
    let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(large.clone());
    let output = sink(&large);
    let agg = DriverPartialAgg::new(exec.clone(), PartialSink::Pull(&output), 4, &ctx);
    assert_eq!(agg.soft_limit, streaming_partial_driver_cap(&host));
    drop(agg);

    let pool = MemoryPool::for_host(64 << 20, Arc::clone(&host));
    let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(pool.clone());
    let output = sink(&pool);
    let mut agg = DriverPartialAgg::new(exec.clone(), PartialSink::Pull(&output), 1, &ctx);
    assert_eq!(agg.soft_limit, 32 << 20);
    agg.ingest(&keys(0), &ctx).unwrap();
    assert!(agg.state.has_groups());
    assert_eq!(*emitted.lock(), 0);
    // A sibling operator leaves less than a quarter of the pool free.
    let mut sibling = MemoryReservation::new(Some(pool.clone()), "sibling");
    sibling
        .try_grow(pool.available_bytes() - pool.limit_bytes() / 4 + 1)
        .unwrap();
    agg.ingest(&keys(1000), &ctx).unwrap();
    assert!(!agg.state.has_groups());
    assert_eq!(*emitted.lock(), 2000);
    drop((agg, sibling));
    assert_eq!(pool.reserved_bytes(), 0);
}
