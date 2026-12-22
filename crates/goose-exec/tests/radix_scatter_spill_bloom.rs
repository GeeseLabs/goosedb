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

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::FastPathSwitches;
use goose_exec::MemoryPool;
use goose_exec::OperatorMetrics;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_exec::execute_physical_plan_stream;
use goose_exec::primitives::hash::DEFAULT_HASH_SEED;
use goose_exec::primitives::hash::hash_mix64;
use goose_exec::primitives::radix_scatter::LEVEL1_FANOUT;
use goose_exec::primitives::radix_scatter::RadixIndexScatter;
use goose_exec::primitives::radix_scatter::RadixPage;
use goose_exec::primitives::radix_scatter::RadixPagedScatter;
use goose_exec::primitives::radix_scatter::SkewDecision;
use goose_exec::primitives::radix_scatter::SkewDetector;
use goose_exec::primitives::radix_scatter::SkewReason;
use goose_exec::primitives::radix_scatter::radix_partition;
use goose_exec::test_utils::operators::hash_join::HashJoinTable;
use goose_exec::test_utils::operators::hash_join::JoinProbeScratch;
use goose_exec::test_utils::operators::hash_join::ProbeSpec;
use goose_exec::test_utils::operators::hash_join::filter::COMPOSITE_BLOOM_WARMUP_ROWS;
use goose_exec::test_utils::operators::hash_join::spill::GraceJoinParams;
use goose_exec::test_utils::operators::hash_join::spill::GracePartitionWriters;
use goose_exec::test_utils::operators::hash_join::spill::GraceSource;
use goose_exec::test_utils::operators::hash_join::spill::SubqueryGraceFacts;
use goose_exec::test_utils::operators::hash_join::spill::can_grace_spill;
use goose_exec::test_utils::operators::hash_join::spill::chunked_subquery_join;
use goose_exec::test_utils::operators::hash_join::spill::execute_single_partition;
use goose_exec::test_utils::operators::hash_join::spill::grace_partition_keys;
use goose_exec::test_utils::operators::hash_join::spill::level2_in_memory_join_count;
use goose_exec::test_utils::operators::hash_join::spill::reset_level2_in_memory_join_count;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::col_ref;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;

fn collect_sorted_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let mut rows = Vec::new();
    for batch in batches {
        for r in batch.active_indices() {
            rows.push(
                (0..batch.columns.len())
                    .map(|c| batch.column(c).get_scalar(r))
                    .collect(),
            );
        }
    }
    rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    rows
}

#[test]
fn radix_retry_preserves_staged_rows() {
    let pool = MemoryPool::new(70_000);
    pool.try_reserve(10_000, "competitor").unwrap();
    let mut scatter =
        RadixPagedScatter::try_new("retry", 0, 1, 4, Some(pool.clone()), None).unwrap();
    for row in 0..16u32 {
        scatter.push_record(0, &row.to_le_bytes(), &[]).unwrap();
    }
    let last = 16u32.to_le_bytes();
    assert_eq!(
        scatter.push_record(0, &last, &[]).unwrap_err().code,
        ErrorCode::MemoryLimitExceeded
    );
    pool.release(10_000);
    scatter.push_record(0, &last, &[]).unwrap();
    assert_eq!(scatter.global_skew_report().total_rows, 17);
    let parts = scatter.finish().unwrap();
    assert_eq!(parts[0].row_count, 17);
    assert_eq!(parts[0].skew.total_rows, 17);
    let mut rows = Vec::new();
    parts[0]
        .for_each_record(|_, fixed, _| {
            rows.push(u32::from_le_bytes(fixed.try_into().unwrap()));
            Ok(())
        })
        .unwrap();
    assert_eq!(rows, (0..17).collect::<Vec<_>>());
}

#[test]
fn radix_wire_rejects_truncated_payload() {
    let mut scatter = RadixPagedScatter::try_new("wire", 0, 1, 4, None, None).unwrap();
    scatter.push_record(0, &[0; 4], b"x").unwrap();
    let parts = scatter.finish().unwrap();
    let mut bytes = parts[0].in_memory_pages[0].as_bytes().to_vec();
    RadixPage::from_wire_bytes(bytes.clone()).unwrap();
    bytes.pop();
    assert!(RadixPage::from_wire_bytes(bytes).is_err());
}

#[test]
fn radix_scatter_orthogonal_bits_wc_and_paged_spill_with_zero_leak_on_drop() {
    // 1. Orthogonal radix partition bits: even when raw hashes share fixed low 6 bits (simulating
    //    hash-exchange input where `(h & 63) == 5`), both depth=0 (P1=64) and depth=1 (P2=16)
    //    distribute uniformly across all partitions.
    let n = 65_536usize;
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| (hash_mix64(i, DEFAULT_HASH_SEED) & !63u64) | 5u64)
        .collect();
    assert!(hashes.iter().all(|&h| (h & 63) == 5));

    let mut wc = RadixIndexScatter::new(LEVEL1_FANOUT);
    let mut skew = SkewDetector::new();
    let buckets = wc.scatter(&hashes, 0, Some(&mut skew));
    assert_eq!(buckets.len(), LEVEL1_FANOUT);

    // Compare bit-for-bit against direct radix_partition assignment and verify uniformity.
    let mut expected: Vec<Vec<u32>> = vec![Vec::new(); LEVEL1_FANOUT];
    for (row, &h) in hashes.iter().enumerate() {
        expected[radix_partition(h, 0, LEVEL1_FANOUT)].push(row as u32);
    }
    assert_eq!(buckets, expected);
    let mean = n as f64 / LEVEL1_FANOUT as f64;
    for (p, bucket) in buckets.iter().enumerate() {
        assert!(
            (bucket.len() as f64) > mean * 0.75 && (bucket.len() as f64) < mean * 1.25,
            "depth-0 partition {p} skewed: {} vs mean {mean}",
            bucket.len()
        );
    }

    // Verify depth=1 splits a single depth=0 partition uniformly across P2=16.
    let part0_hashes: Vec<u64> = buckets[0].iter().map(|&r| hashes[r as usize]).collect();
    let mut d1_counts = [0usize; 16];
    for &h in &part0_hashes {
        d1_counts[radix_partition(h, 1, 16)] += 1;
    }
    let non_empty_d1 = d1_counts.iter().filter(|&&c| c > 0).count();
    assert_eq!(
        non_empty_d1, 16,
        "depth=1 must split across all 16 sub-partitions"
    );

    // 2. 64 KiB paged scatter with 64B write-combining staging, tight MemoryPool, fixed + variable
    //    + oversized (>256 B) records, and SpillRuntime flush.
    let dir = tempfile::tempdir().unwrap();
    let spill_rt: Arc<dyn SpillRuntime> =
        Arc::new(goose_io::DiskSpillRuntime::new(dir.path().to_path_buf()));
    let pool = MemoryPool::new(512 * 1024);

    let mut paged = RadixPagedScatter::try_new(
        "test_paged",
        0,
        16,
        8,
        Some(Arc::clone(&pool)),
        Some(Arc::clone(&spill_rt)),
    )
    .unwrap();

    type TestRecord = (u64, [u8; 8], Vec<u8>);
    let mut expected_per_part: Vec<Vec<TestRecord>> = vec![Vec::new(); 16];
    let total_records = 12_000usize;
    for i in 0..total_records {
        let h = hash_mix64(i as u64, 0x1234_5678);
        let fixed = (i as u64).to_le_bytes();
        let var = if i % 97 == 0 {
            // Oversized > 256 B record bypassing WC staging slot directly into page.
            vec![(i & 0xFF) as u8; 320]
        } else {
            format!("rec_{i:06}").into_bytes()
        };
        paged.push_record(h, &fixed, &var).unwrap();
        let p = radix_partition(h, 0, 16);
        expected_per_part[p].push((h, fixed, var));
    }
    assert!(
        paged.spilled_pages() > 0 && paged.spilled_bytes() > 0,
        "tight 512 KiB pool must flush 64 KiB pages to SpillRuntime"
    );

    let partitions = paged.finish().unwrap();
    assert_eq!(partitions.len(), 16);
    for (p, part_data) in partitions.iter().enumerate() {
        assert_eq!(part_data.row_count, expected_per_part[p].len());
        let mut actual = Vec::with_capacity(part_data.row_count);
        part_data
            .for_each_record(|h, fixed, var| {
                actual.push((h, fixed.try_into().unwrap(), var.to_vec()));
                Ok(())
            })
            .unwrap();
        assert_eq!(actual, expected_per_part[p], "partition {p} mismatch");
    }
    drop(partitions);
    assert_eq!(
        pool.reserved_bytes(),
        0,
        "all reservations must be released after dropping finalized partitions"
    );

    // 3. Mid-stream drop / cancellation cleanup: dropping RadixPagedScatter mid-write must leave
    //    pool.reserved_bytes() == 0.
    let mut aborted = RadixPagedScatter::try_new(
        "test_aborted",
        0,
        16,
        8,
        Some(Arc::clone(&pool)),
        Some(Arc::clone(&spill_rt)),
    )
    .unwrap();
    for i in 0..5_000usize {
        let h = hash_mix64(i as u64, 0xABCD);
        aborted
            .push_record(h, &(i as u64).to_le_bytes(), b"abort_payload")
            .unwrap();
    }
    assert!(pool.reserved_bytes() > 0);
    drop(aborted);
    assert_eq!(
        pool.reserved_bytes(),
        0,
        "aborting RadixPagedScatter mid-stream must release 100% of reserved bytes"
    );
}

#[test]
fn chao1_skew_detector_catches_single_key_dominance_and_ordered_tail_skew() {
    // Uniform high-cardinality keys -> Repartition at depth 1.
    let mut uniform = SkewDetector::new();
    for i in 0..50_000u64 {
        uniform.observe(hash_mix64(i, 11));
    }
    let u_rep = uniform.report();
    assert!(u_rep.max_key_freq < 0.05);
    assert!(u_rep.chao1_distinct > 1000.0);
    assert!(matches!(
        u_rep.decide(0, 8 << 20, None, None),
        SkewDecision::Repartition { next_depth: 1, .. }
    ));
    // At depth=1, next_depth=2 hits MAX_RADIX_DEPTH -> ChunkedFallback.
    assert_eq!(
        u_rep.decide(1, 8 << 20, None, None),
        SkewDecision::ChunkedFallback(SkewReason::DepthLimitReached)
    );

    // 75% single hot key -> immediate SingleKeyDominance fallback before futile split.
    let mut hot = SkewDetector::new();
    let hot_hash = hash_mix64(42, 99);
    for i in 0..40_000u64 {
        let h = if i % 4 != 0 {
            hot_hash
        } else {
            hash_mix64(i, 99)
        };
        hot.observe(h);
    }
    let h_rep = hot.report();
    assert!(h_rep.max_key_freq >= 0.70, "got {}", h_rep.max_key_freq);
    assert_eq!(
        h_rep.decide(0, 8 << 20, None, None),
        SkewDecision::ChunkedFallback(SkewReason::SingleKeyDominance)
    );

    // Adversarial ordered tail skew: first 5,000 rows are all unique, followed by 50,000
    // identical hot keys. Reservoir sampling must still detect SingleKeyDominance.
    let mut tail_skew = SkewDetector::new();
    for i in 0..5_000u64 {
        tail_skew.observe(hash_mix64(i + 1_000_000, 7));
    }
    for _ in 0..50_000u64 {
        tail_skew.observe(hot_hash);
    }
    let t_rep = tail_skew.report();
    assert!(
        t_rep.max_key_freq >= 0.80,
        "reservoir sampler missed ordered tail skew: max_key_freq={}",
        t_rep.max_key_freq
    );
    assert_eq!(
        t_rep.decide(0, 8 << 20, None, None),
        SkewDecision::ChunkedFallback(SkewReason::SingleKeyDominance)
    );
}

#[test]
fn grace_two_level_radix_skew_all_standard_joins_and_cancellation_cleanup() {
    let lk = Field::new("lk", DataType::Int64, true).with_id(ColumnId(1));
    let lv = Field::new("lv", DataType::Utf8, true).with_id(ColumnId(2));
    let rk = Field::new("rk", DataType::Int64, true).with_id(ColumnId(3));
    let rv = Field::new("rv", DataType::Utf8, true).with_id(ColumnId(4));

    let left_schema = Schema::new(vec![lk.clone(), lv.clone()]);
    let right_schema = Schema::new(vec![rk.clone(), rv.clone()]);
    let joined_schema = Schema::new(vec![lk.clone(), lv.clone(), rk.clone(), rv.clone()]);

    // 75% single hot key `777` on build side + NULLs + distinct keys to exercise Chao1 skew
    // fallback.
    let pad = "p".repeat(640);
    let left_rows: Vec<Vec<ScalarValue>> = (0..180i64)
        .map(|i| {
            let k = if i % 29 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else if i % 6 == 0 {
                ScalarValue::Int64(777)
            } else {
                ScalarValue::Int64((i % 90) * 1009)
            };
            vec![k, ScalarValue::Utf8(format!("L_{i:04}"))]
        })
        .collect();
    let right_rows: Vec<Vec<ScalarValue>> = (0..1_800i64)
        .map(|i| {
            let k = if i % 31 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else if i % 4 != 0 {
                ScalarValue::Int64(777)
            } else {
                ScalarValue::Int64((i % 120) * 1009)
            };
            vec![k, ScalarValue::Utf8(format!("R_{pad}_{i:04}"))]
        })
        .collect();

    let dir = tempfile::tempdir().unwrap();
    let spill_rt: Arc<dyn SpillRuntime> =
        Arc::new(goose_io::DiskSpillRuntime::new(dir.path().to_path_buf()));
    let catalog = HashMap::new();

    for join_type in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::RightSemi,
    ] {
        let out_schema = match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => left_schema.clone(),
            JoinType::RightSemi => right_schema.clone(),
            _ => joined_schema.clone(),
        };
        let plan = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(PhysicalPlan::Values {
                schema: left_schema.clone(),
                rows: left_rows.clone(),
            }),
            right: Box::new(PhysicalPlan::Values {
                schema: right_schema.clone(),
                rows: right_rows.clone(),
            }),
            join_type,
            on: vec![(col_ref(&lk), col_ref(&rk))],
            null_equals_null: vec![false],
            filter: None,
            schema: out_schema,
            output_projection: None,
        };

        let cfg_mem = ExecutionConfig::default().with_num_drivers(2);
        let ctx_mem = ExecutionContext::local(&cfg_mem, &catalog);
        let (mem_batches, _) = execute_physical_plan(&plan, &ctx_mem).unwrap();

        let spill_limit = 1_536 * 1024;
        let tight_pool = MemoryPool::new(spill_limit);
        let cfg_spill = ExecutionConfig::default()
            .with_num_drivers(2)
            .with_batch_size(128)
            .with_memory_limit_bytes(Some(spill_limit));
        let ctx_spill = ExecutionContext::local(&cfg_spill, &catalog)
            .with_memory_pool(Arc::clone(&tight_pool))
            .with_spill_runtime(Arc::clone(&spill_rt));
        let mut stream = execute_physical_plan_stream(&plan, &ctx_spill).unwrap();
        let mut spilled_batches = Vec::new();
        for batch in &mut stream {
            spilled_batches.push(batch.unwrap());
        }
        drop(stream);

        assert_eq!(
            collect_sorted_rows(&spilled_batches),
            collect_sorted_rows(&mem_batches),
            "skewed two-level Grace spill mismatch for {join_type:?}"
        );
        assert_eq!(
            tight_pool.reserved_bytes(),
            0,
            "leaked pool reservation after {join_type:?}"
        );
    }
    assert!(spill_rt.bytes_spilled() > 0);

    // Mid-stream cancellation test on a spilled Inner join: cancelling via `cancel_handle`
    // after the first batch AND dropping another stream mid-flight must both return Cancelled
    // / stop cleanly and release 100% of MemoryPool reservations.
    let cancel_pool = MemoryPool::new(1_536 * 1024);
    let plan = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(PhysicalPlan::Values {
            schema: left_schema,
            rows: left_rows,
        }),
        right: Box::new(PhysicalPlan::Values {
            schema: right_schema,
            rows: right_rows,
        }),
        join_type: JoinType::Inner,
        on: vec![(col_ref(&lk), col_ref(&rk))],
        null_equals_null: vec![false],
        filter: None,
        schema: joined_schema,
        output_projection: None,
    };
    let cfg_cancel = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(64)
        .with_memory_limit_bytes(Some(1_536 * 1024));
    let ctx_cancel = ExecutionContext::local(&cfg_cancel, &catalog)
        .with_memory_pool(Arc::clone(&cancel_pool))
        .with_spill_runtime(Arc::clone(&spill_rt));
    let mut stream = execute_physical_plan_stream(&plan, &ctx_cancel).unwrap();
    assert!(stream.next().unwrap().is_ok());
    stream.cancel_handle().cancel();
    let mut saw_cancelled = false;
    for item in &mut stream {
        if let Err(err) = item
            && err.code == ErrorCode::Cancelled
        {
            saw_cancelled = true;
            break;
        }
    }
    drop(stream);
    assert!(saw_cancelled, "expected mid-stream cancellation error");
    assert_eq!(
        cancel_pool.reserved_bytes(),
        0,
        "mid-stream cancellation must leave pool.reserved_bytes() == 0"
    );

    let mut dropped_mid = execute_physical_plan_stream(&plan, &ctx_cancel).unwrap();
    assert!(dropped_mid.next().unwrap().is_ok());
    drop(dropped_mid);
    assert_eq!(
        cancel_pool.reserved_bytes(),
        0,
        "dropping spilled join stream mid-flight must leave pool.reserved_bytes() == 0"
    );

    // Subquery Grace spill cancellation via AtomicBool must also leave reserved_bytes() == 0.
    let subq_cancel = AtomicBool::new(true);
    let subq_pool = MemoryPool::new(1024 * 1024);
    let subq_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let subq_out_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("m", DataType::Boolean, true),
    ]));
    let b_one = make_i64_opt_batch(Arc::clone(&subq_schema), vec![vec![Some(1), Some(2)]]);
    let w_b = GracePartitionWriters::new(
        "cancel_subq_b",
        vec![col("k")],
        Arc::clone(&spill_rt),
        OperatorMetrics::new_arc(),
        0,
        4,
    )
    .with_memory_pool(Some(Arc::clone(&subq_pool)));
    w_b.write_batch(b_one.clone()).unwrap();
    let r_b = w_b.finish().unwrap();
    let w_p = GracePartitionWriters::new(
        "cancel_subq_p",
        vec![col("k")],
        Arc::clone(&spill_rt),
        OperatorMetrics::new_arc(),
        0,
        4,
    )
    .with_memory_pool(Some(Arc::clone(&subq_pool)));
    w_p.write_batch(b_one).unwrap();
    let r_p = w_p.finish().unwrap();
    let subq_src = GraceSource {
        partitions: r_b.into_iter().zip(r_p).collect(),
        join_type: JoinType::LeftMark,
        probe_schema: Arc::clone(&subq_schema),
        build_schema: subq_schema,
        output_schema: subq_out_schema,
        probe_keys: vec![col("k")].into(),
        build_keys: vec![col("k")].into(),
        null_equals_null: vec![false],
        residual_filter: None,
        output_projection: None,
        subquery_facts: None,
        metrics: OperatorMetrics::new_arc(),
        spill_runtime: spill_rt,
    };
    subq_cancel.store(true, Ordering::Release);
    let err = subq_src
        .execute_all_with_facts(
            64,
            1,
            Some(Arc::clone(&subq_pool)),
            Some(&subq_cancel),
            &FastPathSwitches::default(),
            None,
            &mut |_| Ok(()),
        )
        .expect_err("cancelled subquery Grace source must fail with Cancelled");
    assert_eq!(err.code, ErrorCode::Cancelled);
    assert_eq!(subq_pool.reserved_bytes(), 0);
}

#[expect(
    clippy::too_many_arguments,
    reason = "Test helper runs partitioned Grace spill for subquery join types and checks pool hygiene"
)]
fn run_subquery_grace_spill(
    join_type: JoinType,
    probe_batches: Vec<RowVector>,
    build_batches: Vec<RowVector>,
    probe_schema: Arc<Schema>,
    build_schema: Arc<Schema>,
    output_schema: Arc<Schema>,
    probe_keys: Vec<Expr>,
    build_keys: Vec<Expr>,
    residual_filter: Option<Expr>,
    parts: usize,
    pool_limit: usize,
) -> exn::Result<Vec<RowVector>, goose_exec::ExecError> {
    let dir = tempfile::tempdir().unwrap();
    let spill_rt: Arc<dyn SpillRuntime> =
        Arc::new(goose_io::DiskSpillRuntime::new(dir.path().to_path_buf()));
    let pool = MemoryPool::new(pool_limit);
    let metrics = OperatorMetrics::new_arc();

    let build_part_keys = grace_partition_keys(join_type, &build_keys).to_vec();
    let probe_part_keys = grace_partition_keys(join_type, &probe_keys).to_vec();

    let build_writers = GracePartitionWriters::new(
        "subq_build",
        build_part_keys,
        Arc::clone(&spill_rt),
        Arc::clone(&metrics),
        0,
        parts,
    )
    .with_memory_pool(Some(Arc::clone(&pool)));
    for b in build_batches {
        build_writers.write_batch(b)?;
    }
    let facts = build_writers.subquery_facts();
    let build_readers = build_writers.finish()?;

    let probe_writers = GracePartitionWriters::new(
        "subq_probe",
        probe_part_keys,
        Arc::clone(&spill_rt),
        Arc::clone(&metrics),
        0,
        parts,
    )
    .with_memory_pool(Some(Arc::clone(&pool)));
    for p in probe_batches {
        probe_writers.write_batch(p)?;
    }
    let probe_readers = probe_writers.finish()?;

    let source = GraceSource {
        partitions: build_readers.into_iter().zip(probe_readers).collect(),
        join_type,
        probe_schema,
        build_schema,
        output_schema,
        probe_keys: probe_keys.into(),
        build_keys: build_keys.into(),
        null_equals_null: vec![false; 2],
        residual_filter,
        output_projection: None,
        subquery_facts: Some(facts),
        metrics,
        spill_runtime: spill_rt,
    };

    let mut out = Vec::new();
    // Pass `None` as override so the test verifies `GraceSource.subquery_facts` persistence.
    let res = source.execute_all_with_facts(
        64,
        2,
        Some(Arc::clone(&pool)),
        None,
        &FastPathSwitches::default(),
        None,
        &mut |b| {
            out.push(b);
            Ok(())
        },
    );
    assert_eq!(
        pool.reserved_bytes(),
        0,
        "subquery Grace spill must leave pool.reserved_bytes() == 0 (join_type={join_type:?})"
    );
    res?;
    Ok(out)
}

fn make_i64_opt_batch(schema: Arc<Schema>, cols: Vec<Vec<Option<i64>>>) -> RowVector {
    let n = cols[0].len();
    let vecs = cols
        .into_iter()
        .map(|col_vals| {
            let mut vals = Vec::with_capacity(n);
            let mut nulls = MutableBitmap::with_capacity(n);
            let mut any_null = false;
            for v in col_vals {
                match v {
                    Some(x) => {
                        vals.push(x);
                        nulls.push(true);
                    }
                    None => {
                        vals.push(0);
                        nulls.push(false);
                        any_null = true;
                    }
                }
            }
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&vals),
                nulls: any_null.then(|| nulls.freeze()),
            })
        })
        .collect();
    RowVector::new_with_rows(schema, vecs, n).unwrap()
}

#[test]
fn subquery_grace_spill_left_mark_left_mark_in_and_single_full_semantics() {
    let probe_schema = Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, true),
        Field::new("pid", DataType::Int64, false),
    ]));
    let build_schema = Arc::new(Schema::new(vec![
        Field::new("bk", DataType::Int64, true),
        Field::new("bval", DataType::Int64, true),
    ]));
    let mark_out_schema = Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, true),
        Field::new("pid", DataType::Int64, false),
        Field::new("mark", DataType::Boolean, true),
    ]));

    let probe_batch = make_i64_opt_batch(
        Arc::clone(&probe_schema),
        vec![
            vec![Some(10), Some(20), Some(30), None, Some(40)],
            vec![Some(1), Some(2), Some(3), Some(4), Some(5)],
        ],
    );

    // 1. LeftMark (EXISTS) across 8 radix partitions.
    let build_exists = make_i64_opt_batch(
        Arc::clone(&build_schema),
        vec![
            vec![Some(10), Some(10), Some(30), None],
            vec![Some(100), Some(200), Some(300), Some(400)],
        ],
    );
    let exists_out = run_subquery_grace_spill(
        JoinType::LeftMark,
        vec![probe_batch.clone()],
        vec![build_exists.clone()],
        Arc::clone(&probe_schema),
        Arc::clone(&build_schema),
        Arc::clone(&mark_out_schema),
        vec![col("pk")],
        vec![col("bk")],
        None,
        8,
        16 * 1024 * 1024,
    )
    .unwrap();
    let got_exists = collect_sorted_rows(&exists_out);
    let mut exp_exists = vec![
        vec![
            ScalarValue::Int64(10),
            ScalarValue::Int64(1),
            ScalarValue::Boolean(true),
        ],
        vec![
            ScalarValue::Int64(20),
            ScalarValue::Int64(2),
            ScalarValue::Boolean(false),
        ],
        vec![
            ScalarValue::Int64(30),
            ScalarValue::Int64(3),
            ScalarValue::Boolean(true),
        ],
        vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(4),
            ScalarValue::Boolean(false),
        ],
        vec![
            ScalarValue::Int64(40),
            ScalarValue::Int64(5),
            ScalarValue::Boolean(false),
        ],
    ];
    exp_exists.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(got_exists, exp_exists, "LeftMark Grace spill mismatch");

    // 1b. LeftMark with residual filter (`bval > 250`): key 10 (bval=100,200) becomes false,
    //     only key 30 (bval=300) remains true.
    let residual = Expr::BinaryExpr {
        left: Box::new(col("bval")),
        op: BinaryOp::Gt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(250))),
        data_type: DataType::Boolean,
    };
    let exists_res_out = run_subquery_grace_spill(
        JoinType::LeftMark,
        vec![probe_batch.clone()],
        vec![build_exists],
        Arc::clone(&probe_schema),
        Arc::clone(&build_schema),
        Arc::clone(&mark_out_schema),
        vec![col("pk")],
        vec![col("bk")],
        Some(residual),
        8,
        16 * 1024 * 1024,
    )
    .unwrap();
    let mut exp_exists_res = vec![
        vec![
            ScalarValue::Int64(10),
            ScalarValue::Int64(1),
            ScalarValue::Boolean(false),
        ],
        vec![
            ScalarValue::Int64(20),
            ScalarValue::Int64(2),
            ScalarValue::Boolean(false),
        ],
        vec![
            ScalarValue::Int64(30),
            ScalarValue::Int64(3),
            ScalarValue::Boolean(true),
        ],
        vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(4),
            ScalarValue::Boolean(false),
        ],
        vec![
            ScalarValue::Int64(40),
            ScalarValue::Int64(5),
            ScalarValue::Boolean(false),
        ],
    ];
    exp_exists_res.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(
        collect_sorted_rows(&exists_res_out),
        exp_exists_res,
        "LeftMark with residual filter Grace spill mismatch"
    );

    // 2a. Uncorrelated LeftMarkIn (IN / NOT IN) WITH a NULL build key in another partition:
    //     non-matching probe keys (20, 40) and NULL probe MUST evaluate to NULL (UNKNOWN),
    //     while matching keys (10, 30) evaluate to true!
    let build_in_with_null = make_i64_opt_batch(
        Arc::clone(&build_schema),
        vec![
            vec![Some(10), Some(30), None],
            vec![Some(1), Some(2), Some(3)],
        ],
    );
    let in_null_out = run_subquery_grace_spill(
        JoinType::LeftMarkIn,
        vec![probe_batch.clone()],
        vec![build_in_with_null],
        Arc::clone(&probe_schema),
        Arc::clone(&build_schema),
        Arc::clone(&mark_out_schema),
        vec![col("pk")],
        vec![col("bk")],
        None,
        16,
        16 * 1024 * 1024,
    )
    .unwrap();
    let mut exp_in_null = vec![
        vec![
            ScalarValue::Int64(10),
            ScalarValue::Int64(1),
            ScalarValue::Boolean(true),
        ],
        vec![
            ScalarValue::Int64(20),
            ScalarValue::Int64(2),
            ScalarValue::Null(DataType::Boolean),
        ],
        vec![
            ScalarValue::Int64(30),
            ScalarValue::Int64(3),
            ScalarValue::Boolean(true),
        ],
        vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(4),
            ScalarValue::Null(DataType::Boolean),
        ],
        vec![
            ScalarValue::Int64(40),
            ScalarValue::Int64(5),
            ScalarValue::Null(DataType::Boolean),
        ],
    ];
    exp_in_null.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(
        collect_sorted_rows(&in_null_out),
        exp_in_null,
        "Uncorrelated LeftMarkIn with NULL build key mismatch"
    );

    // 2b. Uncorrelated LeftMarkIn WITHOUT NULL build key: non-matching -> false, NULL probe ->
    // NULL.
    let build_in_no_null = make_i64_opt_batch(
        Arc::clone(&build_schema),
        vec![vec![Some(10), Some(30)], vec![Some(1), Some(2)]],
    );
    let in_no_null_out = run_subquery_grace_spill(
        JoinType::LeftMarkIn,
        vec![probe_batch.clone()],
        vec![build_in_no_null],
        Arc::clone(&probe_schema),
        Arc::clone(&build_schema),
        Arc::clone(&mark_out_schema),
        vec![col("pk")],
        vec![col("bk")],
        None,
        16,
        16 * 1024 * 1024,
    )
    .unwrap();
    let mut exp_in_no_null = vec![
        vec![
            ScalarValue::Int64(10),
            ScalarValue::Int64(1),
            ScalarValue::Boolean(true),
        ],
        vec![
            ScalarValue::Int64(20),
            ScalarValue::Int64(2),
            ScalarValue::Boolean(false),
        ],
        vec![
            ScalarValue::Int64(30),
            ScalarValue::Int64(3),
            ScalarValue::Boolean(true),
        ],
        vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(4),
            ScalarValue::Null(DataType::Boolean),
        ],
        vec![
            ScalarValue::Int64(40),
            ScalarValue::Int64(5),
            ScalarValue::Boolean(false),
        ],
    ];
    exp_in_no_null.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(
        collect_sorted_rows(&in_no_null_out),
        exp_in_no_null,
        "Uncorrelated LeftMarkIn without NULL build key mismatch"
    );

    // 2c. Uncorrelated LeftMarkIn with EMPTY build: ALL rows including NULL probe -> false!
    let in_empty_out = run_subquery_grace_spill(
        JoinType::LeftMarkIn,
        vec![probe_batch.clone()],
        vec![],
        Arc::clone(&probe_schema),
        Arc::clone(&build_schema),
        Arc::clone(&mark_out_schema),
        vec![col("pk")],
        vec![col("bk")],
        None,
        16,
        16 * 1024 * 1024,
    )
    .unwrap();
    let mut exp_in_empty = vec![
        vec![
            ScalarValue::Int64(10),
            ScalarValue::Int64(1),
            ScalarValue::Boolean(false),
        ],
        vec![
            ScalarValue::Int64(20),
            ScalarValue::Int64(2),
            ScalarValue::Boolean(false),
        ],
        vec![
            ScalarValue::Int64(30),
            ScalarValue::Int64(3),
            ScalarValue::Boolean(false),
        ],
        vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(4),
            ScalarValue::Boolean(false),
        ],
        vec![
            ScalarValue::Int64(40),
            ScalarValue::Int64(5),
            ScalarValue::Boolean(false),
        ],
    ];
    exp_in_empty.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(
        collect_sorted_rows(&in_empty_out),
        exp_in_empty,
        "Uncorrelated LeftMarkIn with empty build mismatch"
    );

    // 2d. Correlated LeftMarkIn (domain_key + member_key) across 16 partitions:
    //     domain 1: {100, NULL} -> probe(1, 100)=true, probe(1, 999)=NULL, probe(1, NULL)=NULL
    //     domain 2: {200}       -> probe(2, 999)=false, probe(2, NULL)=NULL
    //     domain 3: empty       -> probe(3, NULL)=false, probe(3, 300)=false
    let corr_probe_schema = Arc::new(Schema::new(vec![
        Field::new("dom", DataType::Int64, false),
        Field::new("mem", DataType::Int64, true),
    ]));
    let corr_build_schema = Arc::new(Schema::new(vec![
        Field::new("bdom", DataType::Int64, false),
        Field::new("bmem", DataType::Int64, true),
    ]));
    let corr_out_schema = Arc::new(Schema::new(vec![
        Field::new("dom", DataType::Int64, false),
        Field::new("mem", DataType::Int64, true),
        Field::new("mark", DataType::Boolean, true),
    ]));
    let corr_probe = make_i64_opt_batch(
        Arc::clone(&corr_probe_schema),
        vec![
            vec![
                Some(1),
                Some(1),
                Some(1),
                Some(2),
                Some(2),
                Some(3),
                Some(3),
            ],
            vec![Some(100), Some(999), None, Some(999), None, None, Some(300)],
        ],
    );
    let corr_build = make_i64_opt_batch(
        Arc::clone(&corr_build_schema),
        vec![
            vec![Some(1), Some(1), Some(2)],
            vec![None, Some(100), Some(200)],
        ],
    );
    let corr_out = run_subquery_grace_spill(
        JoinType::LeftMarkIn,
        vec![corr_probe],
        vec![corr_build],
        corr_probe_schema,
        corr_build_schema,
        corr_out_schema,
        vec![col("dom"), col("mem")],
        vec![col("bdom"), col("bmem")],
        None,
        16,
        16 * 1024 * 1024,
    )
    .unwrap();
    let mut exp_corr = vec![
        vec![
            ScalarValue::Int64(1),
            ScalarValue::Int64(100),
            ScalarValue::Boolean(true),
        ],
        vec![
            ScalarValue::Int64(1),
            ScalarValue::Int64(999),
            ScalarValue::Null(DataType::Boolean),
        ],
        vec![
            ScalarValue::Int64(1),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Boolean),
        ],
        vec![
            ScalarValue::Int64(2),
            ScalarValue::Int64(999),
            ScalarValue::Boolean(false),
        ],
        vec![
            ScalarValue::Int64(2),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Boolean),
        ],
        vec![
            ScalarValue::Int64(3),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Boolean(false),
        ],
        vec![
            ScalarValue::Int64(3),
            ScalarValue::Int64(300),
            ScalarValue::Boolean(false),
        ],
    ];
    exp_corr.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(
        collect_sorted_rows(&corr_out),
        exp_corr,
        "Correlated LeftMarkIn Grace spill mismatch"
    );

    // 2e. Uncorrelated LeftMarkIn with a residual filter (`a.z < b.w`) MUST be rejected by
    //     both `can_grace_spill` and the defensive guard inside `SubqueryPartitionTable` /
    //     `execute_subquery_partition` so three-valued NULL/FALSE semantics are never miscomputed.
    let res_pred = Expr::BinaryExpr {
        left: Box::new(col("pid")),
        op: BinaryOp::Lt,
        right: Box::new(col("bval")),
        data_type: DataType::Boolean,
    };
    let on_uncorr = vec![(col("pk"), col("bk"))];
    let on_corr = vec![(col("pk"), col("bk")), (col("pid"), col("bval"))];
    assert!(
        can_grace_spill(
            JoinType::LeftMarkIn,
            &on_uncorr,
            None,
            &probe_schema,
            &build_schema,
            &[col("pk")],
            &[col("bk")],
        ),
        "uncorrelated LeftMarkIn without residual filter must be eligible for Grace spill"
    );
    assert!(
        !can_grace_spill(
            JoinType::LeftMarkIn,
            &on_uncorr,
            Some(&res_pred),
            &probe_schema,
            &build_schema,
            &[col("pk")],
            &[col("bk")],
        ),
        "uncorrelated LeftMarkIn WITH residual filter must be rejected by can_grace_spill"
    );
    assert!(
        can_grace_spill(
            JoinType::LeftMarkIn,
            &on_corr,
            Some(&res_pred),
            &probe_schema,
            &build_schema,
            &[col("pk"), col("pid")],
            &[col("bk"), col("bval")],
        ),
        "correlated LeftMarkIn with residual filter remains eligible (partitioned on domain key)"
    );
    let build_in_res = make_i64_opt_batch(
        Arc::clone(&build_schema),
        vec![vec![Some(10), None], vec![Some(100), Some(200)]],
    );
    let uncorr_res_err = run_subquery_grace_spill(
        JoinType::LeftMarkIn,
        vec![probe_batch.clone()],
        vec![build_in_res],
        Arc::clone(&probe_schema),
        Arc::clone(&build_schema),
        Arc::clone(&mark_out_schema),
        vec![col("pk")],
        vec![col("bk")],
        Some(res_pred),
        8,
        16 * 1024 * 1024,
    )
    .expect_err("direct Grace spill of uncorrelated LeftMarkIn + residual filter must error");
    assert!(
        uncorr_res_err
            .to_string()
            .contains("Uncorrelated LeftMarkIn with residual filter"),
        "unexpected error for uncorrelated LeftMarkIn + residual: {uncorr_res_err}"
    );

    // 3a. Single join (scalar subquery) with <= 1 match per probe key (including NULLs & misses).
    let single_build_schema = Arc::new(Schema::new(vec![
        Field::new("bval", DataType::Int64, true),
        Field::new("bk", DataType::Int64, true),
    ]));
    let single_out_schema = Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, true),
        Field::new("pid", DataType::Int64, false),
        Field::new("scalar", DataType::Int64, true),
    ]));
    let build_single_ok = make_i64_opt_batch(
        Arc::clone(&single_build_schema),
        vec![vec![Some(1000), Some(3000)], vec![Some(10), Some(30)]],
    );
    let single_ok_out = run_subquery_grace_spill(
        JoinType::Single,
        vec![probe_batch.clone()],
        vec![build_single_ok],
        Arc::clone(&probe_schema),
        Arc::clone(&single_build_schema),
        Arc::clone(&single_out_schema),
        vec![col("pk")],
        vec![col("bk")],
        None,
        8,
        16 * 1024 * 1024,
    )
    .unwrap();
    let mut exp_single = vec![
        vec![
            ScalarValue::Int64(10),
            ScalarValue::Int64(1),
            ScalarValue::Int64(1000),
        ],
        vec![
            ScalarValue::Int64(20),
            ScalarValue::Int64(2),
            ScalarValue::Null(DataType::Int64),
        ],
        vec![
            ScalarValue::Int64(30),
            ScalarValue::Int64(3),
            ScalarValue::Int64(3000),
        ],
        vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(4),
            ScalarValue::Null(DataType::Int64),
        ],
        vec![
            ScalarValue::Int64(40),
            ScalarValue::Int64(5),
            ScalarValue::Null(DataType::Int64),
        ],
    ];
    exp_single.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(
        collect_sorted_rows(&single_ok_out),
        exp_single,
        "Single join Grace spill mismatch"
    );

    // 3b. Single join duplicate detection across partitions AND across separate chunks in
    //     `chunked_subquery_join`: MUST return "Scalar subquery returned more than one row".
    let build_single_dup = make_i64_opt_batch(
        Arc::clone(&single_build_schema),
        vec![vec![Some(1000), Some(1001)], vec![Some(10), Some(10)]],
    );
    let dup_err = run_subquery_grace_spill(
        JoinType::Single,
        vec![probe_batch.clone()],
        vec![build_single_dup],
        Arc::clone(&probe_schema),
        Arc::clone(&single_build_schema),
        Arc::clone(&single_out_schema),
        vec![col("pk")],
        vec![col("bk")],
        None,
        8,
        16 * 1024 * 1024,
    )
    .expect_err("Single join with duplicate matching build rows must fail");
    assert!(
        dup_err.to_string().contains("more than one row"),
        "unexpected Single error: {dup_err}"
    );

    // 3c. Cross-chunk duplicate detection in `chunked_subquery_join`: key 10 appears once in
    //     build frame 0 and once in build frame 1 under a tight pool forcing 2 build chunks.
    let dir = tempfile::tempdir().unwrap();
    let spill_rt: Arc<dyn SpillRuntime> =
        Arc::new(goose_io::DiskSpillRuntime::new(dir.path().to_path_buf()));
    let mut bw = spill_rt.create_spill_file("single_chunk_b").unwrap();
    let pad = "s".repeat(200);
    let chunk_b_schema = Arc::new(Schema::new(vec![
        Field::new("bval", DataType::Utf8, true),
        Field::new("bk", DataType::Int64, true),
    ]));
    let chunk_out_schema = Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, true),
        Field::new("pid", DataType::Int64, false),
        Field::new("scalar", DataType::Utf8, true),
    ]));
    for frame in 0..2 {
        let mut sv = StringViewBuilder::with_capacity(200);
        let mut bk = Vec::with_capacity(200);
        for i in 0..200i64 {
            sv.append_str(&format!("v_{frame}_{pad}_{i}"));
            bk.push(if i == 0 {
                10
            } else {
                10_000 + frame * 1000 + i
            });
        }
        let b = RowVector::new_with_rows(
            Arc::clone(&chunk_b_schema),
            vec![
                Vector::Flat(sv.finish()),
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&bk),
                    nulls: None,
                }),
            ],
            200,
        )
        .unwrap();
        bw.write_batch(&b).unwrap();
    }
    let b_reader = bw.finish().unwrap();
    let mut pw = spill_rt.create_spill_file("single_chunk_p").unwrap();
    pw.write_batch(&probe_batch).unwrap();
    let p_reader = pw.finish().unwrap();

    let chunk_pool = MemoryPool::new(220 * 1024);
    let source = GraceSource {
        partitions: vec![],
        join_type: JoinType::Single,
        probe_schema: Arc::clone(&probe_schema),
        build_schema: chunk_b_schema,
        output_schema: chunk_out_schema,
        probe_keys: vec![col("pk")].into(),
        build_keys: vec![col("bk")].into(),
        null_equals_null: vec![false],
        residual_filter: None,
        output_projection: None,
        subquery_facts: Some(SubqueryGraceFacts {
            build_is_empty: false,
            build_has_null: false,
        }),
        metrics: OperatorMetrics::new_arc(),
        spill_runtime: spill_rt,
    };
    let params = GraceJoinParams {
        plan: &source,
        batch_size: 64,
        drivers: 1,
        memory_pool: Some(Arc::clone(&chunk_pool)),
        cancelled: None,
        parent_cancelled: None,
        fast_paths: &FastPathSwitches::default(),
    };
    let chunk_err = chunked_subquery_join(
        &*b_reader,
        &*p_reader,
        &params,
        Some(SubqueryGraceFacts {
            build_is_empty: false,
            build_has_null: false,
        }),
        &mut |_| Ok(()),
    )
    .expect_err("cross-chunk Single duplicate must error");
    assert!(
        chunk_err.to_string().contains("more than one row"),
        "unexpected cross-chunk Single error: {chunk_err}"
    );
    assert_eq!(chunk_pool.reserved_bytes(), 0);
}

#[test]
fn level2_uniform_repartition_runs_in_memory_hash_join_not_chunked_fallback() {
    // Construct a single Level-1 partition whose uniform build rows (~700 KiB) exceed the
    // 480 KiB pool budget (forcing Level-2 radix repartitioning at depth=1), while every
    // Level-2 sub-partition fits comfortably in RAM and must execute via in-memory Level-2
    // hash joins rather than falling back to chunked_join.
    let dir = tempfile::tempdir().unwrap();
    let spill_rt: Arc<dyn SpillRuntime> =
        Arc::new(goose_io::DiskSpillRuntime::new(dir.path().to_path_buf()));

    let build_schema = Arc::new(Schema::new(vec![
        Field::new("bk", DataType::Int64, false),
        Field::new("bpad", DataType::Utf8, false),
    ]));
    let probe_schema = Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, false),
        Field::new("pv", DataType::Int64, false),
    ]));
    let out_schema = Arc::new(probe_schema.merge(&build_schema));

    let pad = "u".repeat(300);
    let mut bw = spill_rt.create_spill_file("l1_uniform_build").unwrap();
    let build_rows = 2_000usize;
    for chunk in (0..build_rows).step_by(200) {
        let len = (build_rows - chunk).min(200);
        let mut bk = Vec::with_capacity(len);
        let mut sv = StringViewBuilder::with_capacity(len);
        for i in chunk..chunk + len {
            bk.push((i as i64) * 1009 + 7);
            sv.append_str(&format!("{pad}_{i:05}"));
        }
        let batch = RowVector::new_with_rows(
            Arc::clone(&build_schema),
            vec![
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&bk),
                    nulls: None,
                }),
                Vector::Flat(sv.finish()),
            ],
            len,
        )
        .unwrap();
        bw.write_batch(&batch).unwrap();
    }
    let build_reader = bw.finish().unwrap();

    let mut pw = spill_rt.create_spill_file("l1_uniform_probe").unwrap();
    let probe_rows = 400usize;
    let pk: Vec<i64> = (0..probe_rows as i64).map(|i| (i * 5) * 1009 + 7).collect();
    let pv: Vec<i64> = (0..probe_rows as i64).collect();
    let probe_batch = RowVector::new_with_rows(
        Arc::clone(&probe_schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&pk),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&pv),
                nulls: None,
            }),
        ],
        probe_rows,
    )
    .unwrap();
    pw.write_batch(&probe_batch).unwrap();
    let probe_reader = pw.finish().unwrap();

    // 480 KiB pool: smaller than the ~700 KiB Level-1 build partition, but plenty for each
    // Level-2 child to build an in-memory HashJoinTable.
    let pool = MemoryPool::new(480 * 1024);
    let source = GraceSource {
        partitions: vec![],
        join_type: JoinType::Inner,
        probe_schema: Arc::clone(&probe_schema),
        build_schema: Arc::clone(&build_schema),
        output_schema: out_schema,
        probe_keys: vec![col("pk")].into(),
        build_keys: vec![col("bk")].into(),
        null_equals_null: vec![false],
        residual_filter: None,
        output_projection: None,
        subquery_facts: None,
        metrics: OperatorMetrics::new_arc(),
        spill_runtime: spill_rt,
    };
    let params = GraceJoinParams {
        plan: &source,
        batch_size: 256,
        drivers: 1,
        memory_pool: Some(Arc::clone(&pool)),
        cancelled: None,
        parent_cancelled: None,
        fast_paths: &FastPathSwitches::default(),
    };

    reset_level2_in_memory_join_count();
    let mut matched_rows = 0usize;
    execute_single_partition(
        Some(build_reader),
        Some(probe_reader),
        0,
        false,
        &params,
        &mut |b| {
            matched_rows += b.active_rows();
            Ok(())
        },
    )
    .unwrap();

    assert_eq!(matched_rows, probe_rows);
    assert!(
        level2_in_memory_join_count() >= 2,
        "uniform Level-1 overflow must execute Level-2 sub-partitions in memory (got {} Level-2 in-memory joins)",
        level2_in_memory_join_count()
    );
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn composite_key_local_bloom_filters_high_joint_selectivity_and_bypasses_high_match_joins() {
    // Build 16,384 composite `(k1, k2)` rows where k1 in 0..128 and k2 = (k1 * 7) % 128
    // (so BOTH k1 and k2 individually span 0..128 with 100% single-column overlap, while
    // random `(k1, k2)` pairs only match ~1/128 < 1%!).
    let build_n = 16_384usize;
    let build_schema = Arc::new(Schema::new(vec![
        Field::new("bk1", DataType::Int64, false),
        Field::new("bk2", DataType::Int64, false),
        Field::new("bv", DataType::Int64, false),
    ]));
    let probe_schema = Arc::new(Schema::new(vec![
        Field::new("pk1", DataType::Int64, false),
        Field::new("pk2", DataType::Int64, false),
    ]));
    let combined_schema = Arc::new(probe_schema.merge(&build_schema));

    let mut bk1 = Vec::with_capacity(build_n);
    let mut bk2 = Vec::with_capacity(build_n);
    let mut bv = Vec::with_capacity(build_n);
    for i in 0..build_n as i64 {
        let a = i % 1024;
        let b = (a * 13 + 7) % 1024;
        bk1.push(a);
        bk2.push(b);
        bv.push(i);
    }
    let build_batch = RowVector::new_with_rows(
        Arc::clone(&build_schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&bk1),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&bk2),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&bv),
                nulls: None,
            }),
        ],
        build_n,
    )
    .unwrap();

    // 1. High joint selectivity probe: 32,768 rows where k1 covers 0..1024 and k2 covers 0..1024
    //    (100% individual match rate!) yet only ~1/1024 match jointly.
    let probe_n = 32_768usize;
    let mut pk1 = Vec::with_capacity(probe_n);
    let mut pk2 = Vec::with_capacity(probe_n);
    for i in 0..probe_n as i64 {
        let a = i % 1024;
        // Hit on 1 in 256 rows; otherwise pick a k2 that exists in build under a different k1.
        let b = if i % 256 == 0 {
            (a * 13 + 7) % 1024
        } else {
            ((a + 1 + (i % 7)) * 13 + 7) % 1024
        };
        pk1.push(a);
        pk2.push(b);
    }
    let probe_batch = RowVector::new_with_rows(
        Arc::clone(&probe_schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&pk1),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&pk2),
                nulls: None,
            }),
        ],
        probe_n,
    )
    .unwrap();

    let pool = MemoryPool::new(128 * 1024 * 1024);
    let table = HashJoinTable::build_with_drivers_and_pool(
        vec![build_batch.clone()],
        Arc::clone(&build_schema),
        &[col("bk1"), col("bk2")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
        4,
        Some(Arc::clone(&pool)),
        &[false, false],
    )
    .unwrap();
    let bloom = table
        .composite_bloom()
        .expect("multi-column build >= 1024 rows must construct local CompositeBloomFilter");
    assert!(!bloom.is_bypassed());

    let spec = ProbeSpec {
        probe_keys: &[col("pk1"), col("pk2")],
        residual_filter: None,
        output_schema: &combined_schema,
        output_projection: None,
        batch_size: 4096,
    };
    let mut out_rows = 0usize;
    let mut scratch = JoinProbeScratch::default();
    for off in (0..probe_n).step_by(4096) {
        let slice = probe_batch.slice(off, 4096);
        table
            .probe_with_scratch(&slice, &spec, &mut scratch, |b| {
                out_rows += b.active_rows();
                Ok(())
            })
            .unwrap();
    }
    // 32768 / 256 = 128 matching probe rows × 16 duplicates per (a, b) = 2048 output rows.
    assert_eq!(out_rows, (probe_n / 256) * (build_n / 1024));
    assert!(
        !bloom.is_bypassed(),
        "high-selectivity composite join must keep CompositeBloomFilter active"
    );
    assert_eq!(bloom.probes_seen(), probe_n as u64);
    assert!(
        bloom.probes_passed() < (probe_n as u64) / 20,
        "CompositeBloomFilter should reject >95% of non-matching composite pairs: passed={} / {}",
        bloom.probes_passed(),
        bloom.probes_seen()
    );

    // 2. High match-rate probe: 49,152 rows all matching build composite keys -> adaptive
    //    circuit-breaker MUST trip bypass right after warmup (16,384 rows).
    let match_n = 49_152usize;
    let mut mk1 = Vec::with_capacity(match_n);
    let mut mk2 = Vec::with_capacity(match_n);
    for i in 0..match_n as i64 {
        let a = i % 1024;
        mk1.push(a);
        mk2.push((a * 13 + 7) % 1024);
    }
    let match_batch = RowVector::new_with_rows(
        Arc::clone(&probe_schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&mk1),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&mk2),
                nulls: None,
            }),
        ],
        match_n,
    )
    .unwrap();

    let table_hi = HashJoinTable::build_with_drivers_and_pool(
        vec![build_batch],
        Arc::clone(&build_schema),
        &[col("bk1"), col("bk2")],
        JoinType::LeftSemi,
        Some(&[]),
        OperatorMetrics::new_arc(),
        4,
        Some(Arc::clone(&pool)),
        &[false, false],
    )
    .unwrap();
    let bloom_hi = table_hi.composite_bloom().unwrap();
    let semi_spec = ProbeSpec {
        probe_keys: &[col("pk1"), col("pk2")],
        residual_filter: None,
        output_schema: &probe_schema,
        output_projection: None,
        batch_size: 4096,
    };
    let mut semi_rows = 0usize;
    for off in (0..match_n).step_by(4096) {
        let slice = match_batch.slice(off, 4096);
        table_hi
            .probe_with_scratch(&slice, &semi_spec, &mut scratch, |b| {
                semi_rows += b.active_rows();
                Ok(())
            })
            .unwrap();
    }
    assert_eq!(semi_rows, match_n);
    assert!(
        bloom_hi.is_bypassed(),
        "low-selectivity high-match join must trip adaptive CompositeBloomFilter bypass"
    );
    assert!(
        bloom_hi.probes_seen() >= COMPOSITE_BLOOM_WARMUP_ROWS
            && bloom_hi.probes_seen() < match_n as u64,
        "bypass must stop evaluating Bloom after warmup: seen={} total={match_n}",
        bloom_hi.probes_seen()
    );

    drop(table);
    drop(table_hi);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
#[ignore = "Release microbenchmark for 64B WC radix scatter and composite-key Bloom filter"]
fn bench_radix_scatter_and_composite_bloom_release() {
    use goose_ir::GlobalContext;

    // 1. 64-way radix index scatter: 64B WC RadixIndexScatter vs unbuffered direct push (2M rows).
    let n = 2_000_000usize;
    let hashes: Vec<u64> = (0..n as u64)
        .map(|i| hash_mix64(i, DEFAULT_HASH_SEED))
        .collect();
    let iters = 7usize;

    let mut naive_times = Vec::with_capacity(iters);
    let mut wc_times = Vec::with_capacity(iters);
    let mut wc = RadixIndexScatter::new(LEVEL1_FANOUT);

    for _ in 0..iters {
        let t0 = GlobalContext::current().monotonic_ns();
        let mut counts = vec![0usize; LEVEL1_FANOUT];
        let mut parts = vec![0usize; n];
        for (i, &h) in hashes.iter().enumerate() {
            let p = radix_partition(h, 0, LEVEL1_FANOUT);
            parts[i] = p;
            counts[p] += 1;
        }
        let mut buckets: Vec<Vec<u32>> = counts.into_iter().map(Vec::with_capacity).collect();
        for (row, p) in parts.into_iter().enumerate() {
            buckets[p].push(row as u32);
        }
        let dt_naive = GlobalContext::current().monotonic_ns().saturating_sub(t0);
        std::hint::black_box(&buckets);
        naive_times.push(dt_naive as f64 / 1e6);

        let t1 = GlobalContext::current().monotonic_ns();
        let wc_buckets = wc.scatter(&hashes, 0, None);
        let dt_wc = GlobalContext::current().monotonic_ns().saturating_sub(t1);
        assert_eq!(wc_buckets.len(), LEVEL1_FANOUT);
        std::hint::black_box(&wc_buckets);
        wc_times.push(dt_wc as f64 / 1e6);
    }
    naive_times.sort_by(f64::total_cmp);
    wc_times.sort_by(f64::total_cmp);
    let med_naive = naive_times[iters / 2];
    let med_wc = wc_times[iters / 2];
    eprintln!(
        "BENCH_RADIX_SCATTER_64W_2M: naive={med_naive:.2}ms wc64b={med_wc:.2}ms speedup={:.2}x",
        med_naive / med_wc
    );

    // 2. Multi-column composite-key local Bloom filter (2M DRAM-resident build × 2M probe).
    let build_n = 2_000_000usize;
    let probe_n = 2_000_000usize;
    let build_schema = Arc::new(Schema::new(vec![
        Field::new("bk1", DataType::Int64, false),
        Field::new("bk2", DataType::Int64, false),
        Field::new("bv", DataType::Int64, false),
    ]));
    let probe_schema = Arc::new(Schema::new(vec![
        Field::new("pk1", DataType::Int64, false),
        Field::new("pk2", DataType::Int64, false),
    ]));
    let combined_schema = Arc::new(probe_schema.merge(&build_schema));

    let bk1: Vec<i64> = (0..build_n as i64).map(|i| i % 8192).collect();
    let bk2: Vec<i64> = (0..build_n as i64)
        .map(|i| (i % 8192) * 256 + (i / 8192))
        .collect();
    let bv: Vec<i64> = (0..build_n as i64).collect();
    let build_batch = RowVector::new_with_rows(
        Arc::clone(&build_schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&bk1),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&bk2),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&bv),
                nulls: None,
            }),
        ],
        build_n,
    )
    .unwrap();

    // High joint selectivity (~0.5% match rate) with 100% single-column overlap on BOTH pk1 and
    // pk2.
    let pk1: Vec<i64> = (0..probe_n as i64).map(|i| i % 8192).collect();
    let pk2: Vec<i64> = (0..probe_n as i64)
        .map(|i| {
            let a = i % 8192;
            if i % 200 == 0 {
                a * 256
            } else {
                // Valid bk2 value belonging to a different bk1 -> passes single-col domain bounds,
                // guaranteed disjoint from bk1=a (since i/8192 < 245 < 256).
                ((a + 1 + (i % 17)) % 8192) * 256 + (i % 240)
            }
        })
        .collect();
    let probe_batch = RowVector::new_with_rows(
        Arc::clone(&probe_schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&pk1),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&pk2),
                nulls: None,
            }),
        ],
        probe_n,
    )
    .unwrap();

    let table_bloom = HashJoinTable::build_with_drivers_and_pool(
        vec![build_batch.clone()],
        Arc::clone(&build_schema),
        &[col("bk1"), col("bk2")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
        4,
        None,
        &[false, false],
    )
    .unwrap();
    // Force a baseline table with identical layout but bypassed Bloom for exact A/B.
    let table_no_bloom = HashJoinTable::build_with_drivers_and_pool(
        vec![build_batch],
        Arc::clone(&build_schema),
        &[col("bk1"), col("bk2")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
        4,
        None,
        &[false, false],
    )
    .unwrap();
    table_no_bloom
        .composite_bloom()
        .unwrap()
        .record_batch(COMPOSITE_BLOOM_WARMUP_ROWS, COMPOSITE_BLOOM_WARMUP_ROWS);
    assert!(table_no_bloom.composite_bloom().unwrap().is_bypassed());

    let spec = ProbeSpec {
        probe_keys: &[col("pk1"), col("pk2")],
        residual_filter: None,
        output_schema: &combined_schema,
        output_projection: None,
        batch_size: 4096,
    };
    let mut bloom_times = Vec::with_capacity(iters);
    let mut nobloom_times = Vec::with_capacity(iters);
    let mut scratch = JoinProbeScratch::default();

    for _ in 0..iters {
        let mut r1 = 0usize;
        let t0 = GlobalContext::current().monotonic_ns();
        for off in (0..probe_n).step_by(4096) {
            let slice = probe_batch.slice(off, 4096.min(probe_n - off));
            table_no_bloom
                .probe_with_scratch(&slice, &spec, &mut scratch, |b| {
                    r1 += b.active_rows();
                    Ok(())
                })
                .unwrap();
        }
        let dt_nb = GlobalContext::current().monotonic_ns().saturating_sub(t0);
        nobloom_times.push(dt_nb as f64 / 1e6);

        let mut r2 = 0usize;
        let t1 = GlobalContext::current().monotonic_ns();
        for off in (0..probe_n).step_by(4096) {
            let slice = probe_batch.slice(off, 4096.min(probe_n - off));
            table_bloom
                .probe_with_scratch(&slice, &spec, &mut scratch, |b| {
                    r2 += b.active_rows();
                    Ok(())
                })
                .unwrap();
        }
        let dt_b = GlobalContext::current().monotonic_ns().saturating_sub(t1);
        assert_eq!(r1, r2);
        bloom_times.push(dt_b as f64 / 1e6);
    }
    bloom_times.sort_by(f64::total_cmp);
    nobloom_times.sort_by(f64::total_cmp);
    let med_nb = nobloom_times[iters / 2];
    let med_b = bloom_times[iters / 2];
    let bf = table_bloom.composite_bloom().unwrap();
    eprintln!(
        "BENCH_COMPOSITE_BLOOM_2Mx2M: no_bloom={med_nb:.2}ms bloom={med_b:.2}ms speedup={:.2}x reject_rate={:.2}%",
        med_nb / med_b,
        (1.0 - bf.probes_passed() as f64 / bf.probes_seen().max(1) as f64) * 100.0
    );
}
