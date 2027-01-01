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
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::ext::MemoryPoolTestExt;
use goose_exec::test_utils::ext::MemoryReservationTestExt;
use goose_exec::test_utils::memory_pool::*;
use goose_exec::test_utils::operators::ie_join::build_r2_index;
use goose_exec::test_utils::spill_arbiter::SpillArbiter;
use goose_ir::runtime::SimConfig;
use goose_ir::runtime::SimRuntime;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalMemoryScope;
use goose_vector::eval_memory::EvalScratchGuard;

fn watermark(metrics: &OperatorMetrics) -> (u64, u64) {
    let snapshot = metrics.snapshot();
    (snapshot.active_reserved_bytes, snapshot.peak_reserved_bytes)
}

#[test]
fn operator_scratch_inherits_the_owner_without_a_second_budget() {
    let query = MemoryPool::new(100);
    let scan = OperatorMetrics::new_arc();
    let join = OperatorMetrics::new_arc();
    let mut stage = MemoryReservation::for_operator(Some(query.clone()), "stage", &scan);
    let mut decoder = MemoryReservation::new(stage.pool().cloned(), "decoder");
    let mut build = MemoryReservation::for_operator(stage.pool().cloned(), "build", &join);
    stage.try_grow(40).unwrap();
    decoder.try_grow(60).unwrap();
    assert_eq!(watermark(&scan), (100, 100));
    build.take_charge(&mut decoder, 60).unwrap();
    assert_eq!(query.peak_bytes(), 100);
    assert_eq!(watermark(&scan), (40, 100));
    assert_eq!(watermark(&join), (60, 60));
    let build_pool = build.pool().unwrap().child(16);
    let mut bounded = MemoryReservation::new(Some(build_pool), "build directory");
    assert!(bounded.try_grow(1).is_err());
    assert_eq!(watermark(&join), (60, 60));
    decoder.take_charge(&mut build, 16).unwrap();
    decoder.clear();
    bounded.try_grow(16).unwrap();
    assert_eq!(watermark(&join), (60, 60));
    drop((bounded, build, decoder, stage));
    assert_eq!(query.reserved_bytes(), 0);
    assert_eq!(watermark(&scan), (0, 100));
    assert_eq!(watermark(&join), (0, 60));
}

#[test]
fn operator_peaks_follow_committed_charges_and_transfers() {
    let pool = MemoryPool::new(100);
    let join = OperatorMetrics::new_arc();
    let agg = OperatorMetrics::new_arc();
    let lease = |metrics| MemoryReservation::for_operator(Some(pool.clone()), "state", metrics);
    let mut left = lease(&join);
    let mut right = lease(&agg);
    let mut scratch = lease(&join);
    left.try_resize(54).unwrap();
    scratch.try_resize(26).unwrap();
    assert_eq!(watermark(&join), (80, 80));
    assert!(right.take_charge(&mut left, 75).is_err());
    assert_eq!(watermark(&join), (80, 80));
    assert_eq!(watermark(&agg), (0, 0));
    right.take_charge(&mut left, 70).unwrap();
    assert_eq!(watermark(&join), (26, 80));
    assert_eq!(watermark(&agg), (70, 70));
    right.shrink(8);
    left.take_charge(&mut scratch, 18).unwrap();
    assert_eq!(watermark(&join), (26, 80));
    assert_eq!(watermark(&agg), (62, 70));
    drop((left, right, scratch));
    assert_eq!(watermark(&join), (0, 80));
    assert_eq!(watermark(&agg), (0, 70));
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn last_shared_reader_releases_the_original_operators_slab_charge() {
    let pool = MemoryPool::new(100);
    let source = OperatorMetrics::new_arc();
    let sink = OperatorMetrics::new_arc();
    let mut decoded = MemoryReservation::for_operator(Some(pool.clone()), "scan", &source);
    let mut retained = MemoryReservation::for_operator(Some(pool.clone()), "window", &sink);
    let slabs = SharedSlabs::from_iter([((1, 80), 80)]);
    decoded.resize_state(20, slabs.clone()).unwrap();
    assert!(decoded.resize_state(21, slabs.clone()).is_err());
    retained
        .charge_batch(12, slabs, Some(&mut decoded))
        .unwrap();
    assert_eq!(watermark(&source), (88, 100));
    assert_eq!(watermark(&sink), (12, 12));
    decoded.clear();
    assert_eq!(watermark(&source), (80, 100));
    assert!(
        retained
            .resize_state(21, SharedSlabs::from_iter([((2, 80), 80)]))
            .is_err()
    );
    assert_eq!(watermark(&source), (80, 100));
    assert_eq!(watermark(&sink), (12, 12));
    retained
        .resize_state(20, SharedSlabs::from_iter([((2, 80), 80)]))
        .unwrap();
    assert_eq!(watermark(&source), (0, 100));
    assert_eq!(watermark(&sink), (100, 100));
    retained
        .resize_state(1, SharedSlabs::from_iter([((3, 99), 99)]))
        .unwrap();
    assert_eq!(watermark(&sink), (100, 100));
    drop(retained);
    assert_eq!(watermark(&sink), (0, 100));
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn operator_credit_includes_reserved_slack_and_concurrent_drivers() {
    let pool = MemoryPool::new(64 << 20);
    let owner = OperatorMetrics::new_arc();
    let barrier = std::sync::Barrier::new(4);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let mut state =
                    MemoryReservation::for_operator(Some(pool.clone()), "build", &owner);
                for _ in 0..40 {
                    state.try_grow(4096).unwrap();
                }
                barrier.wait();
                let charged = pool.reserved_bytes() as u64;
                assert_eq!(watermark(&owner), (charged, charged));
                barrier.wait();
                state.clear();
            });
        }
    });
    assert_eq!(watermark(&owner), (0, pool.peak_bytes() as u64));
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn ie_join_rejects_unfunded_secondary_index() {
    let key = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[1]),
        nulls: None,
    };
    // Fail first on the two indices and then on the active bitmap.
    for limit in [1, 8] {
        let pool = MemoryPool::new(limit);
        let err = build_r2_index(&key, 1, Some(pool.clone())).err().unwrap();
        assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn variant_null_requires_slot_admission() {
    let pool = MemoryPool::new(1);
    let _scope = pool.enter_eval_memory_scope().unwrap();
    let mut builder = VariantVectorBuilder::try_with_capacity(0).unwrap();
    builder.append_null();
    assert_eq!(builder.allocated_bytes(), 0);
    assert_eq!(
        builder.try_finish().unwrap_err().code,
        goose_ir::ErrorCode::MemoryLimitExceeded
    );
}

#[test]
fn nested_admission_uses_the_transferred_scope_even_when_another_pool_is_active() {
    for same_pool in [true, false] {
        let a = MemoryPool::new(64);
        let b = MemoryPool::new(64);
        let outer = a.enter_eval_memory_scope().unwrap();
        let inner = b.enter_eval_memory_scope().unwrap();
        for scope in [&outer, &inner] {
            let mut guard = EvalScratchGuard::default();
            guard.try_reserve_in(Some(scope), 64).unwrap();
            guard.transfer_to_scope();
        }
        let target = if same_pool { &a } else { &b };
        let mut reservation = MemoryReservation::new(Some(target.clone()), "nested");
        let result = reservation.absorb_eval_scope_resize(Some(outer), 64);
        if same_pool {
            result.unwrap();
        } else {
            assert_eq!(
                result.unwrap_err().code,
                goose_ir::ErrorCode::MemoryLimitExceeded
            );
        }
        assert_eq!(a.reserved_bytes(), reservation.bytes());
        assert_eq!(b.reserved_bytes(), 64);
        assert!(goose_vector::eval_memory::try_reserve_eval_bytes(1).is_err());
        drop((reservation, inner));
        assert!(!goose_vector::eval_memory::is_active());
        assert_eq!((a.reserved_bytes(), b.reserved_bytes()), (0, 0));
    }
}

#[test]
fn dictionary_hash_scratch_obeys_explicit_scope_without_entering_it() {
    let values = Vector::from_scalars(
        &goose_ir::DataType::Int64,
        &[
            goose_ir::ScalarValue::Int64(42),
            goose_ir::ScalarValue::Int64(7),
        ],
    )
    .unwrap();
    let dict =
        Vector::from_dictionary(AlignedBuffer::from_slice(&[1, 0, 1, 1]), values, None).unwrap();
    let mut expected = [0; 4];
    goose_function::hash_vector(&Vector::Flat(dict.to_flat()), &mut expected, false);
    for limit in [15, 16] {
        let pool = MemoryPool::new(limit);
        let scope = EvalMemoryScope::new(pool.clone());
        let mut actual = [0; 4];
        goose_function::kernels::hash_key_column_scoped(&dict, &mut actual, 0, 1, Some(&scope));
        assert_eq!(actual, expected);
        assert_eq!(pool.peak_bytes(), if limit < 16 { 0 } else { 16 });
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn late_scratch_transfer_releases_reservation() {
    let pool = MemoryPool::new(64);
    let scope = pool.enter_eval_memory_scope().unwrap();
    let mut guard = EvalScratchGuard::default();
    guard.try_reserve_total(64).unwrap();
    drop(scope);
    assert_eq!(pool.reserved_bytes(), 64);
    guard.transfer_to_scope();
    drop(guard);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn small_bigint_charges_full_slab() {
    let pool = MemoryPool::new(512);
    let values = AlignedBuffer::from_slice(&[42i64]);
    let mut slabs = SharedSlabs::default();
    values.visit_allocation(&mut |id, bytes| {
        slabs.insert((id, bytes), bytes);
    });
    let mut lease = MemoryReservation::new(Some(pool.clone()), "BIGINT");
    lease.sync_shared_slabs(slabs).unwrap();
    assert_eq!(pool.reserved_bytes(), 512);
    drop(lease);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn a_child_leaves_headroom_without_bypassing_the_shared_limit() {
    let stage = MemoryPool::new(100);
    let operators = stage.child(75);
    let mut state = MemoryReservation::new(Some(operators.clone()), "state");
    state.try_grow(75).unwrap();
    assert!(state.try_grow(1).is_err());
    let mut decode = MemoryReservation::new(Some(stage.clone()), "decode");
    decode.try_grow(25).unwrap();
    assert!(decode.try_grow(1).is_err());
    drop(state);
    decode.try_grow(50).unwrap();
    assert!(operators.try_reserve(26, "state").is_err());
    assert_eq!(operators.reserved_bytes(), 0);
    operators.try_reserve(25, "state").unwrap();
    drop(operators);
    assert_eq!(stage.reserved_bytes(), 75);
    drop(decode);
    assert_eq!(stage.reserved_bytes(), 0);
    assert_eq!(stage.peak_bytes(), 100);
}

#[test]
fn memory_reservation_enforces_limit_and_releases_on_drop() {
    let pool = MemoryPool::new(1024);
    {
        let mut r1 = MemoryReservation::new(Some(Arc::clone(&pool)), "OpA");
        let mut r2 = MemoryReservation::new(Some(Arc::clone(&pool)), "OpB");
        r1.try_grow(600).unwrap();
        r2.try_grow(400).unwrap();
        assert_eq!(pool.reserved_bytes(), 1000);
        assert_eq!(pool.peak_bytes(), 1000);

        let err = r2.try_grow(100).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert_eq!(pool.reserved_bytes(), 1000);

        r1.try_resize(200).unwrap();
        assert_eq!(pool.reserved_bytes(), 600);
        r2.try_grow(400).unwrap();
        assert_eq!(pool.reserved_bytes(), 1000);
    }
    assert_eq!(pool.reserved_bytes(), 0);
    assert_eq!(pool.peak_bytes(), 1000);
}
#[test]
fn separate_queries_share_container_capacity_and_roll_back_failed_growth() {
    let host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(2560))
        .build();
    let _host = host.enter();
    let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&host));
    let first = MemoryPool::for_host(1024, Arc::clone(&host));
    let second = MemoryPool::for_host(usize::MAX, Arc::clone(&host));
    let mut a = MemoryReservation::new(Some(first), "a");
    let mut b = MemoryReservation::new(Some(second), "b");
    a.try_grow(1024).unwrap();
    assert!(a.try_grow(1).is_err());
    b.try_grow(1024).unwrap();
    assert!(b.try_grow(1).is_err());
    drop(a);
    b.try_grow(1024).unwrap();
}

#[test]
fn replacing_private_bytes_and_slabs_is_atomic_at_the_limit() {
    let pool = MemoryPool::new(100);
    let mut lease = MemoryReservation::new(Some(pool.clone()), "HashAgg");
    let old = SharedSlabs::from_iter([((1, 80), 80)]);
    lease.resize_state(20, old).unwrap();
    let next = SharedSlabs::from_iter([((2, 10), 10)]);
    assert!(lease.resize_state(91, next.clone()).is_err());
    assert_eq!(lease.bytes(), 20);
    assert_eq!(pool.reserved_bytes(), 100);
    // Shrinking the last old slab owner pays for growing the private table.
    lease.resize_state(90, next.clone()).unwrap();
    let mut other = MemoryReservation::new(Some(pool.clone()), "Other");
    other.resize_state(0, next).unwrap();
    assert!(lease.resize_state(100, SharedSlabs::default()).is_err());
    assert_eq!(lease.bytes(), 90);
    drop(other);
    lease.resize_state(100, SharedSlabs::default()).unwrap();
    drop(lease);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn failed_shared_slab_replacement_preserves_other_owners() {
    let pool = MemoryPool::new(100);
    let mut first = MemoryReservation::new(Some(pool.clone()), "first");
    let mut second = MemoryReservation::new(Some(pool.clone()), "second");
    let shared = SharedSlabs::from_iter([((1, 60), 60)]);
    first.sync_shared_slabs(shared.clone()).unwrap();
    second.sync_shared_slabs(shared).unwrap();
    let replacement = SharedSlabs::from_iter([((2, 70), 70)]);
    assert!(first.sync_shared_slabs(replacement.clone()).is_err());
    assert_eq!(pool.reserved_bytes(), 60);
    drop(second);
    assert_eq!(pool.reserved_bytes(), 60);
    first.sync_shared_slabs(replacement).unwrap();
    assert_eq!(pool.reserved_bytes(), 70);
    drop(first);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn shrinking_donor_keeps_live_slab_and_does_not_reclaim_transferred_bytes() {
    let pool = MemoryPool::new(100);
    let mut donor = MemoryReservation::new(Some(pool.clone()), "donor");
    let mut output = MemoryReservation::new(Some(pool.clone()), "output");
    let kept = ((1, 20), 20);
    let consumed = ((2, 25), 25);
    let uncharged = ((3, 30), 30);
    donor
        .charge_batch(55, SharedSlabs::from_iter([kept, consumed]), None)
        .unwrap();
    output
        .charge_batch(35, SharedSlabs::from_iter([consumed]), Some(&mut donor))
        .unwrap();
    donor.shrink_to(40, SharedSlabs::from_iter([kept, uncharged]));
    assert_eq!(donor.bytes(), 20);
    assert_eq!(pool.reserved_bytes(), 100);

    output.clear();
    assert_eq!(pool.reserved_bytes(), 40);
    donor.shrink_to(10, SharedSlabs::from_iter([kept]));
    assert_eq!(pool.reserved_bytes(), 30);
    drop(donor);
    assert_eq!(pool.reserved_bytes(), 0);
    assert_eq!(pool.live_slab_count(), 0);
}

#[test]
fn sixteen_thread_shared_slab_push_pop_drop_returns_pool_counts_to_zero() {
    let pool = MemoryPool::new(512 * 1024 * 1024);
    // Simulate a materialized CTE holding 128 shared slabs while 16 consumers repeatedly
    // push/pop/resize/drop overlapping shared and ephemeral slabs (forcing both shared
    // read-lock fast paths and concurrent 1<->0 write-lock transitions).
    let cte_slabs: SharedSlabs = (1usize..=128)
        .map(|id| ((id * 64, 4096 + (id % 7) * 512), 4096 + (id % 7) * 512))
        .collect();
    let mut cte_anchor = MemoryReservation::new(Some(Arc::clone(&pool)), "cte_anchor");
    cte_anchor
        .charge_batch(1024, cte_slabs.clone(), None)
        .unwrap();

    let barrier = std::sync::Barrier::new(16);
    std::thread::scope(|scope| {
        for tid in 0..16usize {
            let pool = Arc::clone(&pool);
            let cte_slabs = &cte_slabs;
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                let mut retained: Vec<MemoryReservation> = Vec::with_capacity(8);
                for iter in 0..400usize {
                    // Mix CTE-anchored slabs (fast path) with ephemeral slabs shared across
                    // threads (racing 0->1 and 1->0 transitions across shards).
                    let mut batch_slabs = SharedSlabs::default();
                    let base = (tid * 13 + iter * 7) % 128;
                    for j in 0..24usize {
                        let id = ((base + j) % 128) + 1;
                        let size = 4096 + (id % 7) * 512;
                        batch_slabs.insert((id * 64, size), size);
                    }
                    for e in 0..6usize {
                        let eid = 10_000 + ((iter + e + tid) % 32);
                        let esize = 2048 + (eid % 5) * 256;
                        batch_slabs.insert((eid * 64, esize), esize);
                    }

                    let mut donor = MemoryReservation::new(Some(Arc::clone(&pool)), "donor");
                    donor.try_grow(512).unwrap();
                    let mut res = MemoryReservation::new(Some(Arc::clone(&pool)), "collect");
                    res.charge_batch(768, batch_slabs, Some(&mut donor))
                        .unwrap();

                    if iter % 5 == 0 {
                        let _ = res.releasable_charge();
                    }
                    if iter % 4 == 0 {
                        // Exercise multi-shard atomic `resize_state` replacing ephemeral slabs.
                        let mut next = SharedSlabs::default();
                        for (&k, &v) in cte_slabs.iter().take(16) {
                            next.insert(k, v);
                        }
                        let eid = 20_000 + ((tid * 17 + iter) % 24);
                        next.insert((eid * 64, 1024), 1024);
                        res.resize_state(384, next).unwrap();
                    }
                    if iter % 7 == 0 {
                        res.shrink_to(128, SharedSlabs::default());
                    }
                    retained.push(res);
                    if retained.len() >= 6 {
                        let popped = retained.swap_remove(iter % retained.len());
                        drop(popped);
                    }
                    drop(donor);
                }
                drop(retained);
            });
        }
    });

    let expected_cte_bytes: usize = 1024 + cte_slabs.values().sum::<usize>();
    assert_eq!(pool.reserved_bytes(), expected_cte_bytes);
    assert_eq!(pool.live_slab_count(), cte_slabs.len());
    drop(cte_anchor);
    assert_eq!(pool.reserved_bytes(), 0);
    assert_eq!(pool.live_slab_count(), 0);
}

#[test]
fn sixteen_thread_tight_limit_rollback_stress_preserves_budget_and_zeros_out() {
    // Keep the budget tight enough that even 2 concurrent threads contend,
    // and periodically request an over-limit batch/resize so both rollback
    // paths are deterministically exercised on low-core CI runners.
    let limit = 128 * 1024;
    let pool = MemoryPool::new(limit);
    let charge_rejected = AtomicUsize::new(0);
    let resize_rejected = AtomicUsize::new(0);
    let barrier = std::sync::Barrier::new(16);

    std::thread::scope(|scope| {
        for tid in 0..16usize {
            let pool = Arc::clone(&pool);
            let charge_rejected = &charge_rejected;
            let resize_rejected = &resize_rejected;
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                for iter in 0..300usize {
                    let mut slabs = SharedSlabs::default();
                    for j in 0..4usize {
                        let id = 1 + ((tid * 5 + iter + j) % 24);
                        let sz = 16 * 1024;
                        slabs.insert((id * 128, sz), sz);
                    }
                    let mut donor = MemoryReservation::new(Some(Arc::clone(&pool)), "donor");
                    let _ = donor.try_grow(4096);
                    let mut res = MemoryReservation::new(Some(Arc::clone(&pool)), "tight");
                    let charge_private = if iter % 23 == 0 { limit } else { 8192 };
                    match res.charge_batch(charge_private, slabs, Some(&mut donor)) {
                        Ok(()) => {
                            let mut replacement = SharedSlabs::default();
                            let rid = 100 + ((tid + iter) % 16);
                            replacement.insert((rid * 128, 32 * 1024), 32 * 1024);
                            let resize_private = if iter % 19 == 0 { limit } else { 12 * 1024 };
                            if res.resize_state(resize_private, replacement).is_err() {
                                resize_rejected.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        Err(err) => {
                            assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
                            charge_rejected.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    drop(res);
                    drop(donor);
                }
            });
        }
    });

    assert!(
        charge_rejected.load(Ordering::Relaxed) > 0 && resize_rejected.load(Ordering::Relaxed) > 0,
        "tight-limit stress test must exercise both charge_batch and resize_state rollback paths"
    );
    assert!(pool.peak_bytes() <= limit);
    assert_eq!(pool.reserved_bytes(), 0);
    assert_eq!(pool.live_slab_count(), 0);
}

#[test]
fn refused_parent_reservation_does_not_raise_child_peak() {
    let parent = MemoryPool::new(100);
    let child = parent.child(80);
    parent.try_reserve(60, "sibling").unwrap();
    // The child admits 50 locally, but the parent only has 40 left.
    assert!(child.try_reserve(50, "operator").is_err());
    assert_eq!(child.reserved_bytes(), 0);
    assert_eq!(child.peak_bytes(), 0);
    assert_eq!(parent.reserved_bytes(), 60);
    assert_eq!(parent.peak_bytes(), 60);

    child.try_reserve(30, "operator").unwrap();
    assert_eq!(child.peak_bytes(), 30);
    assert_eq!(parent.peak_bytes(), 90);
    // A local refusal leaves both peaks unchanged as well.
    assert!(child.try_reserve(60, "operator").is_err());
    assert_eq!(child.peak_bytes(), 30);
    assert_eq!(parent.peak_bytes(), 90);
    child.release(30);
    parent.release(60);
    assert_eq!(parent.reserved_bytes(), 0);
}

#[test]
fn charge_batch_rejects_live_lease_and_ignores_foreign_donor() {
    let pool = MemoryPool::new(1_000);
    let mut lease = MemoryReservation::new(Some(pool.clone()), "lease");
    lease
        .charge_batch(10, SharedSlabs::from_iter([((1, 40), 40)]), None)
        .unwrap();
    assert_eq!(pool.reserved_bytes(), 50);
    // Charging again would overwrite the held bytes and slab and leak them.
    let error = lease
        .charge_batch(5, SharedSlabs::from_iter([((2, 30), 30)]), None)
        .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Internal);
    assert_eq!(pool.reserved_bytes(), 50);
    assert_eq!(lease.bytes(), 10);
    drop(lease);
    assert_eq!(pool.reserved_bytes(), 0);
    assert_eq!(pool.live_slab_count(), 0);

    // A donor from another pool cannot hand over its charge.
    let other = MemoryPool::new(1_000);
    let mut donor = MemoryReservation::new(Some(other.clone()), "donor");
    donor.try_grow(20).unwrap();
    let mut lease = MemoryReservation::new(Some(pool.clone()), "lease");
    lease
        .charge_batch(20, SharedSlabs::default(), Some(&mut donor))
        .unwrap();
    assert_eq!(pool.reserved_bytes(), 20);
    assert_eq!(donor.bytes(), 20);
    drop(donor);
    drop(lease);
    assert_eq!(other.reserved_bytes(), 0);
    assert_eq!(pool.reserved_bytes(), 0);

    // An unattached lease charges nothing and leaves a donor's charge with the donor.
    let mut donor = MemoryReservation::new(Some(pool.clone()), "donor");
    donor.try_grow(20).unwrap();
    let mut detached = MemoryReservation::new(None, "detached");
    detached
        .charge_batch(20, SharedSlabs::default(), Some(&mut donor))
        .unwrap();
    assert_eq!(detached.bytes(), 0);
    assert_eq!(donor.bytes(), 20);
    drop(donor);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn an_unwinding_charge_gives_back_the_shared_slabs_it_acquired() {
    use std::panic::AssertUnwindSafe;
    use std::panic::catch_unwind;

    use goose_ir::runtime::FailureKind;
    use goose_ir::runtime::FaultPoint;
    use goose_ir::runtime::SimFailure;

    // The fast path holds only existing slabs; the slow path also adds a new one.
    for extra in [None, Some(((2, 30), 30))] {
        let pool = MemoryPool::new(1_000);
        let shared = SharedSlabs::from_iter([((1, 40), 40)]);
        let mut first = MemoryReservation::new(Some(pool.clone()), "first");
        first.charge_batch(0, shared.clone(), None).unwrap();
        assert_eq!(pool.reserved_bytes(), 40);

        // Every reservation fires a fault, and recording it exhausts the event
        // budget, so admission of the private growth unwinds with a livelock.
        let runtime = SimRuntime::new(
            SimConfig::new(1)
                .fault(FaultPoint::MemoryReserve, 1_000_000)
                .max_events(0),
        );
        let context = goose_ir::GlobalContext::isolated()
            .simulation(runtime)
            .build();
        let mut slabs = shared.clone();
        slabs.extend(extra);
        let mut second = MemoryReservation::new(Some(pool.clone()), "second");
        let payload = {
            let _entered = context.enter();
            let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&context));
            catch_unwind(AssertUnwindSafe(|| second.charge_batch(10, slabs, None)))
                .expect_err("an exhausted event budget unwinds")
        };
        let failure = payload
            .downcast::<SimFailure>()
            .expect("a simulation failure");
        assert_eq!(failure.kind, FailureKind::Livelock);
        assert_eq!(second.bytes(), 0);
        assert_eq!(pool.reserved_bytes(), 40, "{extra:?}");
        assert_eq!(pool.live_slab_count(), 1, "{extra:?}");

        drop(second);
        drop(first);
        assert_eq!(pool.reserved_bytes(), 0, "{extra:?}");
        assert_eq!(pool.live_slab_count(), 0, "{extra:?}");
    }
}

#[test]
fn executions_below_an_arbitrated_pool_share_its_arbiter() {
    let root = MemoryPool::new(1 << 20);
    let standalone = MemoryPool::for_execution(Some(&root), None);
    assert!(!Arc::ptr_eq(
        standalone.spill_arbiter_ref(),
        root.spill_arbiter_ref()
    ));
    assert!(!Arc::ptr_eq(
        MemoryPool::for_execution(Some(&standalone.child(1024)), None).spill_arbiter_ref(),
        standalone.spill_arbiter_ref()
    ));

    let job = Arc::new(SpillArbiter::new(1 << 20));
    let stage = root.child_with_arbiter(512 << 10, job.clone());
    let operators = stage.child(256 << 10);
    let execution = MemoryPool::for_execution(Some(&operators), Some(128 << 10));
    for pool in [&stage, &operators, &execution] {
        assert!(Arc::ptr_eq(pool.spill_arbiter_ref(), &job));
    }
    assert_eq!(execution.limit_bytes(), 128 << 10);
    let nested = MemoryPool::for_execution(Some(&execution), None);
    assert!(Arc::ptr_eq(nested.spill_arbiter_ref(), &job));
    assert_eq!(nested.limit_bytes(), 128 << 10);
    // The root keeps its own arbiter and per-execution behavior.
    assert!(!Arc::ptr_eq(root.spill_arbiter_ref(), &job));
}

#[test]
fn adaptive_quantum_amortizes_small_grows_preserves_ceiling_and_zeros_on_drop() {
    // 1. Small pools (< 32 MiB) stay strictly byte-exact (quantum == 0).
    let small_pool = MemoryPool::new(16 << 20);
    assert_eq!(small_pool.reservation_max_quantum(), 0);
    let mut small_res = MemoryReservation::new(Some(Arc::clone(&small_pool)), "small");
    for _ in 0..16 {
        small_res.try_grow(8192).unwrap();
    }
    assert_eq!(small_res.slack_bytes(), 0);
    assert_eq!(small_pool.reserved_bytes(), small_res.bytes());
    drop(small_res);
    assert_eq!(small_pool.reserved_bytes(), 0);

    // 2. Large pools (>= 32 MiB) scale quantum = min(limit / 256, 2 MiB), keep one-shot large
    //    allocations exact, engage wholesale caching for repeated small grows, return excess slack
    //    on shrink > 2q, fall back to exact shortfall near the ceiling, and flush slack on failure
    //    or drop.
    let limit = 64 << 20;
    let pool = MemoryPool::new(limit);
    let max_q = pool.reservation_max_quantum();
    assert_eq!(max_q, 256 << 10);
    assert_eq!(MemoryPool::new(1 << 30).reservation_max_quantum(), 2 << 20);

    let mut oneshot = MemoryReservation::new(Some(Arc::clone(&pool)), "oneshot");
    oneshot.try_grow(4 << 20).unwrap();
    assert_eq!(oneshot.slack_bytes(), 0);
    assert_eq!(pool.reserved_bytes(), 4 << 20);
    drop(oneshot);
    assert_eq!(pool.reserved_bytes(), 0);

    // Tiny multi-grow reservations (< 64 KiB logical bytes) stay 100% byte-exact with zero slack
    // so small queries (e.g. EXPLAIN ANALYZE snapshots) do not inflate peak_reserved_bytes.
    let exact_pool = MemoryPool::new(limit);
    let mut tiny = MemoryReservation::new(Some(Arc::clone(&exact_pool)), "tiny_values");
    for _ in 0..8 {
        tiny.try_grow(512).unwrap();
    }
    assert_eq!(tiny.bytes(), 4096);
    assert_eq!(tiny.slack_bytes(), 0);
    assert_eq!(exact_pool.reserved_bytes(), 4096);
    assert_eq!(exact_pool.peak_bytes(), 4096);
    drop(tiny);
    assert_eq!(exact_pool.reserved_bytes(), 0);

    // A live simulation should disable slack only while its own context is active.
    let simulation = goose_ir::GlobalContext::isolated()
        .simulation(SimRuntime::new(SimConfig::new(1)))
        .build();
    let grow_stream = || {
        let mut res = MemoryReservation::new(Some(Arc::clone(&pool)), "stream");
        for _ in 0..64 {
            res.try_grow(16 << 10).unwrap();
        }
        assert_eq!(res.bytes(), 1 << 20);
        res
    };
    {
        let _entered = simulation.enter();
        let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&simulation));
        let simulated = grow_stream();
        assert_eq!(simulated.slack_bytes(), 0);
        assert_eq!(pool.reserved_bytes(), simulated.bytes());
    }
    assert_eq!(pool.reserved_bytes(), 0);
    let mut res = grow_stream();
    drop(simulation);
    assert!(res.slack_bytes() > 0 && res.slack_bytes() <= max_q);
    assert_eq!(pool.reserved_bytes(), res.bytes() + res.slack_bytes());

    // Subsequent small grow fits inside local slack with zero pool counter movement.
    let pool_before = pool.reserved_bytes();
    let slack_before = res.slack_bytes();
    res.try_grow(4096).unwrap();
    assert_eq!(pool.reserved_bytes(), pool_before);
    assert_eq!(res.slack_bytes(), slack_before - 4096);

    // Shrinking past 2 * q flushes excess back to the pool; shrinking to 0 flushes everything.
    res.shrink(768 << 10);
    assert!(res.slack_bytes() <= max_q);
    res.shrink(res.bytes());
    assert_eq!(res.bytes(), 0);
    assert_eq!(res.slack_bytes(), 0);
    assert_eq!(pool.reserved_bytes(), 0);

    // Near-ceiling fallback: exact shortfall succeeds even when shortfall + q exceeds limit;
    // impossible growth fails and flushes idle slack back to pool.
    let mut blocker = MemoryReservation::new(Some(Arc::clone(&pool)), "blocker");
    blocker.try_grow(limit - (512 << 10)).unwrap();
    for _ in 0..8 {
        res.try_grow(32 << 10).unwrap();
    }
    let rem = pool.available_bytes() + res.slack_bytes();
    if rem > 0 {
        res.try_grow(rem).unwrap();
        assert_eq!(pool.available_bytes(), 0);
    }
    let err = res.try_grow(1).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert_eq!(res.slack_bytes(), 0);
    drop(res);
    drop(blocker);
    assert_eq!(pool.reserved_bytes(), 0);

    // 3. 16-thread concurrent small grow/shrink stress preserves strict ceiling and zeroes out.
    let barrier = std::sync::Barrier::new(16);
    std::thread::scope(|scope| {
        for _ in 0..16 {
            let pool = Arc::clone(&pool);
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                let mut local = MemoryReservation::new(Some(pool), "worker");
                for iter in 0..2000usize {
                    local.try_grow(4096).unwrap();
                    if iter % 32 == 31 {
                        local.shrink(64 << 10);
                    }
                }
            });
        }
    });
    assert!(pool.peak_bytes() <= limit);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn exclusive_buffer_fast_path_bypasses_slab_table_and_prevents_post_charge_double_charging() {
    use goose_exec::metrics::OperatorMetrics;
    use goose_exec::test_utils::spill_buffer::SpillableBatchBuffer;
    use goose_exec::test_utils::spill_buffer::charge_batch;
    use goose_exec::test_utils::spill_buffer::try_precharge_batch;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::RowVector;
    use goose_vector::SelectivityVector;
    use goose_vector::Vector;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let make_batch = |base: i64| {
        let ids: Vec<ScalarValue> = (0..128).map(|i| ScalarValue::Int64(base + i)).collect();
        let strs: Vec<ScalarValue> = (0..128)
            .map(|i| ScalarValue::Utf8(format!("row_{base}_{i:04}_payload_data")))
            .collect();
        RowVector::new(
            Arc::clone(&schema),
            vec![
                Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &strs).unwrap(),
            ],
        )
        .unwrap()
    };

    // 1. Owned containers (`try_precharge_batch` -> `SpillableBatchBuffer::push_precharged` ->
    //    `next_batch`) bypass the 64-shard `pool.slabs` table completely and release cleanly.
    let pool = MemoryPool::new(16 << 20);
    let pre = try_precharge_batch(
        make_batch(0),
        Some(Arc::clone(&pool)),
        "OwnedPrecharge",
        false,
        None,
    )
    .unwrap();
    assert!(pre.is_precharged());
    assert!(pre.exclusive_bytes() > 0);
    assert_eq!(pool.live_slab_count(), 0);
    let mut owned_buf = SpillableBatchBuffer::new(
        Some(Arc::clone(&pool)),
        None,
        OperatorMetrics::new_arc(),
        "OwnedBuf",
    );
    owned_buf.push_precharged(pre).unwrap();
    assert_eq!(pool.live_slab_count(), 0);
    let owned_stream = owned_buf.finish().unwrap();
    let popped = owned_stream.next_batch().unwrap().unwrap();
    assert_eq!(popped.active_rows(), 128);
    assert_eq!(pool.live_slab_count(), 0);
    assert_eq!(pool.reserved_bytes(), 0);

    // 2. Borrowed `charge_batch(&batch, ...)` deduplicates post-charge clones without 2x
    //    double-charging while both reservations are simultaneously live, in both drop orders.
    let batch = make_batch(100);
    let res1 = charge_batch(&batch, Some(Arc::clone(&pool)), "Borrowed1", None).unwrap();
    assert_eq!(res1.exclusive_bytes(), 0);
    assert!(pool.live_slab_count() > 0);
    let held_after_first = pool.reserved_bytes();
    let cloned = batch.clone();
    let res2 = charge_batch(&cloned, Some(Arc::clone(&pool)), "SharedAfterClone", None).unwrap();
    assert_eq!(res2.exclusive_bytes(), 0);
    // Backing slabs must be charged ONCE, not twice: only `res2`'s private header is added.
    assert_eq!(
        pool.reserved_bytes(),
        held_after_first + res2.bytes(),
        "post-charge clone must not double-charge backing slabs while res1 and res2 coexist"
    );
    drop(res1);
    assert_eq!(pool.reserved_bytes(), held_after_first);
    drop(res2);
    assert_eq!(pool.reserved_bytes(), 0);
    assert_eq!(pool.live_slab_count(), 0);

    // Reverse drop order (res2 before res1).
    let batch2 = make_batch(1000);
    let r1 = charge_batch(&batch2, Some(Arc::clone(&pool)), "Borrowed2", None).unwrap();
    let held2 = pool.reserved_bytes();
    let cloned2 = batch2.clone();
    let r2 = charge_batch(&cloned2, Some(Arc::clone(&pool)), "SharedAfterClone2", None).unwrap();
    assert_eq!(pool.reserved_bytes(), held2 + r2.bytes());
    drop(r2);
    assert_eq!(pool.reserved_bytes(), held2);
    drop(r1);
    assert_eq!(pool.reserved_bytes(), 0);
    assert_eq!(pool.live_slab_count(), 0);

    // 3. `next_charged_batch` promotes exclusive slabs BEFORE exposing `(batch, res)` so cloning
    //    the returned batch and charging it into the same pool does not double-charge.
    let mut expose_buf = SpillableBatchBuffer::new(
        Some(Arc::clone(&pool)),
        None,
        OperatorMetrics::new_arc(),
        "ExposePromote",
    );
    expose_buf.push(make_batch(1500)).unwrap();
    assert_eq!(pool.live_slab_count(), 0);
    let expose_stream = expose_buf.finish().unwrap();
    let (exposed_batch, exposed_res) = expose_stream
        .next_charged_batch(Some(Arc::clone(&pool)), "ExposeConsumer")
        .unwrap()
        .unwrap();
    assert_eq!(exposed_res.exclusive_bytes(), 0);
    assert!(pool.live_slab_count() > 0);
    let held_exposed = pool.reserved_bytes();
    let exposed_clone = exposed_batch.clone();
    let clone_res =
        charge_batch(&exposed_clone, Some(Arc::clone(&pool)), "ExposeClone", None).unwrap();
    assert_eq!(pool.reserved_bytes(), held_exposed + clone_res.bytes());
    drop((clone_res, exposed_res, exposed_clone, exposed_batch));
    assert_eq!(pool.reserved_bytes(), 0);
    assert_eq!(pool.live_slab_count(), 0);

    // 4. `promote_exclusive_slabs` with lazy `SelectivityVector` `OnceLock` growth promotes ALL
    //    slabs (never truncating column slabs) when headroom exists, and rolls back atomically when
    //    the pool cannot admit the lazy delta.
    let sel_indices: Vec<u32> = (0..128u32).step_by(2).collect();
    let mut sel_batch = make_batch(1800);
    sel_batch.selection = Some(SelectivityVector::from_sorted_u32_indices(
        128,
        &sel_indices,
    ));
    let mut init_exclusive = 0usize;
    sel_batch.visit_allocations(|_, bytes| init_exclusive += bytes);
    let mut prom_res = MemoryReservation::new(Some(Arc::clone(&pool)), "LazySelPromote");
    prom_res
        .charge_batch_with_exclusive(64, init_exclusive, SharedSlabs::default(), None)
        .unwrap();
    // Trigger lazy `OnceLock<Bitmap>` materialization after initial exclusive charge.
    let _ = sel_batch.selection.as_ref().unwrap().bitmap();
    let mut post_lazy_total = 0usize;
    let mut expected_slab_count = 0usize;
    sel_batch.visit_allocations(|_, bytes| {
        post_lazy_total += bytes;
        expected_slab_count += 1;
    });
    assert!(post_lazy_total > init_exclusive);
    prom_res.promote_exclusive_slabs(&sel_batch).unwrap();
    assert_eq!(prom_res.exclusive_bytes(), 0);
    assert_eq!(pool.live_slab_count(), expected_slab_count);
    assert_eq!(pool.reserved_bytes(), 64 + post_lazy_total);
    drop(prom_res);
    assert_eq!(pool.reserved_bytes(), 0);
    assert_eq!(pool.live_slab_count(), 0);

    // Atomic rollback when tight pool rejects the lazy `OnceLock` delta.
    let mut sel_batch2 = make_batch(1900);
    sel_batch2.selection = Some(SelectivityVector::from_sorted_u32_indices(
        128,
        &sel_indices,
    ));
    let mut init_exclusive2 = 0usize;
    sel_batch2.visit_allocations(|_, bytes| init_exclusive2 += bytes);
    let tight_pool = MemoryPool::new(64 + init_exclusive2);
    let mut tight_res = MemoryReservation::new(Some(Arc::clone(&tight_pool)), "TightLazyPromote");
    tight_res
        .charge_batch_with_exclusive(64, init_exclusive2, SharedSlabs::default(), None)
        .unwrap();
    let _ = sel_batch2.selection.as_ref().unwrap().bitmap();
    let err = tight_res.promote_exclusive_slabs(&sel_batch2).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert_eq!(tight_res.exclusive_bytes(), init_exclusive2);
    assert_eq!(tight_pool.live_slab_count(), 0);
    assert_eq!(tight_pool.reserved_bytes(), 64 + init_exclusive2);
    drop(tight_res);
    assert_eq!(tight_pool.reserved_bytes(), 0);

    // 5. `SpillableBatchBuffer` -> `into_replayable` promotes exclusive slabs before sharing so
    //    multi-reader CTE replay deduplicates without double-charging and zeroes cleanly.
    let mut buf = SpillableBatchBuffer::new(
        Some(Arc::clone(&pool)),
        None,
        OperatorMetrics::new_arc(),
        "ReplayExclusive",
    );
    buf.push(make_batch(2000)).unwrap();
    assert_eq!(pool.live_slab_count(), 0);
    let stored = buf
        .finish()
        .unwrap()
        .into_replayable(
            SpillableBatchBuffer::new(
                Some(Arc::clone(&pool)),
                None,
                OperatorMetrics::new_arc(),
                "ReplayMat",
            ),
            &|| Ok(()),
        )
        .unwrap();
    assert!(pool.live_slab_count() > 0);
    let held_after_promote = pool.reserved_bytes();
    let reader_a = stored.reader(Arc::clone(&schema));
    let reader_b = stored.reader(Arc::clone(&schema));
    let (_, charge_a) = reader_a
        .next_charged_batch(Some(Arc::clone(&pool)), "ReaderA")
        .unwrap()
        .unwrap();
    let (_, charge_b) = reader_b
        .next_charged_batch(Some(Arc::clone(&pool)), "ReaderB")
        .unwrap()
        .unwrap();
    // Readers only add small private headers; backing slabs are not double-charged.
    assert_eq!(
        pool.reserved_bytes(),
        held_after_promote + charge_a.bytes() + charge_b.bytes()
    );
    drop((charge_a, charge_b, reader_a, reader_b, stored));
    assert_eq!(pool.reserved_bytes(), 0);
    assert_eq!(pool.live_slab_count(), 0);
}

#[test]
fn scan_batch_floor_prevents_high_driver_fragmentation_and_contracts_under_tight_memory() {
    let target_bytes = 4 << 20;
    let scan_width = 160;
    let batch_size = 4096;

    // 1. Spillable high-driver scan (32 drivers, 32 MiB pool, 16 MiB available): without floor,
    //    available / 32 / 4 / 2 = 64 KiB -> 409 rows (204 rows if deferred); with floor, preserves
    //    >= 512 vectorized rows and 2x decode margin inside decoder_slot.
    let (max_bytes, scan_slot) = compute_scan_slot_bytes(
        target_bytes,
        32 << 20,
        16 << 20,
        32,
        scan_width,
        batch_size,
        false,
    );
    assert!(scan_slot * 32 <= (16 << 20) / 2);
    let (headroom, read_rows) = compute_scan_headroom_and_rows(ScanHeadroomInput {
        target_bytes,
        max_bytes,
        decoder_slot: scan_slot,
        pool_available_bytes: Some(16 << 20),
        charge_bytes: 0,
        effective_drivers: 32,
        scan_width,
        batch_size,
    });
    assert!(
        read_rows >= 512,
        "expected >= 512 rows, got {read_rows} (headroom={headroom})"
    );
    assert!(headroom <= scan_slot / 2);

    // 2. Non-spillable high-driver scan (64 drivers, 32 MiB pool, 16 MiB available): limit / 64 / 4
    //    = 128 KiB, available / 64 / 2 = 128 KiB -> preserves >= 512 rows.
    let (_, read_rows_non_spill) = compute_scan_headroom_and_rows(ScanHeadroomInput {
        target_bytes,
        max_bytes: (32 << 20) / 64 / 4,
        decoder_slot: 0,
        pool_available_bytes: Some(16 << 20),
        charge_bytes: 0,
        effective_drivers: 64,
        scan_width,
        batch_size,
    });
    assert!(read_rows_non_spill >= 512, "got {read_rows_non_spill}");

    // 3. Genuine tight memory smoothly contracts below 512 and down to 1 row at zero headroom.
    let (tight_max, tight_slot) = compute_scan_slot_bytes(
        target_bytes,
        64 << 10,
        16 << 10,
        4,
        scan_width,
        batch_size,
        false,
    );
    assert!(tight_slot * 4 <= 8 << 10);
    let (_, tight_rows) = compute_scan_headroom_and_rows(ScanHeadroomInput {
        target_bytes,
        max_bytes: tight_max,
        decoder_slot: tight_slot,
        pool_available_bytes: Some(16 << 10),
        charge_bytes: 0,
        effective_drivers: 4,
        scan_width,
        batch_size,
    });
    assert!((1..512).contains(&tight_rows), "got {tight_rows}");

    let (_, zero_rows) = compute_scan_headroom_and_rows(ScanHeadroomInput {
        target_bytes,
        max_bytes: tight_max,
        decoder_slot: 0,
        pool_available_bytes: Some(0),
        charge_bytes: 0,
        effective_drivers: 4,
        scan_width,
        batch_size,
    });
    assert_eq!(zero_rows, 1);
}

#[test]
fn explicit_host_memory_pool_and_operator_budgets_bypass_ambient_context() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::runtime::FaultPoint;
    use goose_ir::runtime::SimConfig;
    use goose_ir::runtime::SimRuntime;

    let mib = 1024 * 1024;
    let runtime = SimRuntime::new(SimConfig::new(7).fault(FaultPoint::MemoryReserve, 1_000_000));
    let host = goose_ir::GlobalContext::isolated()
        .simulation(runtime)
        .cgroup_memory_limit_bytes(Some(512 * mib))
        .open_file_limit(Some(160))
        .build();

    // Without entering `host`, an explicitly bound pool honors `host`'s cgroup budget,
    // fault injection, and open-file limit directly instead of leaking the ambient host.
    let pool = MemoryPool::for_host(usize::MAX, host.clone());
    let expected_limit = host
        .default_memory_limit_bytes()
        .expect("512 MiB cgroup yields default pool limit");
    assert_eq!(pool.limit_bytes(), expected_limit);
    assert!(pool.try_reserve(64, "explicit_host").is_err());

    assert_eq!(
        goose_exec::test_utils::operators::hash_join::rf_memory_budget_from_pool(Some(&pool)),
        expected_limit / 32
    );
    assert_eq!(
        goose_exec::test_utils::operators::hash_join::direct_memory_budget_from_pool(Some(&pool)),
        expected_limit / 2
    );
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let (_, fan_in) =
        goose_exec::test_utils::operators::sort::merge::merge_layout(&schema, 2048, Some(&pool));
    assert_eq!(fan_in, 160 / 8);

    // An unbounded isolated host with no cgroup limit stays unbounded and falls back to
    // its own defaults rather than the ambient process cgroup limit.
    let unbounded_host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(None)
        .open_file_limit(Some(256))
        .build();
    let unbounded_pool = MemoryPool::for_host(usize::MAX, unbounded_host);
    assert!(!unbounded_pool.is_bounded());
    assert_eq!(
        goose_exec::test_utils::operators::hash_join::direct_memory_budget_from_pool(Some(
            &unbounded_pool
        )),
        goose_exec::test_utils::operators::hash_join::lookup::DEFAULT_MAX_DIRECT_BYTES
    );
    let (_, unbounded_fan_in) = goose_exec::test_utils::operators::sort::merge::merge_layout(
        &schema,
        2048,
        Some(&unbounded_pool),
    );
    assert_eq!(unbounded_fan_in, 256 / 8);
}
