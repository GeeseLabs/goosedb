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

use goose_exec::test_utils::ext::MemoryPoolTestExt;
use goose_exec::test_utils::ext::MemoryReservationTestExt;
use goose_exec::test_utils::memory_pool::*;
use goose_exec::test_utils::operators::ie_join::build_r2_index;
use goose_exec::test_utils::spill_arbiter::SpillArbiter;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::VariantVectorBuilder;
use goose_vector::eval_memory::EvalScratchGuard;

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
    let first = MemoryPool::new(1024);
    let second = MemoryPool::unbounded();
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
    use goose_ir::runtime::SimConfig;
    use goose_ir::runtime::SimFailure;
    use goose_ir::runtime::SimRuntime;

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
