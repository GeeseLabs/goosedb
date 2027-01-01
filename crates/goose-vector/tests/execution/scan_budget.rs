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
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_vector::*;

#[test]
fn parent_refund_cannot_raise_an_equal_child_ceiling() {
    let parent = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(100));
    parent.charge(40).unwrap();
    let child = parent.tracked_child(Some(60), None);
    parent.refund(40);
    assert_eq!(child.remaining(), Some(60));
    assert!(child.charge(61).is_err());
    assert_eq!(parent.remaining(), Some(100));
}

#[test]
fn equal_child_retry_preserves_independent_parent_charges() {
    let parent = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(60));
    let child = parent.tracked_child(Some(60), None);
    let checkpoint = child.checkpoint();
    parent.charge(10).unwrap();
    child.charge(5).unwrap();
    child.restore_checkpoint(&checkpoint);
    assert_eq!(parent.remaining(), Some(50));
    assert_eq!(child.charged_bytes(), Some(0));
}

#[test]
fn overlapping_parent_chains_charge_shared_ledgers_and_callbacks_once() {
    let recorded = Arc::new(AtomicU64::new(0));
    let bytes = recorded.clone();
    let root = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(100))
        .with_remote_charge(Some(Arc::new(move |n| {
            bytes.fetch_add(n as u64, Ordering::Relaxed);
            Ok(())
        })));
    let left = root.tracked_child(Some(80), None);
    let right = root.tracked_child(Some(70), None);
    let operation = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None)
        .with_parent_limits(Some(90), &[&left, &right]);
    operation.charge(50).unwrap();
    assert_eq!(recorded.load(Ordering::Relaxed), 50);
    let checkpoint = operation.checkpoint();
    assert_eq!(operation.lease_up_to(5, 40).unwrap(), 5);
    assert_eq!(recorded.load(Ordering::Relaxed), 55);
    root.charge(10).unwrap();
    operation.restore_checkpoint(&checkpoint);
    assert_eq!(root.remaining(), Some(40));
    assert_eq!(left.remaining(), Some(30));
    assert_eq!(right.remaining(), Some(20));
    assert!(operation.charge(21).is_err());
    assert_eq!(root.remaining(), Some(40));
    assert_eq!(left.remaining(), Some(30));
}

#[test]
fn equal_read_limits_share_every_parent_permit_once() {
    let a = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    let b = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    for budget in [&a, &b] {
        budget
            .set_read_limits(ReadLimits {
                max_inflight: std::num::NonZeroU32::new(1),
                stores: [("bucket".into(), 1u32.try_into().unwrap())].into(),
            })
            .unwrap();
    }
    let child = a.clone().with_parent_limits(None, &[&b, &a]);
    let tenant = goose_ir::TenantTag::default();
    for i in 0..2 {
        let gate = |b: &ScanByteBudget| b.read_limiters("bucket")[i].clone().unwrap();
        let shared = gate(&child);
        for parent in [&a, &b] {
            let parent = gate(parent);
            let _occupied = parent.try_acquire(&tenant, 1).unwrap();
            assert!(shared.try_acquire(&tenant, 1).is_none());
        }
        let _permit = shared.try_acquire(&tenant, 1).unwrap();
        assert_eq!((gate(&a).available(), gate(&b).available()), (0, 0));
    }
}

#[test]
fn independent_remote_parents_are_rejected_before_any_debit() {
    let remote_a = ScanByteBudget::new(Some(100));
    let remote_b = ScanByteBudget::new(Some(4));
    let parent = |remote: ScanByteBudget| {
        ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(100))
            .with_remote_charge(Some(Arc::new(move |n| remote.charge(n))))
    };
    let a = parent(remote_a.clone());
    let b = parent(remote_b.clone());
    let operation = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None)
        .with_parent_limits(Some(90), &[&a, &b]);
    assert!(operation.charge(5).is_err());
    assert!(operation.lease_up_to(5, 5).is_err());
    assert!(operation.lease_up_to(0, 5).is_err());
    for ledger in [&operation, &a, &b, &remote_a, &remote_b] {
        assert_eq!(ledger.charged_bytes(), Some(0));
    }
}

#[test]
fn child_leases_and_retries_preserve_other_parent_charges() {
    let parent = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(100));
    let child = parent.tracked_child(Some(60), None);
    child.charge(10).unwrap();
    let checkpoint = child.checkpoint();
    parent.charge(70).unwrap();
    assert_eq!(child.remaining(), Some(20));
    assert!(child.lease_up_to(21, 50).is_err());
    assert_eq!(child.charged_bytes(), Some(10));
    assert_eq!(child.lease_up_to(5, 50).unwrap(), 20);
    assert_eq!(parent.remaining(), Some(0));
    child.restore_checkpoint(&checkpoint);
    assert_eq!(parent.remaining(), Some(20));
    child.refund(u64::MAX);
    assert_eq!(parent.remaining(), Some(30));
}

#[test]
fn leases_respect_the_minimum_and_refund_only_unused_bytes() {
    let budget = ScanByteBudget::new(Some(10));
    budget.charge(2).unwrap();
    assert_eq!(budget.lease_up_to(3, u64::MAX).unwrap(), 8);
    budget.refund(4);
    assert_eq!(budget.charged_bytes(), Some(6));
    let error = budget.lease_up_to(5, 5).unwrap_err();
    assert_eq!(error.message, "Decompressed scan exceeds max_scan_bytes 10");
    assert_eq!(budget.lease_up_to(4, 1).unwrap(), 4);
    budget.refund(u64::MAX);
    assert_eq!(budget.remaining(), Some(10));
    assert_eq!(ScanByteBudget::default().lease_up_to(4, 1).unwrap(), 4);
}

#[test]
fn replay_on_another_worker_and_out_of_order_polls_do_not_repeat_scan_work() {
    let coordinator = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    let checkpoint = coordinator.checkpoint();
    let worker = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    let original = worker.clone().with_scan_shard(43, 3, 1, 2);
    original.complete_scan_range(60);
    original.register_scan_ranges(|| Some(100));
    let old_sample = worker.worker_snapshot();
    let mut first_poll = [0; 5];
    let mut second_poll = [0; 5];
    coordinator.register_scan_plan(|| Some(1));
    coordinator.merge_static_snapshot(&mut first_poll, 43, &old_sample);
    let second_worker = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    let replay = second_worker.clone().with_scan_shard(43, 3, 1, 2);
    replay.register_scan_ranges(|| Some(100));
    replay.complete_scan_range(45);
    let another = second_worker.clone().with_scan_shard(43, 3, 0, 2);
    another.register_scan_ranges(|| Some(15));
    another.complete_scan_range(10);
    coordinator.merge_static_snapshot(&mut second_poll, 43, &second_worker.worker_snapshot());
    assert_eq!(coordinator.scan_bytes(), (70, Some(115)));
    replay.complete_scan_range(55);
    coordinator.merge_static_snapshot(&mut second_poll, 43, &second_worker.worker_snapshot());
    coordinator.merge_static_snapshot(&mut first_poll, 43, &old_sample);
    assert_eq!(coordinator.scan_bytes().0, 110);
    coordinator.restore_checkpoint(&checkpoint);
    assert_eq!(coordinator.scan_bytes().0, 0);
}

#[test]
fn whole_plan_size_survives_late_scans_replayed_builds_and_checkpoint_restore() {
    let budget = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    budget.register_scan_inventory(|| Some((3, Some(600))));
    let checkpoint = budget.checkpoint();
    let scans = ScanOccurrences::default();
    // The first input is reopened before the third input even starts.
    for (id, size, expected) in [(0, 100, 100), (1, 200, 300), (0, 100, 300), (2, 300, 600)] {
        let pass = scans.open(id, &budget, || Some(size));
        pass.complete(&budget, size);
        assert_eq!(budget.scan_bytes(), (expected, Some(600)));
    }
    budget.restore_checkpoint(&checkpoint);
    assert_eq!(budget.scan_bytes(), (0, Some(600)));
    budget.register_scan_plan(|| None);
    assert_eq!(budget.scan_bytes().1, None);
}

#[test]
fn retry_preserves_prior_statements_and_reclaims_failed_attempt_charges() {
    let budget = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(100));
    budget.charge(25).unwrap();
    budget.observe_scan(1, 25);
    drop(budget.enter_stage());
    let completed = budget.checkpoint();
    budget.charge(70).unwrap();
    budget.observe_scan(4, 70);
    drop(budget.enter_stage());
    budget.restore_checkpoint(&completed);
    assert_eq!(budget.progress(), Some((0, 0, 1, 25)));
    assert_eq!(budget.stage_progress().1, 1);
    assert_eq!(budget.remaining(), Some(75));
    budget.charge(75).unwrap();
    assert!(budget.charge(1).is_err());
}
