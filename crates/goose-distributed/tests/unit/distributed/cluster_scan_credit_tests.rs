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

use goose_distributed::test_utils::WorkerNodeTestExt;
use goose_distributed::test_utils::ext::*;

use super::*;
use crate::distributed::transport::send_rpc;
use crate::distributed::transport::send_scan_charge;

#[test]
fn worker_shares_one_refill_and_refunds_on_clear() {
    let budget = goose_vector::ScanByteBudget::new(Some(8 << 20));
    let _scope = budget.enter();
    let worker = super::super::WorkerNode::start("127.0.0.1:0", Default::default()).unwrap();
    let addr = worker.addr();
    let id = super::super::next_distributed_job_id();
    let job = Coordinator::default()
        .register_credit_job(id, std::slice::from_ref(&addr))
        .unwrap()
        .unwrap();
    let open = CreditJob::open_message(id, Some(&job), &addr).unwrap();
    send_rpc(&addr, &open).unwrap();
    let charge = worker.state().inbox.scan_charge(id).unwrap();
    for _ in 0..100 {
        charge(1024).unwrap();
    }
    assert_eq!(job.job.requests.load(Ordering::Relaxed), 1);
    assert_eq!(budget.charged_bytes(), Some(4 << 20));
    // A repeated admission and a denied refill must preserve the unused balance.
    send_rpc(&addr, &open).unwrap();
    let charge = worker.state().inbox.scan_charge(id).unwrap();
    assert_eq!(charge(8 << 20).unwrap_err().code, ErrorCode::QuotaExceeded);
    send_rpc(&addr, &WireMessage::ClearJob { job_id: id }).unwrap();
    assert_eq!(budget.charged_bytes(), Some(100 * 1024));
}

#[test]
fn remote_authority_debits_only_consumed_credit_and_can_deny_refills() {
    for limit in [None, Some(1024)] {
        let remote = goose_vector::ScanByteBudget::new(Some(4));
        let authority = remote.clone();
        let parent = goose_vector::ScanByteBudget::tracked_for_host(
            goose_ir::GlobalContext::current(),
            limit,
        )
        .with_remote_charge(Some(Arc::new(move |n| authority.charge(n))));
        let budget = parent.tracked_child(None, None);
        let _scope = budget.enter();
        let worker = super::super::WorkerNode::start("127.0.0.1:0", Default::default()).unwrap();
        let addr = worker.addr();
        let id = super::super::next_distributed_job_id();
        let job = Coordinator::default()
            .register_credit_job(id, std::slice::from_ref(&addr))
            .unwrap()
            .unwrap();
        let open = CreditJob::open_message(id, Some(&job), &addr).unwrap();
        send_rpc(&addr, &open).unwrap();
        let charge = worker.state().inbox.scan_charge(id).unwrap();
        charge(3).unwrap();
        assert!(charge(2).unwrap_err().message.contains("max_scan_bytes 4"));
        charge(1).unwrap();
        send_rpc(&addr, &WireMessage::ClearJob { job_id: id }).unwrap();
        assert_eq!(remote.charged_bytes(), Some(4));
        assert_eq!(parent.charged_bytes(), limit.map(|_| 4));
    }
}

#[test]
fn closing_job_drains_inflight_charges_before_restoring_checkpoint() {
    let budget = goose_vector::ScanByteBudget::tracked_for_host(
        goose_ir::GlobalContext::current(),
        Some(12),
    );
    let _scope = budget.enter();
    let checkpoint = budget.checkpoint();
    let coord = Coordinator::default();
    let worker = "127.0.0.1:31";
    let id = super::super::next_distributed_job_id();
    let job = coord
        .register_credit_job(id, &[worker.into()])
        .unwrap()
        .unwrap();
    let server = job.server.clone();
    let msg = || WireMessage::ChargeScanBytes {
        job_id: id,
        worker: worker.into(),
        bytes: 8,
        desired_bytes: 8,
        refund_bytes: 0,
    };
    std::thread::scope(|scope| {
        let ledger = job.job.clone();
        let gate = ledger.leased_by_worker.lock();
        let debit = scope.spawn(|| charge(msg(), &server.jobs));
        while ledger.requests.load(Ordering::Relaxed) == 0 {
            std::thread::yield_now();
        }
        let close = scope.spawn(move || drop(job));
        while server.jobs.read().contains_key(&id) {
            std::thread::yield_now();
        }
        assert!(!close.is_finished());
        drop(gate);
        assert!(matches!(
            debit.join().unwrap(),
            WireMessage::ScanCreditGranted { granted_bytes: 8 }
        ));
        close.join().unwrap();
    });
    budget.restore_checkpoint(&checkpoint);
    assert!(matches!(
        charge(msg(), &server.jobs),
        WireMessage::Error {
            code: ErrorCode::Cancelled,
            ..
        }
    ));
    assert_eq!(budget.charged_bytes(), Some(0));
}

#[test]
fn concurrent_workers_can_spend_the_exact_ceiling_before_settlement() {
    let budget = goose_vector::ScanByteBudget::new(Some(3_000_003));
    let _scope = budget.enter();
    let workers = ["127.0.0.1:31".to_owned(), "127.0.0.1:32".to_owned()];
    let id = super::super::next_distributed_job_id();
    let job = Coordinator::default()
        .register_credit_job(id, &workers)
        .unwrap()
        .unwrap();
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        let endpoint = &job.server.endpoint;
        let barrier = &barrier;
        for (worker, total) in workers.iter().zip([3, 3_000_000]) {
            scope.spawn(move || {
                let request = |bytes| WireMessage::ChargeScanBytes {
                    job_id: id,
                    worker: worker.clone(),
                    bytes,
                    desired_bytes: 4 << 20,
                    refund_bytes: 0,
                };
                let grant = send_scan_charge(endpoint, &request(3));
                barrier.wait();
                let granted = grant.unwrap();
                if granted < total {
                    send_scan_charge(endpoint, &request(total - granted)).unwrap();
                }
            });
        }
    });
    assert_eq!(budget.remaining(), Some(0));
}

#[test]
fn workers_share_budget_until_the_job_is_closed() {
    let budget = goose_vector::ScanByteBudget::new(Some(7));
    let _scope = budget.enter();
    let coord = Coordinator::default();
    let worker = "127.0.0.1:31";
    let other = "127.0.0.1:32";
    let id = super::super::next_distributed_job_id();
    let job = coord
        .register_credit_job(id, &[worker.into(), other.into()])
        .unwrap()
        .unwrap();
    let endpoint = job.server.endpoint.clone();
    let direct = |source: &str, bytes, refund_bytes| {
        let msg = WireMessage::ChargeScanBytes {
            job_id: id,
            worker: source.into(),
            bytes,
            desired_bytes: if bytes == 0 { 0 } else { u64::MAX },
            refund_bytes,
        };
        send_scan_charge(&endpoint, &msg)
    };
    assert_eq!(
        direct("unregistered", 1, 0).unwrap_err().code,
        ErrorCode::AccessDenied
    );
    assert_eq!(direct(worker, 1, 0).unwrap(), 1);
    assert_eq!(direct(other, 6, 0).unwrap(), 6);
    assert_eq!(
        direct(worker, 1, 0).unwrap_err().message,
        "Decompressed scan exceeds max_scan_bytes 7"
    );
    assert_eq!(budget.remaining(), Some(0));
    assert_eq!(direct(worker, 0, u64::MAX).unwrap(), 0);
    assert_eq!(direct(worker, 0, u64::MAX).unwrap(), 0);
    assert_eq!(budget.charged_bytes(), Some(6));
    drop(job);
    assert_eq!(direct(other, 0, 0).unwrap_err().code, ErrorCode::Cancelled);
}
