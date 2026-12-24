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

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use asyncband::semaphore::Semaphore;
use goose_io::io_scheduler::*;
use goose_io::test_utils::io_scheduler::*;
use goose_ir::TenantTag;

fn poll<F: Future>(f: Pin<&mut F>) -> Poll<F::Output> {
    f.poll(&mut Context::from_waker(Waker::noop()))
}

#[tokio::test]
async fn pregrants_share_capacity_before_the_next_completion() {
    let l = WeightedIoLimiter::new(4);
    let tags = [
        TenantTag::new("a", 100).unwrap(),
        TenantTag::new("b", 300).unwrap(),
    ];
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(l.acquire(&TenantTag::default(), 4096).await);
    }
    let mut queued = Vec::new();
    for tag in &tags {
        for _ in 0..8 {
            let mut wait = Box::pin(l.acquire(tag, 4096));
            assert!(poll(wait.as_mut()).is_pending());
            queued.push(wait);
        }
    }
    drop(held);
    let snap = l.snapshot();
    assert_eq!(
        snap.iter()
            .find(|r| r.tenant_id == "a")
            .unwrap()
            .active_refs,
        1
    );
    assert_eq!(
        snap.iter()
            .find(|r| r.tenant_id == "b")
            .unwrap()
            .active_refs,
        3
    );
    drop(queued);
    assert_eq!(l.available(), 4);
}

#[tokio::test]
async fn cancelled_wait_and_unobserved_grant_forward_the_only_slot() {
    let limiter = WeightedIoLimiter::new(1);
    let tag = TenantTag::new("scan", 100).unwrap();
    let held = limiter.acquire(&tag, 8192).await;
    let mut waits: Vec<_> = (0..3)
        .map(|_| Box::pin(limiter.acquire(&tag, 200)))
        .collect();
    for f in &mut waits {
        assert!(poll(f.as_mut()).is_pending());
    }
    drop(waits.remove(1)); // still queued
    drop(held);
    drop(waits.remove(0)); // granted but not yet polled
    let Poll::Ready(last) = poll(waits[0].as_mut()) else {
        panic!("grant was lost")
    };
    drop(last);
    let s = &limiter.snapshot()[0];
    assert_eq!(
        (s.active_refs, s.total_cost, s.completed_ops),
        (0, 12288, 2)
    );
    assert_eq!(limiter.available(), 1);
}

#[tokio::test]
async fn a_saturated_bucket_leaves_room_for_other_stores_and_queries() {
    let host = Arc::new(WeightedIoLimiter::new(3));
    let slots = Arc::new(Semaphore::new(3));
    let tag = TenantTag::default();
    let query = Some(Arc::new(goose_vector::ReadLimiter::new(2)));
    let limited = [
        Some(Arc::new(goose_vector::ReadLimiter::new(1))),
        query.clone(),
    ];
    let other_store = [None, query];
    let unrestricted = [None, None];
    let first = acquire_wire(&host, &slots, &tag, 64, None, &limited).await;
    let mut waiting = std::pin::pin!(acquire_wire(&host, &slots, &tag, 64, None, &limited));
    assert!(poll(waiting.as_mut()).is_pending());
    let next = acquire_wire(&host, &slots, &tag, 64, None, &other_store).await;
    let independent = acquire_wire(&host, &slots, &tag, 64, None, &unrestricted).await;
    assert_eq!(host.available(), 0);
    drop(first);
    assert!(poll(waiting.as_mut()).is_ready());
    drop((next, independent));
    assert_eq!(host.available(), 3);
}

#[tokio::test]
async fn third_read_waits_and_cancelled_waiter_returns_its_bucket_permit() {
    let host = Arc::new(WeightedIoLimiter::new(4));
    let slots = Arc::new(Semaphore::new(4));
    let tag = TenantTag::default();
    let query = Arc::new(goose_vector::ReadLimiter::new(2));
    let bucket = Arc::new(goose_vector::ReadLimiter::new(3));
    let limits = [Some(bucket.clone()), Some(query.clone())];
    let first = acquire_wire(&host, &slots, &tag, 1, None, &limits).await;
    let second = acquire_wire(&host, &slots, &tag, 1, None, &limits).await;
    {
        let mut waiting = std::pin::pin!(acquire_wire(&host, &slots, &tag, 1, None, &limits));
        assert!(poll(waiting.as_mut()).is_pending());
        assert_eq!(bucket.available(), 0);
    }
    assert_eq!(bucket.available(), 1);
    drop((first, second));
    assert_eq!(
        (query.available(), bucket.available(), host.available()),
        (2, 3, 4)
    );
}

#[tokio::test]
async fn wire_admission_only_charges_attempts_that_were_issued() {
    let queue = Arc::new(WeightedIoLimiter::new(1));
    let slots = Arc::new(Semaphore::new(1));
    let tag = TenantTag::default();
    drop(acquire_wire(&queue, &slots, &tag, 8192, None, &[None, None]).await);
    let mut issued = acquire_wire(&queue, &slots, &tag, 8192, None, &[None, None]).await;
    issued.transferred(16384);
    drop(issued);
    let snapshot = &queue.snapshot()[0];
    assert_eq!((snapshot.total_cost, snapshot.completed_ops), (16384, 1));
    assert_eq!(queue.available(), 1);
}

#[tokio::test]
async fn backlogged_range_requests_receive_proportional_service() {
    let l = WeightedIoLimiter::new(1);
    let a = TenantTag::new("a", 100).unwrap();
    let b = TenantTag::new("b", 300).unwrap();
    let held = l.acquire(&TenantTag::default(), 4096).await;
    let mut requests: Vec<_> = [&a, &b]
        .map(|tag| {
            (0..80)
                .map(|_| Box::pin(l.acquire(tag, 12288)))
                .collect::<VecDeque<_>>()
        })
        .into();
    for q in &mut requests {
        for f in q {
            assert!(poll(f.as_mut()).is_pending());
        }
    }
    drop(held);
    let mut granted = [0; 2];
    for _ in 0..80 {
        let (i, permit) = requests
            .iter_mut()
            .enumerate()
            .find_map(|(i, q)| match poll(q.front_mut()?.as_mut()) {
                Poll::Ready(p) => Some((i, p)),
                Poll::Pending => None,
            })
            .expect("work conserving");
        drop(requests[i].pop_front());
        granted[i] += 1;
        drop(permit);
    }
    assert_eq!(granted, [20, 60]);
}
