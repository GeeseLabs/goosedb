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

use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::GlobalContext;
use goose_ir::TenantTag;
use goose_vector::io_scheduler::*;
use goose_vector::*;

#[test]
fn interruptible_admission_leaves_the_queue_when_interrupted() {
    let limiter = WeightedIoLimiter::new(1);
    let tenant = TenantTag::default();
    let held = limiter.try_acquire(&tenant, 1).unwrap();
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            limiter.acquire_blocking_interruptible(
                &tenant,
                1,
                QueryDeadline::default(),
                Duration::from_millis(5),
                || stop.load(Ordering::Acquire),
            )
        });
        while limiter.statistics().queued == 0 {
            std::thread::yield_now();
        }
        stop.store(true, Ordering::Release);
        let error = waiter.join().unwrap().err().expect("interrupted admission");
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
    });
    assert_eq!(limiter.statistics().queued, 0);
    drop(held);
    assert_eq!(limiter.available(), 1);
    // A granted request is unaffected by the interrupt check.
    let permit = limiter.acquire_blocking_interruptible(
        &tenant,
        1,
        QueryDeadline::default(),
        Duration::from_millis(5),
        || false,
    );
    assert!(permit.is_ok());
}

#[test]
fn interruptible_admission_rechecks_the_interrupt_when_granted() {
    let limiter = WeightedIoLimiter::new(1);
    let tenant = TenantTag::default();
    let held = limiter.try_acquire(&tenant, 1).unwrap();
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        // The poll never ends on its own here, so only the grant can wake the waiter.
        let waiter = scope.spawn(|| {
            limiter.acquire_blocking_interruptible(
                &tenant,
                1,
                QueryDeadline::default(),
                Duration::from_secs(3600),
                || stop.load(Ordering::Acquire),
            )
        });
        while limiter.statistics().queued == 0 {
            std::thread::yield_now();
        }
        stop.store(true, Ordering::Release);
        drop(held);
        let error = waiter.join().unwrap().err().expect("interrupted admission");
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
    });
    // The refused grant went back to the queue.
    assert_eq!(limiter.statistics().queued, 0);
    assert_eq!(limiter.available(), 1);
    assert!(limiter.try_acquire(&tenant, 1).is_some());
}

#[test]
fn host_io_scheduler_scales_object_capacity_by_cores_and_keeps_disk_low() {
    let cases = [
        (1, 16, 4, 8),
        (2, 32, 8, 16),
        (4, 64, 16, 32),
        (8, 128, 32, 64),
        (16, 256, 64, 128),
        (32, 512, 128, 256),
        (64, 1024, 256, 512),
        (128, 2048, 512, 1024),
        (256, 4096, 512, 2048),
    ];
    for (cores, exp_obj, exp_disk, exp_net) in cases {
        let s = HostIoScheduler::for_cores(cores);
        assert_eq!(s.object_capacity(), exp_obj, "cores={cores} object");
        assert_eq!(s.disk_capacity(), exp_disk, "cores={cores} disk");
        assert_eq!(s.network_capacity(), exp_net, "cores={cores} network");
        assert!(s.disk_capacity() <= 512);
    }
}

#[test]
fn host_io_scheduler_follows_host_context_and_env_override() {
    let small = GlobalContext::isolated().parallelism(4).build();
    assert_eq!(HostIoScheduler::for_host(&small).object_capacity(), 64);
    assert_eq!(HostIoScheduler::for_host(&small).disk_capacity(), 16);

    let large = GlobalContext::isolated().parallelism(32).build();
    assert_eq!(HostIoScheduler::for_host(&large).object_capacity(), 512);
    assert_eq!(HostIoScheduler::for_host(&large).disk_capacity(), 128);

    let tuned = GlobalContext::isolated()
        .parallelism(32)
        .env("GOOSE_OBJECT_IO_CONCURRENCY", "384")
        .build();
    assert_eq!(HostIoScheduler::for_host(&tuned).object_capacity(), 384);
    assert_eq!(HostIoScheduler::for_host(&tuned).disk_capacity(), 128);

    // Invalid or zero env values fall back to the core-scaled default.
    let invalid = GlobalContext::isolated()
        .parallelism(16)
        .env("GOOSE_OBJECT_IO_CONCURRENCY", "0")
        .build();
    assert_eq!(HostIoScheduler::for_host(&invalid).object_capacity(), 256);
}

#[test]
fn weighted_io_limiter_for_host_uses_explicit_host_clock_without_entering_tls() {
    use std::sync::Arc;
    use std::task::Context;
    use std::task::Poll;
    use std::task::Waker;

    let sim = goose_ir::runtime::SimRuntime::from_seed(7);
    let host = GlobalContext::isolated()
        .unix_micros(1_000_000)
        .simulation(Arc::clone(&sim))
        .build();

    let limiter = WeightedIoLimiter::for_host(Arc::clone(&host), 1);
    let tenant = TenantTag::default();
    let held = limiter.try_acquire(&tenant, 4096).unwrap();

    let mut queued = Box::pin(limiter.acquire(&tenant, 4096));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(
        std::future::Future::poll(queued.as_mut(), &mut cx),
        Poll::Pending
    ));

    // Advance the explicit host clock by 2,500 us (2,500,000 ns) without calling `host.enter()`.
    sim.advance_by(2_500_000);
    drop(held);
    let Poll::Ready(permit) = std::future::Future::poll(queued.as_mut(), &mut cx) else {
        panic!("expected permit after slot release");
    };
    drop(permit);

    assert_eq!(limiter.statistics().wait_micros, 2_500);
}

#[test]
fn wire_chunk_compression_for_host_isolates_per_host_codec_without_tls() {
    use std::sync::Arc;

    struct MarkerCodec(u8);
    impl WireChunkCompression for MarkerCodec {
        fn compress(&self, raw: &[u8]) -> Option<Vec<u8>> {
            let mut out = Vec::with_capacity(raw.len() + 1);
            out.push(self.0);
            out.extend_from_slice(raw);
            Some(out)
        }
        fn decompress(
            &self,
            compressed: &[u8],
            _uncompressed_len: usize,
        ) -> exn::Result<Vec<u8>, VectorError> {
            Ok(compressed[1..].to_vec())
        }
    }

    let host_a = GlobalContext::isolated().build();
    let host_b = GlobalContext::isolated().build();
    install_wire_chunk_compression_for_host(&host_a, Arc::new(MarkerCodec(0xA)));
    install_wire_chunk_compression_for_host(&host_b, Arc::new(MarkerCodec(0xB)));

    let encoded_a = wire_chunk_compression_for_host(&host_a)
        .unwrap()
        .compress(b"abc")
        .unwrap();
    let encoded_b = wire_chunk_compression_for_host(&host_b)
        .unwrap()
        .compress(b"abc")
        .unwrap();
    assert_eq!(encoded_a[0], 0xA);
    assert_eq!(encoded_b[0], 0xB);
}
