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

#[cfg(target_os = "linux")]
use goose_io::PreadFile;
#[cfg(target_os = "linux")]
use goose_io::test_utils::pread::PreadFileTestExt;
use goose_io::test_utils::uring::*;
#[cfg(target_os = "linux")]
use imp::PooledUring;
#[cfg(target_os = "linux")]
use imp::ScanStrategyCache;

#[test]
fn coalesce_merges_adjacent_and_small_gaps_respecting_cap() {
    let reqs = vec![
        ColumnRangeReq {
            col_idx: 2,
            start: 1000,
            len: 500,
        },
        ColumnRangeReq {
            col_idx: 0,
            start: 0,
            len: 400,
        },
        ColumnRangeReq {
            col_idx: 1,
            start: 400,
            len: 600,
        },
        ColumnRangeReq {
            col_idx: 3,
            start: 100_000,
            len: 200,
        },
    ];
    let (spans, deferred) = coalesce_column_ranges(reqs, COALESCE_MAX_GAP_BYTES);
    assert!(deferred.is_empty());
    assert_eq!(spans.len(), 2);
    assert_eq!(spans[0].start, 0);
    assert_eq!(spans[0].len, 1500);
    assert_eq!(
        spans[0].slices,
        vec![(0, 0, 400), (1, 400, 600), (2, 1000, 500)]
    );
    assert_eq!(spans[1].start, 100_000);
    assert_eq!(spans[1].len, 200);
    assert_eq!(spans[1].slices, vec![(3, 0, 200)]);
}

/// Kernel and policy denials disable `io_uring` for the process; resource pressure only
/// fails the current checkout.
#[cfg(target_os = "linux")]
#[test]
fn permanent_uring_errors_are_kernel_and_policy_denials() {
    for errno in [libc::ENOSYS, libc::EPERM, libc::EACCES] {
        assert!(is_permanent_uring_unavailable_errno(errno), "errno {errno}");
    }
    for errno in [libc::ENOMEM, libc::EMFILE, libc::ENFILE, libc::EINTR] {
        assert!(
            !is_permanent_uring_unavailable_errno(errno),
            "errno {errno}"
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn uring_reads_unaligned_and_eof_slices_in_buffered_and_direct_modes() {
    use std::io::Write;

    let mut tmp = tempfile::NamedTempFile::new().unwrap();
    // Odd length (not 4K-aligned) exercising both head_trim and EOF tail alignment.
    let payload: Vec<u8> = (0..131_777usize)
        .map(|i| ((i * 31 + 7) & 0xFF) as u8)
        .collect();
    tmp.write_all(&payload).unwrap();
    tmp.flush().unwrap();

    let pread = PreadFile::open(tmp.path()).unwrap();
    let reqs = vec![
        ColumnRangeReq {
            col_idx: 0,
            start: 13,
            len: 777,
        },
        ColumnRangeReq {
            col_idx: 1,
            start: 4090,
            len: 5000,
        },
        ColumnRangeReq {
            col_idx: 2,
            start: 129_000,
            len: payload.len() - 129_000,
        },
    ];

    for mode in [LocalIoMode::UringBuffered, LocalIoMode::UringDirect] {
        let Some(mut ring) = PooledUring::acquire_with_mode(mode) else {
            // Skip cleanly on kernels where io_uring is blocked by seccomp.
            return;
        };
        let chunks = ring
            .read_ranges_blocking(&pread, reqs.clone(), 0, true)
            .unwrap();
        assert_eq!(chunks.len(), 3);
        for req in &reqs {
            let got = chunks[&req.col_idx].data();
            let want = &payload[req.start as usize..req.start as usize + req.len];
            assert_eq!(
                got.as_ref(),
                want,
                "mismatch for col {} in mode {mode:?}",
                req.col_idx
            );
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn uring_rejects_foreign_reap_and_discard_with_identical_batch_and_slot_numbers() {
    use std::io::Write;

    let host = goose_ir::GlobalContext::builder_from_host().build();
    host.set_extension(std::sync::Arc::new(
        goose_io::IoGlobalContext::default().with_local_io_concurrency(4),
    ));
    let _host = host.enter();
    let mut tmp = tempfile::NamedTempFile::new().unwrap();
    tmp.write_all(&[0xAA; 4096]).unwrap();
    tmp.write_all(&[0xBB; 4096]).unwrap();
    let file = PreadFile::open(tmp.path()).unwrap();

    for discard in [false, true] {
        let acquire = || PooledUring::acquire_with_mode(LocalIoMode::UringBuffered);
        let (Some(mut owner), Some(mut other)) = (acquire(), acquire()) else {
            eprintln!("Skipping cross-driver test: io_uring unavailable");
            return;
        };
        // Each checkout starts at batch 1, slot 0. No CQEs have been reaped yet.
        let submit = |ring: &mut PooledUring, start| {
            let req = ColumnRangeReq {
                col_idx: 0,
                start,
                len: 4096,
            };
            ring.submit_batch(&file, vec![req], false, 0).unwrap()
        };
        let foreign = submit(&mut owner, 0);
        let local = submit(&mut other, 4096);
        assert_eq!(owner.slot_counts(), (1, 1));
        assert_eq!(other.slot_counts(), (1, 1));

        if discard {
            other.discard_batch(foreign);
        } else {
            let err = other.reap_batch(foreign, true).unwrap_err();
            assert_eq!(err.code, goose_ir::ErrorCode::Internal);
        }
        assert_eq!(owner.slot_counts(), (1, 1));
        assert_eq!(other.slot_counts(), (1, 1));
        let chunks = other.reap_batch(local, false).unwrap();
        assert_eq!(chunks[&0].data().as_ref(), &[0xBB; 4096]);
        assert_eq!(other.slot_counts(), (0, 0));
        // The owner drains the orphaned read on return to the pool.
        drop(owner);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn uring_discard_and_drop_are_cancellation_safe() {
    use std::io::Write;

    let mut tmp = tempfile::NamedTempFile::new().unwrap();
    let payload = vec![0xABu8; 256 * 1024];
    tmp.write_all(&payload).unwrap();
    tmp.flush().unwrap();
    let pread = PreadFile::open(tmp.path()).unwrap();

    let Some(mut ring) = PooledUring::acquire_with_mode(LocalIoMode::UringBuffered) else {
        return;
    };
    let handle = ring
        .submit_batch(
            &pread,
            vec![
                ColumnRangeReq {
                    col_idx: 0,
                    start: 0,
                    len: 65536,
                },
                ColumnRangeReq {
                    col_idx: 1,
                    start: 131072,
                    len: 65536,
                },
            ],
            false,
            0,
        )
        .unwrap();
    assert_eq!(ring.slot_counts(), (2, 2));
    ring.discard_batch(handle);
    assert_eq!(ring.slot_counts(), (0, 0));
    // Ring must remain completely reusable after discarding an in-flight batch.
    let chunks = ring
        .read_ranges_blocking(
            &pread,
            vec![ColumnRangeReq {
                col_idx: 7,
                start: 100,
                len: 4096,
            }],
            0,
            true,
        )
        .unwrap();
    assert_eq!(chunks[&7].data().len(), 4096);
    assert!(chunks[&7].data().iter().all(|&b| b == 0xAB));
}

#[cfg(target_os = "linux")]
#[test]
fn uring_speculative_prefetch_never_deadlocks_under_single_device_slot() {
    use std::io::Write;

    let host = goose_ir::GlobalContext::builder_from_host().build();
    let io = std::sync::Arc::new(goose_io::IoGlobalContext::default().with_local_io_concurrency(1));
    host.set_extension(io);
    let _host = host.enter();

    let mut tmp = tempfile::NamedTempFile::new().unwrap();
    let payload = vec![0x5Au8; 64 * 1024];
    tmp.write_all(&payload).unwrap();
    tmp.flush().unwrap();
    let pread = PreadFile::open(tmp.path()).unwrap();

    let Some(mut ring) = PooledUring::acquire_with_mode(LocalIoMode::UringBuffered) else {
        return;
    };
    // Hold the sole device slot; speculative submit must defer instead of blocking.
    let _held = pread.device().acquire(4096).unwrap();
    let handle = ring
        .submit_batch(
            &pread,
            vec![ColumnRangeReq {
                col_idx: 0,
                start: 0,
                len: 8192,
            }],
            true,
            0,
        )
        .unwrap();
    // Reaping with include_deferred=false succeeds immediately with empty map.
    let chunks = ring.reap_batch(handle, false).unwrap();
    assert!(chunks.is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn uring_overlapping_lookahead_and_demand_batches_reap_independently() {
    use std::io::Write;

    let mut tmp = tempfile::NamedTempFile::new().unwrap();
    let payload: Vec<u8> = (0..262_144usize)
        .map(|i| ((i * 17 + 3) & 0xFF) as u8)
        .collect();
    tmp.write_all(&payload).unwrap();
    tmp.flush().unwrap();
    let pread = PreadFile::open(tmp.path()).unwrap();

    let Some(mut ring) = PooledUring::acquire_with_mode(LocalIoMode::UringDirect) else {
        return;
    };
    // Submit lookahead batch 1 asynchronously, then submit & reap demand batch 2 while
    // batch 1 is still in flight on the same ring, then reap batch 1.
    let h1 = ring
        .submit_batch(
            &pread,
            vec![
                ColumnRangeReq {
                    col_idx: 10,
                    start: 512,
                    len: 20_000,
                },
                ColumnRangeReq {
                    col_idx: 11,
                    start: 100_000,
                    len: 12_345,
                },
            ],
            true,
            1 << 20,
        )
        .unwrap();
    let c2 = ring
        .read_ranges_blocking(
            &pread,
            vec![ColumnRangeReq {
                col_idx: 20,
                start: 200_000,
                len: 40_000,
            }],
            0,
            true,
        )
        .unwrap();
    assert_eq!(c2[&20].data().as_ref(), &payload[200_000..240_000]);

    let c1 = ring.reap_batch(h1, true).unwrap();
    assert_eq!(c1[&10].data().as_ref(), &payload[512..20_512]);
    assert_eq!(c1[&11].data().as_ref(), &payload[100_000..112_345]);
}

#[cfg(target_os = "linux")]
#[test]
fn uring_speculative_respects_tight_budget_without_submitting() {
    use std::io::Write;

    let mut tmp = tempfile::NamedTempFile::new().unwrap();
    tmp.write_all(&vec![0x11u8; 64 * 1024]).unwrap();
    tmp.flush().unwrap();
    let pread = PreadFile::open(tmp.path()).unwrap();

    let Some(mut ring) = PooledUring::acquire_with_mode(LocalIoMode::UringDirect) else {
        return;
    };
    // Budget smaller than one 4K aligned span defers cleanly.
    let h = ring
        .submit_batch(
            &pread,
            vec![ColumnRangeReq {
                col_idx: 0,
                start: 0,
                len: 16_384,
            }],
            true,
            1024,
        )
        .unwrap();
    let chunks = ring.reap_batch(h, false).unwrap();
    assert!(chunks.is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn uring_demand_multi_span_never_deadlocks_under_single_device_slot() {
    use std::io::Write;

    let host = goose_ir::GlobalContext::builder_from_host().build();
    let io = std::sync::Arc::new(goose_io::IoGlobalContext::default().with_local_io_concurrency(1));
    host.set_extension(io);
    let _host = host.enter();

    let mut tmp = tempfile::NamedTempFile::new().unwrap();
    let payload: Vec<u8> = (0..262_144usize)
        .map(|i| ((i * 13 + 5) & 0xFF) as u8)
        .collect();
    tmp.write_all(&payload).unwrap();
    tmp.flush().unwrap();
    let pread = PreadFile::open(tmp.path()).unwrap();

    let Some(mut ring) = PooledUring::acquire_with_mode(LocalIoMode::UringBuffered) else {
        return;
    };
    let reqs = vec![
        ColumnRangeReq {
            col_idx: 0,
            start: 0,
            len: 8192,
        },
        ColumnRangeReq {
            col_idx: 1,
            start: 65_536,
            len: 8192,
        },
        ColumnRangeReq {
            col_idx: 2,
            start: 196_608,
            len: 8192,
        },
    ];
    let chunks = ring
        .read_ranges_blocking(&pread, reqs.clone(), 0, true)
        .unwrap();
    for req in &reqs {
        assert_eq!(
            chunks[&req.col_idx].data().as_ref(),
            &payload[req.start as usize..req.start as usize + req.len]
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn uring_overlapping_lookahead_and_demand_never_deadlocks_under_tight_device_slots() {
    use std::io::Write;

    let host = goose_ir::GlobalContext::builder_from_host().build();
    let io = std::sync::Arc::new(goose_io::IoGlobalContext::default().with_local_io_concurrency(2));
    host.set_extension(io);
    let _host = host.enter();

    let mut tmp = tempfile::NamedTempFile::new().unwrap();
    let payload: Vec<u8> = (0..262_144usize)
        .map(|i| ((i * 29 + 1) & 0xFF) as u8)
        .collect();
    tmp.write_all(&payload).unwrap();
    tmp.flush().unwrap();
    let pread = PreadFile::open(tmp.path()).unwrap();

    let Some(mut ring) = PooledUring::acquire_with_mode(LocalIoMode::UringBuffered) else {
        return;
    };
    // Saturate both device slots with lookahead batch 1, then run a 2-span demand batch 2.
    let h1 = ring
        .submit_batch(
            &pread,
            vec![
                ColumnRangeReq {
                    col_idx: 0,
                    start: 0,
                    len: 8192,
                },
                ColumnRangeReq {
                    col_idx: 1,
                    start: 65_536,
                    len: 8192,
                },
            ],
            true,
            0,
        )
        .unwrap();
    let c2 = ring
        .read_ranges_blocking(
            &pread,
            vec![
                ColumnRangeReq {
                    col_idx: 2,
                    start: 131_072,
                    len: 8192,
                },
                ColumnRangeReq {
                    col_idx: 3,
                    start: 196_608,
                    len: 8192,
                },
            ],
            0,
            true,
        )
        .unwrap();
    assert_eq!(c2[&2].data().as_ref(), &payload[131_072..139_264]);
    assert_eq!(c2[&3].data().as_ref(), &payload[196_608..204_800]);
    let c1 = ring.reap_batch(h1, true).unwrap();
    assert_eq!(c1[&0].data().as_ref(), &payload[0..8192]);
    assert_eq!(c1[&1].data().as_ref(), &payload[65_536..73_728]);
}

#[cfg(target_os = "linux")]
#[test]
fn uring_lookahead_plus_budget_deferred_demand_never_deadlocks_under_single_slot() {
    use std::io::Write;

    let host = goose_ir::GlobalContext::builder_from_host().build();
    let io = std::sync::Arc::new(goose_io::IoGlobalContext::default().with_local_io_concurrency(1));
    host.set_extension(io);
    let _host = host.enter();

    let mut tmp = tempfile::NamedTempFile::new().unwrap();
    let payload: Vec<u8> = (0..262_144usize)
        .map(|i| ((i * 7 + 11) & 0xFF) as u8)
        .collect();
    tmp.write_all(&payload).unwrap();
    tmp.flush().unwrap();
    let pread = PreadFile::open(tmp.path()).unwrap();

    let Some(mut ring) = PooledUring::acquire_with_mode(LocalIoMode::UringBuffered) else {
        return;
    };
    // Lookahead takes the sole slot; demand batch has 2 spans with tight budget forcing span 2
    // into deferred synchronous PreadFile fallback — must drain lookahead without deadlocking.
    let h1 = ring
        .submit_batch(
            &pread,
            vec![ColumnRangeReq {
                col_idx: 0,
                start: 0,
                len: 8192,
            }],
            true,
            0,
        )
        .unwrap();
    let c2 = ring
        .read_ranges_blocking(
            &pread,
            vec![
                ColumnRangeReq {
                    col_idx: 1,
                    start: 65_536,
                    len: 8192,
                },
                ColumnRangeReq {
                    col_idx: 2,
                    start: 131_072,
                    len: 8192,
                },
            ],
            8192,
            true,
        )
        .unwrap();
    assert_eq!(c2[&1].data().as_ref(), &payload[65_536..73_728]);
    assert_eq!(c2[&2].data().as_ref(), &payload[131_072..139_264]);
    let c1 = ring.reap_batch(h1, true).unwrap();
    assert_eq!(c1[&0].data().as_ref(), &payload[0..8192]);
}

#[cfg(target_os = "linux")]
#[test]
fn uring_lookahead_plus_direct_pread_never_deadlocks_under_concurrency_1_and_2() {
    use std::io::Write;

    let mut tmp = tempfile::NamedTempFile::new().unwrap();
    let payload: Vec<u8> = (0..262_144usize)
        .map(|i| ((i * 19 + 3) & 0xFF) as u8)
        .collect();
    tmp.write_all(&payload).unwrap();
    tmp.flush().unwrap();

    for concurrency in [1usize, 2usize] {
        let host = goose_ir::GlobalContext::builder_from_host().build();
        let io = std::sync::Arc::new(
            goose_io::IoGlobalContext::default().with_local_io_concurrency(concurrency),
        );
        host.set_extension(io);
        let _host = host.enter();

        let pread = PreadFile::open(tmp.path()).unwrap();
        let Some(mut ring) = PooledUring::acquire_with_mode(LocalIoMode::UringBuffered) else {
            return;
        };
        // Submit speculative lookahead; then call synchronous PreadFile::read_bytes_at
        // directly on the same thread (bypassing LocalUring drain). Because speculative
        // admission always leaves >= 1 permit free, this must never deadlock for any C >= 1.
        let h1 = ring
            .submit_batch(
                &pread,
                vec![ColumnRangeReq {
                    col_idx: 0,
                    start: 0,
                    len: 8192,
                }],
                true,
                0,
            )
            .unwrap();
        let sync_bytes = pread.read_bytes_at(65_536, 8192).unwrap();
        assert_eq!(sync_bytes.as_ref(), &payload[65_536..73_728]);
        let c1 = ring.reap_batch(h1, true).unwrap();
        assert_eq!(c1[&0].data().as_ref(), &payload[0..8192]);

        // Verify budget-capped demand read omits over-budget spans when include_deferred=false.
        let partial = ring
            .read_ranges_blocking(
                &pread,
                vec![
                    ColumnRangeReq {
                        col_idx: 1,
                        start: 0,
                        len: 8192,
                    },
                    ColumnRangeReq {
                        col_idx: 2,
                        start: 131_072,
                        len: 8192,
                    },
                ],
                8192,
                false,
            )
            .unwrap();
        assert_eq!(partial.len(), 1);
        assert_eq!(partial[&1].data().as_ref(), &payload[0..8192]);
        assert!(!partial.contains_key(&2));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn scan_strategy_cache_shares_single_probe_across_drivers_and_clears_on_return() {
    use std::io::Write;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    // Create a sparse >= 8 MiB file so `ScanStrategyCache` admits it as a large file.
    let mut tmp = tempfile::NamedTempFile::new().unwrap();
    let file_len = DIRECT_MIN_FILE_BYTES + 4 * 1024 * 1024;
    tmp.as_file().set_len(file_len).unwrap();
    tmp.write_all(b"PAR1").unwrap();
    tmp.flush().unwrap();
    let pread = PreadFile::open(tmp.path()).unwrap();

    assert_eq!(imp::select_probe_offset(file_len, 4), file_len / 2);
    assert_eq!(
        imp::select_probe_offset(file_len, file_len - 4096),
        file_len / 2
    );
    assert_eq!(
        imp::select_probe_offset(file_len, 2 * 1024 * 1024),
        2 * 1024 * 1024
    );

    let probe_calls = Arc::new(AtomicUsize::new(0));
    let cache = ScanStrategyCache::new();
    // Simulate Linux XFS/ext4 async readahead: the first RWF_NOWAIT probe sees cold (true),
    // and any subsequent probe on the same file would see warm (false).
    let calls_first = Arc::clone(&probe_calls);
    let first = cache.probe_and_record_with(&pread, file_len / 2, |_f, off| {
        assert_eq!(off, file_len / 2);
        calls_first.fetch_add(1, Ordering::SeqCst) == 0
    });
    assert_ne!(first, imp::FileIoStrategy::BypassToPread);
    assert_eq!(probe_calls.load(Ordering::SeqCst), 1);

    // Concurrent follow-up probes across 8 threads must all hit the cached decision without
    // issuing a second probe.
    std::thread::scope(|s| {
        for _ in 0..8 {
            let cache = cache.clone();
            let pread = pread.clone();
            let calls = Arc::clone(&probe_calls);
            s.spawn(move || {
                let strategy = cache.probe_and_record_with(&pread, 4, |_f, _off| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    false
                });
                assert_eq!(strategy, first);
            });
        }
    });
    assert_eq!(probe_calls.load(Ordering::SeqCst), 1);

    // All 16 driver rings sharing `cache` must select io_uring even when queried at offset 4
    // (Row Group 0 immediately after PAR1), and dropping them must clear per-scan state so a
    // later warm scan does not inherit the stale cold decision.
    let mut rings: Vec<PooledUring> = (0..16)
        .filter_map(|_| {
            PooledUring::acquire_with_mode_and_cache(LocalIoMode::Auto, Some(cache.clone()))
        })
        .collect();
    if rings.is_empty() {
        return;
    }
    for ring in &mut rings {
        assert!(ring.should_use_uring(&pread, 4));
    }

    // Runtime O_DIRECT downgrade recorded on the shared cache must be observed by another ring
    // sharing the same scan cache.
    cache.downgrade_direct(pread.file_id());
    if let Some(mut late_ring) =
        PooledUring::acquire_with_mode_and_cache(LocalIoMode::Auto, Some(cache.clone()))
    {
        assert!(late_ring.should_use_uring(&pread, 4));
    }

    drop(rings);
    drop(cache);

    // A fresh scan with a warm-probed cache reusing a ring from RING_POOL must bypass io_uring.
    let warm_cache = ScanStrategyCache::new();
    let warm_strategy = warm_cache.probe_and_record_with(&pread, file_len / 2, |_f, _off| false);
    assert_eq!(warm_strategy, imp::FileIoStrategy::BypassToPread);
    if let Some(mut next_ring) =
        PooledUring::acquire_with_mode_and_cache(LocalIoMode::Auto, Some(warm_cache))
    {
        assert!(!next_ring.should_use_uring(&pread, 4));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn scan_strategy_cache_probes_distinct_files_concurrently_outside_lock() {
    let f1 = tempfile::NamedTempFile::new().unwrap();
    let f2 = tempfile::NamedTempFile::new().unwrap();
    let file_len = DIRECT_MIN_FILE_BYTES + 4096;
    f1.as_file().set_len(file_len).unwrap();
    f2.as_file().set_len(file_len).unwrap();
    let p1 = PreadFile::open(f1.path()).unwrap();
    let p2 = PreadFile::open(f2.path()).unwrap();

    let cache = ScanStrategyCache::new();
    // Both threads must enter their `probe_fn` concurrently and meet at the barrier;
    // holding `self.entries.lock()` across the blocking syscall probe would deadlock here.
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    std::thread::scope(|s| {
        for pread in [&p1, &p2] {
            let cache = cache.clone();
            let barrier = std::sync::Arc::clone(&barrier);
            s.spawn(move || {
                let strategy = cache.probe_and_record_with(pread, file_len / 2, |_f, _off| {
                    barrier.wait();
                    false
                });
                assert_eq!(strategy, imp::FileIoStrategy::BypassToPread);
            });
        }
    });
}

#[test]
fn lookahead_covers_alignment_and_merged_gaps_without_wrapping() {
    let block = DIRECT_ALIGN as u64;
    let gap = COALESCE_MAX_GAP_BYTES;
    for distance in [0, gap, gap + 1, 2 * gap] {
        let reqs = vec![
            ColumnRangeReq {
                col_idx: 0,
                start: block - 1,
                len: 2,
            },
            ColumnRangeReq {
                col_idx: 1,
                start: block + 1 + distance,
                len: 3,
            },
        ];
        let budget = local_read_budget(5, reqs.len());
        let (spans, deferred) = coalesce_column_ranges(reqs, gap);
        assert!(deferred.is_empty());
        let needed: u64 = spans
            .iter()
            .map(|span| {
                let end = span.start + span.len as u64;
                (end.div_ceil(block) - span.start / block) * block
            })
            .sum();
        assert!(needed > 5 && needed <= budget);
    }
    assert_eq!(local_read_budget(2, 1), 2 * block);
    assert_eq!(local_read_budget(0, 4), 0);
    assert_eq!(local_read_budget(u64::MAX - 1, 2), u64::MAX);
}

#[cfg(target_os = "linux")]
#[test]
fn auto_mode_promotes_repeated_cold_scan_to_buffered_when_file_fits_in_ram() {
    let f_fits = tempfile::NamedTempFile::new().unwrap();
    let file_len = DIRECT_MIN_FILE_BYTES + 4096;
    f_fits.as_file().set_len(file_len).unwrap();
    let pread_fits = PreadFile::open(f_fits.path()).unwrap();

    // Host memory 128 MiB -> cache budget 32 MiB >= ~8 MiB file.
    let fits_ctx = goose_ir::GlobalContext::builder_from_host()
        .cgroup_memory_limit_bytes(Some(128 * 1024 * 1024))
        .build();
    {
        let _guard = fits_ctx.enter();
        let scan1 = ScanStrategyCache::new();
        let s1 = scan1.probe_and_record_with(&pread_fits, file_len / 2, |_f, _off| true);
        if s1 != imp::FileIoStrategy::DirectUring {
            // Temp filesystem does not support O_DIRECT (e.g. tmpfs); nothing to promote.
            return;
        }
        // Within the same scan, concurrent/later probes keep DirectUring.
        let s1_same = scan1.probe_and_record_with(&pread_fits, 4, |_f, _off| true);
        assert_eq!(s1_same, imp::FileIoStrategy::DirectUring);

        // A later scan in the same process that still finds the file cold promotes to
        // BufferedUring so repeated interactive queries warm the OS page cache.
        let scan2 = ScanStrategyCache::new();
        let s2 = scan2.probe_and_record_with(&pread_fits, file_len / 2, |_f, _off| true);
        assert_eq!(s2, imp::FileIoStrategy::BufferedUring);

        // Once warm in page cache, Auto bypasses io_uring and resets direct-seen tracking.
        let scan3 = ScanStrategyCache::new();
        let s3 = scan3.probe_and_record_with(&pread_fits, file_len / 2, |_f, _off| false);
        assert_eq!(s3, imp::FileIoStrategy::BypassToPread);

        // If later evicted cold again, the next cold scan gets a fresh DirectUring pass.
        let scan4 = ScanStrategyCache::new();
        let s4 = scan4.probe_and_record_with(&pread_fits, file_len / 2, |_f, _off| true);
        assert_eq!(s4, imp::FileIoStrategy::DirectUring);
    }

    // A file larger than host_ram / 4 stays DirectUring across repeated cold scans
    // so oversized scans never thrash the OS page cache.
    let f_huge = tempfile::NamedTempFile::new().unwrap();
    f_huge.as_file().set_len(file_len).unwrap();
    let pread_huge = PreadFile::open(f_huge.path()).unwrap();
    let tight_ctx = goose_ir::GlobalContext::builder_from_host()
        .cgroup_memory_limit_bytes(Some(16 * 1024 * 1024))
        .build();
    {
        let _guard = tight_ctx.enter();
        let s1 =
            ScanStrategyCache::new().probe_and_record_with(&pread_huge, file_len / 2, |_, _| true);
        assert_eq!(s1, imp::FileIoStrategy::DirectUring);
        let s2 =
            ScanStrategyCache::new().probe_and_record_with(&pread_huge, file_len / 2, |_, _| true);
        assert_eq!(s2, imp::FileIoStrategy::DirectUring);
    }

    // Explicit host context on ScanStrategyCache::for_host bypasses an ambient tight context.
    let ambient_tight = goose_ir::GlobalContext::builder_from_host()
        .cgroup_memory_limit_bytes(Some(16 * 1024 * 1024))
        .build();
    let explicit_roomy = goose_ir::GlobalContext::builder_from_host()
        .independent_runtime()
        .cgroup_memory_limit_bytes(Some(128 * 1024 * 1024))
        .build();
    let explicit_io = goose_io::IoGlobalContext::of(&explicit_roomy);
    {
        let _ambient = ambient_tight.enter();
        let first = ScanStrategyCache::for_host(
            std::sync::Arc::clone(&explicit_roomy),
            std::sync::Arc::clone(&explicit_io),
        )
        .probe_and_record_with(&pread_huge, file_len / 2, |_, _| true);
        assert_eq!(first, imp::FileIoStrategy::DirectUring);
        let second = ScanStrategyCache::for_host(explicit_roomy, explicit_io)
            .probe_and_record_with(&pread_huge, file_len / 2, |_, _| true);
        assert_eq!(second, imp::FileIoStrategy::BufferedUring);
    }
}
