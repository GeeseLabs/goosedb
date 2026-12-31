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

use asyncband::event::ManualResetEvent;
use bytes::Bytes;
use goose_control::ControlError;
use goose_control::catalog_refresh::location_stamps;
use goose_control::catalog_refresh::location_stamps_with_limit;
use goose_control::catalog_refresh::refresh_tables;
use goose_control::catalog_refresh::stamp_probe_concurrency_for_host;
use goose_io::BoxFuture;
use goose_io::IoError;
use goose_io::ObjectStore;
use goose_ir::GlobalContext;

/// Versions `s3://fixture/part-<n>` as length `n` and version `10 * n`, leaving part 13
/// unversioned. Each probe yields once so concurrent probes overlap.
#[derive(Default)]
struct VersionedStore {
    in_flight: AtomicUsize,
    peak: AtomicUsize,
    probes: AtomicUsize,
}

impl ObjectStore for VersionedStore {
    fn version<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
        Box::pin(async move {
            self.probes.fetch_add(1, Ordering::Relaxed);
            let now = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
            self.peak.fetch_max(now, Ordering::AcqRel);
            tokio::task::yield_now().await;
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
            let n: u64 = key.rsplit('-').next().unwrap().parse().unwrap();
            Ok((n != 13).then_some((n, 10 * n)))
        })
    }

    fn file_len<'a>(&'a self, _: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async { Ok(0) })
    }

    fn get_range<'a>(
        &'a self,
        _: &'a str,
        _: u64,
        _: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async { Ok(Bytes::new()) })
    }
}

#[test]
fn remote_location_stamps_probe_concurrently_and_stay_sorted() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let local = dir.join("local.parquet");
    std::fs::write(&local, b"fixture").unwrap();
    let local = local.to_string_lossy().into_owned();
    let part = |n: u64| format!("s3://fixture/part-{n}");

    let parts = (0..150).rev().filter(|&n| n != 13);
    let mut locations: Vec<String> = parts.clone().map(part).collect();
    locations.insert(40, local.clone());
    let host = GlobalContext::current();
    let store = Arc::new(VersionedStore::default());
    let opened = Arc::clone(&store);
    let stamps = location_stamps(&host, &locations, |_| Ok(opened as Arc<dyn ObjectStore>))
        .unwrap()
        .unwrap();
    let mut expected: Vec<_> = parts.map(|n| (part(n), n, 10 * n)).collect();
    expected.push(goose_control::catalog_refresh::file_stamp(local.clone().into()).unwrap());
    expected.sort();
    assert_eq!(stamps, expected);
    assert_eq!(
        store.peak.load(Ordering::Acquire),
        stamp_probe_concurrency_for_host(&host)
    );
    assert_eq!(store.in_flight.load(Ordering::Acquire), 0);

    // One unversioned object makes the whole listing unstamped.
    locations.push(part(13));
    let store = Arc::new(VersionedStore::default());
    let opened = Arc::clone(&store);
    assert_eq!(
        location_stamps(&host, &locations, |_| Ok(opened as Arc<dyn ObjectStore>)).unwrap(),
        None
    );
    assert_eq!(store.probes.load(Ordering::Relaxed), 150);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Answers no probe until as many are in flight as one refresh may issue.
struct SaturatedStore {
    limit: usize,
    in_flight: AtomicUsize,
    peak: AtomicUsize,
    saturated: ManualResetEvent,
}

impl ObjectStore for SaturatedStore {
    fn version<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
        Box::pin(async move {
            let now = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
            self.peak.fetch_max(now, Ordering::AcqRel);
            if now == self.limit {
                self.saturated.set();
            }
            tokio::time::timeout(std::time::Duration::from_secs(10), self.saturated.wait())
                .await
                .expect("tables probe together up to the shared limit");
            // Give probes over the limit, if any, a chance to start before this one ends.
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
            Ok(Some((1, 1)))
        })
    }

    fn file_len<'a>(&'a self, _: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async { Ok(0) })
    }

    fn get_range<'a>(
        &'a self,
        _: &'a str,
        _: u64,
        _: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async { Ok(Bytes::new()) })
    }
}

/// Each table has half as many files as the limit, so the store saturates only when several
/// tables probe at once, and exceeds the limit unless they share it.
#[tokio::test(flavor = "multi_thread")]
async fn tables_probe_concurrently_under_one_shared_limit() {
    const TABLES: usize = 6;
    let host = GlobalContext::builder_from_host().build();
    let limit = stamp_probe_concurrency_for_host(&host);
    let store = Arc::new(SaturatedStore {
        limit,
        in_flight: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        saturated: ManualResetEvent::new(),
    });
    let probed = Arc::clone(&store);
    let host_for_refresh = Arc::clone(&host);
    let stamps = tokio::task::spawn_blocking(move || {
        let host_in_task = Arc::clone(&host_for_refresh);
        refresh_tables(&host_for_refresh, TABLES, TABLES, move |table, probes| {
            let files: Vec<_> = (0..limit / 2)
                .map(|file| format!("s3://fixture/{table}/{file}"))
                .collect();
            let store = Arc::clone(&probed);
            location_stamps_with_limit(&host_in_task, Some(probes), &files, |_| {
                Ok(store as Arc<dyn ObjectStore>)
            })
        })
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(store.peak.load(Ordering::Acquire), limit);
    assert_eq!(stamps.len(), TABLES);
    for (table, files) in stamps.into_iter().enumerate() {
        let files = files.unwrap();
        assert_eq!(files.len(), limit / 2);
        assert!(
            files
                .iter()
                .all(|(uri, ..)| uri.starts_with(&format!("s3://fixture/{table}/")))
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_failing_table_decides_the_error() {
    let started = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&started);
    let error = tokio::task::spawn_blocking(move || {
        // Other tests must not hold the helper that this one waits for.
        let host = GlobalContext::builder_from_host().build();
        let claimed = parking_lot::Mutex::new(0);
        let both_claimed = parking_lot::Condvar::new();
        refresh_tables(
            &host,
            64,
            2,
            move |table, _| -> exn::Result<(), ControlError> {
                seen.fetch_add(1, Ordering::AcqRel);
                // Both workers hold a table before either fails.
                let mut claimed = claimed.lock();
                *claimed += 1;
                both_claimed.notify_all();
                let wait = both_claimed.wait_while_for(
                    &mut claimed,
                    |claimed| *claimed < 2,
                    std::time::Duration::from_secs(10),
                );
                assert!(!wait.timed_out(), "two tables refresh together");
                exn::bail!(ControlError::internal(format!("table {table}")))
            },
        )
    })
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.message, "table 0");
    assert_eq!(started.load(Ordering::Acquire), 2);
}

#[test]
fn tables_refresh_in_order_without_a_runtime() {
    let order = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let seen = Arc::clone(&order);
    let host = GlobalContext::builder_from_host().build();
    let refreshed = refresh_tables(&host, 5, 5, move |table, _| {
        seen.lock().push(table);
        Ok(table * 10)
    })
    .unwrap();
    assert_eq!(refreshed, [0, 10, 20, 30, 40]);
    assert_eq!(*order.lock(), [0, 1, 2, 3, 4]);
}
