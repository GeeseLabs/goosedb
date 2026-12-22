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

use std::fs::File;
use std::io::Write;
use std::io::{self};
use std::sync::Arc;

use goose_io::pread::PreadFile;
use goose_io::test_utils::pread::FdPool;
use goose_io::test_utils::pread::PreadFileTestExt;
use goose_io::test_utils::pread::classify_pread_io_error;
use goose_ir::ErrorCode;
use parquet::file::reader::ChunkReader;

#[test]
fn classify_pread_io_error_separates_truncation_from_os_io() {
    let eof = classify_pread_io_error(
        "read page",
        io::Error::new(io::ErrorKind::UnexpectedEof, "short read"),
    );
    assert_eq!(eof.code, ErrorCode::DataCorruption);

    let eio = classify_pread_io_error("read page", io::Error::from_raw_os_error(5));
    assert_eq!(eio.code, ErrorCode::Transport);

    let interrupted = classify_pread_io_error(
        "read page",
        io::Error::new(io::ErrorKind::TimedOut, "nfs timeout"),
    );
    assert_eq!(interrupted.code, ErrorCode::Transport);
}

#[test]
fn bounded_fd_pool_caps_open_handles_and_reopens_transparently() {
    let dir = tempfile::tempdir().unwrap();
    let pool = Arc::new(parking_lot::Mutex::new(FdPool::with_capacity(4)));
    let mut files = Vec::new();
    for i in 0..40u32 {
        let path = dir.path().join(format!("shard_{i:03}.bin"));
        let payload = format!("payload-shard-{i:03}-{}", "x".repeat(64));
        std::fs::write(&path, payload.as_bytes()).unwrap();
        let pf = PreadFile::open_with_pool(&path, Arc::clone(&pool)).unwrap();
        assert!(pool.lock().entries.len() <= 4);
        files.push((pf, payload));
    }
    assert!(pool.lock().entries.len() <= 4);

    let files = Arc::new(files);
    std::thread::scope(|s| {
        for t in 0..4usize {
            let files = Arc::clone(&files);
            let pool = Arc::clone(&pool);
            s.spawn(move || {
                for round in 0..3 {
                    for idx in 0..files.len() {
                        let i = (idx + t * 7 + round * 11) % files.len();
                        let (pf, expected) = &files[i];
                        let mut buf = vec![0u8; expected.len()];
                        pf.read_exact_at(0, &mut buf).unwrap();
                        assert_eq!(buf.as_slice(), expected.as_bytes());
                        let bytes = pf.get_bytes(0, expected.len()).unwrap();
                        assert_eq!(bytes.as_ref(), expected.as_bytes());
                        assert!(pool.lock().entries.len() <= 4);
                    }
                }
            });
        }
    });
    assert!(pool.lock().entries.len() <= 4);
}

#[cfg(any(unix, windows))]
#[test]
fn bounded_fd_pool_detects_replaced_file_after_eviction() {
    let dir = tempfile::tempdir().unwrap();
    let pool = Arc::new(parking_lot::Mutex::new(FdPool::with_capacity(2)));
    let target_path = dir.path().join("target.bin");
    std::fs::write(&target_path, b"original-contents").unwrap();
    let target = PreadFile::open_with_pool(&target_path, Arc::clone(&pool)).unwrap();

    // Open enough sibling files to evict `target` from the 2-slot pool.
    let mut siblings = Vec::new();
    for i in 0..6 {
        let p = dir.path().join(format!("other_{i}.bin"));
        std::fs::write(&p, b"other").unwrap();
        siblings.push(PreadFile::open_with_pool(&p, Arc::clone(&pool)).unwrap());
    }
    drop(siblings);

    // Only the file identity distinguishes these versions on Windows.
    let replacement = dir.path().join("replacement.bin");
    std::fs::write(&replacement, b"replaced-contents").unwrap();
    crate::replace_with_matching_times(&target_path, &replacement);

    let mut buf = [0u8; 8];
    let err = target
        .read_exact_at(0, &mut buf)
        .expect_err("reopening a replaced file must fail");
    assert!(
        err.message.contains("changed identity"),
        "unexpected error: {}",
        err.message
    );
    let version_err = target
        .version()
        .expect_err("version() after eviction must also reject replaced file");
    #[cfg(unix)]
    assert_eq!(version_err.code, ErrorCode::TableNotFound);
    #[cfg(windows)]
    {
        assert_eq!(version_err.code, ErrorCode::CasConflict);
        assert_eq!(err.code, ErrorCode::CasConflict);
        assert_eq!(
            target.read_bytes_at(0, 8).unwrap_err().code,
            ErrorCode::CasConflict
        );
    }
}

#[cfg(windows)]
#[test]
fn windows_file_identity_propagates_original_os_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("id_err.bin");
    std::fs::write(&path, b"payload").unwrap();
    let file = File::open(&path).unwrap();
    let meta = file.metadata().unwrap();

    let err = goose_io::test_utils::pread::FileIdentity::from_file_with(&file, &meta, |_| {
        Err(io::Error::from_raw_os_error(5))
    })
    .expect_err("non-fallback OS error must propagate");
    assert_eq!(err.raw_os_error(), Some(5));
    let mapped = goose_io::local_access_error(&path, err);
    assert_eq!(mapped.code, ErrorCode::Internal);
    assert!(mapped.message.contains("id_err.bin"), "{}", mapped.message);
}

#[test]
fn dropping_pread_file_immediately_releases_pooled_descriptor() {
    let dir = tempfile::tempdir().unwrap();
    let pool = Arc::new(parking_lot::Mutex::new(FdPool::with_capacity(16)));
    for i in 0..32u32 {
        let path = dir.path().join(format!("ephemeral_{i:02}.gsf"));
        std::fs::write(&path, b"spill-chunk").unwrap();
        let pf = PreadFile::open_with_pool(&path, Arc::clone(&pool)).unwrap();
        assert_eq!(pool.lock().entries.len(), 1);
        drop(pf);
        assert_eq!(
            pool.lock().entries.len(),
            0,
            "dropping PreadFile must immediately remove its FD from the pool"
        );
    }
}

#[test]
fn pass3_eviction_reuses_inflight_live_file_without_duplicate_open() {
    let dir = tempfile::tempdir().unwrap();
    let pool = Arc::new(parking_lot::Mutex::new(FdPool::with_capacity(1)));
    let p1 = dir.path().join("a.bin");
    let p2 = dir.path().join("b.bin");
    std::fs::write(&p1, b"alpha").unwrap();
    std::fs::write(&p2, b"beta!").unwrap();

    let pf1 = PreadFile::open_with_pool(&p1, Arc::clone(&pool)).unwrap();
    let inflight = pf1.buffered_handle().unwrap();
    // Opening p2 forces Pass-3 eviction of pf1's pool entry while `inflight` is still held.
    let _pf2 = PreadFile::open_with_pool(&p2, Arc::clone(&pool)).unwrap();
    assert_eq!(pool.lock().entries.len(), 1);
    // Acquiring pf1 again while `inflight` is live must reuse the exact same Arc<File>.
    let reused = pf1.buffered_handle().unwrap();
    assert!(Arc::ptr_eq(&inflight, &reused));
    assert_eq!(pool.lock().entries.len(), 1);
}

#[test]
fn opening_1200_pread_files_stays_within_fd_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut handles = Vec::with_capacity(1200);
    for i in 0..1200u32 {
        let path = dir.path().join(format!("part_{i:04}.dat"));
        let mut f = File::create(&path).unwrap();
        write!(f, "shard-{i:04}-ok").unwrap();
        drop(f);
        handles.push((PreadFile::open(&path).unwrap(), format!("shard-{i:04}-ok")));
    }
    // Verify we can read back from every single one of the 1200 live handles without EMFILE.
    for (pf, expected) in &handles {
        let mut buf = vec![0u8; expected.len()];
        pf.read_exact_at(0, &mut buf).unwrap();
        assert_eq!(buf.as_slice(), expected.as_bytes());
    }
    #[cfg(target_os = "linux")]
    {
        let open_fds = std::fs::read_dir("/proc/self/fd").unwrap().count();
        assert!(
            open_fds < 800,
            "expected open fd count to remain well below 1024 default limit, got {open_fds}"
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn direct_and_buffered_handles_share_bounded_fd_pool() {
    let dir = tempfile::tempdir().unwrap();
    let pool = Arc::new(parking_lot::Mutex::new(FdPool::with_capacity(4)));
    let mut files = Vec::new();
    for i in 0..20u32 {
        let path = dir.path().join(format!("direct_{i:02}.bin"));
        std::fs::write(&path, vec![i as u8; 8192]).unwrap();
        let pf = PreadFile::open_with_pool(&path, Arc::clone(&pool)).unwrap();
        let _ = pf.direct_file();
        assert!(pool.lock().entries.len() <= 4);
        files.push(pf);
    }
    // Re-acquiring both buffered and direct handles across all 20 files keeps pool <= 4.
    for pf in &files {
        let _ = pf.buffered_file().unwrap();
        let _ = pf.direct_file();
        assert!(pool.lock().entries.len() <= 4);
    }
}

#[cfg(unix)]
#[test]
fn pinned_from_file_survives_unlink() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("anon.bin");
    std::fs::write(&path, b"pinned-data").unwrap();
    let file = Arc::new(File::open(&path).unwrap());
    let pread = PreadFile::from_file(file).unwrap();
    std::fs::remove_file(&path).unwrap();
    let mut buf = [0u8; 11];
    pread.read_exact_at(0, &mut buf).unwrap();
    assert_eq!(&buf, b"pinned-data");
}
