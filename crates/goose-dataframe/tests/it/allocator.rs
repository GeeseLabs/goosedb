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

use std::ffi::CStr;
use std::ptr;

fn read_option<const N: usize>(name: &CStr) -> [u8; N] {
    // jemalloc writes these scalar options through a typed C pointer.
    #[repr(align(8))]
    struct Aligned<const N: usize>([u8; N]);
    let mut bytes = Aligned([0; N]);
    let mut len = N;
    // SAFETY: name is NUL-terminated and the storage is aligned and writable.
    // The null new-value pointer makes this a read-only call.
    let error = unsafe {
        tikv_jemalloc_sys::mallctl(
            name.as_ptr(),
            bytes.0.as_mut_ptr().cast(),
            &mut len,
            ptr::null_mut(),
            0,
        )
    };
    assert_eq!(error, 0, "jemalloc could not read {name:?}");
    assert_eq!(len, N, "unexpected width for {name:?}");
    bytes.0
}

#[test]
fn runtime_options_match_platform_policy() {
    assert_eq!(read_option(c"opt.background_thread"), [1]);
    let dirty_ms = isize::from_ne_bytes(read_option(c"opt.dirty_decay_ms"));
    let muzzy_ms = isize::from_ne_bytes(read_option(c"opt.muzzy_decay_ms"));
    assert_eq!(dirty_ms, 1000);
    assert_eq!(muzzy_ms, 0);

    // jemalloc sizes its arena set from the CPU affinity mask at startup.
    // A cgroup CPU-time quota can independently limit parallelism.
    let cpus = rustix::thread::sched_getaffinity(None).unwrap();
    assert_eq!(
        u32::from_ne_bytes(read_option(c"opt.narenas")),
        cpus.count()
    );
    #[cfg(target_arch = "aarch64")]
    {
        let page_bytes = usize::from_ne_bytes(read_option(c"arenas.page"));
        assert_eq!(page_bytes, 64 * 1024);
    }
    #[cfg(feature = "jemalloc-profiling")]
    {
        assert_eq!(read_option(c"opt.prof"), [1]);
        assert_eq!(read_option(c"opt.prof_active"), [0]);
        assert_eq!(isize::from_ne_bytes(read_option(c"opt.lg_prof_sample")), 19);
    }
}

#[test]
fn rust_buffers_use_the_linked_allocator() {
    let allocated = || u64::from_ne_bytes(read_option(c"thread.allocated"));
    let deallocated = || u64::from_ne_bytes(read_option(c"thread.deallocated"));
    let before = allocated();
    let buffer = std::hint::black_box(vec![0_u8; 1 << 20]);
    assert!(allocated() - before >= buffer.len() as u64);
    let before = deallocated();
    let len = buffer.len() as u64;
    drop(buffer);
    assert!(deallocated() - before >= len);
}

#[test]
fn allocator_purge_hook_registers_and_runs_cleanly() {
    let _db = goose_dataframe::Database::open("", Default::default()).unwrap();
    assert!(goose_ir::GlobalContext::current().purge_allocator_dirty_pages());
    assert!(
        !goose_ir::GlobalContext::isolated()
            .build()
            .purge_allocator_dirty_pages()
    );
}
