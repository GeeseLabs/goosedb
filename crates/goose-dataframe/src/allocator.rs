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

//! Rust allocation for the embedded library and the CLI that links it.
//! Foreign buffers keep their producer's release callback.

#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// SF10 Iceberg Q18, eight query threads, 1,536 MiB query budget.
// macOS arm64 retains System: hot median 8.32 s vs 9.43 s at 5 s decay.
// The Linux configurations use one arena per available CPU and purge dirty pages
// within 1 s so wide scan/radix buffers do not accumulate past host RAM limits.
#[cfg(not(feature = "jemalloc-profiling"))]
const OPTIONS: &[u8] =
    b"background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0,narenas_ratio:1\0";

// Opt-in heap profiling build: keep `prof_active:false` at startup so profiling stays dormant
// until `goose profile --memory` enables it for a single query window.
#[cfg(feature = "jemalloc-profiling")]
const OPTIONS: &[u8] =
    b"background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0,narenas_ratio:1,prof:true,prof_active:false,lg_prof_sample:19\0";

// SAFETY: This is the sole definition of the prefixed jemalloc configuration symbol.
// It points to a static NUL-terminated string at startup.
#[unsafe(export_name = "_rjem_malloc_conf")]
static MALLOC_CONF: &u8 = &OPTIONS[0];

unsafe extern "C" {
    #[link_name = "_rjem_mallctl"]
    fn jemalloc_mallctl(
        name: *const std::ffi::c_char,
        oldp: *mut std::ffi::c_void,
        oldlenp: *mut usize,
        newp: *mut std::ffi::c_void,
        newlen: usize,
    ) -> std::ffi::c_int;
}

/// Flushes the calling thread's jemalloc tcache and immediately purges dirty pages across
/// all jemalloc arenas (`MALLCTL_ARENAS_ALL = 4096`).
pub(crate) fn purge_all_arenas() {
    // Flush the calling thread's tcache first so recently dropped allocations return to their
    // arena before the global purge releases dirty pages back to the OS. Ignore errors when
    // tcache is disabled or unavailable on the calling thread.
    // SAFETY: `thread.tcache.flush` and `arena.4096.purge` are NUL-terminated jemalloc control
    // commands that take no input or output buffers.
    let _ = unsafe {
        jemalloc_mallctl(
            c"thread.tcache.flush".as_ptr(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            0,
        )
    };
    let _ = unsafe {
        jemalloc_mallctl(
            c"arena.4096.purge".as_ptr(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            0,
        )
    };
}

pub(crate) fn register_purge_hook() {
    goose_ir::register_allocator_purge_hook(purge_all_arenas);
}
