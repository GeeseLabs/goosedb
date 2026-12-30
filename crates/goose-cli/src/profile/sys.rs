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

//! System clocks, thread IDs, and process resource counters for profiling captures.

use serde::Serialize;

#[derive(Clone, Copy, Serialize)]
pub(crate) struct Clock {
    monotonic_ns: Option<u64>,
    pub unix_ns: u64,
}

impl Clock {
    pub(crate) fn now() -> Self {
        Self {
            monotonic_ns: monotonic_ns(),
            unix_ns: goose_ir::GlobalContext::current()
                .now_unix_nanos()
                .try_into()
                .unwrap_or_default(),
        }
    }
}

#[cfg(unix)]
fn monotonic_ns() -> Option<u64> {
    let mut ts = std::mem::MaybeUninit::<libc::timespec>::uninit();
    // SAFETY: the kernel initializes this timespec on success.
    let ts = unsafe {
        if libc::clock_gettime(libc::CLOCK_MONOTONIC, ts.as_mut_ptr()) != 0 {
            return None;
        }
        ts.assume_init()
    };
    u64::try_from(ts.tv_sec)
        .ok()?
        .checked_mul(1_000_000_000)?
        .checked_add(ts.tv_nsec.try_into().ok()?)
}

#[cfg(not(unix))]
fn monotonic_ns() -> Option<u64> {
    None
}

#[cfg(target_os = "linux")]
pub(crate) fn tid() -> Option<u64> {
    // SAFETY: gettid has no pointer arguments.
    u64::try_from(unsafe { libc::syscall(libc::SYS_gettid) }).ok()
}

#[cfg(target_os = "macos")]
pub(crate) fn tid() -> Option<u64> {
    let mut id = 0;
    // SAFETY: pthread_self returns the live calling thread and id points to writable memory.
    (unsafe { libc::pthread_threadid_np(libc::pthread_self(), &mut id) } == 0).then_some(id)
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub(crate) fn tid() -> Option<u64> {
    None
}

/// Process counters attributable to the one query in the isolated child.
#[derive(Clone, Copy, Serialize)]
pub(crate) struct Counts {
    instructions: u64,
    cycles: u64,
}

impl Counts {
    pub(crate) fn since(self, start: Self) -> Option<Self> {
        let delta = Self {
            instructions: self.instructions.checked_sub(start.instructions)?,
            cycles: self.cycles.checked_sub(start.cycles)?,
        };
        (delta.instructions != 0 && delta.cycles != 0).then_some(delta)
    }
}

#[cfg(target_os = "macos")]
pub(crate) fn proc_rusage_v4() -> Option<libc::rusage_info_v4> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage_info_v4>::uninit();
    // SAFETY: `RUSAGE_INFO_V4` selects the exact layout matching `libc::rusage_info_v4` and
    // the kernel fills the caller-owned buffer before returning 0.
    unsafe {
        if libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V4,
            usage.as_mut_ptr().cast(),
        ) != 0
        {
            return None;
        }
        Some(usage.assume_init())
    }
}

#[cfg(target_os = "macos")]
pub(crate) fn read_counts() -> Option<Counts> {
    let usage = proc_rusage_v4()?;
    Some(Counts {
        instructions: usage.ri_instructions,
        cycles: usage.ri_cycles,
    })
}

#[cfg(not(target_os = "macos"))]
pub(crate) fn read_counts() -> Option<Counts> {
    None
}
