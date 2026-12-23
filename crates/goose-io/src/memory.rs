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

pub use goose_vector::MemoryTableSource;
pub(crate) use goose_vector::SpillWriterCharge;

pub(crate) mod test_internal {
    /// A strongly typed lease on the process-wide operator data pool (never the dedicated
    /// spill workspace) for memory retained by an I/O resource such as caches, prefetch
    /// buffers, or memory-backed (`tmpfs`/`ramfs`) spill pages.
    #[derive(Default)]
    pub struct IoMemoryCharge {
        pub(super) budget: Option<goose_vector::ContainerMemory>,
        pub(super) bytes: usize,
    }
}
pub(crate) use test_internal::IoMemoryCharge;

impl IoMemoryCharge {
    pub(crate) fn new(budget: Option<goose_vector::ContainerMemory>) -> Self {
        Self { budget, bytes: 0 }
    }

    pub(crate) fn shrink_to(&mut self, bytes: usize) {
        if let Some(budget) = &self.budget {
            let release = self.bytes.saturating_sub(bytes);
            budget.release(release);
            self.bytes -= release;
        }
    }

    pub(crate) fn grow_to(&mut self, bytes: usize, owner: &str) -> exn::Result<(), crate::IoError> {
        if let Some(budget) = &self.budget {
            let delta = bytes.saturating_sub(self.bytes);
            budget
                .try_reserve(delta, owner)
                .map_err(crate::IoError::from_vector)?;
            self.bytes = self.bytes.max(bytes);
        }
        Ok(())
    }
}

impl Drop for IoMemoryCharge {
    fn drop(&mut self) {
        if let Some(budget) = &self.budget {
            budget.release(self.bytes);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VolumeStatFs {
    pub available_bytes: u64,
    pub total_bytes: u64,
    pub available_inodes: Option<u64>,
    pub memory_backed: bool,
}

pub(crate) fn statfs_file(file: &std::fs::File) -> std::io::Result<Option<VolumeStatFs>> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use std::os::fd::AsRawFd;
        let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
        // SAFETY: file holds a live descriptor and stat is writable for this syscall.
        if unsafe { libc::fstatfs(file.as_raw_fd(), stat.as_mut_ptr()) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: fstatfs succeeded and initialized the structure.
        let stat = unsafe { stat.assume_init() };
        let block_size = u64::try_from(i128::from(stat.f_bsize).max(0)).unwrap_or(0);
        let available_bytes = u64::try_from(u128::from(stat.f_bavail))
            .unwrap_or(u64::MAX)
            .saturating_mul(block_size);
        let total_bytes = u64::try_from(u128::from(stat.f_blocks))
            .unwrap_or(u64::MAX)
            .saturating_mul(block_size);
        if total_bytes == 0 {
            return Ok(None);
        }
        let total_inodes = u64::try_from(u128::from(stat.f_files)).unwrap_or(u64::MAX);
        let available_inodes =
            (total_inodes > 0).then(|| u64::try_from(u128::from(stat.f_ffree)).unwrap_or(u64::MAX));
        #[cfg(target_os = "linux")]
        let memory_backed = {
            const TMPFS_MAGIC: i128 = 0x0102_1994; // linux/magic.h
            const RAMFS_MAGIC: i128 = 0x8584_58f6; // linux/magic.h
            // glibc defines `statfs.f_type` as signed while musl defines it as unsigned.
            let magic = i128::from(stat.f_type);
            magic == TMPFS_MAGIC || magic == RAMFS_MAGIC
        };
        #[cfg(target_os = "macos")]
        let memory_backed = false;
        Ok(Some(VolumeStatFs {
            available_bytes,
            total_bytes,
            available_inodes,
            memory_backed,
        }))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = file;
        Ok(None)
    }
}

pub(crate) fn memory_backed(file: &std::fs::File) -> std::io::Result<bool> {
    Ok(statfs_file(file)?.is_some_and(|s| s.memory_backed))
}
