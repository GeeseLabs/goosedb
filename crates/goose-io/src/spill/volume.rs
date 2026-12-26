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

//! Filesystem volume probing for local spill capacity governance.

#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::fs::File;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::os::unix::fs::MetadataExt;
use std::path::Path;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::path::PathBuf;

use crate::IoError;

/// Observed physical volume properties for a spill directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpillVolumeSnapshot {
    pub device_id: u64,
    pub available_bytes: u64,
    pub total_bytes: u64,
    pub available_inodes: Option<u64>,
    pub memory_backed: bool,
    pub shares_root: bool,
}

/// Injectable filesystem capacity probe. Production uses [`OsVolumeProbe`]; tests can inject
/// deterministic simulated volumes via [`crate::spill::governor::SpillGovernor::with_probe`].
pub trait SpillVolumeProbe: Send + Sync {
    fn snapshot(&self, path: &Path) -> exn::Result<Option<SpillVolumeSnapshot>, IoError>;

    /// Whether [`Self::snapshot`]'s `available_bytes` already subtracts bytes physically
    /// written to the volume (true for OS `fstatfs` probes; synthetic unit-test probes that
    /// model capacity without allocating real disk blocks may return false).
    fn reflects_committed_writes(&self) -> bool {
        true
    }
}

/// Default OS-backed filesystem probe using metadata device IDs and `fstatfs` on Linux/macOS.
#[derive(Debug, Default)]
pub struct OsVolumeProbe;

impl SpillVolumeProbe for OsVolumeProbe {
    fn snapshot(&self, path: &Path) -> exn::Result<Option<SpillVolumeSnapshot>, IoError> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            let Some(existing) = nearest_existing_dir(path) else {
                return Ok(None);
            };
            let meta = match std::fs::metadata(&existing) {
                Ok(meta) => meta,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(exn::Exn::new(crate::local_access_error(&existing, e))),
            };
            let device_id = meta.dev();
            let shares_root = std::fs::metadata("/").ok().map(|m| m.dev()) == Some(device_id);
            let file = match File::open(&existing) {
                Ok(file) => file,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(exn::Exn::new(crate::local_access_error(&existing, e))),
            };
            let Some(fs) = crate::local_io::statfs_file(&file)
                .map_err(|e| exn::Exn::new(crate::local_access_error(&existing, e)))?
            else {
                return Ok(None);
            };
            Ok(Some(SpillVolumeSnapshot {
                device_id,
                available_bytes: fs.available_bytes,
                total_bytes: fs.total_bytes,
                available_inodes: fs.available_inodes,
                memory_backed: fs.memory_backed,
                shares_root,
            }))
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = path;
            Ok(None)
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn nearest_existing_dir(path: &Path) -> Option<PathBuf> {
    let mut cur = path;
    loop {
        if cur.exists() {
            return if cur.is_dir() {
                Some(cur.to_path_buf())
            } else {
                cur.parent().map(Path::to_path_buf)
            };
        }
        cur = cur.parent()?;
        if cur.as_os_str().is_empty() {
            return Some(PathBuf::from("."));
        }
    }
}
