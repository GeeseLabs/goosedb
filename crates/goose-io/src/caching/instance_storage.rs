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

//! Finds a local volume that the object cache may use without being told to.
//!
//! Cloud hosts attach instance storage: fast NVMe devices whose contents end with the
//! instance. They suit a disposable cache, but the operator has to mount them. A mounted
//! device is recognized by the model name its vendor gives it, so network volumes, the root
//! disk and personal workstations never qualify.

#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::path::PathBuf;

use goose_ir::GlobalContext;

use crate::spill::volume::SpillVolumeProbe;

/// Directory that the cache creates at the root of a detected volume.
const CACHE_DIR_NAME: &str = "goose-cache";
/// Smaller volumes are not worth a cache next to spill files.
const MIN_VOLUME_BYTES: u64 = 32 << 30;
const FILESYSTEMS: &[&str] = &["ext4", "xfs", "btrfs", "f2fs"];

/// Picks the largest mounted instance storage volume and returns the cache directory on it.
/// The choice depends on volume sizes but never on free space, so it is stable across restarts.
pub(super) fn detect(probe: &dyn SpillVolumeProbe) -> Option<PathBuf> {
    let host = GlobalContext::current();
    let mounts = host.read_host_to_string("/proc/self/mountinfo").ok()?;
    mounts
        .lines()
        .filter_map(parse_mount)
        .filter(|mount| is_instance_storage(&host, mount.device))
        .filter_map(|mount| {
            let volume = probe.snapshot(&mount.path).ok()??;
            let dir = mount.path.join(CACHE_DIR_NAME);
            (!volume.shares_root
                && !volume.memory_backed
                && volume.total_bytes >= MIN_VOLUME_BYTES
                && usable(&mount.path, &dir))
            .then_some((volume.total_bytes, dir))
        })
        // Equal volumes resolve to the first path in lexical order.
        .max_by(|(a_bytes, a), (b_bytes, b)| a_bytes.cmp(b_bytes).then_with(|| b.cmp(a)))
        .map(|(_, dir)| dir)
}

struct Mount<'a> {
    path: PathBuf,
    /// Kernel name of the block device, such as `nvme1n1`.
    device: &'a str,
}

/// Parses one line of `/proc/self/mountinfo` (see `proc_pid_mountinfo(5)`), keeping writable
/// mounts of a whole block device filesystem.
fn parse_mount(line: &str) -> Option<Mount<'_>> {
    let (mount, filesystem) = line.split_once(" - ")?;
    let mut fields = mount.split(' ').skip(3);
    let (root, path, options) = (fields.next()?, fields.next()?, fields.next()?);
    let mut fields = filesystem.split(' ');
    let (kind, source, super_options) = (fields.next()?, fields.next()?, fields.next()?);
    let writable = |options: &str| options.split(',').any(|option| option == "rw");
    // A bind mount of a subdirectory exposes somebody's data, not a spare volume.
    if root != "/"
        || path == "/"
        || !FILESYSTEMS.contains(&kind)
        || !writable(options)
        || !writable(super_options)
    {
        return None;
    }
    Some(Mount {
        path: PathBuf::from(unescape(path)),
        device: source.strip_prefix("/dev/")?,
    })
}

/// The kernel writes space, tab, newline and backslash as three octal digits.
fn unescape(path: &str) -> String {
    [
        ("\\040", " "),
        ("\\011", "\t"),
        ("\\012", "\n"),
        ("\\134", "\\"),
    ]
    .into_iter()
    .fold(path.to_owned(), |path, (code, text)| {
        path.replace(code, text)
    })
}

/// Whether `device` is instance storage, or a software RAID made only of it.
fn is_instance_storage(host: &GlobalContext, device: &str) -> bool {
    if !device.starts_with("md") {
        return has_instance_storage_model(host, device);
    }
    let Ok(arrays) = host.read_host_to_string("/proc/mdstat") else {
        return false;
    };
    // md0 : active raid0 nvme2n1[1] nvme1n1[0]
    let mut members = arrays
        .lines()
        .filter_map(|line| line.split_once(" : "))
        .filter(|(name, _)| *name == device)
        .flat_map(|(_, state)| state.split_whitespace())
        .filter_map(|member| member.split_once('[').map(|(name, _)| name))
        .peekable();
    members.peek().is_some() && members.all(|name| has_instance_storage_model(host, name))
}

fn has_instance_storage_model(host: &GlobalContext, device: &str) -> bool {
    // nvme1n1p1 is a partition of nvme1n1.
    let disk = match device.rsplit_once('p') {
        Some((disk, part)) if !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()) => disk,
        _ => device,
    };
    if !disk.starts_with("nvme") || !disk.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return false;
    }
    let Ok(model) = host.read_host_to_string(format!("/sys/block/{disk}/device/model")) else {
        return false;
    };
    let model = model.trim();
    model == "Amazon EC2 NVMe Instance Storage"
        || model.starts_with("Microsoft NVMe Direct Disk")
        // Google Cloud numbers some local SSDs. Its network disks are "nvme_card-pd".
        || model
            .strip_prefix("nvme_card")
            .is_some_and(|rest| rest.bytes().all(|b| b.is_ascii_digit()))
}

/// Whether this process can create `dir` on `mount`, or already owns it privately.
#[cfg(unix)]
fn usable(mount: &Path, dir: &Path) -> bool {
    let target = match std::fs::symlink_metadata(dir) {
        Ok(found) => {
            // SAFETY: geteuid has no preconditions and cannot fail.
            let user = unsafe { libc::geteuid() };
            if !found.is_dir() || found.uid() != user {
                return false;
            }
            dir
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => mount,
        Err(_) => return false,
    };
    let Ok(target) = std::ffi::CString::new(target.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: target is a NUL-terminated string that outlives the call.
    unsafe { libc::access(target.as_ptr(), libc::W_OK | libc::X_OK) == 0 }
}

#[cfg(not(unix))]
fn usable(_mount: &Path, _dir: &Path) -> bool {
    false
}
