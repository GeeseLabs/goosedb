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

//! Detection and sizing of the object cache on cloud instance storage.

use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;

use goose_io::CacheSettings;
use goose_io::IoError;
use goose_io::SpillVolumeProbe;
use goose_io::SpillVolumeSnapshot;
use goose_ir::GlobalContext;

const GIB: u64 = 1 << 30;

fn volume(total: u64, available: u64) -> SpillVolumeSnapshot {
    SpillVolumeSnapshot {
        device_id: 7,
        available_bytes: available,
        total_bytes: total,
        available_inodes: Some(1 << 20),
        memory_backed: false,
        shares_root: false,
    }
}

/// Reports a fixed capacity for each mount point.
struct Volumes(HashMap<PathBuf, SpillVolumeSnapshot>);

impl SpillVolumeProbe for Volumes {
    fn snapshot(&self, path: &Path) -> exn::Result<Option<SpillVolumeSnapshot>, IoError> {
        Ok(self.0.get(path).copied())
    }
}

/// A host whose only extra mount is `path` on `/dev/<device>`.
struct Host<'a> {
    path: &'a Path,
    device: &'a str,
    disk: &'a str,
    model: &'a str,
    /// Model of `nvme2n1`, the other member of `md0`.
    second_model: &'a str,
    root: &'a str,
    options: &'a str,
    volume: SpillVolumeSnapshot,
}

impl<'a> Host<'a> {
    fn instance_storage(path: &'a Path) -> Self {
        Self {
            path,
            device: "nvme1n1",
            disk: "nvme1n1",
            model: "Amazon EC2 NVMe Instance Storage        \n",
            second_model: "Amazon Elastic Block Store",
            root: "/",
            options: "rw,noatime",
            volume: volume(950 * GIB, 900 * GIB),
        }
    }

    fn detect(&self, settings: &mut CacheSettings) -> bool {
        let mounts = format!(
            "24 1 259:0 / / rw,relatime shared:1 - xfs /dev/nvme0n1p1 rw\n\
             25 24 259:3 {} {} {} shared:9 - xfs /dev/{} rw,attr2\n",
            self.root,
            self.path.display().to_string().replace(' ', "\\040"),
            self.options,
            self.device,
        );
        let host = GlobalContext::isolated()
            .host_file("/proc/self/mountinfo", mounts)
            .host_file(
                "/proc/mdstat",
                "Personalities : [raid0]\nmd0 : active raid0 nvme2n1[1] nvme1n1[0]\n",
            )
            .host_file(
                "/sys/block/nvme0n1/device/model",
                "Amazon Elastic Block Store",
            )
            .host_file(format!("/sys/block/{}/device/model", self.disk), self.model)
            .host_file("/sys/block/nvme2n1/device/model", self.second_model)
            .build();
        let _host = host.enter();
        settings.detect_cache_dir_with(&Volumes(HashMap::from([(
            self.path.to_owned(),
            self.volume,
        )])))
    }

    fn detected(&self) -> Option<PathBuf> {
        let mut settings = CacheSettings::default();
        assert_eq!(self.detect(&mut settings), settings.cache_dir.is_some());
        settings.cache_dir
    }
}

#[test]
fn detects_writable_instance_storage_only() {
    let parent = tempfile::tempdir().unwrap();
    let mount = parent.path().join("local nvme");
    std::fs::create_dir(&mount).unwrap();
    let base = || Host::instance_storage(&mount);
    let expected = Some(mount.join("goose-cache"));
    assert_eq!(base().detected(), expected);
    // Detection alone must not write to the volume.
    assert_eq!(std::fs::read_dir(&mount).unwrap().count(), 0);

    let partition = Host {
        device: "nvme1n1p1",
        ..base()
    };
    assert_eq!(partition.detected(), expected);
    for model in ["nvme_card", "nvme_card3", "Microsoft NVMe Direct Disk v2"] {
        assert_eq!(Host { model, ..base() }.detected(), expected, "{model}");
    }

    for model in [
        "Amazon Elastic Block Store",
        "nvme_card-pd",
        "MSFT NVMe Accelerator v1.0",
        "Samsung SSD 990 PRO 2TB",
    ] {
        assert_eq!(Host { model, ..base() }.detected(), None, "{model}");
    }
    let bind_mount = Host {
        root: "/warehouse",
        ..base()
    };
    assert_eq!(bind_mount.detected(), None);
    let read_only = Host {
        options: "ro,noatime",
        ..base()
    };
    assert_eq!(read_only.detected(), None);
    let root_volume = Host {
        volume: SpillVolumeSnapshot {
            shares_root: true,
            ..base().volume
        },
        ..base()
    };
    assert_eq!(root_volume.detected(), None);
    let small = Host {
        volume: volume(16 * GIB, 16 * GIB),
        ..base()
    };
    assert_eq!(small.detected(), None);
    // Every member of a software RAID must be instance storage.
    let mut array = Host {
        device: "md0",
        ..base()
    };
    assert_eq!(array.detected(), None);
    array.second_model = array.model;
    assert_eq!(array.detected(), expected);
}

#[cfg(unix)]
#[test]
fn rejects_a_cache_directory_planted_as_a_link() {
    let mount = tempfile::tempdir().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(elsewhere.path(), mount.path().join("goose-cache")).unwrap();
    assert_eq!(Host::instance_storage(mount.path()).detected(), None);
}

#[test]
fn explicit_choices_prevent_detection() {
    let mount = tempfile::tempdir().unwrap();
    let host = Host::instance_storage(mount.path());

    let mut disabled = CacheSettings {
        cache_disk_bytes: 0,
        ..CacheSettings::default()
    };
    assert!(!host.detect(&mut disabled));
    assert_eq!(disabled.cache_dir, None);
    assert!(disabled.disabled());
    disabled.validate().unwrap();

    let mut explicit = CacheSettings {
        cache_dir: Some("/data/cache".into()),
        ..CacheSettings::default()
    };
    assert!(!host.detect(&mut explicit));
    assert_eq!(
        explicit.cache_dir.as_deref(),
        Some(Path::new("/data/cache"))
    );
    assert!(!explicit.cache_dir_detected);
}

#[test]
fn detected_budget_leaves_most_of_the_volume_free() {
    let detected = CacheSettings {
        cache_dir_detected: true,
        ..CacheSettings::default()
    };
    let explicit = CacheSettings::default();
    for total in [32, 118, 950, 3_800, 30_000].map(|gib| gib * GIB) {
        for free_pct in [0, 1, 5, 25, 50, 100] {
            let volume = volume(total, total / 100 * free_pct);
            let budget = detected.volume_disk_bytes(&volume);
            assert!(budget <= total / 4, "{total} {free_pct}%");
            assert!(budget <= volume.available_bytes / 2, "{total} {free_pct}%");
            assert!(budget <= explicit.volume_disk_bytes(&volume));
        }
    }
    // The cache's own files must not shrink the budget at the next start.
    let empty = volume(950 * GIB, 940 * GIB);
    let budget = detected.volume_disk_bytes(&empty);
    assert!(budget > 200 * GIB);
    let reopened = volume(950 * GIB, 940 * GIB - budget);
    assert_eq!(detected.volume_disk_bytes(&reopened), budget);
}
