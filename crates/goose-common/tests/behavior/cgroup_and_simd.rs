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

use goose_common::GlobalContext;
use goose_common::SimdKernel;

fn cg_path(rel: &str) -> String {
    let root = ["", "sys", "fs", "cgroup"].join("/");
    format!("{root}/{rel}")
}

fn self_pid_bytes() -> Vec<u8> {
    format!("{}\n", std::process::id()).into_bytes()
}

#[test]
fn cgroup_v2_and_v1_ancestor_cpu_and_memory_limits() {
    let pid = self_pid_bytes();

    // 1. Cgroup v2 nested slice: child allows 4 cores / 8 GiB, parent restricts to 2 cores / 2 GiB,
    //    host has 128 CPUs -> effective parallelism must clamp to 2 and memory limit to 2 GiB.
    let v2 = GlobalContext::isolated()
        .parallelism(128)
        .host_file(
            "/proc/self/cgroup",
            b"0::/kubepods.slice/pod-123/cri-abc\n".to_vec(),
        )
        .host_file(
            "/proc/self/mountinfo",
            format!(
                "29 22 0:26 / {} rw,nosuid - cgroup2 cgroup2 rw\n",
                cg_path("")
            )
            .into_bytes(),
        )
        .host_file(
            cg_path("kubepods.slice/pod-123/cri-abc/cgroup.procs"),
            pid.clone(),
        )
        .host_file(
            cg_path("kubepods.slice/pod-123/cri-abc/cpu.max"),
            b"400000 100000\n".to_vec(),
        )
        .host_file(
            cg_path("kubepods.slice/pod-123/cpu.max"),
            b"200000 100000\n".to_vec(),
        )
        .host_file(cg_path("kubepods.slice/cpu.max"), b"max 100000\n".to_vec())
        .host_file(
            cg_path("kubepods.slice/pod-123/cri-abc/memory.max"),
            b"max\n".to_vec(),
        )
        .host_file(
            cg_path("kubepods.slice/pod-123/memory.max"),
            format!("{}\n", 2usize << 30).into_bytes(),
        )
        .host_file(
            cg_path("kubepods.slice/memory.max"),
            format!("{}\n", 8usize << 30).into_bytes(),
        )
        .build();
    assert_eq!(v2.available_parallelism(), 2);
    assert_eq!(v2.cgroup_memory_limit_bytes(), Some(2usize << 30));

    // Fractional quota rounds up (`50000 / 100000` => 1 core) even when mountinfo falls back.
    let frac = GlobalContext::isolated()
        .parallelism(64)
        .host_file("/proc/self/cgroup", b"0::/app\n".to_vec())
        .host_file(cg_path("app/cgroup.procs"), pid.clone())
        .host_file(cg_path("app/cpu.max"), b"50000 100000\n".to_vec())
        .build();
    assert_eq!(frac.available_parallelism(), 1);

    // 2. Cgroup v1 nested hierarchy: cpu,cpuacct quota + memory limit on parent slice.
    let v1 = GlobalContext::isolated()
        .parallelism(96)
        .host_file(
            "/proc/self/cgroup",
            b"5:cpu,cpuacct:/docker/parent/leaf\n3:memory:/docker/parent/leaf\n".to_vec(),
        )
        .host_file(
            "/proc/self/mountinfo",
            format!(
                "30 22 0:27 / {} rw - cgroup cgroup rw,cpu,cpuacct\n31 22 0:28 / {} rw - cgroup cgroup rw,memory\n",
                cg_path("cpu,cpuacct"),
                cg_path("memory")
            )
            .into_bytes(),
        )
        .host_file(
            cg_path("cpu,cpuacct/docker/parent/leaf/cgroup.procs"),
            pid.clone(),
        )
        .host_file(
            cg_path("cpu,cpuacct/docker/parent/leaf/cpu.cfs_quota_us"),
            b"-1\n".to_vec(),
        )
        .host_file(
            cg_path("cpu,cpuacct/docker/parent/leaf/cpu.cfs_period_us"),
            b"100000\n".to_vec(),
        )
        .host_file(
            cg_path("cpu,cpuacct/docker/parent/cpu.cfs_quota_us"),
            b"300000\n".to_vec(),
        )
        .host_file(
            cg_path("cpu,cpuacct/docker/parent/cpu.cfs_period_us"),
            b"100000\n".to_vec(),
        )
        .host_file(cg_path("memory/docker/parent/leaf/tasks"), pid)
        .host_file(
            cg_path("memory/docker/parent/leaf/memory.limit_in_bytes"),
            format!("{}\n", 16usize << 30).into_bytes(),
        )
        .host_file(
            cg_path("memory/docker/parent/memory.limit_in_bytes"),
            format!("{}\n", 4usize << 30).into_bytes(),
        )
        .build();
    assert_eq!(v1.available_parallelism(), 3);
    assert_eq!(v1.cgroup_memory_limit_bytes(), Some(4usize << 30));
}

#[test]
fn cgroup_v1_bind_mount_observes_hidden_ancestor_limits() {
    let unlimited = 1_u64 << 60;
    for (local, inherited, expected) in [
        (unlimited, 4096, Some(4096)),
        (8192, 4096, Some(4096)),
        (2048, 4096, Some(2048)),
        (unlimited, unlimited, None),
    ] {
        let ctx = GlobalContext::isolated()
            .host_file("/proc/self/cgroup", b"3:memory:/parent/leaf\n".to_vec())
            .host_file(
                "/proc/self/mountinfo",
                b"31 22 0:28 /parent/leaf /mem rw - cgroup cgroup rw,memory\n".to_vec(),
            )
            .host_file("/mem/tasks", self_pid_bytes())
            .host_file("/mem/memory.limit_in_bytes", local.to_string().into_bytes())
            .host_file(
                "/mem/memory.stat",
                format!("cache 1\nhierarchical_memory_limit {inherited}\ntotal_rss 2\n")
                    .into_bytes(),
            )
            .build();
        assert_eq!(ctx.cgroup_memory_limit_bytes(), expected);
    }
}

#[test]
fn cgroup_namespace_path_can_repeat_mount_root_and_contain_spaces() {
    let ctx = GlobalContext::isolated()
        .parallelism(8)
        .host_file("/proc/self/cgroup", b"0::/team/ job \r\n".to_vec())
        .host_file(
            "/proc/self/mountinfo",
            b"29 22 0:26 /team /cg rw - cgroup2 cgroup2 rw\n".to_vec(),
        )
        .host_file("/cg/ job /cgroup.procs", b"0\n".to_vec())
        .host_file("/cg/ job /memory.max", b"1\n".to_vec())
        .host_file("/cg/team/ job /cgroup.procs", self_pid_bytes())
        .host_file("/cg/team/ job /memory.max", b"4096\n".to_vec())
        .host_file("/cg/team/ job /cpu.max", b"200000 100000\n".to_vec())
        .build();
    assert_eq!(ctx.cgroup_memory_limit_bytes(), Some(4096));
    assert_eq!(ctx.available_parallelism(), 2);
}

#[test]
fn cgroup_mountinfo_root_stripping_threaded_and_foreign_rejection() {
    let pid = self_pid_bytes();

    // 1. `--cgroupns=host` bind-mounted subtree (`mount_root != "/"` and custom mount point with
    //    octal-escaped space `\040`): strips `mount_root` before walking leaf-to-mountpoint.
    let bind_mount = GlobalContext::isolated()
        .parallelism(64)
        .host_file(
            "/proc/self/cgroup",
            b"0::/kubepods.slice/pod-1/cri-xyz\n".to_vec(),
        )
        .host_file(
            "/proc/self/mountinfo",
            b"41 22 0:26 /kubepods.slice/pod-1 /mnt/cg\\040v2 rw - cgroup2 cgroup2 rw\n".to_vec(),
        )
        .host_file("/mnt/cg v2/cri-xyz/cgroup.procs", pid.clone())
        .host_file("/mnt/cg v2/cri-xyz/cpu.max", b"max 100000\n".to_vec())
        .host_file("/mnt/cg v2/cpu.max", b"400000 100000\n".to_vec())
        .host_file(
            "/mnt/cg v2/memory.max",
            format!("{}\n", 3usize << 30).into_bytes(),
        )
        .build();
    assert_eq!(bind_mount.available_parallelism(), 4);
    assert_eq!(bind_mount.cgroup_memory_limit_bytes(), Some(3usize << 30));

    // 2. Cgroup v2 `threaded` leaf & intermediate slice: PID lives in nearest domain ancestor's
    //    `cgroup.procs`, while limits still walk from the threaded leaf upward.
    let threaded = GlobalContext::isolated()
        .parallelism(32)
        .host_file(
            "/proc/self/cgroup",
            b"0::/domain/thr-mid/thr-leaf\n".to_vec(),
        )
        .host_file(
            "/proc/self/mountinfo",
            b"42 22 0:26 / /mnt/cg2 rw - cgroup2 cgroup2 rw\n".to_vec(),
        )
        .host_file(
            "/mnt/cg2/domain/thr-mid/thr-leaf/cgroup.type",
            b"threaded\n".to_vec(),
        )
        .host_file(
            "/mnt/cg2/domain/thr-mid/thr-leaf/cgroup.procs",
            b"\n".to_vec(),
        )
        .host_file(
            "/mnt/cg2/domain/thr-mid/thr-leaf/cpu.max",
            b"200000 100000\n".to_vec(),
        )
        .host_file(
            "/mnt/cg2/domain/thr-mid/cgroup.type",
            b"threaded\n".to_vec(),
        )
        .host_file("/mnt/cg2/domain/cgroup.type", b"domain threaded\n".to_vec())
        .host_file("/mnt/cg2/domain/cgroup.procs", pid.clone())
        .host_file(
            "/mnt/cg2/domain/memory.max",
            format!("{}\n", 512usize << 20).into_bytes(),
        )
        .build();
    assert_eq!(threaded.available_parallelism(), 2);
    assert_eq!(threaded.cgroup_memory_limit_bytes(), Some(512usize << 20));

    // 3. Foreign mount / non-matching PID must be ignored (no false clamping from another container
    //    or stale mount, and prefix PID `123` must not match `1234`).
    let wrong_pid = format!("{}0\n99999999\n", std::process::id()).into_bytes();
    let foreign = GlobalContext::isolated()
        .parallelism(48)
        .host_file("/proc/self/cgroup", b"0::/app\n".to_vec())
        .host_file(
            "/proc/self/mountinfo",
            b"43 22 0:26 / /mnt/foreign-cg rw - cgroup2 cgroup2 rw\n".to_vec(),
        )
        .host_file("/mnt/foreign-cg/app/cgroup.procs", wrong_pid)
        .host_file("/mnt/foreign-cg/app/cpu.max", b"100000 100000\n".to_vec())
        .host_file(
            "/mnt/foreign-cg/app/memory.max",
            format!("{}\n", 128usize << 20).into_bytes(),
        )
        .build();
    assert_eq!(foreign.available_parallelism(), 48);
    assert_eq!(foreign.cgroup_memory_limit_bytes(), None);

    // 4. Unlisted hierarchy: `/proc/self/cgroup` only lists v1 memory (not v2), so stale v2 limits
    //    under the default path must not be read.
    let v1_only = GlobalContext::isolated()
        .parallelism(24)
        .host_file("/proc/self/cgroup", b"3:memory:/svc\n".to_vec())
        .host_file(cg_path("cgroup.procs"), pid)
        .host_file(cg_path("cpu.max"), b"100000 100000\n".to_vec())
        .host_file(
            cg_path("memory.max"),
            format!("{}\n", 64usize << 20).into_bytes(),
        )
        .build();
    assert_eq!(v1_only.available_parallelism(), 24);
    assert_eq!(v1_only.cgroup_memory_limit_bytes(), None);
}

#[cfg(target_os = "linux")]
#[test]
fn memory_capacity_bytes_clamps_cgroup_and_proc_meminfo() {
    let bare = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(None)
        .host_file("/proc/meminfo", b"MemTotal:       67108864 kB\n".to_vec())
        .build();
    assert_eq!(bare.memory_capacity_bytes(), Some(64usize << 30));

    let tighter_cgroup = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(8usize << 30))
        .host_file("/proc/meminfo", b"MemTotal:       67108864 kB\n".to_vec())
        .build();
    assert_eq!(tighter_cgroup.memory_capacity_bytes(), Some(8usize << 30));

    let wider_cgroup = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(128usize << 30))
        .host_file("/proc/meminfo", b"MemTotal:       67108864 kB\n".to_vec())
        .build();
    assert_eq!(wider_cgroup.memory_capacity_bytes(), Some(64usize << 30));
}

#[test]
fn simd_dispatch_matches_scalar_baseline() {
    struct DotProduct<'a> {
        a: &'a [i64],
        b: &'a [i64],
    }

    impl SimdKernel for DotProduct<'_> {
        type Output = i64;

        #[inline(always)]
        fn run(self) -> i64 {
            let mut acc = 0i64;
            for (&x, &y) in self.a.iter().zip(self.b.iter()) {
                acc = acc.wrapping_add(x.wrapping_mul(y));
            }
            acc
        }
    }

    let a: Vec<i64> = (0..1024).map(|i| (i * 17 - 500) as i64).collect();
    let b: Vec<i64> = (0..1024).map(|i| (i * 31 + 7) as i64).collect();
    let direct = DotProduct { a: &a, b: &b }.run();
    let dispatched = goose_common::simd::dispatch(DotProduct { a: &a, b: &b });
    assert_eq!(dispatched, direct);
    assert!(matches!(
        goose_common::simd::active_dispatch_tier(),
        "x86_64-v3" | "baseline"
    ));
}
