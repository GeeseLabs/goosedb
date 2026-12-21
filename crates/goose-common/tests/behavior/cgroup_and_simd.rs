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

#[test]
fn cgroup_v2_and_v1_ancestor_cpu_and_memory_limits() {
    // 1. Cgroup v2 nested slice: child allows 4 cores / 8 GiB, parent restricts to 2 cores / 2 GiB,
    //    host has 128 CPUs -> effective parallelism must clamp to 2 and memory limit to 2 GiB.
    let v2 = GlobalContext::isolated()
        .parallelism(128)
        .host_file(
            "/proc/self/cgroup",
            b"0::/kubepods.slice/pod-123/cri-abc\n".to_vec(),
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

    // Fractional quota rounds up (`150000 / 100000` => 2 cores, `50000 / 100000` => 1 core).
    let frac = GlobalContext::isolated()
        .parallelism(64)
        .host_file("/proc/self/cgroup", b"0::/app\n".to_vec())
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
