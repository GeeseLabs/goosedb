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

//! Architecture boundary tables and per-file exact allowlist ratchets.

use std::collections::BTreeSet;

use super::tokens::source_violation;

pub const HOST_BOUNDARIES: &[&str] = &[
    "crates/goose-common/src/global.rs",
    "crates/goose-dataframe/build.rs",
];

/// Sole core source file permitted to use `target_arch`, `target_feature`, and
/// `is_*_feature_detected!` for safe auto-vectorization dispatch. Raw `std::arch` /
/// `core::arch` intrinsics and inline assembly remain forbidden even here.
pub const SIMD_DISPATCH_BOUNDARY: &str = "crates/goose-common/src/simd.rs";

pub const NON_BLOCKING_SCAN_CURSORS: &[&str] = &[
    "crates/goose-io/src/goose_db/scan/cursor.rs",
    "crates/goose-io/src/goose_db/scan/cursor/aggregate.rs",
    "crates/goose-io/src/goose_db/scan/cursor/decode.rs",
    "crates/goose-io/src/goose_db/scan/cursor/meta.rs",
    "crates/goose-io/src/parquet_reader/cursor.rs",
    "crates/goose-io/src/parquet_reader/cursor/filter.rs",
    "crates/goose-io/src/parquet_reader/cursor/object_fetch.rs",
    "crates/goose-io/src/parquet_reader/cursor/windows.rs",
    "crates/goose-io/src/range_source.rs",
];

pub const LIBRARIES: &[&str] = &[
    "goose-common",
    "goose-types",
    "goose-variant",
    "goose-value",
    "goose-ir",
    "goose-vector",
    "goose-function",
    "goose-optimizer",
    "goose-parser",
    "goose-sql",
    "goose-format",
    "goose-io",
    "goose-parquet",
    "goose-sample",
    "goose-exec",
    "goose-dataframe",
    "goosedb",
    "goose-control",
];

pub const CORE_CRATES: &[&str] = &[
    "goose-ir",
    "goose-vector",
    "goose-function",
    "goose-optimizer",
    "goose-exec",
];

/// Existing distributed TCP references only. Each file must shrink its count as it migrates.
pub const CORE_NET_ALLOWLIST: &[(&str, usize)] = &[
    (
        "crates/goose-exec/src/distributed/cluster/coordinator/rpc.rs",
        2,
    ),
    ("crates/goose-exec/src/distributed/cluster/worker.rs", 5),
    (
        "crates/goose-exec/src/distributed/cluster/worker/stage_exec.rs",
        2,
    ),
    ("crates/goose-exec/src/distributed/result_stream.rs", 2),
    ("crates/goose-exec/src/distributed/transport/client.rs", 1),
    (
        "crates/goose-exec/src/distributed/transport/data_server.rs",
        2,
    ),
    ("crates/goose-exec/src/distributed/transport/framing.rs", 3),
    ("crates/goose-exec/src/distributed/transport/listener.rs", 6),
    ("crates/goose-exec/src/distributed/transport/reactor.rs", 3),
];

/// Foundation crates without a `parking_lot` dependency, which keep `std::sync` locks.
pub const STD_LOCKS: &[&str] = &["goose-common", "goose-ir", "goose-vector"];

/// Core engine and storage crates that must remain CPU-architecture-agnostic so
/// the compiler chooses instruction scheduling and vectorization uniformly.
pub const PORTABLE_CORE: &[&str] = &[
    "goose-common",
    "goose-types",
    "goose-variant",
    "goose-value",
    "goose-ir",
    "goose-vector",
    "goose-function",
    "goose-optimizer",
    "goose-parser",
    "goose-sql",
    "goose-format",
    "goose-io",
    "goose-parquet",
    "goose-sample",
    "goose-exec",
];

/// Files that implement a host service for everything else. They read the host
/// directly and are exempt from the unmanaged clock, entropy and spawn checks.
pub const RUNTIME_ADAPTERS: &[&str] = &[
    "crates/goose-common/src/global.rs",
    "crates/goose-common/src/global/",
    "crates/goose-common/src/runtime/",
];

/// Shipping crates whose production sources must route time, randomness and
/// concurrency through the runtime boundary, plus the simulation harness itself.
pub const MANAGED_CRATES: &[&str] = &[
    "goose-common",
    "goose-types",
    "goose-variant",
    "goose-value",
    "goose-ir",
    "goose-vector",
    "goose-function",
    "goose-optimizer",
    "goose-parser",
    "goose-sql",
    "goose-format",
    "goose-io",
    "goose-parquet",
    "goose-sample",
    "goose-exec",
    "goose-dataframe",
    "goosedb",
    "goose-control",
    "goose-cli",
];

pub const MANAGED_HARNESS: &[&str] = &[
    "crates/goose-test-utils/src/dst.rs",
    "crates/goose-test-utils/src/dst/",
    "crates/goose-test-utils/src/main.rs",
];

/// Reviewed production call sites that read the host clock, host entropy or spawn
/// host threads directly: `(path, clock, entropy, spawn)`. The ratchet is per file and
/// covers only the sources that `counts_unmanaged` accepts: the production sources
/// under `src/` of the managed crates and the simulation harness, without the runtime
/// adapters and test-only modules. Each count is exact for its file, so a new call site
/// in a counted file fails the policy, and so does a removed one until its entry is
/// lowered or, at zero, deleted. Call sites are found per file by `unmanaged_sites`,
/// which resolves the imports of that file only. Never raise an entry without review.
/// The morsel pool, result workers and storage and network runtimes are the host
/// adapters for spawning; the remaining clock reads time metrics and I/O timeouts.
pub const UNMANAGED_ALLOWLIST: &[(&str, usize, usize, usize)] = &[
    ("crates/goose-cli/src/client.rs", 4, 0, 0),
    ("crates/goose-cli/src/client/stream.rs", 0, 0, 1),
    ("crates/goose-cli/src/execution_log.rs", 0, 0, 1),
    ("crates/goose-cli/src/flock/managed.rs", 3, 0, 2),
    ("crates/goose-cli/src/profile/export/heap.rs", 0, 0, 1),
    ("crates/goose-cli/src/profile/memory.rs", 0, 0, 1),
    ("crates/goose-cli/src/profile/samples.rs", 0, 0, 1),
    ("crates/goose-cli/src/serve.rs", 2, 0, 1),
    ("crates/goose-cli/src/serve/reload.rs", 1, 0, 5),
    ("crates/goose-cli/src/sql.rs", 0, 0, 1),
    ("crates/goose-cli/src/sql/local.rs", 3, 0, 0),
    ("crates/goose-cli/src/worker.rs", 6, 0, 1),
    ("crates/goose-control/src/cluster/registry.rs", 2, 0, 1),
    ("crates/goose-control/src/http_server.rs", 2, 0, 1),
    ("crates/goose-control/src/jobs.rs", 2, 0, 1),
    ("crates/goose-control/src/jobs/lease.rs", 1, 0, 1),
    ("crates/goose-control/src/jobs/live.rs", 2, 0, 2),
    ("crates/goose-control/src/jobs/pool.rs", 0, 0, 1),
    ("crates/goose-control/src/lib.rs", 0, 0, 1),
    ("crates/goose-control/src/pgwire.rs", 0, 0, 1),
    ("crates/goose-control/src/worker_channel/client.rs", 0, 0, 1),
    ("crates/goose-control/src/worker_channel/queue.rs", 2, 0, 1),
    ("crates/goose-dataframe/src/context/optimize.rs", 0, 0, 1),
    ("crates/goose-dataframe/src/stream.rs", 0, 0, 1),
    ("crates/goose-exec/src/distributed/cluster.rs", 1, 1, 1),
    (
        "crates/goose-exec/src/distributed/cluster/coordinator.rs",
        5,
        0,
        2,
    ),
    (
        "crates/goose-exec/src/distributed/cluster/coordinator/dispatch.rs",
        4,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/distributed/cluster/coordinator/local.rs",
        2,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/distributed/cluster/coordinator/overlap.rs",
        0,
        0,
        1,
    ),
    (
        "crates/goose-exec/src/distributed/cluster/coordinator/rpc.rs",
        0,
        0,
        1,
    ),
    (
        "crates/goose-exec/src/distributed/cluster/exchange_stream/committed.rs",
        0,
        0,
        1,
    ),
    (
        "crates/goose-exec/src/distributed/cluster/stage_dag/scheduler.rs",
        0,
        0,
        1,
    ),
    (
        "crates/goose-exec/src/distributed/cluster/worker/stage_exec.rs",
        1,
        0,
        0,
    ),
    ("crates/goose-exec/src/distributed/job_registry.rs", 0, 0, 1),
    ("crates/goose-exec/src/distributed/slots.rs", 9, 0, 0),
    (
        "crates/goose-exec/src/distributed/stage_sessions.rs",
        0,
        0,
        1,
    ),
    (
        "crates/goose-exec/src/distributed/transport/client.rs",
        5,
        0,
        1,
    ),
    (
        "crates/goose-exec/src/distributed/transport/framing.rs",
        8,
        0,
        1,
    ),
    (
        "crates/goose-exec/src/distributed/transport/listener.rs",
        3,
        0,
        2,
    ),
    (
        "crates/goose-exec/src/distributed/transport/reactor.rs",
        6,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/distributed/transport/tunnel.rs",
        3,
        0,
        0,
    ),
    ("crates/goose-exec/src/engine/context.rs", 1, 0, 0),
    (
        "crates/goose-exec/src/engine/grouping/dictionary.rs",
        4,
        0,
        0,
    ),
    ("crates/goose-exec/src/engine/grouping/partial.rs", 1, 0, 0),
    (
        "crates/goose-exec/src/engine/grouping/unique_bypass.rs",
        1,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/engine/pipeline/driver_source.rs",
        1,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/engine/pipeline/scheduling.rs",
        0,
        0,
        2,
    ),
    ("crates/goose-exec/src/engine/pipeline/sink.rs", 1, 0, 0),
    ("crates/goose-exec/src/engine/pipeline/stage.rs", 2, 0, 0),
    ("crates/goose-exec/src/engine/pipeline/union.rs", 1, 0, 0),
    ("crates/goose-exec/src/engine/result_worker.rs", 0, 0, 1),
    ("crates/goose-exec/src/engine/steps.rs", 4, 0, 0),
    ("crates/goose-exec/src/metrics/flow.rs", 1, 0, 1),
    ("crates/goose-exec/src/operators/expand.rs", 1, 0, 0),
    ("crates/goose-exec/src/operators/filter.rs", 1, 0, 0),
    (
        "crates/goose-exec/src/operators/hash_agg/exec/finalize.rs",
        1,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/operators/hash_agg/exec/ingest.rs",
        1,
        0,
        0,
    ),
    ("crates/goose-exec/src/operators/hash_agg/spill.rs", 3, 0, 0),
    (
        "crates/goose-exec/src/operators/hash_join/build.rs",
        1,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/operators/hash_join/build/rf.rs",
        2,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/operators/hash_join/probe.rs",
        2,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/operators/hash_join/spill/partition.rs",
        1,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/operators/hash_join/spill/writers.rs",
        1,
        0,
        0,
    ),
    ("crates/goose-exec/src/operators/limit.rs", 1, 0, 0),
    ("crates/goose-exec/src/operators/not_in.rs", 1, 0, 0),
    ("crates/goose-exec/src/operators/project.rs", 1, 0, 0),
    ("crates/goose-exec/src/operators/sort/heap_topn.rs", 1, 0, 0),
    (
        "crates/goose-exec/src/operators/sort/kway_merge.rs",
        1,
        0,
        0,
    ),
    ("crates/goose-exec/src/operators/sort/merge.rs", 1, 0, 0),
    ("crates/goose-exec/src/operators/unnest.rs", 1, 0, 0),
    ("crates/goose-exec/src/operators/witness.rs", 2, 0, 0),
    ("crates/goose-exec/src/pool.rs", 10, 0, 1),
    ("crates/goose-exec/src/pool/credit.rs", 1, 0, 2),
    ("crates/goose-format/src/stripe.rs", 0, 0, 2),
    ("crates/goose-io/src/adaptive_encoder.rs", 1, 0, 0),
    ("crates/goose-io/src/auth.rs", 1, 0, 0),
    ("crates/goose-io/src/caching.rs", 1, 0, 0),
    ("crates/goose-io/src/caching/refill.rs", 4, 0, 0),
    ("crates/goose-io/src/global.rs", 2, 0, 1),
    ("crates/goose-io/src/goose_db/scan/cursor.rs", 1, 0, 0),
    ("crates/goose-io/src/iceberg/compact/commit.rs", 3, 0, 0),
    ("crates/goose-io/src/iceberg/compact/execute.rs", 2, 0, 0),
    (
        "crates/goose-io/src/iceberg/compact/maintenance.rs",
        3,
        0,
        0,
    ),
    ("crates/goose-io/src/iceberg/rest_client.rs", 2, 0, 0),
    (
        "crates/goose-io/src/iceberg/s3_cas_catalog/store.rs",
        1,
        0,
        0,
    ),
    ("crates/goose-io/src/object_store.rs", 2, 0, 3),
    ("crates/goose-io/src/object_store/local.rs", 2, 0, 0),
    ("crates/goose-io/src/object_store/meta_pipeline.rs", 0, 0, 2),
    ("crates/goose-io/src/object_store/sim.rs", 7, 0, 0),
    ("crates/goose-io/src/object_store/wire_reads.rs", 1, 0, 0),
    ("crates/goose-io/src/opendal_store.rs", 7, 0, 1),
    ("crates/goose-io/src/opendal_store/s3_ops.rs", 2, 0, 0),
    ("crates/goose-io/src/opendal_store/transport.rs", 8, 0, 0),
    (
        "crates/goose-io/src/parquet_reader/cursor/filter.rs",
        1,
        0,
        0,
    ),
    ("crates/goose-io/src/parquet_reader/metadata.rs", 0, 0, 2),
    ("crates/goose-io/src/shuffle_store.rs", 4, 0, 1),
    ("crates/goose-io/src/sink/lock.rs", 2, 0, 0),
];

/// Call sites in `crates/*/src/**/*.rs` that may silently discard a
/// reservation or spill I/O result. This stays empty: release bytes
/// with `clear()` or `shrink(...)`, and handle or propagate a refused growth.
pub const DISCARDED_RESERVATION_ALLOWLIST: &[(&str, usize)] = &[];

/// Reviewed `std::thread::sleep` and `tokio::time::sleep` call sites in
/// `crates/*/tests/**/*.rs`. New tests synchronize on events or a virtual clock instead.
/// Raise a count only for a test of a real timeout or process lifecycle.
pub const TEST_WALL_CLOCK_SLEEP_ALLOWLIST: &[(&str, usize)] = &[
    ("crates/goose-cli/tests/it/cli_commands.rs", 1),
    ("crates/goose-cli/tests/it/flock_ops_cli.rs", 2),
    ("crates/goose-cli/tests/it/idle_exit_cli.rs", 1),
    ("crates/goose-cli/tests/it/job_workflow.rs", 6),
    ("crates/goose-cli/tests/it/worker_lifecycle.rs", 3),
    ("crates/goose-cli/tests/workspace_reload_cli.rs", 2),
    ("crates/goose-control/tests/it/authn_authz_e2e.rs", 1),
    ("crates/goose-control/tests/it/common/mock_s3.rs", 1),
    ("crates/goose-control/tests/it/control_plane_e2e.rs", 1),
    ("crates/goose-control/tests/it/distributed_faults.rs", 5),
    (
        "crates/goose-control/tests/it/http_control_plane_contract.rs",
        1,
    ),
    ("crates/goose-control/tests/it/iceberg_s3_e2e.rs", 1),
    ("crates/goose-control/tests/it/jobs_http.rs", 6),
    ("crates/goose-control/tests/it/pgwire_e2e.rs", 1),
    ("crates/goose-control/tests/it/pool_routing_e2e.rs", 1),
    (
        "crates/goose-control/tests/it/worker_and_provisioners_e2e.rs",
        1,
    ),
    (
        "crates/goose-control/tests/result_cache_and_affinity_admission.rs",
        4,
    ),
    ("crates/goose-control/tests/unit/pool.rs", 1),
    ("crates/goose-dataframe/tests/goose_scan_ceiling.rs", 1),
    ("crates/goose-dataframe/tests/it/cooperative_scan.rs", 1),
    ("crates/goose-dataframe/tests/it/database.rs", 1),
    (
        "crates/goose-dataframe/tests/it/dataframe_exec_regressions.rs",
        1,
    ),
    ("crates/goose-dataframe/tests/it/ffi.rs", 2),
    ("crates/goose-dataframe/tests/it/session_metadata.rs", 1),
    (
        "crates/goose-exec/tests/it/distributed_fault_recovery.rs",
        1,
    ),
    ("crates/goose-exec/tests/it/memory_pool.rs", 1),
    ("crates/goose-exec/tests/it/work_lease_and_dag.rs", 2),
    ("crates/goose-exec/tests/speculative_execution.rs", 3),
    (
        "crates/goose-exec/tests/unit/distributed/cluster_cancellation_tests.rs",
        1,
    ),
    (
        "crates/goose-exec/tests/unit/distributed/cluster_exchange_stream_tests.rs",
        2,
    ),
    (
        "crates/goose-exec/tests/unit/distributed/cluster_stage_dag_tests.rs",
        2,
    ),
    (
        "crates/goose-exec/tests/unit/distributed/cluster_tests.rs",
        3,
    ),
    (
        "crates/goose-exec/tests/unit/distributed/transport_reactor_tests.rs",
        2,
    ),
    (
        "crates/goose-exec/tests/unit/distributed/transport_tests.rs",
        3,
    ),
    (
        "crates/goose-exec/tests/unit/engine/pipeline_scan_timer_tests.rs",
        3,
    ),
    ("crates/goose-exec/tests/unit/operators/hash_join.rs", 1),
    ("crates/goose-exec/tests/unit/pool.rs", 4),
    ("crates/goose-exec/tests/unit/pool_sim.rs", 1),
    ("crates/goose-io/tests/it/remote_storage.rs", 1),
    ("crates/goose-io/tests/it/storage_fastpath.rs", 1),
    ("crates/goose-io/tests/text_storage.rs", 1),
    ("crates/goose-io/tests/unit/aws_credentials.rs", 1),
    ("crates/goose-io/tests/unit/goose_db/remote.rs", 1),
    ("crates/goose-io/tests/unit/io_channel.rs", 1),
    ("crates/goose-io/tests/unit/object_store.rs", 1),
    ("crates/goose-io/tests/unit/opendal_store.rs", 3),
    ("crates/goose-io/tests/unit/opendal_store/backoff.rs", 2),
    ("crates/goose-io/tests/unit/opendal_store/multipart.rs", 3),
    ("crates/goose-io/tests/unit/prefetch.rs", 3),
    ("crates/goose-io/tests/unit/shuffle_store.rs", 1),
    ("crates/goose-vector/tests/execution/spill_workspace.rs", 1),
    ("crates/goose-vector/tests/lean_trace_export.rs", 1),
];

/// Exact allowlist of `IoMemoryCharge::new` calls inside spill production sources.
/// Only `crates/goose-io/src/spill.rs` may charge the operator data pool directly, and only for:
/// (1) large non-cgroup host (`> 8 GiB`) opportunistic 128 KiB async writer buffers (falling back
///     to compact `SpillWriterCharge` on saturation), and
/// (2) `tmpfs`/`ramfs` memory-backed spill file pages.
pub const SPILL_DATA_POOL_CHARGE_ALLOWLIST: &[(&str, usize)] =
    &[("crates/goose-io/src/spill.rs", 2)];

/// Reviewed workspace dev-dependency cycles `(crate_a, crate_b)` where `crate_a`
/// dev-depends on `crate_b` (`crate_a != crate_b`) and `crate_b` transitively
/// reaches `crate_a` via normal workspace dependencies.
///
/// This list stays empty: adding a new workspace dev-dependency cycle fails
/// `cargo x policy`.
pub const DEV_DEP_CYCLE_ALLOWLIST: &[(&str, &str)] = &[];

/// Reviewed `tokio::task_local!` static declarations in production sources. Must shrink to
/// empty as request/query state moves to explicit context arguments.
pub const TASK_LOCAL_ALLOWLIST: &[(&str, usize)] = &[
    ("crates/goose-io/src/caching/leases.rs", 1),
    ("crates/goose-io/src/io_scheduler.rs", 1),
    ("crates/goose-io/src/object_store.rs", 3),
    ("crates/goose-io/src/opendal_store/transport.rs", 1),
    ("crates/goose-io/src/shuffle_store.rs", 3),
];

/// Reviewed `thread_local!` static declarations in production sources. Only pure performance
/// caches (scratch buffers, slab pools, counters) should remain; state-carrying TLS entries
/// must shrink to zero as explicit context derivation lands.
pub const THREAD_LOCAL_ALLOWLIST: &[(&str, usize)] = &[
    ("crates/goose-cli/src/profile/recorder.rs", 1),
    ("crates/goose-common/src/global.rs", 1),
    ("crates/goose-common/src/hash.rs", 1),
    ("crates/goose-common/src/task_path.rs", 1),
    ("crates/goose-common/src/tenant.rs", 1),
    ("crates/goose-control/src/catalog_refresh.rs", 1),
    ("crates/goose-dataframe/src/ffi.rs", 2),
    ("crates/goose-exec/src/distributed/transport/client.rs", 1),
    ("crates/goose-exec/src/engine/pull.rs", 1),
    ("crates/goose-exec/src/memory_pool/reservation.rs", 1),
    ("crates/goose-exec/src/operators/hash_agg/filtered.rs", 1),
    ("crates/goose-exec/src/pool.rs", 7),
    ("crates/goose-exec/src/pool/credit.rs", 2),
    ("crates/goose-exec/src/primitives/lane_ir/operators.rs", 2),
    ("crates/goose-exec/src/primitives/span.rs", 1),
    ("crates/goose-format/src/paged/wire_codec.rs", 1),
    ("crates/goose-function/src/string/like.rs", 1),
    ("crates/goose-io/src/global.rs", 1),
    ("crates/goose-io/src/iceberg/reader/deletes.rs", 1),
    ("crates/goose-io/src/iceberg/s3_cas_catalog.rs", 1),
    ("crates/goose-io/src/pread.rs", 1),
    ("crates/goose-io/src/sink/lock.rs", 1),
    ("crates/goose-io/src/spill/codec.rs", 3),
    ("crates/goose-io/src/uring/linux.rs", 1),
    ("crates/goose-ir/src/properties.rs", 2),
    ("crates/goose-ir/src/properties/plan_bounds.rs", 6),
    ("crates/goose-ir/src/properties/slot.rs", 1),
    ("crates/goose-optimizer/src/algebra/infallibility.rs", 2),
    ("crates/goose-optimizer/src/rules/equivalence.rs", 4),
    ("crates/goose-optimizer/src/rules/predicate_pushdown.rs", 19),
    ("crates/goose-optimizer/src/rules/projection_pruning.rs", 3),
    ("crates/goose-optimizer/src/rules/redundant_elim.rs", 1),
    ("crates/goose-optimizer/src/rules/subquery/lift.rs", 3),
    ("crates/goose-optimizer/src/support/bindings.rs", 2),
    ("crates/goose-optimizer/src/support/disjunction.rs", 2),
    ("crates/goose-parquet/src/decoder.rs", 1),
    ("crates/goose-parquet/src/decoder/thrift_scan.rs", 1),
    ("crates/goose-test-utils/src/oracle.rs", 1),
    ("crates/goose-vector/src/buffer.rs", 1),
    ("crates/goose-vector/src/deadline.rs", 1),
    ("crates/goose-vector/src/eval_memory.rs", 1),
    ("crates/goose-vector/src/io_scheduler.rs", 1),
    ("crates/goose-vector/src/scan_budget.rs", 1),
    ("crates/goose-vector/src/scan_budget/cpu.rs", 2),
    ("crates/goose-vector/src/serialize.rs", 1),
    ("crates/goose-vector/src/source/spill.rs", 1),
    ("crates/goose-vector/src/spill_workspace.rs", 1),
    ("crates/goose-vector/src/vector.rs", 1),
];

/// Reviewed process-global stateful/lazy `static` singletons (`OnceLock`, `LazyLock`,
/// locks, atomics, `static mut`) in production sources. Only immutable static facts,
/// hardware probes, allocator hooks, and opaque ID counters should remain; live runtime
/// resources must move into explicit instances.
pub const PROCESS_SINGLETON_ALLOWLIST: &[(&str, usize)] = &[
    ("crates/goose-cli/src/profile/memory.rs", 1),
    ("crates/goose-cli/src/profile/recorder.rs", 1),
    ("crates/goose-cli/src/tui.rs", 2),
    ("crates/goose-common/src/global.rs", 4),
    ("crates/goose-common/src/hash.rs", 1),
    ("crates/goose-common/src/runtime/sim.rs", 1),
    ("crates/goose-common/src/simd.rs", 1),
    ("crates/goose-common/src/timeline.rs", 2),
    ("crates/goose-control/src/jobs/id.rs", 2),
    ("crates/goose-control/src/jobs/pool.rs", 2),
    ("crates/goose-control/src/pgwire/session.rs", 1),
    ("crates/goose-dataframe/src/context.rs", 1),
    ("crates/goose-dataframe/src/context/runtime.rs", 1),
    ("crates/goose-dataframe/src/context/runtime/sql_views.rs", 1),
    ("crates/goose-exec/src/distributed/cluster.rs", 1),
    (
        "crates/goose-exec/src/distributed/cluster/worker/stage_exec.rs",
        1,
    ),
    (
        "crates/goose-exec/src/distributed/cluster/worker/tunnel_dispatch.rs",
        1,
    ),
    ("crates/goose-exec/src/metrics.rs", 2),
    ("crates/goose-exec/src/metrics/flow.rs", 1),
    ("crates/goose-exec/src/operators/hash_join/spill.rs", 1),
    ("crates/goose-format/src/stripe.rs", 1),
    ("crates/goose-function/src/registry.rs", 1),
    ("crates/goose-io/src/iceberg/s3_cas_catalog/store.rs", 1),
    ("crates/goose-io/src/mounts.rs", 1),
    ("crates/goose-io/src/opendal_store/s3_ops.rs", 1),
    ("crates/goose-io/src/pread.rs", 1),
    ("crates/goose-io/src/sink/lock.rs", 1),
    ("crates/goose-io/src/sink/memory.rs", 1),
    ("crates/goose-io/src/uring/linux.rs", 4),
    ("crates/goose-ir/src/plan.rs", 1),
    ("crates/goose-parquet/src/decoder.rs", 1),
    ("crates/goose-test-utils/src/fuzz/goose_file.rs", 1),
    ("crates/goose-test-utils/src/fuzz/sql.rs", 1),
    ("crates/goose-test-utils/src/fuzz/wire.rs", 2),
    ("crates/goose-types/src/types.rs", 1),
    ("crates/goose-vector/src/source/scan.rs", 1),
];

/// Reviewed call sites per file, `(path, count)`, that may only decrease. Each count is
/// exact: a new site fails where it appears, and a removed site fails until its entry is
/// lowered or deleted.
pub struct Ratchet<'a> {
    pub name: &'a str,
    pub allowlist: &'a [(&'a str, usize)],
    /// The counted calls, as in "3 {calls} call sites remain".
    pub calls: &'a str,
    /// What to do instead of adding a call.
    pub rule: &'a str,
}

impl Ratchet<'_> {
    /// Compares the `sites` found in `path`, in source order, with its allowance.
    pub fn check_sites(&self, path: &str, source: &str, sites: &[usize]) -> Result<(), String> {
        let Self {
            name, calls, rule, ..
        } = self;
        let allowed = self
            .allowlist
            .iter()
            .find(|(entry, _)| *entry == path)
            .map_or(0, |&(_, count)| count);
        if let Some(&offset) = sites.get(allowed) {
            return Err(source_violation(
                path,
                source,
                offset,
                &format!(
                    "{rule} ({allowed} reviewed in this file; see {name} in xtask/src/policy/allowlists.rs)"
                ),
            ));
        }
        let found = sites.len();
        if found == allowed {
            return Ok(());
        }
        let fix = if found == 0 {
            "remove the entry".to_owned()
        } else {
            format!("lower the entry to (\"{path}\", {found})")
        };
        Err(format!(
            "{path}: {found} {calls} call sites remain, fewer than the {allowed} reviewed in {name} in xtask/src/policy/allowlists.rs; {fix}"
        ))
    }

    /// Rejects entries that name a file outside `checked` or review no call site.
    pub fn check_entries(&self, checked: &BTreeSet<&str>) -> Result<(), String> {
        let name = self.name;
        for &(path, count) in self.allowlist {
            if !checked.contains(path) {
                return Err(format!(
                    "{path}: {name} in xtask/src/policy/allowlists.rs names a file that is missing or that the policy does not check; remove the entry"
                ));
            }
            if count == 0 {
                return Err(format!(
                    "{path}: {name} in xtask/src/policy/allowlists.rs reviews no call site; remove the entry"
                ));
            }
        }
        Ok(())
    }
}
