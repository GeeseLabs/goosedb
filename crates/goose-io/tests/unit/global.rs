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

use std::sync::Arc;

use goose_io::test_utils::global::*;
use goose_ir::GlobalContext;

#[test]
fn uncertain_upload_cleanup_handoff_uses_run_prefixes() {
    let io = IoGlobalContext::default();
    io.retain_uncertain_uploads([
        "s3://bucket/table/data/staged-run/partition=one/a.parquet",
        "s3://bucket/table/data/staged-run/partition=two/b.parquet",
        "s3://bucket/table/data/compact-7-run/c.parquet",
        "s3://bucket/table/data/commit-compact-7-run/d.parquet",
        "s3://bucket/table/metadata/attempt.avro",
    ]);
    assert!(!io.take_uncertain_uploads("s3://bucket/table/data/staged-run2"));
    assert!(io.take_uncertain_uploads("s3://bucket/table/data/staged-run"));
    assert!(!io.take_uncertain_uploads("s3://bucket/table/data/staged-run"));
    assert!(io.take_uncertain_uploads("s3://bucket/table/data/compact-7-run/"));
    assert!(!io.take_uncertain_uploads("s3://bucket/table/data/commit-compact-7-run"));
    assert!(!io.take_uncertain_uploads("s3://bucket/table/metadata"));
}

#[test]
fn saturated_cleanup_handoff_recovers_after_the_retention_window() {
    let io = IoGlobalContext::default();
    let ids = (0..=MAX_UNCERTAIN_PUBLISHES)
        .map(|index| format!("s3://bucket/table/data/staged-{index}/part.parquet"))
        .collect::<Vec<_>>();
    io.retain_uncertain_uploads(ids.iter().map(String::as_str));
    let unknown = "s3://bucket/another/data/staged-normal";
    assert!(io.take_uncertain_uploads(unknown));

    {
        let mut pending = io.uncertain_publishes_ref().lock();
        assert_eq!(pending.prefixes.len(), MAX_UNCERTAIN_PUBLISHES);
        let saturated_at = pending.saturated_at.unwrap();
        pending.expire(saturated_at + UNCERTAIN_PUBLISH_HANDOFF_TTL);
        assert!(pending.prefixes.is_empty());
    }
    assert!(!io.take_uncertain_uploads(unknown));
}

#[test]
fn io_bridge_keeps_the_environment_on_every_poll() {
    let ambient = GlobalContext::current();
    let isolated = GlobalContext::isolated()
        .env("IO_FIXTURE", "override")
        .build();
    let task = {
        let _context = isolated.enter();
        assert_eq!(
            goose_io::run_io(async { GlobalContext::current().env_var("IO_FIXTURE") }).as_deref(),
            Some("override")
        );
        goose_io::test_utils::object_store::spawn_io(async {
            tokio::task::yield_now().await;
            GlobalContext::current().env_var("IO_FIXTURE")
        })
    };
    assert!(Arc::ptr_eq(&GlobalContext::current(), &ambient));
    assert_eq!(
        goose_io::run_io(async move { task.await.unwrap() }).as_deref(),
        Some("override")
    );
}

#[test]
fn io_requests_keep_distinct_tenants_across_polls_and_tasks() {
    use goose_io::object_store::IoRequestContext;
    use goose_ir::TenantTag;

    let tag = TenantTag::new("io/request", 750).unwrap();
    let request = IoRequestContext::capture();
    assert_eq!(request.tenant(), &TenantTag::default());

    async fn check(expected: TenantTag) {
        assert_eq!(IoRequestContext::for_poll().await.tenant(), &expected);
        tokio::task::yield_now().await;
        let child = IoRequestContext::for_poll().await.spawn_io(async {
            tokio::task::yield_now().await;
            IoRequestContext::for_poll().await
        });
        assert_eq!(child.await.unwrap().tenant(), &expected);
    }

    goose_io::run_io(async move {
        tokio::join!(
            request.with_tenant(tag.clone()).run(check(tag)),
            check(TenantTag::default())
        );
        assert_eq!(
            IoRequestContext::for_poll().await.tenant(),
            &TenantTag::default()
        );
    });
}

#[test]
fn io_bridge_rejects_calls_from_async_runtime_threads() {
    let join = goose_io::test_utils::object_store::spawn_io(async {
        goose_io::run_io(async { 42_usize })
    });
    let err = goose_io::run_io(join);
    assert!(
        err.is_err(),
        "calling run_io from an async goose-io task must panic"
    );
}

#[test]
fn forked_hosts_share_the_executor_but_not_prefetch_state() {
    let process = IoGlobalContext::of(&GlobalContext::current());
    let first = GlobalContext::isolated().build();
    let other = GlobalContext::isolated().build();
    let first_services = IoGlobalContext::of(&first);
    let other_services = IoGlobalContext::of(&other);
    assert!(Arc::ptr_eq(&process.runtime(), &first_services.runtime()));
    assert!(Arc::ptr_eq(
        &first_services.runtime(),
        &other_services.runtime()
    ));
    assert!(!Arc::ptr_eq(
        first_services.io_semaphore_ref(),
        other_services.io_semaphore_ref()
    ));
}

#[test]
fn io_and_upload_concurrency_follow_the_effective_host() {
    for (cores, memory, workers, workspace) in [
        (1, 512 << 20, 1, 16 << 20),
        (64, 256 << 20, 2, 8 << 20),
        (64, 128 << 30, 32, 512 << 20),
    ] {
        let host = GlobalContext::isolated()
            .parallelism(cores)
            .cgroup_memory_limit_bytes(Some(memory))
            .build();
        let _scope = host.enter();
        assert_eq!(io_worker_count(&host), workers);
        let policy = goose_io::SpillUploadPolicy::default();
        assert_eq!(policy.max_worker_uploads, workers);
        assert_eq!(policy.max_query_uploads, workers.div_ceil(2));
        assert_eq!(policy.max_workspace_bytes, workspace);
    }
}

#[test]
fn io_global_context_initialized_while_entered_does_not_leak_host() {
    let host = GlobalContext::isolated()
        .env("GOOSE_SPILL_HOST_MARKER", "isolated")
        .build();
    let weak_host = Arc::downgrade(&host);
    {
        let _guard = host.enter();
        let io = IoGlobalContext::of(&host);
        assert_eq!(
            io.spill_governor()
                .host()
                .env_var("GOOSE_SPILL_HOST_MARKER")
                .as_deref(),
            Some("isolated")
        );
        assert!(!Arc::ptr_eq(io.spill_governor().host(), &host));
    }
    drop(host);
    assert!(
        weak_host.upgrade().is_none(),
        "GlobalContext must drop cleanly once external handles are released"
    );
}
