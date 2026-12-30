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

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use goose_exec::config::ExecutionConfig;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::metrics::MetricsSnapshot;
use goose_exec::metrics::ProfileOperatorKind;
use goose_exec::test_utils::ext::*;
use parking_lot::Condvar;

use super::*;

const MIB: u64 = 1024 * 1024;

fn branch(idx: usize, working_bytes: Option<u64>) -> BranchEstimate {
    BranchEstimate {
        idx,
        est_rows: 1000.0,
        working_bytes,
    }
}

fn dummy_profile(label: &str) -> ExecutionProfileNode {
    ExecutionProfileNode {
        kind: ProfileOperatorKind::Values,
        rf_meta: Default::default(),
        operator: label.to_owned(),
        metrics: MetricsSnapshot::default(),
        children: vec![],
    }
}

#[test]
fn incremental_overhead_enforces_sum_minus_max_budget() {
    // Three 28 MiB branches: sum - max = 56 MiB <= 64 MiB -> all 3 concurrent.
    let s = schedule_from_estimates(
        vec![
            branch(0, Some(28 * MIB)),
            branch(1, Some(28 * MIB)),
            branch(2, Some(28 * MIB)),
        ],
        8,
        64 * MIB,
    )
    .expect("three 28 MiB branches fit inside 64 MiB extra budget");
    assert_eq!(s.max_concurrency, 3);

    // One heavy (670 MiB) + two light (5 MiB, 8 MiB): delta = 13 MiB <= 64 MiB -> all 3,
    // and heavy branch is scheduled first (LPT).
    let s = schedule_from_estimates(
        vec![
            branch(0, Some(5 * MIB)),
            branch(1, Some(8 * MIB)),
            branch(2, Some(670 * MIB)),
        ],
        8,
        64 * MIB,
    )
    .expect("one heavy + two light branches overlap cleanly");
    assert_eq!(s.max_concurrency, 3);
    assert_eq!(s.ordered[0].idx, 2);

    // Multiple heavy branches (> 64 MiB each): sequential (None).
    assert!(
        schedule_from_estimates(
            vec![branch(0, Some(200 * MIB)), branch(1, Some(300 * MIB))],
            8,
            64 * MIB,
        )
        .is_none()
    );

    // Multiple unknown-memory branches: sequential (None).
    assert!(schedule_from_estimates(vec![branch(0, None), branch(1, None)], 8, 64 * MIB).is_none());

    // One unknown + one light (10 MiB): overlap allowed (delta = 10 MiB <= 64 MiB).
    let s = schedule_from_estimates(
        vec![branch(0, Some(10 * MIB)), branch(1, None)],
        8,
        64 * MIB,
    )
    .expect("one unknown + one light branch overlap");
    assert_eq!(s.max_concurrency, 2);
    assert_eq!(s.ordered[0].idx, 1);
}

#[test]
fn parallel_union_prevents_heavy_overlap_and_preserves_profile_order() {
    let _workers = MorselThreadPool::enter_worker(Some(Arc::new(MorselThreadPool::for_worker(2))));
    let cfg = ExecutionConfig::default();
    let catalog = HashMap::new();
    let ctx = ExecutionContext::local(&cfg, &catalog);

    // 2 heavy branches (idx 0, 2) + 1 light branch (idx 1):
    // heavy branches must never overlap with each other, while light overlaps with heavy.
    let schedule = schedule_from_estimates(
        vec![
            branch(0, Some(200 * MIB)),
            branch(1, Some(8 * MIB)),
            branch(2, Some(300 * MIB)),
        ],
        4,
        64 * MIB,
    )
    .expect("heavy + light should produce 2-way schedule");
    assert_eq!(schedule.max_concurrency, 2);

    let heavy = Mutex::new(());
    let started = Mutex::new(Vec::new());
    let both_started = Condvar::new();
    let done = || false;
    let flush = || Ok(());
    let profiles = run_parallel_union_branches(schedule, false, &ctx, &done, &flush, &|idx, _| {
        let _heavy = (idx != 1).then(|| heavy.try_lock().expect("heavy branches overlapped"));
        let mut branches = started.lock();
        branches.push(idx);
        both_started.notify_all();
        // Hold the first two admissions until we can inspect the pair in either order.
        both_started.wait_while_for(&mut branches, |v| v.len() < 2, Duration::from_secs(5));
        assert!(matches!(branches.as_slice(), [1, 2, ..] | [2, 1, ..]));
        Ok(dummy_profile(&format!("branch-{idx}")))
    })
    .expect("all branches succeed");

    let names: Vec<&str> = profiles.iter().map(|p| p.operator.as_str()).collect();
    assert_eq!(names, vec!["branch-0", "branch-1", "branch-2"]);
}

#[test]
fn parallel_union_respects_live_pool_headroom_and_propagates_errors() {
    let _workers = MorselThreadPool::enter_worker(Some(Arc::new(MorselThreadPool::for_worker(2))));
    let cfg = ExecutionConfig::default();
    let catalog = HashMap::new();
    let pool = MemoryPool::new(100 * MIB as usize);
    // Reserve 55 MiB (> 50% of 100 MiB): live headroom must prevent concurrent overlap.
    pool.try_reserve(55 * MIB as usize, "test")
        .expect("reserve");
    let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(pool);
    let schedule = schedule_from_estimates(
        vec![branch(0, Some(4 * MIB)), branch(1, Some(4 * MIB))],
        4,
        union_extra_budget(&ctx),
    )
    .expect("static schedule admits 2 light branches");

    let wave = AtomicUsize::new(0);
    let done = || false;
    let flush = || {
        assert_eq!(wave.fetch_add(1, Ordering::AcqRel), 0);
        Ok(())
    };
    let profiles = run_parallel_union_branches(schedule, true, &ctx, &done, &flush, &|idx, _| {
        assert_eq!(wave.load(Ordering::Acquire), idx);
        Ok(dummy_profile(&format!("b-{idx}")))
    })
    .expect("branches finish sequentially under pressure");
    assert_eq!(profiles.len(), 2);

    // After flush relieves memory pressure, the next wave must respawn parallel workers.
    let pool2 = MemoryPool::new(100 * MIB as usize);
    pool2
        .try_reserve(55 * MIB as usize, "initial-pressure")
        .expect("reserve");
    let ctx2 = ExecutionContext::local(&cfg, &catalog).with_memory_pool(pool2.clone());
    let schedule_reentry = schedule_from_estimates(
        vec![
            branch(0, Some(4 * MIB)),
            branch(1, Some(4 * MIB)),
            branch(2, Some(4 * MIB)),
        ],
        4,
        union_extra_budget(&ctx2),
    )
    .expect("3 light branches admit up to 3-way concurrency");
    let started = Mutex::new(0);
    let both_started = Condvar::new();
    let flush2 = || {
        pool2.release(55 * MIB as usize);
        Ok(())
    };
    let profiles2 =
        run_parallel_union_branches(schedule_reentry, true, &ctx2, &done, &flush2, &|idx, _| {
            if pool2.reserved_bytes() == 0 {
                // Neither branch may finish until its sibling has started.
                let mut count = started.lock();
                *count += 1;
                both_started.notify_all();
                both_started.wait_while_for(&mut count, |n| *n < 2, Duration::from_secs(5));
                assert_eq!(*count, 2, "post-flush branches did not overlap");
            }
            Ok(dummy_profile(&format!("r-{idx}")))
        })
        .expect("post-flush wave finishes");
    assert_eq!(profiles2.len(), 3);
    assert_eq!(started.into_inner(), 2);

    // Error propagation stops cleanly and surfaces the error.
    let schedule_err = schedule_from_estimates(
        vec![branch(0, Some(MIB)), branch(1, Some(MIB))],
        4,
        64 * MIB,
    )
    .unwrap();
    let err = run_parallel_union_branches(schedule_err, false, &ctx, &done, &flush, &|idx, _| {
        if idx == 1 {
            exn::bail!(ExecError::internal("synthetic branch failure"));
        }
        Ok(dummy_profile("ok"))
    })
    .expect_err("branch failure must surface");
    assert!(err.to_string().contains("synthetic branch failure"));
}

#[test]
fn union_passes_filters_through_nested_membership_joins() {
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_vector::MemoryTableSource;
    use goose_vector::RowVector;
    use goose_vector::RuntimeFilter;
    use goose_vector::TableSource;
    use goose_vector::Vector;

    let schema = Schema::new(vec![
        Field::new("text", DataType::Utf8, true),
        Field::new("ts", DataType::TimestampMicros, true),
    ]);
    let mut catalog = HashMap::<String, Arc<dyn TableSource>>::new();
    let mut scan = |name: &str, n: usize| {
        let flat = |ty: &DataType, make: &dyn Fn(usize) -> ScalarValue| {
            Vector::from_scalars(ty, &(0..n).map(make).collect::<Vec<_>>()).unwrap()
        };
        let strings = flat(&DataType::Utf8, &|i| {
            ScalarValue::Utf8(if i % 2 == 0 { "first" } else { "second" }.into())
        });
        let times = flat(&DataType::TimestampMicros, &|i| {
            if i % 3 == 2 {
                ScalarValue::Null(DataType::TimestampMicros)
            } else {
                ScalarValue::TimestampMicros((i % 2) as i64)
            }
        });
        let batch = RowVector::new(Arc::new(schema.clone()), vec![strings, times]).unwrap();
        catalog.insert(
            name.into(),
            Arc::new(MemoryTableSource::new(name, schema.clone(), vec![batch])),
        );
        PhysicalPlan::Scan {
            spec: TableScanSpec::new(name, schema.clone()),
        }
    };
    let small = scan("small", 3);
    let big = scan("big", 5000);
    let join = |ty| PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(small.clone()),
        right: Box::new(big.clone()),
        join_type: ty,
        on: vec![(col("text"), col("text")), (col("ts"), col("ts"))],
        filter: None,
        null_equals_null: Vec::new(),
        output_projection: Some((vec![1, 0], vec![])),
        schema: Schema::new(vec![schema.fields[1].clone(), schema.fields[0].clone()]),
    };
    let config = ExecutionConfig::default();
    let ctx = ExecutionContext::local(&config, &catalog);
    for (ty, n) in [(JoinType::LeftSemi, 2), (JoinType::LeftAnti, 1)] {
        let mut plan = join(ty);
        crate::planner::build_side::prepare(&mut plan, &catalog);
        let PhysicalPlan::HashJoin {
            build_side:
                crate::planner::BuildSide::Left(crate::planner::LeftBuild::Membership { keys, .. }),
            ..
        } = &plan
        else {
            panic!("missing preserved-side filters")
        };
        assert_eq!(keys.as_slice(), [(0, "text".into()), (1, "ts".into())]);
        use crate::distributed::protocol::BufReader;
        use crate::distributed::protocol::BufWriter;
        use crate::distributed::protocol::decode_physical_plan;
        use crate::distributed::protocol::encode_physical_plan;
        let mut wire = BufWriter::new();
        encode_physical_plan(&mut wire, &plan);
        let mut restored = decode_physical_plan(&mut BufReader::new(&wire.buf)).unwrap();
        let mut reencoded = BufWriter::new();
        encode_physical_plan(&mut reencoded, &restored);
        assert_eq!(wire.buf, reencoded.buf);
        assert!(!restored.display_tree().contains("build=left"));
        crate::planner::build_side::prepare(&mut restored, &catalog);
        assert_eq!(plan.display_tree(), restored.display_tree());
        let (out, prof) = crate::engine::execute_node(&restored, &ctx, &mut None).unwrap();
        assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), n);
        let profile = format!("{prof:?}");
        assert!(
            profile.contains("build scan filtered=true")
                && profile.contains("RuntimeFilterExec ([text, ts])"),
            "{profile}"
        );
    }
    // Left outer joins stay on ordinary right-side build so high-coverage
    // preserved tables are not materialized and replayed.
    let mut left_plan = join(JoinType::Left);
    crate::planner::build_side::prepare(&mut left_plan, &catalog);
    assert!(matches!(
        left_plan,
        PhysicalPlan::HashJoin {
            build_side: crate::planner::BuildSide::Right,
            ..
        }
    ));
    let (out, _) = crate::engine::execute_node(&left_plan, &ctx, &mut None).unwrap();
    assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), 3335);
    let children = vec![join(JoinType::LeftSemi), join(JoinType::LeftAnti)];
    let public = Schema::new(vec![
        Field::new("time_alias", DataType::TimestampMicros, true),
        Field::new("key_alias", DataType::Utf8, true),
    ]);
    let keep = Vector::new_constant(ScalarValue::TimestampMicros(1), 1).to_flat();
    let rf =
        RuntimeFilter::from_key_vectors("time_alias", &DataType::TimestampMicros, &[keep]).unwrap();
    let (out, prof) = execute_filtered_union(&children, &public, &[rf], &ctx, &mut None).unwrap();
    let rows = out
        .into_batches()
        .unwrap()
        .into_iter()
        .map(|b| b.compact())
        .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)).collect::<Vec<_>>())
        .collect::<Vec<_>>();
    assert_eq!(
        rows,
        [vec![
            ScalarValue::TimestampMicros(1),
            ScalarValue::Utf8("second".into())
        ]]
    );
    assert!(format!("{prof:?}").contains("RuntimeFilterExec ([ts])"));
}

#[test]
fn explicit_host_union_budget_bypasses_ambient_context() {
    let ambient = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(1 << 30))
        .build();
    let _ambient_guard = ambient.enter();

    let explicit = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(8 << 30))
        .build();
    let cfg = ExecutionConfig::for_host(&explicit);
    let catalog = HashMap::new();
    let ctx = ExecutionContext::local(&cfg, &catalog);
    // 8 GiB / 64 = 128 MiB (whereas ambient 1 GiB / 64 clamped would be 32 MiB).
    assert_eq!(union_extra_budget(&ctx), 128 * MIB);
}
