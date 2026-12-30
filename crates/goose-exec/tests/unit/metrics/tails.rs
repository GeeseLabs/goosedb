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

mod critical_path_tests {
    use std::collections::BTreeMap;

    use goose_exec::metrics::tails::Attempt;
    use goose_exec::metrics::tails::TaskTails;

    fn attempt(t: &mut TaskTails, id: u64, start: u64, end: u64, spill: u64) {
        let stage = t.stages.entry(id).or_default();
        stage.is_root = id == 0;
        stage.exchange = (id != 0).then_some(id);
        stage.record(
            Attempt {
                id: None,
                replay: false,
                shard: 0,
                worker: String::new(),
                start_ns: start,
                end_ns: end,
                input_rows: None,
                success: true,
                parts: [end - start - spill, 0, 0, spill, 0, 0],
                rest_breakdown: Default::default(),
                first_frame_ns: None,
                skew: None,
            },
            false,
        );
    }

    #[test]
    fn fork_join_reselects_the_latest_parent_and_preserves_dispatch_gaps() {
        let mut t = TaskTails {
            dependencies: BTreeMap::from([
                (1, vec![]),
                (2, vec![1]),
                (3, vec![1]),
                (4, vec![2, 3]),
            ]),
            ..Default::default()
        };
        attempt(&mut t, 1, 10, 20, 0);
        attempt(&mut t, 2, 20, 120, 80);
        attempt(&mut t, 3, 25, 116, 0);
        attempt(&mut t, 4, 130, 160, 5);
        attempt(&mut t, 0, 162, 170, 0);
        let p = t.critical_path().unwrap();
        assert_eq!(p.path, [1, 2, 4, 0]);
        assert_eq!(p.span_ns, 160);
        assert_eq!(p.groups[&2].half_span_savings_ns, 4);
        assert_eq!(p.groups[&3].half_span_savings_ns, 0);
        assert_eq!(p.savings_ns["spill_io"], 9);
        assert_eq!(p.savings_ns["dispatch_gaps"], 12);
        assert_eq!(p.savings_ns["balanced_fragments"], 0);
    }

    #[test]
    fn latest_finish_can_be_outside_the_slowest_sample() {
        let mut t = TaskTails::default();
        for _ in 0..63 {
            attempt(&mut t, 0, 0, 100, 99);
        }
        attempt(&mut t, 0, 51, 101, 7);
        let p = t.critical_path().unwrap();
        assert_eq!(p.span_ns, 101);
        assert_eq!(p.savings_ns["spill_io"], 7);
        assert_eq!(p.savings_ns["balanced_fragments"], 0);
        assert_eq!(t.stages[&0].slowest.len(), 5);
    }

    #[test]
    fn live_pair_counts_overlap_once_and_keeps_both_sets_of_replies() {
        let mut t = TaskTails::default();
        t.dependencies.insert(1, vec![]);
        t.dependencies.insert(2, vec![1]);
        t.pipelines.insert(2, 0);
        attempt(&mut t, 1, 10, 30, 0);
        attempt(&mut t, 2, 40, 140, 60);
        attempt(&mut t, 2, 40, 60, 0);
        attempt(&mut t, 0, 36, 118, 0);
        let p = t.critical_path().unwrap();
        assert_eq!(p.path, [1, 0]);
        assert_eq!(p.groups[&0].stages, [0, 2]);
        assert_eq!(p.groups[&0].gap_ns, 6);
        assert_eq!(p.span_ns, 130);
        assert_eq!(p.savings_ns["spill_io"], 22);
        assert_eq!(p.savings_ns["balanced_fragments"], 22);
        assert!(p.savings_ns.values().all(|&n| n <= p.span_ns));
    }

    #[test]
    fn missing_streaming_partners_and_self_dependencies_are_unavailable() {
        let mut t = TaskTails::default();
        attempt(&mut t, 0, 10, 20, 0);
        t.pipelines.insert(1, 0);
        assert!(t.critical_path().is_err());
        attempt(&mut t, 1, 0, 15, 0);
        t.dependencies.insert(1, vec![1]);
        assert!(t.critical_path().is_err());
        t.dependencies.insert(1, vec![]);
        assert!(t.critical_path().is_ok());
        t.pipelines.insert(1, 2);
        assert!(t.critical_path().is_err());
    }

    #[test]
    fn suppress_incomplete_ambiguous_and_retried_schedules() {
        let mut t = TaskTails::default();
        attempt(&mut t, 1, 0, 20, 0);
        attempt(&mut t, 0, 15, 25, 0);
        assert!(t.critical_path().is_err());
        t.dependencies.insert(1, vec![]);
        assert!(t.critical_path().is_err());
        t.pipelines.insert(1, 0);
        assert!(t.critical_path().is_ok());
        t.truncated = true;
        assert!(t.critical_path().is_err());
        t.truncated = false;
        t.stages.get_mut(&1).unwrap().replays = 1;
        assert!(t.critical_path().is_err());
    }
}

mod tails_tests {
    use goose_exec::test_utils::ext::DistributionTestExt;
    use goose_exec::test_utils::metrics::tails::*;

    #[test]
    fn bounded_quantiles_cover_the_order_statistic() {
        let mut d = Distribution::default();
        for n in 0..32 {
            d.add(n);
        }
        assert_eq!(d.quantile(50), Some(15));
        assert_eq!(d.quantile(90), Some(28));
        assert!(!d.approximate());
        let mut exact = (0..32).collect::<Vec<_>>();
        for power in 0..64 {
            for x in [1u64 << power, (1u64 << power) - 1, u64::MAX >> power] {
                d.add(x);
                exact.push(x);
            }
        }
        exact.sort_unstable();
        assert!(d.approximate());
        for p in 1..=100 {
            let actual = exact[(exact.len() * p).div_ceil(100) - 1];
            let upper = d.quantile(p as u64).unwrap();
            assert!(upper >= actual && u128::from(upper) * 8 <= u128::from(actual) * 9);
        }
    }
    #[test]
    fn replay_failures_and_empty_buckets_survive_detail_limits() {
        let mut stage = TaskStage::default();
        for i in 0..100 {
            let success = i % 2 == 0;
            let (parts, rest_breakdown) = partition(i, None);
            stage.record(
                Attempt {
                    id: Some(i),
                    shard: 0,
                    worker: "w".into(),
                    start_ns: 25,
                    end_ns: 25 + i,
                    success,
                    replay: i > 0,
                    input_rows: success.then_some(i),
                    parts,
                    rest_breakdown,
                    first_frame_ns: None,
                    skew: None,
                },
                true,
            );
        }
        assert_eq!(stage.inputs.n, 50);
        assert_eq!(
            (stage.elapsed.n, stage.replays, stage.failures),
            (100, 99, 50)
        );
        assert!(stage.detail_limited && stage.detail.len() == DETAIL);
        assert_eq!(
            stage.slowest.iter().map(Attempt::wall).collect::<Vec<_>>(),
            vec![99, 98, 97, 96, 95]
        );
        assert!(stage.long_tail());
        assert_eq!(
            partition(
                10,
                Some(goose_ir::task_path::Sample {
                    phases: [2, 1, 3, 0],
                    driver_tail_ns: 3,
                    worker_wall_ns: 10,
                    ..Default::default()
                })
            )
            .0,
            [2, 1, 3, 0, 1, 3]
        );
        assert_eq!(
            partition(
                10,
                Some(goose_ir::task_path::Sample {
                    phases: [u64::MAX, 1, 0, 0],
                    ..Default::default()
                })
            )
            .0,
            [0, 0, 0, 0, 10, 0]
        );
        let buckets = BucketSummary::new(&[0, 0, 0, 9, 0, 0, 0, 0], &[0, 0, 0, 90, 0, 0, 0, 0]);
        assert_eq!(buckets.rows.max_mean(), Some(8.0));
        assert_eq!(buckets.bytes.quantile(50), Some(0));
        assert_eq!(buckets.largest_bytes.len(), KEEP);
        assert_eq!(buckets.largest_bytes[0], (3, 9, 90));
    }

    #[test]
    fn rest_breakdown_always_sums_to_rest_phase() {
        // Normal observed sample with RPC overhead + worker breakdown + small residual.
        let (parts, bd) = partition(
            100,
            Some(goose_ir::task_path::Sample {
                phases: [20, 5, 0, 0],
                driver_tail_ns: 5,
                skew: None,
                worker_wall_ns: 90,
                breakdown: goose_ir::task_path::RestBreakdown {
                    rpc_overhead_ns: 0,
                    stage_setup_ns: 8,
                    scan_io_ns: 12,
                    pool_queue_wait_ns: 25,
                    os_off_cpu_ns: 10,
                    exchange_finish_ns: 3,
                    residual_ns: 0,
                },
                first_frame_ns: Some(4),
            }),
        );
        assert_eq!(parts, [20, 5, 0, 0, 70, 5]);
        assert_eq!(bd.rpc_overhead_ns, 10);
        assert_eq!(bd.residual_ns, 2);
        assert_eq!(bd.as_array().into_iter().sum::<u64>(), parts[4]);

        // Unobserved sample leaves 100% of wall in residual_ns, never fake rpc_overhead_ns.
        let (parts_none, bd_none) = partition(50, None);
        assert_eq!(parts_none[4], 50);
        assert_eq!(bd_none.rpc_overhead_ns, 0);
        assert_eq!(bd_none.residual_ns, 50);
        assert_eq!(bd_none.as_array().into_iter().sum::<u64>(), parts_none[4]);
    }
}
