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

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::stats::CardinalityEstimate;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_optimizer::test_utils::join_reorder::Context;
use goose_optimizer::test_utils::join_reorder::EquiEdge;
use goose_optimizer::test_utils::join_reorder::JoinReorder;
use goose_optimizer::test_utils::join_reorder::JoinReorderTestExt;
use goose_optimizer::test_utils::join_reorder::JoinTree;
use goose_optimizer::test_utils::join_reorder::estimated_leaf_layout;
use goose_optimizer::test_utils::join_reorder::partitioned::*;
use goose_optimizer::test_utils::join_reorder::subset_estimates;

#[test]
fn an_inner_join_delivers_hash_keys_from_both_sides() {
    let network = JoinReorder {
        workers: 3,
        broadcast_threshold: 0,
    };
    let (ab, first_cost) = estimated_delivery(
        HashLayout::ANY,
        HashLayout::ANY,
        &[(1, 2)],
        800,
        600,
        network,
    );
    assert_eq!((ab, first_cost), (HashLayout::single(3), 1400));
    // Join the third input on B's key after repartitioning the first pair on A = B.
    assert_eq!(
        estimated_delivery(ab, HashLayout::ANY, &[(2, 4)], 1000, 700, network),
        (HashLayout::single(7), 700)
    );
    // A different key on B still needs to repartition both inputs.
    assert_eq!(
        estimated_delivery(ab, HashLayout::ANY, &[(8, 4)], 1000, 700, network),
        (HashLayout::single(12), 1700)
    );
}

#[test]
fn additional_witness_can_save_a_later_repartition_under_the_same_cost_model() {
    let scans = [
        ("f", vec!["x", "y"]),
        ("a", vec!["a"]),
        ("b", vec!["b"]),
        ("c", vec!["c"]),
    ];
    let leaves: Vec<_> = scans
        .into_iter()
        .map(|(name, cols)| {
            LogicalPlan::TableScan(TableScanSpec::new(
                name,
                Schema::new(
                    cols.into_iter()
                        .map(|column| Field::new(column, DataType::Int64, true))
                        .collect(),
                ),
            ))
        })
        .collect();
    let edges: Vec<_> = [(1, "x", "a"), (2, "y", "b"), (3, "x", "c")]
        .into_iter()
        .map(|(i, l, r)| EquiEdge {
            left_leaf: 0,
            right_leaf: i,
            left_expr: col(l),
            right_expr: col(r),
        })
        .collect();
    let ests: Vec<_> = [4., 4., 4., 10.]
        .into_iter()
        .map(|n| CardinalityEstimate {
            est_rows: n,
            base_rows: n,
        })
        .collect();
    let (neighbors, rows) = subset_estimates(&ests, &edges);
    let network = JoinReorder {
        workers: 3,
        broadcast_threshold: 0,
    };
    let layout = Layout::new(&leaves, &edges, &rows, network).unwrap();
    let one = search::<1>(&neighbors, &rows, None, Some(&layout))
        .unwrap()
        .1;
    let multi = search::<4>(&neighbors, &rows, None, Some(&layout))
        .unwrap()
        .1;
    assert!(multi < one);
    assert!(multi.is_finite() && multi > 0.);
    assert_eq!(
        search::<4>(&neighbors, &rows, None, Some(&layout))
            .unwrap()
            .1,
        multi
    );
}

struct MapStats {
    tables: HashMap<String, u64>,
    ndv: HashMap<(String, String), u64>,
}

type TableStatSpec<'a> = (&'a str, u64, &'a [(&'a str, u64)]);

impl MapStats {
    fn new(specs: &[TableStatSpec<'_>]) -> Self {
        let mut tables = HashMap::new();
        let mut ndv = HashMap::new();
        for &(name, rows, cols) in specs {
            tables.insert(name.to_owned(), rows);
            for &(c, d) in cols {
                ndv.insert((name.to_owned(), c.to_owned()), d);
            }
        }
        Self { tables, ndv }
    }
}

impl StatisticsProvider for MapStats {
    fn table_stats(&self, table_name: &str) -> Option<goose_ir::TableStatistics> {
        self.tables
            .get(table_name)
            .map(|&rows| goose_ir::TableStatistics {
                num_rows: Some(Estimate::Point {
                    value: rows,
                    source: Provenance::Unspecified,
                }),
                total_byte_size: None,
            })
    }

    fn column_distinct_count(&self, table: &str, column: &str) -> Option<u64> {
        self.ndv
            .get(&(table.to_owned(), column.to_owned()))
            .copied()
    }
}

fn scan_plan(name: &str, cols: &[(&str, DataType)]) -> LogicalPlan {
    LogicalPlan::TableScan(TableScanSpec::new(
        name,
        Schema::new(
            cols.iter()
                .map(|(c, dt)| Field::new(*c, dt.clone(), true).with_id(goose_ir::next_column_id()))
                .collect(),
        ),
    ))
}

fn inner_join(left: LogicalPlan, right: LogicalPlan, lk: &str, rk: &str) -> LogicalPlan {
    let schema = left.schema().merge(&right.schema());
    goose_ir::test_support::bind_test_plan(LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col(lk).eq(col(rk))),
        schema,
    })
}

fn collect_scan_names(plan: &LogicalPlan, out: &mut Vec<String>) {
    match plan {
        LogicalPlan::TableScan(s) => out.push(s.table_name.clone()),
        other => {
            for child in other.children() {
                collect_scan_names(child, out);
            }
        }
    }
}

fn collect_tree_leaves(tree: &JoinTree, out: &mut Vec<usize>) {
    match tree {
        JoinTree::Leaf(i) => out.push(*i),
        JoinTree::Join(l, r) => {
            collect_tree_leaves(l, out);
            collect_tree_leaves(r, out);
        }
    }
}

#[test]
fn estimated_delivery_matches_broadcast_and_repartition_cost_contract() {
    for workers in [2usize, 4, 16, 64] {
        let threshold = 4_096u64;
        let network = JoinReorder {
            workers,
            broadcast_threshold: threshold,
        };

        // Small right input below broadcast threshold: preserves left hash alignment.
        let left_hash = HashLayout::single(0b0001);
        let lk: HashKeys = 0b0010;
        let rk: HashKeys = 0b0100;
        let left_bytes = 1_000_000u64;
        let right_bytes = 512u64;
        let repart_cost = goose_ir::stats::repartition_exchange_cost(
            left_bytes + right_bytes,
            threshold,
            workers,
        );
        let expected_bcast = goose_ir::stats::broadcast_exchange_cost(
            right_bytes,
            left_bytes,
            Some(repart_cost),
            threshold,
            workers,
        );
        let (delivered, cost) = estimated_delivery(
            left_hash,
            HashLayout::ANY,
            &[(lk, rk)],
            left_bytes,
            right_bytes,
            network,
        );
        if let Some(b) = expected_bcast.filter(|&b| b <= repart_cost) {
            assert_eq!(
                delivered, left_hash,
                "workers={workers} small right broadcast must preserve left layout"
            );
            assert_eq!(
                cost, b,
                "workers={workers} broadcast cost must match shared stats contract"
            );
        } else {
            assert_eq!(delivered, HashLayout::single(lk | rk));
            assert_eq!(cost, repart_cost);
        }

        // Both inputs over broadcast threshold: repartition pays only unaligned sides
        // using the exact shared `repartition_exchange_cost` contract.
        let big_l = 500_000u64;
        let big_r = 400_000u64;
        assert_eq!(
            estimated_delivery(
                HashLayout::ANY,
                HashLayout::ANY,
                &[(lk, rk)],
                big_l,
                big_r,
                network,
            ),
            (
                HashLayout::single(lk | rk),
                goose_ir::stats::repartition_exchange_cost(big_l + big_r, threshold, workers),
            )
        );
        assert_eq!(
            estimated_delivery(
                HashLayout::single(lk),
                HashLayout::ANY,
                &[(lk, rk)],
                big_l,
                big_r,
                network,
            ),
            (
                HashLayout::single(lk | rk),
                goose_ir::stats::repartition_exchange_cost(big_r, threshold, workers),
            )
        );
        assert_eq!(
            estimated_delivery(
                HashLayout::single(lk),
                HashLayout::single(rk),
                &[(lk, rk)],
                big_l,
                big_r,
                network,
            ),
            (HashLayout::single(lk | rk), 0)
        );

        // Small left input below threshold with aligned right preserves right hash layout.
        let right_hash = HashLayout::single(0b1000);
        let small_l = 256u64;
        let big_probe = 2_000_000u64;
        let repart_lr =
            goose_ir::stats::repartition_exchange_cost(small_l + big_probe, threshold, workers);
        let left_bcast = goose_ir::stats::broadcast_exchange_cost(
            small_l,
            big_probe,
            Some(repart_lr),
            threshold,
            workers,
        );
        let (del_l, cost_l) = estimated_delivery(
            HashLayout::ANY,
            right_hash,
            &[(lk, rk)],
            small_l,
            big_probe,
            network,
        );
        if let Some(b) = left_bcast.filter(|&b| b <= repart_lr) {
            assert_eq!(del_l, right_hash);
            assert_eq!(cost_l, b);
        }
    }
}

#[test]
fn layout_rejects_type_coerced_keys_and_disjoint_key_graphs() {
    let network = JoinReorder {
        workers: 4,
        broadcast_threshold: 0,
    };
    // Disjoint key slots across 3 tables: no column slot reused -> returns None.
    let disjoint_leaves = vec![
        scan_plan("a", &[("k1", DataType::Int64)]),
        scan_plan("b", &[("k1", DataType::Int64), ("k2", DataType::Int64)]),
        scan_plan("c", &[("k2", DataType::Int64)]),
    ];
    let disjoint_edges = vec![
        EquiEdge {
            left_leaf: 0,
            right_leaf: 1,
            left_expr: col("k1"),
            right_expr: col("k1"),
        },
        EquiEdge {
            left_leaf: 1,
            right_leaf: 2,
            left_expr: col("k2"),
            right_expr: col("k2"),
        },
    ];
    let ests: Vec<_> = [100., 100., 100.]
        .into_iter()
        .map(|n| CardinalityEstimate {
            est_rows: n,
            base_rows: n,
        })
        .collect();
    let (_, rows) = subset_estimates(&ests, &disjoint_edges);
    assert!(Layout::new(&disjoint_leaves, &disjoint_edges, &rows, network).is_none());

    // Type-coerced equi-edge (Int64 vs Float64 / Int32): cannot assume source hash survives
    // cast.
    let coerced_leaves = vec![
        scan_plan("f", &[("k", DataType::Int64)]),
        scan_plan("d1", &[("k1", DataType::Float64)]),
        scan_plan("d2", &[("k2", DataType::Int64)]),
    ];
    let coerced_edges = vec![
        EquiEdge {
            left_leaf: 0,
            right_leaf: 1,
            left_expr: col("k"),
            right_expr: col("k1"),
        },
        EquiEdge {
            left_leaf: 0,
            right_leaf: 2,
            left_expr: col("k"),
            right_expr: col("k2"),
        },
    ];
    let (_, coerced_rows) = subset_estimates(&ests, &coerced_edges);
    assert!(Layout::new(&coerced_leaves, &coerced_edges, &coerced_rows, network).is_none());
}

#[test]
fn composite_crossing_edges_and_multi_witness_frontier_are_monotone_and_deterministic() {
    // Two leaves connected by two parallel equi-edges (composite key) plus a third leaf
    // sharing one of the keys. Multi-witness search must be deterministic and never worse
    // than single-witness search.
    let leaves = vec![
        scan_plan("f", &[("k1", DataType::Int64), ("k2", DataType::Int64)]),
        scan_plan("d1", &[("a1", DataType::Int64), ("a2", DataType::Int64)]),
        scan_plan("d2", &[("b1", DataType::Int64)]),
        scan_plan("d3", &[("c2", DataType::Int64)]),
    ];
    let edges = vec![
        EquiEdge {
            left_leaf: 0,
            right_leaf: 1,
            left_expr: col("k1"),
            right_expr: col("a1"),
        },
        EquiEdge {
            left_leaf: 0,
            right_leaf: 1,
            left_expr: col("k2"),
            right_expr: col("a2"),
        },
        EquiEdge {
            left_leaf: 0,
            right_leaf: 2,
            left_expr: col("k1"),
            right_expr: col("b1"),
        },
        EquiEdge {
            left_leaf: 0,
            right_leaf: 3,
            left_expr: col("k2"),
            right_expr: col("c2"),
        },
    ];
    let ests: Vec<_> = [1_000., 500., 800., 600.]
        .into_iter()
        .map(|n| CardinalityEstimate {
            est_rows: n,
            base_rows: n,
        })
        .collect();
    let (neighbors, rows) = subset_estimates(&ests, &edges);
    for threshold in [0u64, 4_096, 65_536] {
        let network = JoinReorder {
            workers: 4,
            broadcast_threshold: threshold,
        };
        let layout = Layout::new(&leaves, &edges, &rows, network).unwrap();
        let (t1, c1) = search::<1>(&neighbors, &rows, None, Some(&layout)).unwrap();
        let (t4, c4) = search::<4>(&neighbors, &rows, None, Some(&layout)).unwrap();
        let (t4_again, c4_again) = search::<4>(&neighbors, &rows, None, Some(&layout)).unwrap();
        assert!(c4 <= c1 + 1e-6, "threshold={threshold}: c4={c4} > c1={c1}");
        assert_eq!(c4, c4_again);
        assert_eq!(t4.to_string(), t4_again.to_string());
        let mut l1 = Vec::new();
        let mut l4 = Vec::new();
        collect_tree_leaves(&t1, &mut l1);
        collect_tree_leaves(&t4, &mut l4);
        l1.sort_unstable();
        l4.sort_unstable();
        assert_eq!(l1, vec![0, 1, 2, 3]);
        assert_eq!(l4, vec![0, 1, 2, 3]);
    }
}

#[test]
fn eight_table_star_graph_partitioned_search_and_join_reorder_consistency() {
    // 8-table star: central fact table + 7 dimension tables (mix of small broadcastable dims
    // and large non-broadcastable dims sharing fact keys k_a and k_b).
    let leaves = vec![
        scan_plan(
            "fact",
            &[
                ("fk_a", DataType::Int64),
                ("fk_b", DataType::Int64),
                ("fk_c", DataType::Int64),
                ("metric", DataType::Int64),
            ],
        ),
        scan_plan("d1", &[("d1_k", DataType::Int64)]),
        scan_plan("d2", &[("d2_k", DataType::Int64)]),
        scan_plan("d3", &[("d3_k", DataType::Int64)]),
        scan_plan("d4", &[("d4_k", DataType::Int64)]),
        scan_plan("d5", &[("d5_k", DataType::Int64)]),
        scan_plan("d6", &[("d6_k", DataType::Int64)]),
        scan_plan("d7", &[("d7_k", DataType::Int64)]),
    ];
    let edge_specs = [
        (1, "fk_a", "d1_k"),
        (2, "fk_a", "d2_k"),
        (3, "fk_b", "d3_k"),
        (4, "fk_b", "d4_k"),
        (5, "fk_c", "d5_k"),
        (6, "fk_c", "d6_k"),
        (7, "fk_a", "d7_k"),
    ];
    let edges: Vec<_> = edge_specs
        .iter()
        .map(|&(i, lk, rk)| EquiEdge {
            left_leaf: 0,
            right_leaf: i,
            left_expr: col(lk),
            right_expr: col(rk),
        })
        .collect();
    let ests: Vec<_> = [50_000., 50., 20_000., 100., 15_000., 200., 8_000., 12_000.]
        .into_iter()
        .map(|n| CardinalityEstimate {
            est_rows: n,
            base_rows: n,
        })
        .collect();
    let (neighbors, rows) = subset_estimates(&ests, &edges);
    let network = JoinReorder {
        workers: 16,
        broadcast_threshold: 16_384,
    };
    let layout = Layout::new(&leaves, &edges, &rows, network).unwrap();
    let (tree1, cost1) = search::<1>(&neighbors, &rows, None, Some(&layout)).unwrap();
    let (tree4, cost4) = search::<4>(&neighbors, &rows, None, Some(&layout)).unwrap();
    assert!(cost4 <= cost1 + 1e-6);
    let mut leaves1 = Vec::new();
    let mut leaves4 = Vec::new();
    collect_tree_leaves(&tree1, &mut leaves1);
    collect_tree_leaves(&tree4, &mut leaves4);
    leaves1.sort_unstable();
    leaves4.sort_unstable();
    assert_eq!(leaves1, (0..8).collect::<Vec<_>>());
    assert_eq!(leaves4, (0..8).collect::<Vec<_>>());

    // End-to-end JoinReorder rule on the same 8-table star logical plan.
    let mut plan = leaves[0].clone();
    for &(i, lk, rk) in &edge_specs {
        plan = inner_join(plan, leaves[i].clone(), lk, rk);
    }
    let orig_schema = plan.schema();
    let stats = MapStats::new(&[
        (
            "fact",
            50_000,
            &[("fk_a", 5_000), ("fk_b", 4_000), ("fk_c", 2_000)],
        ),
        ("d1", 50, &[("d1_k", 50)]),
        ("d2", 20_000, &[("d2_k", 20_000)]),
        ("d3", 100, &[("d3_k", 100)]),
        ("d4", 15_000, &[("d4_k", 15_000)]),
        ("d5", 200, &[("d5_k", 200)]),
        ("d6", 8_000, &[("d6_k", 8_000)]),
        ("d7", 12_000, &[("d7_k", 12_000)]),
    ]);
    let (reordered_a, _) = network.search(plan.clone(), Some(&stats), None).unwrap();
    let (reordered_b, _) = network.search(plan, Some(&stats), None).unwrap();
    assert_eq!(reordered_a.schema(), orig_schema);
    assert_eq!(reordered_a, reordered_b);
    let mut seen = Vec::new();
    collect_scan_names(&reordered_a, &mut seen);
    seen.sort();
    assert_eq!(seen, vec!["d1", "d2", "d3", "d4", "d5", "d6", "d7", "fact"]);
}

#[test]
fn ten_and_twelve_table_snowflake_graphs_preserve_all_leaves_and_schema() {
    for total_tables in [10usize, 12] {
        // Snowflake topology:
        //   fact (0) -> dim_a (1) -> sub_a1 (6), sub_a2 (7)
        //            -> dim_b (2) -> sub_b1 (8), sub_b2 (9)
        //            -> dim_c (3) [-> sub_c1 (10)]
        //            -> dim_d (4) [-> sub_d1 (11)]
        //            -> dim_e (5)
        let mut leaves = vec![scan_plan(
            "fact",
            &[
                ("fk1", DataType::Int64),
                ("fk2", DataType::Int64),
                ("fk3", DataType::Int64),
                ("fk4", DataType::Int64),
                ("fk5", DataType::Int64),
            ],
        )];
        let mut tables_map = HashMap::new();
        let mut ndv_map = HashMap::new();
        tables_map.insert("fact".to_owned(), 1_000_000u64);
        for (c, d) in [
            ("fk1", 100_000u64),
            ("fk2", 50_000),
            ("fk3", 10_000),
            ("fk4", 1_000),
            ("fk5", 500),
        ] {
            ndv_map.insert(("fact".to_owned(), c.to_owned()), d);
        }
        // First-tier dims 1..=5
        for i in 1..=5usize {
            let name = format!("dim{i}");
            let pk = format!("d{i}_pk");
            let fk = format!("d{i}_sub");
            leaves.push(scan_plan(
                &name,
                &[(&pk, DataType::Int64), (&fk, DataType::Int64)],
            ));
            let rows = 100_000u64 / (i as u64 * i as u64);
            tables_map.insert(name.clone(), rows);
            ndv_map.insert((name.clone(), pk), rows);
            ndv_map.insert((name, fk), rows / 10 + 1);
        }
        // Second-tier snowflake dims 6..total_tables
        let mut plan = leaves[0].clone();
        for (i, leaf) in leaves.iter().enumerate().skip(1) {
            plan = inner_join(plan, leaf.clone(), &format!("fk{i}"), &format!("d{i}_pk"));
        }
        let parent_map = [1usize, 1, 2, 2, 3, 4];
        for idx in 6..total_tables {
            let parent = parent_map[idx - 6];
            let name = format!("sub{idx}");
            let pk = format!("s{idx}_pk");
            let sub = scan_plan(&name, &[(&pk, DataType::Int64)]);
            let rows = 200u64 * (idx as u64);
            tables_map.insert(name.clone(), rows);
            ndv_map.insert((name, pk.clone()), rows);
            plan = inner_join(plan, sub, &format!("d{parent}_sub"), &pk);
        }

        let stats = MapStats {
            tables: tables_map,
            ndv: ndv_map,
        };

        let orig_schema = plan.schema();
        let rule = JoinReorder {
            workers: 16,
            broadcast_threshold: 65_536,
        };
        let (reordered, _) = rule.search(plan.clone(), Some(&stats), None).unwrap();
        assert_eq!(reordered.schema(), orig_schema);
        let mut orig_scans = Vec::new();
        let mut new_scans = Vec::new();
        collect_scan_names(&plan, &mut orig_scans);
        collect_scan_names(&reordered, &mut new_scans);
        orig_scans.sort();
        new_scans.sort();
        assert_eq!(new_scans.len(), total_tables);
        assert_eq!(new_scans, orig_scans);
    }

    // Also verify partitioned::search::<4> directly on a 9-table star/snowflake graph (512
    // subsets).
    let leaves9: Vec<_> = (0..9usize)
        .map(|i| {
            if i == 0 {
                scan_plan("f", &[("k0", DataType::Int64), ("k1", DataType::Int64)])
            } else {
                scan_plan(&format!("t{i}"), &[(&format!("c{i}"), DataType::Int64)])
            }
        })
        .collect();
    let edges9: Vec<_> = (1..9usize)
        .map(|i| EquiEdge {
            left_leaf: 0,
            right_leaf: i,
            left_expr: col(if i % 2 == 0 { "k0" } else { "k1" }),
            right_expr: col(format!("c{i}")),
        })
        .collect();
    let ests9: Vec<_> = [
        100_000., 50., 80., 1_000., 2_000., 5_000., 10_000., 20_000., 40_000.,
    ]
    .into_iter()
    .map(|n| CardinalityEstimate {
        est_rows: n,
        base_rows: n,
    })
    .collect();
    let (neighbors9, rows9) = subset_estimates(&ests9, &edges9);
    let network = JoinReorder {
        workers: 16,
        broadcast_threshold: 8_192,
    };
    let layout9 = Layout::new(&leaves9, &edges9, &rows9, network).unwrap();
    let (_, cost1) = search::<1>(&neighbors9, &rows9, None, Some(&layout9)).unwrap();
    let (tree4, cost4) = search::<4>(&neighbors9, &rows9, None, Some(&layout9)).unwrap();
    assert!(cost4 <= cost1 + 1e-6);
    let mut seen9 = Vec::new();
    collect_tree_leaves(&tree4, &mut seen9);
    seen9.sort_unstable();
    assert_eq!(seen9, (0..9).collect::<Vec<_>>());
}

#[test]
fn mixed_left_semi_anti_joins_preserve_boundaries_and_schema_in_join_reorder() {
    let f = scan_plan(
        "fact",
        &[
            ("k1", DataType::Int64),
            ("k2", DataType::Int64),
            ("k3", DataType::Int64),
        ],
    );
    let d1 = scan_plan("d1", &[("d1_k", DataType::Int64)]);
    let d2 = scan_plan("d2", &[("d2_k", DataType::Int64)]);
    let d3 = scan_plan("d3", &[("d3_k", DataType::Int64)]);
    let opt = scan_plan("opt_dim", &[("opt_k", DataType::Int64)]);
    let semi = scan_plan("semi_dim", &[("semi_k", DataType::Int64)]);
    let anti = scan_plan("anti_dim", &[("anti_k", DataType::Int64)]);
    let top = scan_plan("top_dim", &[("top_k", DataType::Int64)]);

    let inner_core = inner_join(
        inner_join(inner_join(f, d1, "k1", "d1_k"), d2, "k2", "d2_k"),
        d3,
        "k1",
        "d3_k",
    );
    let with_left_schema = inner_core.schema().merge(&opt.schema());
    let with_left = LogicalPlan::Join {
        left: Box::new(inner_core),
        right: Box::new(opt),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        condition: Some(col("k3").eq(col("opt_k"))),
        schema: with_left_schema.clone(),
    };
    let with_semi = LogicalPlan::Join {
        left: Box::new(with_left),
        right: Box::new(semi),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
        condition: Some(col("k1").eq(col("semi_k"))),
        schema: with_left_schema.clone(),
    };
    let with_anti = LogicalPlan::Join {
        left: Box::new(with_semi),
        right: Box::new(anti),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftAnti),
        condition: Some(col("k2").eq(col("anti_k"))),
        schema: with_left_schema,
    };
    let full_plan = inner_join(with_anti, top, "k3", "top_k");
    let expected_schema = full_plan.schema();

    let stats = MapStats::new(&[
        (
            "fact",
            50_000,
            &[("k1", 5_000), ("k2", 4_000), ("k3", 2_000)],
        ),
        ("d1", 500, &[("d1_k", 500)]),
        ("d2", 20_000, &[("d2_k", 20_000)]),
        ("d3", 10_000, &[("d3_k", 10_000)]),
        ("opt_dim", 1_000, &[("opt_k", 1_000)]),
        ("semi_dim", 300, &[("semi_k", 300)]),
        ("anti_dim", 200, &[("anti_k", 200)]),
        ("top_dim", 800, &[("top_k", 800)]),
    ]);
    let rule = JoinReorder {
        workers: 4,
        broadcast_threshold: 8_192,
    };
    let (reordered, _) = rule.search(full_plan.clone(), Some(&stats), None).unwrap();
    assert_eq!(reordered.schema(), expected_schema);
    let mut orig_scans = Vec::new();
    let mut new_scans = Vec::new();
    collect_scan_names(&full_plan, &mut orig_scans);
    collect_scan_names(&reordered, &mut new_scans);
    orig_scans.sort();
    new_scans.sort();
    assert_eq!(new_scans, orig_scans);
}

#[test]
fn composite_key_alignment_matches_physical_distribution_semantics() {
    let a: HashKeys = 1 << 0;
    let b: HashKeys = 1 << 1;
    let x: HashKeys = 1 << 2;
    let y: HashKeys = 1 << 3;
    let network = JoinReorder {
        workers: 4,
        broadcast_threshold: 4_096,
    };
    let big_l = 500_000u64;
    let big_r = 300_000u64;
    let repart_both = goose_ir::stats::repartition_exchange_cost(
        big_l + big_r,
        network.broadcast_threshold,
        network.workers,
    );
    let repart_r = goose_ir::stats::repartition_exchange_cost(
        big_r,
        network.broadcast_threshold,
        network.workers,
    );
    let repart_l = goose_ir::stats::repartition_exchange_cost(
        big_l,
        network.broadcast_threshold,
        network.workers,
    );

    // 1. Composite Hash([a, b]) does NOT satisfy single-key join a = x: both sides repartition.
    assert_eq!(
        estimated_delivery(
            HashLayout::from_classes(&[a, b]),
            HashLayout::ANY,
            &[(a, x)],
            big_l,
            big_r,
            network,
        ),
        (HashLayout::single(a | x), repart_both)
    );

    // 2. Single-key Hash([a]) DOES satisfy composite join (a = x, b = y) by subset alignment: only
    //    right repartitions on x, delivering Hash([a | x]).
    assert_eq!(
        estimated_delivery(
            HashLayout::single(a),
            HashLayout::ANY,
            &[(a, x), (b, y)],
            big_l,
            big_r,
            network,
        ),
        (HashLayout::single(a | x), repart_r)
    );

    // 3. Matching composite order Hash([a, b]) vs Hash([x, y]) is co-located at zero cost.
    assert_eq!(
        estimated_delivery(
            HashLayout::from_classes(&[a, b]),
            HashLayout::from_classes(&[x, y]),
            &[(a, x), (b, y)],
            big_l,
            big_r,
            network,
        ),
        (HashLayout::from_classes(&[a | x, b | y]), 0)
    );

    // 4. Reversed composite order Hash([a, b]) vs Hash([y, x]) is NOT co-located: retains the
    //    larger side and repartitions the smaller side to match its key order.
    assert_eq!(
        estimated_delivery(
            HashLayout::from_classes(&[a, b]),
            HashLayout::from_classes(&[y, x]),
            &[(a, x), (b, y)],
            big_l,
            big_r,
            network,
        ),
        (HashLayout::from_classes(&[a | x, b | y]), repart_r)
    );
    assert_eq!(
        estimated_delivery(
            HashLayout::from_classes(&[a, b]),
            HashLayout::from_classes(&[y, x]),
            &[(a, x), (b, y)],
            big_r,
            big_l,
            network,
        ),
        (HashLayout::from_classes(&[b | y, a | x]), repart_r)
    );
    assert_eq!(
        estimated_delivery(
            HashLayout::from_classes(&[a, b]),
            HashLayout::ANY,
            &[(b, y), (a, x)],
            big_l,
            big_r,
            network,
        ),
        (HashLayout::from_classes(&[a | x, b | y]), repart_r)
    );

    // 5. Right-side subset alignment when left is unpartitioned repartitions only left.
    assert_eq!(
        estimated_delivery(
            HashLayout::ANY,
            HashLayout::single(y),
            &[(a, x), (b, y)],
            big_l,
            big_r,
            network,
        ),
        (HashLayout::single(b | y), repart_l)
    );

    // 6. Projecting out any component of a composite HashLayout invalidates the whole layout.
    let comp = HashLayout::from_classes(&[a | x, b | y]);
    assert_eq!(comp.project(a | b), HashLayout::from_classes(&[a, b]));
    assert_eq!(comp.project(a | x), HashLayout::ANY);

    // 7. Broadcast preserves probe's composite layout and expands matched equalities.
    let small_bcast = 128u64;
    let expected_bcast = goose_ir::stats::broadcast_exchange_cost(
        small_bcast,
        big_l,
        Some(goose_ir::stats::repartition_exchange_cost(
            big_l + small_bcast,
            network.broadcast_threshold,
            network.workers,
        )),
        network.broadcast_threshold,
        network.workers,
    )
    .unwrap();
    assert_eq!(
        estimated_delivery(
            HashLayout::from_classes(&[a, b]),
            HashLayout::ANY,
            &[(a, x)],
            big_l,
            small_bcast,
            network,
        ),
        (HashLayout::from_classes(&[a | x, b]), expected_bcast)
    );
    assert_eq!(
        estimated_delivery(
            HashLayout::ANY,
            HashLayout::from_classes(&[x, y]),
            &[(a, x)],
            small_bcast,
            big_l,
            network,
        ),
        (HashLayout::from_classes(&[a | x, y]), expected_bcast)
    );

    // 8. Unified repartition cost contract: when repart < bcast <= repart_cost, broadcast cost is
    //    strictly bounded by an equivalent non-broadcastable repartition.
    let wide = JoinReorder {
        workers: 16,
        broadcast_threshold: 65_536,
    };
    let wide_repart =
        goose_ir::stats::repartition_exchange_cost(2_000, wide.broadcast_threshold, wide.workers);
    let expected_wide_bcast = goose_ir::stats::broadcast_exchange_cost(
        200,
        1_800,
        Some(wide_repart),
        wide.broadcast_threshold,
        wide.workers,
    )
    .unwrap();
    assert!(expected_wide_bcast > 2_000 && expected_wide_bcast <= wide_repart);
    let (bcast_layout, bcast_cost) = estimated_delivery(
        HashLayout::ANY,
        HashLayout::ANY,
        &[(a, x)],
        1_800,
        200,
        wide,
    );
    assert_eq!(bcast_layout, HashLayout::ANY);
    assert_eq!(bcast_cost, expected_wide_bcast);
    let (repart_layout, repart_only_cost) = estimated_delivery(
        HashLayout::ANY,
        HashLayout::ANY,
        &[(a, x)],
        1_000,
        1_000,
        wide,
    );
    assert_eq!(repart_layout, HashLayout::single(a | x));
    assert_eq!(repart_only_cost, wide_repart);
    assert!(bcast_cost <= repart_only_cost);
}

#[test]
fn composite_three_way_and_subset_joins_exploit_hash_colocation_in_dp() {
    let network = JoinReorder {
        workers: 4,
        broadcast_threshold: 0,
    };

    // Case 1: 3-way composite join A.(k1,k2) = B.(k1,k2) = C.(k1,k2).
    // The second join reuses Hash([k1, k2]) from the first join, saving a full repartition
    // of the intermediate result.
    let leaves_comp = vec![
        scan_plan("a", &[("a1", DataType::Int64), ("a2", DataType::Int64)]),
        scan_plan("b", &[("b1", DataType::Int64), ("b2", DataType::Int64)]),
        scan_plan("c", &[("c1", DataType::Int64), ("c2", DataType::Int64)]),
    ];
    let edges_comp = vec![
        EquiEdge {
            left_leaf: 0,
            right_leaf: 1,
            left_expr: col("a1"),
            right_expr: col("b1"),
        },
        EquiEdge {
            left_leaf: 0,
            right_leaf: 1,
            left_expr: col("a2"),
            right_expr: col("b2"),
        },
        EquiEdge {
            left_leaf: 1,
            right_leaf: 2,
            left_expr: col("b1"),
            right_expr: col("c1"),
        },
        EquiEdge {
            left_leaf: 1,
            right_leaf: 2,
            left_expr: col("b2"),
            right_expr: col("c2"),
        },
    ];
    let ests_comp: Vec<_> = [10_000., 10_000., 10_000.]
        .into_iter()
        .map(|n| CardinalityEstimate {
            est_rows: n,
            base_rows: n,
        })
        .collect();
    let (neighbors_comp, rows_comp) = subset_estimates(&ests_comp, &edges_comp);
    let layout_comp = Layout::new(&leaves_comp, &edges_comp, &rows_comp, network).unwrap();
    let (_, cost_comp) =
        search::<4>(&neighbors_comp, &rows_comp, None, Some(&layout_comp)).unwrap();
    // If the composite join did not deliver Hash([k1, k2]), both joins would repartition
    // both inputs: (bytes[0]+bytes[1]) + (bytes[0|1]+bytes[2]). Reusing Hash([k1, k2])
    // saves the entire intermediate repartition `bytes[0|1]` (or `bytes[1|2]`).
    let unaligned_min_net = goose_optimizer::rules::JoinCostModel::default().exchange_work(
        layout_comp.bytes[0b001]
            + layout_comp.bytes[0b010]
            + layout_comp.bytes[0b011]
            + layout_comp.bytes[0b100],
    );
    let local_only_cost = search::<1>(&neighbors_comp, &rows_comp, Some(&layout_comp.widths), None)
        .unwrap()
        .1;
    assert!(
        cost_comp < local_only_cost + unaligned_min_net,
        "3-way composite join must reuse Hash([k1, k2]): cost={cost_comp}, unaligned_floor={}",
        local_only_cost + unaligned_min_net
    );

    // Case 2: fact.(k1, k2) = d1.(a1, a2) and d1.a1 = d2.b1.
    // Joining (d1 ⋈ d2) first delivers Hash([a1 | b1]), which subset-aligns with the
    // composite join against fact, avoiding repartitioning the (d1 ⋈ d2) intermediate.
    // Joining (fact ⋈ d1) first delivers Hash([k1|a1, k2|a2]), which drops to ANY before
    // single-key join d1.a1 = d2.b1 and forces both sides to repartition.
    let leaves_sub = vec![
        scan_plan("fact", &[("k1", DataType::Int64), ("k2", DataType::Int64)]),
        scan_plan("d1", &[("a1", DataType::Int64), ("a2", DataType::Int64)]),
        scan_plan("d2", &[("b1", DataType::Int64)]),
    ];
    let edges_sub = vec![
        EquiEdge {
            left_leaf: 0,
            right_leaf: 1,
            left_expr: col("k1"),
            right_expr: col("a1"),
        },
        EquiEdge {
            left_leaf: 0,
            right_leaf: 1,
            left_expr: col("k2"),
            right_expr: col("a2"),
        },
        EquiEdge {
            left_leaf: 1,
            right_leaf: 2,
            left_expr: col("a1"),
            right_expr: col("b1"),
        },
    ];
    // Equal-sized leaves make (fact ⋈ d1) and (d1 ⋈ d2) identical on local join_work,
    // so subset hash alignment decisively picks the tree that joins d1 and d2 first.
    let ests_sub: Vec<_> = [10_000., 10_000., 10_000.]
        .into_iter()
        .map(|n| CardinalityEstimate {
            est_rows: n,
            base_rows: n,
        })
        .collect();
    let (neighbors_sub, rows_sub) = subset_estimates(&ests_sub, &edges_sub);
    let layout_sub = Layout::new(&leaves_sub, &edges_sub, &rows_sub, network).unwrap();
    let (tree_sub, _) = search::<4>(&neighbors_sub, &rows_sub, None, Some(&layout_sub)).unwrap();
    let JoinTree::Join(root_l, root_r) = &tree_sub else {
        panic!("expected 3-leaf join tree");
    };
    let is_fact_outside = matches!(root_l.as_ref(), JoinTree::Leaf(0))
        || matches!(root_r.as_ref(), JoinTree::Leaf(0));
    assert!(
        is_fact_outside,
        "subset alignment must join (d1 ⋈ d2) before composite join with fact, got {tree_sub}"
    );
}

#[test]
fn diamond_equality_expands_both_sides_in_estimated_delivery() {
    let a: HashKeys = 1 << 0;
    let b: HashKeys = 1 << 1;
    let x: HashKeys = 1 << 2;
    let network = JoinReorder {
        workers: 4,
        broadcast_threshold: 0,
    };
    // Unaligned repartition on diamond crossing [(a, x), (b, x)]: a = x AND b = x implies
    // a, b, and x all share the same partition equivalence class.
    let (delivered, cost) = estimated_delivery(
        HashLayout::ANY,
        HashLayout::ANY,
        &[(a, x), (b, x)],
        500,
        400,
        network,
    );
    assert_eq!(cost, 900);
    assert_eq!(delivered, HashLayout::from_classes(&[a | b | x, a | b | x]));

    // Left-aligned on `a` also discovers `b` via the shared right key `x`.
    let (aligned_del, aligned_cost) = estimated_delivery(
        HashLayout::single(a),
        HashLayout::ANY,
        &[(a, x), (b, x)],
        500,
        400,
        network,
    );
    assert_eq!(aligned_cost, 400);
    assert_eq!(aligned_del, HashLayout::single(a | b | x));
}

#[test]
fn leaf_hints_and_root_target_drive_left_semi_anti_colocation_in_join_reorder() {
    let fact = scan_plan("fact", &[("k1", DataType::Int64), ("k2", DataType::Int64)]);
    let d1 = scan_plan("d1", &[("d1_k", DataType::Int64)]);
    let d2 = scan_plan("d2", &[("d2_k", DataType::Int64)]);
    let r_left = scan_plan("r_left", &[("rl_k", DataType::Int64)]);
    // Low-NDV right side for LeftAnti so anti-join keeps ~99% of rows (stays above the inner
    // component rather than being pushed down by hypergraph L-Asscom as a 99.99% filter),
    // exercising top-down desired-key propagation directly.
    let r_anti = scan_plan("r_anti", &[("ra_k", DataType::Int64)]);
    let tiny = scan_plan("tiny", &[("t_k", DataType::Int64)]);

    let stats = MapStats::new(&[
        ("fact", 10_000, &[("k1", 10_000), ("k2", 10_000)]),
        ("d1", 10_000, &[("d1_k", 10_000)]),
        ("d2", 10_000, &[("d2_k", 10_000)]),
        ("r_left", 10_000, &[("rl_k", 10_000)]),
        ("r_anti", 10_000, &[("ra_k", 100)]),
        ("tiny", 8, &[("t_k", 8)]),
    ]);
    let rule_no_bcast = JoinReorder {
        workers: 4,
        broadcast_threshold: 0,
    };

    // 1. Top-down root_target from enclosing Left / LeftSemi / LeftAnti join: ((fact ⋈ d1 on k1) ⋈
    //    d2 on k2) feeding LeftAnti(on k1) must reorder the inner component so d1 (k1) joins LAST,
    //    delivering Hash([k1]) to avoid repartitioning the entire inner result before LeftAnti.
    let inner_bad_order = inner_join(
        inner_join(fact.clone(), d1.clone(), "k1", "d1_k"),
        d2.clone(),
        "k2",
        "d2_k",
    );
    for parent_kind in [JoinType::Left, JoinType::LeftSemi, JoinType::LeftAnti] {
        let (rhs, rhs_key) = if parent_kind == JoinType::LeftAnti {
            (r_anti.clone(), "ra_k")
        } else {
            (r_left.clone(), "rl_k")
        };
        let parent_schema = if parent_kind == JoinType::Left {
            inner_bad_order.schema().merge(&rhs.schema())
        } else {
            inner_bad_order.schema()
        };
        let plan = goose_ir::test_support::bind_test_plan(LogicalPlan::Join {
            left: Box::new(inner_bad_order.clone()),
            right: Box::new(rhs),
            kind: goose_ir::JoinKind::Regular(parent_kind),
            condition: Some(col("k1").eq(col(rhs_key))),
            schema: parent_schema,
        });
        let (reordered, _) = rule_no_bcast.search(plan, Some(&stats), None).unwrap();
        let LogicalPlan::Join { left: outer_l, .. } = &reordered else {
            panic!("expected outer {parent_kind:?} join");
        };
        // Unwrap optional root Project to inspect top inner join keys.
        let top_inner = match outer_l.as_ref() {
            LogicalPlan::Project { input, .. } => input.as_ref(),
            other => other,
        };
        let LogicalPlan::Join {
            left: tl,
            right: tr,
            condition: top_cond,
            ..
        } = top_inner
        else {
            panic!("expected inner join under {parent_kind:?}");
        };
        let (top_on, _) = goose_optimizer::test_utils::join_reorder::split_reorder_condition(
            top_cond.as_ref(),
            &tl.schema_ref(),
            &tr.schema_ref(),
        );
        let uses_k1 = top_on
            .iter()
            .any(|(l, r)| l.to_string().contains("k1") || r.to_string().contains("k1"));
        assert!(
            uses_k1,
            "enclosing {parent_kind:?} on k1 must pull k1 join to top of inner component, got {top_on:?}"
        );
    }

    // 2. Top-down target flows THROUGH a broadcastable LeftJoin(tiny) into the inner component.
    let rule_with_bcast = JoinReorder {
        workers: 4,
        broadcast_threshold: 4_096,
    };
    let through_tiny_schema = inner_bad_order.schema().merge(&tiny.schema());
    let through_tiny = LogicalPlan::Join {
        left: Box::new(inner_bad_order),
        right: Box::new(tiny),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        condition: Some(col("k2").eq(col("t_k"))),
        schema: through_tiny_schema.clone(),
    };
    let wrapped_anti = goose_ir::test_support::bind_test_plan(LogicalPlan::Join {
        left: Box::new(through_tiny),
        right: Box::new(r_anti),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftAnti),
        condition: Some(col("k1").eq(col("ra_k"))),
        schema: through_tiny_schema,
    });
    let (reordered_through, _) = rule_with_bcast
        .search(wrapped_anti, Some(&stats), None)
        .unwrap();
    let LogicalPlan::Join { left: mid_left, .. } = &reordered_through else {
        panic!("expected outer LeftAnti");
    };
    let LogicalPlan::Join {
        left: inner_root, ..
    } = mid_left.as_ref()
    else {
        panic!("expected middle broadcast LeftJoin");
    };
    let top_inner = match inner_root.as_ref() {
        LogicalPlan::Project { input, .. } => input.as_ref(),
        other => other,
    };
    let LogicalPlan::Join {
        left: tl,
        right: tr,
        condition: top_cond,
        ..
    } = top_inner
    else {
        panic!("expected inner join under broadcast LeftJoin");
    };
    let (top_on, _) = goose_optimizer::test_utils::join_reorder::split_reorder_condition(
        top_cond.as_ref(),
        &tl.schema_ref(),
        &tr.schema_ref(),
    );
    assert!(
        top_on
            .iter()
            .any(|(l, r)| l.to_string().contains("k1") || r.to_string().contains("k1")),
        "target k1 must flow through broadcastable LeftJoin into inner component, got {top_on:?}"
    );

    // 3. Bottom-up leaf_hints from LeftJoin leaf: ((fact LEFT JOIN r_left ON k1) ⋈ d2 ON k2) ⋈ d1
    //    ON k1 must join d1 FIRST to reuse the incoming Hash([k1]) layout of the LeftJoin leaf.
    let left_leaf_schema = fact.schema().merge(&r_left.schema());
    let left_leaf = goose_ir::test_support::bind_test_plan(LogicalPlan::Join {
        left: Box::new(fact),
        right: Box::new(r_left),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        condition: Some(col("k1").eq(col("rl_k"))),
        schema: left_leaf_schema,
    });
    let cx_dist = Context {
        stats: Some(&stats),
        pool: rule_no_bcast,
        admission: false,
        trace: None,
        memo: None,
        scope: goose_ir::memo::ScopeId::EMPTY,
    };
    assert_eq!(
        estimated_leaf_layout(&left_leaf, cx_dist, &HashMap::new(), &HashMap::new()),
        Some(vec![0]),
        "LeftJoin leaf must expose left join key slot 0 as incoming hash layout"
    );
    // 4. Single-gather barriers (Limit / Sort / TopN) and global Distinct must stop layout
    //    propagation instead of pretending Hash partitioning survives them.
    let limited_leaf = LogicalPlan::Limit {
        input: Box::new(left_leaf.clone()),
        skip: 0,
        fetch: Some(100),
    };
    assert_eq!(
        estimated_leaf_layout(&limited_leaf, cx_dist, &HashMap::new(), &HashMap::new()),
        None
    );
    let distinct_leaf = LogicalPlan::distinct(left_leaf.clone());
    assert_eq!(
        estimated_leaf_layout(&distinct_leaf, cx_dist, &HashMap::new(), &HashMap::new()),
        None
    );

    let bottom_up_plan = inner_join(inner_join(left_leaf, d2, "k2", "d2_k"), d1, "k1", "d1_k");
    let (reordered_bu, _) = rule_no_bcast
        .search(bottom_up_plan, Some(&stats), None)
        .unwrap();
    let top_bu = match &reordered_bu {
        LogicalPlan::Project { input, .. } => input.as_ref(),
        other => other,
    };
    let LogicalPlan::Join {
        left: bl,
        right: br,
        condition: bu_top_cond,
        ..
    } = top_bu
    else {
        panic!("expected top inner join");
    };
    let (bu_top_on, _) = goose_optimizer::test_utils::join_reorder::split_reorder_condition(
        bu_top_cond.as_ref(),
        &bl.schema_ref(),
        &br.schema_ref(),
    );
    // Top join should now be on k2 (meaning k1 joined FIRST with the LeftJoin leaf).
    assert!(
        bu_top_on
            .iter()
            .any(|(l, r)| l.to_string().contains("k2") || r.to_string().contains("k2")),
        "incoming Hash([k1]) from LeftJoin leaf must join d1(k1) before d2(k2), top_on={bu_top_on:?}"
    );
}
