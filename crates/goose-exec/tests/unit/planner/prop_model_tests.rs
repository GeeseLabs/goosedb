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

use std::collections::HashSet;
use std::sync::Arc;

use goose_exec::planner::BuildSide;
use goose_exec::planner::CandidateStatus;
use goose_exec::planner::EnforceAction;
use goose_exec::planner::PhysicalCandidateTrace;
use goose_exec::planner::PhysicalCost;
use goose_exec::planner::PhysicalCteDef;
use goose_exec::planner::PhysicalPlan;
use goose_exec::planner::PhysicalPlannerTrace;
use goose_exec::planner::PhysicalTraceOptions;
use goose_exec::test_utils::planner::CanonicalExpr;
use goose_exec::test_utils::planner::DeliveredDist;
use goose_exec::test_utils::planner::DeliveredProps;
use goose_exec::test_utils::planner::DistributionReq;
use goose_exec::test_utils::planner::OrderKeyProp;
use goose_exec::test_utils::planner::OrderReq;
use goose_exec::test_utils::planner::PropKey;
use goose_exec::test_utils::planner::RequiredProps;
use goose_exec::test_utils::planner::properties::CteDeliveredMap;
use goose_exec::test_utils::planner::properties::OutputLayout;
use goose_exec::test_utils::planner::properties::apply_enforcer;
use goose_exec::test_utils::planner::properties::derive_delivered;
use goose_exec::test_utils::planner::properties::order_satisfies;
use goose_exec::test_utils::planner::properties::plan_enforcer;
use goose_exec::test_utils::planner::trace::format_logical_facts;
use goose_ir::BoundColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::col_ref;
use goose_ir::next_bound_column_id;
use goose_ir::properties::LogicalProperties;

fn bound_field(name: &str, dt: DataType) -> (Field, BoundColumnId) {
    let id = next_bound_column_id();
    let f = Field::new(name, dt, false).with_id(id.into());
    (f, id)
}

fn scan_with_schema(name: &str, schema: Schema) -> PhysicalPlan {
    PhysicalPlan::Scan {
        spec: TableScanSpec::new(name, schema),
    }
}

#[test]
fn prop_key_distinguishes_column_ids_and_bit_exact_float_exprs() {
    let (f_a, id_a) = bound_field("k", DataType::Int64);
    let (f_b, id_b) = bound_field("k", DataType::Int64);
    let schema = Schema::new(vec![f_a.clone(), f_b.clone()]);

    let ka = PropKey::from_expr(&col_ref(&f_a), &schema);
    let kb = PropKey::from_expr(&col_ref(&f_b), &schema);
    assert_eq!(ka, PropKey::Column(id_a));
    assert_eq!(kb, PropKey::Column(id_b));
    assert_ne!(ka, kb);
    assert_eq!(ka.format_with_schema(&schema), format!("k{id_a}"));
    let ambiguous = Schema::new(vec![f_a.clone(), f_a.clone()]);
    assert_eq!(ka.to_slot(&ambiguous), None);
    assert_eq!(ka.to_expr(&ambiguous), None);

    let pos_zero = PropKey::Expr(CanonicalExpr::new(Expr::Literal(ScalarValue::Float64(0.0))));
    let neg_zero = PropKey::Expr(CanonicalExpr::new(Expr::Literal(ScalarValue::Float64(
        -0.0,
    ))));
    assert_ne!(pos_zero, neg_zero);
    let mut set = HashSet::new();
    set.insert(pos_zero.clone());
    assert!(!set.contains(&neg_zero));
}

#[test]
fn distribution_satisfies_uses_equivalences_constants_fds_and_blocks_broadcast_leak() {
    let (f_oid, id_oid) = bound_field("order_id", DataType::Int64);
    let (f_cid, id_cid) = bound_field("cust_id", DataType::Int64);
    let (f_cid_eq, id_cid_eq) = bound_field("c_id", DataType::Int32);
    let (f_const, id_const) = bound_field("region", DataType::Int64);
    let schema = Schema::new(vec![f_oid, f_cid, f_cid_eq, f_const]);

    let mut lprops = LogicalProperties {
        schema: Some(Arc::new(schema.clone())),
        ..Default::default()
    };
    // cust_id (slot 1) = c_id (slot 2), order_id (slot 0) -> cust_id (slot 1), region (slot 3) = 7
    lprops.equivalences.push(vec![1, 2]);
    lprops.functional_deps.insert(vec![0], vec![1]);
    lprops.constants.insert(3, ScalarValue::Int64(7));

    // Broadcast must NEVER satisfy DistributionReq::Any.
    assert!(!DeliveredDist::Broadcast.satisfies(&DistributionReq::Any, 4, &schema, Some(&lprops)));
    assert!(DeliveredDist::Broadcast.satisfies(
        &DistributionReq::Broadcast,
        4,
        &schema,
        Some(&lprops)
    ));
    assert!(DeliveredDist::Any.satisfies(&DistributionReq::Any, 4, &schema, Some(&lprops)));

    // Hash(cust_id) satisfies HashExact(c_id) via equivalence class + compatible integer widths.
    let del_cid = DeliveredDist::Hash {
        keys: vec![vec![PropKey::Column(id_cid)]],
        workers: 4,
    };
    assert!(del_cid.satisfies(
        &DistributionReq::HashExact {
            keys: vec![PropKey::Column(id_cid_eq)],
            workers: 4,
        },
        4,
        &schema,
        Some(&lprops),
    ));

    // Single does NOT satisfy HashExact on w > 1, but DOES satisfy HashSubset.
    assert!(!DeliveredDist::Single.satisfies(
        &DistributionReq::HashExact {
            keys: vec![PropKey::Column(id_cid)],
            workers: 4,
        },
        4,
        &schema,
        Some(&lprops),
    ));
    assert!(DeliveredDist::Single.satisfies(
        &DistributionReq::HashSubset {
            keys: vec![PropKey::Column(id_cid)],
            workers: 4,
        },
        4,
        &schema,
        Some(&lprops),
    ));

    // Hash(cust_id, region) satisfies HashSubset(order_id) because:
    //   order_id -> cust_id (FD closure) and region is a proven constant!
    let del_cid_const = DeliveredDist::Hash {
        keys: vec![
            vec![PropKey::Column(id_cid)],
            vec![PropKey::Column(id_const)],
        ],
        workers: 4,
    };
    assert!(del_cid_const.satisfies(
        &DistributionReq::HashSubset {
            keys: vec![PropKey::Column(id_oid)],
            workers: 4,
        },
        4,
        &schema,
        Some(&lprops),
    ));
    // Reverse does NOT hold: Hash(order_id) does NOT satisfy HashSubset(cust_id).
    let del_oid = DeliveredDist::Hash {
        keys: vec![vec![PropKey::Column(id_oid)]],
        workers: 4,
    };
    assert!(!del_oid.satisfies(
        &DistributionReq::HashSubset {
            keys: vec![PropKey::Column(id_cid)],
            workers: 4,
        },
        4,
        &schema,
        Some(&lprops),
    ));
}

#[test]
fn ordering_satisfies_uses_constants_equivalences_fds_and_single_row() {
    let (f_pk, id_pk) = bound_field("pk", DataType::Int64);
    let (f_pk_eq, id_pk_eq) = bound_field("pk2", DataType::Int64);
    let (f_val, id_val) = bound_field("val", DataType::Int64);
    let (f_const, id_const) = bound_field("tag", DataType::Int64);
    let schema = Schema::new(vec![f_pk, f_pk_eq, f_val, f_const]);

    let mut lprops = LogicalProperties {
        schema: Some(Arc::new(schema.clone())),
        ..Default::default()
    };
    lprops.equivalences.push(vec![0, 1]);
    lprops.functional_deps.insert(vec![0], vec![2]);
    lprops.constants.insert(3, ScalarValue::Int64(1));

    let delivered = vec![OrderKeyProp::new(PropKey::Column(id_pk), true, false)];
    // Required: [tag DESC (const -> stripped), pk2 ASC (equiv to pk), val DESC (FD from pk!)]
    let req = OrderReq::Prefix(vec![
        OrderKeyProp::new(PropKey::Column(id_const), false, true),
        OrderKeyProp::new(PropKey::Column(id_pk_eq), true, false),
        OrderKeyProp::new(PropKey::Column(id_val), false, true),
    ]);
    assert!(order_satisfies(&delivered, &req, &schema, Some(&lprops)));

    // Direction mismatch on pk must fail.
    let bad_dir = OrderReq::Prefix(vec![OrderKeyProp::new(
        PropKey::Column(id_pk_eq),
        false,
        false,
    )]);
    assert!(!order_satisfies(
        &delivered,
        &bad_dir,
        &schema,
        Some(&lprops)
    ));

    // Single-row relation satisfies any ordering even when delivered is empty.
    let single_row = LogicalProperties {
        schema: Some(Arc::new(schema.clone())),
        max_rows: Some(1),
        ..Default::default()
    };
    assert!(order_satisfies(&[], &bad_dir, &schema, Some(&single_row)));
}

#[test]
fn inner_hash_equivalences_require_positionally_aligned_equalities() {
    let fields = ["a", "b", "c", "d"].map(|name| bound_field(name, DataType::Int64).0);
    let [a, b, c, d] = fields.each_ref().map(col_ref);
    let hash = |fields: &[Field], keys| {
        Box::new(PhysicalPlan::Exchange {
            input: Box::new(scan_with_schema("t", Schema::new(fields.to_vec()))),
            partitioning: Partitioning::Hash(keys, 4),
        })
    };
    for aligned in [true, false] {
        let plan = PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: hash(&fields[..2], vec![a.clone(), b.clone()]),
            right: hash(
                &fields[2..],
                if aligned {
                    vec![c.clone(), d.clone()]
                } else {
                    vec![d.clone(), c.clone()]
                },
            ),
            join_type: JoinType::Inner,
            on: vec![(b.clone(), d.clone()), (a.clone(), c.clone())],
            null_equals_null: vec![],
            filter: None,
            schema: Schema::new(fields.to_vec()),
            output_projection: None,
        };
        let props = derive_delivered(&plan, 4, &CteDeliveredMap::new(), None);
        assert_eq!(matches!(props.dist, DeliveredDist::Hash { .. }), aligned);
    }
}

#[test]
fn derive_delivered_tracks_project_window_exchange_and_cte_ref() {
    let (f_a, id_a) = bound_field("a", DataType::Int64);
    let (f_b, id_b) = bound_field("b", DataType::Int64);
    let base_schema = Schema::new(vec![f_a.clone(), f_b.clone()]);

    let sorted_single = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::Exchange {
            input: Box::new(scan_with_schema("t", base_schema.clone())),
            partitioning: Partitioning::Single,
        }),
        exprs: vec![SortExpr::new(col_ref(&f_a), true, false)],
    };

    // Project remaps `a` to fresh ColumnId `out_a` and preserves both Single and Order.
    let (f_out_a, id_out_a) = bound_field("out_a", DataType::Int64);
    let proj = PhysicalPlan::Project {
        input: Box::new(sorted_single.clone()),
        exprs: vec![col_ref(&f_a)],
        schema: Schema::new(vec![f_out_a.clone()]),
    };
    let proj_props = derive_delivered(&proj, 4, &CteDeliveredMap::new(), None);
    assert_eq!(proj_props.dist, DeliveredDist::Single);
    assert_eq!(
        proj_props.order,
        vec![OrderKeyProp::new(PropKey::Column(id_out_a), true, false)]
    );

    // Unpartitioned single-stream Window delivers global order_by; partitioned Window does not.
    let (f_rn, _id_rn) = bound_field("rn", DataType::Int64);
    let win_schema = Schema::new(vec![f_a.clone(), f_b.clone(), f_rn]);
    let unpart_win = PhysicalPlan::Window {
        input: Box::new(PhysicalPlan::Exchange {
            input: Box::new(scan_with_schema("t", base_schema.clone())),
            partitioning: Partitioning::Single,
        }),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![],
            order_by: vec![SortExpr::new(col_ref(&f_b), false, true)],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        }],
        partition_limit: None,
        partial: false,
        schema: win_schema.clone(),
    };
    let unpart_props = derive_delivered(&unpart_win, 4, &CteDeliveredMap::new(), None);
    assert_eq!(
        unpart_props.order,
        vec![OrderKeyProp::new(PropKey::Column(id_b), false, true)]
    );

    let order =
        |plan: &PhysicalPlan| derive_delivered(plan, 4, &CteDeliveredMap::new(), None).order;
    let mut multi = unpart_win.clone();
    if let PhysicalPlan::Window {
        window_exprs,
        schema,
        ..
    } = &mut multi
    {
        // The new output also named b must not shadow the input sort key.
        window_exprs.push(window_exprs[0].clone());
        *schema = schema.merge(&Schema::new(vec![bound_field("b", DataType::Int64).0]));
    }
    assert_eq!(order(&multi), unpart_props.order);
    if let PhysicalPlan::Window { window_exprs, .. } = &mut multi {
        window_exprs[1].order_by[0].asc = true;
    }
    assert!(order(&multi).is_empty());
    if let PhysicalPlan::Window { window_exprs, .. } = &mut multi {
        window_exprs[1].order_by[0].asc = false;
        window_exprs[1].partition_by.push(col_ref(&f_a));
    }
    assert!(order(&multi).is_empty());
    let mut distributed = unpart_win.clone();
    if let PhysicalPlan::Window { input, .. } = &mut distributed {
        **input = scan_with_schema("t", base_schema.clone());
    }
    assert!(order(&distributed).is_empty());

    let part_win = PhysicalPlan::Window {
        input: Box::new(PhysicalPlan::Exchange {
            input: Box::new(scan_with_schema("t", base_schema.clone())),
            partitioning: Partitioning::Hash(vec![col_ref(&f_a)], 4),
        }),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![col_ref(&f_a)],
            order_by: vec![SortExpr::new(col_ref(&f_b), false, true)],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        }],
        partition_limit: None,
        partial: false,
        schema: win_schema,
    };
    let part_props = derive_delivered(&part_win, 4, &CteDeliveredMap::new(), None);
    assert!(part_props.order.is_empty());

    // CteRef inherits remapped distribution and ordering from WithCtes across fresh consumer IDs.
    let (f_ca, id_ca) = bound_field("ca", DataType::Int64);
    let (f_cb, _id_cb) = bound_field("cb", DataType::Int64);
    let consumer_schema = Schema::new(vec![f_ca, f_cb]);
    let with_ctes = PhysicalPlan::WithCtes {
        ctes: vec![PhysicalCteDef {
            id: 7,
            plan: sorted_single,
        }],
        body: Box::new(PhysicalPlan::CteRef {
            id: 7,
            schema: consumer_schema,
            partitioning: Some(Partitioning::Single),
        }),
    };
    let cte_props = derive_delivered(&with_ctes, 4, &CteDeliveredMap::new(), None);
    assert_eq!(cte_props.dist, DeliveredDist::Single);
    assert_eq!(
        cte_props.order,
        vec![OrderKeyProp::new(PropKey::Column(id_ca), true, false)]
    );
    assert_ne!(id_a, id_ca);

    // Union remaps each branch's Hash distribution by slot position into its own output ColumnIds.
    let (f_left, _id_left) = bound_field("s_cid", DataType::Int64);
    let (f_right, _id_right) = bound_field("w_cid", DataType::Int64);
    let (f_out, id_out) = bound_field("cid", DataType::Int64);
    let union_plan = PhysicalPlan::Union {
        inputs: vec![
            PhysicalPlan::Exchange {
                input: Box::new(scan_with_schema("sales", Schema::new(vec![f_left.clone()]))),
                partitioning: Partitioning::Hash(vec![col_ref(&f_left)], 8),
            },
            PhysicalPlan::Exchange {
                input: Box::new(scan_with_schema("web", Schema::new(vec![f_right.clone()]))),
                partitioning: Partitioning::Hash(vec![col_ref(&f_right)], 8),
            },
        ],
        schema: Schema::new(vec![f_out.clone()]),
    };
    let union_props = derive_delivered(&union_plan, 8, &CteDeliveredMap::new(), None);
    assert!(union_props.satisfies(
        &RequiredProps::hash_exact(vec![PropKey::Column(id_out)], 8),
        &Schema::new(vec![f_out]),
        None,
    ));

    // Co-partitioned Inner HashJoin preserves the surviving right join key when the left
    // join key is pruned by output_projection, and Project remaps renamed output columns.
    let (f_lk, _id_lk) = bound_field("ss_item_sk", DataType::Int64);
    let (f_lv, _id_lv) = bound_field("d_date", DataType::Int64);
    let (f_rk, id_rk) = bound_field("i_item_sk", DataType::Int64);
    let (f_renamed, id_renamed) = bound_field("item_sk", DataType::Int64);
    let join_schema = Schema::new(vec![f_lv.clone(), f_rk.clone()]);
    let join_plan = PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        left: Box::new(PhysicalPlan::Exchange {
            input: Box::new(scan_with_schema(
                "store_sales",
                Schema::new(vec![f_lk.clone(), f_lv]),
            )),
            partitioning: Partitioning::Hash(vec![col_ref(&f_lk)], 4),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(scan_with_schema("item", Schema::new(vec![f_rk.clone()]))),
            partitioning: Partitioning::Hash(vec![col_ref(&f_rk)], 4),
        }),
        join_type: JoinType::Inner,
        on: vec![(col_ref(&f_lk), col_ref(&f_rk))],
        null_equals_null: vec![],
        filter: None,
        schema: join_schema.clone(),
        output_projection: Some((vec![1], vec![0])),
    };
    let join_props = derive_delivered(&join_plan, 4, &CteDeliveredMap::new(), None);
    assert!(join_props.satisfies(
        &RequiredProps::hash_exact(vec![PropKey::Column(id_rk)], 4),
        &join_schema,
        None,
    ));
    let renamed_proj = PhysicalPlan::Project {
        input: Box::new(join_plan),
        exprs: vec![col_ref(&f_rk)],
        schema: Schema::new(vec![f_renamed.clone()]),
    };
    let renamed_props = derive_delivered(&renamed_proj, 4, &CteDeliveredMap::new(), None);
    assert!(renamed_props.satisfies(
        &RequiredProps::hash_exact(vec![PropKey::Column(id_renamed)], 4),
        &Schema::new(vec![f_renamed]),
        None,
    ));
}

#[test]
fn layout_property_hash_matching_agrees_across_search_and_execution() {
    // With direct columns and no logical proofs, both layers must agree.
    // Repeated names force lookup by ColumnId, and repeated positions count
    // for exact hash placement even when they do not affect co-location.
    let schema = Schema::new(vec![
        bound_field("k", DataType::Int64).0,
        bound_field("k", DataType::Int64).0,
    ]);
    let scan = scan_with_schema("t", schema.clone());
    let keys = [&[0][..], &[1], &[0, 1], &[1, 0], &[0, 0], &[0, 1, 0]];
    let exprs = |slots: &[usize]| slots.iter().map(|&i| col_ref(schema.field(i))).collect();
    for actual in keys {
        let input = PhysicalPlan::Exchange {
            input: Box::new(scan.clone()),
            partitioning: Partitioning::Hash(exprs(actual), 4),
        };
        let delivered = derive_delivered(&input, 4, &CteDeliveredMap::new(), None);
        for required in keys {
            for (workers, subset) in [(4, true), (4, false), (3, true), (3, false)] {
                let matches = workers == 4
                    && if subset {
                        actual.iter().all(|i| required.contains(i))
                    } else {
                        actual == required
                    };
                let props = required
                    .iter()
                    .map(|&i| PropKey::Column(schema.field(i).column_id().to_bound().unwrap()))
                    .collect();
                let req = if subset {
                    RequiredProps::hash_subset(props, workers)
                } else {
                    RequiredProps::hash_exact(props, workers)
                };
                let layout = OutputLayout::partition(
                    Partitioning::Hash(exprs(required), workers),
                    workers,
                    subset,
                );
                let action = plan_enforcer(&input, &delivered, &req, None, true);
                assert_eq!(action.is_none(), matches, "{actual:?} -> {req}");
                assert_eq!(action.is_rejected(), !matches, "{actual:?} -> {req}");
                assert_eq!(
                    layout.needs_exchange(&input),
                    !matches,
                    "{actual:?} -> {req}"
                );
            }
        }
    }
}

#[test]
fn enforcer_plans_minimal_actions_and_rejects_broadcast_or_stacked_exchange() {
    let (f_k, id_k) = bound_field("k", DataType::Int64);
    let schema = Schema::new(vec![f_k.clone()]);
    let scan = scan_with_schema("t", schema.clone());
    let scan_del = DeliveredProps::any(4);

    // Unsatisfied HashExact + Order -> ExchangeThenSort.
    let req = RequiredProps::hash_exact(vec![PropKey::Column(id_k)], 4)
        .with_order(vec![OrderKeyProp::new(PropKey::Column(id_k), true, false)]);
    let action = plan_enforcer(&scan, &scan_del, &req, None, true);
    assert!(matches!(action, EnforceAction::ExchangeThenSort { .. }));
    let (enforced, new_del) = apply_enforcer(scan.clone(), scan_del.clone(), action, None).unwrap();
    assert!(new_del.satisfies(&req, &schema, None));
    assert!(matches!(enforced, PhysicalPlan::Sort { .. }));

    // Applying a second enforcer for the same requirement is a zero-cost None.
    let noop = plan_enforcer(&enforced, &new_del, &req, None, true);
    assert_eq!(noop, EnforceAction::None);

    // Attempting to place an Exchange on top of Broadcast is rejected.
    let bcast = PhysicalPlan::Exchange {
        input: Box::new(scan.clone()),
        partitioning: Partitioning::Broadcast,
    };
    let bcast_del = DeliveredProps::broadcast(4);
    let rej_bcast = plan_enforcer(&bcast, &bcast_del, &RequiredProps::single(4), None, true);
    assert!(rej_bcast.is_rejected());

    // Attempting to stack an Exchange on top of an existing Exchange is rejected.
    let hashed = PhysicalPlan::Exchange {
        input: Box::new(scan),
        partitioning: Partitioning::Hash(vec![col_ref(&f_k)], 4),
    };
    let hashed_del = DeliveredProps {
        workers: 4,
        dist: DeliveredDist::Hash {
            keys: vec![vec![PropKey::Column(id_k)]],
            workers: 4,
        },
        order: Vec::new(),
        local_only: false,
    };
    let rej_stack = plan_enforcer(&hashed, &hashed_del, &RequiredProps::single(4), None, true);
    assert!(rej_stack.is_rejected());
}

#[test]
fn physical_cost_arithmetic_budget_and_human_display() {
    let a = PhysicalCost::new(1024 * 1024, 2 * 1024 * 1024, 512 * 1024);
    let b = PhysicalCost::new(512 * 1024, 1024 * 1024, 512 * 1024);
    let sum = a.saturating_add(b);
    assert_eq!(sum.exchange_bytes, 1_572_864);
    assert_eq!(
        sum.to_string(),
        "cost(net=1.5 MiB, work=3.0 MiB, state=1.0 MiB)"
    );
    assert!(a > b);
    assert!(sum.exceeds(sum));
    assert!(!PhysicalCost::MAX.exceeds(PhysicalCost::MAX));
    assert_eq!(sum.remaining_budget(a), None);

    // Weighted scalar comparison lets a large spill/compute penalty outweigh a small exchange.
    let small_net_clean = PhysicalCost::new(1024 * 1024, 2 * 1024 * 1024, 1024 * 1024);
    let zero_net_spill = PhysicalCost::new(0, 350 * 1024 * 1024, 100 * 1024 * 1024);
    assert!(
        small_net_clean < zero_net_spill,
        "clean plan with small exchange must beat spilling zero-exchange plan"
    );

    // `remaining_budget` stays strictly sound for branch-and-bound pruning.
    let rem = b.remaining_budget(a).unwrap();
    let slack = a.weighted_total() - b.weighted_total();
    assert_eq!(rem.weighted_total(), slack + 1);
    let fits = PhysicalCost::new(0, (slack - 1) as u64, 0);
    assert!(!fits.exceeds(rem));
    assert!(b.saturating_add(fits) < a);
    let over = PhysicalCost::new(0, (slack + 1) as u64, 0);
    assert!(over.exceeds(rem));
    assert!(b.saturating_add(over) > a);
}

#[test]
fn physical_planner_trace_renders_readable_tree_and_compact_view() {
    let (f_oid, id_oid) = bound_field("order_id", DataType::Int64);
    let (f_cid, id_cid) = bound_field("cust_id", DataType::Int64);
    let schema = Schema::new(vec![f_oid, f_cid]);

    let mut lprops = LogicalProperties {
        schema: Some(Arc::new(schema.clone())),
        ..Default::default()
    };
    lprops.functional_deps.insert(vec![0], vec![1]);

    let req = RequiredProps::hash_subset(vec![PropKey::Column(id_oid)], 4);
    let del = DeliveredProps {
        workers: 4,
        dist: DeliveredDist::Hash {
            keys: vec![vec![PropKey::Column(id_cid)]],
            workers: 4,
        },
        order: Vec::new(),
        local_only: false,
    };

    let mut trace = PhysicalPlannerTrace::new(4);
    trace.enter_node(
        "HashAgg(Single)",
        req.format_with_schema(&schema),
        Some(12),
        Some(0),
        Some(0),
    );
    trace.set_logical_facts(format_logical_facts(&lprops, &schema));
    trace.record_candidate(PhysicalCandidateTrace {
        strategy: "HashAgg(Single)".to_owned(),
        delivered: Some(del.format_with_schema(&schema)),
        enforcer: EnforceAction::None,
        cost: Some(PhysicalCost::new(0, 4 * 1024 * 1024, 1024 * 1024)),
        status: CandidateStatus::Winner,
        note: Some("FD order_id -> cust_id avoids shuffle".to_owned()),
    });
    trace.record_candidate(PhysicalCandidateTrace {
        strategy: "SingleGather".to_owned(),
        delivered: Some("Single(4w)".to_owned()),
        enforcer: EnforceAction::Exchange(Partitioning::Single),
        cost: Some(PhysicalCost::new(16 * 1024 * 1024, 16 * 1024 * 1024, 0)),
        status: CandidateStatus::PrunedByBound {
            bound: PhysicalCost::new(0, 4 * 1024 * 1024, 1024 * 1024),
        },
        note: None,
    });
    trace.enter_node("Scan(orders)", "Any(4w)", Some(9), Some(0), Some(0));
    trace.mark_cache_hit(
        del.format_with_schema(&schema),
        PhysicalCost::new(0, 2 * 1024 * 1024, 0),
    );
    trace.finish_node(None, None);
    trace.finish_node(
        Some(del.format_with_schema(&schema)),
        Some(PhysicalCost::new(0, 4 * 1024 * 1024, 1024 * 1024)),
    );

    let full = trace.to_string();
    assert!(full.contains("== Physical Planning Trace (workers=4, states=2, cache_hits=1"));
    assert!(full.contains("└─ HashAgg(Single) [plan#12 scope#0 cte#0]"));
    assert!(full.contains("facts: fd={"));
    assert!(full.contains("* [WINNER] HashAgg(Single)"));
    assert!(full.contains("x [PRUNED] SingleGather"));
    assert!(full.contains("Scan(orders) [plan#9 scope#0 cte#0] [CACHE HIT]"));

    let compact = trace.render(&PhysicalTraceOptions {
        include_pruned: false,
        include_facts: false,
        ..Default::default()
    });
    assert!(compact.contains("* [WINNER] HashAgg(Single)"));
    assert!(!compact.contains("x [PRUNED]"));
    assert!(!compact.contains("facts:"));
}
