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

use goose_distributed::test_utils::ext::*;
use goose_ir::properties::LogicalProperties;

use super::*;

#[test]
fn distinct_reestablishes_replication_and_round_robin_after_global_dedup() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]).with_global_ids();
    let spec = TableScanSpec::new("base", schema.clone());
    let logical = LogicalPlan::distinct(LogicalPlan::TableScan(spec.clone()));
    for partition in [Partitioning::Broadcast, Partitioning::RoundRobin(3)] {
        let mut demand = OutputLayout::partition(partition.clone(), 3, false);
        demand.distinct = true;
        let plan = demand.enforce(PhysicalPlan::Scan { spec: spec.clone() });
        let PhysicalPlan::Exchange {
            input,
            partitioning,
        } = &plan
        else {
            panic!("requested layout missing")
        };
        assert_eq!(partitioning, &partition);
        assert!(
            matches!(&**input,PhysicalPlan::Distinct{input,partial:false} if matches!(&**input, PhysicalPlan::Exchange{partitioning:Partitioning::Hash(..),..}))
        );
        let facts = KeyFacts::of(&plan, &LogicalProperties::derive(&logical), 3, &[]);
        assert_eq!(
            facts.global.unique_on(&[0]),
            partition != Partitioning::Broadcast
        );
        assert!(!demand.needs_exchange(&plan));
        assert!(
            facts.global.unique_on(&[0])
                || (partition == Partitioning::Broadcast && facts.local.unique_on(&[0]))
        );
    }
}
#[test]
fn ordered_distinct_delivers_order_after_hash_deduplication() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]).with_global_ids();
    let k = col_ref(schema.field(0));
    let rows = [Some(1), None, Some(2), Some(1), None]
        .map(|v| vec![v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)]);
    let input = PhysicalPlan::Values {
        schema,
        rows: rows.to_vec(),
    };
    let mut required = OutputLayout::partition(Partitioning::Single, 1, false);
    required.order = vec![SortExpr::new(k, false, false)];
    required.distinct = true;
    let plan = required.enforce(input);
    assert!(
        matches!(&plan,PhysicalPlan::Sort{ input,..} if matches!(**input,PhysicalPlan::Distinct{partial:false,..}))
    );
    assert!(plan.ordered_on(&required.order));
}

#[test]
fn compound_plans_do_not_promote_replicated_keys() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let one = PhysicalPlan::Values {
        schema: schema.clone(),
        rows: vec![vec![ScalarValue::Int64(1)]],
    };
    for input in [
        one.clone(),
        OutputLayout::partition(Partitioning::Single, 3, false).enforce(one.clone()),
    ] {
        let gathered = matches!(&input, PhysicalPlan::Exchange { .. });
        assert_eq!(
            complete_rows(
                &PhysicalPlan::TopN {
                    input: Box::new(input.clone()),
                    exprs: vec![],
                    fetch: 1
                },
                3
            ),
            gathered
        );
        assert_eq!(
            complete_rows(
                &PhysicalPlan::Limit {
                    input: Box::new(input),
                    skip: 0,
                    fetch: Some(1)
                },
                3
            ),
            gathered
        );
    }
    let duplicate = OutputLayout::partition(Partitioning::Broadcast, 3, false).enforce(one.clone());
    let union = PhysicalPlan::Union {
        inputs: vec![one, duplicate.clone()],
        schema,
    };
    assert!(!complete_rows(&union, 3));
    let dedup = PhysicalPlan::Distinct {
        partial: false,
        input: Box::new(duplicate),
    };
    assert!(!complete_rows(&dedup, 3));
}
#[test]
fn partition_keys_do_not_escape_an_exchange_or_a_streaming_partial() {
    let schema = Schema::new(vec![Field::new("key", DataType::Int64, true)]).with_global_ids();
    let key = col_ref(schema.field(0));
    let spec = TableScanSpec::new("t", schema.clone());
    let logical = LogicalPlan::distinct(LogicalPlan::TableScan(spec.clone()));
    let scan = PhysicalPlan::Scan { spec };
    let props = LogicalProperties::derive(&logical);
    let partial = PhysicalPlan::Distinct {
        input: Box::new(scan.clone()),
        partial: true,
    };
    let facts = KeyFacts::of(&partial, &props, 4, &[]);
    assert!(facts.local.unique_on(&[0]));
    assert!(!facts.global.unique_on(&[0]));
    for part in [
        Partitioning::Single,
        Partitioning::Broadcast,
        Partitioning::Hash(vec![key.clone()], 4),
    ] {
        let moved = OutputLayout::partition(part.clone(), 4, false).enforce(partial.clone());
        let facts = KeyFacts::of(&moved, &props, 4, &[]);
        assert!(!facts.global.unique_on(&[0]));
        assert!(!facts.local.unique_on(&[0]));
        assert!(!OutputLayout::partition(part.clone(), 4, false).needs_exchange(&moved));
        assert!(matches!(
            OutputLayout::partition(part, 1, false).enforce(scan.clone()),
            PhysicalPlan::Scan { .. }
        ));
    }
    let aggregate = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(scan),
        group_exprs: vec![key],
        aggr_exprs: vec![],
        default_groups: vec![],
        default_key_positions: vec![],
        schema,
        mode: HashAggMode::Partial,
    };
    let facts = KeyFacts::of(&aggregate, &props, 1, &[]);
    assert!(!facts.global.unique_on(&[0]) && !facts.local.unique_on(&[0]));
}

#[test]
fn runtime_filter_proof_requires_typed_aliases_and_every_project_expression_to_be_total() {
    let schema = Schema::new(vec![
        Field::new("raw", DataType::Int64, true),
        Field::new("text", DataType::Utf8, true),
    ])
    .with_global_ids();
    let raw = col_ref(schema.field(0));
    let text = col_ref(schema.field(1));
    let spec = TableScanSpec::new("t", schema);
    let logical = LogicalPlan::TableScan(spec.clone());
    let scan = PhysicalPlan::Scan { spec };
    let renamed_id = goose_ir::next_column_id();
    let project = |other, ty| PhysicalPlan::Project {
        input: Box::new(scan.clone()),
        exprs: vec![raw.clone(), other],
        schema: Schema::new(vec![
            Field::new("renamed", ty, true).with_id(renamed_id),
            Field::new("v", DataType::Int64, true).with_id(goose_ir::next_column_id()),
        ]),
    };
    let null = goose_ir::lit(ScalarValue::Null(DataType::Int64));
    let pure = project(null.clone(), DataType::Int64);
    let props = LogicalProperties::derive(&logical);
    let keys = [col_ref(pure.schema().field(0))];
    let goal = KeyFacts::of(&pure, &props, 1, &keys);
    assert_eq!(goal.lineage.len(), 1);
    let filtered = PhysicalPlan::Filter {
        input: Box::new(pure.clone()),
        predicate: goose_ir::lit(ScalarValue::Boolean(true)),
    };
    assert!(KeyFacts::of(&filtered, &props, 1, &keys).covers(&goal));
    for blocked in [
        project(
            goose_ir::cast(text.clone(), DataType::Int64),
            DataType::Int64,
        ),
        project(null, DataType::Int32),
        PhysicalPlan::Limit {
            input: Box::new(pure.clone()),
            skip: 0,
            fetch: Some(1),
        },
    ] {
        assert!(!KeyFacts::of(&blocked, &props, 1, &keys).covers(&goal));
    }
}
fn require(input: P, part: Partitioning, allow_subset: bool) -> P {
    OutputLayout::partition(part, 4, allow_subset).enforce(input)
}
fn align_join(l: P, r: P, lk: Vec<Expr>, rk: Vec<Expr>, n: usize) -> (P, P) {
    let on = lk.into_iter().zip(rk).collect::<Vec<_>>();
    JoinAlignment::new(&l, &r, &on, n, 1, 1).apply(l, r)
}
fn rows(a: &str, b: &str, t: DataType) -> P {
    P::Values {
        schema: Schema::new(vec![
            Field::new(a, t, true),
            Field::new(b, DataType::Int64, true),
        ])
        .with_global_ids(),
        rows: vec![],
    }
}
fn col_in(p: &P, name: &str) -> Expr {
    let s = p.schema();
    col_ref(s.field(s.index_of(name).unwrap()))
}
fn hash(p: P, keys: &[&str]) -> P {
    let exprs = keys.iter().map(|n| col_in(&p, n)).collect();
    exchange(p, Partitioning::Hash(exprs, 4))
}
fn shuffles(p: &P) -> usize {
    p.display_tree().matches("ShuffleExchangeExec").count()
}
#[test]
fn ordered_typed_join_subset_preserves_only_the_owner_side() {
    let l = hash(rows("a", "b", DataType::Int64), &["b"]);
    let r = hash(rows("x", "y", DataType::Int64), &["x"]);
    let (ca, cb) = (col_in(&l, "a"), col_in(&l, "b"));
    let (cx, cy) = (col_in(&r, "x"), col_in(&r, "y"));
    let (l, r) = align_join(l, r, vec![ca, cb.clone()], vec![cx, cy.clone()], 4);
    assert_eq!((shuffles(&l), shuffles(&r)), (1, 2));
    let hash_keys = |e: &Expr| PhysicalLayout::Hash {
        keys: vec![vec![(e.clone(), DataType::Int64)]],
        workers: 4,
    };
    assert_eq!(delivered_distribution(&r), hash_keys(&cy));
    let (l, r) = align_join(l, r, vec![cb.clone()], vec![cy.clone()], 4);
    assert_eq!((shuffles(&l), shuffles(&r)), (1, 2));
    let schema = l.schema().merge(&r.schema());
    for (kind, expected) in [
        (
            JoinType::Inner,
            PhysicalLayout::Hash {
                keys: vec![vec![
                    (cb.clone(), DataType::Int64),
                    (cy.clone(), DataType::Int64),
                ]],
                workers: 4,
            },
        ),
        (JoinType::Left, hash_keys(&cb)),
        (JoinType::Right, hash_keys(&cy)),
        (JoinType::Full, PhysicalLayout::Any),
    ] {
        let j = P::HashJoin {
            build_side: Default::default(),
            left: Box::new(l.clone()),
            right: Box::new(r.clone()),
            on: vec![(cb.clone(), cy.clone())],
            join_type: kind,
            filter: None,
            null_equals_null: Vec::new(),
            output_projection: None,
            schema: schema.clone(),
        };
        assert_eq!(delivered_distribution(&j), expected);
        let reduced = P::HashAgg {
            grouping_plan: Default::default(),
            schema: schema.clone(),
            input: Box::new(j),
            group_exprs: schema.fields.iter().map(col_ref).collect(),
            aggr_exprs: vec![],
            default_groups: vec![],
            default_key_positions: vec![],
            mode: HashAggMode::Partial,
        };
        assert_eq!(delivered_distribution(&reduced), expected);
    }
    let l_i32 = hash(rows("a", "b", DataType::Int32), &["a"]);
    let r_i64 = hash(rows("x", "y", DataType::Int64), &["x"]);
    let (la, rx) = (col_in(&l_i32, "a"), col_in(&r_i64, "x"));
    let mismatch = JoinAlignment::new(&l_i32, &r_i64, &[(la.clone(), rx.clone())], 4, 1, 1);
    assert_eq!(mismatch.left, Some(vec![la]));
    assert_eq!(mismatch.right, Some(vec![rx]));
    let (l, r) = mismatch.apply(l_i32, r_i64);
    assert_eq!((shuffles(&l), shuffles(&r)), (1, 1));
}
#[test]
fn grouping_defaults_require_exact_keys_while_local_ctes_and_aliases_preserve_hash() {
    let cte_plan = hash(rows("a", "b", DataType::Int64), &["b"]);
    let p = P::CteRef {
        id: 7,
        schema: cte_plan.schema(),
        partitioning: hash_partitioning(&cte_plan),
    };
    let (pa, pb) = (col_in(&p, "a"), col_in(&p, "b"));
    let q = P::Project {
        input: Box::new(p),
        exprs: vec![pa, pb.clone()],
        schema: rows("a", "z", DataType::Int64).schema(),
    };
    let (qa, qz) = (col_in(&q, "a"), col_in(&q, "z"));
    let part = Partitioning::Hash(vec![qa, qz.clone()], 4);
    assert_eq!(shuffles(&require(q.clone(), part.clone(), true)), 0);
    assert_eq!(shuffles(&require(q.clone(), part.clone(), false)), 1);
    let mut cast = q.clone();
    if let P::Project { exprs, .. } = &mut cast {
        exprs[1] = goose_ir::cast(pb, DataType::Int64)
    }
    assert_eq!(delivered_distribution(&cast), PhysicalLayout::Any);
    let (l, r) = align_join(q.clone(), q, vec![qz.clone()], vec![qz], 4);
    assert_eq!((shuffles(&l), shuffles(&r)), (0, 0));
    let single = require(l, Partitioning::Single, false);
    assert_eq!(
        shuffles(&require(single.clone(), Partitioning::Single, false)),
        1
    );
    assert_eq!(
        delivered_distribution(&P::CteRef {
            id: 8,
            schema: single.schema(),
            partitioning: hash_partitioning(&single),
        }),
        PhysicalLayout::Any
    );
}
#[test]
fn projected_join_maps_owner_hash_by_position_including_duplicate_names() {
    let ls = rows("x", "x", DataType::Int64).schema().with_global_ids();
    let rs = rows("b", "c", DataType::Int64).schema().with_global_ids();
    let hashed = |schema: &Schema| {
        exchange(
            P::Values {
                schema: schema.clone(),
                rows: vec![],
            },
            Partitioning::Hash(vec![col_ref(schema.field(1))], 4),
        )
    };
    let join = |kind, l: &[usize], r: &[usize]| P::HashJoin {
        build_side: Default::default(),
        left: Box::new(hashed(&ls)),
        right: Box::new(hashed(&rs)),
        join_type: kind,
        on: vec![(col_ref(ls.field(1)), col_ref(rs.field(1)))],
        null_equals_null: vec![],
        filter: None,
        schema: Schema::new(
            l.iter()
                .map(|&i| ls.field(i).clone())
                .chain(r.iter().map(|&i| rs.field(i).clone()))
                .collect(),
        ),
        output_projection: Some((l.to_vec(), r.to_vec())),
    };
    let req = |input: P, f: &Field| {
        shuffles(&require(
            input,
            Partitioning::Hash(vec![col_ref(f)], 4),
            false,
        ))
    };
    let keep = join(JoinType::Left, &[1, 0], &[]);
    assert_eq!(req(keep.clone(), ls.field(1)), 2);
    assert_eq!(req(keep, ls.field(0)), 3);
    assert_eq!(
        delivered_distribution(&join(JoinType::Left, &[0], &[1])),
        PhysicalLayout::Any
    );
    let inner = join(JoinType::Inner, &[0], &[1]);
    assert_eq!(req(inner, rs.field(1)), 2);
    let right = join(JoinType::Right, &[0], &[1, 0]);
    assert_eq!(req(right.clone(), rs.field(1)), 2);
    assert_eq!(req(right, rs.field(0)), 3);
    assert_eq!(
        delivered_distribution(&join(JoinType::Right, &[0], &[0])),
        PhysicalLayout::Any
    );
    assert_eq!(
        delivered_distribution(&join(JoinType::Full, &[0, 1], &[0, 1])),
        PhysicalLayout::Any
    );
}

#[test]
fn rehash_elision_requires_matching_order_width_and_direct_projection() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int32, true),
        Field::new("v", DataType::Int32, true),
    ])
    .with_global_ids();
    let ck = col_ref(schema.field(0));
    let cv = col_ref(schema.field(1));
    let source = PhysicalPlan::Values {
        schema: schema.clone(),
        rows: vec![],
    };
    let keys = vec![ck.clone(), cv.clone()];
    for (outer, width, projected, expected) in [
        (keys.clone(), 2, vec![ck.clone(), cv.clone()], 1),
        (keys.clone(), 3, vec![ck.clone(), cv.clone()], 2),
        (
            vec![cv.clone(), ck.clone()],
            2,
            vec![ck.clone(), cv.clone()],
            2,
        ),
        (vec![ck.clone()], 2, vec![ck.clone(), cv.clone()], 2),
        (keys.clone(), 2, vec![ck.clone(), goose_ir::lit(1)], 2),
    ] {
        let plan = exchange(
            P::Project {
                input: Box::new(exchange(
                    source.clone(),
                    Partitioning::Hash(keys.clone(), 2),
                )),
                exprs: projected,
                schema: schema.clone(),
            },
            Partitioning::Hash(outer, width),
        );
        let mut n = 0;
        plan.visit(&mut |p| {
            n += usize::from(matches!(p, P::Exchange { .. }));
        });
        assert_eq!(n, expected);
    }
}

#[test]
fn join_alignment_two_step_lookahead_and_explain_trace() {
    let catalog = HashMap::new();

    // 1. Opposite-side preservation: left (110B) is hashed on `b`, right (100B) is hashed on `a`.
    //    Greedy keeps left (`b`) -> 100B + 120B = 220B. Lookahead keeps right (`a`) -> 110B + 0B.
    let l = hash(rows("a", "b", DataType::Int64), &["b"]);
    let r = hash(rows("x", "y", DataType::Int64), &["x"]);
    let (ca, cb) = (col_in(&l, "a"), col_in(&l, "b"));
    let (cx, cy) = (col_in(&r, "x"), col_in(&r, "y"));
    let on = vec![(ca.clone(), cx.clone()), (cb.clone(), cy.clone())];
    let mut sizes = size::PlanSizer::new(&catalog);
    sizes.trace = Some(Vec::new());
    let align = JoinAlignment::with_lookahead(
        &l,
        &r,
        &on,
        4,
        LookaheadSpec {
            lbytes: 110,
            rbytes: 100,
            preferred_indices: &[0],
            allow_preferred_repartition: false,
            parent_exchange_bytes: 120,
        },
        &mut sizes,
    );
    assert_eq!(align.left, Some(vec![ca.clone()]));
    assert_eq!(align.right, None);
    let trace = sizes.trace.as_ref().unwrap().join("\n");
    assert!(
        trace.contains("PreferredLookahead"),
        "expected PreferredLookahead in EXPLAIN trace:\n{trace}"
    );

    // 2. Expanding join re-alignment: left (100B) is hashed on `b`, right (80B) is unaligned,
    //    parent shuffle is 250B. Re-shuffling both to `a` (180B) beats 80B + 250B = 330B.
    let r_any = rows("x", "y", DataType::Int64);
    let (rx, ry) = (col_in(&r_any, "x"), col_in(&r_any, "y"));
    let on_any = vec![(ca.clone(), rx.clone()), (cb, ry.clone())];
    let mut sizes = size::PlanSizer::new(&catalog);
    sizes.trace = Some(Vec::new());
    let align = JoinAlignment::with_lookahead(
        &l,
        &r_any,
        &on_any,
        4,
        LookaheadSpec {
            lbytes: 100,
            rbytes: 80,
            preferred_indices: &[0],
            allow_preferred_repartition: true,
            parent_exchange_bytes: 250,
        },
        &mut sizes,
    );
    assert_eq!(align.left, Some(vec![ca]));
    assert_eq!(align.right, Some(vec![rx]));
    assert!(
        sizes
            .trace
            .as_ref()
            .unwrap()
            .iter()
            .any(|line| line.ends_with("-> PreferredLookahead"))
    );

    // 3. Selective join / low-cardinality partial agg: parent shuffle is only 20B. Keeping left
    //    (`b`) costs 80B + 20B = 100B < 180B, so lookahead retains KeepAlignment.
    let mut sizes = size::PlanSizer::new(&catalog);
    sizes.trace = Some(Vec::new());
    let align = JoinAlignment::with_lookahead(
        &l,
        &r_any,
        &on_any,
        4,
        LookaheadSpec {
            lbytes: 100,
            rbytes: 80,
            preferred_indices: &[0],
            allow_preferred_repartition: true,
            parent_exchange_bytes: 20,
        },
        &mut sizes,
    );
    assert_eq!(align.left, None);
    assert_eq!(align.right, Some(vec![ry.clone()]));
    assert!(
        sizes
            .trace
            .as_ref()
            .unwrap()
            .iter()
            .any(|line| line.ends_with("-> KeepAlignment"))
    );

    // 4. Skew guard (`allow_preferred_repartition = false`): even when parent shuffle is huge,
    //    refuse to force a new repartition onto a low-NDV subset.
    let mut sizes = size::PlanSizer::new(&catalog);
    let align = JoinAlignment::with_lookahead(
        &l,
        &r_any,
        &on_any,
        4,
        LookaheadSpec {
            lbytes: 100,
            rbytes: 80,
            preferred_indices: &[0],
            allow_preferred_repartition: false,
            parent_exchange_bytes: 500,
        },
        &mut sizes,
    );
    assert_eq!(align.left, None);
    assert_eq!(align.right, Some(vec![ry]));
}

#[test]
fn union_hash_distribution_intersects_equivalence_classes_across_branches() {
    let schema = Schema::new(vec![
        Field::new("k1", DataType::Int64, true),
        Field::new("k2", DataType::Int64, true),
    ])
    .with_global_ids();
    let l = hash(rows("k1", "v1", DataType::Int64), &["k1"]);
    let r = hash(rows("k2", "v2", DataType::Int64), &["k2"]);
    let (lk1, rk2) = (col_in(&l, "k1"), col_in(&r, "k2"));
    let join_schema = l.schema().merge(&r.schema());
    // Branch 1: Inner join on k1 = k2 projects (k1, k2), delivering equivalence class [[k1, k2]].
    let join_branch = P::Project {
        input: Box::new(P::HashJoin {
            build_side: Default::default(),
            left: Box::new(l),
            right: Box::new(r),
            on: vec![(lk1.clone(), rk2.clone())],
            join_type: JoinType::Inner,
            null_equals_null: vec![],
            filter: None,
            schema: join_schema,
            output_projection: None,
        }),
        exprs: vec![lk1, rk2],
        schema: schema.clone(),
    };
    // Branch 2: Hash exchange on k1 only, delivering [[k1]].
    let agg_branch = hash(rows("k1", "k2", DataType::Int64), &["k1"]);
    let union = P::Union {
        inputs: vec![join_branch.clone(), agg_branch],
        schema: schema.clone(),
    };
    assert_eq!(
        delivered_distribution(&union),
        PhysicalLayout::Hash {
            keys: vec![vec![(col_ref(schema.field(0)), DataType::Int64)]],
            workers: 4
        }
    );

    // Mismatched hash key on second branch must still fall back to PhysicalLayout::Any.
    let other_branch = hash(rows("k1", "k2", DataType::Int64), &["k2"]);
    let mismatched = P::Union {
        inputs: vec![
            hash(rows("k1", "k2", DataType::Int64), &["k1"]),
            other_branch,
        ],
        schema,
    };
    assert_eq!(delivered_distribution(&mismatched), PhysicalLayout::Any);
    let _ = join_branch;
}

#[test]
fn multihop_preference_broadcast_union_and_lookahead_e2e_parity() {
    use goose_exec::config::ExecutionConfig;
    use goose_exec::config::ExecutionMode;
    use goose_ir::AggFunc;
    use goose_ir::LogicalPlan as L;
    use goose_ir::ScalarValue;
    use goose_ir::TableScanSpec;
    use goose_vector::MemoryTableSource;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    use crate::distributed::Coordinator;
    use crate::distributed::verify_plan_layouts;

    let make_table = |name: &str,
                      prefix: &str,
                      num_rows: usize,
                      shift: i64|
     -> (String, Arc<dyn TableSource>, L) {
        let schema = Schema::new(vec![
            Field::new(format!("{prefix}_k1"), DataType::Int64, true),
            Field::new(format!("{prefix}_k2"), DataType::Int64, true),
            Field::new(format!("{prefix}_dk"), DataType::Int64, true),
            Field::new(format!("{prefix}_v"), DataType::Int64, true),
        ]);
        let mut batches = Vec::new();
        for start in (0..num_rows).step_by(64) {
            let end = (start + 64).min(num_rows);
            let len = end - start;
            let mut k1 = Vec::with_capacity(len);
            let mut k2 = Vec::with_capacity(len);
            let mut dk = Vec::with_capacity(len);
            let mut v = Vec::with_capacity(len);
            for idx in start..end {
                let i = idx as i64;
                k1.push(if i % 37 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64((i + shift) % 128)
                });
                k2.push(if i % 41 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64((i * 3 + shift) % 16)
                });
                dk.push(ScalarValue::Int64((i + shift) % 8));
                v.push(ScalarValue::Int64(i * 5 + shift));
            }
            let batch = RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &k1).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &k2).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &dk).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &v).unwrap(),
                ],
            )
            .unwrap();
            batches.push(batch);
        }
        let src: Arc<dyn TableSource> =
            Arc::new(MemoryTableSource::new(name, schema.clone(), batches));
        let scan = L::TableScan(TableScanSpec::new(name, schema));
        (name.to_owned(), src, scan)
    };

    // High-row tables (5120 rows -> sqrt fallback domain = 71 >= min_ndv=64) plus a tiny 8-row dim.
    let (n_a, s_a, a) = make_table("ta", "a", 5120, 0);
    let (n_b, s_b, b) = make_table("tb", "b", 5120, 1);
    let (n_c, s_c, c) = make_table("tc", "c", 5120, 2);
    let (n_d, s_d, dim) = make_table("tdim", "d", 8, 0);
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(n_a, s_a);
    catalog.insert(n_b, s_b);
    catalog.insert(n_c, s_c);
    catalog.insert(n_d, s_d);

    let sorted_rows = |batches: &[RowVector]| -> Vec<Vec<String>> {
        let mut out = Vec::new();
        for batch in batches {
            let batch = batch.clone().into_compact();
            for row in 0..batch.num_rows {
                out.push(
                    batch
                        .columns
                        .iter()
                        .map(|c| format!("{:?}", c.get_scalar(row)))
                        .collect(),
                );
            }
        }
        out.sort();
        out
    };
    let count_exchanges = |plan: &P| -> (usize, usize) {
        let mut bcast = 0usize;
        let mut hash = 0usize;
        plan.visit(&mut |n| {
            if let P::Exchange { partitioning, .. } = n {
                match partitioning {
                    Partitioning::Broadcast => bcast += 1,
                    Partitioning::Hash(..) => hash += 1,
                    _ => {}
                }
            }
        });
        (bcast, hash)
    };

    let cfg_1w = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::Local);
    let mut cfg_4w_bcast = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    cfg_4w_bcast.broadcast_threshold_bytes = 2048;
    let mut cfg_4w_no_bcast = cfg_4w_bcast.clone();
    cfg_4w_no_bcast.broadcast_threshold_bytes = 0;

    // Case 1: ParentJoin(k1) -> BroadcastJoin(small_dim) -> ChildJoin(a, b ON k1, k2).
    // Preference `a_k1` crosses BroadcastJoin transparently into ChildJoin, so ChildJoin
    // partitions on `k1` only and ParentJoin needs ZERO left Hash exchange (3 Hash + 1 Broadcast).
    let ab_schema = a.schema().merge(&b.schema());
    let ab_join = L::Join {
        left: Box::new(a.clone()),
        right: Box::new(b.clone()),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: goose_ir::join_condition(
            vec![(col("a_k1"), col("b_k1")), (col("a_k2"), col("b_k2"))],
            None,
        ),
        schema: ab_schema.clone(),
    };
    let ab_dim_schema = ab_schema.merge(&dim.schema());
    let ab_dim_join = L::Join {
        left: Box::new(ab_join),
        right: Box::new(dim),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("a_dk").eq(col("d_dk"))),
        schema: ab_dim_schema.clone(),
    };
    let top_bcast_chain = goose_ir::test_support::bind_test_plan(L::Join {
        left: Box::new(ab_dim_join),
        right: Box::new(c.clone()),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("a_k1").eq(col("c_k1"))),
        schema: ab_dim_schema.merge(&c.schema()),
    });
    let p1 = PhysicalPlanner::new(&cfg_1w, &catalog)
        .plan_for_workers(&top_bcast_chain, 1)
        .unwrap();
    let p4 = PhysicalPlanner::new(&cfg_4w_bcast, &catalog)
        .plan_for_workers(&top_bcast_chain, 4)
        .unwrap();
    verify_plan_layouts(&p4, 4, &catalog).unwrap();
    assert_eq!(
        count_exchanges(&p4),
        (1, 3),
        "BroadcastJoin must forward k1 into ChildJoin and save parent left Hash exchange:\n{}",
        p4.display_tree()
    );
    let (r1, _) = Coordinator::execute(&p1, &cfg_1w, &catalog).unwrap();
    let (r4, _) = Coordinator::execute(&p4, &cfg_4w_bcast, &catalog).unwrap();
    assert_eq!(sorted_rows(&r4), sorted_rows(&r1));

    // Case 2: ParentJoin(k1) -> Union(Join(a, b ON k1, k2), Agg(GROUP BY k1, k2)).
    // Preference `k1` crosses Union into both Join and Agg branches; Union intersects
    // [[k1, b_k1]] ∩ [[k1]] = [[k1]] and ParentJoin skips shuffling the Union output (4 Hash).
    let union_schema = Schema::new(vec![
        Field::new("uk1", DataType::Int64, true),
        Field::new("uk2", DataType::Int64, true),
        Field::new("uv", DataType::Int64, true),
    ]);
    let branch_join = L::Project {
        input: Box::new(L::Join {
            left: Box::new(a.clone()),
            right: Box::new(b.clone()),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: goose_ir::join_condition(
                vec![(col("a_k1"), col("b_k1")), (col("a_k2"), col("b_k2"))],
                None,
            ),
            schema: ab_schema,
        }),
        exprs: vec![col("a_k1"), col("a_k2"), col("a_v")],
        schema: union_schema.clone(),
    };
    let branch_agg = L::Aggregate {
        input: Box::new(b),
        group_exprs: vec![col("b_k1"), col("b_k2")],
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::Sum,
            args: vec![col("b_v")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        }],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: union_schema.clone(),
    };
    let union_plan = L::Union {
        inputs: vec![branch_join, branch_agg],
        schema: union_schema.clone(),
    };
    let c_schema = c.schema();
    let union_join = goose_ir::test_support::bind_test_plan(L::Join {
        left: Box::new(union_plan),
        right: Box::new(c),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("uk1").eq(col("c_k1"))),
        schema: union_schema.merge(&c_schema),
    });
    let u1 = PhysicalPlanner::new(&cfg_1w, &catalog)
        .plan_for_workers(&union_join, 1)
        .unwrap();
    let u4 = PhysicalPlanner::new(&cfg_4w_no_bcast, &catalog)
        .plan_for_workers(&union_join, 4)
        .unwrap();
    verify_plan_layouts(&u4, 4, &catalog).unwrap();
    assert_eq!(
        count_exchanges(&u4),
        (0, 4),
        "Union must forward k1 into Join+Agg branches and intersect hash classes to eliminate parent exchange:\n{}",
        u4.display_tree()
    );
    let (ur1, _) = Coordinator::execute(&u1, &cfg_1w, &catalog).unwrap();
    let (ur4, _) = Coordinator::execute(&u4, &cfg_4w_no_bcast, &catalog).unwrap();
    assert_eq!(sorted_rows(&ur4), sorted_rows(&ur1));

    // Case 3: Aggregate single-phase preservation guard.
    // Input `a ⋈ b ON (k1, k2)` is already co-partitioned on `(k1, k2)`. When `Agg(GROUP BY k1,
    // k2)` receives parent preference `[k1]` that its already-partitioned input does not
    // satisfy (because `a_k1` is skewed/low-NDV via explicit stats or `Join` refused
    // narrowing), `Agg` must stay single-phase `HashAgg(Single)` instead of regressing to
    // `Partial -> Exchange -> Final`.
    struct SkewedK1;
    impl goose_ir::StatisticsProvider for SkewedK1 {
        fn table_stats(&self, _: &str) -> Option<goose_ir::stats::TableStatistics> {
            Some(goose_ir::stats::TableStatistics {
                num_rows: Some(goose_ir::stats::Estimate::Exact {
                    value: 5120,
                    source: goose_ir::stats::Provenance::Catalog,
                }),
                total_byte_size: None,
            })
        }
        fn column_stats(&self, _: &str, col: &str) -> Option<goose_ir::stats::ColumnStatistics> {
            if col.ends_with("_k1") {
                Some(goose_ir::stats::ColumnStatistics {
                    distinct_count: Some(goose_ir::stats::Estimate::Exact {
                        value: 16,
                        source: goose_ir::stats::Provenance::Catalog,
                    }),
                    ..Default::default()
                })
            } else {
                None
            }
        }
    }
    let ab2 = L::Join {
        left: Box::new(a.clone()),
        right: Box::new(L::TableScan(TableScanSpec::new(
            "tb",
            catalog["tb"].schema().clone(),
        ))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: goose_ir::join_condition(
            vec![(col("a_k1"), col("b_k1")), (col("a_k2"), col("b_k2"))],
            None,
        ),
        schema: a.schema().merge(catalog["tb"].schema()),
    };
    let agg_schema = Schema::new(vec![
        Field::new("a_k1", DataType::Int64, true),
        Field::new("a_k2", DataType::Int64, true),
        Field::new("sum_v", DataType::Int64, true),
    ]);
    let agg_on_join = L::Aggregate {
        input: Box::new(ab2),
        group_exprs: vec![col("a_k1"), col("a_k2")],
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::Sum,
            args: vec![col("a_v")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        }],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: agg_schema.clone(),
    };
    let outer_join = goose_ir::test_support::bind_test_plan(L::Join {
        left: Box::new(agg_on_join),
        right: Box::new(L::TableScan(TableScanSpec::new(
            "tc",
            catalog["tc"].schema().clone(),
        ))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("a_k1").eq(col("c_k1"))),
        schema: agg_schema.merge(catalog["tc"].schema()),
    });
    let s4 = PhysicalPlanner::new_with_stats(&cfg_4w_no_bcast, &catalog, Some(&SkewedK1))
        .plan_for_workers(&outer_join, 4)
        .unwrap();
    verify_plan_layouts(&s4, 4, &catalog).unwrap();
    let mut agg_modes = Vec::new();
    s4.visit(&mut |n| {
        if let P::HashAgg { mode, .. } = n {
            agg_modes.push(mode.clone());
        }
    });
    assert_eq!(
        agg_modes,
        vec![HashAggMode::Single],
        "Aggregate whose input is already Hash([k1, k2]) must stay Single when k1 narrowing is rejected:\n{}",
        s4.display_tree()
    );

    // Case 4: RightSemi outputs `r_schema` directly (slots `0..r_schema.len()`), so parent
    // preference on `b_k1` must map onto the right join key rather than left slot 0.
    let rs_schema = catalog["tb"].schema().clone();
    let rs_inner = L::Join {
        left: Box::new(a),
        right: Box::new(L::TableScan(TableScanSpec::new("tb", rs_schema.clone()))),
        kind: goose_ir::JoinKind::Regular(JoinType::RightSemi),
        condition: goose_ir::join_condition(
            vec![(col("a_k1"), col("b_k1")), (col("a_k2"), col("b_k2"))],
            None,
        ),
        schema: rs_schema.clone(),
    };
    let rs_top = goose_ir::test_support::bind_test_plan(L::Join {
        left: Box::new(rs_inner),
        right: Box::new(L::TableScan(TableScanSpec::new(
            "tc",
            catalog["tc"].schema().clone(),
        ))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("b_k1").eq(col("c_k1"))),
        schema: rs_schema.merge(catalog["tc"].schema()),
    });
    let rs4 = PhysicalPlanner::new(&cfg_4w_no_bcast, &catalog)
        .plan_for_workers(&rs_top, 4)
        .unwrap();
    verify_plan_layouts(&rs4, 4, &catalog).unwrap();
    assert_eq!(
        count_exchanges(&rs4),
        (0, 3),
        "RightSemi must map output slot 0 onto right key b_k1 and eliminate parent left Hash exchange:\n{}",
        rs4.display_tree()
    );
}
