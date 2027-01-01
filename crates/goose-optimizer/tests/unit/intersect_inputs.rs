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

use goose_ir::BinaryOp;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::col_ref;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::EagerDistinctPushdown;
use goose_optimizer::test_utils::MockStats;
use goose_optimizer::test_utils::count_nodes;
use goose_optimizer::test_utils::inner_join;
use goose_optimizer::test_utils::project;
use goose_optimizer::test_utils::scan;

fn intersect_plan(
    left: LogicalPlan,
    right: LogicalPlan,
    join_type: JoinType,
    distinct: bool,
) -> LogicalPlan {
    let ls = left.schema();
    let rs = right.schema();
    let join = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: JoinKind::Regular(join_type),
        condition: Some(binary(
            col_ref(ls.field(0)),
            BinaryOp::IsNotDistinctFrom,
            col_ref(rs.field(0)),
        )),
        schema: ls,
    };
    if distinct {
        LogicalPlan::distinct(join)
    } else {
        join
    }
}

#[test]
fn unknown_tuple_domain_keeps_the_original_input() {
    // Catalog statistics exist for the fact but not the projected dimension.
    let stats = MockStats::rows([("sales", 40_000)]);
    let projected = project(
        inner_join(
            scan("sales", &["sku"]),
            scan("items", &["id", "tag"]),
            vec![(col("sku"), col("id"))],
        ),
        vec![col("tag")],
    );
    let plan = intersect_plan(projected.clone(), projected, JoinType::LeftSemi, true);
    let (optimized, changed) = EagerDistinctPushdown
        .optimize_with_stats(plan.clone(), Some(&stats))
        .unwrap();
    assert!(!changed);
    assert_eq!(optimized, plan);
}

#[test]
fn only_shrinks_repetitive_inputs_of_distinct_intersections() {
    let ndvs = [("sales", "sku", 100), ("items", "id", 100)];
    let stats = MockStats::rows([("sales", 1_000), ("items", 100)]).with_ndvs(ndvs);
    let sale_tags = project(
        inner_join(
            scan("sales", &["sku"]),
            scan("items", &["id", "tag"]),
            vec![(col("sku"), col("id"))],
        ),
        vec![col("tag")],
    );
    let domain = scan("items", &["tag"]);
    // Distinct INTERSECT (LeftSemi under Aggregate(distinct)): shrinks repetitive left & drops
    // outer distinct.
    let intersect_distinct =
        intersect_plan(sale_tags.clone(), domain.clone(), JoinType::LeftSemi, true);
    assert_eq!(
        EagerDistinctPushdown
            .optimize_with_stats(intersect_distinct.clone(), None)
            .unwrap()
            .0,
        intersect_distinct
    );
    // Many sales per item: EagerDistinctPushdown shrinks the repetitive INTERSECT input and
    // pushes DISTINCT below the fact-dimension join in one pass.
    let large = MockStats::rows([("sales", 40_000), ("items", 100)]).with_ndvs(ndvs);
    let (opt_large, changed_large) = EagerDistinctPushdown
        .optimize_with_stats(intersect_distinct.clone(), Some(&large))
        .unwrap();
    assert!(changed_large);
    assert!(
        count_nodes(&opt_large, LogicalPlan::is_distinct_aggregate) >= 1,
        "expected distinct deduplication on large INTERSECT arm:\n{}",
        opt_large.display_tree()
    );
    let (opt, changed) = EagerDistinctPushdown
        .optimize_with_stats(intersect_distinct, Some(&stats))
        .unwrap();
    assert!(changed);
    assert!(count_nodes(&opt, LogicalPlan::is_distinct_aggregate) >= 1);
    assert!(matches!(opt, LogicalPlan::Project { .. }));
    assert!(
        !EagerDistinctPushdown
            .optimize_with_stats(opt, Some(&stats))
            .unwrap()
            .1
    );

    // EXCEPT (LeftAnti): left is NOT shrunk by EagerDistinctPushdown's INTERSECT rewrite.
    let except_distinct = intersect_plan(sale_tags, domain, JoinType::LeftAnti, true);
    let (opt_except, changed_except) = EagerDistinctPushdown
        .optimize_with_stats(except_distinct.clone(), Some(&stats))
        .unwrap();
    assert!(!changed_except);
    assert_eq!(opt_except, except_distinct);
}

#[test]
fn optimizer_pushes_distinct_below_both_fact_dim_intersect_arms() {
    let ndvs = [
        ("ss", "ss_sku", 204_000),
        ("cs", "cs_sku", 204_000),
        ("item", "id", 204_000),
        ("item", "tag", 50_000),
    ];
    let stats = MockStats::rows([("ss", 100_000_000), ("cs", 50_000_000), ("item", 204_000)])
        .with_ndvs(ndvs);
    let arm = |fact: &str, fk: &str| {
        project(
            inner_join(
                scan(fact, &[fk]),
                scan("item", &["id", "tag"]),
                vec![(col(fk), col("id"))],
            ),
            vec![col("tag")],
        )
    };
    let plan = goose_ir::test_support::bind_test_plan(intersect_plan(
        arm("ss", "ss_sku"),
        arm("cs", "cs_sku"),
        JoinType::LeftSemi,
        true,
    ));
    let optimized = goose_optimizer::Optimizer::new()
        .optimize_with_stats(plan, Some(&stats))
        .unwrap();
    let tree = optimized.display_tree();
    // Both fact-dimension arms must shrink before the top-level intersection (either by
    // pushing DISTINCT below the fact-item join or converting item ⋈ fact to LeftSemi).
    assert!(
        count_nodes(&optimized, LogicalPlan::is_distinct_aggregate) >= 2,
        "expected both INTERSECT arms to have distinct deduplication:\n{tree}"
    );
    assert_eq!(
        count_nodes(&optimized, |p| matches!(
            p,
            LogicalPlan::Join {
                kind: JoinKind::Regular(JoinType::Inner),
                ..
            }
        )),
        0,
        "expected neither fact-item arm to retain an unreduced Inner join:\n{tree}"
    );
}
