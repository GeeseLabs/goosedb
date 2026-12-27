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
use goose_optimizer::test_utils::MockStats;
use goose_optimizer::test_utils::count_nodes;
use goose_optimizer::test_utils::inner_join;
use goose_optimizer::test_utils::intersect_inputs::*;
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
    let (optimized, changed) = IntersectInputs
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
        IntersectInputs
            .optimize_with_stats(intersect_distinct.clone(), None)
            .unwrap()
            .0,
        intersect_distinct
    );
    // Many sales per item: grouping `sales` by its join key below the join is cheaper.
    let large = MockStats::rows([("sales", 40_000), ("items", 100)]).with_ndvs(ndvs);
    assert!(
        !IntersectInputs
            .optimize_with_stats(intersect_distinct.clone(), Some(&large))
            .unwrap()
            .1
    );
    let (opt, changed) = IntersectInputs
        .optimize_with_stats(intersect_distinct, Some(&stats))
        .unwrap();
    assert!(changed);
    assert_eq!(count_nodes(&opt, LogicalPlan::is_distinct_aggregate), 1);
    assert!(matches!(opt, LogicalPlan::Project { .. }));
    assert!(
        !IntersectInputs
            .optimize_with_stats(opt, Some(&stats))
            .unwrap()
            .1
    );

    // EXCEPT (LeftAnti): left is NOT shrunk by IntersectInputs.
    let except_distinct = intersect_plan(sale_tags, domain, JoinType::LeftAnti, true);
    let (opt_except, changed_except) = IntersectInputs
        .optimize_with_stats(except_distinct.clone(), Some(&stats))
        .unwrap();
    assert!(!changed_except);
    assert_eq!(opt_except, except_distinct);
}
