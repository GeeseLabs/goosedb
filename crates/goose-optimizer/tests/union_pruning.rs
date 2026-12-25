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

//! Pure-IR regression tests for `ProjectionPruning` on `LogicalPlan::Union` when
//! discarded slots have duplicate `ColumnId`s or colliding legacy names.

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::count_star;
use goose_ir::next_column_id;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::ProjectionPruning;

fn bound(name: &str, dt: DataType, nullable: bool) -> Field {
    Field::new(name, dt, nullable).with_id(next_column_id())
}

#[test]
fn union_pruning_ignores_conflicting_keys_in_discarded_slots() {
    let out_keep = bound("k", DataType::Int32, false);
    let out_d1 = bound("d1", DataType::Utf8, true);
    let out_d2 = bound("d2", DataType::Utf8, true);
    let union_schema = Schema::new(vec![out_keep.clone(), out_d1, out_d2]);

    // Branch 0: clean unique keys.
    let b0_schema = Schema::new(vec![
        bound("k", DataType::Int32, false),
        bound("a", DataType::Utf8, true),
        bound("b", DataType::Utf8, true),
    ]);
    // Branch 1: duplicate ColumnId in discarded slots 1 & 2.
    let dup_id = next_column_id();
    let b1_schema = Schema::new(vec![
        bound("k", DataType::Int32, false),
        Field::new("x", DataType::Utf8, true).with_id(dup_id),
        Field::new("x", DataType::Utf8, true).with_id(dup_id),
    ]);
    // Branch 2: unbound duplicate legacy name in discarded slots 1 & 2.
    let b2_schema = Schema::new(vec![
        bound("k", DataType::Int32, false),
        Field::new("dup_name", DataType::Utf8, true),
        Field::new("dup_name", DataType::Utf8, true),
    ]);

    let union_plan = LogicalPlan::Union {
        inputs: vec![
            LogicalPlan::TableScan(TableScanSpec::new("t0", b0_schema)),
            LogicalPlan::TableScan(TableScanSpec::new("t1", b1_schema)),
            LogicalPlan::TableScan(TableScanSpec::new("t2", b2_schema)),
        ],
        schema: union_schema.clone(),
    };
    let root = LogicalPlan::Project {
        input: Box::new(union_plan),
        exprs: vec![col_ref(&out_keep)],
        schema: Schema::new(vec![out_keep]),
    };

    let (pruned, changed) = ProjectionPruning::new().optimize(root).unwrap();
    assert!(changed, "expected Union to narrow to slot 0");
    let LogicalPlan::Project { input, .. } = &pruned else {
        panic!("expected Project above Union");
    };
    let LogicalPlan::Union { inputs, schema } = input.as_ref() else {
        panic!("expected Union");
    };
    assert_eq!(schema.len(), 1);
    assert_eq!(inputs.len(), 3);
    for (idx, branch) in inputs.iter().enumerate() {
        assert_eq!(
            branch.schema().len(),
            1,
            "branch {idx} should be narrowed to 1 column"
        );
    }
    let (_, changed_again) = ProjectionPruning::new().optimize(pruned).unwrap();
    assert!(!changed_again, "Union pruning must be idempotent");
}

#[test]
fn union_count_star_picks_narrowest_unambiguous_slot() {
    // Slot 0 is narrowest (Boolean), but branch 1 has a duplicate ColumnId on slots 0 & 2.
    // Slot 1 (Int32) is unambiguous across the union schema and both branches.
    let out_flag = bound("flag", DataType::Boolean, false);
    let out_id = bound("id", DataType::Int32, false);
    let out_extra = bound("extra", DataType::Boolean, false);
    let union_schema = Schema::new(vec![out_flag, out_id.clone(), out_extra]);

    let b0_schema = Schema::new(vec![
        bound("flag", DataType::Boolean, false),
        bound("id", DataType::Int32, false),
        bound("extra", DataType::Boolean, false),
    ]);
    let dup_flag_id = next_column_id();
    let b1_schema = Schema::new(vec![
        Field::new("flag", DataType::Boolean, false).with_id(dup_flag_id),
        bound("id", DataType::Int32, false),
        Field::new("flag", DataType::Boolean, false).with_id(dup_flag_id),
    ]);

    let union_plan = LogicalPlan::Union {
        inputs: vec![
            LogicalPlan::TableScan(TableScanSpec::new("t0", b0_schema)),
            LogicalPlan::TableScan(TableScanSpec::new("t1", b1_schema)),
        ],
        schema: union_schema,
    };
    let count_field = bound("cnt", DataType::Int64, false);
    let root = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(union_plan),
        group_exprs: vec![],
        grouping_sets: vec![],
        aggr_exprs: vec![count_star()],
        schema: Schema::new(vec![count_field]),
    };

    let (pruned, changed) = ProjectionPruning::new().optimize(root).unwrap();
    assert!(changed, "expected COUNT(*) Union to narrow to slot 1");
    let LogicalPlan::Aggregate { input, .. } = &pruned else {
        panic!("expected Aggregate");
    };
    let LogicalPlan::Union { inputs, schema } = input.as_ref() else {
        panic!("expected Union");
    };
    assert_eq!(schema.fields, vec![out_id]);
    assert!(inputs.iter().all(|b| b.schema().len() == 1));
    let (_, changed_again) = ProjectionPruning::new().optimize(pruned).unwrap();
    assert!(!changed_again, "COUNT(*) Union pruning must be idempotent");
}

#[test]
fn union_pruning_refuses_when_kept_slot_is_ambiguous() {
    let out_keep = bound("k", DataType::Int32, false);
    let out_drop = bound("drop", DataType::Int32, false);
    let union_schema = Schema::new(vec![out_keep.clone(), out_drop]);

    let dup_id = ColumnId(99_999);
    let b0_schema = Schema::new(vec![
        Field::new("k", DataType::Int32, false).with_id(dup_id),
        Field::new("k", DataType::Int32, false).with_id(dup_id),
    ]);
    let b1_schema = Schema::new(vec![
        bound("k", DataType::Int32, false),
        bound("drop", DataType::Int32, false),
    ]);

    let union_plan = LogicalPlan::Union {
        inputs: vec![
            LogicalPlan::TableScan(TableScanSpec::new("t0", b0_schema)),
            LogicalPlan::TableScan(TableScanSpec::new("t1", b1_schema)),
        ],
        schema: union_schema,
    };
    let root = LogicalPlan::Project {
        input: Box::new(union_plan),
        exprs: vec![col_ref(&out_keep)],
        schema: Schema::new(vec![out_keep]),
    };

    let (pruned, changed) = ProjectionPruning::new().optimize(root).unwrap();
    assert!(!changed, "ambiguous kept slot must not narrow Union");
    let LogicalPlan::Project { input, .. } = &pruned else {
        panic!("expected Project");
    };
    let LogicalPlan::Union { schema, .. } = input.as_ref() else {
        panic!("expected Union");
    };
    assert_eq!(schema.len(), 2);
}
