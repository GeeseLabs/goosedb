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

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;

use super::super::stage_layout::Layouts;
use super::layout_test_workers::install;
use super::layout_test_workers::rows;
use super::layout_test_workers::with_workers;
use super::*;
use crate::planner::PhysicalPlan as P;

#[test]
fn single_and_sharded_join_preserves_every_matching_row() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("id", DataType::Int32, false),
    ]);
    let row = |i| vec![ScalarValue::Int32(1), ScalarValue::Int32(i)];
    let sharded: Vec<_> = (0..4).map(row).collect();
    let mut observations = vec![];
    for single_on_left in [false, true] {
        with_workers(4, &ExecutionConfig::default(), true, |local, layouts| {
            let single = install(local, layouts, &schema, &[row(99)], &Partitioning::Single);
            let shards = install(
                local,
                layouts,
                &schema,
                &sharded,
                &Partitioning::RoundRobin(4),
            );
            let (left, right, projection) = if single_on_left {
                (single, shards, (vec![], vec![0, 1]))
            } else {
                (shards, single, (vec![0, 1], vec![]))
            };
            let plan = P::HashJoin {
                left: Box::new(left),
                right: Box::new(right),
                join_type: JoinType::Inner,
                on: vec![(col("k"), col("k"))],
                filter: None,
                null_equals_null: vec![],
                build_side: Default::default(),
                schema: schema.clone(),
                output_projection: Some(projection),
            };
            let mut actual = rows(&local.execute(&plan, layouts, None).unwrap().0);
            actual.sort();
            observations.push(actual);
        })
    }
    assert_eq!(observations, [sharded.clone(), sharded]);
}

#[test]
fn mixed_join_layouts_preserve_matches_and_unmatched_rows() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("id", DataType::Int32, false),
    ]);
    let row = |k, id| vec![ScalarValue::Int32(k), ScalarValue::Int32(id)];
    let singleton = [row(1, 99), row(3, 88)];
    let shards = [row(1, 0), row(1, 1), row(1, 2), row(2, 3)];
    for kind in [
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ] {
        for single_left in [true, false] {
            let execute = |workers, peer: Partitioning| {
                with_workers(
                    workers,
                    &ExecutionConfig::default(),
                    true,
                    |local, layouts| {
                        let single =
                            install(local, layouts, &schema, &singleton, &Partitioning::Single);
                        let other = install(local, layouts, &schema, &shards, &peer);
                        let (left, right) = if single_left {
                            (single, other)
                        } else {
                            (other, single)
                        };
                        let fields = kind.output_columns(
                            schema.fields.clone(),
                            schema.fields.clone(),
                            |f| f.nullable = true,
                        );
                        let plan = P::HashJoin {
                            left: Box::new(left),
                            right: Box::new(right),
                            on: vec![(col("k"), col("k"))],
                            join_type: kind,
                            filter: None,
                            null_equals_null: vec![],
                            build_side: Default::default(),
                            output_projection: None,
                            schema: Schema::new(fields),
                        };
                        let mut result = rows(&local.execute(&plan, layouts, None).unwrap().0);
                        result.sort();
                        result
                    },
                )
            };
            let expected = execute(1, Partitioning::Single);
            for peer in [
                Partitioning::RoundRobin(4),
                Partitioning::Hash(vec![col("k")], 4),
                Partitioning::Broadcast,
            ] {
                assert_eq!(
                    execute(4, peer.clone()),
                    expected,
                    "{kind:?} single_left={single_left} peer={peer:?}"
                );
            }
        }
    }
}

#[test]
fn exposed_single_after_graph_compilation_is_examined_and_repaired() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int32, false)]);
    let row = vec![ScalarValue::Int32(7)];
    with_workers(4, &ExecutionConfig::default(), true, |local, _| {
        let mut layouts = Layouts::strict(None, 1);
        let single = install(
            local,
            &layouts,
            &schema,
            std::slice::from_ref(&row),
            &Partitioning::Single,
        );
        let single = P::Filter {
            predicate: goose_ir::lit(true),
            input: Box::new(single),
        };
        let sharded = install(
            local,
            &layouts,
            &schema,
            &vec![row.clone(); 4],
            &Partitioning::RoundRobin(4),
        );
        let mut plan = P::HashJoin {
            left: Box::new(single),
            right: Box::new(sharded),
            join_type: JoinType::Inner,
            on: vec![(col("k"), col("k"))],
            filter: None,
            null_equals_null: vec![],
            build_side: Default::default(),
            output_projection: Some((vec![0], vec![])),
            schema: schema.clone(),
        };
        // Start at the prepared fragment, after the compiler's gather pass.
        let err = layouts
            .check_fragment(&mut plan, 4, local.state, &mut |_, _, _, _| {
                panic!("debug dispatched")
            })
            .unwrap_err();
        assert!(err.message.starts_with("Join requires"));
        layouts.reject = false;
        let mut repairs = 0;
        layouts
            .check_fragment(
                &mut plan,
                4,
                local.state,
                &mut |p, id, part, track_null_key| {
                    repairs += 1;
                    local.dispatch(p, Some((id, part, track_null_key)), None)?;
                    Ok(())
                },
            )
            .unwrap();
        assert!(repairs > 0);
        assert_eq!(
            rows(&local.dispatch(&plan, None, None).unwrap().0),
            vec![row; 4]
        );
    });
}
