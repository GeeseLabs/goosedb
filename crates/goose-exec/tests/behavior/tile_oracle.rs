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

//! Seeded metamorphic tests for the public fusion limit. Use an independent
//! scalar model as well as isolated steps so a shared kernel bug is visible.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::HashAggMode;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::ScalarValue::Int64;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::cast;
use goose_ir::col_ref;
use goose_ir::count_star;
use goose_ir::lit;
use goose_ir::scalar_fn;
use goose_ir::sum;
use goose_test_kit::fixtures::batches_to_rows;
use goose_vector::AlignedBuffer;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

type Rows = Vec<Vec<ScalarValue>>;
pub(super) type Catalog = HashMap<String, Arc<dyn TableSource>>;

fn run(
    plan: &PhysicalPlan,
    tables: &Catalog,
    size: usize,
    max: usize,
    spill: bool,
) -> Result<(Rows, u64), ErrorCode> {
    let pool = MemoryPool::new(if spill { 1 << 20 } else { 64 << 20 });
    let mut cfg = ExecutionConfig::default()
        .with_batch_size(size)
        .with_num_drivers(1);
    cfg.max_fused_steps = max;
    let dir = spill.then(|| tempfile::tempdir().unwrap());
    let result = {
        let mut ctx = ExecutionContext::local(&cfg, tables).with_memory_pool(pool.clone());
        if let Some(d) = &dir {
            let disk: Arc<dyn goose_vector::SpillRuntime> =
                Arc::new(goose_io::DiskSpillRuntime::new(d.path().to_path_buf()));
            ctx.spill_runtime = Some(disk.clone());
            let stream =
                goose_exec::execute_physical_plan_stream(plan, &ctx).map_err(|err| err.code)?;
            let mut rows = Vec::new();
            for batch in stream {
                rows.extend(batches_to_rows(&[batch.map_err(|err| err.code)?]));
            }
            Ok((rows, disk.bytes_spilled()))
        } else {
            execute_physical_plan(plan, &ctx)
                .map(|(batches, profile)| {
                    let spilled = profile
                        .root
                        .unwrap()
                        .sum_metric(|n| n.metrics.spilled_bytes);
                    (batches_to_rows(&batches), spilled)
                })
                .map_err(|err| err.code)
        }
    };
    assert_eq!(pool.reserved_bytes(), 0);
    result
}

fn identical(mut expected: Rows, mut got: Rows, seed: u64) {
    expected.sort_unstable();
    got.sort_unstable();
    assert_eq!(expected.len(), got.len(), "seed={seed}");
    for (a, b) in expected.iter().zip(&got) {
        assert_eq!(a.len(), b.len());
        assert!(
            a.iter().zip(b).all(|(x, y)| x.bitwise_eq(y)),
            "seed={seed}: {a:?} vs {b:?}"
        );
    }
}

pub(super) fn group(
    input: PhysicalPlan,
    key: goose_ir::Expr,
    value: goose_ir::Expr,
) -> PhysicalPlan {
    let args = vec![sum(value), count_star()];
    let schema = Schema::from_fields(
        std::iter::once(Field::new("g", key.get_type(), false)).chain(
            args.iter()
                .enumerate()
                .map(|(i, x)| Field::nullable(format!("a{i}"), x.get_type())),
        ),
    )
    .with_global_ids();
    PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(input),
        group_exprs: vec![key],
        aggr_exprs: args,
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Single,
        schema,
    }
}

#[test]
fn seeded_dictionary_join_residual_and_aggregate_match_a_scalar_model() {
    let src = Schema::from_fields([
        Field::nullable("fk", DataType::Int64),
        Field::new("row", DataType::Int64, false),
    ])
    .with_global_ids();
    let dim = Schema::from_fields([
        Field::new("id", DataType::Int64, false),
        Field::new("link", DataType::Int64, false),
    ])
    .with_global_ids();
    let weights = Schema::from_fields([
        Field::new("wk", DataType::Int64, false),
        Field::new("weight", DataType::Int64, false),
    ])
    .with_global_ids();
    let domain = (0..=9)
        .map(|i| {
            if i == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                Int64(i)
            }
        })
        .collect::<Vec<_>>();
    for seed in 0..32u64 {
        let mut rng = seed + 1;
        let mut draw = || {
            rng = rng
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (rng >> 32) as usize
        };
        let n = [63, 64, 65, 127, 129, 257, 513, 1031][seed as usize % 8];
        let size = [7, 31, 63, 64, 65, 99, 129, 513][draw() % 8];
        let copies = 1 + draw() % 4;
        let cutoff = (draw() % 9) as i64;
        let codes = (0..n).map(|_| (draw() % 10) as u32).collect::<Vec<_>>();
        let keys = if seed & 1 == 0 {
            Vector::from_dictionary(
                AlignedBuffer::from_fn(n, |i| codes[i]),
                Vector::from_scalars(&DataType::Int64, &domain).unwrap(),
                None,
            )
            .unwrap()
        } else {
            Vector::from_scalars(
                &DataType::Int64,
                &codes
                    .iter()
                    .map(|&c| domain[c as usize].clone())
                    .collect::<Vec<_>>(),
            )
            .unwrap()
        };
        let ids = Vector::from_scalars(
            &DataType::Int64,
            &(0..n as i64).map(Int64).collect::<Vec<_>>(),
        )
        .unwrap();
        let data = RowVector::new(Arc::new(src.clone()), vec![keys, ids]).unwrap();
        let tables = HashMap::from([(
            "fact".to_owned(),
            Arc::new(MemoryTableSource::new("fact", src.clone(), vec![data]))
                as Arc<dyn TableSource>,
        )]);
        let scan = PhysicalPlan::Scan {
            spec: TableScanSpec::new("fact", src.clone()),
        };
        let fk = col_ref(src.field(0));
        let id = col_ref(src.field(1));
        let first = PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Filter {
                input: Box::new(scan),
                predicate: fk.clone().gt(lit(cutoff)),
            }),
            right: Box::new(PhysicalPlan::Values {
                schema: dim.clone(),
                rows: (1..=8).map(|i| vec![Int64(i), Int64(i * 13)]).collect(),
            }),
            build_side: Default::default(),
            join_type: JoinType::Inner,
            on: vec![(fk, col_ref(dim.field(0)))],
            null_equals_null: vec![false],
            filter: None,
            schema: src.merge(&dim),
            output_projection: None,
        };
        let weight = col_ref(weights.field(1));
        let second = PhysicalPlan::HashJoin {
            schema: Schema::new(JoinType::Left.output_columns(
                first.schema().fields.to_vec(),
                weights.fields.iter().cloned(),
                |f| f.nullable = true,
            )),
            left: Box::new(first),
            right: Box::new(PhysicalPlan::Values {
                schema: weights.clone(),
                rows: (1..=7)
                    .flat_map(|i| {
                        (0..copies as i64).map(move |w| vec![Int64(i * 13), Int64(i + w)])
                    })
                    .collect(),
            }),
            build_side: Default::default(),
            join_type: JoinType::Left,
            on: vec![(col_ref(dim.field(1)), col_ref(weights.field(0)))],
            null_equals_null: vec![false],
            filter: Some(
                weight
                    .clone()
                    .gt(binary(id.clone(), BinaryOp::Mod, lit(9_i64))),
            ),
            output_projection: None,
        };
        let key = binary(id.clone(), BinaryOp::Mod, lit(17_i64));
        let plan = group(second, key, weight + id);
        let mut expected = BTreeMap::<i64, (Option<i64>, i64)>::new();
        for (i, k) in codes.iter().enumerate() {
            let i = i as i64;
            let k = i64::from(*k);
            if k <= cutoff || k > 8 {
                continue;
            }
            let (sum, count) = expected.entry(i % 17).or_default();
            let mut matches = 0;
            for w in k..k + copies as i64 {
                if k <= 7 && w > i % 9 {
                    matches += 1;
                    *sum = Some(sum.unwrap_or(0) + w + i);
                }
            }
            *count += matches.max(1);
        }
        let expected = expected
            .into_iter()
            .map(|(k, (s, n))| {
                vec![
                    Int64(k),
                    s.map_or(ScalarValue::Null(DataType::Int64), Int64),
                    Int64(n),
                ]
            })
            .collect::<Vec<_>>();
        let isolated = run(&plan, &tables, size, 1, false).unwrap().0;
        identical(expected, isolated.clone(), seed);
        identical(
            isolated,
            run(&plan, &tables, size, usize::MAX, false).unwrap().0,
            seed,
        );
    }
}

#[test]
fn sparse_eof_retains_the_last_live_row_at_register_and_page_boundaries() {
    let input = Schema::from_fields([Field::new("k", DataType::Int64, false)]).with_global_ids();
    let k = col_ref(input.field(0));
    let tables = Catalog::new();
    for n in [
        0_i64, 1, 2, 31, 32, 33, 63, 64, 65, 127, 128, 129, 1023, 1024, 1025, 4095, 4096, 4097,
    ] {
        // Keep a few rows in each block and always retain the final lane.
        // Rows before the tail must precede it even after a ring drain.
        let plan = PhysicalPlan::Project {
            input: Box::new(PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Values {
                    schema: input.clone(),
                    rows: (0..n).map(|i| vec![Int64(i)]).collect(),
                }),
                predicate: (k.clone() % lit(17_i64))
                    .eq(lit(0_i64))
                    .or(k.clone().eq(lit(n - 1))),
            }),
            exprs: vec![k.clone() * lit(7_i64) + lit(5_i64)],
            schema: Schema::from_fields([Field::new("out", DataType::Int64, false)])
                .with_global_ids(),
        };
        let expected: Rows = (0..n)
            .filter(|i| i % 17 == 0 || *i == n - 1)
            .map(|i| vec![Int64(i * 7 + 5)])
            .collect();
        for limit in [1, usize::MAX] {
            assert_eq!(
                run(&plan, &tables, 4096, limit, false).unwrap().0,
                expected,
                "n={n}, limit={limit}"
            );
        }
    }
}

#[test]
fn live_and_short_circuited_faults_use_the_right_lane_of_the_second_tile() {
    let s = Schema::from_fields([
        Field::new("bad", DataType::Int64, false),
        Field::new("text", DataType::Utf8, false),
        Field::new("guard", DataType::Int64, true),
    ])
    .with_global_ids();
    let bad = col_ref(s.field(0));
    let guarded = bad.clone().eq(lit(1_i64));
    let tables = Catalog::new();
    for lane in [0, 31, 63] {
        let input = PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Values {
                schema: s.clone(),
                rows: (0..129)
                    .map(|i| {
                        if i == 64 + lane {
                            vec![Int64(1), ScalarValue::Utf8("oops".into()), Int64(23)]
                        } else {
                            vec![
                                Int64(0),
                                ScalarValue::Utf8("7".into()),
                                ScalarValue::Null(DataType::Int64),
                            ]
                        }
                    })
                    .collect(),
            }),
            predicate: bad.clone().gte(lit(0_i64)),
        };
        let project = |expr, ty| PhysicalPlan::Project {
            input: Box::new(input.clone()),
            exprs: vec![expr],
            schema: Schema::from_fields([Field::new("result", ty, false)]).with_global_ids(),
        };
        for (fault, code, good) in [
            (lit(i64::MAX) + bad.clone(), ErrorCode::Overflow, i64::MAX),
            (
                binary(
                    lit(i64::MIN),
                    BinaryOp::IntDiv,
                    lit(1_i64) - bad.clone() * lit(2_i64),
                ),
                ErrorCode::Overflow,
                i64::MIN,
            ),
            (
                binary(lit(7_i64), BinaryOp::IntDiv, lit(1_i64) - bad.clone()),
                ErrorCode::DivisionByZero,
                7,
            ),
            (
                cast(col_ref(s.field(1)), DataType::Int64),
                ErrorCode::TypeMismatch,
                7,
            ),
        ] {
            let live = project(fault.clone(), DataType::Int64);
            let boolean = fault.clone().eq(lit(good));
            let case = Expr::Case {
                operand: None,
                when_then: vec![(guarded.clone(), lit(23_i64))],
                else_expr: Some(Box::new(fault.clone())),
                data_type: DataType::Int64,
            };
            let coalesce = scalar_fn(ScalarFunc::Coalesce, vec![col_ref(s.field(2)), fault]);
            for limit in [1, usize::MAX] {
                assert_eq!(
                    run(&live, &tables, 129, limit, false).unwrap_err(),
                    code,
                    "lane={lane}, limit={limit}"
                );
                for (expr, ty, normal, skipped) in [
                    (case.clone(), DataType::Int64, Int64(good), Int64(23)),
                    (coalesce.clone(), DataType::Int64, Int64(good), Int64(23)),
                    (
                        bad.clone().eq(lit(0_i64)).and(boolean.clone()),
                        DataType::Boolean,
                        ScalarValue::Boolean(true),
                        ScalarValue::Boolean(false),
                    ),
                    (
                        guarded.clone().or(boolean.clone()),
                        DataType::Boolean,
                        ScalarValue::Boolean(true),
                        ScalarValue::Boolean(true),
                    ),
                ] {
                    let plan = project(expr, ty);
                    let got = run(&plan, &tables, 129, limit, false).unwrap().0;
                    assert_eq!(got.len(), 129);
                    for (i, row) in got.iter().enumerate() {
                        assert_eq!(
                            row,
                            std::slice::from_ref(if i == 64 + lane { &skipped } else { &normal }),
                            "lane={lane}, limit={limit}, code={code:?}, row={i}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn ordered_limit_masks_faults_at_each_side_of_a_tile_boundary() {
    let s = Schema::from_fields([Field::new("k", DataType::Int64, false)]).with_global_ids();
    let k = col_ref(s.field(0));
    let sorted = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::Values {
            schema: s.clone(),
            rows: (0..400).rev().map(|i| vec![Int64(i)]).collect(),
        }),
        exprs: vec![SortExpr::new(k.clone(), true, false)],
    };
    let tables = Catalog::default();
    for size in [63, 64, 65, 192] {
        for n in [1, 63, 64, 65, 129] {
            for extra in [0, 1] {
                let plan = PhysicalPlan::Project {
                    input: Box::new(PhysicalPlan::Limit {
                        input: Box::new(sorted.clone()),
                        skip: 17,
                        fetch: Some(n + extra),
                    }),
                    exprs: vec![binary(
                        lit(97_i64),
                        BinaryOp::Mod,
                        lit(17 + n as i64) - k.clone(),
                    )],
                    schema: Schema::from_fields([Field::new("m", DataType::Int64, false)])
                        .with_global_ids(),
                };
                let isolated = run(&plan, &tables, size, 1, false);
                let fused = run(&plan, &tables, size, usize::MAX, false);
                if extra == 1 {
                    assert_eq!(isolated.unwrap_err(), ErrorCode::DivisionByZero);
                    assert_eq!(fused.unwrap_err(), ErrorCode::DivisionByZero);
                } else {
                    let expected = (1..=n as i64)
                        .rev()
                        .map(|i| vec![Int64(97 % i)])
                        .collect::<Vec<_>>();
                    assert_eq!(isolated.unwrap().0, expected);
                    assert_eq!(fused.unwrap().0, expected);
                }
            }
        }
    }
}

#[test]
fn forced_spill_commits_each_selected_lane_once_after_a_resize_denial() {
    let schema = Schema::from_fields([Field::new("i", DataType::Int64, false)]).with_global_ids();
    let batches = (0..96)
        .map(|page| {
            crate::rows::make_batch(
                &schema,
                vec![(0..512).map(|r| Int64(page * 512 + r)).collect()],
            )
        })
        .collect::<Vec<_>>();
    let tables = HashMap::from([(
        "input".to_owned(),
        Arc::new(MemoryTableSource::new("input", schema.clone(), batches)) as Arc<dyn TableSource>,
    )]);
    let i = col_ref(schema.field(0));
    let input = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("input", schema.clone()),
        }),
        predicate: binary(i.clone(), BinaryOp::Mod, lit(11_i64)).gt(lit(0_i64)),
    };
    let plan = group(
        input,
        binary(i.clone(), BinaryOp::Mod, lit(24_576_i64)),
        i + lit(3_i64),
    );
    let reference = run(&plan, &tables, 257, 1, false).unwrap().0;
    for max in [1, usize::MAX] {
        let (rows, spilled) = run(&plan, &tables, 257, max, true).unwrap();
        assert!(spilled > 0, "no physical spill with steps={max}");
        identical(reference.clone(), rows, 0);
    }
}

#[test]
fn high_cardinality_partial_switches_to_singletons_without_repeating_the_filter() {
    let schema = Schema::from_fields([Field::nullable("k", DataType::Int64)]).with_global_ids();
    let k = col_ref(schema.field(0));
    let output = Schema::from_fields([
        Field::nullable("key", DataType::Int64),
        Field::new("count", count_star().get_type(), false),
    ])
    .with_global_ids();
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("input", schema.clone()),
            }),
            predicate: binary(
                goose_ir::is_null(k.clone()),
                BinaryOp::Or,
                k.clone().gte(lit(0_i64)),
            ),
        }),
        group_exprs: vec![k],
        aggr_exprs: vec![count_star()],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Partial,
        schema: output,
    };
    let values = (0..16384)
        .map(|i| {
            // After switching to singletons, encounter NULL and zero in
            // the same tile. They must use different groups on resume.
            match i {
                16190 | 16192 => None,
                16191 => Some(0),
                _ if i % 17 == 0 => Some(-1),
                _ if i < 8192 => Some(i),
                _ => Some(42),
            }
        })
        .collect::<Vec<Option<i64>>>();
    let batches = values
        .chunks(257)
        .map(|part| {
            crate::rows::make_batch(
                &schema,
                vec![
                    part.iter()
                        .copied()
                        .map(|v| v.map_or(ScalarValue::Null(DataType::Int64), Int64))
                        .collect(),
                ],
            )
        })
        .collect();
    let tables = HashMap::from([(
        "input".to_string(),
        Arc::new(MemoryTableSource::new("input", schema, batches)) as Arc<dyn TableSource>,
    )]);
    let mut expected = BTreeMap::new();
    for i in values.iter().copied().filter(|i| i.is_none_or(|v| v >= 0)) {
        *expected.entry(i).or_insert(0i64) += 1;
    }
    for (max, budget) in [
        (1, 16 << 20),
        (usize::MAX, 16 << 20),
        (usize::MAX, 48 << 10),
    ] {
        let mut cfg = ExecutionConfig::default()
            .with_batch_size(257)
            .with_num_drivers(1);
        cfg.max_fused_steps = max;
        let pool = MemoryPool::new(budget);
        let mut actual = BTreeMap::new();
        let mut emitted = 0;
        {
            let ctx = ExecutionContext::local(&cfg, &tables).with_memory_pool(pool.clone());
            let stream = goose_exec::execute_physical_plan_stream(&plan, &ctx).unwrap();
            for batch in stream {
                let batch = batch.unwrap();
                assert!(
                    batch.active_rows() <= cfg.batch_size,
                    "partial output has {} rows",
                    batch.active_rows()
                );
                for row in batches_to_rows(&[batch]) {
                    let key = match row[0] {
                        Int64(k) => Some(k),
                        ScalarValue::Null(DataType::Int64) => None,
                        _ => panic!("unexpected key {row:?}"),
                    };
                    let Int64(count) = row[1] else {
                        panic!("unexpected partial {row:?}")
                    };
                    *actual.entry(key).or_insert(0i64) += count;
                    emitted += 1;
                }
            }
        }
        assert_eq!(actual, expected);
        if budget >= 16 << 20 {
            assert!(
                emitted > 14000,
                "late duplicates should bypass hashing, got {emitted} groups"
            );
        }
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn long_build_key_after_multiple_output_tiles_preserves_the_committed_prefix() {
    let probe =
        Schema::from_fields([Field::new("probe", DataType::Int64, false)]).with_global_ids();
    let build = Schema::from_fields([
        Field::new("bucket", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
    ])
    .with_global_ids();
    let label = |k| {
        ScalarValue::Utf8(match k {
            0 => "ok".into(),
            1 => "payload that no longer fits the inline group key".into(),
            _ => "tail".into(),
        })
    };
    let count = 17;
    let mut expected = BTreeMap::<ScalarValue, (i64, i64)>::new();
    let mut rows = Vec::new();
    for i in 0..390i64 {
        rows.push(vec![Int64(i)]);
        let k = match i {
            0..=149 => 0,
            150..=173 => 1,
            _ => 2,
        };
        for _ in 0..count {
            let item = expected.entry(label(k)).or_default();
            item.0 += i;
            item.1 += 1;
        }
    }
    let join = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Values {
            schema: probe.clone(),
            rows,
        }),
        right: Box::new(PhysicalPlan::Values {
            schema: build.clone(),
            rows: (0..390i64)
                .flat_map(|i| {
                    let k = match i {
                        0..=149 => 0,
                        150..=173 => 1,
                        _ => 2,
                    };
                    std::iter::repeat_n(vec![Int64(i), label(k)], count)
                })
                .collect(),
        }),
        build_side: Default::default(),
        join_type: JoinType::Inner,
        on: vec![(col_ref(probe.field(0)), col_ref(build.field(0)))],
        null_equals_null: vec![false],
        filter: None,
        schema: probe.merge(&build),
        output_projection: None,
    };
    let plan = group(join, col_ref(build.field(1)), col_ref(probe.field(0)));
    let expected = expected
        .into_iter()
        .map(|(k, (s, n))| vec![k, Int64(s), Int64(n)])
        .collect::<Vec<_>>();
    for size in [31, 64, 257, 512] {
        for max in [1, 2, usize::MAX] {
            identical(
                expected.clone(),
                run(&plan, &Catalog::new(), size, max, false).unwrap().0,
                size as u64,
            );
        }
    }
}

#[test]
fn full_join_distinguishes_dictionary_nulls_from_unvisited_build_rows() {
    use ScalarValue::Float64;
    check_dictionary_outer(
        DataType::Int64,
        [Int64(1), Int64(2), Int64(3)],
        [0, 1, 2, 3, 4].map(Int64),
    );
    // Equality canonicalizes NaNs and both zeros, while the output columns
    // must keep their original payloads, including in the unmatched tail.
    check_dictionary_outer(
        DataType::Float64,
        [0.0, f64::NAN, f64::INFINITY].map(Float64),
        [
            -0.0,
            0.0,
            f64::from_bits(u64::MAX),
            f64::INFINITY,
            f64::NEG_INFINITY,
        ]
        .map(Float64),
    );
}

fn check_dictionary_outer(key_type: DataType, probe: [ScalarValue; 3], target: [ScalarValue; 5]) {
    let left = Schema::from_fields([
        Field::nullable("fk", key_type.clone()),
        Field::non_null("p", DataType::Int64),
    ])
    .with_global_ids();
    let right = Schema::from_fields([
        Field::nullable("dk", key_type.clone()),
        Field::non_null("q", DataType::Int64),
    ])
    .with_global_ids();
    let null = ScalarValue::Null(key_type.clone());
    let null_id = ScalarValue::Null(DataType::Int64);
    let [a, b, c] = probe;
    let domain = [null.clone(), a, b, c];
    let n = 151;
    let valid = (0..n).map(|i| i % 11 != 1).collect::<Vec<_>>();
    let keys = Vector::from_dictionary(
        AlignedBuffer::from_fn(n, |i| (i % 4) as u32),
        Vector::from_scalars(&key_type, &domain).unwrap(),
        Some(goose_vector::Bitmap::from_bools(&valid)),
    )
    .unwrap();
    let ids = Vector::from_scalars(
        &DataType::Int64,
        &(0..n as i64).map(Int64).collect::<Vec<_>>(),
    )
    .unwrap();
    let batch = RowVector::new(Arc::new(left.clone()), vec![keys, ids]).unwrap();
    let tables = HashMap::from([(
        "fact".to_string(),
        Arc::new(MemoryTableSource::new("fact", left.clone(), vec![batch])) as Arc<dyn TableSource>,
    )]);
    // Last row tests a rejected residual. An accepted build row rejected
    // by the final filter must not subsequently appear in the outer tail.
    let build = (0..139i64)
        .map(|j| {
            let k = if j < 131 {
                null.clone()
            } else {
                target[j as usize % target.len()].clone()
            };
            vec![k, Int64(j)]
        })
        .collect::<Vec<_>>();
    for null_safe in [false, true] {
        let p = col_ref(left.field(1));
        let q = col_ref(right.field(1));
        let join = PhysicalPlan::HashJoin {
            schema: Schema::new(JoinType::Full.output_columns(
                left.fields.to_vec(),
                right.fields.iter().cloned(),
                |f| f.nullable = true,
            )),
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("fact", left.clone()),
            }),
            right: Box::new(PhysicalPlan::Values {
                schema: right.clone(),
                rows: build.clone(),
            }),
            build_side: Default::default(),
            join_type: JoinType::Full,
            on: vec![(col_ref(left.field(0)), col_ref(right.field(0)))],
            null_equals_null: vec![null_safe],
            filter: Some(p.clone().gt(q)),
            output_projection: None,
        };
        let plan = PhysicalPlan::Filter {
            input: Box::new(join),
            predicate: binary(
                goose_ir::is_null(p.clone()),
                BinaryOp::Or,
                p.gt(lit(132_i64)),
            ),
        };
        let mut visited = vec![false; build.len()];
        let mut expected = Vec::new();
        for (i, &present) in valid.iter().enumerate() {
            let key = if present { &domain[i % 4] } else { &null };
            let mut matched = false;
            for (j, row) in build.iter().enumerate() {
                if j < i && *key == row[0] && (null_safe || *key != null) {
                    matched = true;
                    visited[j] = true;
                    if i > 132 {
                        expected.push(vec![
                            key.clone(),
                            Int64(i as i64),
                            row[0].clone(),
                            row[1].clone(),
                        ]);
                    }
                }
            }
            if !matched && i > 132 {
                expected.push(vec![
                    key.clone(),
                    Int64(i as i64),
                    null.clone(),
                    null_id.clone(),
                ]);
            }
        }
        for (i, row) in build.iter().enumerate() {
            if !visited[i] {
                expected.push(vec![
                    null.clone(),
                    null_id.clone(),
                    row[0].clone(),
                    row[1].clone(),
                ]);
            }
        }
        for size in [3, 63, 65, 256] {
            for max in [1, usize::MAX] {
                let got = run(&plan, &tables, size, max, false).unwrap();
                identical(expected.clone(), got.0, size as u64);
            }
        }
    }
}

#[test]
fn composite_probe_packs_build_and_source_columns_after_fanout() {
    let fact = Schema::from_fields([
        Field::non_null("fk", DataType::Int64),
        Field::non_null("b", DataType::Int64),
    ])
    .with_global_ids();
    let bridge = Schema::from_fields([
        Field::non_null("id", DataType::Int64),
        Field::nullable("a", DataType::Int64),
    ])
    .with_global_ids();
    let dim = Schema::from_fields([
        Field::non_null("a1", DataType::Int64),
        Field::non_null("b1", DataType::Int64),
        Field::non_null("v", DataType::Int64),
    ])
    .with_global_ids();
    let source = (0..131)
        .map(|i| vec![Int64(i % 5), Int64(i % 4)])
        .collect::<Rows>();
    for hi in [19, i64::MAX] {
        let lo = if hi == 19 { -7 } else { i64::MIN };
        let links = vec![
            vec![Int64(0), Int64(lo)],
            vec![Int64(0), Int64(hi)],
            vec![Int64(1), Int64(hi)],
            vec![Int64(2), ScalarValue::Null(DataType::Int64)],
            vec![Int64(3), Int64(23)],
            vec![Int64(4), Int64(lo)],
        ];
        let first = PhysicalPlan::HashJoin {
            schema: fact.merge(&bridge),
            left: Box::new(PhysicalPlan::Values {
                schema: fact.clone(),
                rows: source.clone(),
            }),
            right: Box::new(PhysicalPlan::Values {
                schema: bridge.clone(),
                rows: links.clone(),
            }),
            build_side: Default::default(),
            join_type: JoinType::Inner,
            on: vec![(col_ref(fact.field(0)), col_ref(bridge.field(0)))],
            null_equals_null: vec![false],
            filter: None,
            output_projection: None,
        };
        for (copies, bloom) in [(1, false), (3, false), (1, true), (3, true)] {
            // A constant second field occupies zero bits. Reject out-of-range
            // values there too. The larger domains also use the composite Bloom.
            let last = if bloom { 1025 } else { 1 };
            let target = [lo, hi]
                .into_iter()
                .flat_map(|a| {
                    (1..=last).filter(|&b| b == 1 || b > 3).flat_map(move |b| {
                        (0..copies).map(move |v| vec![Int64(a), Int64(b), Int64(b * 11 + v)])
                    })
                })
                .collect::<Rows>();
            let second = PhysicalPlan::HashJoin {
                schema: first.schema().merge(&dim),
                left: Box::new(first.clone()),
                right: Box::new(PhysicalPlan::Values {
                    schema: dim.clone(),
                    rows: target.clone(),
                }),
                build_side: Default::default(),
                join_type: JoinType::Inner,
                on: vec![
                    (col_ref(bridge.field(1)), col_ref(dim.field(0))),
                    (col_ref(fact.field(1)), col_ref(dim.field(1))),
                ],
                null_equals_null: vec![false, false],
                filter: None,
                output_projection: None,
            };
            let mut groups = BTreeMap::new();
            for row in &source {
                for link in links.iter().filter(|l| l[0] == row[0]) {
                    for d in target.iter().filter(|d| d[0] == link[1] && d[1] == row[1]) {
                        let Int64(v) = d[2] else { unreachable!() };
                        let (s, n) = groups.entry(row[0].clone()).or_insert((0, 0));
                        *s += v;
                        *n += 1;
                    }
                }
            }
            let expected = groups
                .into_iter()
                .map(|(k, (s, n))| vec![k, Int64(s), Int64(n)])
                .collect::<Rows>();
            let plan = group(second, col_ref(fact.field(0)), col_ref(dim.field(2)));
            for size in [7, 65, 257] {
                for max in [1, usize::MAX] {
                    let rows = run(&plan, &Catalog::new(), size, max, false).unwrap().0;
                    identical(expected.clone(), rows, size as u64);
                }
            }
        }
    }
}
