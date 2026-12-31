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

//! Checked DAG lowering, CPU tile execution and projection materialization.
//! Compare the direct register output to the ordinary evaluator before timing.

use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::hint::black_box;
use std::sync::Arc;

use goose_exec::expr_compile::CompiledProgram;
use goose_exec::expr_compile::ExprCompiler;
use goose_exec::test_utils::primitives::lane_ir::LaneLowerer;
use goose_exec::test_utils::primitives::lane_ir::LaneProgram;
use goose_exec::test_utils::primitives::lane_ir::Reg;
use goose_exec::test_utils::primitives::lane_ir::TILE_LANES;
use goose_exec::test_utils::primitives::lane_ir::TileRegisterFile;
use goose_exec::test_utils::primitives::lane_ir::eval_tile;
use goose_exec::test_utils::primitives::span::HostBatchView;
use goose_exec::test_utils::primitives::span::Wide128;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_vector::AlignedBuffer;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

#[derive(Clone, Copy, Debug)]
enum Case {
    Dense,
    Shared,
    Filter,
    Gather,
    GatherDict,
    GatherDecimal,
    GatherGuard,
    GatherShared,
    Dictionary,
    Guard,
    Ratio,
    Decimal,
}

const CASES: [Case; 12] = [
    Case::Dense,
    Case::Shared,
    Case::Filter,
    Case::Gather,
    Case::GatherDict,
    Case::GatherDecimal,
    Case::GatherGuard,
    Case::GatherShared,
    Case::Dictionary,
    Case::Guard,
    Case::Ratio,
    Case::Decimal,
];

fn default_rows() -> usize {
    4096
}

fn input(case: Case, nullable: bool, n: usize) -> (RowVector, Option<Expr>, Expr) {
    let (a, b) = match case {
        Case::Decimal | Case::GatherDecimal => (DataType::Decimal(12, 2), DataType::Decimal(10, 1)),
        _ => (DataType::Int64, DataType::Int64),
    };
    let schema = Arc::new(Schema::from_fields([
        Field::new("x", a, nullable),
        Field::new("y", b, false),
    ]));
    // Vary both inputs even when Gather reads every eighth row.
    let code = |row: usize| ((row + row / 8) % 8) as u32;
    let column = |slot| {
        let ty = &schema.field(slot).data_type;
        let values: Vec<_> = (0..n)
            .map(|row| {
                if nullable && slot == 0 && row % 17 == 8 {
                    return ScalarValue::Null(ty.clone());
                }
                let value = if slot == 0 {
                    (row * 43 % 1024) as i64 - 512
                } else {
                    i64::from(code(row))
                };
                match ty {
                    DataType::Decimal(p, s) => ScalarValue::Decimal128(i128::from(value), *p, *s),
                    _ => ScalarValue::Int64(value),
                }
            })
            .collect();
        Vector::from_scalars(ty, &values).unwrap()
    };
    let rhs = if matches!(case, Case::Dictionary | Case::GatherDict) {
        Vector::from_dictionary(AlignedBuffer::from_fn(n, code), column(1).slice(0, 8), None)
            .unwrap()
    } else {
        column(1)
    };
    let mut batch = RowVector::new(schema.clone(), vec![column(0), rhs]).unwrap();
    if matches!(
        case,
        Case::Gather
            | Case::GatherDict
            | Case::GatherGuard
            | Case::GatherDecimal
            | Case::GatherShared
    ) {
        let rows = (0..n as u32).step_by(8).collect::<Vec<_>>();
        batch = batch.with_selection(SelectivityVector::from_sorted_u32_indices(n, &rows));
    }
    let x = col_ref(schema.field(0));
    let y = col_ref(schema.field(1));
    let filter = matches!(case, Case::Filter).then(|| y.clone().lt(lit(2i64)));
    let output = match case {
        Case::Shared | Case::GatherShared => {
            let s = x + y;
            s.clone() * s.clone() + s
        }
        Case::Guard | Case::GatherGuard => Expr::Case {
            operand: None,
            when_then: vec![(y.clone().lt(lit(1i64)), lit(-1i64))],
            else_expr: Some(Box::new(binary(x, BinaryOp::IntDiv, y))),
            data_type: DataType::Int64,
        },
        Case::Ratio => binary(x + lit(1i64 << 54), BinaryOp::Div, y + lit(1i64)),
        _ => x + y,
    };
    (batch, filter, output)
}

fn lower_program(
    schema: &Schema,
    filter: Option<&CompiledProgram>,
    output: &CompiledProgram,
) -> (LaneProgram, Reg) {
    let mut lowerer = LaneLowerer::new(schema);
    let result = lowerer
        .lower_checked(schema, filter, output)
        .expect("expected a lane program");
    (lowerer.finish(), result.reg)
}

fn bind(case: Case) -> (RowVector, Option<CompiledProgram>, CompiledProgram) {
    let (batch, filter, expr) = input(case, true, default_rows());
    let schema = &batch.schema;
    let predicate = filter
        .as_ref()
        .map(|p| ExprCompiler::compile_filter(p, schema, None).unwrap());
    let output = ExprCompiler::compile_one(&expr, schema, None).unwrap();
    (batch, predicate, output)
}

fn measure(time: bool, case: Case) {
    let (batch, predicate, output) = bind(case);
    let schema = &batch.schema;
    let (program, reg) = lower_program(schema, predicate.as_ref(), &output);
    let view = HostBatchView::from_row_vector(&batch, Some(&program.used_cols)).unwrap();
    if matches!(case, Case::Dictionary | Case::GatherDict) {
        assert!(view.cols_slice()[1].is_dictionary());
    }
    let mut regs = TileRegisterFile::for_program(&program);
    let active = predicate.as_ref().map(|p| p.eval_filter(&batch).unwrap());
    let expected = output
        .eval_one(&batch, active.as_ref().or(batch.selection.as_ref()))
        .unwrap();
    let rows = batch.active_rows();
    assert_eq!(view.active_len() as usize, rows);
    let eval = |base, regs: &mut TileRegisterFile| {
        let len = TILE_LANES.min(rows - base);
        // SAFETY: batch and view outlive this loop. The lowerer emits no stores,
        // and every input lane is in the active row range of the view.
        let tile = unsafe {
            eval_tile(
                &program,
                view.cols_slice(),
                &mut [],
                view.sel_slice(),
                base,
                len,
                regs,
            )
        };
        assert_eq!(tile.error_mask, 0);
        tile.active_mask
    };
    let mut checksum = DefaultHasher::new();
    let r = usize::from(reg.0);
    let mut indices = batch.active_indices();
    for base in (0..rows).step_by(TILE_LANES) {
        let mask = eval(base, &mut regs);
        let mut expected_mask = 0;
        for (i, row) in indices.by_ref().take(TILE_LANES).enumerate() {
            if active.as_ref().is_some_and(|s| !s.is_selected(row)) {
                continue;
            }
            expected_mask |= 1 << i;
            let value = expected.get_scalar(row);
            assert_eq!(regs.valid[r] & (1 << i) != 0, !value.is_null());
            let lo = regs.lo[r][i];
            match value {
                ScalarValue::Int64(x) => assert_eq!(lo as i64, x),
                ScalarValue::Float64(x) => assert_eq!(lo, x.to_bits()),
                ScalarValue::Decimal128(x, _, _) => {
                    assert_eq!(
                        Wide128 {
                            lo,
                            hi: regs.hi[r][i]
                        }
                        .to_i128(),
                        x
                    );
                }
                ScalarValue::Null(_) => {}
                _ => panic!("unexpected lane value {value:?}"),
            }
            row.hash(&mut checksum);
            value.hash(&mut checksum);
        }
        assert_eq!(mask, expected_mask);
    }
    assert_eq!(indices.next(), None);
    let h = checksum.finish();
    if !time {
        for phase in ["lower", "eval"] {
            println!(
                "CHECK {phase}_{case:?} rows={rows} instructions={} registers={} checksum={h:016x}",
                program.insts.len(),
                program.num_regs()
            );
        }
        return;
    }
    let lower = || lower_program(black_box(schema), predicate.as_ref(), &output);
    let run = |regs: &mut TileRegisterFile| {
        for base in (0..rows).step_by(TILE_LANES) {
            let mask = eval(base, regs);
            black_box((&*regs, mask));
        }
    };
    for _ in 0..8 {
        black_box(lower());
        run(&mut regs);
    }
    let loops = 8_000;
    let start = std::time::Instant::now();
    for _ in 0..loops {
        black_box(lower());
    }
    println!(
        "TIME lower_{case:?} ns={} loops={loops}",
        start.elapsed().as_nanos() / loops
    );
    let loops = 1_000;
    let start = std::time::Instant::now();
    for _ in 0..loops {
        run(&mut regs);
    }
    println!(
        "TIME eval_{case:?} ns={} loops={loops}",
        start.elapsed().as_nanos() / loops
    );
}

fn main() {
    let time = match std::env::args().nth(1).as_deref() {
        Some("check") => false,
        Some("time") => true,
        _ => panic!(),
    };
    let host = goose_ir::GlobalContext::isolated()
        .independent_runtime()
        .parallelism(1)
        .cgroup_memory_limit_bytes(None)
        .build();
    let _guard = host.enter();
    for case in CASES {
        measure(time, case);
    }
}
