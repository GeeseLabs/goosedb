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

//! High-intensity automated verification for `goose_exec::primitives`:
//! 1. 1,000+ randomized nested expression & all-vector-shape differential oracle vs
//!    `CompiledProgram`;
//! 2. `AggregateDriver` memory-pressure, mixed-fallback, spill-on-finalize, early-cancel chaos
//!    oracle vs baseline `HashAgg` (with hard `memory_pool.reserved_bytes() == 0` assertions) plus
//!    `CandidateJoin` / `NotIn` schema-mutation regressions.

use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlanner;
use goose_exec::execute_physical_plan;
use goose_exec::execute_physical_plan_stream;
use goose_exec::expr_compile::ExprCompiler;
use goose_exec::test_utils::primitives::lane_ir::KernelErrorKind;
use goose_exec::test_utils::primitives::lane_ir::LaneLowerer;
use goose_exec::test_utils::primitives::lane_ir::LaneType;
use goose_exec::test_utils::primitives::lane_ir::TileRegisterFile;
use goose_exec::test_utils::primitives::lane_ir::run_program_batch;
use goose_exec::test_utils::primitives::span::ColumnKind;
use goose_exec::test_utils::primitives::span::ErrorBitmapBuf;
use goose_exec::test_utils::primitives::span::HostBatchView;
use goose_exec::test_utils::primitives::span::MutColumnSpan;
use goose_exec::test_utils::primitives::span::Wide128;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue as V;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_session::SessionContext;
use goose_vector::AlignedBuffer;
use goose_vector::DictionaryVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

#[path = "common/func_matrix_fuzz.rs"]
mod func_matrix_fuzz;

#[test]
fn universal_func_registry_vector_encoding_fuzz() {
    func_matrix_fuzz::run_universal_func_registry_fuzz();
}

// ---------------------------------------------------------------------------
// Deterministic PRNG for reproducible fuzz/differential testing
// ---------------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed | 1)
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn gen_range(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper
    }

    fn gen_bool(&mut self, num: usize, den: usize) -> bool {
        self.gen_range(den) < num
    }
}

fn col(schema: &Schema, idx: usize) -> Expr {
    goose_ir::col_ref(schema.field(idx))
}

// ---------------------------------------------------------------------------
// Layer 1: 1,000+ Randomized Expression & All-Vector-Shape Differential Oracle
// ---------------------------------------------------------------------------

fn build_rich_schema(permuted: bool) -> Arc<Schema> {
    let mut fields = vec![
        Field::new("unused_str_a", DataType::Utf8, true),
        Field::new("i64_a", DataType::Int64, true),
        Field::new("i32_b", DataType::Int32, true),
        Field::new("u64_c", DataType::UInt64, true),
        Field::new("f64_d", DataType::Float64, true),
        Field::new("f32_e", DataType::Float32, true),
        Field::new("dec10_f", DataType::Decimal(10, 2), true),
        Field::new("dec18_g", DataType::Decimal(18, 4), true),
        Field::new("dec38_h", DataType::Decimal(38, 2), true),
        Field::new("b_flag", DataType::Boolean, true),
        Field::new("dt_day", DataType::Date32, true),
        Field::new("str_s", DataType::Utf8, true),
        Field::new("unused_extra", DataType::Int64, true),
    ];
    if permuted {
        fields.reverse();
    }
    Arc::new(Schema::new(fields))
}

#[derive(Clone, Copy, Debug)]
enum VecShape {
    Flat,
    Constant,
    NullConstant,
    Dictionary,
}

#[derive(Clone, Copy, Debug)]
enum SelMode {
    None,
    IndicesSparse,
    BitmapSparse,
}

fn build_column_for_field(field: &Field, len: usize, shape: VecShape, rng: &mut Rng) -> Vector {
    if len == 0 {
        return Vector::from_scalars(&field.data_type, &[]).unwrap();
    }
    if matches!(shape, VecShape::NullConstant) {
        return Vector::new_null(field.data_type.clone(), len);
    }
    let gen_scalar = |rng: &mut Rng, r: usize| -> V {
        if r % 9 == 4 && rng.gen_bool(1, 2) {
            return V::Null(field.data_type.clone());
        }
        match &field.data_type {
            DataType::Int64 => {
                let choices = [
                    0i64,
                    1,
                    -1,
                    2,
                    -2,
                    7,
                    -13,
                    100,
                    -100,
                    1_000_000,
                    i32::MAX as i64,
                    i32::MIN as i64,
                ];
                V::Int64(choices[rng.gen_range(choices.len())])
            }
            DataType::Int32 => {
                let choices = [0i32, 1, -1, 3, -5, 42, -99, 1000, -1000];
                V::Int32(choices[rng.gen_range(choices.len())])
            }
            DataType::UInt64 => {
                let choices = [0u64, 1, 2, 5, 10, 255, 10_000];
                V::UInt64(choices[rng.gen_range(choices.len())])
            }
            DataType::Float64 => {
                let choices = [
                    -0.0f64,
                    0.0,
                    1.0,
                    -1.5,
                    2.25,
                    f64::NAN,
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                    f64::MIN_POSITIVE / 2.0,
                ];
                V::Float64(choices[rng.gen_range(choices.len())])
            }
            DataType::Float32 => {
                let choices = [
                    -0.0f32,
                    0.0,
                    1.0,
                    -2.5,
                    f32::NAN,
                    f32::INFINITY,
                    f32::MIN_POSITIVE / 2.0,
                ];
                V::Float32(choices[rng.gen_range(choices.len())])
            }
            DataType::Decimal(p, s) => {
                let vals = match *p {
                    10 => [-500i128, -100, 0, 1, 100, 250, 9999],
                    18 => [-10_000i128, -1, 0, 1, 12345, 50_000, 999_999],
                    _ => [-1_000_000i128, 0, 1, 42, 10_000_000, 500_000, -99],
                };
                V::Decimal128(vals[rng.gen_range(vals.len())], *p, *s)
            }
            DataType::Boolean => V::Boolean(rng.gen_bool(1, 2)),
            DataType::Date32 => V::Date32(10_000 + rng.gen_range(500) as i32),
            DataType::Utf8 => {
                let choices = [
                    "",
                    "a",
                    "ok",
                    "hello_world!",
                    "exact_12byte",
                    "longer_than_twelve_bytes_payload_utf8",
                    "日本語文字列",
                    "12345",
                ];
                V::Utf8(choices[rng.gen_range(choices.len())].to_owned())
            }
            _ => V::Null(field.data_type.clone()),
        }
    };

    match shape {
        VecShape::Constant => Vector::new_constant(gen_scalar(rng, 0), len),
        VecShape::Flat => {
            let vals: Vec<V> = (0..len).map(|r| gen_scalar(rng, r)).collect();
            Vector::from_scalars(&field.data_type, &vals).unwrap()
        }
        VecShape::Dictionary => {
            let dict_len = len.clamp(1, 19);
            let vals: Vec<V> = (0..dict_len).map(|r| gen_scalar(rng, r)).collect();
            let dict_vals = Vector::from_scalars(&field.data_type, &vals).unwrap();
            let indices: Vec<u32> = (0..len).map(|_| rng.gen_range(dict_len) as u32).collect();
            let nulls = if rng.gen_bool(1, 3) {
                let mut mb = MutableBitmap::new_all_set(len);
                for r in (0..len).step_by(7) {
                    mb.unset(r);
                }
                Some(mb.freeze())
            } else {
                None
            };
            Vector::Dictionary(DictionaryVector {
                indices: AlignedBuffer::from_slice(&indices),
                values: Arc::new(dict_vals.to_flat()),
                nulls,
            })
        }
        VecShape::NullConstant => unreachable!(),
    }
}

fn build_batch(schema: &Arc<Schema>, len: usize, sel_mode: SelMode, rng: &mut Rng) -> RowVector {
    let shapes = [
        VecShape::Flat,
        VecShape::Constant,
        VecShape::NullConstant,
        VecShape::Dictionary,
    ];
    let cols = schema
        .fields()
        .iter()
        .map(|f| {
            let shape = if rng.gen_bool(1, 10) {
                VecShape::NullConstant
            } else if rng.gen_bool(1, 5) {
                VecShape::Constant
            } else if rng.gen_bool(1, 3) {
                VecShape::Dictionary
            } else {
                shapes[0]
            };
            build_column_for_field(f, len, shape, rng)
        })
        .collect();
    let batch = RowVector::new(Arc::clone(schema), cols).unwrap();
    match sel_mode {
        SelMode::None => batch,
        SelMode::IndicesSparse => {
            let active: Vec<u32> = (0..len as u32).filter(|_| rng.gen_bool(1, 3)).collect();
            batch.with_selection(SelectivityVector::from_sorted_u32_indices(len, &active))
        }
        SelMode::BitmapSparse => {
            let mut mb = MutableBitmap::new_all_unset(len);
            for i in 0..len {
                if rng.gen_bool(2, 5) {
                    mb.set(i);
                }
            }
            batch.with_selection(SelectivityVector::from_bitmap(mb.freeze()))
        }
    }
}

fn field_idx(schema: &Schema, name: &str) -> usize {
    schema.fields().iter().position(|f| f.name == name).unwrap()
}

fn gen_i64_expr(schema: &Schema, rng: &mut Rng, depth: usize) -> Expr {
    if depth == 0 {
        return match rng.gen_range(5) {
            0 => col(schema, field_idx(schema, "i64_a")),
            1 => Expr::Cast {
                expr: Box::new(col(schema, field_idx(schema, "i32_b"))),
                data_type: DataType::Int64,
            },
            2 => Expr::Literal(V::Int64([-7, 0, 1, 3, 19][rng.gen_range(5)])),
            3 => Expr::Literal(V::Null(DataType::Int64)),
            _ => {
                // Duplicate column reference: i64_a + i64_a
                let c = col(schema, field_idx(schema, "i64_a"));
                Expr::BinaryExpr {
                    left: Box::new(c.clone()),
                    op: BinaryOp::Add,
                    right: Box::new(c),
                    data_type: DataType::Int64,
                }
            }
        };
    }
    match rng.gen_range(7) {
        0..=2 => {
            let op = [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul][rng.gen_range(3)];
            Expr::BinaryExpr {
                left: Box::new(gen_i64_expr(schema, rng, depth - 1)),
                op,
                right: Box::new(gen_i64_expr(schema, rng, depth - 1)),
                data_type: DataType::Int64,
            }
        }
        3 => Expr::UnaryExpr {
            op: UnaryOp::Neg,
            expr: Box::new(gen_i64_expr(schema, rng, depth - 1)),
            data_type: DataType::Int64,
        },
        4 => {
            // Safe guarded division: CASE WHEN d <> 0 AND NOT (a = MIN AND d = -1) THEN a DIV d
            // ELSE 0 END
            let a = gen_i64_expr(schema, rng, depth - 1);
            let d = gen_i64_expr(schema, rng, depth - 1);
            let cond = Expr::BinaryExpr {
                left: Box::new(d.clone()),
                op: BinaryOp::NotEq,
                right: Box::new(Expr::Literal(V::Int64(0))),
                data_type: DataType::Boolean,
            };
            Expr::Case {
                operand: None,
                when_then: vec![(
                    cond,
                    Expr::BinaryExpr {
                        left: Box::new(a),
                        op: BinaryOp::IntDiv,
                        right: Box::new(d),
                        data_type: DataType::Int64,
                    },
                )],
                else_expr: Some(Box::new(Expr::Literal(V::Int64(-1)))),
                data_type: DataType::Int64,
            }
        }
        5 => {
            // Nested CASE WHEN with guaranteed dead-branch error (1 DIV 0)
            let c1 = gen_bool_expr(schema, rng, depth - 1);
            let c2 = gen_bool_expr(schema, rng, depth - 1);
            let t1 = gen_i64_expr(schema, rng, depth - 1);
            let t2 = gen_i64_expr(schema, rng, depth - 1);
            let el = gen_i64_expr(schema, rng, depth - 1);
            let dead_zero_guard = Expr::BinaryExpr {
                left: Box::new(Expr::Literal(V::Int64(1))),
                op: BinaryOp::Eq,
                right: Box::new(Expr::Literal(V::Int64(2))),
                data_type: DataType::Boolean,
            };
            let dead_div0 = Expr::BinaryExpr {
                left: Box::new(Expr::Literal(V::Int64(1))),
                op: BinaryOp::IntDiv,
                right: Box::new(Expr::Literal(V::Int64(0))),
                data_type: DataType::Int64,
            };
            Expr::Case {
                operand: None,
                when_then: vec![(dead_zero_guard, dead_div0), (c1, t1), (c2, t2)],
                else_expr: Some(Box::new(el)),
                data_type: DataType::Int64,
            }
        }
        _ => {
            // Simple CASE with NULLs
            let c1 = gen_bool_expr(schema, rng, depth - 1);
            let t1 = gen_i64_expr(schema, rng, depth - 1);
            Expr::Case {
                operand: None,
                when_then: vec![(c1, t1)],
                else_expr: None,
                data_type: DataType::Int64,
            }
        }
    }
}

fn gen_f64_expr(schema: &Schema, rng: &mut Rng, depth: usize) -> Expr {
    if depth == 0 {
        return match rng.gen_range(4) {
            0 => col(schema, field_idx(schema, "f64_d")),
            1 => Expr::Cast {
                expr: Box::new(col(schema, field_idx(schema, "f32_e"))),
                data_type: DataType::Float64,
            },
            2 => Expr::Cast {
                expr: Box::new(col(schema, field_idx(schema, "i64_a"))),
                data_type: DataType::Float64,
            },
            _ => Expr::Literal(V::Float64(
                [-0.0, 0.0, 1.5, -2.0, f64::NAN][rng.gen_range(5)],
            )),
        };
    }
    let op = [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul, BinaryOp::Div][rng.gen_range(4)];
    Expr::BinaryExpr {
        left: Box::new(gen_f64_expr(schema, rng, depth - 1)),
        op,
        right: Box::new(gen_f64_expr(schema, rng, depth - 1)),
        data_type: DataType::Float64,
    }
}

fn gen_dec_expr(schema: &Schema, rng: &mut Rng, depth: usize) -> Expr {
    if depth == 0 {
        return match rng.gen_range(3) {
            0 => col(schema, field_idx(schema, "dec10_f")),
            1 => Expr::Cast {
                expr: Box::new(col(schema, field_idx(schema, "dec10_f"))),
                data_type: DataType::Decimal(18, 4),
            },
            _ => col(schema, field_idx(schema, "dec18_g")),
        };
    }
    let l = col(schema, field_idx(schema, "dec10_f"));
    let r = col(schema, field_idx(schema, "dec10_f"));
    match rng.gen_range(3) {
        0 => Expr::BinaryExpr {
            left: Box::new(l),
            op: BinaryOp::Add,
            right: Box::new(r),
            data_type: DataType::Decimal(11, 2),
        },
        1 => Expr::BinaryExpr {
            left: Box::new(l),
            op: BinaryOp::Sub,
            right: Box::new(Expr::Literal(V::Decimal128(100, 10, 2))),
            data_type: DataType::Decimal(11, 2),
        },
        _ => Expr::BinaryExpr {
            left: Box::new(l),
            op: BinaryOp::Mul,
            right: Box::new(r),
            data_type: DataType::Decimal(20, 4),
        },
    }
}

fn gen_bool_expr(schema: &Schema, rng: &mut Rng, depth: usize) -> Expr {
    if depth == 0 {
        return match rng.gen_range(6) {
            0 => col(schema, field_idx(schema, "b_flag")),
            1 => Expr::IsNull(Box::new(col(schema, field_idx(schema, "i64_a")))),
            2 => Expr::IsNotNull(Box::new(col(schema, field_idx(schema, "f64_d")))),
            3 => {
                let op = [
                    BinaryOp::Eq,
                    BinaryOp::NotEq,
                    BinaryOp::Lt,
                    BinaryOp::LtEq,
                    BinaryOp::Gt,
                    BinaryOp::GtEq,
                ][rng.gen_range(6)];
                Expr::BinaryExpr {
                    left: Box::new(col(schema, field_idx(schema, "i64_a"))),
                    op,
                    right: Box::new(Expr::Literal(V::Int64(0))),
                    data_type: DataType::Boolean,
                }
            }
            4 => {
                let op =
                    [BinaryOp::Eq, BinaryOp::NotEq, BinaryOp::Lt, BinaryOp::GtEq][rng.gen_range(4)];
                Expr::BinaryExpr {
                    left: Box::new(col(schema, field_idx(schema, "f64_d"))),
                    op,
                    right: Box::new(Expr::Literal(V::Float64(0.0))),
                    data_type: DataType::Boolean,
                }
            }
            _ => Expr::BinaryExpr {
                left: Box::new(col(schema, field_idx(schema, "dec10_f"))),
                op: BinaryOp::Gt,
                right: Box::new(Expr::Literal(V::Decimal128(0, 10, 2))),
                data_type: DataType::Boolean,
            },
        };
    }
    match rng.gen_range(4) {
        0 => Expr::BinaryExpr {
            left: Box::new(gen_bool_expr(schema, rng, depth - 1)),
            op: BinaryOp::And,
            right: Box::new(gen_bool_expr(schema, rng, depth - 1)),
            data_type: DataType::Boolean,
        },
        1 => Expr::BinaryExpr {
            left: Box::new(gen_bool_expr(schema, rng, depth - 1)),
            op: BinaryOp::Or,
            right: Box::new(gen_bool_expr(schema, rng, depth - 1)),
            data_type: DataType::Boolean,
        },
        2 => Expr::UnaryExpr {
            op: UnaryOp::Not,
            expr: Box::new(gen_bool_expr(schema, rng, depth - 1)),
            data_type: DataType::Boolean,
        },
        _ => {
            // Short-circuit AND guarding div0 in RHS!
            let c = col(schema, field_idx(schema, "i64_a"));
            let guard = Expr::BinaryExpr {
                left: Box::new(c.clone()),
                op: BinaryOp::NotEq,
                right: Box::new(Expr::Literal(V::Int64(0))),
                data_type: DataType::Boolean,
            };
            let guarded_cmp = Expr::BinaryExpr {
                left: Box::new(Expr::BinaryExpr {
                    left: Box::new(Expr::Literal(V::Int64(100))),
                    op: BinaryOp::IntDiv,
                    right: Box::new(c),
                    data_type: DataType::Int64,
                }),
                op: BinaryOp::Gt,
                right: Box::new(Expr::Literal(V::Int64(2))),
                data_type: DataType::Boolean,
            };
            Expr::BinaryExpr {
                left: Box::new(guard),
                op: BinaryOp::And,
                right: Box::new(guarded_cmp),
                data_type: DataType::Boolean,
            }
        }
    }
}

fn eval_primitive_expr(
    expr: &Expr,
    schema: &Schema,
    batch: &RowVector,
) -> Option<Result<Vec<V>, (ErrorCode, String)>> {
    let mut lowerer = LaneLowerer::new(schema);
    let lowered = lowerer.lower_expr(expr, schema)?;
    lowerer.emit_store(0, lowered.reg, lowered.lane_ty);
    let program = lowerer.finish();

    let view = HostBatchView::from_row_vector(batch, Some(&program.used_cols))?;
    let active_len = view.active_len() as usize;
    let valid_words = active_len.div_ceil(64).max(1);
    let mut valid_bits = vec![0u64; valid_words];
    let mut err_buf = ErrorBitmapBuf::with_capacity(active_len.max(1));
    let mut regs = TileRegisterFile::for_program(&program);

    let dt = expr.data_type(schema).ok()?;
    let mut bool_buf = vec![0u64; valid_words];
    let mut i64_buf = MutableBuffer::<i64>::zeroed(active_len);
    let mut u64_buf = MutableBuffer::<u64>::zeroed(active_len);
    let mut f64_buf = MutableBuffer::<f64>::zeroed(active_len);
    let mut w128_buf = MutableBuffer::<Wide128>::zeroed(active_len);

    let out_span = match lowered.lane_ty {
        LaneType::Bool => MutColumnSpan {
            data: bool_buf.as_mut_ptr() as *mut u8,
            valid_bits: valid_bits.as_mut_ptr(),
            len: active_len as u32,
            elem_stride: 0,
            kind: ColumnKind::Bool as u8,
            flags: 0,
            precision: 0,
            scale: 0,
            _pad: [0; 2],
        },
        LaneType::I64 => MutColumnSpan {
            data: i64_buf.as_mut_slice().as_mut_ptr() as *mut u8,
            valid_bits: valid_bits.as_mut_ptr(),
            len: active_len as u32,
            elem_stride: 8,
            kind: ColumnKind::Int64 as u8,
            flags: 0,
            precision: 0,
            scale: 0,
            _pad: [0; 2],
        },
        LaneType::U64 => MutColumnSpan {
            data: u64_buf.as_mut_slice().as_mut_ptr() as *mut u8,
            valid_bits: valid_bits.as_mut_ptr(),
            len: active_len as u32,
            elem_stride: 8,
            kind: ColumnKind::UInt64 as u8,
            flags: 0,
            precision: 0,
            scale: 0,
            _pad: [0; 2],
        },
        LaneType::F64 => MutColumnSpan {
            data: f64_buf.as_mut_slice().as_mut_ptr() as *mut u8,
            valid_bits: valid_bits.as_mut_ptr(),
            len: active_len as u32,
            elem_stride: 8,
            kind: ColumnKind::Float64 as u8,
            flags: 0,
            precision: 0,
            scale: 0,
            _pad: [0; 2],
        },
        LaneType::Wide128 => MutColumnSpan {
            data: w128_buf.as_mut_slice().as_mut_ptr() as *mut u8,
            valid_bits: valid_bits.as_mut_ptr(),
            len: active_len as u32,
            elem_stride: 16,
            kind: ColumnKind::Decimal128 as u8,
            flags: 0,
            precision: 0,
            scale: 0,
            _pad: [0; 2],
        },
        LaneType::Vector => unreachable!("pure fixed-width differential oracle"),
    };
    let mut outs = [out_span];

    // SAFETY: `view`, `outs`, and `err_buf` cover `0..active_len`.
    let (_, err_kind) = unsafe {
        run_program_batch(
            &program,
            view.cols_slice(),
            &mut outs,
            view.sel_slice(),
            active_len as u32,
            err_buf.as_mut_ptr(),
            &mut regs,
        )
    };
    if err_kind != KernelErrorKind::None {
        let e = err_kind.into_exec_error();
        return Some(Err((e.code, e.message)));
    }

    let mut out = Vec::with_capacity(active_len);
    for lane in 0..active_len {
        let is_valid = ((valid_bits[lane >> 6] >> (lane & 63)) & 1) != 0;
        if !is_valid {
            out.push(V::Null(dt.clone()));
            continue;
        }
        let val = match lowered.lane_ty {
            LaneType::Bool => V::Boolean(((bool_buf[lane >> 6] >> (lane & 63)) & 1) != 0),
            LaneType::I64 => match dt {
                DataType::Int8 => V::Int8(i64_buf.as_slice()[lane] as i8),
                DataType::Int16 => V::Int16(i64_buf.as_slice()[lane] as i16),
                DataType::Int32 => V::Int32(i64_buf.as_slice()[lane] as i32),
                DataType::Date32 => V::Date32(i64_buf.as_slice()[lane] as i32),
                DataType::TimestampMicros => V::TimestampMicros(i64_buf.as_slice()[lane]),
                _ => V::Int64(i64_buf.as_slice()[lane]),
            },
            LaneType::U64 => match dt {
                DataType::UInt8 => V::UInt8(u64_buf.as_slice()[lane] as u8),
                DataType::UInt16 => V::UInt16(u64_buf.as_slice()[lane] as u16),
                DataType::UInt32 => V::UInt32(u64_buf.as_slice()[lane] as u32),
                _ => V::UInt64(u64_buf.as_slice()[lane]),
            },
            LaneType::F64 => match dt {
                DataType::Float32 => V::Float32(f64_buf.as_slice()[lane] as f32),
                _ => V::Float64(f64_buf.as_slice()[lane]),
            },
            LaneType::Wide128 => {
                let DataType::Decimal(p, s) = dt else {
                    unreachable!("Wide128 output must be Decimal")
                };
                V::Decimal128(w128_buf.as_slice()[lane].to_i128(), p, s)
            }
            LaneType::Vector => unreachable!("pure fixed-width differential oracle"),
        };
        out.push(val);
    }
    Some(Ok(out))
}

fn scalar_bit_equal(a: &V, b: &V) -> bool {
    match (a, b) {
        (V::Float32(x), V::Float32(y)) => {
            (x.is_nan() && y.is_nan()) || (x == y && x.is_sign_negative() == y.is_sign_negative())
        }
        (V::Float64(x), V::Float64(y)) => {
            (x.is_nan() && y.is_nan()) || (x == y && x.is_sign_negative() == y.is_sign_negative())
        }
        _ => a == b,
    }
}

fn assert_expr_parity(expr: &Expr, schema: &Schema, batch: &RowVector, label: &str) -> bool {
    let Some(prim_res) = eval_primitive_expr(expr, schema, batch) else {
        return false;
    };
    let compiled = ExprCompiler::compile(std::slice::from_ref(expr), schema, None).unwrap();
    let base_res = compiled
        .eval_one(batch, batch.selection.as_ref())
        .map(|v| {
            batch
                .active_indices()
                .map(|r| v.get_scalar(r))
                .collect::<Vec<_>>()
        })
        .map_err(|e| (e.code, e.message.clone()));

    match (prim_res, base_res) {
        (Ok(pv), Ok(bv)) => {
            assert_eq!(pv.len(), bv.len(), "{label}: len mismatch");
            for (i, (a, b)) in pv.iter().zip(bv.iter()).enumerate() {
                assert!(
                    scalar_bit_equal(a, b),
                    "{label}: lane {i} mismatch: prim={a:?} vs base={b:?}\nexpr={expr:?}"
                );
            }
        }
        (Err((pc, pm)), Err((bc, bm))) => {
            assert_eq!(
                pc, bc,
                "{label}: error code mismatch: prim=({pc:?}, {pm}) vs base=({bc:?}, {bm})"
            );
            // Integer overflow & div-by-zero messages must align with baseline.
            if pc == ErrorCode::DivisionByZero {
                assert_eq!(pm, bm, "{label}: div0 message mismatch");
            }
            if pm.contains("Integer") {
                assert!(
                    bm.contains("Integer") || bm.contains("overflow"),
                    "{label}: integer overflow message mismatch: prim={pm} vs base={bm}"
                );
            }
        }
        (p, b) => panic!("{label}: outcome mismatch: prim={p:?} vs base={b:?}\nexpr={expr:?}"),
    }
    true
}

#[test]
fn expr_1000_randomized_differential_oracle() {
    let row_counts = [0usize, 1, 63, 64, 65, 127, 128, 4096];
    let sel_modes = [SelMode::None, SelMode::IndicesSparse, SelMode::BitmapSparse];
    let mut compared = 0usize;

    for (seed_idx, &seed) in [
        0x1234_5678_9abc_def1u64,
        0xdead_beef_cafe_babe,
        0x0f1e_2d3c_4b5a_6978,
        0x9988_7766_5544_3322,
        0xfeed_face_b00c_1234,
    ]
    .iter()
    .enumerate()
    {
        let mut rng = Rng::new(seed);
        let schema = build_rich_schema(seed_idx % 2 == 1);

        // Pre-build a pool of batches covering all boundary sizes and selection forms.
        let batches: Vec<RowVector> = row_counts
            .iter()
            .enumerate()
            .map(|(i, &n)| {
                build_batch(
                    &schema,
                    n,
                    sel_modes[(i + seed_idx) % sel_modes.len()],
                    &mut rng,
                )
            })
            .collect();

        for iter in 0..280 {
            let depth = 1 + rng.gen_range(3);
            let expr = match iter % 4 {
                0 => gen_i64_expr(&schema, &mut rng, depth),
                1 => gen_bool_expr(&schema, &mut rng, depth),
                2 => gen_f64_expr(&schema, &mut rng, depth.min(2)),
                _ => gen_dec_expr(&schema, &mut rng, depth.min(1)),
            };
            let batch = &batches[iter % batches.len()];
            if assert_expr_parity(
                &expr,
                &schema,
                batch,
                &format!("seed={seed_idx} iter={iter} rows={}", batch.num_rows),
            ) {
                compared += 1;
            }
        }
    }
    assert!(
        compared >= 1200,
        "expected >= 1200 differential comparisons, got {compared}"
    );

    // Deterministic error-boundary torture cases: exact error code + message parity!
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
        Field::new("d", DataType::Decimal(38, 2), true),
    ]));
    let edge_batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(&DataType::Int64, &[V::Int64(i64::MIN), V::Int64(i64::MAX)])
                .unwrap(),
            Vector::from_scalars(&DataType::Int64, &[V::Int64(-1), V::Int64(0)]).unwrap(),
            Vector::from_scalars(
                &DataType::Decimal(38, 2),
                &[
                    V::Decimal128(99_999_999_999_999_999_999_999_999_999_999_999_999, 38, 2),
                    V::Decimal128(1, 38, 2),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();

    let c_a = col(&schema, 0);
    let c_b = col(&schema, 1);
    let c_d = col(&schema, 2);

    // 1. i64::MAX + 1 -> Overflow "Integer arithmetic overflow"
    let ov_add = Expr::BinaryExpr {
        left: Box::new(c_a.clone()),
        op: BinaryOp::Add,
        right: Box::new(Expr::Literal(V::Int64(1))),
        data_type: DataType::Int64,
    };
    let prim_ov = eval_primitive_expr(&ov_add, &schema, &edge_batch)
        .unwrap()
        .unwrap_err();
    let base_ov = ExprCompiler::compile(std::slice::from_ref(&ov_add), &schema, None)
        .unwrap()
        .eval_one(&edge_batch, None)
        .unwrap_err();
    assert_eq!(prim_ov.0, ErrorCode::Overflow);
    assert_eq!(prim_ov.0, base_ov.code);
    assert_eq!(prim_ov.1, base_ov.message);

    // 2. i64::MIN DIV -1 -> Overflow
    let ov_div = Expr::BinaryExpr {
        left: Box::new(c_a.clone()),
        op: BinaryOp::IntDiv,
        right: Box::new(c_b.clone()),
        data_type: DataType::Int64,
    };
    let sel_row0 = SelectivityVector::from_sorted_u32_indices(2, &[0]);
    let batch_row0 = edge_batch.clone().with_selection(sel_row0);
    let prim_div_ov = eval_primitive_expr(&ov_div, &schema, &batch_row0)
        .unwrap()
        .unwrap_err();
    assert_eq!(prim_div_ov.0, ErrorCode::Overflow);

    // 3. i64::MAX DIV 0 -> DivisionByZero "Division by zero"
    let sel_row1 = SelectivityVector::from_sorted_u32_indices(2, &[1]);
    let batch_row1 = edge_batch.clone().with_selection(sel_row1);
    let prim_div0 = eval_primitive_expr(&ov_div, &schema, &batch_row1)
        .unwrap()
        .unwrap_err();
    let base_div0 = ExprCompiler::compile(std::slice::from_ref(&ov_div), &schema, None)
        .unwrap()
        .eval_one(&batch_row1, batch_row1.selection.as_ref())
        .unwrap_err();
    assert_eq!(prim_div0.0, ErrorCode::DivisionByZero);
    assert_eq!(prim_div0.0, base_div0.code);
    assert_eq!(prim_div0.1, base_div0.message);

    // 4. Integer true division `Int64 / Int64` -> Float64 MUST raise DivisionByZero on 0 divisor!
    let int_true_div = Expr::BinaryExpr {
        left: Box::new(c_a.clone()),
        op: BinaryOp::Div,
        right: Box::new(c_b.clone()),
        data_type: DataType::Float64,
    };
    let prim_tdiv = eval_primitive_expr(&int_true_div, &schema, &batch_row1)
        .unwrap()
        .unwrap_err();
    let base_tdiv = ExprCompiler::compile(std::slice::from_ref(&int_true_div), &schema, None)
        .unwrap()
        .eval_one(&batch_row1, batch_row1.selection.as_ref())
        .unwrap_err();
    assert_eq!(prim_tdiv.0, ErrorCode::DivisionByZero);
    assert_eq!(prim_tdiv.0, base_tdiv.code);
    assert_eq!(prim_tdiv.1, base_tdiv.message);

    // 5. Decimal(38,2) overflow beyond 38 digits -> Overflow
    let dec_ov = Expr::BinaryExpr {
        left: Box::new(c_d.clone()),
        op: BinaryOp::Add,
        right: Box::new(Expr::Literal(V::Decimal128(100, 38, 2))),
        data_type: DataType::Decimal(38, 2),
    };
    let prim_dec_ov = eval_primitive_expr(&dec_ov, &schema, &batch_row0)
        .unwrap()
        .unwrap_err();
    assert_eq!(prim_dec_ov.0, ErrorCode::Overflow);

    // 6. Decimal true division by zero (Decimal / Int64(0) and Decimal / Decimal(0)) ->
    //    DivisionByZero
    for dec_div in [
        Expr::BinaryExpr {
            left: Box::new(c_d.clone()),
            op: BinaryOp::Div,
            right: Box::new(c_b.clone()),
            data_type: DataType::Float64,
        },
        Expr::BinaryExpr {
            left: Box::new(c_d),
            op: BinaryOp::Div,
            right: Box::new(Expr::Literal(V::Decimal128(0, 38, 2))),
            data_type: DataType::Float64,
        },
    ] {
        let prim_ddiv = eval_primitive_expr(&dec_div, &schema, &batch_row1)
            .unwrap()
            .unwrap_err();
        let base_ddiv = ExprCompiler::compile(std::slice::from_ref(&dec_div), &schema, None)
            .unwrap()
            .eval_one(&batch_row1, batch_row1.selection.as_ref())
            .unwrap_err();
        assert_eq!(prim_ddiv.0, ErrorCode::DivisionByZero);
        assert_eq!(prim_ddiv.0, base_ddiv.code);
        assert_eq!(prim_ddiv.1, base_ddiv.message);
    }
}

// ---------------------------------------------------------------------------
// Layer 2: AggregateDriver Chaos Oracle (Spill, Mixed Fallback, Cancel, Pool=0)
// ---------------------------------------------------------------------------

type NormRow = Vec<(V, bool)>;

fn norm_cell(v: V) -> (V, bool) {
    match v {
        V::Float64(f) if f == 0.0 && f.is_sign_negative() => (V::Float64(0.0), true),
        V::Float32(f) if f == 0.0 && f.is_sign_negative() => (V::Float32(0.0), true),
        other => (other, false),
    }
}

fn run_sql_with_mode(
    sql: &str,
    tables: &[(&str, Vec<RowVector>)],
    num_drivers: usize,
    batch_size: usize,
    memory_limit: Option<usize>,
) -> (Vec<NormRow>, u64) {
    let cfg = ExecutionConfig::default()
        .with_num_drivers(num_drivers)
        .with_batch_size(batch_size)
        .with_morsel_size(batch_size.max(256));
    let mut ctx = SessionContext::with_config(cfg.clone());
    for (name, batches) in tables {
        ctx.register_memory(*name, (*batches[0].schema).clone(), batches.clone());
    }
    let logical = ctx.query_logical_plan(sql).unwrap();
    let optimized = ctx.optimize_logical(&logical).unwrap();
    let physical = PhysicalPlanner::new(&cfg, ctx.catalog())
        .plan(&optimized)
        .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(goose_io::spill::DiskSpillRuntime::new(dir.path()));
    let pool = memory_limit.map(MemoryPool::new);

    let mut local =
        ExecutionContext::local(&cfg, ctx.catalog()).with_spill_runtime(runtime.clone());
    if let Some(p) = &pool {
        local = local.with_memory_pool(p.clone());
    }

    let mut rows = Vec::new();
    for res in execute_physical_plan_stream(&physical, &local).unwrap() {
        let b = res.unwrap();
        for r in b.active_indices() {
            rows.push(b.get_row(r).into_iter().map(norm_cell).collect());
        }
    }
    rows.sort_unstable();
    let spilled = runtime.bytes_spilled();

    drop(local);
    if let Some(p) = &pool {
        assert_eq!(
            p.reserved_bytes(),
            0,
            "memory pool leak detected (reserved_bytes != 0) for sql={sql}, drivers={num_drivers}, limit={memory_limit:?}"
        );
    }
    (rows, spilled)
}

#[test]
fn fused_agg_chaos_spill_mixed_fallback_and_cancel_oracle() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k_i32", DataType::Int32, true),
        Field::new("k_u16", DataType::UInt16, true),
        Field::new("k_date", DataType::Date32, true),
        Field::new("k_f32", DataType::Float32, true),
        Field::new("k_str", DataType::Utf8, true),
        Field::new("k_i64", DataType::Int64, true),
        Field::new("v_i64", DataType::Int64, true),
        Field::new("v_dec", DataType::Decimal(12, 2), true),
        Field::new("v_f64", DataType::Float64, true),
    ]));

    // Build 16 morsels x 512 rows = 8,192 rows with wide cardinality + NULLs + -0.0/NaN + mixed
    // <=12B and >12B strings (only morsels 12..16 contain >12B strings so multi-driver runs hit
    // MIXED primitive + fallback states across drivers!).
    let mut morsels = Vec::new();
    let mut rng = Rng::new(0xc0ff_ee42_9911_7733);
    for m in 0..16usize {
        let n = 512usize;
        let k_i32: Vec<V> = (0..n)
            .map(|r| {
                let g = (m * n + r) % 2400;
                if g.is_multiple_of(41) {
                    V::Null(DataType::Int32)
                } else {
                    V::Int32((g as i32) - 1200)
                }
            })
            .collect();
        let k_u16: Vec<V> = (0..n)
            .map(|r| V::UInt16(((m * 31 + r) % 13) as u16))
            .collect();
        let k_date: Vec<V> = (0..n)
            .map(|r| V::Date32(10_000 + ((m * 17 + r) % 29) as i32))
            .collect();
        let k_f32: Vec<V> = (0..n)
            .map(|r| match (m + r) % 6 {
                0 => V::Float32(-0.0),
                1 => V::Float32(0.0),
                2 => V::Float32(f32::NAN),
                3 => V::Null(DataType::Float32),
                4 => V::Float32(1.5),
                _ => V::Float32(-2.25),
            })
            .collect();
        let k_str: Vec<V> = (0..n)
            .map(|r| {
                let g = (m * n + r) % 120;
                if g.is_multiple_of(19) {
                    V::Null(DataType::Utf8)
                } else if m >= 12 && r.is_multiple_of(5) {
                    // > 12 bytes forces runtime InlineStringTooLong fallback on a subset of drivers!
                    V::Utf8(format!("long_overflow_key_{g:04}"))
                } else {
                    V::Utf8(format!("k{g:03}"))
                }
            })
            .collect();
        let k_i64: Vec<V> = (0..n)
            .map(|r| V::Int64(((m * n + r) % 1800) as i64 * 17))
            .collect();
        let v_i64: Vec<V> = (0..n)
            .map(|r| {
                if r % 11 == 0 {
                    V::Null(DataType::Int64)
                } else {
                    V::Int64((rng.gen_range(200) as i64) - 100)
                }
            })
            .collect();
        let v_dec: Vec<V> = (0..n)
            .map(|r| {
                if r % 13 == 0 {
                    V::Null(DataType::Decimal(12, 2))
                } else {
                    V::Decimal128(((r % 150) as i128 - 50) * 100, 12, 2)
                }
            })
            .collect();
        let v_f64: Vec<V> = (0..n)
            .map(|r| V::Float64(((r % 25) as f64) * 0.5 - 5.0))
            .collect();

        morsels.push(
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Vector::from_scalars(&DataType::Int32, &k_i32).unwrap(),
                    Vector::from_scalars(&DataType::UInt16, &k_u16).unwrap(),
                    Vector::from_scalars(&DataType::Date32, &k_date).unwrap(),
                    Vector::from_scalars(&DataType::Float32, &k_f32).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &k_str).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &k_i64).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &v_i64).unwrap(),
                    Vector::from_scalars(&DataType::Decimal(12, 2), &v_dec).unwrap(),
                    Vector::from_scalars(&DataType::Float64, &v_f64).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    let queries = [
        // 1. Global ungrouped agg with Filter + arithmetic
        "SELECT COUNT(*), COUNT(v_i64), SUM(v_i64 + 1), SUM(v_dec), MIN(v_i64), MAX(v_i64) \
         FROM t WHERE k_u16 >= 2",
        // 2. PackKey64 multi-column (Int32 + UInt16 + Date32 + NULLs)
        "SELECT k_i32, k_u16, COUNT(*), SUM(v_i64), SUM(v_dec) \
         FROM t WHERE v_i64 IS NULL OR v_i64 > -90 GROUP BY k_i32, k_u16",
        // 3. PackKey64 Float32 (-0.0 / +0.0 / NaN / NULL) + Date32
        "SELECT k_f32, k_date, COUNT(*), SUM(v_i64) \
         FROM t WHERE k_u16 < 10 GROUP BY k_f32, k_date",
        // 4. PackKey64 inline Utf8 + >12B strings on morsels 12..16 -> mixed primitive + fallback!
        "SELECT k_str, k_u16, COUNT(*), SUM(v_i64) \
         FROM t WHERE k_u16 >= 0 GROUP BY k_str, k_u16",
        // 5. PackKey128 wide multi-column key (Int64 + Int32 + Date32)
        "SELECT k_i64, k_i32, k_date, COUNT(*), SUM(v_i64) \
         FROM t WHERE k_u16 < 12 GROUP BY k_i64, k_i32, k_date",
    ];

    // Step 1: Compare across driver counts 1, 2, 4, 8 and stepped memory limits (forcing runtime
    // transition_to_fallback, mixed-state merges, and finalize-merge spill!).
    let mut observed_spill = false;
    for sql in queries {
        let (baseline, _) = run_sql_with_mode(sql, &[("t", morsels.clone())], 1, 512, None);
        for &drivers in &[2usize, 4, 8] {
            let (prim_unbounded, _) =
                run_sql_with_mode(sql, &[("t", morsels.clone())], drivers, 512, None);
            assert_eq!(
                prim_unbounded, baseline,
                "unbounded mismatch: drivers={drivers} sql={sql}"
            );
        }
        // Stepped narrow memory limits on multi-driver & single-driver
        for &(drivers, limit) in &[
            (1usize, 96 * 1024usize),
            (2, 160 * 1024),
            (4, 256 * 1024),
            (4, 512 * 1024),
        ] {
            let (prim_tight, spilled) =
                run_sql_with_mode(sql, &[("t", morsels.clone())], drivers, 512, Some(limit));
            if spilled > 0 {
                observed_spill = true;
            }
            assert_eq!(
                prim_tight, baseline,
                "tight memory mismatch: drivers={drivers} limit={limit} sql={sql}"
            );
        }
    }
    assert!(
        observed_spill,
        "expected tight memory limits to trigger external spill at least once"
    );

    // Step 2: Early error drop & early cancellation drop -> hard assert pool.reserved_bytes() == 0!
    {
        let cfg = ExecutionConfig::default()
            .with_num_drivers(4)
            .with_batch_size(512);
        let mut ctx = SessionContext::with_config(cfg.clone());
        ctx.register_memory("t", (*schema).clone(), morsels.clone());
        let err_sql =
            "SELECT k_i32, SUM(100 DIV (v_i64 - v_i64)) FROM t WHERE k_u16 >= 0 GROUP BY k_i32";
        let logical = ctx.query_logical_plan(err_sql).unwrap();
        let physical = PhysicalPlanner::new(&cfg, ctx.catalog())
            .plan(&logical)
            .unwrap();
        let pool = MemoryPool::new(512 * 1024);
        let local = ExecutionContext::local(&cfg, ctx.catalog()).with_memory_pool(pool.clone());
        let err = execute_physical_plan(&physical, &local).unwrap_err();
        assert_eq!(err.code, ErrorCode::DivisionByZero);
        drop(local);
        assert_eq!(pool.reserved_bytes(), 0, "pool leak on mid-query error");

        // Mid-stream cancellation with active SpillRuntime: start uncancelled, pull at least one
        // output batch under a tight memory pool (triggering spill), flip `cancelled` mid-stream,
        // drop the stream early, and verify zero leaked memory pool bytes.
        let cfg_cancel = ExecutionConfig::default()
            .with_num_drivers(4)
            .with_batch_size(64)
            .with_morsel_size(256);
        let mut ctx_cancel = SessionContext::with_config(cfg_cancel.clone());
        ctx_cancel.register_memory("t", (*schema).clone(), morsels.clone());
        let cancel_sql =
            "SELECT k_i64, k_i32, COUNT(*) FROM t WHERE k_u16 >= 0 GROUP BY k_i64, k_i32";
        let logical2 = ctx_cancel.query_logical_plan(cancel_sql).unwrap();
        let physical2 = PhysicalPlanner::new(&cfg_cancel, ctx_cancel.catalog())
            .plan(&logical2)
            .unwrap();
        let dir2 = tempfile::tempdir().unwrap();
        let runtime2 = Arc::new(goose_io::spill::DiskSpillRuntime::new(dir2.path()));
        let pool2 = MemoryPool::new(160 * 1024);
        let cancelled = std::sync::atomic::AtomicBool::new(false);
        let local2 = ExecutionContext::local(&cfg_cancel, ctx_cancel.catalog())
            .with_spill_runtime(runtime2.clone())
            .with_memory_pool(pool2.clone())
            .with_cancelled(&cancelled);
        let mut stream = execute_physical_plan_stream(&physical2, &local2).unwrap();
        let first_batch = stream
            .next()
            .expect("expected at least one output batch before mid-stream cancel")
            .expect("first batch before cancellation should succeed");
        assert!(first_batch.num_rows > 0);
        assert!(
            runtime2.bytes_spilled() > 0,
            "expected tight memory pool to trigger spill during mid-stream cancel test"
        );
        cancelled.store(true, std::sync::atomic::Ordering::Relaxed);
        let _ = stream.next();
        drop(stream);
        drop(local2);
        assert_eq!(pool2.reserved_bytes(), 0, "pool leak on mid-query cancel");
    }

    // Step 3: Regression for CandidateJoin (`EXISTS` with correlated inequality) & `NOT IN`
    // feeding directly into `HashAgg` (mutating upstream schema / column layout).
    let probe_schema = Arc::new(Schema::new(vec![
        Field::new("grp", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("weight", DataType::Int64, false),
    ]));
    let events_schema = Arc::new(Schema::new(vec![
        Field::new("grp", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
    ]));
    let probe_batch = RowVector::new(
        Arc::clone(&probe_schema),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..200).map(|i| V::Int64(i % 10)).collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(0..200).map(V::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(0..200).map(|i| V::Int64(i * 3)).collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let events_batch = RowVector::new(
        Arc::clone(&events_schema),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..50).map(|i| V::Int64(i % 10)).collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(0..50).map(|i| V::Int64(i * 2)).collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let exists_cnt: i64 = (0..200i64).filter(|&i| i > 2 * (i % 10)).count() as i64;
    let exists_sum: i64 = (0..200i64)
        .filter(|&i| i > 2 * (i % 10))
        .map(|i| i * 3)
        .sum();
    let not_in_cnt: i64 = (0..200i64).filter(|&i| (i % 10) >= 5).count() as i64;
    let not_in_sum: i64 = (0..200i64).filter(|&i| (i % 10) >= 5).map(|i| i * 3).sum();
    for (sql, expected_cnt, expected_sum) in [
        (
            "SELECT COUNT(*), SUM(p.weight) FROM probe p WHERE EXISTS (SELECT 1 FROM events e WHERE e.grp = p.grp AND e.ts < p.ts)",
            exists_cnt,
            exists_sum,
        ),
        (
            "SELECT COUNT(*), SUM(p.weight) FROM probe p WHERE p.grp NOT IN (SELECT e.grp FROM events e WHERE e.ts < 10)",
            not_in_cnt,
            not_in_sum,
        ),
    ] {
        let (multi, _) = run_sql_with_mode(
            sql,
            &[
                ("probe", vec![probe_batch.clone()]),
                ("events", vec![events_batch.clone()]),
            ],
            2,
            64,
            None,
        );
        let (single, _) = run_sql_with_mode(
            sql,
            &[
                ("probe", vec![probe_batch.clone()]),
                ("events", vec![events_batch.clone()]),
            ],
            1,
            128,
            None,
        );
        assert_eq!(
            multi, single,
            "CandidateJoin/NotIn multi-driver mismatch for {sql}"
        );
        assert_eq!(
            multi,
            vec![vec![
                (V::Int64(expected_cnt), false),
                (V::Int64(expected_sum), false),
            ]],
            "CandidateJoin/NotIn exact result mismatch for {sql}"
        );
    }
}
