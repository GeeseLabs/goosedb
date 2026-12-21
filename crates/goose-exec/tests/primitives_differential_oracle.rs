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
//! 2. `FusedAggDriver` memory-pressure, mixed-fallback, spill-on-finalize, early-cancel chaos
//!    oracle vs baseline `HashAgg` (with hard `memory_pool.reserved_bytes() == 0` assertions) plus
//!    `CandidateJoin` / `NotIn` schema-mutation regressions;
//! 3. Real host C++ compilation (`c++ -std=c++17 -O2 -Wall -Wextra -Werror`) and lane-by-lane
//!    execution parity of `cuda_codegen::emit_cuda_c` against Rust `run_program_batch`.

use std::fmt::Write as _;
use std::process::Command;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlanner;
use goose_exec::execute_physical_plan;
use goose_exec::execute_physical_plan_stream;
use goose_exec::expr_compile::ExprCompiler;
use goose_exec::primitives::cuda_codegen::emit_cuda_c_named;
use goose_exec::primitives::hash::DEFAULT_HASH_SEED;
use goose_exec::primitives::key_pack::KeyPackLayout;
use goose_exec::primitives::lane_ir::KernelErrorKind;
use goose_exec::primitives::lane_ir::LaneLowerer;
use goose_exec::primitives::lane_ir::LaneType;
use goose_exec::primitives::lane_ir::TileRegisterFile;
use goose_exec::primitives::lane_ir::run_program_batch;
use goose_exec::primitives::span::ColumnKind;
use goose_exec::primitives::span::ErrorBitmapBuf;
use goose_exec::primitives::span::HostBatchView;
use goose_exec::primitives::span::MutColumnSpan;
use goose_exec::primitives::span::Wide128;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue as V;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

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
    let program = lowerer.finish(1);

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
// Layer 2: FusedAggDriver Chaos Oracle (Spill, Mixed Fallback, Cancel, Pool=0)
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
    primitives_on: bool,
) -> (Vec<NormRow>, u64) {
    let env_val = if primitives_on { "1" } else { "0" };
    let _guard = GlobalContext::builder_from_host()
        .env("GOOSE_EXEC_PRIMITIVES", env_val)
        .build()
        .enter();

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
            "memory pool leak detected (reserved_bytes != 0) for sql={sql}, drivers={num_drivers}, limit={memory_limit:?}, prim={primitives_on}"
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
        let (baseline, _) = run_sql_with_mode(sql, &[("t", morsels.clone())], 1, 512, None, false);
        for &drivers in &[1usize, 2, 4, 8] {
            let (prim_unbounded, _) =
                run_sql_with_mode(sql, &[("t", morsels.clone())], drivers, 512, None, true);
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
            let (prim_tight, spilled) = run_sql_with_mode(
                sql,
                &[("t", morsels.clone())],
                drivers,
                512,
                Some(limit),
                true,
            );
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
        let _guard = GlobalContext::builder_from_host()
            .env("GOOSE_EXEC_PRIMITIVES", "1")
            .build()
            .enter();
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
    for sql in [
        "SELECT COUNT(*), SUM(p.weight) FROM probe p WHERE EXISTS (SELECT 1 FROM events e WHERE e.grp = p.grp AND e.ts < p.ts)",
        "SELECT COUNT(*), SUM(p.weight) FROM probe p WHERE p.grp NOT IN (SELECT e.grp FROM events e WHERE e.ts < 10)",
    ] {
        let (prim, _) = run_sql_with_mode(
            sql,
            &[
                ("probe", vec![probe_batch.clone()]),
                ("events", vec![events_batch.clone()]),
            ],
            2,
            64,
            None,
            true,
        );
        let (base, _) = run_sql_with_mode(
            sql,
            &[
                ("probe", vec![probe_batch.clone()]),
                ("events", vec![events_batch.clone()]),
            ],
            2,
            64,
            None,
            false,
        );
        assert_eq!(
            prim, base,
            "CandidateJoin/NotIn regression mismatch for {sql}"
        );
    }
}

// ---------------------------------------------------------------------------
// Layer 3: cuda_codegen.rs Real Host C++ Compile (-Wall -Wextra -Werror) + Parity
// ---------------------------------------------------------------------------

fn find_cpp_compiler() -> Option<&'static str> {
    ["c++", "g++", "clang++"].into_iter().find(|&candidate| {
        Command::new(candidate)
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
    })
}

#[test]
fn cuda_codegen_host_cc_compile_and_lane_by_lane_parity() {
    let Some(compiler) = find_cpp_compiler() else {
        // Host without a C++ compiler (e.g. minimal Windows image).
        return;
    };

    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
        Field::new("u", DataType::UInt64, true),
        Field::new("f", DataType::Float64, true),
        Field::new("d", DataType::Decimal(12, 2), true),
        Field::new("flag", DataType::Boolean, true),
    ]));

    // Program 1: Filter + nested CASE WHEN (with dead div0) + arithmetic + decimal rescale + key
    // pack + hash.
    let mut l1 = LaneLowerer::new(&schema);
    let filt = Expr::BinaryExpr {
        left: Box::new(col(&schema, 0)),
        op: BinaryOp::Gt,
        right: Box::new(Expr::Literal(V::Int64(-50))),
        data_type: DataType::Boolean,
    };
    l1.lower_filter(&filt, &schema).unwrap();

    let case_expr = Expr::Case {
        operand: None,
        when_then: vec![
            (
                Expr::BinaryExpr {
                    left: Box::new(col(&schema, 1)),
                    op: BinaryOp::NotEq,
                    right: Box::new(Expr::Literal(V::Int64(0))),
                    data_type: DataType::Boolean,
                },
                Expr::BinaryExpr {
                    left: Box::new(Expr::BinaryExpr {
                        left: Box::new(col(&schema, 0)),
                        op: BinaryOp::Mul,
                        right: Box::new(Expr::Literal(V::Int64(3))),
                        data_type: DataType::Int64,
                    }),
                    op: BinaryOp::IntDiv,
                    right: Box::new(col(&schema, 1)),
                    data_type: DataType::Int64,
                },
            ),
            (
                col(&schema, 5),
                Expr::BinaryExpr {
                    left: Box::new(col(&schema, 0)),
                    op: BinaryOp::Add,
                    right: Box::new(Expr::Literal(V::Int64(7))),
                    data_type: DataType::Int64,
                },
            ),
        ],
        else_expr: Some(Box::new(Expr::Literal(V::Int64(-999)))),
        data_type: DataType::Int64,
    };
    let v_case = l1.lower_expr(&case_expr, &schema).unwrap();

    let dec_expr = Expr::BinaryExpr {
        left: Box::new(col(&schema, 4)),
        op: BinaryOp::Mul,
        right: Box::new(Expr::Literal(V::Decimal128(105, 12, 2))),
        data_type: DataType::Decimal(24, 4),
    };
    let v_dec = l1.lower_expr(&dec_expr, &schema).unwrap();

    let f_expr = Expr::BinaryExpr {
        left: Box::new(col(&schema, 3)),
        op: BinaryOp::Add,
        right: Box::new(Expr::Literal(V::Float64(1.25))),
        data_type: DataType::Float64,
    };
    let v_f = l1.lower_expr(&f_expr, &schema).unwrap();

    let key_layout = KeyPackLayout::plan(&[DataType::Int64], &[false]).unwrap();
    let v_key_in = l1.lower_expr(&col(&schema, 0), &schema).unwrap();
    let (key_reg, hash_reg) = l1.emit_key_pack_and_hash(&key_layout, &[v_key_in]).unwrap();

    l1.emit_store(0, v_case.reg, LaneType::I64);
    l1.emit_store(1, v_dec.reg, LaneType::Wide128);
    l1.emit_store(2, v_f.reg, LaneType::F64);
    l1.emit_store(3, hash_reg, LaneType::U64);
    l1.emit_store(4, key_reg, LaneType::U64);
    let prog1 = l1.finish(5);

    // Program 2: Error-emitting kernel (unguarded division by zero + integer overflow)
    let mut l2 = LaneLowerer::new(&schema);
    let err_expr = Expr::BinaryExpr {
        left: Box::new(col(&schema, 0)),
        op: BinaryOp::IntDiv,
        right: Box::new(col(&schema, 1)),
        data_type: DataType::Int64,
    };
    let v_err = l2.lower_expr(&err_expr, &schema).unwrap();
    l2.emit_store(0, v_err.reg, LaneType::I64);
    let prog2 = l2.finish(1);

    let cuda1 = emit_cuda_c_named(&prog1, "kernel_main");
    let cuda2 = emit_cuda_c_named(&prog2, "kernel_err");
    // Strip duplicate preamble from second kernel before embedding in one C++ translation unit.
    let cuda2_body = cuda2
        .split_once("extern \"C\" __global__")
        .map(|(_, rest)| format!("extern \"C\" __global__{rest}"))
        .unwrap();

    // Build deterministic 130-row input (crosses 2x 64-lane tiles + 2 tail lanes) with NULLs,
    // 0 divisors, -0.0, NaN, and sparse selection.
    let n = 130usize;
    let a_vals: Vec<i64> = (0..n).map(|i| (i as i64) * 5 - 80).collect();
    let b_vals: Vec<i64> = (0..n)
        .map(|i| match i % 7 {
            0 => 0,
            1 => -2,
            2 => 3,
            _ => (i % 9) as i64 + 1,
        })
        .collect();
    let u_vals: Vec<u64> = (0..n).map(|i| i as u64 * 11).collect();
    let f_vals: Vec<f64> = (0..n)
        .map(|i| match i % 5 {
            0 => -0.0,
            1 => 0.0,
            2 => f64::NAN,
            3 => 2.5,
            _ => -(i as f64) * 0.25,
        })
        .collect();
    let d_vals: Vec<i128> = (0..n).map(|i| (i as i128 - 40) * 1234).collect();
    let mut a_valid = MutableBitmap::new_all_set(n);
    let mut b_valid = MutableBitmap::new_all_set(n);
    let mut flag_bits = MutableBitmap::new_all_unset(n);
    for i in 0..n {
        if i % 11 == 0 {
            a_valid.unset(i);
        }
        if i % 13 == 0 {
            b_valid.unset(i);
        }
        if i % 2 == 0 {
            flag_bits.set(i);
        }
    }
    let a_valid_bm = a_valid.freeze();
    let b_valid_bm = b_valid.freeze();
    let flag_bm = flag_bits.freeze();

    let sel_indices: Vec<u32> = (0..n as u32).filter(|&i| i % 3 != 1).collect();
    let active_n = sel_indices.len();

    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&a_vals),
                nulls: Some(a_valid_bm.clone()),
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&b_vals),
                nulls: Some(b_valid_bm.clone()),
            }),
            Vector::Flat(FlatVector::UInt64 {
                values: AlignedBuffer::from_slice(&u_vals),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Float64 {
                values: AlignedBuffer::from_slice(&f_vals),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&d_vals),
                precision: 12,
                scale: 2,
                nulls: None,
            }),
            Vector::Flat(FlatVector::Boolean {
                values: flag_bm.clone(),
                nulls: None,
                len: n,
            }),
        ],
    )
    .unwrap()
    .with_selection(SelectivityVector::from_sorted_u32_indices(n, &sel_indices));

    // Run Rust `run_program_batch` on Program 1
    let view = HostBatchView::from_row_vector(&batch, None).unwrap();
    let words = active_n.div_ceil(64);
    let mut r_out0 = MutableBuffer::<i64>::zeroed(active_n);
    let mut r_out1 = MutableBuffer::<Wide128>::zeroed(active_n);
    let mut r_out2 = MutableBuffer::<f64>::zeroed(active_n);
    let mut r_out3 = MutableBuffer::<u64>::zeroed(active_n);
    let mut r_out4 = MutableBuffer::<u64>::zeroed(active_n);
    let mut r_v0 = vec![0u64; words];
    let mut r_v1 = vec![0u64; words];
    let mut r_v2 = vec![0u64; words];
    let mut r_v3 = vec![0u64; words];
    let mut r_v4 = vec![0u64; words];
    let mut r_err1 = ErrorBitmapBuf::with_capacity(active_n);
    let mut regs1 = TileRegisterFile::for_program(&prog1);
    let mut outs1 = [
        MutColumnSpan {
            data: r_out0.as_mut_slice().as_mut_ptr() as *mut u8,
            valid_bits: r_v0.as_mut_ptr(),
            len: active_n as u32,
            elem_stride: 8,
            kind: ColumnKind::Int64 as u8,
            flags: 0,
            precision: 0,
            scale: 0,
            _pad: [0; 2],
        },
        MutColumnSpan {
            data: r_out1.as_mut_slice().as_mut_ptr() as *mut u8,
            valid_bits: r_v1.as_mut_ptr(),
            len: active_n as u32,
            elem_stride: 16,
            kind: ColumnKind::Decimal128 as u8,
            flags: 0,
            precision: 24,
            scale: 4,
            _pad: [0; 2],
        },
        MutColumnSpan {
            data: r_out2.as_mut_slice().as_mut_ptr() as *mut u8,
            valid_bits: r_v2.as_mut_ptr(),
            len: active_n as u32,
            elem_stride: 8,
            kind: ColumnKind::Float64 as u8,
            flags: 0,
            precision: 0,
            scale: 0,
            _pad: [0; 2],
        },
        MutColumnSpan {
            data: r_out3.as_mut_slice().as_mut_ptr() as *mut u8,
            valid_bits: r_v3.as_mut_ptr(),
            len: active_n as u32,
            elem_stride: 8,
            kind: ColumnKind::UInt64 as u8,
            flags: 0,
            precision: 0,
            scale: 0,
            _pad: [0; 2],
        },
        MutColumnSpan {
            data: r_out4.as_mut_slice().as_mut_ptr() as *mut u8,
            valid_bits: r_v4.as_mut_ptr(),
            len: active_n as u32,
            elem_stride: 8,
            kind: ColumnKind::UInt64 as u8,
            flags: 0,
            precision: 0,
            scale: 0,
            _pad: [0; 2],
        },
    ];
    let (_, rust_err_kind1) = unsafe {
        run_program_batch(
            &prog1,
            view.cols_slice(),
            &mut outs1,
            view.sel_slice(),
            active_n as u32,
            r_err1.as_mut_ptr(),
            &mut regs1,
        )
    };
    assert_eq!(rust_err_kind1, KernelErrorKind::None);
    assert!(!r_err1.any_error());

    // Run Rust `run_program_batch` on Program 2 (error-emitting)
    let mut r_err2_out = MutableBuffer::<i64>::zeroed(active_n);
    let mut r_err2_v = vec![0u64; words];
    let mut r_err2_bits = ErrorBitmapBuf::with_capacity(active_n);
    let mut regs2 = TileRegisterFile::for_program(&prog2);
    let mut outs2 = [MutColumnSpan {
        data: r_err2_out.as_mut_slice().as_mut_ptr() as *mut u8,
        valid_bits: r_err2_v.as_mut_ptr(),
        len: active_n as u32,
        elem_stride: 8,
        kind: ColumnKind::Int64 as u8,
        flags: 0,
        precision: 0,
        scale: 0,
        _pad: [0; 2],
    }];
    let (_, rust_err_kind2) = unsafe {
        run_program_batch(
            &prog2,
            view.cols_slice(),
            &mut outs2,
            view.sel_slice(),
            active_n as u32,
            r_err2_bits.as_mut_ptr(),
            &mut regs2,
        )
    };
    assert_eq!(rust_err_kind2, KernelErrorKind::DivisionByZero);
    assert!(r_err2_bits.any_error());
    let rust_err2_words: Vec<u64> = r_err2_bits.words().to_vec();

    // Also generate 10 randomized `LaneProgram`s (nested i64 arith + CASE + guards) and verify
    // every lane of every randomized kernel in the same `-Wall -Wextra -Werror` C++ build!
    let mut rand_rng = Rng::new(0x51a7_c0de_f00d_7777);
    let mut rand_kernels_cpp = String::new();
    let mut rand_checks_cpp = String::new();
    let rand_schema = Arc::new(Schema::new(vec![
        Field::new("i64_a", DataType::Int64, true),
        Field::new("i32_b", DataType::Int32, true),
        Field::new("f64_d", DataType::Float64, true),
        Field::new("dec10_f", DataType::Decimal(10, 2), true),
        Field::new("b_flag", DataType::Boolean, true),
    ]));
    // Reuse cols[0], cols[1], cols[3], cols[4], cols[5] as schema indices via direct exprs on
    // `schema`:
    let mut rand_exprs: Vec<Expr> = (0..10)
        .map(|k| {
            let mut e = col(&schema, 0);
            for step in 0..(2 + (k % 3)) {
                let rhs = match (k + step) % 4 {
                    0 => col(&schema, 1),
                    1 => Expr::Literal(V::Int64(((rand_rng.gen_range(9) as i64) - 4).max(1))),
                    2 => col(&schema, 0),
                    _ => Expr::Case {
                        operand: None,
                        when_then: vec![(
                            col(&schema, 5),
                            Expr::BinaryExpr {
                                left: Box::new(col(&schema, 0)),
                                op: BinaryOp::Add,
                                right: Box::new(Expr::Literal(V::Int64(5))),
                                data_type: DataType::Int64,
                            },
                        )],
                        else_expr: Some(Box::new(col(&schema, 1))),
                        data_type: DataType::Int64,
                    },
                };
                let op = [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul][(k + step) % 3];
                e = Expr::BinaryExpr {
                    left: Box::new(e),
                    op,
                    right: Box::new(rhs),
                    data_type: DataType::Int64,
                };
            }
            e
        })
        .collect();
    // Append dedicated F64 `Cmp64` kernels (comparing col 3 containing `-0.0`, `+0.0`, `NaN`,
    // positive and negative floats against `0.0` and `NaN`) so `cmp_f64_total` is compiled and
    // verified lane-by-lane against Rust `OrderedF64` under `-Wall -Wextra -Werror`.
    for rhs_val in [0.0f64, f64::NAN] {
        let mut bitmask = Expr::Literal(V::Int64(0));
        for (bit, op) in [
            BinaryOp::Lt,
            BinaryOp::LtEq,
            BinaryOp::Eq,
            BinaryOp::GtEq,
            BinaryOp::Gt,
            BinaryOp::NotEq,
        ]
        .into_iter()
        .enumerate()
        {
            let cmp = Expr::BinaryExpr {
                left: Box::new(col(&schema, 3)),
                op,
                right: Box::new(Expr::Literal(V::Float64(rhs_val))),
                data_type: DataType::Boolean,
            };
            let term = Expr::Case {
                operand: None,
                when_then: vec![(cmp, Expr::Literal(V::Int64(1i64 << bit)))],
                else_expr: Some(Box::new(Expr::Literal(V::Int64(0)))),
                data_type: DataType::Int64,
            };
            bitmask = Expr::BinaryExpr {
                left: Box::new(bitmask),
                op: BinaryOp::Add,
                right: Box::new(term),
                data_type: DataType::Int64,
            };
        }
        rand_exprs.push(bitmask);
    }
    let _ = rand_schema;
    let mut saw_cmp_f64_total = false;
    for (k, expr) in rand_exprs.iter().enumerate() {
        let mut lr = LaneLowerer::new(&schema);
        let lv = lr.lower_expr(expr, &schema).unwrap();
        lr.emit_store(0, lv.reg, LaneType::I64);
        let rp = lr.finish(1);
        let kname = format!("kernel_rand_{k}");
        let src = emit_cuda_c_named(&rp, &kname);
        let body = src
            .split_once("extern \"C\" __global__")
            .map(|(_, rest)| format!("extern \"C\" __global__{rest}"))
            .unwrap();
        if body.contains("cmp_f64_total") {
            saw_cmp_f64_total = true;
        }
        rand_kernels_cpp.push_str(&body);
        rand_kernels_cpp.push('\n');

        let mut ro = MutableBuffer::<i64>::zeroed(active_n);
        let mut rv = vec![0u64; words];
        let mut re = ErrorBitmapBuf::with_capacity(active_n);
        let mut rregs = TileRegisterFile::for_program(&rp);
        let mut routs = [MutColumnSpan {
            data: ro.as_mut_slice().as_mut_ptr() as *mut u8,
            valid_bits: rv.as_mut_ptr(),
            len: active_n as u32,
            elem_stride: 8,
            kind: ColumnKind::Int64 as u8,
            flags: 0,
            precision: 0,
            scale: 0,
            _pad: [0; 2],
        }];
        let _ = unsafe {
            run_program_batch(
                &rp,
                view.cols_slice(),
                &mut routs,
                view.sel_slice(),
                active_n as u32,
                re.as_mut_ptr(),
                &mut rregs,
            )
        };
        let _ = write!(rand_checks_cpp, "    {{ static const int64_t eo[] = {{");
        for (i, v) in ro.as_slice().iter().enumerate() {
            if i > 0 {
                rand_checks_cpp.push_str(", ");
            }
            let _ = write!(rand_checks_cpp, "{v}LL");
        }
        let _ = write!(rand_checks_cpp, "}}; static const uint64_t ev[] = {{");
        for (i, v) in rv.iter().enumerate() {
            if i > 0 {
                rand_checks_cpp.push_str(", ");
            }
            let _ = write!(rand_checks_cpp, "{v}ULL");
        }
        let _ = write!(rand_checks_cpp, "}}; static const uint64_t ee[] = {{");
        for (i, v) in re.words().iter().enumerate() {
            if i > 0 {
                rand_checks_cpp.push_str(", ");
            }
            let _ = write!(rand_checks_cpp, "{v}ULL");
        }
        let _ = writeln!(
            rand_checks_cpp,
            "}};\n\
             \x20     std::vector<int64_t> go(ACTIVE_N, 0);\n\
             \x20     std::vector<uint64_t> gv(WORDS, 0ULL), ge(WORDS, 0ULL);\n\
             \x20     MutColumnSpan gouts[1] = {{ MutColumnSpan{{(uint8_t*)go.data(), gv.data(), ACTIVE_N, 8, {k_i64}, 0, 0, 0, {{0,0}}}} }};\n\
             \x20     for (uint32_t lane = 0; lane < ACTIVE_N; ++lane) {{\n\
             \x20         blockIdx.x = lane / 64; threadIdx.x = lane % 64;\n\
             \x20         {kname}(cols, gouts, sel_arr, ACTIVE_N, ge.data());\n\
             \x20     }}\n\
             \x20     for (uint32_t w = 0; w < WORDS; ++w) {{\n\
             \x20         if (gv[w] != ev[w] || ge[w] != ee[w]) {{ std::fprintf(stderr, \"{kname} mask/err mismatch w=%u\\n\", w); return 20 + {k}; }}\n\
             \x20     }}\n\
             \x20     for (uint32_t lane = 0; lane < ACTIVE_N; ++lane) {{\n\
             \x20         if (((gv[lane >> 6] >> (lane & 63)) & 1ULL) && !((ge[lane >> 6] >> (lane & 63)) & 1ULL) && go[lane] != eo[lane]) {{\n\
             \x20             std::fprintf(stderr, \"{kname} val mismatch lane=%u\\n\", lane); return 40 + {k};\n\
             \x20         }}\n\
             \x20     }}\n\
             \x20   }}",
            k_i64 = ColumnKind::Int64 as u8,
        );
    }
    assert!(
        saw_cmp_f64_total,
        "expected F64 Cmp64 kernel body to call cmp_f64_total"
    );

    // Generate C++ host harness that embeds `cuda1` + `cuda2_body` verbatim and checks every lane.
    let mut cpp = String::with_capacity(32 * 1024);
    cpp.push_str(
        r#"#include <cmath>
#include <cstdio>
#include <cstdint>
#include <cstring>
#include <vector>

#define __global__
#define __device__ static inline
#define __forceinline__
#define __restrict__

struct Dim3 { uint32_t x; };
static Dim3 blockIdx{0};
static Dim3 blockDim{1};
static Dim3 threadIdx{0};

static inline int __float_as_int(float v) { int b = 0; std::memcpy(&b, &v, 4); return b; }
static inline long long __double_as_longlong(double v) { long long b = 0; std::memcpy(&b, &v, 8); return b; }
static inline double __longlong_as_double(long long b) { double v = 0.0; std::memcpy(&v, &b, 8); return v; }
static inline unsigned long long atomicOr(unsigned long long* addr, unsigned long long val) {
    unsigned long long old = *addr;
    *addr = old | val;
    return old;
}
using std::isnan;
"#,
    );
    cpp.push_str(&cuda1);
    cpp.push('\n');
    cpp.push_str(&cuda2_body);
    cpp.push('\n');
    cpp.push_str(&rand_kernels_cpp);

    // Serialize input arrays and expected Rust outputs into `main()`.
    let _ = writeln!(cpp, "\nint main() {{");
    let _ = writeln!(cpp, "    const uint32_t N = {n};");
    let _ = writeln!(cpp, "    const uint32_t ACTIVE_N = {active_n};");
    let _ = writeln!(cpp, "    const uint32_t WORDS = {words};");

    // Emit column arrays
    let emit_i64 = |cpp: &mut String, name: &str, vals: &[i64]| {
        let _ = write!(cpp, "    static const int64_t {name}[] = {{");
        for (i, v) in vals.iter().enumerate() {
            if i > 0 {
                cpp.push_str(", ");
            }
            let _ = write!(cpp, "{v}LL");
        }
        cpp.push_str("};\n");
    };
    let emit_u64 = |cpp: &mut String, name: &str, vals: &[u64]| {
        let _ = write!(cpp, "    static const uint64_t {name}[] = {{");
        for (i, v) in vals.iter().enumerate() {
            if i > 0 {
                cpp.push_str(", ");
            }
            let _ = write!(cpp, "{v}ULL");
        }
        cpp.push_str("};\n");
    };
    let emit_u32 = |cpp: &mut String, name: &str, vals: &[u32]| {
        let _ = write!(cpp, "    static const uint32_t {name}[] = {{");
        for (i, v) in vals.iter().enumerate() {
            if i > 0 {
                cpp.push_str(", ");
            }
            let _ = write!(cpp, "{v}U");
        }
        cpp.push_str("};\n");
    };
    let bm_words =
        |bm: &Bitmap| -> Vec<u64> { (0..bm.len().div_ceil(64)).map(|w| bm.get_word(w)).collect() };

    emit_i64(&mut cpp, "col_a", &a_vals);
    emit_u64(&mut cpp, "col_a_valid", &bm_words(&a_valid_bm));
    emit_i64(&mut cpp, "col_b", &b_vals);
    emit_u64(&mut cpp, "col_b_valid", &bm_words(&b_valid_bm));
    emit_u64(&mut cpp, "col_u", &u_vals);
    let f_bits: Vec<u64> = f_vals.iter().map(|v| v.to_bits()).collect();
    emit_u64(&mut cpp, "col_f_bits", &f_bits);
    let d_lo: Vec<u64> = d_vals.iter().map(|&v| Wide128::from_i128(v).lo).collect();
    let d_hi: Vec<i64> = d_vals.iter().map(|&v| Wide128::from_i128(v).hi).collect();
    emit_u64(&mut cpp, "col_d_lo", &d_lo);
    emit_i64(&mut cpp, "col_d_hi", &d_hi);
    emit_u64(&mut cpp, "col_flag", &bm_words(&flag_bm));
    emit_u32(&mut cpp, "sel_arr", &sel_indices);

    // Expected outputs from Rust
    emit_i64(&mut cpp, "exp_out0", r_out0.as_slice());
    emit_u64(&mut cpp, "exp_v0", &r_v0);
    let exp_d_lo: Vec<u64> = r_out1.as_slice().iter().map(|w| w.lo).collect();
    let exp_d_hi: Vec<i64> = r_out1.as_slice().iter().map(|w| w.hi).collect();
    emit_u64(&mut cpp, "exp_out1_lo", &exp_d_lo);
    emit_i64(&mut cpp, "exp_out1_hi", &exp_d_hi);
    emit_u64(&mut cpp, "exp_v1", &r_v1);
    let exp_f_bits: Vec<u64> = r_out2.as_slice().iter().map(|v| v.to_bits()).collect();
    emit_u64(&mut cpp, "exp_out2_bits", &exp_f_bits);
    emit_u64(&mut cpp, "exp_v2", &r_v2);
    emit_u64(&mut cpp, "exp_out3", r_out3.as_slice());
    emit_u64(&mut cpp, "exp_v3", &r_v3);
    emit_u64(&mut cpp, "exp_out4", r_out4.as_slice());
    emit_u64(&mut cpp, "exp_v4", &r_v4);
    emit_u64(&mut cpp, "exp_err2", &rust_err2_words);

    cpp.push_str(&format!(
        r#"
    std::vector<double> col_f(N);
    std::vector<Wide128> col_d(N);
    for (uint32_t i = 0; i < N; ++i) {{
        std::memcpy(&col_f[i], &col_f_bits[i], 8);
        col_d[i] = Wide128{{col_d_lo[i], col_d_hi[i]}};
    }}

    ColumnSpan cols[6] = {{
        ColumnSpan{{(const uint8_t*)col_a, nullptr, col_a_valid, N, 0, 8, {k_i64}, 0, 0, 0, {{0,0}}}},
        ColumnSpan{{(const uint8_t*)col_b, nullptr, col_b_valid, N, 0, 8, {k_i64}, 0, 0, 0, {{0,0}}}},
        ColumnSpan{{(const uint8_t*)col_u, nullptr, nullptr, N, 0, 8, {k_u64}, 0, 0, 0, {{0,0}}}},
        ColumnSpan{{(const uint8_t*)col_f.data(), nullptr, nullptr, N, 0, 8, {k_f64}, 0, 0, 0, {{0,0}}}},
        ColumnSpan{{(const uint8_t*)col_d.data(), nullptr, nullptr, N, 0, 16, {k_dec}, 0, 12, 2, {{0,0}}}},
        ColumnSpan{{(const uint8_t*)col_flag, nullptr, nullptr, N, 0, 0, {k_bool}, 0, 0, 0, {{0,0}}}},
    }};

    std::vector<int64_t> out0(ACTIVE_N, 0);
    std::vector<Wide128> out1(ACTIVE_N, Wide128{{0ULL, 0LL}});
    std::vector<double> out2(ACTIVE_N, 0.0);
    std::vector<uint64_t> out3(ACTIVE_N, 0ULL);
    std::vector<uint64_t> out4(ACTIVE_N, 0ULL);
    std::vector<uint64_t> v0(WORDS, 0ULL), v1(WORDS, 0ULL), v2(WORDS, 0ULL), v3(WORDS, 0ULL), v4(WORDS, 0ULL);
    std::vector<uint64_t> err1(WORDS, 0ULL);

    MutColumnSpan outs[5] = {{
        MutColumnSpan{{(uint8_t*)out0.data(), v0.data(), ACTIVE_N, 8, {k_i64}, 0, 0, 0, {{0,0}}}},
        MutColumnSpan{{(uint8_t*)out1.data(), v1.data(), ACTIVE_N, 16, {k_dec}, 0, 24, 4, {{0,0}}}},
        MutColumnSpan{{(uint8_t*)out2.data(), v2.data(), ACTIVE_N, 8, {k_f64}, 0, 0, 0, {{0,0}}}},
        MutColumnSpan{{(uint8_t*)out3.data(), v3.data(), ACTIVE_N, 8, {k_u64}, 0, 0, 0, {{0,0}}}},
        MutColumnSpan{{(uint8_t*)out4.data(), v4.data(), ACTIVE_N, 8, {k_u64}, 0, 0, 0, {{0,0}}}},
    }};

    blockDim.x = 64;
    for (uint32_t lane = 0; lane < ACTIVE_N; ++lane) {{
        blockIdx.x = lane / 64;
        threadIdx.x = lane % 64;
        kernel_main(cols, outs, sel_arr, ACTIVE_N, err1.data());
    }}

    for (uint32_t w = 0; w < WORDS; ++w) {{
        if (err1[w] != 0ULL) {{ std::fprintf(stderr, "unexpected err1 word %u = %llu\n", w, (unsigned long long)err1[w]); return 1; }}
        if (v0[w] != exp_v0[w] || v1[w] != exp_v1[w] || v2[w] != exp_v2[w] || v3[w] != exp_v3[w] || v4[w] != exp_v4[w]) {{
            std::fprintf(stderr, "valid mask mismatch at word %u\n", w);
            return 2;
        }}
    }}
    for (uint32_t lane = 0; lane < ACTIVE_N; ++lane) {{
        if (((v0[lane >> 6] >> (lane & 63)) & 1ULL) && out0[lane] != exp_out0[lane]) {{
            std::fprintf(stderr, "out0 mismatch lane %u: got %lld exp %lld\n", lane, (long long)out0[lane], (long long)exp_out0[lane]);
            return 3;
        }}
        if (((v1[lane >> 6] >> (lane & 63)) & 1ULL) && (out1[lane].lo != exp_out1_lo[lane] || out1[lane].hi != exp_out1_hi[lane])) {{
            std::fprintf(stderr, "out1 mismatch lane %u\n", lane);
            return 4;
        }}
        if ((v2[lane >> 6] >> (lane & 63)) & 1ULL) {{
            uint64_t got_b = 0; std::memcpy(&got_b, &out2[lane], 8);
            double exp_d = 0.0; std::memcpy(&exp_d, &exp_out2_bits[lane], 8);
            if (!(isnan(out2[lane]) && isnan(exp_d)) && got_b != exp_out2_bits[lane]) {{
                std::fprintf(stderr, "out2 mismatch lane %u\n", lane);
                return 5;
            }}
        }}
        if (((v3[lane >> 6] >> (lane & 63)) & 1ULL) && out3[lane] != exp_out3[lane]) {{
            std::fprintf(stderr, "out3 mismatch lane %u: got %llu exp %llu\n", lane, (unsigned long long)out3[lane], (unsigned long long)exp_out3[lane]);
            return 6;
        }}
        if (((v4[lane >> 6] >> (lane & 63)) & 1ULL) && out4[lane] != exp_out4[lane]) {{
            std::fprintf(stderr, "out4 mismatch lane %u\n", lane);
            return 7;
        }}
    }}

    // Verify error-emitting kernel_err matches Rust err_bits bit-for-bit.
    std::vector<int64_t> out_e(ACTIVE_N, 0);
    std::vector<uint64_t> ve(WORDS, 0ULL), err2(WORDS, 0ULL);
    MutColumnSpan outs_e[1] = {{
        MutColumnSpan{{(uint8_t*)out_e.data(), ve.data(), ACTIVE_N, 8, {k_i64}, 0, 0, 0, {{0,0}}}},
    }};
    for (uint32_t lane = 0; lane < ACTIVE_N; ++lane) {{
        blockIdx.x = lane / 64;
        threadIdx.x = lane % 64;
        kernel_err(cols, outs_e, sel_arr, ACTIVE_N, err2.data());
    }}
    for (uint32_t w = 0; w < WORDS; ++w) {{
        if (err2[w] != exp_err2[w]) {{
            std::fprintf(stderr, "err2 mismatch at word %u: got %llu exp %llu\n", w, (unsigned long long)err2[w], (unsigned long long)exp_err2[w]);
            return 8;
        }}
    }}
    {rand_checks}
    (void){seed}ULL;
    return 0;
}}
"#,
        k_i64 = ColumnKind::Int64 as u8,
        k_u64 = ColumnKind::UInt64 as u8,
        k_f64 = ColumnKind::Float64 as u8,
        k_dec = ColumnKind::Decimal128 as u8,
        k_bool = ColumnKind::Bool as u8,
        rand_checks = rand_checks_cpp,
        seed = DEFAULT_HASH_SEED,
    ));

    let dir = tempfile::tempdir().unwrap();
    let src_path = dir.path().join("cuda_parity_test.cpp");
    let bin_path = dir.path().join("cuda_parity_bin");
    std::fs::write(&src_path, &cpp).unwrap();

    let compile = Command::new(compiler)
        .args(["-std=c++17", "-O2", "-Wall", "-Wextra", "-Werror", "-o"])
        .arg(&bin_path)
        .arg(&src_path)
        .arg("-lm")
        .output()
        .unwrap();
    assert!(
        compile.status.success(),
        "C++ compile of cuda_codegen failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&compile.stdout),
        String::from_utf8_lossy(&compile.stderr),
    );

    let run = Command::new(&bin_path).output().unwrap();
    assert!(
        run.status.success(),
        "Host-compiled cuda_codegen parity binary failed (code={:?}):\nstdout: {}\nstderr: {}",
        run.status.code(),
        String::from_utf8_lossy(&run.stdout),
        String::from_utf8_lossy(&run.stderr),
    );
}
