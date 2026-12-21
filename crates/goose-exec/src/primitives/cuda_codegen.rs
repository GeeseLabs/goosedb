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

//! Zero-dependency CUDA C code generator for [`LaneProgram`].
//!
//! Emits self-contained CUDA C source defining the identical `#[repr(C)]` POD
//! descriptors (`Wide128`, `ColumnSpan`, `MutColumnSpan`), carry-chain 128-bit
//! arithmetic helpers, deterministic `hash_mix64`, and an `extern "C" __global__`
//! entry point matching the CPU C-ABI signature (`FusedKernelFn`).

use std::fmt::Write;

use crate::primitives::lane_ir::CmpOp;
use crate::primitives::lane_ir::KernelBackend;
use crate::primitives::lane_ir::LaneInst;
use crate::primitives::lane_ir::LaneProgram;
use crate::primitives::lane_ir::LaneType;

/// Code-generation backend emitting standalone CUDA C source text.
#[derive(Clone, Debug)]
pub struct CudaCodegenBackend {
    pub kernel_name: String,
}

impl Default for CudaCodegenBackend {
    fn default() -> Self {
        Self {
            kernel_name: "goose_fused_kernel".to_string(),
        }
    }
}

impl KernelBackend for CudaCodegenBackend {
    type Compiled = String;

    fn compile(&self, program: &LaneProgram) -> Self::Compiled {
        emit_cuda_c_named(program, &self.kernel_name)
    }
}

/// Emits a standalone CUDA C translation unit containing `__global__ void goose_fused_kernel(...)`.
pub fn emit_cuda_c(program: &LaneProgram) -> String {
    emit_cuda_c_named(program, "goose_fused_kernel")
}

/// Emits a standalone CUDA C translation unit with a custom `__global__` kernel symbol name.
pub fn emit_cuda_c_named(program: &LaneProgram, kernel_name: &str) -> String {
    let mut out = String::with_capacity(4096 + program.insts.len() * 128);
    out.push_str(CUDA_PREAMBLE);

    let _ = writeln!(
        out,
        "extern \"C\" __global__ void {kernel_name}(\n\
         \x20   const ColumnSpan* __restrict__ cols,\n\
         \x20   MutColumnSpan* __restrict__ outs,\n\
         \x20   const uint32_t* __restrict__ sel,\n\
         \x20   uint32_t n,\n\
         \x20   uint64_t* __restrict__ err_bits\n\
         ) {{"
    );
    out.push_str("    uint32_t lane = blockIdx.x * blockDim.x + threadIdx.x;\n");
    out.push_str("    if (lane >= n) return;\n");
    out.push_str("    uint32_t row = (sel != nullptr) ? sel[lane] : lane;\n");
    out.push_str("    bool active = true;\n");
    out.push_str("    bool lane_err = false;\n");

    // Declare every SSA register and its validity flag upfront.
    for (idx, ty) in program.reg_types.iter().enumerate() {
        let c_ty = match ty {
            LaneType::Bool => "bool",
            LaneType::I64 => "int64_t",
            LaneType::U64 => "uint64_t",
            LaneType::F64 => "double",
            LaneType::Wide128 => "Wide128",
        };
        let init = match ty {
            LaneType::Bool => "false",
            LaneType::I64 | LaneType::U64 => "0",
            LaneType::F64 => "0.0",
            LaneType::Wide128 => "{0ULL, 0LL}",
        };
        let _ = writeln!(out, "    {c_ty} r{idx} = {init}; bool v{idx} = false;");
    }

    for inst in &program.insts {
        emit_inst(&mut out, inst, &program.reg_types);
    }

    out.push_str(
        "    if (lane_err && active && err_bits != nullptr) {\n\
         \x20       atomicOr((unsigned long long*)&err_bits[lane >> 6], 1ULL << (lane & 63U));\n\
         \x20   }\n\
         }\n",
    );
    out
}

fn cmp_symbol(op: CmpOp) -> &'static str {
    match op {
        CmpOp::Eq => "==",
        CmpOp::NotEq => "!=",
        CmpOp::Lt => "<",
        CmpOp::LtEq => "<=",
        CmpOp::Gt => ">",
        CmpOp::GtEq => ">=",
    }
}

fn emit_inst(out: &mut String, inst: &LaneInst, reg_types: &[LaneType]) {
    match *inst {
        LaneInst::LoadCol { dst, col_idx, ty } => {
            let d = dst.0;
            let loader = match ty {
                LaneType::Bool => "load_bool",
                LaneType::I64 => "load_i64",
                LaneType::U64 => "load_u64",
                LaneType::F64 => "load_f64",
                LaneType::Wide128 => "load_wide128",
            };
            let _ = writeln!(
                out,
                "    v{d} = active && span_is_valid(&cols[{col_idx}], row); \
                 if (v{d}) r{d} = {loader}(&cols[{col_idx}], row);"
            );
        }
        LaneInst::LoadStrPack64 {
            dst,
            col_idx,
            max_bytes,
        } => {
            let d = dst.0;
            let _ = writeln!(
                out,
                "    v{d} = active && span_is_valid(&cols[{col_idx}], row); \
                 if (v{d}) {{ bool _ok = false; r{d} = load_str_pack64(&cols[{col_idx}], row, {max_bytes}U, &_ok); if (!_ok) lane_err = true; }}"
            );
        }
        LaneInst::Const64 { dst, bits, ty } => {
            let d = dst.0;
            match ty {
                LaneType::Bool => {
                    let b = if bits != 0 { "true" } else { "false" };
                    let _ = writeln!(out, "    v{d} = active; r{d} = {b};");
                }
                LaneType::I64 => {
                    let v = bits as i64;
                    let _ = writeln!(out, "    v{d} = active; r{d} = (int64_t){v}LL;");
                }
                LaneType::U64 => {
                    let _ = writeln!(out, "    v{d} = active; r{d} = {bits}ULL;");
                }
                LaneType::F64 => {
                    let _ = writeln!(
                        out,
                        "    v{d} = active; r{d} = __longlong_as_double((long long){bits}ULL);"
                    );
                }
                LaneType::Wide128 => {}
            }
        }
        LaneInst::Const128 { dst, value } => {
            let d = dst.0;
            let _ = writeln!(
                out,
                "    v{d} = active; r{d} = Wide128{{{}ULL, {}LL}};",
                value.lo, value.hi
            );
        }
        LaneInst::ConstNull { dst, .. } => {
            let _ = writeln!(out, "    v{} = false;", dst.0);
        }
        LaneInst::Add64 {
            dst,
            lhs,
            rhs,
            ty,
            checked,
        } => {
            let (d, l, r) = (dst.0, lhs.0, rhs.0);
            if ty == LaneType::I64 && checked {
                let _ = writeln!(
                    out,
                    "    v{d} = active && v{l} && v{r}; \
                     if (v{d}) {{ bool _ov = false; r{d} = checked_add_i64(r{l}, r{r}, &_ov); if (_ov) lane_err = true; }}"
                );
            } else {
                let _ = writeln!(
                    out,
                    "    v{d} = active && v{l} && v{r}; if (v{d}) r{d} = r{l} + r{r};"
                );
            }
        }
        LaneInst::Sub64 {
            dst,
            lhs,
            rhs,
            ty,
            checked,
        } => {
            let (d, l, r) = (dst.0, lhs.0, rhs.0);
            if ty == LaneType::I64 && checked {
                let _ = writeln!(
                    out,
                    "    v{d} = active && v{l} && v{r}; \
                     if (v{d}) {{ bool _ov = false; r{d} = checked_sub_i64(r{l}, r{r}, &_ov); if (_ov) lane_err = true; }}"
                );
            } else {
                let _ = writeln!(
                    out,
                    "    v{d} = active && v{l} && v{r}; if (v{d}) r{d} = r{l} - r{r};"
                );
            }
        }
        LaneInst::Mul64 {
            dst,
            lhs,
            rhs,
            ty,
            checked,
        } => {
            let (d, l, r) = (dst.0, lhs.0, rhs.0);
            if ty == LaneType::I64 && checked {
                let _ = writeln!(
                    out,
                    "    v{d} = active && v{l} && v{r}; \
                     if (v{d}) {{ bool _ov = false; r{d} = checked_mul_i64(r{l}, r{r}, &_ov); if (_ov) lane_err = true; }}"
                );
            } else {
                let _ = writeln!(
                    out,
                    "    v{d} = active && v{l} && v{r}; if (v{d}) r{d} = r{l} * r{r};"
                );
            }
        }
        LaneInst::Div64 { dst, lhs, rhs, ty } => {
            let (d, l, r) = (dst.0, lhs.0, rhs.0);
            if ty == LaneType::F64 {
                let _ = writeln!(
                    out,
                    "    v{d} = active && v{l} && v{r}; \
                     if (v{d}) {{ if (r{r} == 0.0) {{ lane_err = true; r{d} = 0.0; }} else {{ r{d} = r{l} / r{r}; }} }}"
                );
            } else {
                let _ = writeln!(
                    out,
                    "    v{d} = active && v{l} && v{r}; \
                     if (v{d}) {{ if (r{r} == 0) {{ lane_err = true; r{d} = 0; }} else {{ r{d} = r{l} / r{r}; }} }}"
                );
            }
        }
        LaneInst::Rem64 { dst, lhs, rhs, .. } => {
            let (d, l, r) = (dst.0, lhs.0, rhs.0);
            let _ = writeln!(
                out,
                "    v{d} = active && v{l} && v{r}; \
                 if (v{d}) {{ if (r{r} == 0) {{ lane_err = true; r{d} = 0; }} else {{ r{d} = r{l} % r{r}; }} }}"
            );
        }
        LaneInst::Neg64 { dst, src, .. } => {
            let (d, s) = (dst.0, src.0);
            let _ = writeln!(out, "    v{d} = active && v{s}; if (v{d}) r{d} = -r{s};");
        }
        LaneInst::Add128 {
            dst,
            lhs,
            rhs,
            max_precision,
        } => {
            let (d, l, r) = (dst.0, lhs.0, rhs.0);
            let _ = writeln!(
                out,
                "    v{d} = active && v{l} && v{r}; \
                 if (v{d}) {{ bool _ov = false; r{d} = wide128_add(r{l}, r{r}, {max_precision}U, &_ov); if (_ov) lane_err = true; }}"
            );
        }
        LaneInst::Sub128 {
            dst,
            lhs,
            rhs,
            max_precision,
        } => {
            let (d, l, r) = (dst.0, lhs.0, rhs.0);
            let _ = writeln!(
                out,
                "    v{d} = active && v{l} && v{r}; \
                 if (v{d}) {{ bool _ov = false; r{d} = wide128_sub(r{l}, r{r}, {max_precision}U, &_ov); if (_ov) lane_err = true; }}"
            );
        }
        LaneInst::Mul128 {
            dst,
            lhs,
            rhs,
            scale_shift,
            max_precision,
        } => {
            let (d, l, r) = (dst.0, lhs.0, rhs.0);
            let _ = writeln!(
                out,
                "    v{d} = active && v{l} && v{r}; \
                 if (v{d}) {{ bool _ov = false; r{d} = wide128_mul_scaled(r{l}, r{r}, {scale_shift}, {max_precision}U, &_ov); if (_ov) lane_err = true; }}"
            );
        }
        LaneInst::Scale128 {
            dst,
            src,
            from_scale,
            to_scale,
            max_precision,
        } => {
            let (d, s) = (dst.0, src.0);
            let shift = to_scale - from_scale;
            let _ = writeln!(
                out,
                "    v{d} = active && v{s}; \
                 if (v{d}) {{ bool _ov = false; r{d} = wide128_rescale(r{s}, {shift}, {max_precision}U, &_ov); if (_ov) lane_err = true; }}"
            );
        }
        LaneInst::Neg128 { dst, src } => {
            let (d, s) = (dst.0, src.0);
            let _ = writeln!(
                out,
                "    v{d} = active && v{s}; \
                 if (v{d}) {{ bool _ov = false; r{d} = wide128_neg(r{s}, &_ov); if (_ov) lane_err = true; }}"
            );
        }
        LaneInst::Cmp64 {
            dst, op, lhs, rhs, ..
        } => {
            let (d, l, r) = (dst.0, lhs.0, rhs.0);
            let sym = cmp_symbol(op);
            let _ = writeln!(
                out,
                "    v{d} = active && v{l} && v{r}; r{d} = v{d} && (r{l} {sym} r{r});"
            );
        }
        LaneInst::Cmp128 { dst, op, lhs, rhs } => {
            let (d, l, r) = (dst.0, lhs.0, rhs.0);
            let sym = cmp_symbol(op);
            let _ = writeln!(
                out,
                "    v{d} = active && v{l} && v{r}; r{d} = v{d} && (wide128_cmp(r{l}, r{r}) {sym} 0);"
            );
        }
        LaneInst::BitAnd { dst, lhs, rhs } => {
            let (d, l, r) = (dst.0, lhs.0, rhs.0);
            let _ = writeln!(
                out,
                "    v{d} = active && v{l} && v{r}; if (v{d}) r{d} = r{l} & r{r};"
            );
        }
        LaneInst::BitOr { dst, lhs, rhs } => {
            let (d, l, r) = (dst.0, lhs.0, rhs.0);
            let _ = writeln!(
                out,
                "    v{d} = active && v{l} && v{r}; if (v{d}) r{d} = r{l} | r{r};"
            );
        }
        LaneInst::BitXor { dst, lhs, rhs } => {
            let (d, l, r) = (dst.0, lhs.0, rhs.0);
            let _ = writeln!(
                out,
                "    v{d} = active && v{l} && v{r}; if (v{d}) r{d} = r{l} ^ r{r};"
            );
        }
        LaneInst::BitNot { dst, src } => {
            let (d, s) = (dst.0, src.0);
            let _ = writeln!(out, "    v{d} = active && v{s}; if (v{d}) r{d} = ~r{s};");
        }
        LaneInst::BoolAnd { dst, lhs, rhs } => {
            let (d, l, r) = (dst.0, lhs.0, rhs.0);
            let _ = writeln!(
                out,
                "    {{ bool _lf = v{l} && !r{l}; bool _rf = v{r} && !r{r}; bool _bt = v{l} && r{l} && v{r} && r{r}; \
                 v{d} = active && (_lf || _rf || _bt); r{d} = _bt; }}"
            );
        }
        LaneInst::BoolOr { dst, lhs, rhs } => {
            let (d, l, r) = (dst.0, lhs.0, rhs.0);
            let _ = writeln!(
                out,
                "    {{ bool _lt = v{l} && r{l}; bool _rt = v{r} && r{r}; bool _bf = v{l} && !r{l} && v{r} && !r{r}; \
                 v{d} = active && (_lt || _rt || _bf); r{d} = _lt || _rt; }}"
            );
        }
        LaneInst::BoolNot { dst, src } => {
            let (d, s) = (dst.0, src.0);
            let _ = writeln!(out, "    v{d} = active && v{s}; r{d} = v{d} && !r{s};");
        }
        LaneInst::Select {
            dst,
            cond,
            then_val,
            else_val,
            ..
        } => {
            let (d, c, t, e) = (dst.0, cond.0, then_val.0, else_val.0);
            let _ = writeln!(
                out,
                "    {{ bool _take = active && v{c} && r{c}; v{d} = active && (_take ? v{t} : v{e}); r{d} = _take ? r{t} : r{e}; }}"
            );
        }
        LaneInst::ValidAnd { dst, lhs, rhs } => {
            let (d, l, r) = (dst.0, lhs.0, rhs.0);
            let _ = writeln!(out, "    v{d} = active && v{l} && v{r}; r{d} = r{l};");
        }
        LaneInst::IsNull { dst, src, negated } => {
            let (d, s) = (dst.0, src.0);
            let expr = if negated {
                format!("v{s}")
            } else {
                format!("!v{s}")
            };
            let _ = writeln!(out, "    v{d} = active; r{d} = active && ({expr});");
        }
        LaneInst::Cast64 {
            dst,
            src,
            to,
            try_cast,
            ..
        } => {
            let (d, s) = (dst.0, src.0);
            let cast_expr = match to {
                LaneType::F64 => format!("(double)r{s}"),
                LaneType::I64 => format!("(int64_t)r{s}"),
                LaneType::U64 => format!("(uint64_t)r{s}"),
                LaneType::Bool => format!("(r{s} != 0)"),
                LaneType::Wide128 => format!("wide128_from_i64((int64_t)r{s})"),
            };
            let _ = try_cast;
            let _ = writeln!(
                out,
                "    v{d} = active && v{s}; if (v{d}) r{d} = {cast_expr};"
            );
        }
        LaneInst::Widen64To128 {
            dst,
            src,
            signed,
            scale_pow10,
        } => {
            let (d, s) = (dst.0, src.0);
            let base = if signed {
                format!("wide128_from_i64((int64_t)r{s})")
            } else {
                format!("Wide128{{(uint64_t)r{s}, 0LL}}")
            };
            if scale_pow10 == 0 {
                let _ = writeln!(out, "    v{d} = active && v{s}; if (v{d}) r{d} = {base};");
            } else {
                let _ = writeln!(
                    out,
                    "    v{d} = active && v{s}; \
                     if (v{d}) {{ bool _ov = false; r{d} = wide128_rescale({base}, {scale_pow10}, 38U, &_ov); if (_ov) lane_err = true; }}"
                );
            }
        }
        LaneInst::Narrow128To64 {
            dst,
            src,
            to,
            decimal_scale,
            ..
        } => {
            let (d, s) = (dst.0, src.0);
            match to {
                LaneType::F64 => {
                    let _ = writeln!(
                        out,
                        "    v{d} = active && v{s}; if (v{d}) r{d} = wide128_to_f64(r{s}, {decimal_scale});"
                    );
                }
                LaneType::U64 => {
                    let _ = writeln!(out, "    v{d} = active && v{s}; if (v{d}) r{d} = r{s}.lo;");
                }
                _ => {
                    let _ = writeln!(
                        out,
                        "    v{d} = active && v{s}; if (v{d}) r{d} = (int64_t)r{s}.lo;"
                    );
                }
            }
        }
        LaneInst::PackKey64 {
            dst,
            parts,
            shifts,
            payload_masks,
            null_bits,
            count,
            ..
        } => {
            let d = dst.0;
            let _ = writeln!(out, "    v{d} = active; r{d} = 0ULL;");
            for p in 0..(count as usize) {
                let sr = parts[p].0;
                let shift = shifts[p];
                let pmask = payload_masks[p];
                let nbit = null_bits[p];
                let raw_expr = match reg_types[sr as usize] {
                    LaneType::F64 => format!("(uint64_t)__double_as_longlong(r{sr})"),
                    LaneType::Bool => format!("(r{sr} ? 1ULL : 0ULL)"),
                    _ => format!("(uint64_t)r{sr}"),
                };
                let _ = writeln!(
                    out,
                    "    if (v{sr}) r{d} |= (({raw_expr} & {pmask}ULL) | {nbit}ULL) << {shift}U;"
                );
            }
        }
        LaneInst::PackKey128 {
            dst,
            lo_reg,
            hi_reg,
        } => {
            let (d, l, h) = (dst.0, lo_reg.0, hi_reg.0);
            let _ = writeln!(
                out,
                "    v{d} = active; r{d} = Wide128{{(uint64_t)r{l}, (int64_t)r{h}}};"
            );
        }
        LaneInst::HashMix64 {
            dst,
            src,
            src_is_128,
            seed,
        } => {
            let (d, s) = (dst.0, src.0);
            if src_is_128 {
                let _ = writeln!(
                    out,
                    "    v{d} = active; r{d} = hash_mix128(r{s}, {seed}ULL);"
                );
            } else {
                let _ = writeln!(
                    out,
                    "    v{d} = active; r{d} = hash_mix64((uint64_t)r{s}, {seed}ULL);"
                );
            }
        }
        LaneInst::StoreCol { out_idx, src, ty } => {
            let s = src.0;
            let store_stmt = match ty {
                LaneType::Bool => format!(
                    "if (r{s} && v{s}) atomicOr((unsigned long long*)&((uint64_t*)outs[{out_idx}].data)[lane >> 6], 1ULL << (lane & 63U));"
                ),
                LaneType::I64 => format!("((int64_t*)outs[{out_idx}].data)[lane] = r{s};"),
                LaneType::U64 => format!("((uint64_t*)outs[{out_idx}].data)[lane] = r{s};"),
                LaneType::F64 => format!("((double*)outs[{out_idx}].data)[lane] = r{s};"),
                LaneType::Wide128 => format!("((Wide128*)outs[{out_idx}].data)[lane] = r{s};"),
            };
            let _ = writeln!(
                out,
                "    if (active && outs[{out_idx}].data != nullptr) {{ {store_stmt} }}"
            );
            let _ = writeln!(
                out,
                "    if (active && v{s} && outs[{out_idx}].valid_bits != nullptr) {{ \
                 atomicOr((unsigned long long*)&outs[{out_idx}].valid_bits[lane >> 6], 1ULL << (lane & 63U)); }}"
            );
        }
        LaneInst::EmitMask { src } => {
            let s = src.0;
            let _ = writeln!(out, "    active = active && v{s} && r{s};");
        }
    }
}

const CUDA_PREAMBLE: &str = r#"// Auto-generated standalone CUDA C kernel from goose-exec LaneProgram.
#include <stdint.h>
#include <stdbool.h>

struct Wide128 {
    uint64_t lo;
    int64_t hi;
};

struct ColumnSpan {
    const uint8_t* data;
    const uint8_t* aux;
    const uint64_t* valid_bits;
    uint32_t len;
    uint32_t aux_len;
    uint16_t elem_stride;
    uint8_t kind;
    uint8_t flags;
    uint8_t precision;
    int8_t scale;
    uint8_t _pad[2];
};

struct MutColumnSpan {
    uint8_t* data;
    uint64_t* valid_bits;
    uint32_t len;
    uint16_t elem_stride;
    uint8_t kind;
    uint8_t flags;
    uint8_t precision;
    int8_t scale;
    uint8_t _pad[2];
};

__device__ __forceinline__ bool span_is_valid(const ColumnSpan* s, uint32_t row) {
    if ((s->flags & 2U) != 0U) return false;
    if ((s->flags & 1U) != 0U || s->valid_bits == nullptr) return true;
    return ((s->valid_bits[row >> 6] >> (row & 63U)) & 1ULL) != 0ULL;
}

__device__ __forceinline__ Wide128 wide128_from_i64(int64_t v) {
    return Wide128{(uint64_t)v, v >> 63};
}

__device__ __forceinline__ Wide128 wide128_add(Wide128 a, Wide128 b, uint32_t max_prec, bool* ov) {
    uint64_t lo = a.lo + b.lo;
    int64_t carry = (lo < a.lo) ? 1LL : 0LL;
    int64_t hi = a.hi + b.hi + carry;
    (void)max_prec;
    if (((a.hi ^ hi) & (b.hi ^ hi)) < 0) *ov = true;
    return Wide128{lo, hi};
}

__device__ __forceinline__ Wide128 wide128_sub(Wide128 a, Wide128 b, uint32_t max_prec, bool* ov) {
    uint64_t lo = a.lo - b.lo;
    int64_t borrow = (a.lo < b.lo) ? 1LL : 0LL;
    int64_t hi = a.hi - b.hi - borrow;
    (void)max_prec;
    if (((a.hi ^ b.hi) & (a.hi ^ hi)) < 0) *ov = true;
    return Wide128{lo, hi};
}

__device__ __forceinline__ Wide128 wide128_neg(Wide128 a, bool* ov) {
    if (a.lo == 0ULL && a.hi == INT64_MIN) { *ov = true; return Wide128{0ULL, 0LL}; }
    uint64_t lo = (uint64_t)(0ULL - a.lo);
    int64_t hi = (~a.hi) + ((lo == 0ULL) ? 1LL : 0LL);
    return Wide128{lo, hi};
}

__device__ __forceinline__ int wide128_cmp(Wide128 a, Wide128 b) {
    if (a.hi != b.hi) return (a.hi < b.hi) ? -1 : 1;
    if (a.lo != b.lo) return (a.lo < b.lo) ? -1 : 1;
    return 0;
}

__device__ __forceinline__ Wide128 wide128_rescale(Wide128 v, int shift, uint32_t max_prec, bool* ov) {
    __int128 x = (((__int128)v.hi) << 64) | ((unsigned __int128)v.lo);
    (void)max_prec;
    if (shift > 0) {
        for (int i = 0; i < shift; ++i) x *= 10;
    } else if (shift < 0) {
        __int128 div = 1;
        for (int i = 0; i < -shift; ++i) div *= 10;
        __int128 rem = x % div;
        x /= div;
        if ((rem < 0 ? -rem : rem) * 2 >= div) x += (rem < 0 ? -1 : 1);
    }
    (void)ov;
    return Wide128{(uint64_t)(unsigned __int128)x, (int64_t)(x >> 64)};
}

__device__ __forceinline__ Wide128 wide128_mul_scaled(Wide128 a, Wide128 b, int shift, uint32_t max_prec, bool* ov) {
    __int128 xa = (((__int128)a.hi) << 64) | ((unsigned __int128)a.lo);
    __int128 xb = (((__int128)b.hi) << 64) | ((unsigned __int128)b.lo);
    __int128 p = xa * xb;
    Wide128 res{(uint64_t)(unsigned __int128)p, (int64_t)(p >> 64)};
    return (shift == 0) ? res : wide128_rescale(res, shift, max_prec, ov);
}

__device__ __forceinline__ double wide128_to_f64(Wide128 v, int scale) {
    __int128 x = (((__int128)v.hi) << 64) | ((unsigned __int128)v.lo);
    double d = (double)x;
    for (int i = 0; i < scale; ++i) d *= 0.1;
    return d;
}

__device__ __forceinline__ int64_t checked_add_i64(int64_t a, int64_t b, bool* ov) {
    int64_t r = (int64_t)((uint64_t)a + (uint64_t)b);
    if (((a ^ r) & (b ^ r)) < 0) *ov = true;
    return r;
}

__device__ __forceinline__ int64_t checked_sub_i64(int64_t a, int64_t b, bool* ov) {
    int64_t r = (int64_t)((uint64_t)a - (uint64_t)b);
    if (((a ^ b) & (a ^ r)) < 0) *ov = true;
    return r;
}

__device__ __forceinline__ int64_t checked_mul_i64(int64_t a, int64_t b, bool* ov) {
    __int128 p = (__int128)a * (__int128)b;
    if (p < INT64_MIN || p > INT64_MAX) *ov = true;
    return (int64_t)p;
}

__device__ __forceinline__ uint64_t hash_mix64(uint64_t value, uint64_t seed) {
    uint64_t z = value + seed;
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
    return z ^ (z >> 31);
}

__device__ __forceinline__ uint64_t hash_mix128(Wide128 v, uint64_t seed) {
    uint64_t h_lo = hash_mix64(v.lo, seed);
    return hash_mix64((uint64_t)v.hi, h_lo ^ 0x517cc1b727220a95ULL);
}

__device__ __forceinline__ bool load_bool(const ColumnSpan* s, uint32_t row) {
    if ((s->flags & 1U) != 0U) return ((const uint64_t*)s->data)[0] != 0ULL;
    const uint64_t* words = (const uint64_t*)s->data;
    return ((words[row >> 6] >> (row & 63U)) & 1ULL) != 0ULL;
}

__device__ __forceinline__ int64_t load_i64(const ColumnSpan* s, uint32_t row) {
    if ((s->flags & 1U) != 0U) return ((const int64_t*)s->data)[0];
    const uint8_t* ptr = ((s->flags & 4U) != 0U) ? s->aux : s->data;
    uint32_t idx = ((s->flags & 4U) != 0U) ? ((const uint32_t*)s->data)[row] : row;
    switch (s->kind) {
        case 1: return (int64_t)((const int8_t*)ptr)[idx];
        case 2: return (int64_t)((const int16_t*)ptr)[idx];
        case 3:
        case 11: return (int64_t)((const int32_t*)ptr)[idx];
        default: return ((const int64_t*)ptr)[idx];
    }
}

__device__ __forceinline__ uint64_t load_u64(const ColumnSpan* s, uint32_t row) {
    if ((s->flags & 1U) != 0U) return ((const uint64_t*)s->data)[0];
    const uint8_t* ptr = ((s->flags & 4U) != 0U) ? s->aux : s->data;
    uint32_t idx = ((s->flags & 4U) != 0U) ? ((const uint32_t*)s->data)[row] : row;
    switch (s->kind) {
        case 5: return (uint64_t)((const uint8_t*)ptr)[idx];
        case 6: return (uint64_t)((const uint16_t*)ptr)[idx];
        case 7: return (uint64_t)((const uint32_t*)ptr)[idx];
        default: return ((const uint64_t*)ptr)[idx];
    }
}

__device__ __forceinline__ double load_f64(const ColumnSpan* s, uint32_t row) {
    if ((s->flags & 1U) != 0U) {
        if (s->kind == 9) return (double)((const float*)s->data)[0];
        return ((const double*)s->data)[0];
    }
    const uint8_t* ptr = ((s->flags & 4U) != 0U) ? s->aux : s->data;
    uint32_t idx = ((s->flags & 4U) != 0U) ? ((const uint32_t*)s->data)[row] : row;
    if (s->kind == 9) return (double)((const float*)ptr)[idx];
    return ((const double*)ptr)[idx];
}

__device__ __forceinline__ Wide128 load_wide128(const ColumnSpan* s, uint32_t row) {
    if ((s->flags & 1U) != 0U) {
        if (s->kind == 14) return ((const Wide128*)s->data)[0];
        return wide128_from_i64(((const int64_t*)s->data)[0]);
    }
    const uint8_t* ptr = ((s->flags & 4U) != 0U) ? s->aux : s->data;
    uint32_t idx = ((s->flags & 4U) != 0U) ? ((const uint32_t*)s->data)[row] : row;
    if (s->kind == 14) return ((const Wide128*)ptr)[idx];
    return wide128_from_i64(((const int64_t*)ptr)[idx]);
}

__device__ __forceinline__ uint64_t load_str_pack64(const ColumnSpan* s, uint32_t row, uint32_t max_bytes, bool* ok) {
    const uint8_t* base = ((s->flags & 4U) != 0U) ? s->aux : s->data;
    uint32_t idx = ((s->flags & 1U) != 0U) ? 0U
                 : (((s->flags & 4U) != 0U) ? ((const uint32_t*)s->data)[row] : row);
    const uint8_t* view = base + (size_t)idx * 16ULL;
    uint32_t slen = *(const uint32_t*)view;
    if (slen > max_bytes) { *ok = false; return 0ULL; }
    *ok = true;
    uint64_t payload = 0ULL;
    for (uint32_t i = 0; i < slen; ++i) {
        payload |= ((uint64_t)view[4U + i]) << (i * 8U);
    }
    if (max_bytes == 3U) return payload | (((uint64_t)slen) << 24U) | (1ULL << 26U);
    return payload | (((uint64_t)slen) << 56U) | (1ULL << 59U);
}

"#;
