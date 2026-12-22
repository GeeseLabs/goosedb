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

//! Unit, codegen, and end-to-end differential tests for `goose_exec::primitives`.

use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_exec::ExecutionConfig;
use goose_exec::primitives::compact::selection_compact;
use goose_exec::primitives::compact::selection_compact_from_sel;
use goose_exec::primitives::cuda_codegen::CudaCodegenBackend;
use goose_exec::primitives::cuda_codegen::emit_cuda_c;
use goose_exec::primitives::hash::DEFAULT_HASH_SEED;
use goose_exec::primitives::hash::hash_batch_u64;
use goose_exec::primitives::hash::hash_mix64;
use goose_exec::primitives::key_pack::KeyPackLayout;
use goose_exec::primitives::key_pack::PackedKeyWidth;
use goose_exec::primitives::lane_ir::FusedKernelFn;
use goose_exec::primitives::lane_ir::KernelBackend;
use goose_exec::primitives::lane_ir::KernelErrorKind;
use goose_exec::primitives::lane_ir::LaneInst;
use goose_exec::primitives::lane_ir::LaneLowerer;
use goose_exec::primitives::lane_ir::LaneProgram;
use goose_exec::primitives::lane_ir::LaneType;
use goose_exec::primitives::lane_ir::Reg;
use goose_exec::primitives::lane_ir::TILE_LANES;
use goose_exec::primitives::lane_ir::TileRegisterFile;
use goose_exec::primitives::lane_ir::cabi_fused_decimal_mul_kernel;
use goose_exec::primitives::lane_ir::run_program_batch;
use goose_exec::primitives::open_addr::OpenAddrTable64;
use goose_exec::primitives::open_addr::OpenAddrTable128;
use goose_exec::primitives::scatter_agg::PrimitiveAccSpec;
use goose_exec::primitives::scatter_agg::PrimitiveAccTable;
use goose_exec::primitives::scatter_agg::SegmentedRun64;
use goose_exec::primitives::scatter_agg::eval_fused_filter_project_hash;
use goose_exec::primitives::scatter_agg::ingest_tile_grouped_64;
use goose_exec::primitives::scatter_agg::segmented_reduce_64;
use goose_exec::primitives::span::AlignedStringSlab;
use goose_exec::primitives::span::BatchSpan;
use goose_exec::primitives::span::ColumnKind;
use goose_exec::primitives::span::ColumnSpan;
use goose_exec::primitives::span::ErrorBitmap;
use goose_exec::primitives::span::ErrorBitmapBuf;
use goose_exec::primitives::span::HostBatchView;
use goose_exec::primitives::span::MutColumnSpan;
use goose_exec::primitives::span::StringSpanView;
use goose_exec::primitives::span::Wide128;
use goose_exec::primitives::span::Wide192;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;

fn col(schema: &Schema, idx: usize) -> Expr {
    goose_ir::col_ref(schema.field(idx))
}

#[test]
fn pod_descriptors_are_repr_c_without_drop_and_wide128_carry_matches_i128() {
    assert!(!std::mem::needs_drop::<Wide128>());
    assert!(!std::mem::needs_drop::<Wide192>());
    assert!(!std::mem::needs_drop::<ColumnSpan>());
    assert!(!std::mem::needs_drop::<MutColumnSpan>());
    assert!(!std::mem::needs_drop::<BatchSpan>());
    assert!(!std::mem::needs_drop::<ErrorBitmap>());
    assert!(!std::mem::needs_drop::<StringSpanView>());
    assert_eq!(std::mem::size_of::<Wide128>(), 16);
    assert_eq!(std::mem::size_of::<Wide192>(), 24);

    let pairs = [
        (0i128, 0i128),
        (i64::MAX as i128, 1),
        (i64::MIN as i128, -1),
        (u64::MAX as i128, 1),
        (-(u64::MAX as i128), -1),
        (10i128.pow(30), 10i128.pow(30)),
        (-10i128.pow(30), 10i128.pow(29)),
        (i128::MAX, 1),
        (i128::MIN, -1),
    ];
    for (a, b) in pairs {
        let wa = Wide128::from_i128(a);
        let wb = Wide128::from_i128(b);
        assert_eq!(wa.to_i128(), a);
        assert_eq!(wa.checked_add(wb).map(Wide128::to_i128), a.checked_add(b));
        assert_eq!(wa.checked_sub(wb).map(Wide128::to_i128), a.checked_sub(b));
        assert_eq!(wa.checked_mul(wb).map(Wide128::to_i128), a.checked_mul(b));
        assert_eq!(wa.cmp_signed(wb), a.cmp(&b));
    }

    // Wide192 accumulates beyond i128::MAX without overflow and converts to WideDecimal accurately.
    let mut acc = Wide192::ZERO;
    let big = 10i128.pow(37);
    for _ in 0..25 {
        acc.add_wide128(Wide128::from_i128(big));
    }
    assert!(acc.narrow_i128().is_none());
    let wd = acc.to_wide_decimal();
    let approx = wd.coefficient();
    let expected = 25.0 * 1e37;
    assert!((approx - expected).abs() / expected < 1e-12);
}

#[test]
fn string_view_multi_buffer_consolidates_into_single_aligned_slab() {
    let buf0 = StringBuffer::from(b"alpha_long_string_0".to_vec());
    let buf1 = StringBuffer::from(b"beta_long_string_01".to_vec());
    let buf2 = StringBuffer::from(b"gamma_long_string_2".to_vec());
    let buffers = Arc::new(vec![buf0, buf1, buf2]);

    let views = AlignedBuffer::from_slice(&[
        StringView::new_inline(b"A"),
        StringView::new_out_of_line(b"alpha_long_string_0", 0, 0),
        StringView::new_out_of_line(b"beta_long_string_01", 1, 0),
        StringView::default(), // NULL
        StringView::new_out_of_line(b"gamma_long_string_2", 2, 0),
    ]);
    let nulls = Bitmap::from_bools(&[true, true, true, false, true]);

    let slab = AlignedStringSlab::consolidate(views.as_slice(), &buffers, Some(&nulls));
    assert_eq!(slab.views.len(), 5);
    assert_eq!(slab.payload.as_slice().as_ptr() as usize % 64, 0);
    // All out-of-line entries now reference buf_idx == 0.
    for &idx in &[1usize, 2, 4] {
        let (buf_idx, _) = slab.views[idx].out_of_line_loc();
        assert_eq!(buf_idx, 0);
    }

    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
    let batch = RowVector::new(
        schema,
        vec![Vector::Flat(FlatVector::Utf8 {
            views,
            buffers,
            nulls: Some(nulls),
        })],
    )
    .unwrap();
    let host_view = HostBatchView::from_row_vector(&batch, None).unwrap();
    let span = host_view.cols_slice()[0];
    assert_eq!(span.kind_enum(), Some(ColumnKind::StringView));
    let sview = span.as_string_view();
    // SAFETY: `host_view` stays live across these reads.
    unsafe {
        assert_eq!(sview.bytes_unchecked(0), b"A");
        assert_eq!(sview.bytes_unchecked(1), b"alpha_long_string_0");
        assert_eq!(sview.bytes_unchecked(2), b"beta_long_string_01");
        assert_eq!(sview.bytes_unchecked(4), b"gamma_long_string_2");
    }
}

#[test]
fn cabi_fused_kernel_and_error_bitmap_semantics() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Decimal(12, 2), false),
        Field::new("b", DataType::Decimal(12, 2), false),
    ]));
    let a = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[1000, 2500, -500, 42]),
        nulls: None,
    });
    let b = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[5, 7, 10, 0]),
        nulls: None,
    });
    let batch = RowVector::new(schema, vec![a, b]).unwrap();
    let view = HostBatchView::from_row_vector(&batch, None).unwrap();

    let mut out_buf = MutableBuffer::<Wide128>::zeroed(4);
    let mut out_valid = MutableBuffer::<u64>::zeroed(1);
    let mut err_buf = ErrorBitmapBuf::with_capacity(4);
    let mut out_span = MutColumnSpan {
        data: out_buf.as_mut_slice().as_mut_ptr() as *mut u8,
        valid_bits: out_valid.as_mut_slice().as_mut_ptr(),
        len: 4,
        elem_stride: 16,
        kind: ColumnKind::Decimal128 as u8,
        flags: 0,
        precision: 38,
        scale: 4,
        _pad: [0; 2],
    };

    let kernel: FusedKernelFn = cabi_fused_decimal_mul_kernel;
    // SAFETY: Pointers cover 4 elements and remain valid across the kernel call.
    let surviving = unsafe {
        kernel(
            view.cols_slice().as_ptr(),
            &mut out_span,
            std::ptr::null(),
            4,
            err_buf.as_mut_ptr(),
        )
    };
    assert_eq!(surviving, 4);
    assert!(!err_buf.any_error());
    let got: Vec<i128> = out_buf.as_slice().iter().map(|w| w.to_i128()).collect();
    assert_eq!(got, vec![5000, 17500, -5000, 0]);
    assert_eq!(out_valid.as_slice()[0] & 0b1111, 0b1111);
}

#[test]
fn dead_lane_div_by_zero_does_not_trigger_error_bitmap() {
    // Filter: `b != 0`, followed by `a // b` (IntDiv).
    // Row 1 has `b == 0` so it is masked out by `EmitMask` before `Div64` runs!
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ]));
    let pred = Expr::BinaryExpr {
        left: Box::new(col(&schema, 1)),
        op: BinaryOp::NotEq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(0))),
        data_type: DataType::Boolean,
    };
    let div_expr = Expr::BinaryExpr {
        left: Box::new(col(&schema, 0)),
        op: BinaryOp::IntDiv,
        right: Box::new(col(&schema, 1)),
        data_type: DataType::Int64,
    };

    let mut lowerer = LaneLowerer::new(&schema);
    lowerer.lower_filter(&pred, &schema).unwrap();
    let val = lowerer.lower_expr(&div_expr, &schema).unwrap();
    lowerer.emit_store(0, val.reg, val.lane_ty);
    let program = lowerer.finish(1);

    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[10, 20, 30, 40]),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[2, 0, 5, 8]),
                nulls: None,
            }),
        ],
    )
    .unwrap();
    let view = HostBatchView::from_row_vector(&batch, None).unwrap();
    let mut out_vals = MutableBuffer::<i64>::zeroed(4);
    let out_span = MutColumnSpan {
        data: out_vals.as_mut_slice().as_mut_ptr() as *mut u8,
        valid_bits: std::ptr::null_mut(),
        len: 4,
        elem_stride: 8,
        kind: ColumnKind::Int64 as u8,
        flags: 0,
        precision: 0,
        scale: 0,
        _pad: [0; 2],
    };
    let mut err_buf = ErrorBitmapBuf::with_capacity(4);
    let mut regs = TileRegisterFile::for_program(&program);
    let mut outs = [out_span];

    // SAFETY: `view` and `outs` cover 4 rows.
    let (surviving, err_kind) = unsafe {
        run_program_batch(
            &program,
            view.cols_slice(),
            &mut outs,
            None,
            4,
            err_buf.as_mut_ptr(),
            &mut regs,
        )
    };
    assert_eq!(surviving, 3);
    assert_eq!(err_kind, KernelErrorKind::None);
    assert!(!err_buf.any_error());
    assert_eq!(out_vals.as_slice()[0], 5);
    assert_eq!(out_vals.as_slice()[2], 6);
    assert_eq!(out_vals.as_slice()[3], 5);

    // Now without the filter, lane 1 MUST set bit 1 in `err_bits` with DivisionByZero.
    let mut unguarded = LaneLowerer::new(&schema);
    let uval = unguarded.lower_expr(&div_expr, &schema).unwrap();
    unguarded.emit_store(0, uval.reg, uval.lane_ty);
    let uprog = unguarded.finish(1);
    err_buf.reset(4);
    let mut regs2 = TileRegisterFile::for_program(&uprog);
    // SAFETY: `view` and `outs` cover 4 rows.
    let (_, uerr) = unsafe {
        run_program_batch(
            &uprog,
            view.cols_slice(),
            &mut outs,
            None,
            4,
            err_buf.as_mut_ptr(),
            &mut regs2,
        )
    };
    assert_eq!(uerr, KernelErrorKind::DivisionByZero);
    assert_eq!(err_buf.first_error_lane(), Some(1));
}

#[test]
fn cuda_codegen_emits_valid_self_contained_kernels_for_tpch_q01_and_q06() {
    let schema = Schema::new(vec![
        Field::new("l_quantity", DataType::Decimal(12, 2), false),
        Field::new("l_extendedprice", DataType::Decimal(12, 2), false),
        Field::new("l_discount", DataType::Decimal(12, 2), false),
        Field::new("l_tax", DataType::Decimal(12, 2), false),
        Field::new("l_returnflag", DataType::Utf8, false),
        Field::new("l_linestatus", DataType::Utf8, false),
        Field::new("l_shipdate", DataType::Date32, false),
    ]);

    // Lower TPC-H Q01 filter + adjusted products + packed keys + hash.
    let mut q01 = LaneLowerer::new(&schema);
    let q01_filter = Expr::BinaryExpr {
        left: Box::new(col(&schema, 6)),
        op: BinaryOp::LtEq,
        right: Box::new(Expr::Literal(ScalarValue::Date32(10471))),
        data_type: DataType::Boolean,
    };
    q01.lower_filter(&q01_filter, &schema).unwrap();
    let one_minus_disc = Expr::BinaryExpr {
        left: Box::new(Expr::Literal(ScalarValue::Decimal128(100, 12, 2))),
        op: BinaryOp::Sub,
        right: Box::new(col(&schema, 2)),
        data_type: DataType::Decimal(13, 2),
    };
    let disc_price = Expr::BinaryExpr {
        left: Box::new(col(&schema, 1)),
        op: BinaryOp::Mul,
        right: Box::new(one_minus_disc),
        data_type: DataType::Decimal(25, 4),
    };
    let one_plus_tax = Expr::BinaryExpr {
        left: Box::new(Expr::Literal(ScalarValue::Decimal128(100, 12, 2))),
        op: BinaryOp::Add,
        right: Box::new(col(&schema, 3)),
        data_type: DataType::Decimal(13, 2),
    };
    let charge = Expr::BinaryExpr {
        left: Box::new(disc_price.clone()),
        op: BinaryOp::Mul,
        right: Box::new(one_plus_tax),
        data_type: DataType::Decimal(38, 6),
    };
    let dp_val = q01.lower_expr(&disc_price, &schema).unwrap();
    let ch_val = q01.lower_expr(&charge, &schema).unwrap();
    let layout = KeyPackLayout::plan(&[DataType::Utf8, DataType::Utf8], &[true, true]).unwrap();
    assert_eq!(layout.width, PackedKeyWidth::U64);
    let k0 = q01.lower_str_key(&col(&schema, 4), &schema, 3).unwrap();
    let k1 = q01.lower_str_key(&col(&schema, 5), &schema, 3).unwrap();
    let (kreg, hreg) = q01.emit_key_pack_and_hash(&layout, &[k0, k1]).unwrap();
    q01.emit_store(0, dp_val.reg, dp_val.lane_ty);
    q01.emit_store(1, ch_val.reg, ch_val.lane_ty);
    q01.emit_store(2, kreg, LaneType::U64);
    q01.emit_store(3, hreg, LaneType::U64);
    let q01_prog = q01.finish(4);
    let q01_cuda = emit_cuda_c(&q01_prog);
    assert_valid_cuda_source(&q01_cuda, "goose_fused_kernel", q01_prog.num_regs());
    assert!(q01_cuda.contains("wide128_mul_scaled"));
    assert!(q01_cuda.contains("load_str_pack64"));
    assert!(q01_cuda.contains("hash_mix64"));

    // Lower TPC-H Q06 filter + revenue expression via CudaCodegenBackend trait.
    let mut q06 = LaneLowerer::new(&schema);
    let q06_pred = Expr::BinaryExpr {
        left: Box::new(Expr::Between {
            expr: Box::new(col(&schema, 2)),
            negated: false,
            low: Box::new(Expr::Literal(ScalarValue::Decimal128(5, 12, 2))),
            high: Box::new(Expr::Literal(ScalarValue::Decimal128(7, 12, 2))),
        }),
        op: BinaryOp::And,
        right: Box::new(Expr::BinaryExpr {
            left: Box::new(col(&schema, 0)),
            op: BinaryOp::Lt,
            right: Box::new(Expr::Literal(ScalarValue::Decimal128(2400, 12, 2))),
            data_type: DataType::Boolean,
        }),
        data_type: DataType::Boolean,
    };
    q06.lower_filter(&q06_pred, &schema).unwrap();
    let rev = Expr::BinaryExpr {
        left: Box::new(col(&schema, 1)),
        op: BinaryOp::Mul,
        right: Box::new(col(&schema, 2)),
        data_type: DataType::Decimal(24, 4),
    };
    let rev_val = q06.lower_expr(&rev, &schema).unwrap();
    q06.emit_store(0, rev_val.reg, rev_val.lane_ty);
    let q06_prog = q06.finish(1);
    let backend = CudaCodegenBackend {
        kernel_name: "goose_tpch_q06_kernel".to_string(),
    };
    let q06_cuda = backend.compile(&q06_prog);
    assert_valid_cuda_source(&q06_cuda, "goose_tpch_q06_kernel", q06_prog.num_regs());
    assert!(q06_cuda.contains("wide128_cmp"));
    assert!(q06_cuda.contains("wide128_mul_scaled"));
}

fn assert_valid_cuda_source(src: &str, kernel_name: &str, num_regs: usize) {
    assert!(src.contains("struct Wide128"));
    assert!(src.contains("struct ColumnSpan"));
    assert!(src.contains("struct MutColumnSpan"));
    assert!(src.contains(&format!("extern \"C\" __global__ void {kernel_name}(")));
    assert!(src.contains("atomicOr("));
    // Verify balanced braces and parentheses.
    let mut braces = 0i32;
    let mut parens = 0i32;
    for ch in src.chars() {
        match ch {
            '{' => braces += 1,
            '}' => braces -= 1,
            '(' => parens += 1,
            ')' => parens -= 1,
            _ => {}
        }
        assert!(braces >= 0, "Unbalanced closing brace in CUDA source");
        assert!(parens >= 0, "Unbalanced closing paren in CUDA source");
    }
    assert_eq!(braces, 0, "Unclosed brace in CUDA source");
    assert_eq!(parens, 0, "Unclosed paren in CUDA source");
    // Verify all registers declared and zero Rust host abstractions leaked.
    for r in 0..num_regs {
        assert!(
            src.contains(&format!(" r{r} = ")),
            "Missing declaration for r{r}"
        );
        assert!(
            src.contains(&format!("bool v{r} = ")),
            "Missing declaration for v{r}"
        );
    }
    for forbidden in [
        "exn::",
        "ScalarValue",
        "Arc<",
        "Result<",
        "Vec<",
        "OnceLock",
    ] {
        assert!(
            !src.contains(forbidden),
            "Host Rust token `{forbidden}` leaked into CUDA C source"
        );
    }
}

#[test]
fn relational_primitives_compact_open_addr_and_segmented_reduce() {
    // 1. selection_compact & selection_compact_from_sel across >2 words + partial tail.
    let masks = [u64::MAX, 0xAAAA_AAAA_AAAA_AAAAu64, 0b1011u64];
    let mut out = vec![0u32; 132];
    let n = selection_compact(&masks, 132, &mut out);
    assert_eq!(n, 64 + 32 + 3);
    assert_eq!(out[0], 0);
    assert_eq!(out[63], 63);
    assert_eq!(out[64], 65);
    assert_eq!(out[n - 3..n], [128, 129, 131]);

    let in_sel: Vec<u32> = (1000..1010).collect();
    let mut out2 = vec![0u32; 10];
    let n2 = selection_compact_from_sel(&[0b1010_0101u64], &in_sel, &mut out2);
    assert_eq!(&out2[..n2], &[1000, 1002, 1005, 1007]);

    // 2. OpenAddrTable64 bounded growth & zero-pointer-chain probe.
    let mut tbl = OpenAddrTable64::with_slot_capacity(64);
    let keys: Vec<u64> = (0..200).map(|i| (i % 120) as u64).collect();
    let mut hashes = vec![0u64; keys.len()];
    hash_batch_u64(&keys, DEFAULT_HASH_SEED, &mut hashes);
    let mut gids = vec![0u32; keys.len()];
    let mut off = 0usize;
    let mut grows = 0usize;
    while off < keys.len() {
        let res = tbl.probe_bounded(&keys[off..], &hashes[off..], None, &mut gids[off..]);
        off += res.processed;
        if res.needs_grow {
            tbl.grow();
            grows += 1;
        }
    }
    assert!(grows >= 2);
    assert_eq!(tbl.num_groups(), 120);
    for i in 0..80 {
        assert_eq!(gids[i], gids[i + 120]);
    }

    // OpenAddrTable128 basic probe with NULL group.
    let mut tbl128 = OpenAddrTable128::with_slot_capacity(64);
    let k128 = [
        Wide128::from_i64(7),
        Wide128::ZERO,
        Wide128::from_i64(7),
        Wide128::ZERO,
    ];
    let h128 = [
        hash_mix64(7, DEFAULT_HASH_SEED),
        0,
        hash_mix64(7, DEFAULT_HASH_SEED),
        0,
    ];
    let mut g128 = [0u32; 4];
    let res = tbl128.probe_bounded(&k128, &h128, Some(0b0101u64), &mut g128);
    assert_eq!(res.processed, 4);
    assert_eq!(tbl128.num_groups(), 2);
    assert_eq!(g128[0], g128[2]);
    assert_eq!(g128[1], g128[3]);
    assert_ne!(g128[0], g128[1]);

    // 3. segmented_reduce_64 + ingest_tile_grouped_64 on clustered orderkey runs (TPC-H Q18
    //    pattern).
    let mut rkeys = [0u64; TILE_LANES];
    let mut rhashes = [0u64; TILE_LANES];
    let mut lanes = [0u8; TILE_LANES];
    for i in 0..TILE_LANES {
        let k = (i / 4) as u64 + 100;
        rkeys[i] = k;
        rhashes[i] = hash_mix64(k, DEFAULT_HASH_SEED);
        lanes[i] = i as u8;
    }
    let mut runs = [SegmentedRun64::default(); TILE_LANES];
    let num_runs = segmented_reduce_64(&rkeys, &rhashes, &lanes, None, &mut runs);
    assert_eq!(num_runs, 16);

    let mut regs = TileRegisterFile {
        lo: vec![rkeys, rhashes, [10u64; TILE_LANES]],
        hi: vec![[0i64; TILE_LANES]; 3],
        valid: vec![u64::MAX; 3],
    };
    let mut seg_tbl = OpenAddrTable64::with_slot_capacity(64);
    let specs = vec![
        PrimitiveAccSpec::SumI64 {
            output_type: DataType::Int64,
        },
        PrimitiveAccSpec::CountStar,
    ];
    let mut accs = PrimitiveAccTable::new(&specs, 64);
    ingest_tile_grouped_64::<()>(
        &mut seg_tbl,
        &mut accs,
        &[Some(Reg(2)), None],
        &regs,
        Reg(0),
        Reg(1),
        u64::MAX,
        TILE_LANES,
        false,
        true,
        |_, _| Ok(()),
    )
    .unwrap();
    assert_eq!(seg_tbl.num_groups(), 16);
    // Each of the 16 keys appeared 4 times with value 10 -> sum=40, count=4.
    let emitted = accs.cols[0].emit_final_slice(0, 16).unwrap();
    let Vector::Flat(FlatVector::Int64 { values, .. }) = &emitted else {
        panic!("expected Int64 sum output");
    };
    assert!(values.as_slice().iter().all(|&v| v == 40));

    // 4. eval_fused_filter_project_hash smoke check.
    let fschema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let fprog = LaneProgram {
        insts: vec![
            LaneInst::LoadCol {
                dst: Reg(0),
                col_idx: 0,
                ty: LaneType::I64,
            },
            LaneInst::LoadCol {
                dst: Reg(1),
                col_idx: 1,
                ty: LaneType::I64,
            },
            LaneInst::Const64 {
                dst: Reg(2),
                bits: 2,
                ty: LaneType::I64,
            },
            LaneInst::Cmp64 {
                dst: Reg(3),
                op: goose_exec::primitives::lane_ir::CmpOp::Gt,
                lhs: Reg(1),
                rhs: Reg(2),
                ty: LaneType::I64,
            },
            LaneInst::EmitMask { src: Reg(3) },
            LaneInst::HashMix64 {
                dst: Reg(4),
                src: Reg(0),
                src_is_128: false,
                seed: DEFAULT_HASH_SEED,
            },
        ],
        reg_types: vec![
            LaneType::I64,
            LaneType::I64,
            LaneType::I64,
            LaneType::Bool,
            LaneType::U64,
        ],
        used_cols: vec![true, true],
        num_outputs: 0,
    };
    let fbatch = RowVector::new(
        fschema,
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[10, 20, 30, 40]),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[1, 3, 2, 5]),
                nulls: None,
            }),
        ],
    )
    .unwrap();
    let fview = HostBatchView::from_row_vector(&fbatch, None).unwrap();
    let mut out_idx = [0u32; 4];
    let mut out_k = [0u64; 4];
    let mut out_h = [0u64; 4];
    let mut errs = [0u64; 1];
    // SAFETY: `fview` covers 4 rows.
    let summary = unsafe {
        eval_fused_filter_project_hash(
            &fprog,
            fview.cols_slice(),
            None,
            4,
            Some(Reg(0)),
            Some(Reg(4)),
            &mut regs,
            &mut out_idx,
            &mut out_k,
            &mut out_h,
            &mut errs,
        )
    };
    assert_eq!(summary.error_kind, KernelErrorKind::None);
    assert_eq!(summary.surviving_rows, 2);
    assert_eq!(&out_idx[..2], &[1, 3]);
    assert_eq!(&out_k[..2], &[20, 40]);
    assert_eq!(out_h[0], hash_mix64(20, DEFAULT_HASH_SEED));
}

fn collect_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let mut rows = Vec::new();
    for b in batches {
        let compact = b.compact();
        for r in 0..compact.num_rows {
            rows.push(compact.get_row(r));
        }
    }
    rows
}

fn run_sql_with_primitives(sql: &str, enabled: bool, drivers: usize) -> Vec<Vec<ScalarValue>> {
    let global = goose_ir::GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", if enabled { "1" } else { "0" })
        .build();
    let _guard = global.enter();
    let mut ctx = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_morsel_size(256),
    );
    let output = ctx
        .execute_etl_sql(sql)
        .unwrap_or_else(|e| panic!("SQL failed (enabled={enabled}): {e:?}\n{sql}"));
    let SqlOutput::Rows { batches, .. } = output else {
        panic!("expected rows");
    };
    collect_rows(&batches)
}

#[test]
fn differential_tpch_22_queries_match_baseline_exactly() {
    for q in 1..=22 {
        let call = format!("CALL sample_query('tpch', {q})");
        let base = run_sql_with_primitives(&call, false, 4);
        let cand = run_sql_with_primitives(&call, true, 4);
        assert_eq!(
            cand, base,
            "TPC-H Q{q:02} differed between primitives=1 and primitives=0"
        );
    }
}

#[test]
fn differential_filter_project_agg_edge_cases_and_long_string_fallback() {
    let queries = [
        // Empty input global aggregate
        "SELECT COUNT(*), COUNT(x), SUM(x), AVG(x), MIN(x), MAX(x) FROM (VALUES (1), (2)) t(x) WHERE x > 100",
        // Nullable keys + NULL values + CASE + HAVING
        "SELECT k, COUNT(*), COUNT(v), SUM(v), AVG(v), MIN(v), MAX(v) \
         FROM (VALUES (1, 10), (1, NULL), (NULL, 5), (NULL, 15), (2, -3), (2, 8)) t(k, v) \
         GROUP BY k HAVING COUNT(*) >= 2 ORDER BY k NULLS LAST",
        // Long UTF-8 string keys mixed with short strings (triggers runtime InlineStringTooLong
        // fallback)
        "SELECT s, COUNT(*), SUM(v) FROM (VALUES \
            ('A', 1), ('B', 2), ('A', 3), \
            ('very_long_group_key_exceeding_inline_limit', 100), \
            ('very_long_group_key_exceeding_inline_limit', 200), \
            (NULL, 7), (NULL, 8) \
         ) t(s, v) GROUP BY s ORDER BY s NULLS LAST",
        // Filter protects dead lane from division/modulo by zero before aggregation
        "SELECT k, SUM(a / b), SUM(a % b) FROM (VALUES (1, 10, 2), (1, 99, 0), (2, 20, 4)) t(k, a, b) \
         WHERE b <> 0 GROUP BY k ORDER BY k",
        // Decimal arithmetic + CSE + AVG + MIN/MAX
        "SELECT flag, status, \
            SUM(price * (1.00 - disc)), \
            SUM(price * (1.00 - disc) * (1.00 + tax)), \
            AVG(price), MIN(price), MAX(price), COUNT(*) \
         FROM (VALUES \
            ('A', 'F', 100.50, 0.05, 0.08), \
            ('A', 'F', 200.25, 0.10, 0.04), \
            ('N', 'O', 50.00, 0.00, 0.02), \
            ('R', 'F', 300.00, 0.07, 0.06) \
         ) t(flag, status, price, disc, tax) \
         WHERE price > 40.00 \
         GROUP BY flag, status ORDER BY flag, status",
    ];
    for sql in queries {
        let base = run_sql_with_primitives(sql, false, 2);
        let cand = run_sql_with_primitives(sql, true, 2);
        assert_eq!(cand, base, "Mismatch on query: {sql}");
    }
}

#[test]
fn tight_memory_pool_spill_fallback_matches_baseline() {
    let sql = "SELECT (i % 5000) AS k, SUM(i), COUNT(*), MIN(i), MAX(i) \
               FROM range(0, 20000) t(i) \
               WHERE i >= 100 \
               GROUP BY (i % 5000) \
               ORDER BY k";
    let run_tight = |enabled: bool| -> Vec<Vec<ScalarValue>> {
        let global = goose_ir::GlobalContext::isolated()
            .env("GOOSE_EXEC_PRIMITIVES", if enabled { "1" } else { "0" })
            .build();
        let _guard = global.enter();
        let spill_dir = tempfile::tempdir().unwrap();
        let mut ctx = SessionContext::with_config(
            ExecutionConfig::default()
                .with_num_drivers(2)
                .with_morsel_size(512)
                .with_memory_limit_bytes(Some(384 * 1024)),
        )
        .with_spill_dir(spill_dir.path());
        let output = ctx
            .execute_etl_sql(sql)
            .unwrap_or_else(|e| panic!("Spill query failed (enabled={enabled}): {e:?}"));
        let SqlOutput::Rows { batches, .. } = output else {
            panic!("expected rows");
        };
        collect_rows(&batches)
    };
    let base = run_tight(false);
    let cand = run_tight(true);
    assert_eq!(cand.len(), 5000);
    assert_eq!(cand, base);
}

#[test]
fn case_and_or_dead_branch_errors_are_masked_and_cuda_has_no_ub() {
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
    let div_expr = Expr::BinaryExpr {
        left: Box::new(Expr::Literal(ScalarValue::Int64(100))),
        op: BinaryOp::IntDiv,
        right: Box::new(col(&schema, 0)),
        data_type: DataType::Int64,
    };

    // 1. CASE WHEN x = 0 THEN 0 ELSE 100 // x END
    let case_expr = Expr::Case {
        operand: None,
        when_then: vec![(
            Expr::BinaryExpr {
                left: Box::new(col(&schema, 0)),
                op: BinaryOp::Eq,
                right: Box::new(Expr::Literal(ScalarValue::Int64(0))),
                data_type: DataType::Boolean,
            },
            Expr::Literal(ScalarValue::Int64(0)),
        )],
        else_expr: Some(Box::new(div_expr.clone())),
        data_type: DataType::Int64,
    };
    let mut lowerer = LaneLowerer::new(&schema);
    let cval = lowerer.lower_expr(&case_expr, &schema).unwrap();
    lowerer.emit_store(0, cval.reg, cval.lane_ty);
    let cprog = lowerer.finish(1);

    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[0, 5, 0, 20]),
            nulls: Some(Bitmap::from_bools(&[true, true, false, true])),
        })],
    )
    .unwrap();
    let view = HostBatchView::from_row_vector(&batch, None).unwrap();
    let mut out_vals = MutableBuffer::<i64>::zeroed(4);
    let mut out_valid = MutableBuffer::<u64>::zeroed(1);
    let mut outs = [MutColumnSpan {
        data: out_vals.as_mut_slice().as_mut_ptr() as *mut u8,
        valid_bits: out_valid.as_mut_slice().as_mut_ptr(),
        len: 4,
        elem_stride: 8,
        kind: ColumnKind::Int64 as u8,
        flags: 0,
        precision: 0,
        scale: 0,
        _pad: [0; 2],
    }];
    let mut err_buf = ErrorBitmapBuf::with_capacity(4);
    let mut regs = TileRegisterFile::for_program(&cprog);
    // SAFETY: `view` and `outs` cover 4 rows.
    let (surv, ekind) = unsafe {
        run_program_batch(
            &cprog,
            view.cols_slice(),
            &mut outs,
            None,
            4,
            err_buf.as_mut_ptr(),
            &mut regs,
        )
    };
    assert_eq!(surv, 4);
    assert_eq!(ekind, KernelErrorKind::None);
    assert!(!err_buf.any_error());
    assert_eq!(out_vals.as_slice()[0], 0);
    assert_eq!(out_vals.as_slice()[1], 20);
    assert_eq!(out_vals.as_slice()[3], 5);
    assert_eq!(out_valid.as_slice()[0] & 0b1111, 0b1011);

    // Verify CUDA C emission uses active_stack and has no signed left-shift UB.
    let cuda_src = emit_cuda_c(&cprog);
    assert!(cuda_src.contains("active_stack[mask_sp++]"));
    assert!(cuda_src.contains("GOOSE_INT64_MIN"));
    assert!(cuda_src.contains("wide128_to_u128"));
    assert!(cuda_src.contains("canonical_f32_bits"));
    assert!(!cuda_src.contains("((__int128)v.hi) << 64"));
    assert!(!cuda_src.contains("(void)max_prec"));

    // 2. SQL end-to-end differential: CASE, AND, and OR dead-branch division guards
    let queries = [
        "SELECT SUM(CASE WHEN x = 0 THEN 0 ELSE 100 / x END), COUNT(*) \
         FROM (VALUES (0), (5), (NULL), (20)) t(x)",
        "SELECT COUNT(*), SUM(x) FROM (VALUES (0), (5), (25), (NULL)) t(x) \
         WHERE x <> 0 AND (100 / x) > 5",
        "SELECT COUNT(*), SUM(x) FROM (VALUES (0), (5), (25), (NULL)) t(x) \
         WHERE x = 0 OR (100 / x) > 5",
    ];
    for sql in queries {
        let base = run_sql_with_primitives(sql, false, 2);
        let cand = run_sql_with_primitives(sql, true, 2);
        assert_eq!(cand, base, "Dead-branch guard mismatch on: {sql}");
    }
}

#[test]
fn float32_keys_const_str_lane0_float_div_zero_and_utf8_alias_swap() {
    // 1. Constant UTF-8 key column when lane 0 is filtered out by preceding EmitMask.
    let schema = Arc::new(Schema::new(vec![
        Field::new("x", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]));
    let pred = Expr::BinaryExpr {
        left: Box::new(col(&schema, 0)),
        op: BinaryOp::Gt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(0))),
        data_type: DataType::Boolean,
    };
    let mut lowerer = LaneLowerer::new(&schema);
    lowerer.lower_filter(&pred, &schema).unwrap();
    let skey = lowerer.lower_str_key(&col(&schema, 1), &schema, 3).unwrap();
    lowerer.emit_store(0, skey.reg, skey.lane_ty);
    let prog = lowerer.finish(1);

    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[0, 1, 2, 3]),
                nulls: None,
            }),
            Vector::Constant(goose_vector::ConstantVector::new(
                ScalarValue::Utf8("AB".into()),
                4,
            )),
        ],
    )
    .unwrap();
    let view = HostBatchView::from_row_vector(&batch, None).unwrap();
    let mut out_vals = MutableBuffer::<u64>::zeroed(4);
    let mut outs = [MutColumnSpan {
        data: out_vals.as_mut_slice().as_mut_ptr() as *mut u8,
        valid_bits: std::ptr::null_mut(),
        len: 4,
        elem_stride: 8,
        kind: ColumnKind::UInt64 as u8,
        flags: 0,
        precision: 0,
        scale: 0,
        _pad: [0; 2],
    }];
    let mut err_buf = ErrorBitmapBuf::with_capacity(4);
    let mut regs = TileRegisterFile::for_program(&prog);
    // SAFETY: `view` and `outs` cover 4 rows.
    let (surv, ekind) = unsafe {
        run_program_batch(
            &prog,
            view.cols_slice(),
            &mut outs,
            None,
            4,
            err_buf.as_mut_ptr(),
            &mut regs,
        )
    };
    assert_eq!(surv, 3);
    assert_eq!(ekind, KernelErrorKind::None);
    let expected = KeyPackLayout::encode_inline_str(b"AB", 3).unwrap();
    assert_ne!(expected, 0);
    assert_eq!(out_vals.as_slice()[1], expected);
    assert_eq!(out_vals.as_slice()[2], expected);
    assert_eq!(out_vals.as_slice()[3], expected);

    // Too-long constant string MUST trigger InlineStringTooLong even when lane 0 is filtered out.
    let long_batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[0, 1, 2, 3]),
                nulls: None,
            }),
            Vector::Constant(goose_vector::ConstantVector::new(
                ScalarValue::Utf8("LONGSTR".into()),
                4,
            )),
        ],
    )
    .unwrap();
    let long_view = HostBatchView::from_row_vector(&long_batch, None).unwrap();
    err_buf.reset(4);
    // SAFETY: `long_view` and `outs` cover 4 rows.
    let (_, long_err) = unsafe {
        run_program_batch(
            &prog,
            long_view.cols_slice(),
            &mut outs,
            None,
            4,
            err_buf.as_mut_ptr(),
            &mut regs,
        )
    };
    assert_eq!(long_err, KernelErrorKind::InlineStringTooLong);
    assert_eq!(err_buf.words()[0] & 0b1111, 0b1110);

    // 2. End-to-end SQL differential checks:
    //    - Float32 group key packing (distinct values + -0.0/0.0 canonicalization)
    //    - IEEE-754 Float64 / 0.0 without spurious DivisionByZero
    //    - UTF-8 column alias swap (`SELECT a AS b, b AS a`) through Project -> HashAgg
    //    - Decimal rescale edge cases + multi-driver high-cardinality merge (radix handoff)
    let queries = [
        "SELECT k, COUNT(*), SUM(v) FROM (VALUES \
            (CAST(1.25 AS REAL), 10), (CAST(2.5 AS REAL), 20), \
            (CAST(1.25 AS REAL), 5), (CAST(-0.0 AS REAL), 1), (CAST(0.0 AS REAL), 2) \
         ) t(k, v) WHERE v > 0 GROUP BY k ORDER BY k",
        "SELECT k, COUNT(*), SUM(CASE WHEN (a / b) > 0.0 THEN 1 ELSE 0 END) FROM (VALUES \
            (1, CAST(1.0 AS DOUBLE), CAST(0.0 AS DOUBLE)), \
            (1, CAST(4.0 AS DOUBLE), CAST(2.0 AS DOUBLE)), \
            (2, CAST(-1.0 AS DOUBLE), CAST(0.0 AS DOUBLE)) \
         ) t(k, a, b) GROUP BY k ORDER BY k",
        "WITH swapped AS (SELECT a AS b, b AS a, v FROM (VALUES ('X', '1', 10), ('Y', '2', 20), ('X', '1', 5)) t(a, b, v) WHERE v > 0) \
         SELECT a, b, SUM(v), COUNT(*) FROM swapped GROUP BY a, b ORDER BY a, b",
        "SELECT CAST(x AS DECIMAL(38, 38)) AS d, COUNT(*) FROM (VALUES (0), (0)) t(x) GROUP BY 1",
        "SELECT (i % 45000) AS k, (i % 7) AS b, SUM(i), COUNT(*) \
         FROM range(0, 60000) t(i) WHERE i >= 0 GROUP BY (i % 45000), (i % 7) \
         HAVING SUM(i) > 100000 ORDER BY k, b LIMIT 50",
    ];
    for sql in queries {
        let base = run_sql_with_primitives(sql, false, 4);
        let cand = run_sql_with_primitives(sql, true, 4);
        assert_eq!(cand, base, "Regression mismatch on: {sql}");
    }
}
