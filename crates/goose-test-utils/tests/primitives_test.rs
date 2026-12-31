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

//! Unit and end-to-end differential tests for `goose_exec::primitives`.

use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_exec::test_utils::operators::hash_agg::AggSpec;
use goose_exec::test_utils::operators::hash_agg::HashAggMode;
use goose_exec::test_utils::operators::hash_agg::numeric::WideDecimal;
use goose_exec::test_utils::operators::hash_agg::slot::TypedAccCol;
use goose_exec::test_utils::primitives::hash::DEFAULT_HASH_SEED;
use goose_exec::test_utils::primitives::hash::hash_mix64;
use goose_exec::test_utils::primitives::key_pack::KeyPackLayout;
use goose_exec::test_utils::primitives::lane_ir::KernelErrorKind;
use goose_exec::test_utils::primitives::lane_ir::LaneLowerer;
use goose_exec::test_utils::primitives::lane_ir::Reg;
use goose_exec::test_utils::primitives::lane_ir::TILE_LANES;
use goose_exec::test_utils::primitives::lane_ir::TileRegisterFile;
use goose_exec::test_utils::primitives::lane_ir::eval_tile;
use goose_exec::test_utils::primitives::lane_ir::run_program_batch;
use goose_exec::test_utils::primitives::open_addr::OpenAddrTable64;
use goose_exec::test_utils::primitives::open_addr::OpenAddrTable128;
use goose_exec::test_utils::primitives::scatter_agg::SegmentedRun64;
use goose_exec::test_utils::primitives::scatter_agg::TileGroupInput;
use goose_exec::test_utils::primitives::scatter_agg::fixed_accumulators;
use goose_exec::test_utils::primitives::scatter_agg::global_reduce;
use goose_exec::test_utils::primitives::scatter_agg::ingest_tile_grouped_64;
use goose_exec::test_utils::primitives::scatter_agg::segmented_reduce_64;
use goose_exec::test_utils::primitives::span::AlignedStringSlab;
use goose_exec::test_utils::primitives::span::BatchSpan;
use goose_exec::test_utils::primitives::span::ColumnKind;
use goose_exec::test_utils::primitives::span::ColumnSpan;
use goose_exec::test_utils::primitives::span::ErrorBitmap;
use goose_exec::test_utils::primitives::span::ErrorBitmapBuf;
use goose_exec::test_utils::primitives::span::HostBatchView;
use goose_exec::test_utils::primitives::span::MutColumnSpan;
use goose_exec::test_utils::primitives::span::StringSpanView;
use goose_exec::test_utils::primitives::span::Wide128;
use goose_exec::test_utils::primitives::span::Wide192;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_session::SessionContext;
use goose_session::SqlOutput;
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
        (i128::MIN, i128::MIN),
    ];
    for (a, b) in pairs {
        let wa = Wide128::from_i128(a);
        let wb = Wide128::from_i128(b);
        assert_eq!(wa.to_i128(), a);
        assert_eq!(wa.checked_add(wb).map(Wide128::to_i128), a.checked_add(b));
        assert_eq!(wa.checked_sub(wb).map(Wide128::to_i128), a.checked_sub(b));
        assert_eq!(wa.checked_mul(wb).map(Wide128::to_i128), a.checked_mul(b));
        assert_eq!(wa.cmp_signed(wb), a.cmp(&b));

        let mut total = Wide192::ZERO;
        total.add_wide128(wa);
        total.add(b);
        assert_eq!(total.narrow(), a.checked_add(b));
        let (low, high) = total.parts();
        assert_eq!(WideDecimal::from_parts(low, high), total);
        total.sub(b);
        assert_eq!(total.narrow(), Some(a));
    }

    // The decimal coefficient remains available beyond i128::MAX.
    let mut acc = Wide192::ZERO;
    let big = 10i128.pow(37);
    for _ in 0..25 {
        acc.add_wide128(Wide128::from_i128(big));
    }
    assert!(acc.narrow().is_none());
    let approx = acc.coefficient();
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
            is_ascii: true,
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
    let program = lowerer.finish();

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
    let uprog = unguarded.finish();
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
fn relational_primitives_open_addr_and_segmented_reduce() {
    // 1. OpenAddrTable64 bounded growth & zero-pointer-chain probe.
    let mut tbl = OpenAddrTable64::with_slot_capacity(64);
    let keys: Vec<u64> = (0..200).map(|i| (i % 120) as u64).collect();
    let hashes: Vec<u64> = keys
        .iter()
        .map(|&k| hash_mix64(k, DEFAULT_HASH_SEED))
        .collect();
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

    // The same clustered keys drive direct scatter and segmented reduction.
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

    // Each run of four has a signed sum of 40. The unsigned input is
    // entirely NULL in the first run and sums to u64::MAX in all others.
    let unsigned = std::array::from_fn(|i| [u64::MAX - 7, 3, 4, u64::MAX][i % 4]);
    let regs = TileRegisterFile {
        lo: vec![rkeys, rhashes, [10; TILE_LANES], unsigned],
        hi: vec![[0; TILE_LANES]; 4],
        valid: vec![u64::MAX, u64::MAX, u64::MAX, 0x7777_7777_7777_7770],
    };
    let schema = Schema::from_fields([
        Field::new("i", DataType::Int64, false),
        Field::nullable("u", DataType::UInt64),
    ]);
    let u = col(&schema, 1);
    let exprs = [
        goose_ir::sum(col(&schema, 0)),
        goose_ir::count_star(),
        goose_ir::count(u.clone()),
        goose_ir::sum(u.clone()),
        goose_ir::min(u.clone()),
        goose_ir::max(u),
    ];
    let specs = Arc::new(
        exprs
            .iter()
            .map(|e| AggSpec::from_expr(e, &schema).unwrap())
            .collect(),
    );
    let arg = Some(Reg(3));
    let args = [Some(Reg(2)), None, arg, arg, arg, arg];
    let check = |out: &[Vector], row, empty| {
        assert_eq!(out.len(), args.len());
        assert_eq!(out[0].get_scalar(row), ScalarValue::Int64(40));
        assert_eq!(out[1].get_scalar(row), ScalarValue::Int64(4));
        assert_eq!(
            out[2].get_scalar(row),
            ScalarValue::Int64(if empty { 0 } else { 3 })
        );
        for (c, n) in out[3..].iter().zip([u64::MAX, 3, u64::MAX - 7]) {
            let expected = if empty {
                ScalarValue::Null(DataType::UInt64)
            } else {
                ScalarValue::UInt64(n)
            };
            assert_eq!(c.get_scalar(row), expected);
        }
    };
    for segmented in [false, true] {
        let mut table = OpenAddrTable64::with_accumulators(64, &specs, 64);
        ingest_tile_grouped_64::<()>(
            &mut table,
            TileGroupInput {
                arg_regs: &args,
                regs: &regs,
                key_reg: Reg(0),
                hash_reg: Reg(1),
                active_mask: u64::MAX,
                tile_len: TILE_LANES,
                key_valid: None,
            },
            segmented,
            |_, _| Ok(()),
        )
        .unwrap();
        assert_eq!(table.num_groups(), num_runs);
        let out = table
            .accs
            .emit_columns(0, num_runs, HashAggMode::Single)
            .unwrap();
        for row in 0..num_runs {
            check(&out, row, row == 0);
        }
    }

    let mut global = fixed_accumulators(&specs, 1);
    global_reduce(&mut global, &args, &regs, 0xf0, TILE_LANES);
    let out = global.emit_columns(0, 1, HashAggMode::Single).unwrap();
    check(&out, 0, false);
    global_reduce(&mut global, &args, &regs, 0x20, TILE_LANES);
    let error = global.emit_columns(0, 1, HashAggMode::Single).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Overflow);
}

#[test]
fn grouped_tile_retries_colliding_keys_and_null_once_after_refusal() {
    // Every probe starts at the final slot. NULL can precede or follow the checkpoint.
    let regs = TileRegisterFile {
        lo: vec![std::array::from_fn(|i| i as u64), [u64::MAX; TILE_LANES]],
        hi: vec![[0; TILE_LANES]; 2],
        valid: vec![!2, u64::MAX],
    };
    let input = TileGroupInput {
        arg_regs: &[None],
        regs: &regs,
        key_reg: Reg(0),
        hash_reg: Reg(1),
        active_mask: u64::MAX,
        tile_len: TILE_LANES,
        key_valid: Some(regs.valid[0]),
    };
    // GROUP BY without aggregates needs only the preallocated key storage.
    let mut keys = OpenAddrTable64::with_slot_capacity(2 * TILE_LANES);
    let reserved = keys.approx_memory_bytes();
    let keys_only = TileGroupInput {
        arg_regs: &[],
        ..input
    };
    ingest_tile_grouped_64(&mut keys, keys_only, false, |_, _| Err(())).unwrap();
    assert_eq!(keys.num_groups(), TILE_LANES);
    assert_eq!(keys.approx_memory_bytes(), reserved);

    let spec = AggSpec::from_expr(&goose_ir::count_star(), &Schema::empty()).unwrap();
    let specs = Arc::new(vec![spec]);
    for (prefix, initial, deny_table) in [(1, 0, true), (2, 3, true), (1, 0, false), (2, 3, false)]
    {
        let mut table = OpenAddrTable64::with_accumulators(64, &specs, initial);
        let mut admitted = initial;
        ingest_tile_grouped_64(
            &mut table,
            TileGroupInput {
                active_mask: (1 << prefix) - 1,
                ..input
            },
            false,
            |_, groups| {
                assert!(groups > admitted);
                admitted = groups;
                Ok::<_, ()>(())
            },
        )
        .unwrap();
        assert_eq!(admitted, initial.max(prefix));
        let committed = table.approx_memory_bytes();
        let growth = table.next_grow_delta_bytes();
        let refused = ingest_tile_grouped_64(&mut table, input, false, |_, groups| {
            if deny_table || groups > admitted {
                Err(groups)
            } else {
                Ok(())
            }
        });
        assert_eq!(refused, Err(if deny_table { admitted } else { TILE_LANES }));
        assert_eq!(
            table.approx_memory_bytes(),
            committed + if deny_table { 0 } else { growth }
        );
        assert_eq!(table.num_groups(), prefix);
        let TypedAccCol::Count(counts) = &table.accs.cols[0] else {
            unreachable!()
        };
        assert_eq!(counts.as_slice(), &[1; 2][..prefix]);
        assert_eq!(table.keys.null_group, (prefix == 2).then_some(1));
        ingest_tile_grouped_64(&mut table, input, false, |_, _| Ok::<_, ()>(())).unwrap();
        // Repeated keys need no further growth, even for a full tile.
        ingest_tile_grouped_64(&mut table, input, false, |_, _| Err(())).unwrap();
        assert_eq!(
            (table.num_groups(), table.keys.null_group),
            (TILE_LANES, Some(1))
        );
        let output = table
            .accs
            .emit_columns(0, TILE_LANES, HashAggMode::Single)
            .unwrap();
        for i in 0..TILE_LANES {
            assert_eq!(
                output[0].get_scalar(i),
                ScalarValue::Int64(if i < prefix { 3 } else { 2 })
            );
        }
    }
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
fn filter_and_case_only_report_overflow_on_live_lanes() {
    use ScalarValue::Boolean;
    use ScalarValue::Int64;
    use ScalarValue::Null;
    use goose_ir::lit;

    let schema = Schema::from_fields([
        Field::nullable("p", DataType::Boolean),
        Field::new("x", DataType::Int64, false),
        Field::new("q", DataType::Boolean, false),
    ])
    .with_global_ids();
    let batch = goose_test_kit::fixtures::row_batch(
        &schema,
        &[
            vec![Null(DataType::Boolean), Boolean(true), Boolean(false)],
            vec![Int64(i64::MAX), Int64(0), Int64(i64::MAX)],
            vec![Boolean(true), Boolean(false), Boolean(false)],
        ],
    );
    let x = col(&schema, 1);
    let positive = (x.clone() + lit(1_i64)).gt(lit(0_i64));
    let guarded = col(&schema, 0).and(positive.clone());
    let q = col(&schema, 2);
    let case = |otherwise| {
        Expr::Case {
            operand: None,
            when_then: vec![(guarded.clone(), lit(1_i64))],
            else_expr: Some(Box::new(otherwise)),
            data_type: DataType::Int64,
        }
        .eq(lit(1_i64))
    };

    // A NULL left operand excludes row 0 from filter AND, even under OR.
    // A nonliteral ELSE disables the CASE filter specialization. Like NOT,
    // its scalar condition must still evaluate the right operand on row 0.
    for (predicate, errors, selected) in [
        (guarded.clone().or(q.clone()), 0, 0b011),
        (case(lit(0_i64)), 0, 0b010),
        (q.and(positive), 1, 0),
        (case(x), 1, 0b010),
        (goose_ir::unary(goose_ir::UnaryOp::Not, guarded), 1, 0b100),
    ] {
        let mut lowerer = LaneLowerer::new(&schema);
        lowerer.lower_filter(&predicate, &schema).unwrap();
        let program = lowerer.finish();
        let view = HostBatchView::from_row_vector(&batch, Some(&program.used_cols)).unwrap();
        let mut regs = TileRegisterFile::for_program(&program);
        // SAFETY: the dense view covers this tile. The lowered SSA filter has no stores.
        let tile = unsafe {
            eval_tile(
                &program,
                view.cols_slice(),
                &mut [],
                None,
                0,
                batch.num_rows,
                &mut regs,
            )
        };
        let kind = if errors == 0 {
            KernelErrorKind::None
        } else {
            KernelErrorKind::Overflow
        };
        assert_eq!(tile.error_kind, kind, "{predicate:?}");
        assert_eq!(tile.error_mask, errors, "{predicate:?}");
        assert_eq!(tile.active_mask & !errors, selected, "{predicate:?}");
    }
}

#[test]
fn case_and_or_dead_branch_errors_are_masked() {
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
    let cprog = lowerer.finish();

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
    let prog = lowerer.finish();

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

#[test]
fn first_lane_fault_keeps_its_own_operator_and_operands() {
    use ScalarValue::Decimal128;
    use ScalarValue::Float64;
    use ScalarValue::Int64;
    use ScalarValue::Utf8;
    use goose_exec::OperatorMetrics;
    use goose_exec::expr_compile::ExprCompiler;
    use goose_exec::test_utils::operators::hash_agg::HashAggExec;
    use goose_exec::test_utils::primitives::lane_ir;
    use goose_ir::binary;
    use goose_ir::cast;
    use goose_ir::lit;

    // Each source starts with NULL. Only the second row can fail its cast.
    let casts = [
        (ScalarValue::UInt64(u64::MAX), DataType::Int64),
        (ScalarValue::Float32(f32::NEG_INFINITY), DataType::Int64),
        (Float64(f64::NAN), DataType::Int64),
        (Float64(f64::INFINITY), DataType::Int64),
        (Float64(9_223_372_036_854_775_808.0), DataType::Int64),
        (Decimal128(1i128 << 63, 19, 0), DataType::Int64),
        (Decimal128(-1, 18, 0), DataType::UInt64),
        (Decimal128(1i128 << 64, 20, 0), DataType::UInt64),
        (Decimal128(9995, 5, 2), DataType::Decimal(3, 1)),
        (
            Decimal128(10i128.pow(38) - 1, 38, 0),
            DataType::Decimal(38, 1),
        ),
    ];
    let mut fields = vec![
        Field::new("x", DataType::Int64, false),
        Field::new("d", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
        Field::new("k", DataType::Decimal(18, 0), false),
    ];
    let mut columns = vec![
        vec![Int64(i64::MIN), Int64(i64::MAX)],
        vec![Int64(-1), Int64(0)],
        vec![Utf8("long".into()), Utf8("ok".into())],
        vec![Decimal128(0, 18, 0); 2],
    ];
    let first_cast = fields.len();
    for (i, (value, _)) in casts.iter().enumerate() {
        fields.push(Field::nullable(format!("v{i}"), value.data_type()));
        columns.push(vec![ScalarValue::Null(value.data_type()), value.clone()]);
    }
    let schema = Schema::from_fields(fields).with_global_ids();
    let batch = goose_test_kit::fixtures::row_batch(&schema, &columns);
    let x = col(&schema, 0);
    let d = col(&schema, 1);
    let cast_exprs = casts
        .into_iter()
        .enumerate()
        .map(|(i, (_, target))| cast(col(&schema, first_cast + i), target));
    let evaluate = |program: &lane_ir::LaneProgram, batch: &RowVector| {
        let view = HostBatchView::from_row_vector(batch, Some(&program.used_cols)).unwrap();
        let mut regs = TileRegisterFile::for_program(program);
        // SAFETY: the dense view covers both rows. The lowered SSA program has no stores.
        let out = unsafe {
            lane_ir::eval_tile(program, view.cols_slice(), &mut [], None, 0, 2, &mut regs)
        };
        let error = out.sql_error(program, &regs);
        (out, error, regs)
    };
    let diagnose = |mut lowerer: LaneLowerer| {
        // A later instruction fails on both rows, even when the first fault
        // was only on row 1. The union mask can no longer identify its lane.
        lowerer
            .lower_expr(&(x.clone() * lit(2_i64)), &schema)
            .unwrap();
        let (out, error, _) = evaluate(&lowerer.finish(), &batch);
        assert_eq!(out.error_mask, 0b11);
        error
    };

    for expr in [
        x.clone() + lit(1_i64),
        x.clone() - lit(1_i64),
        x.clone() * lit(2_i64),
        -x.clone(),
        binary(x.clone(), BinaryOp::IntDiv, d.clone()),
        Expr::Case {
            operand: None,
            when_then: vec![(
                d.clone().eq(lit(0_i64)),
                binary(x.clone(), BinaryOp::IntDiv, d.clone()),
            )],
            else_expr: Some(Box::new(lit(0_i64))),
            data_type: DataType::Int64,
        },
        x.clone() % d.clone(),
        x.clone() / d.clone(),
        cast(x.clone(), DataType::UInt64),
        cast(d.clone(), DataType::UInt64),
    ]
    .into_iter()
    .chain(cast_exprs.clone())
    {
        let mut lowerer = LaneLowerer::new(&schema);
        lowerer.lower_expr(&expr, &schema).unwrap();
        let actual = diagnose(lowerer).expect("live SQL fault");
        let expected = ExprCompiler::compile_one(&expr, &schema, None)
            .unwrap()
            .eval_one(&batch, None)
            .unwrap_err();
        assert_eq!(actual.code, expected.code, "{expr:?}");
        assert_eq!(actual.message, expected.message, "{expr:?}");
    }

    let mut lowerer = LaneLowerer::new(&schema);
    lowerer.lower_str_key(&col(&schema, 2), &schema, 3).unwrap();
    assert!(diagnose(lowerer).is_none(), "packing must fall back");

    // Only the key probes receive a coefficient outside the declared precision.
    // The ordinary evaluator validates every input column, even unused ones.
    columns[3][0] = Decimal128(1i128 << 63, 18, 0);
    let malformed = goose_test_kit::fixtures::row_batch(&schema, &columns);
    for indices in [&[3usize][..], &[3, 1]] {
        let keys = indices.iter().map(|&i| col(&schema, i)).collect();
        let output = Schema::from_fields(indices.iter().map(|&i| schema.field(i).clone()));
        let agg = HashAggExec::new(
            keys,
            &[],
            &schema,
            goose_exec::HashAggMode::Single,
            Arc::new(output),
            1,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        let plan = lane_ir::aggregate_plan(&Arc::new(agg), &schema).unwrap();
        let (out, error, _) = evaluate(&plan.program, &malformed);
        assert_eq!(out.error_mask, 1);
        assert!(error.is_none(), "{indices:?}");
    }

    // Integer widening can overflow on multiplication or in the subsequent
    // precision check. Neither carries the source of an explicit decimal cast.
    for expr in [
        cast(x.clone(), DataType::Decimal(38, 38)),
        cast(d.clone(), DataType::Decimal(1, 1)),
    ] {
        let mut lowerer = LaneLowerer::new(&schema);
        lowerer.lower_expr(&expr, &schema).unwrap();
        assert!(diagnose(lowerer).is_none(), "{expr:?}");
    }

    // Only NULL inputs survive the predicate. All failing casts are inactive.
    let mut lowerer = LaneLowerer::new(&schema);
    lowerer
        .lower_filter(&d.clone().eq(lit(-1_i64)), &schema)
        .unwrap();
    for expr in cast_exprs {
        lowerer.lower_expr(&expr, &schema).unwrap();
    }
    let (out, _, _) = evaluate(&lowerer.finish(), &batch);
    assert_eq!((out.active_mask, out.error_mask), (0b01, 0));

    // At d = -1 both the cast and WHEN fail. Only a complete earlier
    // output can report directly. A sibling still belongs to the CASE output.
    let unsigned = cast(d.clone(), DataType::UInt64);
    let guarded = Expr::Case {
        operand: None,
        when_then: vec![(
            binary(lit(1_i64), BinaryOp::IntDiv, d.clone() + lit(1_i64)).gt(lit(0_i64)),
            lit(ScalarValue::UInt64(1)),
        )],
        else_expr: Some(Box::new(lit(ScalarValue::UInt64(0)))),
        data_type: DataType::UInt64,
    };
    let prefix = vec![unsigned.clone(), guarded.clone()];
    for (outputs, filtered, direct) in [
        (prefix.clone(), false, Some(goose_ir::ErrorCode::Overflow)),
        (vec![guarded.clone(), unsigned.clone()], false, None),
        (vec![unsigned + guarded], false, None),
        (prefix, true, None),
    ] {
        let mut lowerer = LaneLowerer::new(&schema);
        if filtered {
            lowerer
                .lower_filter(&d.clone().eq(lit(0_i64)), &schema)
                .unwrap();
        }
        lowerer.lower_project(&outputs, &schema).unwrap();
        let (out, error, _) = evaluate(&lowerer.finish(), &batch);
        assert_eq!(
            (out.active_mask, out.error_mask),
            if filtered { (0b10, 0) } else { (0b11, 0b01) }
        );
        assert_eq!(error.map(|e| e.code), direct);
    }

    let mut lowerer = LaneLowerer::new(&schema);
    let tolerant = [d.clone(), cast(d, DataType::Decimal(18, 0))].map(|arg| {
        lowerer
            .lower_expr(&goose_ir::try_cast(arg, DataType::UInt64), &schema)
            .unwrap()
    });
    let (out, _, regs) = evaluate(&lowerer.finish(), &batch);
    assert_eq!(out.error_mask, 0);
    for value in tolerant {
        assert_eq!(regs.valid[usize::from(value.reg.0)], 0b10);
    }
}
