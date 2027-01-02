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

//! High-risk SQL blindspot second-order differential and tight-memory spill fuzzer covering:
//! 1. Complex `WINDOW` frames (`ROWS`, numeric/decimal/float/temporal `RANGE`, clean `GROUPS`
//!    rejection, `IGNORE NULLS` on `LEAD`/`LAG`/`FIRST_VALUE`/`LAST_VALUE`/`NTH_VALUE`, `FILTER
//!    (WHERE ...)`, distribution/ranking functions, and multiple conflicting `OVER` specs)
//! 2. `QUALIFY` bounded-rank prefilter snipers (wide leading retained columns before partition keys
//!    and computed `CAST` sort keys, filtered-out invalid integer strings per batch, narrow vs wide
//!    output projections, `>= 8,192` rows)
//! 3. `ASOF JOIN` (`INNER`/`LEFT`, all 4 inequality operators, `NaN`/`-0.0`/`±Inf`/NULL/ties,
//!    multi-driver tight-memory spill, chained with `GROUP BY`/`QUALIFY`)
//! 4. `DISTINCT ON` + `QUALIFY` with `NULLS FIRST`/`LAST`, `LIMIT`/`OFFSET`, joins, and CTEs
//! 5. `WITH RECURSIVE` (cycle-safe `UNION` deduplication, bounded `UNION ALL` varlen path growth,
//!    multi-consumer diamond CTEs, tight-memory spill, and mid-stream cancellation).
//!
//! Enforced invariants:
//! - `eval_oracle(raw) == eval_oracle(opt) == Unopt == Opt (1/4/8 drivers) == Tight-Spill ==
//!   FastPath::ALL disabled`
//! - Zero panics, zero `ErrorCode::Internal` / `ErrorCode::DataCorruption`
//! - Strict `MemoryPool::reserved_bytes() == 0`, `SpillGovernor` active/pending bytes `== 0`, and
//!   `0` leftover spill files after drop.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_exec::ExecutionConfig;
use goose_exec::FastPath;
use goose_exec::FastPathSet;
use goose_io::GooseWriteOptions;
use goose_io::IoGlobalContext;
use goose_io::write_goose_file;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkWriteMode;
use goose_session::PlannedQuery;
use goose_session::SessionContext;
use goose_test_kit::comparison::ResultPolicy;
use goose_test_kit::comparison::compare_rows;
use goose_test_kit::fixtures::SplitMixRng;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::TestDir;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::fixtures::exec_unoptimized_rows;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::Vector;

const BASE_SEED: u64 = 0xB11D_5907_2027_0001;

#[derive(Clone, Copy, Debug)]
enum PoolBudget {
    Unbounded,
    Bytes(usize),
}

impl PoolBudget {
    fn label(self) -> String {
        match self {
            Self::Unbounded => "unbounded".to_owned(),
            Self::Bytes(b) => format!("{b}B"),
        }
    }

    fn limit_opt(self) -> Option<usize> {
        match self {
            Self::Unbounded => None,
            Self::Bytes(b) => Some(b),
        }
    }
}

#[derive(Clone, Copy)]
struct RunSpec {
    drivers: usize,
    budget: PoolBudget,
    disabled: FastPathSet,
}

type StreamRowsResult = Result<(Vec<Vec<ScalarValue>>, u64), (ErrorCode, String)>;

struct RunOutcome {
    rows: Option<Vec<Vec<ScalarValue>>>,
    spilled_bytes: u64,
    oom_clean: bool,
}

fn all_fast_paths() -> FastPathSet {
    FastPath::ALL.iter().copied().collect()
}

fn count_regular_files(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| match entry.file_type() {
            Ok(ft) if ft.is_file() => 1,
            Ok(ft) if ft.is_dir() => count_regular_files(&entry.path()),
            _ => 0,
        })
        .sum()
}

fn register_tables(ctx: &mut SessionContext, tables: &[(&str, &Path)]) {
    for &(name, path) in tables {
        ctx.register_goose(name, path).unwrap();
    }
}

fn build_session(
    host: &Arc<GlobalContext>,
    spill_dir: &Path,
    tables: &[(&str, &Path)],
    spec: RunSpec,
) -> SessionContext {
    let cfg = ExecutionConfig::default()
        .with_num_drivers(spec.drivers)
        .with_morsel_size(512)
        .with_batch_size(256)
        .with_memory_limit_bytes(spec.budget.limit_opt())
        .with_disabled_fast_paths(spec.disabled);
    let mut ctx =
        SessionContext::with_config_for_host(cfg, Arc::clone(host)).with_spill_dir(spill_dir);
    register_tables(&mut ctx, tables);
    ctx
}

fn execute_sql_checked(
    host: &Arc<GlobalContext>,
    tables: &[(&str, &Path)],
    sql: &str,
    spec: RunSpec,
) -> Result<RunOutcome, String> {
    let spill_guard = TestDir::new("blindspot-spill");
    let spill_dir = spill_guard.path();
    let session = build_session(host, spill_dir, tables, spec);
    let cancel = Arc::new(AtomicBool::new(false));
    let execution = session.query_execution(cancel, ScanByteBudget::new(None));
    let pool = execution.query_pool.clone();
    let before = session.config().fast_paths.selections();

    let result = (|| -> StreamRowsResult {
        let stmt_ctx = session.statement_context(execution);
        let statement = stmt_ctx
            .query_logical_plan(sql)
            .map_err(|e| (e.code, format!("plan error: {e:?}")))?;
        let schema = Arc::new(statement.schema());
        let mut stream = PlannedQuery {
            ctx: &stmt_ctx,
            plan: (*statement).clone(),
            sink: None,
        }
        .prepare_lazy_stream(|_| ())
        .map_err(|e| (e.code, format!("prepare error: {e:?}")))?;
        let mut batches = Vec::new();
        for batch in &mut stream {
            batches.push(batch.map_err(|e| (e.code, format!("stream error: {e:?}")))?);
        }
        let spilled_bytes = stream.profile().map_or(0, |p| p.aggregate_spilled_bytes());
        drop(stream);
        let rows = concat_batches_to_rows(schema, &batches)
            .map_err(|e| (ErrorCode::Internal, format!("row decode error: {e:?}")))?;
        Ok((rows, spilled_bytes))
    })();

    let observed = session.config().fast_paths.selections().since(&before);
    drop(session);

    for path in spec.disabled.iter() {
        if observed.contains(path) {
            return Err(format!(
                "switch honesty violated (drivers={}, budget={}, disabled={}): '{}' fired",
                spec.drivers,
                spec.budget.label(),
                spec.disabled,
                path.id()
            ));
        }
    }
    if let Some(ref p) = pool {
        let leaked = p.reserved_bytes();
        if leaked != 0 {
            return Err(format!(
                "MemoryPool leak (drivers={}, budget={}, disabled={}): reserved_bytes={leaked}",
                spec.drivers,
                spec.budget.label(),
                spec.disabled
            ));
        }
    }
    let io_ctx = IoGlobalContext::of(host);
    let gov = io_ctx.spill_governor();
    gov.drain_cleanup();
    let gov_leaked: u64 = gov
        .all_device_snapshots()
        .into_iter()
        .map(|s| s.committed_live_bytes + s.reserved_pending_bytes + s.cleanup_pending_bytes)
        .sum();
    if gov_leaked != 0 {
        return Err(format!(
            "SpillGovernor leak (drivers={}, budget={}): active/pending bytes={gov_leaked}",
            spec.drivers,
            spec.budget.label()
        ));
    }
    let leftover = count_regular_files(spill_dir);
    if leftover != 0 {
        return Err(format!(
            "spill file leak (drivers={}, budget={}): {leftover} leftover files",
            spec.drivers,
            spec.budget.label()
        ));
    }

    match result {
        Ok((rows, spilled_bytes)) => Ok(RunOutcome {
            rows: Some(rows),
            spilled_bytes,
            oom_clean: false,
        }),
        Err((ErrorCode::MemoryLimitExceeded, _)) if matches!(spec.budget, PoolBudget::Bytes(_)) => {
            Ok(RunOutcome {
                rows: None,
                spilled_bytes: 0,
                oom_clean: true,
            })
        }
        Err((code, msg)) => Err(format!(
            "unexpected execution error (drivers={}, budget={}, disabled={}, code={code}): {msg}",
            spec.drivers,
            spec.budget.label(),
            spec.disabled
        )),
    }
}

fn verify_against_oracle_and_matrix(
    host: &Arc<GlobalContext>,
    tables: &[(&str, &Path)],
    label: &str,
    sql: &str,
    ordered: bool,
    check_oracle: bool,
    check_unopt: bool,
) -> Vec<Vec<ScalarValue>> {
    let policy = if ordered {
        ResultPolicy::ordered()
    } else {
        ResultPolicy::unordered()
    };
    let spill_guard = TestDir::new("oracle-base");
    let base_session = build_session(
        host,
        spill_guard.path(),
        tables,
        RunSpec {
            drivers: 1,
            budget: PoolBudget::Unbounded,
            disabled: FastPathSet::default(),
        },
    );

    let reference = if check_oracle {
        let raw_plan = base_session
            .query_logical_plan(sql)
            .unwrap_or_else(|e| panic!("[{label}] raw plan failed: {e:?}\nSQL:\n{sql}"));
        let raw_rows = eval_oracle(&raw_plan, &base_session)
            .unwrap_or_else(|e| panic!("[{label}] eval_oracle(raw) failed: {e:?}\nSQL:\n{sql}"));
        let opt_plan = base_session
            .optimize_logical(&raw_plan)
            .unwrap_or_else(|e| panic!("[{label}] optimize_logical failed: {e:?}\nSQL:\n{sql}"));
        let opt_rows = eval_oracle(&opt_plan, &base_session)
            .unwrap_or_else(|e| panic!("[{label}] eval_oracle(opt) failed: {e:?}\nSQL:\n{sql}"));
        compare_rows(&raw_rows, &opt_rows, &policy).unwrap_or_else(|e| {
            panic!("[{label}] eval_oracle(raw) != eval_oracle(opt):\n{e}\nSQL:\n{sql}")
        });
        raw_rows
    } else {
        let out = execute_sql_checked(
            host,
            tables,
            sql,
            RunSpec {
                drivers: 1,
                budget: PoolBudget::Unbounded,
                disabled: FastPathSet::default(),
            },
        )
        .unwrap_or_else(|e| panic!("[{label}] 1-driver baseline failed: {e}\nSQL:\n{sql}"));
        out.rows.expect("unbounded baseline must return rows")
    };

    if check_unopt {
        let unopt_rows = exec_unoptimized_rows(&base_session, sql).unwrap_or_else(|e| {
            panic!("[{label}] exec_unoptimized_rows failed: {e:?}\nSQL:\n{sql}")
        });
        compare_rows(&reference, &unopt_rows, &policy)
            .unwrap_or_else(|e| panic!("[{label}] reference != unopt:\n{e}\nSQL:\n{sql}"));
    }
    drop(base_session);

    let all_off = all_fast_paths();
    for spec in [
        RunSpec {
            drivers: 1,
            budget: PoolBudget::Unbounded,
            disabled: FastPathSet::default(),
        },
        RunSpec {
            drivers: 4,
            budget: PoolBudget::Unbounded,
            disabled: FastPathSet::default(),
        },
        RunSpec {
            drivers: 4,
            budget: PoolBudget::Unbounded,
            disabled: all_off,
        },
    ] {
        let out = execute_sql_checked(host, tables, sql, spec)
            .unwrap_or_else(|e| panic!("[{label}] execution failed: {e}\nSQL:\n{sql}"));
        let actual = out.rows.expect("unbounded execution must succeed");
        compare_rows(&reference, &actual, &policy).unwrap_or_else(|e| {
            panic!(
                "[{label}] parity mismatch (drivers={}, disabled={}):\n{e}\nSQL:\n{sql}",
                spec.drivers, spec.disabled
            )
        });
    }

    reference
}

fn write_window_fixture(path: &Path, rows: usize, seed: u64) {
    let mut rng = SplitMixRng::new(seed);
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("part_k", DataType::Int64, true),
        Field::new("part_str", DataType::Utf8, true),
        Field::new("ord_i64", DataType::Int64, true),
        Field::new("ord_dec", DataType::Decimal(18, 4), true),
        Field::new("ord_flt", DataType::Float64, true),
        Field::new("ord_date", DataType::Date32, true),
        Field::new("ord_ts", DataType::TimestampMicros, true),
        Field::new("val_i64", DataType::Int64, true),
        Field::new("val_str", DataType::Utf8, true),
        Field::new("flag", DataType::Boolean, true),
    ]);
    let parts = [
        "alpha_partition_01",
        "beta_partition_02",
        "gamma_partition_03",
    ];
    let edge_floats: [f64; 8] = [
        -2.5,
        -0.0,
        0.0,
        0.5,
        1.5,
        2.5,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ];
    let base_date: i32 = 20_000; // ~2024-10
    let base_ts: i64 = 1_700_000_000_000_000; // micros

    let mut id_v = Vec::with_capacity(rows);
    let mut pk_v = Vec::with_capacity(rows);
    let mut ps_v = Vec::with_capacity(rows);
    let mut oi_v = Vec::with_capacity(rows);
    let mut od_v = Vec::with_capacity(rows);
    let mut of_v = Vec::with_capacity(rows);
    let mut odt_v = Vec::with_capacity(rows);
    let mut ots_v = Vec::with_capacity(rows);
    let mut vi_v = Vec::with_capacity(rows);
    let mut vs_v = Vec::with_capacity(rows);
    let mut fl_v = Vec::with_capacity(rows);

    for i in 0..rows {
        let r1 = rng.next_u64();
        let r2 = rng.next_u64();
        id_v.push(ScalarValue::Int64((i as i64) + 1));
        if r1.is_multiple_of(11) {
            pk_v.push(ScalarValue::Null(DataType::Int64));
        } else {
            pk_v.push(ScalarValue::Int64((r1 % 7) as i64 - 1));
        }
        if (r1 >> 4).is_multiple_of(9) {
            ps_v.push(ScalarValue::Null(DataType::Utf8));
        } else {
            ps_v.push(ScalarValue::Utf8(
                parts[((r1 >> 8) as usize) % parts.len()].into(),
            ));
        }
        if (r1 >> 12).is_multiple_of(10) {
            oi_v.push(ScalarValue::Null(DataType::Int64));
        } else {
            oi_v.push(ScalarValue::Int64(((r1 >> 16) % 19) as i64 - 6));
        }
        if (r1 >> 20).is_multiple_of(10) {
            od_v.push(ScalarValue::Null(DataType::Decimal(18, 4)));
        } else {
            let scaled = (((r1 >> 24) % 41) as i128 - 20) * 5_000;
            od_v.push(ScalarValue::Decimal128(scaled, 18, 4));
        }
        if r2.is_multiple_of(10) {
            of_v.push(ScalarValue::Null(DataType::Float64));
        } else if r2 % 10 == 1 {
            of_v.push(ScalarValue::Float64(f64::NAN));
        } else {
            of_v.push(ScalarValue::Float64(
                edge_floats[((r2 >> 4) as usize) % edge_floats.len()],
            ));
        }
        if (r2 >> 8).is_multiple_of(10) {
            odt_v.push(ScalarValue::Null(DataType::Date32));
        } else {
            odt_v.push(ScalarValue::Date32(base_date + ((r2 >> 12) % 90) as i32));
        }
        if (r2 >> 16).is_multiple_of(10) {
            ots_v.push(ScalarValue::Null(DataType::TimestampMicros));
        } else {
            // Hours spread across 2 months including repeated timestamps.
            let hours = ((r2 >> 20) % 160) as i64;
            ots_v.push(ScalarValue::TimestampMicros(
                base_ts + hours * 3_600_000_000,
            ));
        }
        // ~40% NULLs to make IGNORE NULLS vs RESPECT NULLS diverge sharply.
        if (r2 >> 28) % 5 < 2 {
            vi_v.push(ScalarValue::Null(DataType::Int64));
            vs_v.push(ScalarValue::Null(DataType::Utf8));
        } else {
            let val = (((r2 >> 32) % 50) as i64) - 10;
            vi_v.push(ScalarValue::Int64(val));
            vs_v.push(ScalarValue::Utf8(format!(
                "win_payload_value_{val:+04}_{:04}",
                i % 37
            )));
        }
        match (r2 >> 40) % 3 {
            0 => fl_v.push(ScalarValue::Boolean(true)),
            1 => fl_v.push(ScalarValue::Boolean(false)),
            _ => fl_v.push(ScalarValue::Null(DataType::Boolean)),
        }
    }

    let batch = RowVector::new_with_rows(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &id_v).unwrap(),
            Vector::from_scalars(&DataType::Int64, &pk_v).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &ps_v).unwrap(),
            Vector::from_scalars(&DataType::Int64, &oi_v).unwrap(),
            Vector::from_scalars(&DataType::Decimal(18, 4), &od_v).unwrap(),
            Vector::from_scalars(&DataType::Float64, &of_v).unwrap(),
            Vector::from_scalars(&DataType::Date32, &odt_v).unwrap(),
            Vector::from_scalars(&DataType::TimestampMicros, &ots_v).unwrap(),
            Vector::from_scalars(&DataType::Int64, &vi_v).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &vs_v).unwrap(),
            Vector::from_scalars(&DataType::Boolean, &fl_v).unwrap(),
        ],
        rows,
    )
    .unwrap();
    let opts = GooseWriteOptions {
        page_rows: Some(128),
        stripe_rows: Some(256),
        ..Default::default()
    };
    write_goose_file(path, &schema, &[batch], opts, &[], SinkWriteMode::Overwrite).unwrap();
}

#[test]
fn window_complex_frames_ignore_nulls_and_multi_over_oracle_fuzz() {
    let dir = TestDir::new("window-frames-fuzz");
    let small_path = dir.path().join("win_small.goose");
    write_window_fixture(&small_path, 160, BASE_SEED ^ 0x1111);
    let host = GlobalContext::builder_from_host().build();
    let tables = [("w", small_path.as_path())];

    // 1. Verify unsupported GROUPS frame fails cleanly with InvalidSql (never Internal/panic).
    {
        let spill_guard = TestDir::new("groups-neg");
        let session = build_session(
            &host,
            spill_guard.path(),
            &tables,
            RunSpec {
                drivers: 1,
                budget: PoolBudget::Unbounded,
                disabled: FastPathSet::default(),
            },
        );
        let err = session
            .query_logical_plan(
                "SELECT id, SUM(val_i64) OVER (PARTITION BY part_k ORDER BY ord_i64 GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM w",
            )
            .expect_err("GROUPS frame must currently return clean InvalidSql");
        assert_eq!(
            err.code,
            ErrorCode::InvalidSql,
            "GROUPS frame returned unexpected error code: {err:?}"
        );
    }

    // 2. Curated snipers across ROWS, numeric/decimal/float/date/timestamp RANGE, IGNORE NULLS,
    //    FILTER (WHERE ...), distribution functions, and conflicting multi-OVER specs.
    let snipers: [(&str, &str, bool); 14] = [
        (
            "rows_preceding_only_and_following_only_off_partition",
            "SELECT id, \
                    SUM(val_i64) OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC ROWS BETWEEN 4 PRECEDING AND 2 PRECEDING) AS s_prev, \
                    COUNT(val_i64) OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC ROWS BETWEEN 2 FOLLOWING AND 5 FOLLOWING) AS c_next, \
                    MIN(val_str) OVER (PARTITION BY part_k ORDER BY ord_i64 DESC NULLS LAST, id DESC ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS mn_s \
             FROM w ORDER BY id",
            true,
        ),
        (
            "range_int64_asc_desc_nulls_first_last",
            "SELECT id, \
                    SUM(val_i64) OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST RANGE BETWEEN 3 PRECEDING AND 2 FOLLOWING) AS r_asc, \
                    COUNT(val_i64) OVER (PARTITION BY part_k ORDER BY ord_i64 DESC NULLS LAST RANGE BETWEEN 2 PRECEDING AND 4 FOLLOWING) AS r_desc, \
                    SUM(val_i64) OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS LAST RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS r_tail \
             FROM w ORDER BY id",
            true,
        ),
        (
            "range_decimal_mixed_offsets",
            "SELECT id, \
                    SUM(val_i64) OVER (PARTITION BY part_k ORDER BY ord_dec ASC NULLS FIRST RANGE BETWEEN 1.5000 PRECEDING AND 2.5000 FOLLOWING) AS rd_asc, \
                    COUNT(*) OVER (PARTITION BY part_k ORDER BY ord_dec DESC NULLS LAST RANGE BETWEEN 0.5000 PRECEDING AND 1.0000 FOLLOWING) AS rd_desc \
             FROM w ORDER BY id",
            true,
        ),
        (
            "range_float64_with_nan_neg_zero_inf",
            "SELECT id, \
                    COUNT(*) OVER (PARTITION BY part_k ORDER BY ord_flt ASC NULLS FIRST RANGE BETWEEN 1.0 PRECEDING AND 1.0 FOLLOWING) AS rf_asc, \
                    SUM(val_i64) OVER (PARTITION BY part_k ORDER BY ord_flt DESC NULLS LAST RANGE BETWEEN 0.5 PRECEDING AND 2.0 FOLLOWING) AS rf_desc \
             FROM w ORDER BY id",
            true,
        ),
        (
            "range_date_interval_days_and_months",
            "SELECT id, \
                    COUNT(*) OVER (PARTITION BY part_k ORDER BY ord_date ASC NULLS FIRST RANGE BETWEEN INTERVAL '7 days' PRECEDING AND INTERVAL '3 days' FOLLOWING) AS r_days, \
                    SUM(val_i64) OVER (PARTITION BY part_k ORDER BY ord_date DESC NULLS LAST RANGE BETWEEN INTERVAL '1 month' PRECEDING AND CURRENT ROW) AS r_mon \
             FROM w ORDER BY id",
            true,
        ),
        (
            "range_timestamp_interval_hours_and_months",
            "SELECT id, \
                    SUM(val_i64) OVER (PARTITION BY part_k ORDER BY ord_ts ASC NULLS LAST RANGE BETWEEN INTERVAL '6 hours' PRECEDING AND INTERVAL '12 hours' FOLLOWING) AS r_hrs, \
                    COUNT(val_i64) OVER (PARTITION BY part_k ORDER BY ord_ts DESC NULLS FIRST RANGE BETWEEN INTERVAL '1 month' PRECEDING AND INTERVAL '1 day' FOLLOWING) AS r_tmon \
             FROM w ORDER BY id",
            true,
        ),
        (
            "ignore_nulls_lag_lead_offset_0_1_2_with_defaults",
            "SELECT id, \
                    LAG(val_i64, 0, -99) IGNORE NULLS OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC) AS lag0, \
                    LAG(val_i64, 1, -11) IGNORE NULLS OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC) AS lag1, \
                    LAG(val_i64, 2, -22) IGNORE NULLS OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC) AS lag2, \
                    LEAD(val_str, 1, 'none') IGNORE NULLS OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC) AS lead1, \
                    LEAD(val_str, 3, 'end') RESPECT NULLS OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC) AS lead3 \
             FROM w ORDER BY id",
            true,
        ),
        (
            "ignore_nulls_first_last_nth_value_over_bounded_rows_and_range",
            "SELECT id, \
                    FIRST_VALUE(val_i64) IGNORE NULLS OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC ROWS BETWEEN 3 PRECEDING AND 1 FOLLOWING) AS fv_r, \
                    LAST_VALUE(val_str) IGNORE NULLS OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC ROWS BETWEEN 2 PRECEDING AND 3 FOLLOWING) AS lv_r, \
                    NTH_VALUE(val_i64, 2) IGNORE NULLS OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS nv2, \
                    FIRST_VALUE(val_i64) IGNORE NULLS OVER (PARTITION BY part_k ORDER BY id ASC NULLS LAST RANGE BETWEEN 10 PRECEDING AND 10 FOLLOWING) AS fv_rng, \
                    LAST_VALUE(val_i64) RESPECT NULLS OVER (PARTITION BY part_k ORDER BY id ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS lv_rng \
             FROM w ORDER BY id",
            true,
        ),
        (
            "window_aggregate_filter_where_clause",
            "SELECT id, \
                    SUM(val_i64) FILTER (WHERE flag) OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC ROWS BETWEEN 3 PRECEDING AND 1 FOLLOWING) AS sf, \
                    COUNT(*) FILTER (WHERE flag IS DISTINCT FROM TRUE) OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS LAST RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS cf \
             FROM w ORDER BY id",
            true,
        ),
        (
            "distribution_and_ntile_with_ties_and_nulls",
            "SELECT id, \
                    ROW_NUMBER() OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC) AS rn, \
                    RANK() OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST) AS rnk, \
                    DENSE_RANK() OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST) AS drnk, \
                    NTILE(4) OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC) AS nt4, \
                    NTILE(1) OVER (PARTITION BY part_k ORDER BY ord_i64 DESC NULLS LAST, id DESC) AS nt1, \
                    ROUND(PERCENT_RANK() OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST), 6) AS pr, \
                    ROUND(CUME_DIST() OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST), 6) AS cd \
             FROM w ORDER BY id",
            true,
        ),
        (
            "conflicting_multi_over_specs_in_single_select",
            "SELECT id, \
                    SUM(val_i64) OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS w1, \
                    COUNT(val_str) OVER (PARTITION BY part_str ORDER BY ord_dec DESC NULLS LAST RANGE BETWEEN 1.0000 PRECEDING AND 1.0000 FOLLOWING) AS w2, \
                    FIRST_VALUE(val_str) IGNORE NULLS OVER (ORDER BY ord_ts ASC NULLS LAST, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS w3, \
                    LAG(val_i64, 1) IGNORE NULLS OVER (PARTITION BY part_k, part_str ORDER BY id DESC) AS w4 \
             FROM w ORDER BY id",
            true,
        ),
        (
            "unpartitioned_global_window_with_null_order_keys",
            "SELECT id, \
                    SUM(val_i64) OVER (ORDER BY ord_i64 ASC NULLS FIRST, id ASC ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS s1, \
                    DENSE_RANK() OVER (ORDER BY ord_dec DESC NULLS LAST) AS dr1, \
                    NTH_VALUE(val_str, 3) IGNORE NULLS OVER (ORDER BY ord_i64 ASC NULLS LAST, id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS nv3 \
             FROM w ORDER BY id",
            true,
        ),
        (
            "empty_input_window_all_kinds",
            "SELECT id, \
                    ROW_NUMBER() OVER (PARTITION BY part_k ORDER BY id) AS rn, \
                    SUM(val_i64) OVER (PARTITION BY part_k ORDER BY ord_i64 RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS s, \
                    FIRST_VALUE(val_str) IGNORE NULLS OVER (PARTITION BY part_k ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS fv \
             FROM w WHERE FALSE ORDER BY id",
            true,
        ),
        (
            "named_window_clause_shared_and_extended",
            "SELECT id, \
                    SUM(val_i64) OVER win_base AS s_base, \
                    LAST_VALUE(val_i64) IGNORE NULLS OVER (win_base ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS lv_ext \
             FROM w \
             WINDOW win_base AS (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC) \
             ORDER BY id",
            true,
        ),
    ];

    for (label, sql, ordered) in snipers {
        verify_against_oracle_and_matrix(&host, &tables, label, sql, ordered, true, true);
    }

    // 3. 32 randomized window-frame differential seeds against eval_oracle + Unopt + 4-driver +
    //    FastPath::ALL-off.
    let mut rng = SplitMixRng::new(BASE_SEED ^ 0x5714_0001);
    let part_choices = ["", "PARTITION BY part_k ", "PARTITION BY part_str "];
    let dir_choices = [
        "ASC NULLS FIRST",
        "ASC NULLS LAST",
        "DESC NULLS FIRST",
        "DESC NULLS LAST",
    ];
    let rows_frames = [
        "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
        "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
        "ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING",
        "ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING",
        "ROWS BETWEEN 1 FOLLOWING AND 3 FOLLOWING",
        "ROWS BETWEEN 0 PRECEDING AND 0 FOLLOWING",
    ];
    let range_frames = [
        "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
        "RANGE BETWEEN 2 PRECEDING AND 3 FOLLOWING",
        "RANGE BETWEEN 0 PRECEDING AND 2 FOLLOWING",
        "RANGE BETWEEN 3 PRECEDING AND 0 FOLLOWING",
        "RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
    ];

    for seed_idx in 0..32usize {
        let part = part_choices[rng.next_u64() as usize % part_choices.len()];
        let dir = dir_choices[rng.next_u64() as usize % dir_choices.len()];
        let use_range = rng.next_u64().is_multiple_of(2);
        let ignore = if rng.next_u64().is_multiple_of(2) {
            "IGNORE NULLS"
        } else {
            "RESPECT NULLS"
        };
        let expr_a = if use_range {
            let frame = range_frames[rng.next_u64() as usize % range_frames.len()];
            match rng.next_u64() % 4 {
                0 => format!("SUM(val_i64) OVER ({part}ORDER BY ord_i64 {dir} {frame})"),
                1 => format!("COUNT(val_i64) OVER ({part}ORDER BY ord_i64 {dir} {frame})"),
                2 => format!("MIN(val_str) OVER ({part}ORDER BY ord_i64 {dir} {frame})"),
                _ => {
                    format!("FIRST_VALUE(val_i64) {ignore} OVER ({part}ORDER BY id {dir} {frame})")
                }
            }
        } else {
            let frame = rows_frames[rng.next_u64() as usize % rows_frames.len()];
            match rng.next_u64() % 5 {
                0 => format!("SUM(val_i64) OVER ({part}ORDER BY ord_i64 {dir}, id ASC {frame})"),
                1 => format!(
                    "FIRST_VALUE(val_i64) {ignore} OVER ({part}ORDER BY ord_i64 {dir}, id ASC {frame})"
                ),
                2 => format!(
                    "LAST_VALUE(val_str) {ignore} OVER ({part}ORDER BY ord_i64 {dir}, id ASC {frame})"
                ),
                3 => format!(
                    "NTH_VALUE(val_i64, 2) {ignore} OVER ({part}ORDER BY ord_i64 {dir}, id ASC {frame})"
                ),
                _ => format!(
                    "LAG(val_i64, {}, -7) {ignore} OVER ({part}ORDER BY ord_i64 {dir}, id ASC)",
                    rng.next_u64() % 3
                ),
            }
        };
        let sql = format!("SELECT id, {expr_a} AS w_a FROM w ORDER BY id");
        let label = format!("rand_window_{seed_idx:02}");
        verify_against_oracle_and_matrix(&host, &tables, &label, &sql, true, true, true);
    }
}

#[test]
fn window_qualify_rank_prefilter_and_cast_key_sniper() {
    let dir = TestDir::new("window-qualify-cast-sniper");
    let big_path = dir.path().join("wide_cast_big.goose");
    let small_path = dir.path().join("wide_cast_small.goose");

    // Schema deliberately places wide retained output columns BEFORE `part_k` and `str_num` so
    // bounded-rank prefilter column indices shift between input, filter, and narrow/wide output.
    let write_cast_table = |path: &Path, rows: usize| {
        let mut rng = SplitMixRng::new(BASE_SEED ^ 0xCA57_0431 ^ (rows as u64));
        let schema = Schema::new(vec![
            Field::new("wide_front_a", DataType::Utf8, false),
            Field::new("wide_front_b", DataType::Utf8, true),
            Field::new("id", DataType::Int64, false),
            Field::new("valid_row", DataType::Boolean, false),
            Field::new("part_k", DataType::Int64, true),
            Field::new("str_num", DataType::Utf8, true),
        ]);
        let mut wa = Vec::with_capacity(rows);
        let mut wb = Vec::with_capacity(rows);
        let mut id_v = Vec::with_capacity(rows);
        let mut vr_v = Vec::with_capacity(rows);
        let mut pk_v = Vec::with_capacity(rows);
        let mut sn_v = Vec::with_capacity(rows);

        for i in 0..rows {
            let r = rng.next_u64();
            wa.push(ScalarValue::Utf8(format!(
                "leading_retained_wide_col_alpha_{i:06}_{:04x}",
                r as u16
            )));
            if r.is_multiple_of(11) {
                wb.push(ScalarValue::Null(DataType::Utf8));
            } else {
                wb.push(ScalarValue::Utf8(format!(
                    "leading_retained_wide_col_beta_{:06}",
                    i % 199
                )));
            }
            id_v.push(ScalarValue::Int64((i as i64) + 1));

            let part = if i % 29 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((i % 23) as i64)
            };
            pk_v.push(part);

            // Inject an invalid integer string in every 128-row slice excluded by WHERE valid_row.
            if i % 128 == 17 {
                vr_v.push(ScalarValue::Boolean(false));
                sn_v.push(ScalarValue::Utf8("not_an_integer_sentinel".into()));
            } else {
                vr_v.push(ScalarValue::Boolean(true));
                // Guarantee every partition sees both "2" and "10" plus ties & negative ints so
                // lexicographic vs CAST(... AS BIGINT) order diverges immediately if evaluated
                // incorrectly.
                let token = match i % 7 {
                    0 => "2".to_owned(),
                    1 => "10".to_owned(),
                    2 => "100".to_owned(),
                    3 => "1".to_owned(),
                    4 => "-5".to_owned(),
                    5 => ((r % 25) as i64).to_string(),
                    _ => {
                        sn_v.push(ScalarValue::Null(DataType::Utf8));
                        continue;
                    }
                };
                sn_v.push(ScalarValue::Utf8(token));
            }
        }

        let batch = RowVector::new_with_rows(
            Arc::new(schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Utf8, &wa).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &wb).unwrap(),
                Vector::from_scalars(&DataType::Int64, &id_v).unwrap(),
                Vector::from_scalars(&DataType::Boolean, &vr_v).unwrap(),
                Vector::from_scalars(&DataType::Int64, &pk_v).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &sn_v).unwrap(),
            ],
            rows,
        )
        .unwrap();
        let opts = GooseWriteOptions {
            page_rows: Some(512),
            stripe_rows: Some(1_024),
            ..Default::default()
        };
        write_goose_file(path, &schema, &[batch], opts, &[], SinkWriteMode::Overwrite).unwrap();
    };

    write_cast_table(&big_path, 9_216);
    write_cast_table(&small_path, 280);

    let host = GlobalContext::builder_from_host().build();
    let queries: [(&str, &str); 6] = [
        (
            "qualify_row_number_wide_projection_cast_asc",
            "SELECT wide_front_a, wide_front_b, id, part_k, str_num \
             FROM t \
             WHERE valid_row \
             QUALIFY ROW_NUMBER() OVER (PARTITION BY part_k ORDER BY CAST(str_num AS BIGINT) ASC NULLS LAST, id ASC) <= 3 \
             ORDER BY part_k NULLS LAST, id",
        ),
        (
            "qualify_row_number_narrow_projection_cast_asc",
            "SELECT wide_front_a, id \
             FROM t \
             WHERE valid_row \
             QUALIFY ROW_NUMBER() OVER (PARTITION BY part_k ORDER BY CAST(str_num AS BIGINT) ASC NULLS FIRST, id ASC) <= 3 \
             ORDER BY id",
        ),
        (
            "qualify_rank_narrow_projection_cast_desc",
            "SELECT wide_front_a, id \
             FROM t \
             WHERE valid_row \
             QUALIFY RANK() OVER (PARTITION BY part_k ORDER BY CAST(str_num AS BIGINT) DESC NULLS LAST, id ASC) <= 3 \
             ORDER BY id",
        ),
        (
            "qualify_dense_rank_wide_projection_cast_asc",
            "SELECT wide_front_a, wide_front_b, id, part_k, str_num \
             FROM t \
             WHERE valid_row \
             QUALIFY DENSE_RANK() OVER (PARTITION BY part_k ORDER BY CAST(str_num AS BIGINT) ASC NULLS LAST) <= 3 \
             ORDER BY part_k NULLS LAST, id",
        ),
        (
            "subquery_where_rn_le_3_computed_expr_key",
            "SELECT wide_front_a, id, rn \
             FROM ( \
               SELECT wide_front_a, id, \
                      ROW_NUMBER() OVER (PARTITION BY part_k ORDER BY CAST(str_num AS BIGINT) * 2 + 1 ASC NULLS LAST, id ASC) AS rn \
               FROM t \
               WHERE valid_row \
             ) s \
             WHERE rn <= 3 \
             ORDER BY id",
        ),
        (
            "qualify_row_number_on_where_predicate_and_null_cast_guard",
            "SELECT wide_front_a, id, part_k \
             FROM t \
             WHERE valid_row AND str_num IS NOT NULL \
             QUALIFY ROW_NUMBER() OVER (PARTITION BY part_k ORDER BY CAST(str_num AS BIGINT) ASC, id ASC) <= 3 \
             ORDER BY part_k NULLS LAST, id",
        ),
    ];

    // 1. Small table: exact eval_oracle + Unopt + Opt + FastPath::ALL-off verification.
    let small_tables = [("t", small_path.as_path())];
    for (label, sql) in queries {
        verify_against_oracle_and_matrix(
            &host,
            &small_tables,
            &format!("small_{label}"),
            sql,
            true,
            true,
            true,
        );
    }

    // 2. Large >= 8,192-row multi-batch table: verify Unopt == Opt (1/4/8 drivers) ==
    //    WindowRankCutoff disabled == FastPath::ALL disabled == tight memory spill.
    let big_tables = [("t", big_path.as_path())];
    let rank_off = FastPathSet::default().with(FastPath::WindowRankCutoff);
    let all_off = all_fast_paths();
    let mut big_spilled = 0usize;

    for (label, sql) in queries {
        let reference = verify_against_oracle_and_matrix(
            &host,
            &big_tables,
            &format!("big_{label}"),
            sql,
            true,
            false,
            true,
        );
        assert!(
            !reference.is_empty(),
            "big_{label} unexpectedly returned 0 rows"
        );

        for spec in [
            RunSpec {
                drivers: 4,
                budget: PoolBudget::Unbounded,
                disabled: rank_off,
            },
            RunSpec {
                drivers: 8,
                budget: PoolBudget::Unbounded,
                disabled: FastPathSet::default(),
            },
            RunSpec {
                drivers: 4,
                budget: PoolBudget::Bytes(2 * 1024 * 1024),
                disabled: FastPathSet::default(),
            },
            RunSpec {
                drivers: 4,
                budget: PoolBudget::Bytes(768 * 1024),
                disabled: rank_off,
            },
            RunSpec {
                drivers: 8,
                budget: PoolBudget::Bytes(768 * 1024),
                disabled: all_off,
            },
            RunSpec {
                drivers: 4,
                budget: PoolBudget::Bytes(64 * 1024),
                disabled: FastPathSet::default(),
            },
        ] {
            let out = execute_sql_checked(&host, &big_tables, sql, spec)
                .unwrap_or_else(|e| panic!("[big_{label}] failed: {e}\nSQL:\n{sql}"));
            if out.spilled_bytes > 0 {
                big_spilled += 1;
            }
            if out.oom_clean {
                continue;
            }
            compare_rows(
                &reference,
                out.rows.as_ref().expect("rows present"),
                &ResultPolicy::ordered(),
            )
            .unwrap_or_else(|e| {
                panic!(
                    "[big_{label}] mismatch (drivers={}, budget={}, disabled={}):\n{e}\nSQL:\n{sql}",
                    spec.drivers,
                    spec.budget.label(),
                    spec.disabled
                )
            });
        }
    }
    eprintln!("window_qualify_rank_prefilter_and_cast_key_sniper passed (spilled={big_spilled})");
}

#[test]
fn asof_join_oracle_and_multi_driver_spill_fuzz() {
    let dir = TestDir::new("asof-join-spill-fuzz");
    let probe_small = dir.path().join("asof_probe_small.goose");
    let build_small = dir.path().join("asof_build_small.goose");
    let probe_big = dir.path().join("asof_probe_big.goose");
    let build_big = dir.path().join("asof_build_big.goose");

    let write_asof_table = |path: &Path, rows: usize, seed: u64, is_build: bool| {
        let mut rng = SplitMixRng::new(seed);
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k1", DataType::Int64, true),
            Field::new("k2", DataType::Utf8, true),
            Field::new("ts_i64", DataType::Int64, true),
            Field::new("ts_flt", DataType::Float64, true),
            Field::new("ts_dec", DataType::Decimal(12, 2), true),
            Field::new("ts_micros", DataType::TimestampMicros, true),
            Field::new("payload", DataType::Utf8, false),
        ]);
        let tags = ["sym_a", "sym_b", "sym_c", "sym_d"];
        let edge_f: [f64; 7] = [-10.0, -0.0, 0.0, 2.5, 5.0, f64::NAN, f64::INFINITY];
        let base_ts: i64 = 1_710_000_000_000_000;

        let mut id_v = Vec::with_capacity(rows);
        let mut k1_v = Vec::with_capacity(rows);
        let mut k2_v = Vec::with_capacity(rows);
        let mut ti_v = Vec::with_capacity(rows);
        let mut tf_v = Vec::with_capacity(rows);
        let mut td_v = Vec::with_capacity(rows);
        let mut tm_v = Vec::with_capacity(rows);
        let mut py_v = Vec::with_capacity(rows);

        for i in 0..rows {
            let r1 = rng.next_u64();
            let r2 = rng.next_u64();
            let id_base = if is_build { 100_000 } else { 1 };
            id_v.push(ScalarValue::Int64(id_base + (i as i64)));
            if r1.is_multiple_of(13) {
                k1_v.push(ScalarValue::Null(DataType::Int64));
            } else {
                k1_v.push(ScalarValue::Int64((r1 % 15) as i64));
            }
            if (r1 >> 4).is_multiple_of(11) {
                k2_v.push(ScalarValue::Null(DataType::Utf8));
            } else {
                k2_v.push(ScalarValue::Utf8(
                    tags[((r1 >> 8) as usize) % tags.len()].into(),
                ));
            }
            if (r1 >> 12).is_multiple_of(12) {
                ti_v.push(ScalarValue::Null(DataType::Int64));
            } else {
                // Keep distinct-enough integer timestamps on build to keep oracle tie-breaking
                // unambiguous when comparing non-unique vs unique timestamps.
                let ts = if is_build {
                    ((i as i64) * 3) % 500
                } else {
                    ((r1 >> 16) % 520) as i64
                };
                ti_v.push(ScalarValue::Int64(ts));
            }
            if r2.is_multiple_of(11) {
                tf_v.push(ScalarValue::Null(DataType::Float64));
            } else if r2 % 11 < 3 {
                tf_v.push(ScalarValue::Float64(
                    edge_f[((r2 >> 4) as usize) % edge_f.len()],
                ));
            } else {
                tf_v.push(ScalarValue::Float64((((r2 >> 8) % 200) as f64) * 0.5));
            }
            if (r2 >> 16).is_multiple_of(12) {
                td_v.push(ScalarValue::Null(DataType::Decimal(12, 2)));
            } else {
                td_v.push(ScalarValue::Decimal128(
                    (((r2 >> 20) % 400) as i128) * 25,
                    12,
                    2,
                ));
            }
            if (r2 >> 28).is_multiple_of(12) {
                tm_v.push(ScalarValue::Null(DataType::TimestampMicros));
            } else {
                let off = ((r2 >> 32) % 300) as i64;
                tm_v.push(ScalarValue::TimestampMicros(base_ts + off * 1_000_000));
            }
            py_v.push(ScalarValue::Utf8(format!(
                "asof_row_payload_padding_{i:06}_{:04x}",
                r2 as u16
            )));
        }
        let batch = RowVector::new_with_rows(
            Arc::new(schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &id_v).unwrap(),
                Vector::from_scalars(&DataType::Int64, &k1_v).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &k2_v).unwrap(),
                Vector::from_scalars(&DataType::Int64, &ti_v).unwrap(),
                Vector::from_scalars(&DataType::Float64, &tf_v).unwrap(),
                Vector::from_scalars(&DataType::Decimal(12, 2), &td_v).unwrap(),
                Vector::from_scalars(&DataType::TimestampMicros, &tm_v).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &py_v).unwrap(),
            ],
            rows,
        )
        .unwrap();
        let opts = GooseWriteOptions {
            page_rows: Some(256),
            stripe_rows: Some(512),
            ..Default::default()
        };
        write_goose_file(path, &schema, &[batch], opts, &[], SinkWriteMode::Overwrite).unwrap();
    };

    write_asof_table(&probe_small, 110, BASE_SEED ^ 0xA50F_0001, false);
    write_asof_table(&build_small, 90, BASE_SEED ^ 0xA50F_0002, true);
    write_asof_table(&probe_big, 5_000, BASE_SEED ^ 0xA50F_0003, false);
    write_asof_table(&build_big, 3_500, BASE_SEED ^ 0xA50F_0004, true);

    let host = GlobalContext::builder_from_host().build();
    let small_tables = [("p", probe_small.as_path()), ("b", build_small.as_path())];

    // 1. Exhaustive oracle parity across join kinds x 4 ops x key arities + NaN/decimal/timestamp.
    //    Project matched timestamp (`b.ts_*`) rather than arbitrary tied `b.id` so tie-breaking
    //    across parallel drivers is strictly deterministic.
    for kind in ["ASOF JOIN", "LEFT ASOF JOIN"] {
        for op in [">=", ">", "<=", "<"] {
            for (klabel, keys) in [
                ("nokey", ""),
                ("k1", "p.k1 = b.k1 AND "),
                ("k1_k2", "p.k1 = b.k1 AND p.k2 = b.k2 AND "),
            ] {
                let sql = format!(
                    "SELECT p.id, b.ts_i64 FROM p {kind} b ON {keys}p.ts_i64 {op} b.ts_i64 ORDER BY p.id"
                );
                verify_against_oracle_and_matrix(
                    &host,
                    &small_tables,
                    &format!("asof_i64_{kind}_{op}_{klabel}"),
                    &sql,
                    true,
                    true,
                    true,
                );
            }
        }
    }

    for (label, sql) in [
        (
            "asof_float_nan_neg_zero_left",
            "SELECT p.id, b.ts_flt FROM p LEFT ASOF JOIN b ON p.k1 = b.k1 AND p.ts_flt >= b.ts_flt ORDER BY p.id",
        ),
        (
            "asof_decimal_inner_lt",
            "SELECT p.id, b.ts_dec FROM p ASOF JOIN b ON p.k1 = b.k1 AND p.ts_dec < b.ts_dec ORDER BY p.id",
        ),
        (
            "asof_timestamp_left_chained_group_qualify",
            "SELECT p.k1, p.k2, COUNT(*) AS cnt, MAX(b.ts_micros) AS max_ts \
             FROM p LEFT ASOF JOIN b ON p.k1 = b.k1 AND p.k2 = b.k2 AND p.ts_micros >= b.ts_micros \
             GROUP BY p.k1, p.k2 \
             QUALIFY ROW_NUMBER() OVER (PARTITION BY p.k1 ORDER BY COUNT(*) DESC, p.k2 ASC NULLS LAST) <= 2 \
             ORDER BY p.k1 NULLS LAST, p.k2 NULLS LAST",
        ),
    ] {
        verify_against_oracle_and_matrix(&host, &small_tables, label, sql, true, true, true);
    }

    // 2. Larger ASOF JOIN under multi-driver tight memory pools & FastPath::ALL disabled.
    let big_tables = [("p", probe_big.as_path()), ("b", build_big.as_path())];
    let all_off = all_fast_paths();
    let big_queries = [
        "SELECT p.k1, COUNT(*) AS cnt, SUM(b.ts_i64) AS sum_ts \
         FROM p LEFT ASOF JOIN b ON p.k1 = b.k1 AND p.k2 = b.k2 AND p.ts_i64 >= b.ts_i64 \
         GROUP BY p.k1 ORDER BY p.k1 NULLS LAST",
        "SELECT p.k2, COUNT(*) AS cnt, MIN(b.ts_dec) AS mn_dec, MAX(b.ts_dec) AS mx_dec \
         FROM p ASOF JOIN b ON p.k1 = b.k1 AND p.ts_dec <= b.ts_dec \
         GROUP BY p.k2 ORDER BY p.k2 NULLS LAST",
    ];
    for (idx, sql) in big_queries.iter().enumerate() {
        let reference = verify_against_oracle_and_matrix(
            &host,
            &big_tables,
            &format!("asof_big_{idx}"),
            sql,
            true,
            false,
            true,
        );
        for spec in [
            RunSpec {
                drivers: 4,
                budget: PoolBudget::Bytes(1024 * 1024),
                disabled: FastPathSet::default(),
            },
            RunSpec {
                drivers: 8,
                budget: PoolBudget::Bytes(512 * 1024),
                disabled: all_off,
            },
            RunSpec {
                drivers: 4,
                budget: PoolBudget::Bytes(64 * 1024),
                disabled: FastPathSet::default(),
            },
        ] {
            let out = execute_sql_checked(&host, &big_tables, sql, spec)
                .unwrap_or_else(|e| panic!("asof_big_{idx} failed: {e}"));
            if out.oom_clean {
                continue;
            }
            compare_rows(
                &reference,
                out.rows.as_ref().expect("rows present"),
                &ResultPolicy::ordered(),
            )
            .unwrap_or_else(|e| panic!("asof_big_{idx} parity mismatch: {e}"));
        }
    }
}

#[test]
fn distinct_on_and_qualify_chained_oracle_spill_fuzz() {
    let dir = TestDir::new("distinct-on-qualify-fuzz");
    let small_path = dir.path().join("doq_small.goose");
    let big_path = dir.path().join("doq_big.goose");
    write_window_fixture(&small_path, 180, BASE_SEED ^ 0xD001);
    write_window_fixture(&big_path, 6_000, BASE_SEED ^ 0xD002);

    let host = GlobalContext::builder_from_host().build();
    let small_tables = [("w", small_path.as_path())];
    let queries: [(&str, &str, bool); 8] = [
        (
            "distinct_on_single_key_nulls_first",
            "SELECT DISTINCT ON (part_k) part_k, id, ord_i64, val_str \
             FROM w \
             ORDER BY part_k ASC NULLS FIRST, ord_i64 DESC NULLS LAST, id ASC",
            true,
        ),
        (
            "distinct_on_two_keys_with_limit_offset",
            "SELECT DISTINCT ON (part_k, part_str) part_k, part_str, id, ord_dec, val_i64 \
             FROM w \
             ORDER BY part_k DESC NULLS LAST, part_str ASC NULLS FIRST, ord_dec DESC NULLS LAST, id ASC \
             LIMIT 10 OFFSET 3",
            true,
        ),
        (
            "distinct_on_fed_into_agg_and_qualify",
            "WITH top_per_pair AS ( \
               SELECT DISTINCT ON (part_k, ord_i64) part_k, part_str, ord_i64, val_i64, id \
               FROM w \
               ORDER BY part_k ASC NULLS LAST, ord_i64 ASC NULLS LAST, id ASC \
             ) \
             SELECT part_k, part_str, COUNT(*) AS cnt, SUM(val_i64) AS sv \
             FROM top_per_pair \
             GROUP BY part_k, part_str \
             QUALIFY ROW_NUMBER() OVER (PARTITION BY part_k ORDER BY COUNT(*) DESC, part_str ASC NULLS LAST) <= 2 \
             ORDER BY part_k NULLS LAST, part_str NULLS LAST",
            true,
        ),
        (
            "qualify_compound_not_and_or_with_multiple_windows",
            "SELECT id, part_k, val_i64, \
                    ROW_NUMBER() OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC) AS rn, \
                    DENSE_RANK() OVER (PARTITION BY part_str ORDER BY ord_dec DESC NULLS LAST) AS dr \
             FROM w \
             QUALIFY NOT (rn > 2) OR (dr = 1 AND val_i64 IS NOT NULL) \
             ORDER BY id",
            true,
        ),
        (
            "qualify_with_filter_having_and_limit_offset",
            "SELECT part_k, part_str, COUNT(*) AS cnt, SUM(val_i64) AS sv \
             FROM w \
             WHERE flag IS DISTINCT FROM FALSE \
             GROUP BY part_k, part_str \
             HAVING COUNT(*) >= 2 \
             QUALIFY RANK() OVER (PARTITION BY part_k ORDER BY SUM(val_i64) DESC NULLS LAST, part_str ASC NULLS LAST) <= 2 \
             ORDER BY part_k NULLS LAST, cnt DESC, part_str NULLS LAST \
             LIMIT 8 OFFSET 1",
            true,
        ),
        (
            "qualify_with_ignore_nulls_lag_predicate",
            "SELECT id, part_k, val_i64 \
             FROM w \
             QUALIFY val_i64 IS NOT NULL \
                 AND COALESCE(LAG(val_i64, 1) IGNORE NULLS OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST, id ASC), -999) < val_i64 \
             ORDER BY id",
            true,
        ),
        (
            "distinct_on_self_join_parity",
            "WITH d1 AS ( \
               SELECT DISTINCT ON (part_k) part_k, id, val_i64 \
               FROM w ORDER BY part_k ASC NULLS FIRST, val_i64 DESC NULLS LAST, id ASC \
             ), d2 AS ( \
               SELECT DISTINCT ON (part_k) part_k, id, val_i64 \
               FROM w ORDER BY part_k ASC NULLS FIRST, val_i64 ASC NULLS LAST, id ASC \
             ) \
             SELECT d1.part_k, d1.id AS hi_id, d2.id AS lo_id, d1.val_i64 AS hi_v, d2.val_i64 AS lo_v \
             FROM d1 LEFT JOIN d2 ON d1.part_k = d2.part_k \
             ORDER BY d1.part_k NULLS FIRST",
            true,
        ),
        (
            "qualify_empty_result_from_impossible_rank",
            "SELECT id, part_k FROM w \
             QUALIFY ROW_NUMBER() OVER (PARTITION BY part_k ORDER BY id) <= 0 \
             ORDER BY id",
            true,
        ),
    ];

    for (label, sql, ordered) in queries {
        verify_against_oracle_and_matrix(&host, &small_tables, label, sql, ordered, true, true);
    }

    let big_tables = [("w", big_path.as_path())];
    let all_off = all_fast_paths();
    for (label, sql, ordered) in &queries[..4] {
        let reference = verify_against_oracle_and_matrix(
            &host,
            &big_tables,
            &format!("big_{label}"),
            sql,
            *ordered,
            false,
            true,
        );
        for spec in [
            RunSpec {
                drivers: 4,
                budget: PoolBudget::Bytes(1024 * 1024),
                disabled: FastPathSet::default(),
            },
            RunSpec {
                drivers: 8,
                budget: PoolBudget::Bytes(512 * 1024),
                disabled: all_off,
            },
            RunSpec {
                drivers: 4,
                budget: PoolBudget::Bytes(48 * 1024),
                disabled: FastPathSet::default(),
            },
        ] {
            let out = execute_sql_checked(&host, &big_tables, sql, spec)
                .unwrap_or_else(|e| panic!("[big_{label}] failed: {e}"));
            if out.oom_clean {
                continue;
            }
            let policy = if *ordered {
                ResultPolicy::ordered()
            } else {
                ResultPolicy::unordered()
            };
            compare_rows(
                &reference,
                out.rows.as_ref().expect("rows present"),
                &policy,
            )
            .unwrap_or_else(|e| panic!("[big_{label}] mismatch: {e}"));
        }
    }
}

#[test]
fn with_recursive_multi_cte_termination_and_spill_fuzz() {
    let dir = TestDir::new("with-recursive-spill-fuzz");
    let edges_path = dir.path().join("graph_edges.goose");
    let nodes_path = dir.path().join("graph_nodes.goose");

    // Directed graph with cycles (for UNION termination), diamonds, and wide node labels.
    {
        let edge_schema = Schema::new(vec![
            Field::new("src", DataType::Int64, false),
            Field::new("dst", DataType::Int64, false),
            Field::new("weight", DataType::Int64, false),
        ]);
        let mut src_v = Vec::new();
        let mut dst_v = Vec::new();
        let mut wt_v = Vec::new();
        for n in 0..48i64 {
            // Forward ring + chords + cycle back-edges.
            for (d, w) in [((n + 1) % 48, 1), ((n + 5) % 48, 3), ((n + 13) % 48, 7)] {
                src_v.push(ScalarValue::Int64(n));
                dst_v.push(ScalarValue::Int64(d));
                wt_v.push(ScalarValue::Int64(w));
            }
        }
        let n_edges = src_v.len();
        let batch = RowVector::new_with_rows(
            Arc::new(edge_schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &src_v).unwrap(),
                Vector::from_scalars(&DataType::Int64, &dst_v).unwrap(),
                Vector::from_scalars(&DataType::Int64, &wt_v).unwrap(),
            ],
            n_edges,
        )
        .unwrap();
        write_goose_file(
            &edges_path,
            &edge_schema,
            &[batch],
            GooseWriteOptions::default(),
            &[],
            SinkWriteMode::Overwrite,
        )
        .unwrap();

        let node_schema = Schema::new(vec![
            Field::new("node", DataType::Int64, false),
            Field::new("zone", DataType::Utf8, false),
            Field::new("label", DataType::Utf8, false),
        ]);
        let zones = ["z0", "z1", "z2", "z3"];
        let mut nv = Vec::with_capacity(48);
        let mut zv = Vec::with_capacity(48);
        let mut lv = Vec::with_capacity(48);
        for n in 0..48i64 {
            nv.push(ScalarValue::Int64(n));
            zv.push(ScalarValue::Utf8(zones[(n as usize) % zones.len()].into()));
            lv.push(ScalarValue::Utf8(format!(
                "recursive_graph_node_payload_{n:04}_wide_label"
            )));
        }
        let n_batch = RowVector::new_with_rows(
            Arc::new(node_schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &nv).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &zv).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &lv).unwrap(),
            ],
            48,
        )
        .unwrap();
        write_goose_file(
            &nodes_path,
            &node_schema,
            &[n_batch],
            GooseWriteOptions::default(),
            &[],
            SinkWriteMode::Overwrite,
        )
        .unwrap();
    }

    let host = GlobalContext::builder_from_host().build();
    let tables = [
        ("edges", edges_path.as_path()),
        ("nodes", nodes_path.as_path()),
    ];
    let queries: [(&str, &str, bool); 5] = [
        (
            "recursive_union_cyclic_reachability_terminates",
            "WITH RECURSIVE reach(node) AS ( \
               SELECT CAST(0 AS BIGINT) \
               UNION \
               SELECT e.dst FROM reach r JOIN edges e ON r.node = e.src \
             ) \
             SELECT r.node, n.zone, n.label \
             FROM reach r JOIN nodes n ON r.node = n.node \
             ORDER BY r.node",
            true,
        ),
        (
            "recursive_union_all_varlen_paths_and_qualify",
            "WITH RECURSIVE paths(node, depth, total_w, trace) AS ( \
               SELECT node, CAST(0 AS BIGINT), CAST(0 AS BIGINT), label \
               FROM nodes WHERE node < 6 \
               UNION ALL \
               SELECT e.dst, p.depth + 1, p.total_w + e.weight, p.trace || '->' || CAST(e.dst AS VARCHAR) \
               FROM paths p JOIN edges e ON p.node = e.src \
               WHERE p.depth < 4 \
             ) \
             SELECT node, depth, total_w, trace \
             FROM paths \
             QUALIFY ROW_NUMBER() OVER (PARTITION BY node ORDER BY total_w ASC, depth ASC, trace ASC) <= 3 \
             ORDER BY node, total_w, depth, trace",
            true,
        ),
        (
            "recursive_multi_consumer_diamond_cte",
            "WITH RECURSIVE reach(node, depth) AS ( \
               SELECT node, CAST(0 AS BIGINT) FROM nodes WHERE node IN (0, 12, 24) \
               UNION \
               SELECT e.dst, r.depth + 1 \
               FROM reach r JOIN edges e ON r.node = e.src \
               WHERE r.depth < 3 \
             ), \
             min_depth AS ( \
               SELECT DISTINCT ON (node) node, depth \
               FROM reach \
               ORDER BY node ASC, depth ASC \
             ), \
             zone_summary AS ( \
               SELECT n.zone, COUNT(*) AS cnt, SUM(m.depth) AS sum_d \
               FROM min_depth m JOIN nodes n ON m.node = n.node \
               GROUP BY n.zone \
             ) \
             SELECT a.zone, a.cnt, a.sum_d, b.cnt AS peer_cnt \
             FROM zone_summary a \
             LEFT JOIN zone_summary b ON a.sum_d <= b.sum_d AND a.zone <> b.zone \
             ORDER BY a.zone, peer_cnt NULLS LAST",
            true,
        ),
        (
            "non_recursive_diamond_cte_with_window_and_distinct_on",
            "WITH base AS ( \
               SELECT e.src, e.dst, e.weight, n.zone, n.label \
               FROM edges e JOIN nodes n ON e.src = n.node \
             ), \
             ranked AS ( \
               SELECT src, dst, weight, zone, label, \
                      SUM(weight) OVER (PARTITION BY zone ORDER BY src ASC, dst ASC ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS win_w \
               FROM base \
             ), \
             top_src AS ( \
               SELECT DISTINCT ON (zone) zone, src, win_w \
               FROM ranked \
               ORDER BY zone ASC, win_w DESC, src ASC \
             ) \
             SELECT r.zone, COUNT(*) AS edges_in_zone, MAX(t.win_w) AS top_win_w \
             FROM ranked r JOIN top_src t ON r.zone = t.zone \
             GROUP BY r.zone \
             ORDER BY r.zone",
            true,
        ),
        (
            "recursive_empty_anchor_zero_rows",
            "WITH RECURSIVE empty_r(node, depth) AS ( \
               SELECT node, CAST(0 AS BIGINT) FROM nodes WHERE node < 0 \
               UNION ALL \
               SELECT e.dst, r.depth + 1 FROM empty_r r JOIN edges e ON r.node = e.src WHERE r.depth < 5 \
             ) \
             SELECT COUNT(*) AS cnt FROM empty_r",
            true,
        ),
    ];

    let all_off = all_fast_paths();
    for (label, sql, ordered) in queries {
        let reference =
            verify_against_oracle_and_matrix(&host, &tables, label, sql, ordered, false, true);
        for spec in [
            RunSpec {
                drivers: 4,
                budget: PoolBudget::Bytes(1024 * 1024),
                disabled: FastPathSet::default(),
            },
            RunSpec {
                drivers: 8,
                budget: PoolBudget::Bytes(512 * 1024),
                disabled: all_off,
            },
            RunSpec {
                drivers: 4,
                budget: PoolBudget::Bytes(64 * 1024),
                disabled: FastPathSet::default(),
            },
        ] {
            let out = execute_sql_checked(&host, &tables, sql, spec)
                .unwrap_or_else(|e| panic!("[{label}] failed: {e}\nSQL:\n{sql}"));
            if out.oom_clean {
                continue;
            }
            let policy = if ordered {
                ResultPolicy::ordered()
            } else {
                ResultPolicy::unordered()
            };
            compare_rows(
                &reference,
                out.rows.as_ref().expect("rows present"),
                &policy,
            )
            .unwrap_or_else(|e| panic!("[{label}] mismatch: {e}\nSQL:\n{sql}"));
        }
    }

    // Mid-stream cancellation on recursive varlen paths under tight pool: verify zero leak.
    let cancel_sql = queries[1].1;
    let spill_guard = TestDir::new("recursive-cancel");
    let spill_dir = spill_guard.path();
    let session = build_session(
        &host,
        spill_dir,
        &tables,
        RunSpec {
            drivers: 4,
            budget: PoolBudget::Bytes(512 * 1024),
            disabled: all_off,
        },
    );
    let cancel = Arc::new(AtomicBool::new(false));
    let execution = session.query_execution(Arc::clone(&cancel), ScanByteBudget::new(None));
    let pool = execution.query_pool.clone();
    let res = (|| -> Result<(), (ErrorCode, String)> {
        let stmt_ctx = session.statement_context(execution);
        let statement = stmt_ctx
            .query_logical_plan(cancel_sql)
            .map_err(|e| (e.code, format!("{e:?}")))?;
        let mut stream = PlannedQuery {
            ctx: &stmt_ctx,
            plan: (*statement).clone(),
            sink: None,
        }
        .prepare_lazy_stream(|_| ())
        .map_err(|e| (e.code, format!("{e:?}")))?;
        let mut batches = 0usize;
        for b in &mut stream {
            b.map_err(|e| (e.code, format!("{e:?}")))?;
            batches += 1;
            if batches == 1 {
                cancel.store(true, Ordering::Relaxed);
            }
        }
        Ok(())
    })();
    drop(session);
    if let Err((code, msg)) = res {
        assert!(
            matches!(code, ErrorCode::Cancelled | ErrorCode::MemoryLimitExceeded),
            "unexpected recursive cancel error code={code}: {msg}"
        );
    }
    if let Some(ref p) = pool {
        assert_eq!(p.reserved_bytes(), 0, "recursive cancel leaked MemoryPool");
    }
    let io_ctx = IoGlobalContext::of(&host);
    let gov = io_ctx.spill_governor();
    gov.drain_cleanup();
    let gov_leaked: u64 = gov
        .all_device_snapshots()
        .into_iter()
        .map(|s| s.committed_live_bytes + s.reserved_pending_bytes + s.cleanup_pending_bytes)
        .sum();
    assert_eq!(gov_leaked, 0, "recursive cancel leaked SpillGovernor");
    assert_eq!(
        count_regular_files(spill_dir),
        0,
        "recursive cancel leaked spill files"
    );
}

#[test]
fn extreme_range_frames_asof_edge_values_and_recursive_null_nan_union_fuzz() {
    let dir = TestDir::new("extreme-window-asof-recursive-fuzz");
    let win_ext_path = dir.path().join("win_extreme.goose");
    let win_big_path = dir.path().join("win_big_spill.goose");
    let asof_empty_path = dir.path().join("asof_empty.goose");
    let asof_ext_l = dir.path().join("asof_ext_l.goose");
    let asof_ext_r = dir.path().join("asof_ext_r.goose");

    let host = GlobalContext::builder_from_host().build();

    // 1. Extreme RANGE values: opposite 38-digit Decimal(38,10) extremes, f64::MAX / -f64::MAX /
    //    subnormals / NaN / ±Inf / -0.0, leap-year & pre-1970 Date32 / TimestampMicros.
    {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("p", DataType::Int64, true),
            Field::new("dec38", DataType::Decimal(38, 10), true),
            Field::new("flt", DataType::Float64, true),
            Field::new("d", DataType::Date32, true),
            Field::new("ts", DataType::TimestampMicros, true),
            Field::new("v", DataType::Int64, true),
        ]);
        // Opposite 38-digit extremes (+/- 4e36 scaled by 10^10 -> ~4e26 integer part).
        let huge_pos: i128 = 40_000_000_000_000_000_000_000_000_000_000_000_000;
        let huge_neg: i128 = -huge_pos;
        let decs: [Option<i128>; 12] = [
            None,
            Some(huge_neg),
            Some(huge_neg + 10_000_000_000),
            Some(-10_000_000_000),
            Some(0),
            Some(10_000_000_000),
            Some(25_000_000_000),
            Some(huge_pos - 10_000_000_000),
            Some(huge_pos),
            Some(huge_pos),
            Some(0),
            None,
        ];
        let flts: [Option<f64>; 12] = [
            None,
            Some(f64::NEG_INFINITY),
            Some(-f64::MAX),
            Some(-1.0),
            Some(-5e-324),
            Some(-0.0),
            Some(0.0),
            Some(5e-324),
            Some(1.0),
            Some(f64::MAX),
            Some(f64::INFINITY),
            Some(f64::NAN),
        ];
        // Pre-1970 negative dates (-1 = 1969-12-31, -366 = 1968-12-31), leap day 2024-02-29
        // (19782), month ends 2024-01-31 (19753), 2024-03-31 (19813), 2023-02-28 (19416).
        let dates: [Option<i32>; 12] = [
            None,
            Some(-366),
            Some(-31),
            Some(-1),
            Some(0),
            Some(1),
            Some(19_416),
            Some(19_753),
            Some(19_782),
            Some(19_783),
            Some(19_813),
            None,
        ];
        let day_us: i64 = 86_400_000_000;
        let tss: [Option<i64>; 12] =
            dates.map(|opt| opt.map(|d| i64::from(d) * day_us + 43_200_000_000));

        let mut id_v = Vec::new();
        let mut p_v = Vec::new();
        let mut dec_v = Vec::new();
        let mut flt_v = Vec::new();
        let mut d_v = Vec::new();
        let mut ts_v = Vec::new();
        let mut v_v = Vec::new();

        let mut id = 1i64;
        for part in [None, Some(1i64), Some(2i64)] {
            for idx in 0..12 {
                id_v.push(ScalarValue::Int64(id));
                p_v.push(match part {
                    None => ScalarValue::Null(DataType::Int64),
                    Some(x) => ScalarValue::Int64(x),
                });
                dec_v.push(match decs[idx] {
                    None => ScalarValue::Null(DataType::Decimal(38, 10)),
                    Some(x) => ScalarValue::Decimal128(x, 38, 10),
                });
                flt_v.push(match flts[idx] {
                    None => ScalarValue::Null(DataType::Float64),
                    Some(x) => ScalarValue::Float64(x),
                });
                d_v.push(match dates[idx] {
                    None => ScalarValue::Null(DataType::Date32),
                    Some(x) => ScalarValue::Date32(x),
                });
                ts_v.push(match tss[idx] {
                    None => ScalarValue::Null(DataType::TimestampMicros),
                    Some(x) => ScalarValue::TimestampMicros(x),
                });
                v_v.push(if idx % 3 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64(id * 10)
                });
                id += 1;
            }
        }
        let n = id_v.len();
        let batch = RowVector::new_with_rows(
            Arc::new(schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &id_v).unwrap(),
                Vector::from_scalars(&DataType::Int64, &p_v).unwrap(),
                Vector::from_scalars(&DataType::Decimal(38, 10), &dec_v).unwrap(),
                Vector::from_scalars(&DataType::Float64, &flt_v).unwrap(),
                Vector::from_scalars(&DataType::Date32, &d_v).unwrap(),
                Vector::from_scalars(&DataType::TimestampMicros, &ts_v).unwrap(),
                Vector::from_scalars(&DataType::Int64, &v_v).unwrap(),
            ],
            n,
        )
        .unwrap();
        write_goose_file(
            &win_ext_path,
            &schema,
            &[batch],
            GooseWriteOptions::default(),
            &[],
            SinkWriteMode::Overwrite,
        )
        .unwrap();
    }

    let ext_tables = [("we", win_ext_path.as_path())];
    for (label, sql) in [
        (
            "range_dec38_opposite_extremes_asc_desc",
            "SELECT id, \
                    COUNT(*) OVER (PARTITION BY p ORDER BY dec38 ASC NULLS FIRST RANGE BETWEEN 2.0000000000 PRECEDING AND 2.0000000000 FOLLOWING) AS c_asc, \
                    SUM(v) OVER (PARTITION BY p ORDER BY dec38 DESC NULLS LAST RANGE BETWEEN 1.5000000000 PRECEDING AND 1.5000000000 FOLLOWING) AS s_desc \
             FROM we ORDER BY id",
        ),
        (
            "range_flt_max_neg_max_subnormal_nan_inf",
            "SELECT id, \
                    COUNT(*) OVER (PARTITION BY p ORDER BY flt ASC NULLS FIRST RANGE BETWEEN 1.0 PRECEDING AND 1.0 FOLLOWING) AS f_asc, \
                    SUM(v) OVER (PARTITION BY p ORDER BY flt DESC NULLS LAST RANGE BETWEEN 2.0 PRECEDING AND 2.0 FOLLOWING) AS f_desc \
             FROM we ORDER BY id",
        ),
        (
            "range_date_leap_year_and_pre_1970_months",
            "SELECT id, \
                    COUNT(*) OVER (PARTITION BY p ORDER BY d ASC NULLS FIRST RANGE BETWEEN INTERVAL '1 month' PRECEDING AND INTERVAL '1 month' FOLLOWING) AS d_asc, \
                    SUM(v) OVER (PARTITION BY p ORDER BY d DESC NULLS LAST RANGE BETWEEN INTERVAL '31 days' PRECEDING AND INTERVAL '1 month' FOLLOWING) AS d_desc \
             FROM we ORDER BY id",
        ),
        (
            "range_timestamp_leap_year_and_pre_1970_months",
            "SELECT id, \
                    COUNT(*) OVER (PARTITION BY p ORDER BY ts ASC NULLS LAST RANGE BETWEEN INTERVAL '1 month' PRECEDING AND INTERVAL '12 hours' FOLLOWING) AS t_asc, \
                    SUM(v) OVER (PARTITION BY p ORDER BY ts DESC NULLS FIRST RANGE BETWEEN INTERVAL '1 month' PRECEDING AND INTERVAL '1 month' FOLLOWING) AS t_desc \
             FROM we ORDER BY id",
        ),
        (
            "nth_value_out_of_range_and_lag_lead_large_offset",
            "SELECT id, \
                    NTH_VALUE(v, 100) IGNORE NULLS OVER (PARTITION BY p ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS nv_oob, \
                    LAG(v, 100, -555) IGNORE NULLS OVER (PARTITION BY p ORDER BY id) AS lag_oob, \
                    LEAD(v, 100, -666) RESPECT NULLS OVER (PARTITION BY p ORDER BY id) AS lead_oob, \
                    LAG(v, 0, -777) IGNORE NULLS OVER (PARTITION BY p ORDER BY id) AS lag_zero \
             FROM we ORDER BY id",
        ),
        (
            "qualify_distinct_limit_offset_over_rollup",
            "SELECT DISTINCT p, cnt \
             FROM ( \
               SELECT p, COUNT(*) AS cnt \
               FROM we \
               GROUP BY ROLLUP(p) \
             ) r \
             QUALIFY ROW_NUMBER() OVER (ORDER BY cnt DESC, p ASC NULLS LAST) <= 4 \
             ORDER BY cnt DESC, p ASC NULLS LAST \
             LIMIT 3 OFFSET 1",
        ),
    ] {
        verify_against_oracle_and_matrix(&host, &ext_tables, label, sql, true, true, true);
    }

    // 2. Large 10,000-row complex Window (RANGE + IGNORE NULLS + conflicting multi-OVER) under
    //    multi-driver tight memory pools forcing real window spill.
    write_window_fixture(&win_big_path, 10_000, BASE_SEED ^ 0x9999);
    let win_big_tables = [("wb", win_big_path.as_path())];
    let all_off = all_fast_paths();
    let win_spill_queries = [
        "SELECT id, \
                SUM(val_i64) OVER (PARTITION BY part_k ORDER BY ord_i64 ASC NULLS FIRST RANGE BETWEEN 3 PRECEDING AND 2 FOLLOWING) AS r1, \
                FIRST_VALUE(val_str) IGNORE NULLS OVER (PARTITION BY part_str ORDER BY ord_ts DESC NULLS LAST, id DESC ROWS BETWEEN 3 PRECEDING AND 2 FOLLOWING) AS fv2 \
         FROM wb \
         QUALIFY ROW_NUMBER() OVER (PARTITION BY part_k ORDER BY id ASC) <= 50 \
         ORDER BY id",
        "SELECT id, \
                LAG(val_str, 1, 'none') IGNORE NULLS OVER (PARTITION BY part_k, part_str ORDER BY ord_dec ASC NULLS LAST, id ASC) AS lg, \
                COUNT(*) OVER (PARTITION BY part_k ORDER BY ord_date ASC NULLS FIRST RANGE BETWEEN INTERVAL '14 days' PRECEDING AND INTERVAL '7 days' FOLLOWING) AS dc \
         FROM wb \
         WHERE id <= 6000 \
         ORDER BY id",
    ];
    let mut complex_win_spilled = 0usize;
    for (idx, sql) in win_spill_queries.iter().enumerate() {
        let reference = verify_against_oracle_and_matrix(
            &host,
            &win_big_tables,
            &format!("win_big_spill_{idx}"),
            sql,
            true,
            false,
            true,
        );
        for spec in [
            RunSpec {
                drivers: 4,
                budget: PoolBudget::Bytes(1536 * 1024),
                disabled: FastPathSet::default(),
            },
            RunSpec {
                drivers: 4,
                budget: PoolBudget::Bytes(768 * 1024),
                disabled: all_off,
            },
            RunSpec {
                drivers: 8,
                budget: PoolBudget::Bytes(1536 * 1024),
                disabled: all_off,
            },
            RunSpec {
                drivers: 4,
                budget: PoolBudget::Bytes(64 * 1024),
                disabled: FastPathSet::default(),
            },
        ] {
            let out = execute_sql_checked(&host, &win_big_tables, sql, spec)
                .unwrap_or_else(|e| panic!("win_big_spill_{idx} failed: {e}\nSQL:\n{sql}"));
            if out.spilled_bytes > 0 {
                complex_win_spilled += 1;
            }
            if out.oom_clean {
                continue;
            }
            compare_rows(
                &reference,
                out.rows.as_ref().expect("rows present"),
                &ResultPolicy::ordered(),
            )
            .unwrap_or_else(|e| panic!("win_big_spill_{idx} mismatch: {e}"));
        }
    }

    // 3. ASOF JOIN edge cases: empty build/probe, i64::MIN/i64::MAX, chained ASOF -> ASOF.
    {
        let asof_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k", DataType::Utf8, true),
            Field::new("t", DataType::Int64, true),
        ]);
        let empty_batch = RowVector::new_with_rows(
            Arc::new(asof_schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &[]).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &[]).unwrap(),
                Vector::from_scalars(&DataType::Int64, &[]).unwrap(),
            ],
            0,
        )
        .unwrap();
        write_goose_file(
            &asof_empty_path,
            &asof_schema,
            &[empty_batch],
            GooseWriteOptions::default(),
            &[],
            SinkWriteMode::Overwrite,
        )
        .unwrap();

        let make_batch = |rows: &[(i64, Option<&str>, Option<i64>)]| {
            let ids: Vec<_> = rows.iter().map(|r| ScalarValue::Int64(r.0)).collect();
            let ks: Vec<_> = rows
                .iter()
                .map(|r| match r.1 {
                    None => ScalarValue::Null(DataType::Utf8),
                    Some(s) => ScalarValue::Utf8(s.into()),
                })
                .collect();
            let ts: Vec<_> = rows
                .iter()
                .map(|r| match r.2 {
                    None => ScalarValue::Null(DataType::Int64),
                    Some(x) => ScalarValue::Int64(x),
                })
                .collect();
            RowVector::new_with_rows(
                Arc::new(asof_schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &ks).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &ts).unwrap(),
                ],
                rows.len(),
            )
            .unwrap()
        };
        let l_batch = make_batch(&[
            (1, Some("wide_key_alpha_over_16b"), Some(i64::MIN)),
            (2, Some("wide_key_alpha_over_16b"), Some(0)),
            (3, Some("wide_key_alpha_over_16b"), Some(i64::MAX)),
            (4, Some("wide_key_alpha_over_16b"), None),
            (5, None, Some(10)),
            (6, Some("wide_key_beta_over_16b"), Some(5)),
        ]);
        let r_batch = make_batch(&[
            (101, Some("wide_key_alpha_over_16b"), Some(i64::MIN)),
            (102, Some("wide_key_alpha_over_16b"), Some(-1)),
            (103, Some("wide_key_alpha_over_16b"), Some(i64::MAX - 1)),
            (104, Some("wide_key_alpha_over_16b"), None),
            (105, None, Some(5)),
        ]);
        write_goose_file(
            &asof_ext_l,
            &asof_schema,
            &[l_batch],
            GooseWriteOptions::default(),
            &[],
            SinkWriteMode::Overwrite,
        )
        .unwrap();
        write_goose_file(
            &asof_ext_r,
            &asof_schema,
            &[r_batch],
            GooseWriteOptions::default(),
            &[],
            SinkWriteMode::Overwrite,
        )
        .unwrap();
    }
    let asof_ext_tables = [
        ("al", asof_ext_l.as_path()),
        ("ar", asof_ext_r.as_path()),
        ("ae", asof_empty_path.as_path()),
    ];
    for (label, sql) in [
        (
            "asof_empty_build_left_and_inner",
            "SELECT al.id, ae.id FROM al LEFT ASOF JOIN ae ON al.k = ae.k AND al.t >= ae.t ORDER BY al.id",
        ),
        (
            "asof_empty_probe_left",
            "SELECT ae.id, ar.id FROM ae LEFT ASOF JOIN ar ON ae.k = ar.k AND ae.t >= ar.t ORDER BY ae.id",
        ),
        (
            "asof_i64_min_max_left_ge",
            "SELECT al.id, ar.t FROM al LEFT ASOF JOIN ar ON al.k = ar.k AND al.t >= ar.t ORDER BY al.id",
        ),
        (
            "asof_i64_min_max_inner_gt",
            "SELECT al.id, ar.t FROM al ASOF JOIN ar ON al.k = ar.k AND al.t > ar.t ORDER BY al.id",
        ),
        (
            "asof_chained_two_left_asof_joins",
            "SELECT al.id, r1.t AS t1, r2.t AS t2 \
             FROM al \
             LEFT ASOF JOIN ar r1 ON al.k = r1.k AND al.t >= r1.t \
             LEFT ASOF JOIN ar r2 ON al.k = r2.k AND al.t <= r2.t \
             ORDER BY al.id",
        ),
    ] {
        verify_against_oracle_and_matrix(&host, &asof_ext_tables, label, sql, true, true, true);
    }

    // 4. WITH RECURSIVE UNION deduplication on NULL, NaN, and -0.0/+0.0 (must terminate & match
    //    across 1/4/8 drivers and FastPath::ALL disabled!).
    let dummy_tables = [("we", win_ext_path.as_path())];
    let null_rows = verify_against_oracle_and_matrix(
        &host,
        &dummy_tables,
        "recursive_union_null_dedup_terminates",
        "WITH RECURSIVE r(x, y) AS ( \
           SELECT CAST(NULL AS BIGINT), CAST(0 AS BIGINT) \
           UNION \
           SELECT CASE WHEN y < 2 THEN NULL ELSE x END, CASE WHEN y < 2 THEN y + 1 ELSE y END FROM r \
         ) \
         SELECT x, y FROM r ORDER BY y NULLS FIRST",
        true,
        false,
        true,
    );
    assert_eq!(
        null_rows.len(),
        3,
        "recursive UNION over NULL must deduplicate and terminate at 3 rows: {null_rows:?}"
    );

    let nan_rows = verify_against_oracle_and_matrix(
        &host,
        &dummy_tables,
        "recursive_union_nan_and_neg_zero_dedup_terminates",
        "WITH RECURSIVE r(f) AS ( \
           SELECT CAST('NaN' AS DOUBLE) \
           UNION ALL \
           SELECT CAST(-0.0 AS DOUBLE) \
           UNION \
           SELECT CASE WHEN f = 0.0 THEN CAST(0.0 AS DOUBLE) ELSE CAST('NaN' AS DOUBLE) END FROM r \
         ) \
         SELECT COUNT(*) AS cnt FROM r",
        true,
        false,
        true,
    );
    assert_eq!(
        nan_rows,
        vec![vec![ScalarValue::Int64(2)]],
        "recursive UNION over NaN and -0.0/+0.0 must deduplicate to 2 distinct values"
    );

    assert!(
        complex_win_spilled >= 2,
        "expected complex multi-OVER / RANGE window spill under tight pools, got {complex_win_spilled}"
    );
    eprintln!(
        "extreme_range_frames_asof_edge_values_and_recursive_null_nan_union_fuzz passed (complex_win_spilled={complex_win_spilled})"
    );
}
