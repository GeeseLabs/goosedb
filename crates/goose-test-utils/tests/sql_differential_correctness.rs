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

//! 4-Way Execution & Format Differential Correctness Suite.
//!
//! Runs a 26-query SQL matrix (multi-way joins, outer/semi/anti joins, ROLLUP/CUBE/GROUPING SETS,
//! window frames, correlated subqueries, Variant path extraction, DECIMAL(18,2), DISTINCT,
//! TopN/Sort) across 4 distinct execution backends and asserts exact row & ordering parity:
//! 1. 1-Thread Local Memory
//! 2. 8-Thread Tiny-Batch Morsel Stress (`batch_size = 17`, `morsel_size = 64`) over Parquet
//! 3. 2-Worker Distributed TCP Shuffle over Parquet & JSONL (`GooseFrame` 64B wire)
//! 4. Tight-Memory Spill-Forced Execution (`DiskSpillRuntime` + `lz4_flex` external
//!    Sort/HashAgg/HashJoin)

use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_io::TextTableSource;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::VariantBuilder;
use goose_ir::VariantValue;
use goose_ir::parse_date32;
use goose_ir::variant::parse_json_into;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::TestDir;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::fixtures::format_rows;
use goose_test_utils::fixtures::plan_is_ordered;
use goose_test_utils::fixtures::row_batch;
use goose_test_utils::sql_fixture::SqlFixture;
use goose_vector::RowVector;
use goose_vector::Vector;

fn parse_variant(s: &str) -> VariantValue {
    let mut b = VariantBuilder::new();
    parse_json_into(s, &mut b).unwrap();
    b.finish().unwrap()
}

fn collect_typed(ctx: &SessionContext, sql: &str) -> (Vec<Vec<ScalarValue>>, u64) {
    let df = ctx.fixture_query(sql).unwrap();
    let plan = df.logical_plan().clone();
    let schema = Arc::new(df.schema());
    let (batches, profile) = df.collect_with_profile().unwrap();
    let mut rows = concat_batches_to_rows(schema, &batches).unwrap();
    if !plan_is_ordered(&plan) {
        rows.sort();
    }
    let spilled = profile.aggregate_spilled_bytes();
    (rows, spilled)
}

struct GeneratedTables {
    fact_batch: RowVector,
    users_batch: RowVector,
    users_jsonl_lines: String,
    products_batch: RowVector,
}

fn generate_deterministic_dataset() -> GeneratedTables {
    // 1. dim_users: 400 rows (with NULLs, out-of-line strings > 12 bytes, nested Variant payloads)
    let users_schema = Schema::new(vec![
        Field::new("user_id", DataType::Int64, true),
        Field::new("region", DataType::Utf8, true),
        Field::new("tier", DataType::Utf8, true),
        Field::new("profile", DataType::Variant, true),
    ]);
    let regions = [
        "north_america_west",
        "europe_central",
        "asia_pacific_east",
        "latam_south",
    ];
    let tiers = ["platinum", "gold", "silver", "bronze"];

    let mut u_ids = Vec::with_capacity(400);
    let mut u_regs = Vec::with_capacity(400);
    let mut u_tiers = Vec::with_capacity(400);
    let mut u_profs = Vec::with_capacity(400);
    let mut jsonl_buf = String::new();

    for i in 0..400usize {
        let uid = if i % 40 == 39 {
            None
        } else {
            Some((i as i64) + 1)
        };
        let reg = if i % 25 == 24 {
            None
        } else {
            Some(regions[i % regions.len()])
        };
        let tier = tiers[(i * 7 + 3) % tiers.len()];
        let score = ((i * 17) % 100) as i64;
        let active = i % 3 != 0;
        let prof_json = if i % 20 == 19 {
            None
        } else {
            Some(format!(
                r#"{{"dept":"dept_{}","score":{},"active":{},"tags":["t{}","g{}"]}}"#,
                i % 6,
                score,
                active,
                i % 4,
                i % 5
            ))
        };

        u_ids.push(uid.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64));
        u_regs.push(reg.map_or(ScalarValue::Null(DataType::Utf8), |s| {
            ScalarValue::Utf8(s.into())
        }));
        u_tiers.push(ScalarValue::Utf8(tier.into()));
        u_profs.push(
            prof_json
                .as_deref()
                .map_or(ScalarValue::Null(DataType::Variant), |j| {
                    ScalarValue::Variant(parse_variant(j))
                }),
        );

        let uid_j = uid.map_or_else(|| "null".to_owned(), |v| v.to_string());
        let reg_j = reg.map_or_else(|| "null".to_owned(), |s| format!(r#""{s}""#));
        let prof_j = prof_json.as_deref().unwrap_or("null");
        jsonl_buf.push_str(&format!(
            r#"{{"user_id":{uid_j},"region":{reg_j},"tier":"{tier}","profile":{prof_j}}}"#
        ));
        jsonl_buf.push('\n');
    }

    let users_batch = row_batch(&users_schema, &[u_ids, u_regs, u_tiers, u_profs]);

    // 2. dim_products: 120 rows (with skewed categories and DECIMAL list prices)
    let products_schema = Schema::new(vec![
        Field::new("prod_id", DataType::Int64, true),
        Field::new("category", DataType::Utf8, false),
        Field::new("list_price", DataType::Decimal(18, 2), false),
    ]);
    let cats = [
        "compute_nodes",
        "storage_fabric",
        "network_mesh",
        "analytics_core",
        "security_ops",
    ];
    let mut p_ids = Vec::with_capacity(120);
    let mut p_cats = Vec::with_capacity(120);
    let mut p_prices = Vec::with_capacity(120);
    for i in 0..120usize {
        let pid = if i == 119 {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64((i as i64) + 1)
        };
        p_ids.push(pid);
        p_cats.push(ScalarValue::Utf8(cats[i % cats.len()].into()));
        p_prices.push(ScalarValue::Decimal128(
            ((i as i128) + 1) * 1250 + 75,
            18,
            2,
        ));
    }
    let products_batch = row_batch(&products_schema, &[p_ids, p_cats, p_prices]);

    // 3. fact_orders: 3,000 rows (dates, decimals, skewed user/prod keys, NULL keys, statuses)
    let fact_schema = Schema::new(vec![
        Field::new("order_id", DataType::Int64, false),
        Field::new("user_id", DataType::Int64, true),
        Field::new("prod_id", DataType::Int64, true),
        Field::new("status", DataType::Utf8, true),
        Field::new("qty", DataType::Int64, false),
        Field::new("amount", DataType::Decimal(18, 2), true),
        Field::new("order_date", DataType::Date32, false),
        Field::new("note", DataType::Utf8, false),
    ]);
    let base_date = parse_date32("2024-01-01").unwrap();
    let statuses = ["OPEN", "CLOSED", "PENDING"];
    let mut f_oid = Vec::with_capacity(3000);
    let mut f_uid = Vec::with_capacity(3000);
    let mut f_pid = Vec::with_capacity(3000);
    let mut f_st = Vec::with_capacity(3000);
    let mut f_qty = Vec::with_capacity(3000);
    let mut f_amt = Vec::with_capacity(3000);
    let mut f_dt = Vec::with_capacity(3000);
    let mut f_note = Vec::with_capacity(3000);

    for i in 0..3000usize {
        f_oid.push(ScalarValue::Int64((i as i64) + 1));
        // Skewed keys: 15% unmatched (>400), 5% NULL, rest matching dim_users
        let uid = if i % 20 == 0 {
            ScalarValue::Null(DataType::Int64)
        } else if i % 7 == 0 {
            ScalarValue::Int64(405 + (i % 25) as i64)
        } else if i % 5 == 0 {
            ScalarValue::Int64(((i % 8) + 1) as i64) // hot skewed keys 1..=8
        } else {
            ScalarValue::Int64(((i * 13) % 390 + 1) as i64)
        };
        f_uid.push(uid);

        let pid = if i % 30 == 0 {
            ScalarValue::Null(DataType::Int64)
        } else if i % 11 == 0 {
            ScalarValue::Int64(130 + (i % 10) as i64)
        } else {
            ScalarValue::Int64(((i * 7) % 118 + 1) as i64)
        };
        f_pid.push(pid);

        f_st.push(if i % 31 == 0 {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(statuses[i % statuses.len()].into())
        });
        let qty = ((i * 5) % 12 + 1) as i64;
        f_qty.push(ScalarValue::Int64(qty));
        f_amt.push(if i % 29 == 0 {
            ScalarValue::Null(DataType::Decimal(18, 2))
        } else {
            ScalarValue::Decimal128(((i % 250) as i128 + 1) * 175 + 50, 18, 2)
        });
        f_dt.push(ScalarValue::Date32(base_date + (i % 365) as i32));
        // Mix inline (<=12B) and out-of-line (>12B) strings to stress StringBuffer boundaries
        let note = if i % 2 == 0 {
            format!("ord_{}", i % 50)
        } else {
            format!("long_order_memo_payload_segment_{:04}", i % 97)
        };
        f_note.push(ScalarValue::Utf8(note));
    }

    let fact_batch = row_batch(
        &fact_schema,
        &[f_oid, f_uid, f_pid, f_st, f_qty, f_amt, f_dt, f_note],
    );

    GeneratedTables {
        fact_batch,
        users_batch,
        users_jsonl_lines: jsonl_buf,
        products_batch,
    }
}

fn native_type_batch() -> RowVector {
    let schema = Arc::new(Schema::new(vec![
        Field::new("s8", DataType::Int8, true),
        Field::new("s16", DataType::Int16, true),
        Field::new("u8", DataType::UInt8, true),
        Field::new("u16", DataType::UInt16, true),
        Field::new("u32", DataType::UInt32, true),
        Field::new("u64", DataType::UInt64, true),
        Field::new("b", DataType::Binary, true),
    ]));
    let columns = schema
        .fields
        .iter()
        .enumerate()
        .map(|(column, field)| {
            let values = (0..4096u64)
                .map(|row| {
                    if (row + column as u64).is_multiple_of(29) {
                        return ScalarValue::Null(field.data_type.clone());
                    }
                    match field.data_type {
                        DataType::Int8 => ScalarValue::Int8((row % 127) as i8 - 63),
                        DataType::Int16 => ScalarValue::Int16(row as i16 - 2048),
                        DataType::UInt8 => ScalarValue::UInt8((row % 251) as u8),
                        DataType::UInt16 => ScalarValue::UInt16(60_000 + row as u16),
                        DataType::UInt32 => ScalarValue::UInt32(u32::MAX - row as u32),
                        DataType::UInt64 => ScalarValue::UInt64(u64::MAX - row),
                        DataType::Binary => {
                            ScalarValue::Binary([0xff, (row % 31) as u8].repeat(13))
                        }
                        _ => unreachable!(),
                    }
                })
                .collect::<Vec<_>>();
            Vector::from_scalars(&field.data_type, &values).unwrap()
        })
        .collect::<Vec<_>>();
    RowVector::new(schema, columns).unwrap()
}

#[test]
fn four_way_execution_and_format_differential_correctness() {
    let dir = TestDir::new("matrix");
    let data = generate_deterministic_dataset();

    let users_jsonl = dir.join("dim_users.jsonl");
    std::fs::write(&users_jsonl, data.users_jsonl_lines).unwrap();
    let mut ctx_mem_1t =
        SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    let mut parquet_tables = Vec::new();
    for (name, batch, group_size) in [
        ("fact_orders", data.fact_batch, 128),
        ("dim_users", data.users_batch, 64),
        ("dim_products", data.products_batch, 32),
        ("native", native_type_batch(), 128),
    ] {
        let path = dir.join(format!("{name}.parquet"));
        write_parquet_file(
            &path,
            &batch.schema,
            std::slice::from_ref(&batch),
            group_size,
        )
        .unwrap();
        ctx_mem_1t.register_memory(name, (*batch.schema).clone(), vec![batch]);
        parquet_tables.push((name, path));
    }

    // Backend 2: 8-Thread Tiny-Batch Morsel Stress (batch_size=17, morsel_size=64) over Parquet
    let mut ctx_pq_8t_tiny = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(8)
            .with_batch_size(17)
            .with_morsel_size(64),
    );
    // Backend 3: 2-Worker Distributed TCP Shuffle over Parquet + JSONL (GooseFrame)
    let start = || {
        goose_exec::WorkerNode::start_with_storage(
            "127.0.0.1:0",
            ExecutionConfig::default().with_num_drivers(2),
            goose_io::io_storage_provider(),
        )
        .unwrap()
    };
    let mut w1 = start();
    let mut w2 = start();

    let mut ctx_tcp_2w = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(2)
            .with_execution_mode(ExecutionMode::DistributedTcp {
                worker_addrs: vec![w1.addr(), w2.addr()],
            }),
    );
    let users_text_src = Arc::new(
        TextTableSource::open_locations(
            "dim_users",
            vec![users_jsonl.to_string_lossy().into_owned()],
            Default::default(),
        )
        .unwrap(),
    );
    ctx_tcp_2w.register_table("dim_users", users_text_src);

    // Backend 4: Spill-Enabled Execution (DiskSpillRuntime + lz4_flex)
    // Uses 4 MiB for the full 26-query matrix (accommodating in-memory WindowExec buffers) plus a
    // dedicated 192 KiB tight-memory context below that forces external Sort, radix HashAgg, and
    // GraceHashJoin spill and verifies `spilled_bytes > 0` on each!
    let spill_dir = dir.join("spill");
    let mut ctx_spill = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(2)
            .with_batch_size(128)
            .with_morsel_size(256)
            .with_memory_limit_bytes(Some(4 * 1024 * 1024)),
    )
    .with_spill_dir(&spill_dir);
    let mut ctx_tight_spill = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(2)
            .with_batch_size(128)
            .with_morsel_size(256)
            .with_memory_limit_bytes(Some(192 * 1024)),
    )
    .with_spill_dir(&spill_dir);
    for (name, path) in parquet_tables {
        for ctx in [&mut ctx_pq_8t_tiny, &mut ctx_spill, &mut ctx_tight_spill] {
            ctx.register_parquet(name, vec![path.clone()]).unwrap();
        }
        if name != "dim_users" {
            ctx_tcp_2w.register_parquet(name, vec![path]).unwrap();
        }
    }
    for sql in [
        "SELECT * FROM native WHERE u64 > CAST(18446744073709550600 AS UINT64) ORDER BY u64",
        "SELECT b, COUNT(DISTINCT u8), SUM(s8), SUM(u32), MIN(u16), MAX(u64), AVG(s16) FROM native GROUP BY b ORDER BY b",
        "SELECT s8, u8, u16, COUNT(*) FROM native GROUP BY s8, u8, u16 ORDER BY 1, 2, 3",
        "SELECT x.u16, y.u64 FROM native x JOIN native y ON x.u32 = y.u32 AND x.b = y.b WHERE x.u8 < 4 ORDER BY x.u16, y.u64",
        "SELECT b, u16, SUM(u16) OVER (PARTITION BY b ORDER BY u16 ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM native WHERE u16 IS NOT NULL ORDER BY b, u16",
        "SELECT DISTINCT b FROM native UNION SELECT X'0000' ORDER BY 1",
    ] {
        let (expected, _) = collect_typed(&ctx_mem_1t, sql);
        for ctx in [&ctx_pq_8t_tiny, &ctx_tcp_2w, &ctx_spill] {
            assert_eq!(collect_typed(ctx, sql).0, expected, "{sql}");
        }
    }

    let typed_sort = "SELECT order_id,
               CAST(qty AS INT) + CAST(2 AS INT) AS i32_add,
               CAST(qty AS BIGINT) * CAST(3 AS BIGINT) AS i64_mul,
               amount / CAST('2.00' AS DECIMAL(6,2)) AS ratio,
               ROUND(amount, CAST(order_id % 3 AS BIGINT)) AS rounded,
               COALESCE(CASE WHEN order_id % 2 = 1 THEN CAST(qty AS BIGINT) END,
                   CAST(CASE WHEN order_id % 2 = 0 THEN '7' ELSE 'invalid' END AS BIGINT)) AS fallback,
               LENGTH(note) AS letters, OCTET_LENGTH(note) AS octets, LOWER(note) AS folded,
               STARTS_WITH(note, 'ship') AS starts, CONTAINS(note, 'order') AS includes_order
            FROM fact_orders ORDER BY note DESC, order_id";
    let native_case = "SELECT DISTINCT b,
               CASE u16 WHEN CAST(60000 AS BIGINT) THEN CAST(9 AS UINT8) ELSE u8 END AS small,
               CASE WHEN s8 < 0 THEN b ELSE X'0000' END AS bytes,
               TRY_CAST(s16 AS INT8) AS narrowed,
               CAST(u64 AS DECIMAL(23,2)) > CAST('18446744073709550000.00' AS DECIMAL(22,2)) AS large
            FROM native ORDER BY b, small, bytes, narrowed, large";
    let signed_wide_aggregates = "SELECT status, SUM(CAST(qty AS BIGINT)) AS signed_total,
               AVG(CAST(amount AS DECIMAL(38,2))) AS wide_average
            FROM fact_orders GROUP BY status ORDER BY status";
    let wide_cancellation = "SELECT AVG(CASE WHEN order_id <= 1000
               THEN CAST('99000000000000000000000000000000000000' AS DECIMAL(38,0))
               ELSE CAST('-99000000000000000000000000000000000000' AS DECIMAL(38,0)) END)
            FROM fact_orders WHERE order_id BETWEEN 1 AND 2000";
    for (label, sql) in [
        ("typed_sort", typed_sort),
        ("native_case", native_case),
        ("signed_wide", signed_wide_aggregates),
        ("wide_cancellation", wide_cancellation),
    ] {
        let frame = ctx_mem_1t.fixture_query(sql).unwrap();
        let expected = eval_oracle(frame.logical_plan(), &ctx_mem_1t).unwrap();
        for (mode, context) in [
            ("local", &ctx_mem_1t),
            ("parallel", &ctx_pq_8t_tiny),
            ("distributed", &ctx_tcp_2w),
            ("spill", &ctx_spill),
        ] {
            assert_eq!(
                collect_typed(context, sql).0,
                expected,
                "{label}: {mode} != oracle"
            );
        }
        if label == "typed_sort" {
            let dest = dir.join("typed-sort-spill");
            let copy = format!("COPY ({sql}) TO '{}' WITH (FORMAT PARQUET)", dest.display());
            let (_, spilled) = collect_typed(&ctx_tight_spill, &copy);
            assert!(
                spilled > 0,
                "typed projections must run with a spilling sort"
            );
            let read = format!(
                "SELECT * FROM read_parquet('{}/**/*.parquet')",
                dest.display()
            );
            let mut sorted = expected;
            sorted.sort();
            assert_eq!(collect_typed(&SessionContext::new(), &read).0, sorted);
        }
    }

    for sql in [
        "SELECT CAST(qty AS INT) + CAST(2147483647 AS INT) FROM fact_orders",
        "SELECT CAST(qty AS BIGINT) * CAST(9223372036854775807 AS BIGINT) FROM fact_orders",
        "SELECT SUM(CAST(9223372036854775807 AS BIGINT)) FROM fact_orders WHERE qty > 0",
    ] {
        let frame = ctx_mem_1t.fixture_query(sql).unwrap();
        let expected = eval_oracle(frame.logical_plan(), &ctx_mem_1t)
            .unwrap_err()
            .code;
        assert_eq!(expected, goose_ir::ErrorCode::Overflow);
        for context in [&ctx_mem_1t, &ctx_pq_8t_tiny, &ctx_tcp_2w, &ctx_spill] {
            let error = context.fixture_query(sql).unwrap().collect().unwrap_err();
            assert_eq!(error.code, expected, "{sql}: {error}");
        }
    }

    // 26-Query Differential SQL Matrix covering every major subsystem
    let queries: [(&str, &str); 26] = [
        (
            "q01_filter_agg",
            "SELECT COUNT(*) AS cnt, SUM(qty) AS sq, SUM(amount) AS sa, MIN(order_date), MAX(order_date) \
             FROM fact_orders WHERE order_date >= DATE '2024-03-01' AND order_date < DATE '2024-09-01' AND qty >= 4",
        ),
        (
            "q02_low_ndv_group_by",
            "SELECT status, COUNT(*) AS cnt, SUM(qty) AS sq, SUM(amount) AS sa, AVG(qty) AS aq \
             FROM fact_orders GROUP BY status ORDER BY status NULLS LAST",
        ),
        (
            "q03_high_ndv_utf8_group_by",
            "SELECT note, status, COUNT(*) AS cnt, SUM(qty) AS sq \
             FROM fact_orders GROUP BY note, status HAVING COUNT(*) >= 10 ORDER BY cnt DESC, note ASC, status NULLS LAST",
        ),
        (
            "q04_count_sum_distinct",
            "SELECT status, COUNT(DISTINCT user_id) AS du, COUNT(DISTINCT prod_id) AS dp, SUM(DISTINCT qty) AS sdq \
             FROM fact_orders GROUP BY status ORDER BY status NULLS LAST",
        ),
        (
            "q05_rollup_grouping",
            "SELECT u.region, u.tier, GROUPING(u.region, u.tier) AS grp_mask, COUNT(*) AS cnt, SUM(f.qty) AS sq \
             FROM fact_orders f JOIN dim_users u ON f.user_id = u.user_id \
             GROUP BY ROLLUP(u.region, u.tier)",
        ),
        (
            "q06_cube_grouping",
            "SELECT u.tier, f.status, GROUPING(u.tier, f.status) AS gmask, COUNT(*) AS cnt \
             FROM fact_orders f JOIN dim_users u ON f.user_id = u.user_id \
             GROUP BY CUBE(u.tier, f.status)",
        ),
        (
            "q07_grouping_sets",
            "SELECT u.region, f.status, COUNT(*) AS cnt, SUM(f.amount) AS sa \
             FROM fact_orders f JOIN dim_users u ON f.user_id = u.user_id \
             GROUP BY GROUPING SETS ((u.region), (f.status), ())",
        ),
        (
            "q08_3way_inner_join_topn",
            "SELECT u.region, p.category, COUNT(*) AS cnt, SUM(f.amount) AS rev \
             FROM fact_orders f \
             JOIN dim_users u ON f.user_id = u.user_id \
             JOIN dim_products p ON f.prod_id = p.prod_id \
             WHERE f.status = 'OPEN' \
             GROUP BY u.region, p.category \
             ORDER BY rev DESC NULLS LAST, u.region ASC NULLS LAST, p.category ASC \
             LIMIT 12",
        ),
        (
            "q09_left_outer_residual",
            "SELECT f.status, COUNT(*) AS total_rows, COUNT(u.user_id) AS matched_users \
             FROM fact_orders f \
             LEFT JOIN dim_users u ON f.user_id = u.user_id AND u.tier IN ('platinum', 'gold') \
             GROUP BY f.status ORDER BY f.status NULLS LAST",
        ),
        (
            "q10_right_outer_agg",
            "SELECT p.category, COUNT(f.order_id) AS matched_orders, COUNT(*) AS total_rows \
             FROM fact_orders f \
             RIGHT JOIN dim_products p ON f.prod_id = p.prod_id AND f.qty > 8 \
             GROUP BY p.category ORDER BY p.category",
        ),
        (
            "q11_full_outer_counts",
            "SELECT COUNT(*) AS all_rows, COUNT(f.order_id) AS non_null_orders, COUNT(p.prod_id) AS non_null_prods \
             FROM (SELECT order_id, prod_id FROM fact_orders WHERE order_id <= 250) f \
             FULL OUTER JOIN dim_products p ON f.prod_id = p.prod_id",
        ),
        (
            "q12_left_semi_join",
            "SELECT COUNT(*) AS cnt, SUM(f.qty) AS sq \
             FROM fact_orders f \
             LEFT SEMI JOIN dim_users u ON f.user_id = u.user_id AND u.tier = 'platinum'",
        ),
        (
            "q13_left_anti_join",
            "SELECT COUNT(*) AS cnt, SUM(f.qty) AS sq \
             FROM fact_orders f \
             LEFT ANTI JOIN dim_users u ON f.user_id = u.user_id",
        ),
        (
            "q14_self_join_inequality",
            "SELECT COUNT(*) AS pair_cnt \
             FROM (SELECT prod_id, category, list_price FROM dim_products WHERE prod_id <= 40) a \
             JOIN (SELECT prod_id, category, list_price FROM dim_products WHERE prod_id <= 40) b \
               ON a.category = b.category AND a.list_price < b.list_price",
        ),
        (
            "q15_window_rank_dense_row_num",
            "SELECT order_id, status, qty, \
                    ROW_NUMBER() OVER (PARTITION BY status ORDER BY qty DESC, order_id ASC) AS rn, \
                    RANK() OVER (PARTITION BY status ORDER BY qty DESC) AS rnk, \
                    DENSE_RANK() OVER (PARTITION BY status ORDER BY qty DESC) AS drnk \
             FROM fact_orders WHERE order_id <= 120 \
             ORDER BY order_id",
        ),
        (
            "q16_window_rows_frame",
            "SELECT order_id, status, \
                    SUM(qty) OVER (PARTITION BY status ORDER BY order_id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS win_qty, \
                    COUNT(*) OVER () AS global_cnt \
             FROM fact_orders WHERE order_id <= 100 \
             ORDER BY order_id",
        ),
        (
            "q17_window_range_frame",
            "SELECT prod_id, category, \
                    SUM(list_price) OVER (PARTITION BY category ORDER BY list_price RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_price \
             FROM dim_products WHERE prod_id <= 60 \
             ORDER BY prod_id",
        ),
        (
            "q18_correlated_exists_not_exists",
            "SELECT u.tier, COUNT(*) AS cnt \
             FROM dim_users u \
             WHERE EXISTS (SELECT 1 FROM fact_orders f WHERE f.user_id = u.user_id AND f.qty >= 10) \
               AND NOT EXISTS (SELECT 1 FROM fact_orders f WHERE f.user_id = u.user_id AND f.status = 'PENDING' AND f.qty = 1) \
             GROUP BY u.tier ORDER BY u.tier",
        ),
        (
            "q19_in_not_in_subqueries",
            "SELECT COUNT(*) AS cnt \
             FROM fact_orders \
             WHERE prod_id IN (SELECT prod_id FROM dim_products WHERE category = 'compute_nodes') \
               AND user_id NOT IN (SELECT user_id FROM dim_users WHERE tier = 'bronze' AND user_id IS NOT NULL)",
        ),
        (
            "q20_correlated_scalar_subquery",
            "SELECT u.user_id, \
                    (SELECT COUNT(*) FROM fact_orders f WHERE f.user_id = u.user_id) AS order_cnt, \
                    (SELECT MAX(f.qty) FROM fact_orders f WHERE f.user_id = u.user_id) AS max_qty \
             FROM dim_users u WHERE u.user_id <= 25 ORDER BY u.user_id",
        ),
        (
            "q21_multi_use_cte_union_all",
            "WITH per_cat AS ( \
               SELECT p.category, SUM(f.qty) AS tot_qty \
               FROM fact_orders f JOIN dim_products p ON f.prod_id = p.prod_id \
               GROUP BY p.category \
             ) \
             SELECT category, tot_qty FROM per_cat WHERE tot_qty >= 500 \
             UNION ALL \
             SELECT 'ALL_MAX' AS category, MAX(tot_qty) AS tot_qty FROM per_cat \
             ORDER BY category, tot_qty",
        ),
        (
            "q22_variant_extraction_and_group_by",
            "SELECT CAST(u.profile['dept'] AS VARCHAR) AS dept, \
                    COUNT(*) AS users_cnt, \
                    SUM(TRY_CAST(CAST(u.profile['score'] AS VARCHAR) AS BIGINT)) AS sum_score, \
                    AVG(ARRAY_LENGTH(u.profile['tags'])) AS avg_tags \
             FROM dim_users u \
             WHERE u.profile IS NOT NULL \
             GROUP BY CAST(u.profile['dept'] AS VARCHAR) \
             ORDER BY dept",
        ),
        (
            "q23_variant_join_filter",
            "SELECT u.tier, COUNT(*) AS matched_orders, SUM(f.qty) AS tot_qty \
             FROM fact_orders f JOIN dim_users u ON f.user_id = u.user_id \
             WHERE u.profile['active'] = PARSE_JSON('true') \
               AND TRY_CAST(CAST(u.profile['score'] AS VARCHAR) AS BIGINT) >= 50 \
             GROUP BY u.tier ORDER BY u.tier",
        ),
        (
            "q24_decimal_arithmetic_round",
            "SELECT p.category, \
                    SUM(f.amount * CAST('1.08' AS DECIMAL(6, 2))) AS taxed_total, \
                    ROUND(AVG(f.amount), 1) AS avg_amt \
             FROM fact_orders f JOIN dim_products p ON f.prod_id = p.prod_id \
             WHERE f.amount IS NOT NULL \
             GROUP BY p.category ORDER BY p.category",
        ),
        (
            "q25_distinct_multikey_nulls",
            "SELECT DISTINCT u.region, u.tier, f.status \
             FROM fact_orders f LEFT JOIN dim_users u ON f.user_id = u.user_id \
             ORDER BY u.region NULLS FIRST, u.tier NULLS FIRST, f.status NULLS FIRST",
        ),
        (
            "q26_full_sort_and_limit_offset",
            "SELECT order_id, note, amount, qty \
             FROM fact_orders \
             ORDER BY amount DESC NULLS LAST, note ASC, order_id ASC \
             LIMIT 25 OFFSET 10",
        ),
    ];

    for (name, sql) in queries {
        let expected = collect_typed(&ctx_mem_1t, sql).0;
        for (mode, ctx) in [
            ("tiny Parquet", &ctx_pq_8t_tiny),
            ("TCP Parquet/JSONL", &ctx_tcp_2w),
            ("spill", &ctx_spill),
        ] {
            assert_eq!(collect_typed(ctx, sql).0, expected, "{name}: {mode}");
        }
    }

    // Explicitly force lz4_flex DiskSpillRuntime under tight 192 KiB budget across external Sort,
    // radix-partitioned HashAgg, and GraceHashJoin and assert `spilled_bytes > 0` + exact parity!
    let spill_matrix = [
        (
            "tight_spill_native_sort",
            "SELECT * FROM native ORDER BY b, u64, s16, u32, u16",
        ),
        (
            "tight_spill_external_sort",
            "SELECT order_id, note, amount, qty FROM fact_orders ORDER BY note DESC, order_id ASC",
        ),
        (
            "tight_spill_radix_hash_agg",
            "SELECT note, order_id, COUNT(*) AS cnt, SUM(qty) AS sq FROM fact_orders GROUP BY note, order_id",
        ),
        (
            "tight_spill_grace_hash_join",
            "SELECT f.order_id, f.note, u.region, p.category, f.amount \
             FROM fact_orders f \
             JOIN dim_users u ON f.user_id = u.user_id \
             JOIN dim_products p ON f.prod_id = p.prod_id \
             ORDER BY f.note DESC, f.order_id ASC",
        ),
    ];
    for (label, sql) in spill_matrix {
        let (mut h_mem, _) = collect_typed(&ctx_mem_1t, sql);
        h_mem.sort();
        let dest = dir.join(label);
        let copy = format!("COPY ({sql}) TO '{}' WITH (FORMAT PARQUET)", dest.display());
        let (_, h_spilled) = collect_typed(&ctx_tight_spill, &copy);
        let read = format!(
            "SELECT * FROM read_parquet('{}/**/*.parquet')",
            dest.display()
        );
        let (h_spill, _) = collect_typed(&SessionContext::new(), &read);
        assert_eq!(h_spill, h_mem, "{label}: Tight-Memory Spill != 1T Memory");
        assert!(
            h_spilled > 0,
            "{label}: expected DiskSpillRuntime spilled_bytes > 0, got 0"
        );
    }

    w1.stop();
    w2.stop();
}

#[test]
fn positional_set_operations_spill_and_preserve_multiplicities() {
    use std::collections::HashMap;

    use goose_exec::ExecutionContext;
    use goose_exec::MemoryPool;
    use goose_exec::PhysicalPlan;
    use goose_exec::execute_physical_plan;
    use goose_exec::execute_physical_plan_stream;
    use goose_ir::TableScanSpec;
    use goose_vector::MemoryTableSource;
    use goose_vector::TableSource;
    let dir = TestDir::new("set_operations");
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
    ]);
    let sql_schema = Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
    ]);
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    let mut sql_tables: Vec<(&str, Vec<RowVector>)> = Vec::new();
    let mut plans = vec![];
    for (name, n, repeat) in [("left", 4096, 3), ("right", 3072, 2), ("last", 2048, 1)] {
        let mut bs = Vec::new();
        let mut sql_bs = Vec::new();
        for start in (0..n * repeat).step_by(64) {
            let ids = (start..(start + 64).min(n * repeat))
                .map(|i| (i % n) as i64)
                .collect::<Vec<_>>();
            let cols = [16, 1].map(|div| {
                Vector::from_scalars(
                    &DataType::Int64,
                    &ids.iter()
                        .map(|i| ScalarValue::Int64(*i / div))
                        .collect::<Vec<_>>(),
                )
                .unwrap()
            });
            bs.push(RowVector::new(Arc::new(schema.clone()), cols.clone().into()).unwrap());
            sql_bs.push(RowVector::new(Arc::new(sql_schema.clone()), cols.into()).unwrap());
        }
        catalog.insert(
            name.into(),
            Arc::new(MemoryTableSource::new(name, schema.clone(), bs)),
        );
        sql_tables.push((name, sql_bs));
        plans.push(PhysicalPlan::Scan {
            spec: TableScanSpec::new(name, schema.clone()),
        });
    }
    let cfg = ExecutionConfig::default()
        .with_batch_size(64)
        .with_num_drivers(1);
    for (label, kw, all, is_intersect) in [
        ("INTERSECT ALL", "INTERSECT ALL", true, true),
        ("INTERSECT", "INTERSECT", false, true),
        ("EXCEPT ALL", "EXCEPT ALL", true, false),
        ("EXCEPT", "EXCEPT", false, false),
    ] {
        let sql = format!(
            r#"SELECT a, k FROM "left" {kw} SELECT a, k FROM "right" {kw} SELECT a, k FROM "last""#
        );
        let mem_cfg = cfg.clone().with_memory_limit_bytes(Some(256 * 1024));
        let mut ctx = SessionContext::with_config(mem_cfg).with_spill_dir(dir.path());
        for (name, batches) in &sql_tables {
            ctx.register_table(
                *name,
                Arc::new(MemoryTableSource::new(
                    *name,
                    sql_schema.clone(),
                    batches.clone(),
                )),
            );
        }
        let stream = ctx.fixture_query(&sql).unwrap().execute_stream().unwrap();
        let mut counts = vec![0; 4096];
        for batch in stream {
            let b = batch.unwrap().compact();
            for i in 0..b.num_rows {
                let [ScalarValue::Int64(a), ScalarValue::Int64(k)] = b.get_row(i)[..] else {
                    panic!("unexpected row")
                };
                assert_eq!(a, k / 16);
                counts[k as usize] += 1;
            }
        }
        for (k, n) in counts.iter().enumerate() {
            let expected = match (is_intersect, all) {
                (true, _) => usize::from(k < 2048),
                (false, false) => usize::from(k >= 3072),
                (false, true) => 3 - 2 * usize::from(k < 3072) - usize::from(k < 2048),
            };
            assert_eq!(*n, expected, "{label} mismatch at k={k}");
        }
    }
    let spill_context = || {
        ExecutionContext::local(&cfg, &catalog)
            .with_memory_pool(MemoryPool::new(128 * 1024))
            .with_spill_runtime(Arc::new(goose_io::DiskSpillRuntime::new(dir.path())))
    };
    for partial in [true, false] {
        let ctx = spill_context();
        let plan = PhysicalPlan::Distinct {
            input: Box::new(plans[0].clone()),
            partial,
        };
        let mut out = execute_physical_plan_stream(&plan, &ctx).unwrap();
        let mut keys = vec![0; 4096];
        for batch in out.by_ref() {
            let batch = batch.unwrap();
            assert_eq!(*batch.schema, schema);
            for i in 0..batch.num_rows {
                let [ScalarValue::Int64(prefix), ScalarValue::Int64(key)] = batch.get_row(i)[..]
                else {
                    panic!("unexpected distinct row")
                };
                assert_eq!(prefix, key / 16);
                keys[key as usize] += 1;
            }
        }
        assert!(out.profile().unwrap().spilled_bytes > 0);
        assert!(keys.iter().all(|&count| count == 1));
    }
    let empty = Schema::new(vec![]);
    let zero_width = PhysicalPlan::Distinct {
        partial: false,
        input: Box::new(PhysicalPlan::Scan {
            spec: goose_ir::TableScanSpec {
                length_projections: Vec::new(),
                projection: Some(vec![]),
                ..goose_ir::TableScanSpec::new("left", schema.clone())
            },
        }),
    };
    let (out, profile) = execute_physical_plan(&zero_width, &spill_context()).unwrap();
    assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), 1);
    assert_eq!(out[0].schema.as_ref(), &empty);
    assert_eq!(profile.root.unwrap().children[0].metrics.batches_out, 1);
}

#[test]
fn ordered_sets_spill_skewed_groups_with_their_original_percentile_and_order() {
    let scratch = TestDir::new("ordered_set_replay");
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(128)
        .with_memory_limit_bytes(Some(256 * 1024));
    let ctx = SessionContext::with_config(config).with_spill_dir(scratch.path());
    let (rows, spilled) = collect_typed(
        &ctx,
        "SELECT i % 2 AS g, COUNT(DISTINCT i), PERCENTILE_DISC(0.9) WITHIN GROUP (ORDER BY i DESC),
                MODE() WITHIN GROUP (ORDER BY CAST(i % 4 AS VARCHAR) DESC)
         FROM range(0, 8192) t(i) GROUP BY i % 2 ORDER BY g",
    );
    assert_eq!(
        format_rows(rows),
        [["0", "4096", "818", "2"], ["1", "4096", "819", "3"]]
    );
    assert!(spilled > 0);
}

#[test]
fn grouped_distinct_leaves_memory_for_partition_replay() {
    let scratch = TestDir::new("grouped_distinct_replay");
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_memory_limit_bytes(Some(128 * 1024));
    let ctx = SessionContext::with_config(config).with_spill_dir(scratch.path());
    let (rows, spilled) = collect_typed(
        &ctx,
        "SELECT i % 32 AS g, COUNT(DISTINCT i) FROM generate_series(0, 32767) t(i) GROUP BY i % 32 ORDER BY g",
    );
    let expected = (0..32)
        .map(|group| vec![group.to_string(), "1024".to_owned()])
        .collect::<Vec<_>>();
    assert_eq!(format_rows(rows), expected);
    assert!(spilled > 0);
}

#[test]
fn skew_spill_preserves_outer_matches_and_distinct_aggregates() {
    use std::collections::HashMap;

    use goose_exec::ExecutionContext;
    use goose_exec::MemoryPool;
    use goose_exec::PhysicalPlan;
    use goose_exec::execute_physical_plan;
    use goose_ir::JoinType;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_vector::MemoryTableSource;
    use goose_vector::TableSource;
    let scratch = TestDir::new("skew_spill");
    let config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(64)
        .with_morsel_size(64)
        .with_memory_limit_bytes(Some(64 * 1024));
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    let mut sql = SessionContext::with_config(config.clone()).with_spill_dir(scratch.path());
    let mut plans = Vec::new();
    for (name, n) in [("probe", 4), ("build", 8192)] {
        let schema = Schema::new(vec![
            Field::new(format!("{name}_k"), DataType::Int64, false),
            Field::new(format!("{name}_v"), DataType::Int64, false),
        ]);
        let mut batches = Vec::new();
        for begin in (0..n).step_by(64) {
            let keys = (begin..n.min(begin + 64))
                .map(|i| ScalarValue::Int64(if name == "probe" && i == 3 { 2 } else { 1 }))
                .collect::<Vec<_>>();
            let vals = (begin..n.min(begin + 64))
                .map(|i| ScalarValue::Int64(i % 4096))
                .collect::<Vec<_>>();
            let cols = [&keys, &vals].map(|xs| Vector::from_scalars(&DataType::Int64, xs).unwrap());
            batches.push(RowVector::new(Arc::new(schema.clone()), cols.into()).unwrap());
        }
        let table = Arc::new(MemoryTableSource::new(name, schema.clone(), batches));
        sql.register_table(name, table.clone());
        catalog.insert(name.into(), table);
        plans.push(PhysicalPlan::Scan {
            spec: TableScanSpec::new(name, schema),
        });
    }
    for kind in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Full,
        JoinType::Right,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ] {
        let left_only = matches!(kind, JoinType::LeftSemi | JoinType::LeftAnti);
        let mut lhs = plans[0].schema();
        let mut rhs = plans[1].schema();
        if matches!(kind, JoinType::Right | JoinType::Full) {
            for field in &mut lhs.fields {
                field.nullable = true;
            }
        }
        if matches!(kind, JoinType::Left | JoinType::Full) {
            for field in &mut rhs.fields {
                field.nullable = true;
            }
        }
        let schema = if left_only { lhs } else { lhs.merge(&rhs) };
        let plan = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(plans[0].clone()),
            right: Box::new(plans[1].clone()),
            on: vec![(col("probe_k"), col("build_k"))],
            join_type: kind,
            filter: Some(col("probe_v").eq(col("build_v"))),
            schema,
            null_equals_null: Vec::new(),
            output_projection: None,
        };
        let regular = ExecutionConfig::default();
        let collect = |ctx: &ExecutionContext<'_>| {
            let (out, profile) =
                execute_physical_plan(&plan, ctx).unwrap_or_else(|err| panic!("{kind:?}: {err}"));
            let mut rows = out
                .iter()
                .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
                .collect::<Vec<_>>();
            rows.sort();
            (rows, profile)
        };
        let expected = collect(&ExecutionContext::local(&regular, &catalog)).0;
        let pool = MemoryPool::new(64 * 1024);
        let ctx = ExecutionContext::local(&config, &catalog)
            .with_memory_pool(pool.clone())
            .with_sink_runtime(goose_io::io_sink_runtime())
            .with_spill_runtime(Arc::new(goose_io::DiskSpillRuntime::new(scratch.path())));
        let dest = scratch.join(format!("{kind:?}.parquet"));
        let sink = PhysicalPlan::Sink {
            input: Box::new(plan.clone()),
            spec: goose_ir::SinkSpec::new(
                dest.to_string_lossy().into_owned(),
                goose_ir::SinkFormat::Parquet,
                goose_ir::SinkWriteMode::Overwrite,
            ),
        };
        let (_, profile) = goose_exec::execute_sink_plan(&sink, &ctx).unwrap();
        let read = format!("SELECT * FROM read_parquet('{}')", dest.display());
        let actual = collect_typed(&SessionContext::new(), &read).0;
        assert_eq!(actual, expected, "{kind:?}");
        assert!(profile.aggregate_spilled_bytes() > 0);
        assert_eq!(pool.reserved_bytes(), 0);
    }
    goose_test_utils::run_slt_str(
        &mut sql,
        include_str!("../../../tests/sqllogictest/grouped_distinct_replay.slt"),
        "64 KiB grouped DISTINCT",
    )
    .unwrap();
}

#[test]
fn numeric_range_mixed_boundaries_are_exact() {
    let ctx = SessionContext::new();
    for (ty, lo, hi, offset, count) in [
        ("DECIMAL(38,24)", "0", "0.5", "5e-1", 2),
        ("DOUBLE", "-9007199254740992", "1", "9007199254740993", 2),
        ("BIGINT", "0", "9007199254740993", "9007199254740992e0", 1),
        ("DOUBLE", "0", "0.1", "0.1", 1),
        ("REAL", "0", "0.1", "0.1", 1),
    ] {
        let sql = format!(
            "SELECT COUNT(*) OVER (ORDER BY k RANGE BETWEEN CURRENT ROW AND {offset} FOLLOWING),
                    COUNT(*) OVER (ORDER BY k RANGE BETWEEN {offset} PRECEDING AND CURRENT ROW)
             FROM (VALUES (CAST({lo} AS {ty})), (CAST({hi} AS {ty}))) t(k) ORDER BY k"
        );
        let expected = [[count, 1], [1, count]].map(|row| row.map(ScalarValue::Int64).to_vec());
        let df = ctx.fixture_query(&sql).unwrap();
        assert_eq!(
            eval_oracle(df.logical_plan(), &ctx).unwrap(),
            expected,
            "{sql}"
        );
        assert_eq!(collect_typed(&ctx, &sql).0, expected, "{sql}");
    }
}

#[test]
fn numeric_range_matches_row_oracle() {
    let ctx = SessionContext::new();
    for ty in [
        "TINYINT",
        "SMALLINT",
        "INT",
        "BIGINT",
        "UINT8",
        "UINT16",
        "UINT32",
        "UINT64",
        "REAL",
        "DOUBLE",
        "DECIMAL(12,2)",
    ] {
        for order in [
            "ASC NULLS FIRST",
            "ASC NULLS LAST",
            "DESC NULLS FIRST",
            "DESC NULLS LAST",
        ] {
            let sql = format!(
                "SELECT id,
                    SUM(v) OVER (w RANGE 2 PRECEDING),
                    AVG(v) OVER (w RANGE BETWEEN CURRENT ROW AND 1.5 FOLLOWING),
                    COUNT(*) OVER (w RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING),
                    MIN(v) OVER (w RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING),
                    MAX(v) OVER (w RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING),
                    FIRST_VALUE(v) OVER (w RANGE BETWEEN 1 PRECEDING AND CURRENT ROW),
                    LAST_VALUE(v) OVER (w RANGE BETWEEN CURRENT ROW AND 2e0 FOLLOWING)
                 FROM (SELECT id, v, CAST(v AS {ty}) AS k
                       FROM (VALUES (0,NULL),(1,3),(2,4),(3,4),(4,6),(5,10),(6,NULL)) t(id,v)) q
                 WINDOW w AS (ORDER BY k {order}) ORDER BY id"
            );
            let df = ctx.fixture_query(&sql).unwrap();
            let expected = eval_oracle(df.logical_plan(), &ctx).unwrap();
            assert_eq!(collect_typed(&ctx, &sql).0, expected, "{sql}");
        }
    }
}

#[test]
fn null_safe_hash_join_matches_row_oracle_and_spills() {
    let sql = "
        SELECT l.tag, r.tag, 12 / NULLIFZERO(l.tag - 2)
        FROM (
            VALUES (CAST('NaN' AS DOUBLE), 1), (CAST('-0.0' AS DOUBLE), 2), (NULL, 3)
        ) AS l(k, tag)
        JOIN (
            VALUES (CAST('nan' AS DOUBLE), 4), (0.0, 5), (NULL, 6), (3.0, 7)
        ) AS r(k, tag)
        ON l.k IS NOT DISTINCT FROM r.k
        ORDER BY l.tag, r.tag";
    let ctx = SessionContext::new();
    let df = ctx.fixture_query(sql).unwrap();
    let oracle = eval_oracle(df.logical_plan(), &ctx).unwrap();
    let plan = df.physical_plan().unwrap().display_tree();
    assert!(
        plan.lines()
            .any(|line| { line.contains("HashJoinExec") && line.contains("IS NOT DISTINCT FROM") }),
        "{plan}"
    );
    assert_eq!(collect_typed(&ctx, sql).0, oracle);

    let disk = TestDir::new("null-safe-grace-join");
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(128)
        .with_morsel_size(2048)
        .with_memory_limit_bytes(Some(512 * 1024));
    let ctx = SessionContext::with_config(config).with_spill_dir(disk.path());
    let sql = "
        SELECT COUNT(*)
        FROM (SELECT CASE WHEN value % 8192 = 0 THEN NULL ELSE value END AS k FROM range(40000) AS t(value)) AS l
        FULL OUTER JOIN
             (SELECT CASE WHEN value % 8192 = 0 THEN NULL ELSE value END AS k FROM range(40000) AS t(value)) AS r
        ON l.k IS NOT DISTINCT FROM r.k";
    let (actual, spilled) = collect_typed(&ctx, sql);
    assert_eq!(actual, [[ScalarValue::Int64(40020)]]);
    assert!(
        spilled > 0,
        "the null-safe hash join must exercise Grace spill"
    );
}

#[test]
fn fused_cross_joined_scalar_aggregates_factor_common_conjuncts_and_handle_nulls() {
    let mut ctx = SessionContext::new();
    for (name, query) in [
        (
            "store_sales",
            "SELECT * FROM (VALUES
                (1, 10, 100), (2, 10, 100), (3, 10, 100), (4, 20, 100),
                (1, 30, 100), (2, 10, 200), (NULL, 10, 100), (5, 10, 100)
            ) AS t(ss_sold_time_sk, ss_hdemo_sk, ss_store_sk)",
        ),
        (
            "household_demographics",
            "SELECT * FROM (VALUES
                (10, 4, 6), (20, 2, 4), (30, 4, 9), (40, NULL, 1)
            ) AS t(hd_demo_sk, hd_dep_count, hd_vehicle_count)",
        ),
        (
            "time_dim",
            "SELECT * FROM (VALUES
                (1, 8, 45), (2, 9, 15), (3, 9, 45), (4, 8, NULL), (5, NULL, 30)
            ) AS t(t_time_sk, t_hour, t_minute)",
        ),
        (
            "store",
            "SELECT * FROM (VALUES
                (100, 'ese'), (200, 'other')
            ) AS t(s_store_sk, s_store_name)",
        ),
    ] {
        let batches = ctx.fixture_query(query).unwrap().collect().unwrap();
        let schema = (*batches[0].schema).clone();
        ctx.register_memory(name, schema, batches);
    }

    // DS88-shaped 3-branch cross-joined scalar aggregate with constant-foldable arithmetic (4+2),
    // shared join/dimension conjuncts, and NULL values in D_i (t_hour/t_minute) & C (hd_dep_count).
    let ds88_like = "
        SELECT * FROM
          (SELECT count(*) h8_30_to_9
           FROM store_sales, household_demographics, time_dim, store
           WHERE ss_sold_time_sk = time_dim.t_time_sk
             AND ss_hdemo_sk = household_demographics.hd_demo_sk
             AND ss_store_sk = s_store_sk
             AND time_dim.t_hour = 8 AND time_dim.t_minute >= 30
             AND ((household_demographics.hd_dep_count = 4 AND household_demographics.hd_vehicle_count <= 4+2)
               OR (household_demographics.hd_dep_count = 2 AND household_demographics.hd_vehicle_count <= 2+2))
             AND store.s_store_name = 'ese') s1,
          (SELECT count(*) h9_to_9_30
           FROM store_sales, household_demographics, time_dim, store
           WHERE ss_sold_time_sk = time_dim.t_time_sk
             AND ss_hdemo_sk = household_demographics.hd_demo_sk
             AND ss_store_sk = s_store_sk
             AND time_dim.t_hour = 9 AND time_dim.t_minute < 30
             AND ((household_demographics.hd_dep_count = 4 AND household_demographics.hd_vehicle_count <= 4+2)
               OR (household_demographics.hd_dep_count = 2 AND household_demographics.hd_vehicle_count <= 2+2))
             AND store.s_store_name = 'ese') s2,
          (SELECT count(*) h9_30_to_10
           FROM store_sales, household_demographics, time_dim, store
           WHERE ss_sold_time_sk = time_dim.t_time_sk
             AND ss_hdemo_sk = household_demographics.hd_demo_sk
             AND ss_store_sk = s_store_sk
             AND time_dim.t_hour = 9 AND time_dim.t_minute >= 30
             AND ((household_demographics.hd_dep_count = 4 AND household_demographics.hd_vehicle_count <= 4+2)
               OR (household_demographics.hd_dep_count = 2 AND household_demographics.hd_vehicle_count <= 2+2))
             AND store.s_store_name = 'ese') s3";

    let df = ctx.fixture_query(ds88_like).unwrap();
    let oracle = eval_oracle(df.logical_plan(), &ctx).unwrap();
    let plan = df.physical_plan().unwrap().display_tree();
    assert_eq!(
        plan.matches("store_sales").count(),
        1,
        "expected single store_sales scan:\n{plan}"
    );
    assert!(
        !plan.contains("SharedCteExec"),
        "fused DS88 plan must not materialize SharedCteExec:\n{plan}"
    );
    assert_eq!(
        plan.matches("HashAggExec").count(),
        1,
        "expected single HashAggExec:\n{plan}"
    );
    assert_eq!(collect_typed(&ctx, ds88_like).0, oracle);
    assert_eq!(
        oracle,
        [[
            ScalarValue::Int64(1),
            ScalarValue::Int64(1),
            ScalarValue::Int64(1),
        ]]
    );

    // Partial-overlap guard: conjunct present in only 2 of 3 branches must NOT be lifted into
    // the shared outer filter (s3 omits s_store_name = 'ese' and must still count store 200).
    let partial_common = "
        SELECT * FROM
          (SELECT count(*) c1
           FROM store_sales, household_demographics, time_dim, store
           WHERE ss_sold_time_sk = time_dim.t_time_sk
             AND ss_hdemo_sk = household_demographics.hd_demo_sk
             AND ss_store_sk = s_store_sk
             AND time_dim.t_hour = 8 AND time_dim.t_minute >= 30
             AND store.s_store_name = 'ese') s1,
          (SELECT count(*) c2
           FROM store_sales, household_demographics, time_dim, store
           WHERE ss_sold_time_sk = time_dim.t_time_sk
             AND ss_hdemo_sk = household_demographics.hd_demo_sk
             AND ss_store_sk = s_store_sk
             AND time_dim.t_hour = 9 AND time_dim.t_minute < 30
             AND store.s_store_name = 'ese') s2,
          (SELECT count(*) c3
           FROM store_sales, household_demographics, time_dim, store
           WHERE ss_sold_time_sk = time_dim.t_time_sk
             AND ss_hdemo_sk = household_demographics.hd_demo_sk
             AND ss_store_sk = s_store_sk
             AND time_dim.t_hour = 9 AND time_dim.t_minute < 30) s3";
    let df2 = ctx.fixture_query(partial_common).unwrap();
    let oracle2 = eval_oracle(df2.logical_plan(), &ctx).unwrap();
    let plan2 = df2.physical_plan().unwrap().display_tree();
    assert_eq!(
        plan2.matches("store_sales").count(),
        1,
        "expected single store_sales scan on partial overlap:\n{plan2}"
    );
    assert_eq!(collect_typed(&ctx, partial_common).0, oracle2);
    // s2 counts store 100 only (1 row); s3 counts store 100 + store 200 (2 rows).
    assert_eq!(
        oracle2,
        [[
            ScalarValue::Int64(2),
            ScalarValue::Int64(1),
            ScalarValue::Int64(2),
        ]]
    );

    // Subsumed branch (only common C, no D_i) paired with filtered branch (C AND D_2) with NULLs
    // in both D_2 and aggregate argument.
    let subsumed = "
        SELECT * FROM
          (SELECT count(*) c_all, sum(ss_sold_time_sk) s_all
           FROM store_sales, household_demographics, time_dim, store
           WHERE ss_sold_time_sk = time_dim.t_time_sk
             AND ss_hdemo_sk = household_demographics.hd_demo_sk
             AND ss_store_sk = s_store_sk
             AND store.s_store_name = 'ese') s1,
          (SELECT count(*) c_sub, sum(ss_sold_time_sk) s_sub
           FROM store_sales, household_demographics, time_dim, store
           WHERE ss_sold_time_sk = time_dim.t_time_sk
             AND ss_hdemo_sk = household_demographics.hd_demo_sk
             AND ss_store_sk = s_store_sk
             AND store.s_store_name = 'ese'
             AND time_dim.t_minute >= 30) s2";
    let df3 = ctx.fixture_query(subsumed).unwrap();
    let oracle3 = eval_oracle(df3.logical_plan(), &ctx).unwrap();
    let plan3 = df3.physical_plan().unwrap().display_tree();
    assert_eq!(plan3.matches("store_sales").count(), 1, "{plan3}");
    assert_eq!(collect_typed(&ctx, subsumed).0, oracle3);
}
