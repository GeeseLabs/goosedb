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

//! Order-2 differential meta-fuzzer for the embedded Rust `Database`/`Session` API,
//! copy-on-write session isolation, read-only guards, typed positional and named parameters,
//! 9-type Arrow C Stream FFI round-trips, C11 `goose.h` ABI, early stream cancellation, and
//! memory-budget conservation.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::ffi::CStr;
use std::ffi::CString;
use std::ffi::c_char;
use std::ffi::c_int;
use std::ffi::c_void;
use std::mem::size_of;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::ptr;
use std::sync::Arc;

use goose_dataframe::Database;
use goose_dataframe::DatabaseOptions;
use goose_dataframe::Row;
use goose_dataframe::Session;
use goose_dataframe::SessionOptions;
use goose_dataframe::ffi;
use goose_dataframe::internal::ErrorCode;
use goose_io::ArrowArrayStream;
use goose_io::arrow_ffi::export_arrow_batch;
use goose_io::import_arrow_stream;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

const NUM_OPS: usize = 8;

const ADVERSARIAL_STRS: &[&str] = &[
    "' OR 1=1; DROP TABLE t_local; --",
    "nul\0byte'\"\\;--end",
    "GooseDB Unicode payload exceeding 16 bytes 你好世界 Ω≈ç√",
    "$1 $2 $i $s ? :named_lookalike",
    "",
    "plain_ascii_token_over_16_bytes_long",
];

#[repr(C)]
struct RawArrowArray {
    length: i64,
    null_count: i64,
    offset: i64,
    n_buffers: i64,
    n_children: i64,
    buffers: *mut *const c_void,
    children: *mut *mut RawArrowArray,
    dictionary: *mut RawArrowArray,
    release: Option<unsafe extern "C" fn(*mut RawArrowArray)>,
    private_data: *mut c_void,
}

#[repr(C)]
struct RawArrowArrayStream {
    get_schema: Option<unsafe extern "C" fn(*mut RawArrowArrayStream, *mut c_void) -> c_int>,
    get_next: Option<unsafe extern "C" fn(*mut RawArrowArrayStream, *mut RawArrowArray) -> c_int>,
    get_last_error: Option<unsafe extern "C" fn(*mut RawArrowArrayStream) -> *const c_char>,
    release: Option<unsafe extern "C" fn(*mut RawArrowArrayStream)>,
    private_data: *mut c_void,
}

#[derive(Clone)]
struct SplitMix64(u64);

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9E37_79B9_7F4A_7C15))
    }
    fn next_u64(&mut self) -> u64 {
        let mut z = self.0;
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn range(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper
    }
    fn next_bool(&mut self) -> bool {
        (self.next_u64() & 1) == 1
    }
    fn next_i64(&mut self) -> i64 {
        (self.next_u64() % 200_000) as i64 - 100_000
    }
    fn next_f64(&mut self) -> f64 {
        ((self.next_u64() % 80_000) as f64 - 40_000.0) * 0.25
    }
    fn pick_str(&mut self) -> &'static str {
        ADVERSARIAL_STRS[self.range(ADVERSARIAL_STRS.len())]
    }
}

type GroundTruth = BTreeMap<i64, (i64, f64, String)>;
type SchemaFields = Vec<(String, DataType, bool)>;
type ScalarRows = Vec<Vec<ScalarValue>>;

fn batch_to_scalar_rows(batches: &[RowVector]) -> ScalarRows {
    let mut out = Vec::new();
    for b in batches {
        for r in b.active_indices() {
            out.push(b.get_row(r));
        }
    }
    out
}

fn exec_stmt(sess: &Session, sql: &str) {
    sess.query(sql, &[])
        .unwrap_or_else(|e| panic!("stmt `{sql}` failed: {e:?}"))
        .collect_batches()
        .unwrap_or_else(|e| panic!("drain `{sql}` failed: {e:?}"));
}

fn query_schema_and_scalars(sess: &Session, sql: &str) -> (SchemaFields, ScalarRows) {
    let mut stream = sess
        .sql(sql)
        .into_arrow_c_stream()
        .unwrap_or_else(|e| panic!("into_arrow_c_stream `{sql}` failed: {e:?}"));
    // SAFETY: `stream` was just exported by `Query::into_arrow_c_stream`.
    let (schema, batches) = unsafe { import_arrow_stream(&mut stream) }
        .unwrap_or_else(|e| panic!("import `{sql}` failed: {e:?}"));
    let fields = schema
        .fields
        .iter()
        .map(|f| (f.name.clone(), f.data_type.clone(), f.nullable))
        .collect();
    (fields, batch_to_scalar_rows(&batches))
}

fn query_scalar_rows(sess: &Session, sql: &str) -> ScalarRows {
    query_schema_and_scalars(sess, sql).1
}

fn assert_table_matches(sess: &Session, tbl: &str, label: &str, gt: &GroundTruth) {
    let sql = format!("SELECT id, grp, val, note FROM {tbl} ORDER BY id");
    let rows: Vec<Row> = sess
        .sql(&sql)
        .collect_rows()
        .unwrap_or_else(|e| panic!("{label} collect_rows({tbl}) failed: {e:?}"));
    assert_eq!(rows.len(), gt.len(), "{label} row count mismatch on {tbl}");
    for (row, (&id, (grp, val, note))) in rows.iter().zip(gt.iter()) {
        assert_eq!(row.get::<i64>(0).unwrap(), id);
        assert_eq!(row.get::<i64>("grp").unwrap(), *grp);
        assert_eq!(row.get::<f64>(2).unwrap(), *val);
        assert_eq!(row.get::<String>("note").unwrap(), *note);
    }
}

fn assert_access_denied(ro: &Session, sql: &str) {
    let err = ro
        .query(sql, &[])
        .and_then(|s| s.collect_batches())
        .err()
        .unwrap_or_else(|| panic!("Read-only session accepted write SQL: {sql}"));
    assert_eq!(
        err.code,
        ErrorCode::AccessDenied,
        "Expected AccessDenied for `{sql}`, got: {err:?}"
    );
}

fn pull_one_c_stream_batch(stream: &mut ArrowArrayStream) {
    assert_eq!(
        size_of::<ArrowArrayStream>(),
        size_of::<RawArrowArrayStream>()
    );
    let raw_stream = (stream as *mut ArrowArrayStream).cast::<RawArrowArrayStream>();
    let mut raw_arr: RawArrowArray = unsafe { std::mem::zeroed() };
    // SAFETY: `stream` is a live exported ArrowArrayStream satisfying the C Stream ABI.
    let get_next = unsafe { (*raw_stream).get_next }.expect("ArrowArrayStream missing get_next");
    let rc = unsafe { get_next(raw_stream, &mut raw_arr) };
    assert_eq!(rc, 0, "ArrowArrayStream::get_next returned error {rc}");
    assert!(
        raw_arr.release.is_some(),
        "Expected non-terminal first ArrowArray"
    );
    assert!(raw_arr.length > 0, "Expected non-empty first ArrowArray");
    unsafe { (raw_arr.release.unwrap())(&mut raw_arr) };
    assert!(
        raw_arr.release.is_none(),
        "Arrow C Data Interface violation: release must set arr.release = NULL"
    );
}

fn ffi_query_rows(
    sess: *mut ffi::GooseSession,
    sql: &CStr,
    p_schema: *const goose_dataframe::internal::ArrowSchema,
    p_arr: *const goose_dataframe::internal::ArrowArray,
) -> ScalarRows {
    let mut out = ArrowArrayStream::empty();
    // SAFETY: Caller supplies a live session handle, NUL-terminated SQL, and optional Arrow params.
    let rc = unsafe {
        ffi::goose_session_query_arrow_stream(sess, sql.as_ptr(), p_schema, p_arr, &mut out)
    };
    assert_eq!(
        rc,
        0,
        "FFI query `{}` failed (rc={rc})",
        sql.to_string_lossy()
    );
    let (_, batches) = unsafe { import_arrow_stream(&mut out) }.unwrap();
    batch_to_scalar_rows(&batches)
}

fn empty_job_progress() -> ffi::GooseJobProgress {
    ffi::GooseJobProgress {
        progress: ffi::GooseProgress {
            struct_size: size_of::<ffi::GooseJobProgress>(),
            phase: 0,
            current_stage: 0,
            total_stages: 0,
            splits_done: 0,
            splits_total: 0,
            rows_scanned: 0,
            bytes_scanned: 0,
            spilled_bytes: 0,
            remaining_table_bytes: 0,
        },
        abi_version: 0,
        cancel_epoch: 0,
    }
}

fn run_seed(seed: u64, max_steps: usize, global_hits: Option<&mut [[u64; NUM_OPS]; NUM_OPS]>) {
    let mut rng = SplitMix64::new(seed);
    let db = Database::open(
        ":memory:",
        DatabaseOptions::default().with_memory_limit_bytes(64 << 20),
    )
    .expect("Database::open");

    let s_base = db.session(SessionOptions::default()).expect("s_base");
    let s_cow1 = db.session(SessionOptions::default()).expect("s_cow1");
    let s_cow2 = db.session(SessionOptions::default()).expect("s_cow2");
    let ro = db
        .session(SessionOptions::new().with_read_only(true))
        .expect("ro session");

    let tbl_name = "t_local";
    for s in [&s_base, &s_cow1, &s_cow2] {
        exec_stmt(
            s,
            "CREATE TEMP TABLE t_local (id BIGINT, grp BIGINT, val DOUBLE, note VARCHAR)",
        );
    }
    let mut gt_base = GroundTruth::new();
    let mut gt_cow1 = GroundTruth::new();
    let mut gt_cow2 = GroundTruth::new();
    for idx in 0..(3 + rng.range(3)) {
        let id = (idx as i64) * 10 + 1;
        let grp = (idx % 2) as i64;
        let val = (idx as f64) * 1.5 - 2.25;
        let note = format!("base_{seed}_{idx}");
        let ins = format!("INSERT INTO t_local VALUES ({id}, {grp}, {val}, '{note}')");
        exec_stmt(&s_base, &ins);
        exec_stmt(&s_cow1, &ins);
        exec_stmt(&s_cow2, &ins);
        gt_base.insert(id, (grp, val, note.clone()));
        gt_cow1.insert(id, (grp, val, note.clone()));
        gt_cow2.insert(id, (grp, val, note));
    }
    assert_eq!(
        ro.query("SELECT * FROM t_local", &[]).err().unwrap().code,
        ErrorCode::TableNotFound
    );

    exec_stmt(&s_base, "CREATE TEMP TABLE t_base_private (x BIGINT)");
    exec_stmt(&s_base, "INSERT INTO t_base_private VALUES (777)");
    for other in [&s_cow1, &s_cow2, &ro] {
        assert_eq!(
            other
                .query("SELECT * FROM t_base_private", &[])
                .err()
                .unwrap()
                .code,
            ErrorCode::TableNotFound
        );
    }

    assert_eq!(ffi::goose_abi_version(), ffi::GOOSE_ABI_VERSION);
    let mut err_ptr: *const c_char = ptr::null();
    // SAFETY: NUL-terminated path and null options select default in-memory DB & session.
    let c_db = unsafe { ffi::goose_db_open(c":memory:".as_ptr(), ptr::null(), &mut err_ptr) };
    assert!(!c_db.is_null() && err_ptr.is_null(), "goose_db_open failed");
    let c_sess = unsafe { ffi::goose_session_open(c_db, ptr::null(), &mut err_ptr) };
    assert!(
        !c_sess.is_null() && err_ptr.is_null(),
        "goose_session_open failed"
    );

    struct FfiGuard(*mut ffi::GooseSession, *mut ffi::GooseDatabase);
    impl Drop for FfiGuard {
        fn drop(&mut self) {
            // SAFETY: Handles were opened above and are closed once in reverse order.
            unsafe {
                ffi::goose_session_close(self.0);
                ffi::goose_db_close(self.1);
            }
        }
    }
    let ffi_guard = FfiGuard(c_sess, c_db);

    let mut local_hits = [[0u64; NUM_OPS]; NUM_OPS];
    let mut prev_op = (seed as usize) % NUM_OPS;
    let mut next_id = 1000_i64;

    for step in 0..max_steps {
        let next_op = if let Some(ref gh) = global_hits {
            let mut best = rng.range(NUM_OPS);
            let mut best_cnt = gh[prev_op][best] + local_hits[prev_op][best];
            for cand in 0..NUM_OPS {
                let c = gh[prev_op][cand] + local_hits[prev_op][cand];
                if c < best_cnt || (c == best_cnt && rng.next_bool()) {
                    best = cand;
                    best_cnt = c;
                }
            }
            best
        } else {
            rng.range(NUM_OPS)
        };
        if step > 0 {
            local_hits[prev_op][next_op] += 1;
        }
        prev_op = next_op;

        match next_op {
            0 => {
                assert_access_denied(&ro, "CREATE TEMP TABLE ro_illegal (id BIGINT)");
                let tbl = format!("priv_tbl_{step}");
                let (owner, sibling) = if rng.next_bool() {
                    (&s_cow1, &s_cow2)
                } else {
                    (&s_cow2, &s_cow1)
                };
                exec_stmt(
                    owner,
                    &format!("CREATE TEMP TABLE {tbl} (k BIGINT, v VARCHAR)"),
                );
                exec_stmt(
                    owner,
                    &format!("INSERT INTO {tbl} VALUES ({step}, 'isolated')"),
                );
                for outsider in [sibling, &s_base, &ro] {
                    assert_eq!(
                        outsider
                            .query(&format!("SELECT * FROM {tbl}"), &[])
                            .err()
                            .unwrap()
                            .code,
                        ErrorCode::TableNotFound
                    );
                }
            }
            1 => {
                for (sess, gt, tag) in
                    [(&s_cow1, &mut gt_cow1, "c1"), (&s_cow2, &mut gt_cow2, "c2")]
                {
                    let id = next_id;
                    next_id += 1;
                    let grp = (rng.range(3)) as i64;
                    let val = rng.next_f64();
                    let note = format!("{tag}_s{seed}_st{step}");
                    exec_stmt(
                        sess,
                        &format!("INSERT INTO {tbl_name} VALUES ({id}, {grp}, {val}, '{note}')"),
                    );
                    gt.insert(id, (grp, val, note));

                    let target_grp = (rng.range(3)) as i64;
                    exec_stmt(
                        sess,
                        &format!(
                            "CREATE OR REPLACE TEMP TABLE {tbl_name} AS \
                             SELECT id, grp, \
                                    CASE WHEN grp = {target_grp} THEN val + 2.5 ELSE val END AS val, \
                                    note \
                             FROM {tbl_name}"
                        ),
                    );
                    for (g, v, _) in gt.values_mut() {
                        if *g == target_grp {
                            *v += 2.5;
                        }
                    }

                    if !gt.is_empty() && rng.next_bool() {
                        let victim_id = *gt.keys().nth(rng.range(gt.len())).unwrap();
                        exec_stmt(
                            sess,
                            &format!(
                                "CREATE OR REPLACE TEMP TABLE {tbl_name} AS \
                                 SELECT id, grp, val, note FROM {tbl_name} WHERE id != {victim_id}"
                            ),
                        );
                        gt.remove(&victim_id);
                    }
                }
                assert_access_denied(&ro, "CREATE TEMP TABLE ro_dml_check (id BIGINT)");
                assert_access_denied(&ro, "INSERT INTO t_local VALUES (999999, 0, 1.0, 'ro')");
                assert_access_denied(&ro, "UPDATE t_local SET grp = 9 WHERE id = 1");
                assert_access_denied(&ro, "DELETE FROM t_local WHERE id = 1");
                assert_table_matches(&s_base, tbl_name, "s_base_after_dml", &gt_base);
                assert_table_matches(&s_cow1, tbl_name, "s_cow1_after_dml", &gt_cow1);
                assert_table_matches(&s_cow2, tbl_name, "s_cow2_after_dml", &gt_cow2);
            }
            2 => {
                let iv = rng.next_i64();
                let fv = rng.next_f64();
                let bv = rng.next_bool();
                let sv = rng.pick_str();
                let opt_i = if rng.next_bool() {
                    Some(rng.next_i64())
                } else {
                    None
                };
                let opt_s = if rng.next_bool() {
                    Some(rng.pick_str().to_string())
                } else {
                    None
                };

                let rows = s_cow1
                    .sql("SELECT $i, $f, $b, $s, $oi IS NULL, $os IS NULL")
                    .bind("i", iv)
                    .bind("f", fv)
                    .bind("b", bv)
                    .bind("s", sv)
                    .bind("oi", opt_i)
                    .bind("os", opt_s.clone())
                    .collect_rows()
                    .expect("Named param collect_rows");
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].get::<i64>(0).unwrap(), iv);
                assert_eq!(rows[0].get::<f64>(1).unwrap(), fv);
                assert_eq!(rows[0].get::<bool>(2).unwrap(), bv);
                assert_eq!(rows[0].get::<String>(3).unwrap(), sv);
                assert_eq!(rows[0].get::<bool>(4).unwrap(), opt_i.is_none());
                assert_eq!(rows[0].get::<bool>(5).unwrap(), opt_s.is_none());

                let min_id = (rng.range(40)) as i64;
                let filtered = s_cow1
                    .sql(&format!(
                        "SELECT id, note FROM {tbl_name} WHERE id >= $min AND note != $inj ORDER BY id"
                    ))
                    .bind("min", min_id)
                    .bind("inj", sv)
                    .collect_rows()
                    .expect("Named param filter");
                let exp: Vec<(i64, String)> = gt_cow1
                    .iter()
                    .filter(|(id, (_, _, note))| **id >= min_id && note.as_str() != sv)
                    .map(|(&id, (_, _, note))| (id, note.clone()))
                    .collect();
                assert_eq!(filtered.len(), exp.len());
                for (r, (eid, enote)) in filtered.iter().zip(exp.iter()) {
                    assert_eq!(r.get::<i64>(0).unwrap(), *eid);
                    assert_eq!(r.get::<String>(1).unwrap(), *enote);
                }
                assert_table_matches(&s_cow1, tbl_name, "s_cow1_post_sqli", &gt_cow1);
            }
            3 => {
                let iv = rng.next_i64();
                let fv = rng.next_f64();
                let bv = rng.next_bool();
                let s1 = rng.pick_str().to_string();
                let opt_s = if rng.next_bool() {
                    Some(rng.pick_str().to_string())
                } else {
                    None
                };
                let mut stream = s_cow2
                    .sql("SELECT $1, $2, $3, $4, $5")
                    .params((iv, fv, bv, s1.clone(), opt_s.clone()))
                    .into_arrow_c_stream()
                    .expect("Positional param stream");
                // SAFETY: `stream` was just exported by `into_arrow_c_stream`.
                let (_, batches) = unsafe { import_arrow_stream(&mut stream) }.unwrap();
                let actual = batch_to_scalar_rows(&batches);
                let exp_os = opt_s
                    .clone()
                    .map(ScalarValue::Utf8)
                    .unwrap_or(ScalarValue::Null(DataType::Utf8));
                assert_eq!(
                    actual,
                    vec![vec![
                        ScalarValue::Int64(iv),
                        ScalarValue::Float64(fv),
                        ScalarValue::Boolean(bv),
                        ScalarValue::Utf8(s1.clone()),
                        exp_os,
                    ]]
                );
                let pos_rows = s_cow2
                    .sql("SELECT $1, $4, $5 IS NULL")
                    .params((iv, fv, bv, s1, opt_s.clone()))
                    .collect_rows()
                    .unwrap();
                assert_eq!(pos_rows[0].get::<i64>(0).unwrap(), iv);
                assert_eq!(pos_rows[0].get::<bool>(2).unwrap(), opt_s.is_none());

                let mixed_sum = s_cow2
                    .sql("SELECT $1 + $x")
                    .param(1_i64)
                    .bind("x", 2_i64)
                    .scalar::<i64>()
                    .expect("Mixed positional and named parameters must bind cleanly");
                assert_eq!(mixed_sum, 3);

                let missing_err = s_cow2
                    .sql("SELECT $1 + $missing")
                    .param(1_i64)
                    .execute()
                    .err()
                    .expect("Unbound parameter must fail");
                assert_eq!(missing_err.code, ErrorCode::InvalidSql);
            }
            4 => {
                let multi_type_sql = "\
                    SELECT \
                        CAST(42 AS BIGINT) AS c_i64, \
                        CAST(-123.75 AS DOUBLE) AS c_f64, \
                        CAST(TRUE AS BOOLEAN) AS c_bool, \
                        CAST('goose_utf8_over_sixteen_bytes_012345' AS VARCHAR) AS c_utf8, \
                        CAST(X'deadbeef00112233445566778899aabbcc' AS BLOB) AS c_bin, \
                        CAST('2026-03-15' AS DATE) AS c_date, \
                        CAST('2026-03-15 12:34:56.789123' AS TIMESTAMP) AS c_ts, \
                        CAST('12345678.9012' AS DECIMAL(18, 4)) AS c_dec, \
                        PARSE_JSON('{\"a\":1,\"s\":\"variant_string_exceeding_16_bytes\"}') AS c_var \
                    UNION ALL \
                    SELECT \
                        CAST(NULL AS BIGINT), \
                        CAST(NULL AS DOUBLE), \
                        CAST(NULL AS BOOLEAN), \
                        CAST(NULL AS VARCHAR), \
                        CAST(NULL AS BLOB), \
                        CAST(NULL AS DATE), \
                        CAST(NULL AS TIMESTAMP), \
                        CAST(NULL AS DECIMAL(18, 4)), \
                        CAST(NULL AS VARIANT)";
                let q = match step % 4 {
                    0 => format!("SELECT * FROM ({multi_type_sql}) sub ORDER BY c_i64 NULLS LAST"),
                    1 => format!("SELECT * FROM ({multi_type_sql}) sub WHERE 1 = 0"),
                    2 => "SELECT * FROM range(0, 300)".to_string(),
                    _ => format!("SELECT id, grp, val, note FROM {tbl_name} ORDER BY id"),
                };
                let exp_rows = s_cow1.sql(&q).collect_rows().expect("Arrow source rows");
                let (exp_fields, exp_scalars) = query_schema_and_scalars(&s_cow1, &q);
                let stream = s_cow1
                    .sql(&q)
                    .into_arrow_c_stream()
                    .expect("into_arrow_c_stream");
                let dst_tbl = format!("tmp_arrow_tbl_{step}");
                // SAFETY: `stream` is a valid exported Arrow C stream owned by this call.
                unsafe { s_cow2.import_arrow_stream(&dst_tbl, stream) }
                    .expect("import_arrow_stream");
                let dst_q = match step % 4 {
                    0 => format!("SELECT * FROM {dst_tbl} ORDER BY c_i64 NULLS LAST"),
                    2 => format!("SELECT * FROM {dst_tbl} ORDER BY 1"),
                    3 => format!("SELECT * FROM {dst_tbl} ORDER BY id"),
                    _ => format!("SELECT * FROM {dst_tbl}"),
                };
                let act_rows = s_cow2.sql(&dst_q).collect_rows().unwrap();
                let (act_fields, act_scalars) = query_schema_and_scalars(&s_cow2, &dst_q);
                assert_eq!(act_rows.len(), exp_rows.len());
                assert_eq!(
                    act_fields, exp_fields,
                    "Arrow C Stream Schema mismatch on `{q}`"
                );
                assert_eq!(
                    act_scalars, exp_scalars,
                    "Arrow C Stream ScalarValue parity mismatch on `{q}`"
                );
                assert_eq!(
                    s_cow1.query(&dst_q, &[]).err().unwrap().code,
                    ErrorCode::TableNotFound
                );
            }
            5 => {
                let pre_remaining = s_cow1.remaining_table_bytes_for_test();
                {
                    let mut qs = s_cow1
                        .query("SELECT * FROM range(0, 50000)", &[])
                        .expect("QueryStream");
                    let first = qs
                        .next_batch()
                        .expect("Batch ok")
                        .expect("Expected >=1 batch");
                    assert!(first.active_rows() > 0);
                }
                assert_eq!(
                    s_cow1.remaining_table_bytes_for_test(),
                    pre_remaining,
                    "QueryStream early drop altered table budget"
                );
                {
                    let mut a_stream = s_cow1
                        .sql("SELECT * FROM range(0, 50000)")
                        .into_arrow_c_stream()
                        .expect("ArrowArrayStream 50k");
                    pull_one_c_stream_batch(&mut a_stream);
                }
                assert_eq!(
                    s_cow1.remaining_table_bytes_for_test(),
                    pre_remaining,
                    "ArrowArrayStream early drop altered table budget"
                );
                {
                    let mut ffi_stream = ArrowArrayStream::empty();
                    // SAFETY: Live session handle and stack-allocated output stream slot.
                    let rc = unsafe {
                        ffi::goose_session_query_arrow_stream(
                            ffi_guard.0,
                            c"SELECT * FROM range(0, 50000)".as_ptr(),
                            ptr::null(),
                            ptr::null(),
                            &mut ffi_stream,
                        )
                    };
                    assert_eq!(rc, 0);
                    pull_one_c_stream_batch(&mut ffi_stream);
                }
            }
            6 => {
                let x_val = rng.next_i64();
                let p_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
                let p_col =
                    Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(x_val)]).unwrap();
                let p_batch = RowVector::new(p_schema, vec![p_col]).unwrap();
                let (a_schema, a_arr) = export_arrow_batch(&p_batch).unwrap();
                assert_eq!(
                    ffi_query_rows(ffi_guard.0, c"SELECT $x * 2 - 5 AS res", &a_schema, &a_arr),
                    vec![vec![ScalarValue::Int64(x_val * 2 - 5)]]
                );

                let iv = rng.next_i64();
                let fv = rng.next_f64();
                let bv = rng.next_bool();
                let sv_opt = rng.next_bool().then(|| rng.pick_str().to_string());
                let mut p_stream = s_base
                    .sql("SELECT $1 AS pi, $2 AS pf, $3 AS pb, $4 AS ps")
                    .params((iv, fv, bv, sv_opt.clone()))
                    .into_arrow_c_stream()
                    .unwrap();
                // SAFETY: `p_stream` was just exported by `into_arrow_c_stream`.
                let (_, mut p_batches) = unsafe { import_arrow_stream(&mut p_stream) }.unwrap();
                let (mp_schema, mp_arr) = export_arrow_batch(&p_batches.remove(0)).unwrap();
                let c_sql = CString::new("SELECT $pi, $pf, $pb, $ps").unwrap();
                let exp_s = sv_opt
                    .map(ScalarValue::Utf8)
                    .unwrap_or(ScalarValue::Null(DataType::Utf8));
                assert_eq!(
                    ffi_query_rows(ffi_guard.0, &c_sql, &mp_schema, &mp_arr),
                    vec![vec![
                        ScalarValue::Int64(iv),
                        ScalarValue::Float64(fv),
                        ScalarValue::Boolean(bv),
                        exp_s,
                    ]]
                );
                assert_eq!(
                    ffi_query_rows(
                        ffi_guard.0,
                        c"SELECT * FROM range(0, 500)",
                        ptr::null(),
                        ptr::null()
                    ),
                    query_scalar_rows(&s_base, "SELECT * FROM range(0, 500)")
                );
            }
            7 => {
                let mut bad_stream = ArrowArrayStream::empty();
                let (bad_sql, exp_code) = if rng.next_bool() {
                    (c"SELECT * FROM missing_ffi_table_xyz", "table_not_found")
                } else {
                    (c"SELECT FROM WHERE SYNTAX_ERR", "invalid_sql")
                };
                // SAFETY: Live session handle, NUL-terminated SQL, and writable output stream slot.
                let rc = unsafe {
                    ffi::goose_session_query_arrow_stream(
                        ffi_guard.0,
                        bad_sql.as_ptr(),
                        ptr::null(),
                        ptr::null(),
                        &mut bad_stream,
                    )
                };
                assert_ne!(rc, 0, "Invalid SQL unexpectedly succeeded over FFI");
                let err_txt = unsafe {
                    let p = ffi::goose_session_last_error(ffi_guard.0);
                    assert!(!p.is_null());
                    CStr::from_ptr(p).to_str().unwrap()
                };
                assert!(!err_txt.is_empty());
                let err_json = unsafe {
                    let p = ffi::goose_session_last_error_json(ffi_guard.0);
                    assert!(!p.is_null());
                    CStr::from_ptr(p).to_str().unwrap()
                };
                assert!(
                    err_json.starts_with('{')
                        && err_json.ends_with('}')
                        && err_json.contains(exp_code),
                    "Unexpected FFI error JSON: {err_json}"
                );

                let mut jp0 = empty_job_progress();
                assert_eq!(
                    unsafe { ffi::goose_session_job_progress(ffi_guard.0, &mut jp0) },
                    0
                );
                assert_eq!(jp0.abi_version, 1);
                assert_eq!(unsafe { ffi::goose_session_cancel(ffi_guard.0) }, 0);
                let mut jp1 = empty_job_progress();
                assert_eq!(
                    unsafe { ffi::goose_session_job_progress(ffi_guard.0, &mut jp1) },
                    0
                );
                assert_eq!(jp1.cancel_epoch, jp0.cancel_epoch + 1);
                assert_eq!(
                    ffi_query_rows(
                        ffi_guard.0,
                        c"SELECT 99 AS recovered",
                        ptr::null(),
                        ptr::null()
                    ),
                    vec![vec![ScalarValue::Int64(99)]]
                );
            }
            _ => unreachable!(),
        }
    }

    if let Some(gh) = global_hits {
        for i in 0..NUM_OPS {
            for j in 0..NUM_OPS {
                gh[i][j] += local_hits[i][j];
            }
        }
    }

    drop(ffi_guard);
    drop(ro);
    drop(s_cow1);
    drop(s_cow2);
    drop(s_base);
    let fresh = db.session(SessionOptions::default()).expect("post-seed");
    assert_eq!(
        fresh.remaining_table_bytes_for_test(),
        Some(64 << 20),
        "Database memory budget leaked after dropping all sessions in seed {seed}"
    );
}

#[test]
fn dataframe_arrow_c_ffi_differential_fuzz() {
    let num_seeds: u64 = 128;
    let steps_per_seed: usize = 10;
    let mut transitions = [[0u64; NUM_OPS]; NUM_OPS];
    let mut seen_bug_classes = BTreeSet::new();
    let mut failures = Vec::new();

    for seed in 0..num_seeds {
        let res = catch_unwind(AssertUnwindSafe(|| {
            run_seed(seed, steps_per_seed, Some(&mut transitions));
        }));
        if let Err(payload) = res {
            let msg = if let Some(s) = payload.downcast_ref::<&str>() {
                (*s).to_string()
            } else if let Some(s) = payload.downcast_ref::<String>() {
                s.clone()
            } else {
                "non-string panic".to_string()
            };
            let sig = msg.lines().next().unwrap_or(&msg).to_string();
            if seen_bug_classes.insert(sig) {
                let mut min_steps = steps_per_seed;
                for s in 1..steps_per_seed {
                    if catch_unwind(AssertUnwindSafe(|| run_seed(seed, s, None))).is_err() {
                        min_steps = s;
                        break;
                    }
                }
                failures.push((seed, min_steps, msg));
            }
        }
    }

    let covered_pairs = transitions.iter().flatten().filter(|&&c| c > 0).count();
    assert_eq!(
        covered_pairs,
        NUM_OPS * NUM_OPS,
        "expected full 8x8 order-2 transition coverage, got {covered_pairs}/64"
    );
    if !failures.is_empty() {
        let mut report = String::new();
        for (idx, (seed, min_steps, msg)) in failures.iter().enumerate() {
            use std::fmt::Write;
            let _ = writeln!(
                report,
                "\n[BUG CLASS #{}] seed={} shrunk_steps={}:\n{}",
                idx + 1,
                seed,
                min_steps,
                msg
            );
        }
        panic!(
            "DataFrame Arrow C FFI meta-fuzzer uncovered {} distinct bug class(es):{report}",
            failures.len()
        );
    }
}
