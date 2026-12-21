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

use std::ffi::CStr;
use std::ffi::CString;
use std::ffi::c_char;
use std::ffi::c_int;
use std::ptr;
use std::sync::Arc;

use goose_dataframe::ffi::*;
use parking_lot::Mutex;

use crate::prelude::*;

#[test]
fn arrow_stream_slots_have_defined_ownership_after_validation_errors() {
    let mut input = goose_io::export_arrow_stream(goose_ir::Schema::empty(), vec![]);
    // SAFETY: The stream is valid, and the null handle is handled by the API.
    assert_ne!(
        unsafe {
            goose_session_import_arrow_stream(ptr::null_mut(), c"table".as_ptr(), &mut input)
        },
        0
    );
    assert!(input.is_released());

    let mut output = std::mem::MaybeUninit::uninit();
    // SAFETY: The output points to a writable slot, and the null handle is handled by the API.
    assert_ne!(
        unsafe {
            goose_session_query_arrow_stream(
                ptr::null_mut(),
                c"SELECT 1".as_ptr(),
                ptr::null(),
                ptr::null(),
                output.as_mut_ptr(),
            )
        },
        0
    );
    // SAFETY: The API initializes the slot before returning an error.
    assert!(unsafe { output.assume_init() }.is_released());
}

#[test]
fn c_query_exports_empty_dynamic_pivot() {
    // SAFETY: Null options select the default in-memory session.
    let handle = unsafe { goose_session_open(ptr::null_mut(), ptr::null(), ptr::null_mut()) };
    assert!(!handle.is_null());
    // SAFETY: The sandbox and all streams are live and each query writes into
    // an empty stream slot. Import consumes and releases its stream.
    unsafe {
        let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
            "n",
            goose_ir::DataType::Int64,
            false,
        )]);
        let mut input = goose_io::export_arrow_stream(schema, Vec::new());
        assert_eq!(
            goose_session_import_arrow_stream(handle, c"records".as_ptr(), &mut input),
            0
        );
        for (sql, fields) in [
            (c"PIVOT records ON n USING COUNT(*)", 0),
            (c"SELECT * FROM records PIVOT(COUNT(*) FOR n IN (ANY))", 0),
        ] {
            let mut output = ArrowArrayStream::empty();
            let provided = goose_session_query_arrow_stream(
                handle,
                sql.as_ptr(),
                ptr::null(),
                ptr::null(),
                &mut output,
            );
            if provided != 0 {
                let err = CStr::from_ptr(goose_session_last_error(handle));
                panic!("{sql:?}: {err:?}");
            }
            let (schema, batches) = goose_io::import_arrow_stream(&mut output).unwrap();
            assert_eq!(schema.len(), fields);
            assert!(batches.iter().all(|batch| batch.num_rows == 0));
        }
        goose_session_close(handle);
    }
}

#[test]
fn imported_stream_stops_at_the_first_over_budget_batch() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::RowVector;
    use goose_vector::Vector;
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    let values = (0..128).map(ScalarValue::Int64).collect::<Vec<_>>();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
    )
    .unwrap();
    let read = Arc::new(AtomicUsize::new(0));
    let counter = read.clone();
    let batches = (0..8).map(move |_| {
        counter.fetch_add(1, Ordering::Relaxed);
        Ok(batch.clone())
    });
    let mut stream = goose_io::arrow_ffi::export_arrow_stream_from_iter(schema, batches);
    let opts = GooseDbOptions {
        struct_size: std::mem::size_of::<GooseDbOptions>(),
        memory_limit_bytes: 64,
        num_threads: 1,
        scratch_dir: ptr::null(),
        workspace_dsl: ptr::null(),
        disallow_local_paths: 1,
    };
    // SAFETY: All borrowed options and string literals remain live through the calls.
    // The import consumes the exported stream even when it rejects the first batch.
    unsafe {
        let db = goose_db_open(ptr::null(), &opts, ptr::null_mut());
        let session = goose_session_open(db, ptr::null(), ptr::null_mut());
        assert!(!session.is_null());
        assert_eq!(
            goose_session_import_arrow_stream(session, c"data".as_ptr(), &mut stream),
            -1
        );
        assert!(stream.is_released());
        assert_eq!(read.load(Ordering::Relaxed), 1);
        assert!(
            CStr::from_ptr(goose_session_last_error(session))
                .to_string_lossy()
                .contains("memory_limit_bytes")
        );
        goose_session_close(session);
        goose_db_close(db);
    }
}

#[test]
fn c_open_diagnostics_and_borrowed_parameter_validation() {
    let mut error = ptr::null();
    let short = std::mem::size_of::<usize>();
    // SAFETY: The short prefix advertises exactly its size. All remaining
    // arguments are either NULL, borrowed exports, or writable stack slots.
    unsafe {
        let invalid = goose_db_open(ptr::null(), (&raw const short).cast(), &mut error);
        assert!(invalid.is_null() && !error.is_null());
        let session = goose_session_open(ptr::null_mut(), ptr::null(), &mut error);
        assert!(!session.is_null() && error.is_null());
        let mut out = ArrowArrayStream::empty();
        let row = ArrowArray::empty();
        let schema = ArrowSchema::empty();
        assert_eq!(
            goose_session_query_arrow_stream(
                session,
                c"SELECT $n".as_ptr(),
                &schema,
                ptr::null(),
                &mut out
            ),
            -1
        );
        assert!(out.is_released());
        assert_eq!(
            goose_session_query_arrow_stream(
                session,
                c"SELECT $n".as_ptr(),
                &schema,
                &row,
                &mut out
            ),
            -1
        );
        assert!(out.is_released());
        goose_session_close(session);
    }
}

#[test]
fn borrowed_parameters_require_named_scalar_fields_and_a_valid_struct_row() {
    let schema = Arc::new(goose_ir::Schema::new(vec![goose_ir::Field::new(
        "n",
        goose_ir::DataType::Int64,
        true,
    )]));
    let column = goose_vector::Vector::from_scalars(
        &goose_ir::DataType::Int64,
        &[goose_ir::ScalarValue::Int64(8)],
    )
    .unwrap();
    let batch = goose_vector::RowVector::new(schema, vec![column]).unwrap();
    let (schema, mut row) = goose_io::arrow_ffi::export_arrow_batch(&batch).unwrap();
    let import = |row: &ArrowArray| {
        // SAFETY: The export owns its buffers for the duration of each borrowed import.
        unsafe { goose_io::arrow_ffi::import_arrow_parameter_row(&schema, row) }
    };
    assert!(import(&row).is_ok());
    row.null_count = -1;
    assert!(import(&row).is_err());
    row.null_count = 0;
    let null_bit = 0u8;
    let bitmap = [(&raw const null_bit).cast::<std::ffi::c_void>()];
    let saved = row.buffers;
    row.buffers = bitmap.as_ptr().cast_mut();
    assert!(import(&row).is_err());
    row.buffers = saved;
    // SAFETY: Both exports have one live child; restore their descriptors before release.
    unsafe {
        let field = *schema.children;
        let column = *row.children;
        let name = (*field).name;
        for empty in [ptr::null(), c"".as_ptr()] {
            (*field).name = empty;
            assert!(import(&row).is_err());
        }
        (*field).name = name;
        (*column).dictionary = column;
        assert!(import(&row).is_err());
        (*column).dictionary = ptr::null_mut();
        for count in [-2, 2] {
            (*column).null_count = count;
            assert!(import(&row).is_err());
        }
        (*column).null_count = 0;
    }
    assert!(import(&row).is_ok());
}

/// Runs one statement and returns its status with the thread-local diagnostic.
///
/// # Safety
/// session must be null or live, and sql must be null or NUL-terminated.
unsafe fn query(
    session: *mut GooseSession,
    sql: *const c_char,
    out: *mut ArrowArrayStream,
) -> (c_int, Option<String>) {
    // SAFETY: Forwarded from the caller; parameters are absent.
    unsafe {
        let status = goose_session_query_arrow_stream(session, sql, ptr::null(), ptr::null(), out);
        let error = goose_session_last_error(session);
        let error =
            (!error.is_null()).then(|| CStr::from_ptr(error).to_string_lossy().into_owned());
        (status, error)
    }
}

#[test]
fn every_entrypoint_rejects_hostile_handles_strings_and_sizes() {
    let invalid = c"SELECT \xff\xfe";
    let progress_size = std::mem::size_of::<GooseProgress>();
    let mut progress = GooseProgress {
        struct_size: progress_size,
        phase: u32::MAX,
        current_stage: 0,
        total_stages: 0,
        splits_done: 0,
        splits_total: 0,
        rows_scanned: 0,
        bytes_scanned: 0,
        spilled_bytes: 0,
        remaining_table_bytes: 0,
    };
    let session_options = |tenant_id: *const c_char, struct_size| GooseSessionOptions {
        struct_size,
        memory_limit_bytes: 0,
        num_threads: 0,
        read_only: 0,
        tenant_id,
    };
    // SAFETY: Every pointer is NULL, a C string literal, or a live local, and each
    // handle is closed exactly once after its last use.
    unsafe {
        assert_eq!(
            goose_session_apply_workspace(ptr::null_mut(), c"use x".as_ptr()),
            -1
        );
        assert_eq!(goose_session_cancel(ptr::null_mut()), -1);
        assert_eq!(goose_session_progress(ptr::null(), &mut progress), -1);
        assert!(goose_session_last_error(ptr::null()).is_null());
        goose_session_close(ptr::null_mut());
        goose_db_close(ptr::null_mut());

        let mut error = ptr::null();
        assert!(goose_db_open(invalid.as_ptr(), ptr::null(), &mut error).is_null());
        assert!(CStr::from_ptr(error).to_str().unwrap().contains("UTF-8"));
        let db_options = GooseDbOptions {
            struct_size: std::mem::size_of::<GooseDbOptions>(),
            memory_limit_bytes: 0,
            num_threads: 0,
            scratch_dir: ptr::null(),
            workspace_dsl: invalid.as_ptr(),
            disallow_local_paths: 0,
        };
        assert!(goose_db_open(ptr::null(), &db_options, &mut error).is_null());
        assert!(!error.is_null());
        // A NULL error slot is optional.
        assert!(goose_db_open(ptr::null(), &db_options, ptr::null_mut()).is_null());

        let db = goose_db_open(c":memory:".as_ptr(), ptr::null(), &mut error);
        assert!(!db.is_null() && error.is_null());
        for options in [
            session_options(
                c"tenant with spaces".as_ptr(),
                std::mem::size_of::<GooseSessionOptions>(),
            ),
            session_options(invalid.as_ptr(), std::mem::size_of::<GooseSessionOptions>()),
            session_options(ptr::null(), std::mem::size_of::<usize>()),
        ] {
            assert!(goose_session_open(db, &options, &mut error).is_null());
            assert!(!error.is_null());
        }
        let session = goose_session_open(db, ptr::null(), &mut error);
        assert!(!session.is_null() && error.is_null());
        // Sessions retain the database after its handle closes.
        goose_db_close(db);

        for dsl in [
            ptr::null(),
            invalid.as_ptr(),
            c"mount {{{ \"unterminated".as_ptr(),
        ] {
            assert_eq!(goose_session_apply_workspace(session, dsl), -1);
            assert!(!goose_session_last_error(session).is_null());
        }
        assert_eq!(
            goose_session_apply_workspace(session, c"[defaults]\ncatalog='sample.tpch'".as_ptr()),
            0
        );
        assert!(goose_session_last_error(session).is_null());

        let mut out = ArrowArrayStream::empty();
        for sql in [
            ptr::null(),
            invalid.as_ptr(),
            c"SELECT FROM WHERE".as_ptr(),
            c"".as_ptr(),
        ] {
            let (status, error) = query(session, sql, &mut out);
            assert_eq!(status, -1);
            assert!(error.is_some_and(|e| !e.is_empty()));
            assert!(out.is_released());
        }
        let (status, error) = query(session, c"SELECT 1".as_ptr(), ptr::null_mut());
        assert_eq!(status, -1);
        assert!(error.unwrap().contains("output slot"));

        let (status, error) = query(
            session,
            c"SELECT count(*) AS n FROM nation".as_ptr(),
            &mut out,
        );
        assert_eq!((status, error), (0, None));
        let (_, batches) = goose_io::import_arrow_stream(&mut out).unwrap();
        assert_eq!(batches[0].get_row(0), [goose_ir::ScalarValue::Int64(25)]);

        let mut released = ArrowArrayStream::empty();
        for (name, stream) in [
            (c"t".as_ptr(), ptr::null_mut()),
            (c"t".as_ptr(), &raw mut released),
            (invalid.as_ptr(), &raw mut released),
            (ptr::null(), &raw mut released),
        ] {
            assert_eq!(goose_session_import_arrow_stream(session, name, stream), -1);
            assert!(!goose_session_last_error(session).is_null());
        }

        progress.struct_size = progress_size - 1;
        assert_eq!(goose_session_progress(session, &mut progress), -1);
        assert_eq!(goose_session_progress(session, ptr::null_mut()), -1);
        progress.struct_size = progress_size;
        assert_eq!(goose_session_progress(session, &mut progress), 0);
        assert_eq!(progress.phase, 3);
        assert_eq!(goose_session_cancel(session), 0);
        goose_session_close(session);
    }
}

#[test]
fn concurrent_sessions_on_one_database_keep_their_own_tables_and_errors() {
    const SESSIONS: usize = 4;
    const ROUNDS: i64 = 8;
    // SAFETY: NULL options and error slot select the defaults.
    let db = unsafe { goose_db_open(ptr::null(), ptr::null(), ptr::null_mut()) };
    assert!(!db.is_null());
    let sessions = (0..SESSIONS)
        // SAFETY: db is live until the close below.
        .map(|_| unsafe { goose_session_open(db, ptr::null(), ptr::null_mut()) } as usize)
        .collect::<Vec<_>>();
    assert!(sessions.iter().all(|&session| session != 0));
    // SAFETY: Each session retains the database.
    unsafe { goose_db_close(db) };

    std::thread::scope(|scope| {
        for (index, &address) in sessions.iter().enumerate() {
            scope.spawn(move || {
                // Raw handles are not Send; each thread owns one session for the scope.
                let session = address as *mut GooseSession;
                let sql = |text: String| CString::new(text).unwrap();
                let mut out = ArrowArrayStream::empty();
                let create = sql(format!(
                    "CREATE TEMP TABLE mine AS SELECT CAST({index} AS BIGINT) AS id"
                ));
                // SAFETY: The session is live for the scope and out is writable.
                unsafe {
                    assert_eq!(query(session, create.as_ptr(), &mut out), (0, None));
                    drop(std::mem::take(&mut out));
                    for round in 0..ROUNDS {
                        let select = sql(format!("SELECT id * 100 + {round} AS v FROM mine"));
                        assert_eq!(query(session, select.as_ptr(), &mut out), (0, None));
                        let (_, batches) = goose_io::import_arrow_stream(&mut out).unwrap();
                        assert_eq!(
                            batches[0].get_row(0),
                            [goose_ir::ScalarValue::Int64(index as i64 * 100 + round)]
                        );
                        let missing = sql(format!("SELECT * FROM missing_{index}_{round}"));
                        let (status, error) = query(session, missing.as_ptr(), &mut out);
                        assert_eq!(status, -1);
                        let error = error.unwrap();
                        assert!(
                            error.contains(&format!("missing_{index}_{round}")),
                            "{error}"
                        );
                    }
                }
            });
        }
    });
    for session in sessions {
        // SAFETY: All threads have finished with the session.
        unsafe { goose_session_close(session as *mut GooseSession) };
    }
}

#[test]
fn c_header_declares_every_exported_symbol() {
    let ffi_src = include_str!("../../src/ffi.rs");
    let header = include_str!("../../include/goose.h");

    assert!(header.contains("#ifndef ARROW_C_DATA_INTERFACE"));
    assert!(header.contains("#ifndef ARROW_C_STREAM_INTERFACE"));
    assert!(header.contains("struct ArrowSchema"));
    assert!(header.contains("struct ArrowArray"));
    assert!(header.contains("struct ArrowArrayStream"));

    let mut exported = Vec::new();
    for line in ffi_src.lines() {
        if let Some(rest) = line.split("extern \"C\" fn ").nth(1)
            && let Some(sym) = rest.split('(').next()
        {
            let sym = sym.trim();
            if sym.starts_with("goose_") {
                exported.push(sym);
            }
        }
    }
    assert_eq!(exported.len(), 12, "{exported:?}");
    let expected_defs = [
        format!(
            "#define GOOSE_VERSION_MAJOR {}",
            env!("CARGO_PKG_VERSION_MAJOR")
        ),
        format!(
            "#define GOOSE_VERSION_MINOR {}",
            env!("CARGO_PKG_VERSION_MINOR")
        ),
        format!(
            "#define GOOSE_VERSION_PATCH {}",
            env!("CARGO_PKG_VERSION_PATCH")
        ),
        format!(
            "#define GOOSE_VERSION_STRING \"{}\"",
            env!("CARGO_PKG_VERSION")
        ),
    ];
    for definition in &expected_defs {
        assert!(header.contains(definition.as_str()), "{definition}");
    }
    for sym in exported {
        assert!(
            header
                .lines()
                .any(|line| line.starts_with("GOOSE_API ") && line.contains(&format!("{sym}("))),
            "crates/goose-dataframe/include/goose.h is missing C declaration for '{sym}'"
        );
    }
}

#[test]
fn ffi_session_last_error_json_preserves_structured_report_and_clears_on_success() {
    unsafe {
        assert!(goose_session_last_error_json(ptr::null()).is_null());
        let mut open_err: *const c_char = ptr::null();
        let session = goose_session_open(ptr::null_mut(), ptr::null(), &mut open_err);
        assert!(!session.is_null());
        assert!(goose_session_last_error_json(session).is_null());

        let mut stream = std::mem::MaybeUninit::<ArrowArrayStream>::uninit();
        let rc = goose_session_query_arrow_stream(
            session,
            c"SELECT * FROM nonexistent_table".as_ptr(),
            ptr::null(),
            ptr::null(),
            stream.as_mut_ptr(),
        );
        assert_ne!(rc, 0);

        let plain_ptr = goose_session_last_error(session);
        let json_ptr = goose_session_last_error_json(session);
        assert!(!plain_ptr.is_null());
        assert!(!json_ptr.is_null());
        let plain = CStr::from_ptr(plain_ptr).to_str().unwrap();
        let json_text = CStr::from_ptr(json_ptr).to_str().unwrap();
        assert!(plain.contains("nonexistent_table"), "plain={plain}");
        assert!(
            json_text.contains("\"error_code\":\"table_not_found\""),
            "json={json_text}"
        );
        assert!(
            json_text.contains("\"category\":\"user\""),
            "json={json_text}"
        );
        assert!(
            json_text.contains("\"retryable\":false"),
            "json={json_text}"
        );
        assert!(json_text.contains("\"causes\":["), "json={json_text}");

        // Runtime errors such as division by zero surface lazily during get_next().
        let mut div_stream = ArrowArrayStream::empty();
        assert_eq!(
            goose_session_query_arrow_stream(
                session,
                c"SELECT 1 / 0".as_ptr(),
                ptr::null(),
                ptr::null(),
                &mut div_stream,
            ),
            0
        );
        let mut div_batch = ArrowArray::empty();
        assert_ne!(
            (div_stream.get_next.unwrap())(&mut div_stream, &mut div_batch),
            0
        );
        let div_err = CStr::from_ptr((div_stream.get_last_error.unwrap())(&mut div_stream))
            .to_str()
            .unwrap();
        assert!(div_err.contains("Division by zero"), "div_err={div_err}");
        drop(div_stream);

        // Next successful query clears both last_error and last_error_json.
        let mut ok_stream = std::mem::MaybeUninit::<ArrowArrayStream>::uninit();
        let ok_rc = goose_session_query_arrow_stream(
            session,
            c"SELECT 1".as_ptr(),
            ptr::null(),
            ptr::null(),
            ok_stream.as_mut_ptr(),
        );
        assert_eq!(ok_rc, 0);
        let ok_stream = ok_stream.assume_init();
        if let Some(release) = ok_stream.release {
            release(&ok_stream as *const ArrowArrayStream as *mut ArrowArrayStream);
        }
        assert!(goose_session_last_error(session).is_null());
        assert!(goose_session_last_error_json(session).is_null());
        goose_session_close(session);
    }
}

#[test]
fn c_query_reports_a_panicking_table_source() {
    struct PanickingSource;

    impl goose_io::TableSource for PanickingSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            "panicking"
        }
        fn schema(&self) -> &goose_ir::Schema {
            panic!("schema discovery panic")
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            None
        }
        fn plan_morsels(
            &self,
            _: Option<&[usize]>,
            _: &[goose_ir::Expr],
            _: usize,
        ) -> exn::Result<(Vec<goose_io::IoMorsel>, goose_io::ScanPlanStats), goose_io::IoError>
        {
            unreachable!()
        }
        fn read_morsel(
            &self,
            _: &goose_io::IoMorsel,
            _: usize,
        ) -> exn::Result<Vec<goose_vector::RowVector>, goose_io::IoError> {
            unreachable!()
        }
    }

    let mut ctx = SessionContext::new();
    ctx.register_table("panicking", Arc::new(PanickingSource));
    let mut db = GooseDatabase::from_database_for_test(Database::from_context(ctx));
    let mut output = ArrowArrayStream::empty();
    // SAFETY: The handle is live and output is writable throughout the calls.
    unsafe {
        let handle = goose_session_open(&mut db, ptr::null(), ptr::null_mut());
        assert_eq!(
            goose_session_query_arrow_stream(
                handle,
                c"SELECT * FROM panicking".as_ptr(),
                ptr::null(),
                ptr::null(),
                &mut output
            ),
            -1
        );
        assert!(
            CStr::from_ptr(goose_session_last_error(handle))
                .to_str()
                .unwrap()
                .contains("schema discovery panic")
        );
        assert!(output.is_released());
        assert_eq!((*handle).session_for_test().progress().phase, "failed");
        assert_eq!(
            goose_session_query_arrow_stream(
                handle,
                c"SELECT 1".as_ptr(),
                ptr::null(),
                ptr::null(),
                &mut output
            ),
            0
        );
        drop(output);
        goose_session_close(handle);
    }
}

#[test]
fn progress_never_waits_for_a_statement_that_holds_the_catalog() {
    use std::sync::mpsc;
    use std::time::Duration;

    use goose_io::IoMorsel;
    use goose_io::MemoryTableSource;
    use goose_io::ScanPlanStats;
    use goose_io::TableSource;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    /// Parks the first morsel read until the test releases it.
    struct GatedSource {
        inner: MemoryTableSource,
        entered: Mutex<Option<mpsc::Sender<()>>>,
        release: Mutex<mpsc::Receiver<()>>,
    }
    impl TableSource for GatedSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn schema(&self) -> &Schema {
            self.inner.schema()
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.inner.estimated_size_bytes()
        }
        fn plan_morsels(
            &self,
            projection: Option<&[usize]>,
            filters: &[Expr],
            morsel_size: usize,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_io::IoError> {
            self.inner.plan_morsels(projection, filters, morsel_size)
        }
        fn read_morsel(
            &self,
            morsel: &IoMorsel,
            batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, goose_io::IoError> {
            if let Some(entered) = self.entered.lock().take() {
                entered.send(()).unwrap();
                self.release
                    .lock()
                    .recv_timeout(Duration::from_secs(60))
                    .unwrap();
            }
            self.inner.read_morsel(morsel, batch_size)
        }
    }

    const PROBES: usize = 2_000;
    let limit: u64 = 64 << 20;
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    let values = (0..128).map(ScalarValue::Int64).collect::<Vec<_>>();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
    )
    .unwrap();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let mut ctx = SessionContext::new();
    ctx.register_table(
        "gated",
        Arc::new(GatedSource {
            inner: MemoryTableSource::new("gated", schema, vec![batch]),
            entered: Mutex::new(Some(entered_tx)),
            release: Mutex::new(release_rx),
        }),
    );
    let mut db = GooseDatabase::from_database_for_test(Database::from_context(ctx));
    let opts = GooseSessionOptions {
        struct_size: std::mem::size_of::<GooseSessionOptions>(),
        memory_limit_bytes: limit,
        num_threads: 1,
        read_only: 0,
        tenant_id: ptr::null(),
    };
    let read = |handle: *const GooseSession| {
        let mut out = GooseProgress {
            struct_size: std::mem::size_of::<GooseProgress>(),
            phase: u32::MAX,
            current_stage: 0,
            total_stages: 0,
            splits_done: 0,
            splits_total: 0,
            rows_scanned: 0,
            bytes_scanned: 0,
            spilled_bytes: 0,
            remaining_table_bytes: 0,
        };
        // SAFETY: The handle is live, and out is an initialized, writable GooseProgress.
        assert_eq!(unsafe { goose_session_progress(handle, &mut out) }, 0);
        out
    };
    // SAFETY: The database and options outlive the call.
    let handle = unsafe { goose_session_open(&mut db, &opts, ptr::null_mut()) };
    assert!(!handle.is_null());
    let before = read(handle);
    assert_eq!((before.phase, before.remaining_table_bytes), (0, limit));

    // Raw handles are not Send; each thread rebuilds the pointer from its address.
    let address = handle as usize;
    let (status, probes) = std::thread::scope(|scope| {
        let statement = scope.spawn(move || {
            let mut output = ArrowArrayStream::empty();
            // SAFETY: The handle stays live until the scope ends, and output is writable.
            let status = unsafe {
                goose_session_query_arrow_stream(
                    address as *mut GooseSession,
                    c"CREATE TEMP TABLE copied AS SELECT n FROM gated".as_ptr(),
                    ptr::null(),
                    ptr::null(),
                    &mut output,
                )
            };
            drop(output);
            status
        });
        entered_rx.recv_timeout(Duration::from_secs(60)).unwrap();
        let (probe_tx, probe_rx) = mpsc::channel();
        scope.spawn(move || {
            let handle = address as *const GooseSession;
            // SAFETY: The handle stays live until the scope ends.
            let session = unsafe { (*handle).session_for_test() };
            let busy = session.statement_holds_catalog_for_test();
            let mut seen = Vec::with_capacity(PROBES);
            for _ in 0..PROBES {
                let p = read(handle);
                seen.push((p.phase, p.current_stage, p.remaining_table_bytes));
                assert_eq!(session.progress().phase, "running");
            }
            let busy = busy && session.statement_holds_catalog_for_test();
            probe_tx.send((busy, seen)).unwrap();
        });
        // A reader that waits for the statement cannot finish before the release below.
        let probes = probe_rx.recv_timeout(Duration::from_secs(30));
        release_tx.send(()).unwrap();
        (statement.join().unwrap(), probes)
    });
    let (busy, seen) = probes.expect("progress readers waited for the running statement");
    assert_eq!(status, 0);
    assert!(
        busy,
        "the statement released its locks before the probes ran"
    );
    assert_eq!(seen.len(), PROBES);
    assert!(
        seen.iter()
            .all(|&(phase, stage, remaining)| phase == 2 && stage >= 1 && remaining == limit),
        "{:?}",
        &seen[..4]
    );

    let after = read(handle);
    assert_eq!(after.phase, 3);
    assert!(after.remaining_table_bytes < limit);
    // SAFETY: No other call uses the handle.
    unsafe { goose_session_close(handle) };
}

#[test]
fn options_and_progress_support_prefix_compatible_abi_evolution() {
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct ExtendedSessionOptions {
        base: GooseSessionOptions,
        future_flag: u64,
    }
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct ExtendedProgress {
        base: GooseProgress,
        future_counter: u64,
    }

    // 1. Older v1.0 caller prefix read by a simulated v1.1 struct zero-extends trailing fields.
    let v1_opts = GooseSessionOptions {
        struct_size: std::mem::size_of::<GooseSessionOptions>(),
        memory_limit_bytes: 64 << 20,
        num_threads: 2,
        read_only: 1,
        tenant_id: ptr::null(),
    };
    // SAFETY: v1_opts is initialized for its declared struct_size bytes.
    let extended = unsafe {
        ffi::read_options_for_test::<ExtendedSessionOptions>(
            (&raw const v1_opts).cast::<ExtendedSessionOptions>(),
            ffi::V1_SESSION_OPTIONS_SIZE_FOR_TEST,
        )
    }
    .unwrap()
    .unwrap();
    assert_eq!(extended.base.memory_limit_bytes, 64 << 20);
    assert_eq!(extended.base.num_threads, 2);
    assert_eq!(extended.base.read_only, 1);
    assert_eq!(extended.future_flag, 0);

    // 2. Newer caller with larger struct_size succeeds when trailing bytes are zero and fails
    // explicitly when a newer non-zero option would otherwise be silently ignored.
    let mut newer_zero = ExtendedSessionOptions {
        base: GooseSessionOptions {
            struct_size: std::mem::size_of::<ExtendedSessionOptions>(),
            memory_limit_bytes: 0,
            num_threads: 0,
            read_only: 0,
            tenant_id: ptr::null(),
        },
        future_flag: 0,
    };
    // SAFETY: newer_zero is initialized for ExtendedSessionOptions bytes.
    let mut err = ptr::null();
    let session = unsafe {
        goose_session_open(
            ptr::null_mut(),
            (&raw const newer_zero).cast::<GooseSessionOptions>(),
            &mut err,
        )
    };
    assert!(!session.is_null() && err.is_null());

    newer_zero.future_flag = 1;
    // SAFETY: newer_zero is initialized for ExtendedSessionOptions bytes.
    let rejected = unsafe {
        goose_session_open(
            ptr::null_mut(),
            (&raw const newer_zero).cast::<GooseSessionOptions>(),
            &mut err,
        )
    };
    assert!(rejected.is_null());
    assert!(!err.is_null());
    // SAFETY: err is a thread-local NUL-terminated error message.
    assert!(
        unsafe { CStr::from_ptr(err) }
            .to_str()
            .unwrap()
            .contains("unsupported trailing fields")
    );

    // 3. Larger caller progress struct receives v1 prefix, exact written struct_size, and zeroed
    //    tail.
    let mut ext_progress = ExtendedProgress {
        base: GooseProgress {
            struct_size: std::mem::size_of::<ExtendedProgress>(),
            phase: u32::MAX,
            current_stage: 0,
            total_stages: 0,
            splits_done: 0,
            splits_total: 0,
            rows_scanned: 0,
            bytes_scanned: 0,
            spilled_bytes: 0,
            remaining_table_bytes: 0,
        },
        future_counter: 0xDEAD_BEEF,
    };
    // SAFETY: ext_progress is writable for ExtendedProgress bytes.
    let rc =
        unsafe { goose_session_progress(session, (&raw mut ext_progress).cast::<GooseProgress>()) };
    assert_eq!(rc, 0);
    assert_eq!(
        ext_progress.base.struct_size,
        std::mem::size_of::<GooseProgress>()
    );
    assert_eq!(ext_progress.base.phase, 0);
    assert_eq!(ext_progress.future_counter, 0);

    // SAFETY: session is live and closed once here.
    unsafe { goose_session_close(session) };
}

#[test]
fn c_zero_init_db_options_permits_local_paths_and_arrow_stream_is_lazy_cancellable() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_io::IoMorsel;
    use goose_io::MemoryTableSource;
    use goose_io::ScanPlanStats;
    use goose_io::TableSource;
    use goose_io::workspace::TrustPosture;
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    // 1. Zero-initialized GooseDbOptions (disallow_local_paths = 0) matches default posture
    //    (TrustedHost, local paths allowed); disallow_local_paths = 1 confines local paths.
    let zero_opts = GooseDbOptions {
        struct_size: std::mem::size_of::<GooseDbOptions>(),
        memory_limit_bytes: 0,
        num_threads: 0,
        scratch_dir: ptr::null(),
        workspace_dsl: ptr::null(),
        disallow_local_paths: 0,
    };
    let confined_opts = GooseDbOptions {
        disallow_local_paths: 1,
        ..zero_opts
    };
    // SAFETY: Options structs are initialized and handles are closed once.
    unsafe {
        let mut err = ptr::null();
        let db_open = goose_db_open(c":memory:".as_ptr(), &zero_opts, &mut err);
        assert!(!db_open.is_null() && err.is_null());
        let s_open = goose_session_open(db_open, ptr::null(), &mut err);
        assert!(!s_open.is_null());
        assert!(matches!(
            (*s_open).session_for_test().posture_for_test(),
            TrustPosture::TrustedHost
        ));
        goose_session_close(s_open);
        goose_db_close(db_open);

        let db_confined = goose_db_open(c":memory:".as_ptr(), &confined_opts, &mut err);
        assert!(!db_confined.is_null() && err.is_null());
        let s_confined = goose_session_open(db_confined, ptr::null(), &mut err);
        assert!(!s_confined.is_null());
        assert!(matches!(
            (*s_confined).session_for_test().posture_for_test(),
            TrustPosture::RemoteUntrusted
        ));
        goose_session_close(s_confined);
        goose_db_close(db_confined);
    }

    // 2. Truly lazy Arrow C Stream: goose_session_query_arrow_stream returns before any morsel is
    //    read, and single-threaded goose_session_cancel aborts the stream before get_next pulls.
    struct CountingSource {
        inner: MemoryTableSource,
        reads: Arc<AtomicUsize>,
    }
    impl TableSource for CountingSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn schema(&self) -> &Schema {
            self.inner.schema()
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.inner.estimated_size_bytes()
        }
        fn plan_morsels(
            &self,
            projection: Option<&[usize]>,
            filters: &[Expr],
            morsel_size: usize,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_io::IoError> {
            self.inner.plan_morsels(projection, filters, morsel_size)
        }
        fn read_morsel(
            &self,
            morsel: &IoMorsel,
            batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, goose_io::IoError> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.inner.read_morsel(morsel, batch_size)
        }
    }

    let reads = Arc::new(AtomicUsize::new(0));
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    let values = (0..16).map(ScalarValue::Int64).collect::<Vec<_>>();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
    )
    .unwrap();
    let mut ctx = SessionContext::new();
    ctx.register_table(
        "counting",
        Arc::new(CountingSource {
            inner: MemoryTableSource::new("counting", schema, vec![batch]),
            reads: reads.clone(),
        }),
    );
    let mut db = GooseDatabase::from_database_for_test(Database::from_context(ctx));
    let mut out = ArrowArrayStream::empty();
    // SAFETY: Handle and stream descriptors are valid for the call lifetimes.
    unsafe {
        let session = goose_session_open(&mut db, ptr::null(), ptr::null_mut());
        assert!(!session.is_null());
        assert_eq!(
            goose_session_query_arrow_stream(
                session,
                c"SELECT n FROM counting".as_ptr(),
                ptr::null(),
                ptr::null(),
                &mut out,
            ),
            0
        );
        // Output schema is immediately available without starting background reads.
        std::thread::sleep(std::time::Duration::from_millis(10));
        assert_eq!(reads.load(Ordering::SeqCst), 0);
        let mut c_schema = ArrowSchema::empty();
        assert_eq!((out.get_schema.unwrap())(&mut out, &mut c_schema), 0);
        assert_eq!(c_schema.n_children, 1);
        drop(c_schema);
        assert_eq!(reads.load(Ordering::SeqCst), 0);

        // Single-threaded cancel before get_next must fail the pull with a cancellation error.
        assert_eq!(goose_session_cancel(session), 0);
        let mut c_batch = ArrowArray::empty();
        let rc = (out.get_next.unwrap())(&mut out, &mut c_batch);
        assert_ne!(rc, 0, "cancelled stream must fail get_next");
        let err_ptr = (out.get_last_error.unwrap())(&mut out);
        assert!(!err_ptr.is_null());
        let err_text = CStr::from_ptr(err_ptr).to_string_lossy();
        assert!(
            err_text.to_ascii_lowercase().contains("cancel"),
            "unexpected error: {err_text}"
        );
        assert_eq!(reads.load(Ordering::SeqCst), 0);
        drop(out);
        goose_session_close(session);
    }
}
