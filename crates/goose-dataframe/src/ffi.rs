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

//! C11 database and session handles. All exported operations contain Rust unwinds.
//!
//! This module owns the unmangled `goose_*` functions declared in `include/goose.h`.
//! The release check verifies their names and links both library forms to a C11 caller.
use std::cell::RefCell;
use std::collections::HashSet;
use std::ffi::CStr;
use std::ffi::CString;
use std::ffi::c_char;
use std::ffi::c_int;
use std::ptr;
use std::sync::Arc;
use std::sync::Weak;
use std::thread::LocalKey;
use std::time::Duration;

use goose_io::ArrowArray;
use goose_io::ArrowArrayStream;
use goose_io::ArrowSchema;
use goose_io::arrow_ffi::ArrowTableArgument;
use goose_io::arrow_ffi::catch_ffi_panic;
use goose_vector::RowVector;
use parking_lot::Mutex;

use crate::DataFrameError;
use crate::Database;
use crate::DatabaseOptions;
use crate::QueryStream;
use crate::Session;
use crate::SessionOptions;

/// Runtime C ABI version matching `GOOSE_ABI_VERSION` in `include/goose.h`.
pub const GOOSE_ABI_VERSION: u32 = 1;

/// Upper bound on forward-compatible C struct sizes validated before touching tail bytes.
/// Protects against uninitialized or hostile sizes such as `usize::MAX`.
const MAX_EXTENSIBLE_STRUCT_SIZE: usize = 4096;

type SessionDiagnostic = Arc<(CString, CString)>;

#[derive(Default)]
struct SessionErrorSlot(Mutex<Option<SessionDiagnostic>>);

impl SessionErrorSlot {
    fn clear(&self) {
        *self.0.lock() = None;
    }

    fn set(&self, pair: (CString, CString)) {
        *self.0.lock() = Some(Arc::new(pair));
    }
}

pub struct GooseDatabase(Arc<Database>);
pub struct GooseSession {
    session: Session,
    last_error: Arc<SessionErrorSlot>,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct GooseDbOptions {
    pub struct_size: usize,
    pub memory_limit_bytes: u64,
    pub num_threads: usize,
    pub scratch_dir: *const c_char,
    pub workspace_dsl: *const c_char,
    pub disallow_local_paths: c_int,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct GooseSessionOptions {
    pub struct_size: usize,
    pub memory_limit_bytes: u64,
    pub num_threads: usize,
    pub read_only: c_int,
    pub tenant_id: *const c_char,
    pub timeout_ms: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct GooseTableBinding {
    pub name: *const c_char,
    pub schema: *const ArrowSchema,
    pub batches: *const ArrowArray,
    pub num_batches: usize,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct GooseQueryOptions {
    pub struct_size: usize,
    pub timeout_ms: u64,
    pub has_cancel_epoch: c_int,
    pub cancel_epoch: u64,
    pub table_bindings: *const GooseTableBinding,
    pub num_table_bindings: usize,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct GooseProgress {
    pub struct_size: usize,
    pub phase: u32,
    pub current_stage: u64,
    pub total_stages: u64,
    pub splits_done: u64,
    pub splits_total: u64,
    pub rows_scanned: u64,
    pub bytes_scanned: u64,
    pub spilled_bytes: u64,
    pub remaining_table_bytes: u64,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct GooseJobProgress {
    pub progress: GooseProgress,
    pub abi_version: u64,
    pub cancel_epoch: u64,
}

/// Minimum accepted v1.0 prefix sizes. Future 1.x versions may append fields to the C structs
/// without changing these baselines, keeping older compiled callers binary-compatible.
const V1_DB_OPTIONS_SIZE: usize = std::mem::size_of::<GooseDbOptions>();
const V1_SESSION_OPTIONS_SIZE: usize = std::mem::offset_of!(GooseSessionOptions, timeout_ms);
const V1_QUERY_OPTIONS_SIZE: usize = std::mem::size_of::<GooseQueryOptions>();
const V1_PROGRESS_SIZE: usize = std::mem::size_of::<GooseProgress>();
const V1_JOB_PROGRESS_SIZE: usize = std::mem::size_of::<GooseJobProgress>();

struct ThreadErrorSlot {
    global: Option<CString>,
    session: Option<SessionDiagnostic>,
}

impl ThreadErrorSlot {
    const fn new() -> Self {
        Self {
            global: None,
            session: None,
        }
    }
}

thread_local! {
    static ERROR: RefCell<ThreadErrorSlot> = const { RefCell::new(ThreadErrorSlot::new()) };
    static ERROR_JSON: RefCell<ThreadErrorSlot> = const { RefCell::new(ThreadErrorSlot::new()) };
}

fn diagnostic(s: &str) -> CString {
    CString::new(s.replace('\0', " ")).expect("NUL bytes replaced")
}

fn format_exn_error(err: &exn::Exn<DataFrameError>) -> (CString, CString) {
    let plain = diagnostic(&goose_io::redact_uri_in_text(&err.to_string()));
    let report = err.error_report();
    let json = diagnostic(&report.to_json_with_redactor(goose_io::redact_uri_in_text));
    (plain, json)
}

fn format_panic_error(message: &str) -> (CString, CString) {
    let redacted = goose_io::redact_uri_in_text(message);
    let plain = diagnostic(&redacted);
    let report = goose_ir::ErrorReport::new(goose_ir::ErrorCode::Internal, &redacted);
    let json = diagnostic(&report.to_json_with_redactor(goose_io::redact_uri_in_text));
    (plain, json)
}

fn store_thread_cstring(
    key: &'static LocalKey<RefCell<ThreadErrorSlot>>,
    value: Option<CString>,
) -> *const c_char {
    key.try_with(|cell| {
        let mut slot = cell.borrow_mut();
        slot.global = value;
        slot.global.as_ref().map_or(ptr::null(), |v| v.as_ptr())
    })
    .unwrap_or(ptr::null())
}

fn read_thread_cstring(key: &'static LocalKey<RefCell<ThreadErrorSlot>>) -> *const c_char {
    key.try_with(|cell| {
        cell.borrow()
            .global
            .as_ref()
            .map_or(ptr::null(), |v| v.as_ptr())
    })
    .unwrap_or(ptr::null())
}

fn record_thread_error((plain, json): (CString, CString)) {
    catch_ffi_panic(
        || {
            store_thread_cstring(&ERROR, Some(plain));
            store_thread_cstring(&ERROR_JSON, Some(json));
        },
        |_| (),
    );
}

fn record_null_session_error() {
    let err: exn::Exn<DataFrameError> =
        DataFrameError::invalid_sql("Missing session handle").into();
    record_thread_error(format_exn_error(&err));
}

/// # Safety
/// `session` must be null or point to a live `GooseSession` for the duration of this call.
unsafe fn record_session_panic(session: *const GooseSession, msg: &str) -> c_int {
    let pair = format_panic_error(msg);
    // SAFETY: Caller guarantees session is null or live.
    if let Some(s) = unsafe { session.as_ref() } {
        s.last_error.set(pair.clone());
    }
    record_thread_error(pair);
    -1
}

/// # Safety
/// `handle` must be null or an owned boxed handle being closed once, outside concurrent calls.
unsafe fn close_handle<T>(handle: *mut T) {
    if !handle.is_null() {
        catch_ffi_panic(
            || {
                // SAFETY: The caller transfers this open box back to the library.
                drop(unsafe { Box::from_raw(handle) });
            },
            |_| (),
        );
    }
}

/// # Safety
/// `session` must be null or a live handle.
unsafe fn session_error_slot(
    session: *const GooseSession,
    key: &'static LocalKey<RefCell<ThreadErrorSlot>>,
    select: impl FnOnce(&(CString, CString)) -> &CString,
) -> *const c_char {
    catch_ffi_panic(
        || {
            // SAFETY: The caller retains the session while obtaining the error snapshot.
            let Some(s) = (unsafe { session.as_ref() }) else {
                return ptr::null();
            };
            let snapshot = s.last_error.0.lock().clone();
            key.try_with(|cell| {
                let mut slot = cell.borrow_mut();
                slot.session = snapshot;
                slot.session
                    .as_deref()
                    .map_or(ptr::null(), |pair| select(pair).as_ptr())
            })
            .unwrap_or(ptr::null())
        },
        |_| ptr::null(),
    )
}

fn memory_limit(value: u64) -> exn::Result<Option<usize>, DataFrameError> {
    if value == 0 {
        return Ok(None);
    }
    Ok(Some(usize::try_from(value).map_err(|_| {
        DataFrameError::invalid_sql("Memory limit exceeds address space")
    })?))
}

/// # Safety
/// A non-null pointer must reference a valid NUL-terminated string for this call.
unsafe fn optional_text(pointer: *const c_char) -> exn::Result<Option<String>, DataFrameError> {
    if pointer.is_null() {
        return Ok(None);
    }
    // SAFETY: Guaranteed by caller for the duration of this conversion.
    let text = unsafe { CStr::from_ptr(pointer) }
        .to_str()
        .map_err(|_| DataFrameError::invalid_sql("Expected a UTF-8 string"))?;
    Ok(Some(text.to_owned()))
}

/// Reads a prefix-compatible C options struct whose first field is `struct_size: usize`.
///
/// Accepts caller structs with `min_size <= struct_size <= sizeof(T)` by zero-initializing any
/// trailing fields absent from an older caller. Accepts larger structs up to
/// [`MAX_EXTENSIBLE_STRUCT_SIZE`] when all trailing bytes past `sizeof(T)` are zero; rejects
/// non-zero trailing bytes so newer options are never silently ignored.
///
/// # Safety
/// A non-null pointer must provide an initialized size word. For a supported size,
/// the corresponding options layout and any extension bytes must be readable.
unsafe fn options<T: Copy>(
    pointer: *const T,
    min_size: usize,
) -> exn::Result<Option<T>, DataFrameError> {
    if pointer.is_null() {
        return Ok(None);
    }
    // SAFETY: Every C option layout begins with an initialized size_t.
    let caller_size = unsafe { pointer.cast::<usize>().read() };
    if caller_size < min_size {
        exn::bail!(DataFrameError::invalid_sql(
            "Options struct_size is too small"
        ));
    }
    if caller_size > MAX_EXTENSIBLE_STRUCT_SIZE {
        exn::bail!(DataFrameError::invalid_sql(
            "Unsupported options struct_size"
        ));
    }
    let current_size = std::mem::size_of::<T>();
    if caller_size > current_size {
        // SAFETY: Caller declared caller_size readable bytes at pointer (bounded by
        // MAX_EXTENSIBLE_STRUCT_SIZE).
        let extra = unsafe {
            std::slice::from_raw_parts(
                pointer.cast::<u8>().add(current_size),
                caller_size - current_size,
            )
        };
        if extra.iter().any(|&b| b != 0) {
            exn::bail!(DataFrameError::invalid_sql(
                "Options struct_size contains unsupported trailing fields"
            ));
        }
    }
    let mut out = std::mem::MaybeUninit::<T>::zeroed();
    let copy_len = caller_size.min(current_size);
    // SAFETY: pointer is valid for copy_len bytes and out is zero-initialized for sizeof(T) bytes.
    unsafe {
        ptr::copy_nonoverlapping(
            pointer.cast::<u8>(),
            out.as_mut_ptr().cast::<u8>(),
            copy_len,
        );
        Ok(Some(out.assume_init()))
    }
}

/// Writes a prefix-compatible C output struct whose first field is `struct_size: usize`.
///
/// Validates `min_size <= caller_size <= MAX_EXTENSIBLE_STRUCT_SIZE` before writing any byte.
/// Copies `min(caller_size, sizeof(T))` bytes (reporting that length in the leading `struct_size`
/// word) and zeroes any trailing caller bytes beyond `sizeof(T)`.
///
/// # Safety
/// If `out` is non-null, its leading `size_t` word must be initialized. If that size is within
/// `min_size..=MAX_EXTENSIBLE_STRUCT_SIZE`, `out` must reference at least `caller_size` writable
/// bytes.
unsafe fn write_output_struct<T: Copy>(
    out: *mut T,
    value: T,
    min_size: usize,
    label: &str,
) -> exn::Result<(), DataFrameError> {
    if out.is_null() {
        exn::bail!(DataFrameError::invalid_sql(format!(
            "Missing {label} output pointer"
        )));
    }
    // SAFETY: Read only the size word before validating bounds.
    let caller_size = unsafe { out.cast::<usize>().read() };
    if caller_size < min_size {
        exn::bail!(DataFrameError::invalid_sql(format!(
            "{label} struct_size is too small"
        )));
    }
    if caller_size > MAX_EXTENSIBLE_STRUCT_SIZE {
        exn::bail!(DataFrameError::invalid_sql(format!(
            "Unsupported {label} struct_size"
        )));
    }
    let known_size = std::mem::size_of::<T>();
    let copy_len = caller_size.min(known_size);
    let mut staged = value;
    // SAFETY: T is #[repr(C)] with `struct_size: usize` at offset 0 and caller_size bytes are
    // writable at out.
    unsafe {
        (&raw mut staged).cast::<usize>().write(copy_len);
        if caller_size >= known_size {
            out.cast::<u8>().write_bytes(0, caller_size);
            out.write(staged);
        } else {
            ptr::copy_nonoverlapping((&raw const staged).cast::<u8>(), out.cast::<u8>(), copy_len);
        }
    }
    Ok(())
}

/// # Safety
/// out_error must be NULL or a writable pointer slot valid throughout the call.
unsafe fn open_handle<T>(
    out_error: *mut *const c_char,
    open: impl FnOnce() -> exn::Result<T, DataFrameError>,
) -> *mut T {
    let result = catch_ffi_panic(
        || open().map_err(|e| format_exn_error(&e)),
        |e| Err(format_panic_error(e)),
    );
    let (handle, plain, json) = match result {
        Ok(handle) => (Box::into_raw(Box::new(handle)), None, None),
        Err((plain, json)) => (ptr::null_mut(), Some(plain), Some(json)),
    };
    let text = catch_ffi_panic(
        || {
            let text_ptr = store_thread_cstring(&ERROR, plain);
            store_thread_cstring(&ERROR_JSON, json);
            text_ptr
        },
        |_| c"Error reporting unavailable".as_ptr(),
    );
    if !out_error.is_null() {
        // SAFETY: The caller has supplied a writable output slot.
        unsafe { out_error.write(text) };
    }
    handle
}

fn run(
    handle: Option<&GooseSession>,
    op: impl FnOnce(&GooseSession) -> exn::Result<(), DataFrameError>,
) -> c_int {
    let Some(handle) = handle else {
        record_null_session_error();
        return -1;
    };
    let error = catch_ffi_panic(
        || op(handle).err().map(|e| format_exn_error(&e)),
        |e| Some(format_panic_error(e)),
    );
    match error {
        Some(pair) => {
            handle.last_error.set(pair);
            -1
        }
        None => {
            handle.last_error.clear();
            0
        }
    }
}

struct SessionExportIter {
    inner: QueryStream,
    error_slot: Weak<SessionErrorSlot>,
}

impl Iterator for SessionExportIter {
    type Item = exn::Result<RowVector, goose_io::IoError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let step = catch_ffi_panic(|| Ok(self.inner.next()), |msg| Err(msg.to_owned()));
            match step {
                Ok(None) => return None,
                Ok(Some(Ok(batch))) if batch.active_rows() == 0 => continue,
                Ok(Some(Ok(batch))) => return Some(Ok(batch)),
                Ok(Some(Err(e))) => {
                    if let Some(slot) = self.error_slot.upgrade() {
                        slot.set(format_exn_error(&e));
                    }
                    let error = goose_io::IoError::new(e.code, e.message.clone());
                    return Some(Err(e.raise(error)));
                }
                Err(panic_msg) => {
                    if let Some(slot) = self.error_slot.upgrade() {
                        slot.set(format_panic_error(&panic_msg));
                    }
                    return Some(Err(goose_io::IoError::new(
                        goose_ir::ErrorCode::Internal,
                        panic_msg,
                    )
                    .into()));
                }
            }
        }
    }
}

fn export_session_arrow_stream(
    query_stream: QueryStream,
    error_slot: Weak<SessionErrorSlot>,
) -> ArrowArrayStream {
    let schema = query_stream.schema().clone();
    goose_io::arrow_ffi::export_arrow_stream_from_iter(
        schema,
        SessionExportIter {
            inner: query_stream,
            error_slot,
        },
    )
}

/// # Safety
/// `opts.table_bindings` (when `num_table_bindings > 0`) and each binding's descriptors must be
/// valid for the duration of this call.
unsafe fn import_table_bindings(
    session: &Session,
    opts: &GooseQueryOptions,
) -> exn::Result<Vec<ArrowTableArgument>, DataFrameError> {
    if opts.num_table_bindings == 0 {
        return Ok(Vec::new());
    }
    if opts.table_bindings.is_null() {
        exn::bail!(DataFrameError::invalid_sql("Missing table_bindings array"));
    }
    if opts
        .num_table_bindings
        .checked_mul(std::mem::size_of::<GooseTableBinding>())
        .is_none_or(|bytes| bytes > isize::MAX as usize)
    {
        exn::bail!(DataFrameError::invalid_sql("Invalid num_table_bindings"));
    }
    // SAFETY: Caller guarantees opts.num_table_bindings readable GooseTableBinding entries.
    let raw_bindings =
        unsafe { std::slice::from_raw_parts(opts.table_bindings, opts.num_table_bindings) };
    let mut seen = HashSet::new();
    let mut budget = session.query_binding_budget();
    let mut tables = Vec::new();
    for binding in raw_bindings {
        // SAFETY: Caller guarantees borrowed NUL-terminated UTF-8 name when non-null.
        let name = unsafe { optional_text(binding.name)? }
            .filter(|n| !n.is_empty())
            .ok_or_else(|| DataFrameError::invalid_sql("Missing table binding name"))?;
        if !seen.insert(name.clone()) {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Duplicate table binding '{name}'"
            )));
        }
        // SAFETY: Caller guarantees live ArrowSchema when non-null.
        let schema_ref = unsafe { binding.schema.as_ref() }
            .ok_or_else(|| DataFrameError::invalid_sql("Missing table binding schema"))?;
        // SAFETY: The binding borrows the full schema tree for this call.
        let mut logical = unsafe { goose_io::arrow_ffi::import_arrow_schema(schema_ref) }
            .map_err(DataFrameError::from_io)?;
        let mut relaxed_schema: Option<Arc<goose_ir::Schema>> = None;
        let mut batches: Vec<RowVector> = Vec::new();
        if binding.num_batches > 0 {
            if binding.batches.is_null() {
                exn::bail!(DataFrameError::invalid_sql(
                    "Missing table binding batches array"
                ));
            }
            if binding
                .num_batches
                .checked_mul(std::mem::size_of::<ArrowArray>())
                .is_none_or(|bytes| bytes > isize::MAX as usize)
            {
                exn::bail!(DataFrameError::invalid_sql(
                    "Invalid table binding num_batches"
                ));
            }
            // SAFETY: Caller guarantees binding.num_batches readable ArrowArray descriptors.
            let raw_batches =
                unsafe { std::slice::from_raw_parts(binding.batches, binding.num_batches) };
            for raw_batch in raw_batches {
                if raw_batch.length == 0 {
                    continue;
                }
                // SAFETY: Borrowed schema and batch descriptors conform to Arrow C Data Interface.
                let mut batch =
                    unsafe { goose_io::arrow_ffi::import_arrow_batch(schema_ref, raw_batch) }
                        .map_err(DataFrameError::from_io)?;
                if batch.schema.as_ref() != &logical {
                    let widens_nullability = logical
                        .fields
                        .iter()
                        .zip(&batch.schema.fields)
                        .any(|(existing, incoming)| !existing.nullable && incoming.nullable);
                    if widens_nullability {
                        logical = batch.schema.as_ref().clone();
                        let shared = Arc::clone(&batch.schema);
                        for previous in &mut batches {
                            previous.schema = Arc::clone(&shared);
                        }
                        relaxed_schema = Some(shared);
                    } else if let Some(relaxed) = &relaxed_schema {
                        batch.schema = Arc::clone(relaxed);
                    }
                }
                budget(&batch).map_err(DataFrameError::from_io)?;
                batches.push(batch);
            }
        }
        tables.push(ArrowTableArgument {
            name,
            schema: logical,
            batches,
        });
    }
    Ok(tables)
}

fn snapshot_progress(session: &Session) -> GooseProgress {
    let p = session.progress_counters();
    GooseProgress {
        struct_size: std::mem::size_of::<GooseProgress>(),
        phase: u32::from(p.phase as u8),
        current_stage: p.current_stage,
        total_stages: p.total_stages,
        splits_done: p.splits_done,
        splits_total: p.splits_total,
        rows_scanned: p.rows_scanned,
        bytes_scanned: p.bytes_scanned,
        spilled_bytes: p.spilled_bytes,
        remaining_table_bytes: session
            .remaining_table_bytes()
            .map_or(u64::MAX, |v| v as u64),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn goose_version() -> *const c_char {
    concat!(env!("CARGO_PKG_VERSION"), "\0").as_ptr().cast()
}

#[unsafe(no_mangle)]
pub extern "C" fn goose_abi_version() -> u32 {
    GOOSE_ABI_VERSION
}

/// # Safety
/// Strings, options, and the optional error output must satisfy the layout in goose.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_db_open(
    uri_or_path: *const c_char,
    opts: *const GooseDbOptions,
    out_error: *mut *const c_char,
) -> *mut GooseDatabase {
    // SAFETY: The caller provides live inputs and a writable optional error slot.
    unsafe {
        open_handle(out_error, || {
            let mut config = DatabaseOptions::default();
            if let Some(opts) = options(opts, V1_DB_OPTIONS_SIZE)? {
                config.memory_limit_bytes = memory_limit(opts.memory_limit_bytes)?;
                config.num_threads = (opts.num_threads != 0).then_some(opts.num_threads);
                config.scratch_dir = optional_text(opts.scratch_dir)?.map(Into::into);
                config.workspace_dsl = optional_text(opts.workspace_dsl)?;
                config.allow_local_paths = opts.disallow_local_paths == 0;
            }
            let uri = optional_text(uri_or_path)?.unwrap_or_default();
            Ok(GooseDatabase(Database::open(&uri, config)?))
        })
    }
}

/// # Safety
/// db must be null or an open handle being closed exactly once, outside concurrent calls.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_db_close(db: *mut GooseDatabase) {
    // SAFETY: Caller upholds the single-close contract documented above.
    unsafe { close_handle(db) };
}

/// # Safety
/// db must be null or a live handle. Options and output must satisfy goose.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_open(
    db: *mut GooseDatabase,
    opts: *const GooseSessionOptions,
    out_error: *mut *const c_char,
) -> *mut GooseSession {
    // SAFETY: The caller provides live inputs and an optional writable error slot.
    unsafe {
        open_handle(out_error, || {
            let db = match db.as_ref() {
                Some(db) => db.0.clone(),
                None => Database::open(":memory:", Default::default())?,
            };
            let mut config = SessionOptions::default();
            if let Some(opts) = options(opts, V1_SESSION_OPTIONS_SIZE)? {
                config.memory_limit_bytes = memory_limit(opts.memory_limit_bytes)?;
                config.num_threads = (opts.num_threads != 0).then_some(opts.num_threads);
                config.read_only = opts.read_only != 0;
                config.tenant_id = optional_text(opts.tenant_id)?;
                config.timeout =
                    (opts.timeout_ms != 0).then(|| Duration::from_millis(opts.timeout_ms));
            }
            Ok(GooseSession {
                session: db.session(config)?,
                last_error: Arc::default(),
            })
        })
    }
}

/// # Safety
/// session must be null or an owned handle being closed once, outside concurrent calls.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_close(session: *mut GooseSession) {
    // SAFETY: Caller upholds the single-close contract documented above.
    unsafe { close_handle(session) };
}

/// # Safety
/// session must be null or valid. dsl must be null or a NUL-terminated UTF-8 string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_apply_workspace(
    session: *mut GooseSession,
    dsl: *const c_char,
) -> c_int {
    // SAFETY: The caller provides a valid session and a borrowed string or null.
    unsafe {
        run(session.as_ref(), |handle| {
            handle.session.set_workspace(
                &optional_text(dsl)?
                    .ok_or_else(|| DataFrameError::invalid_sql("Missing Goosefile"))?,
            )
        })
    }
}

/// # Safety
/// The caller transfers an initialized Arrow C Stream and borrows a valid handle and name.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_import_arrow_stream(
    session: *mut GooseSession,
    table_name: *const c_char,
    stream: *mut ArrowArrayStream,
) -> c_int {
    catch_ffi_panic(
        || {
            // SAFETY: A non-null stream points to a valid, owned Arrow stream descriptor.
            let input = unsafe { stream.as_mut() }.map(std::mem::take);
            // SAFETY: The name and session are valid for the call; stream ownership was
            // transferred.
            unsafe {
                run(session.as_ref(), |handle| {
                    let input =
                        input.ok_or_else(|| DataFrameError::invalid_sql("Missing Arrow stream"))?;
                    let name = optional_text(table_name)?
                        .ok_or_else(|| DataFrameError::invalid_sql("Missing table name"))?;
                    handle.session.import_arrow_stream(&name, input)
                })
            }
        },
        // SAFETY: session is null or live for the duration of this FFI call.
        |msg| unsafe { record_session_panic(session, msg) },
    )
}

/// # Safety
/// All non-null pointers must conform to goose.h and the Arrow C Data Interface.
/// The caller owns the parameter descriptors. A non-null out_stream must point to
/// writable storage without a live stream. On failure the slot holds an empty
/// stream with a null release callback. On success the caller owns the stream.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_query_arrow_stream(
    session: *mut GooseSession,
    sql: *const c_char,
    params_schema: *const ArrowSchema,
    params_row: *const ArrowArray,
    out_stream: *mut ArrowArrayStream,
) -> c_int {
    // SAFETY: Forwarded with NULL options; caller upholds pointer contracts.
    unsafe {
        goose_session_query_arrow_stream_with_options(
            session,
            sql,
            params_schema,
            params_row,
            ptr::null(),
            out_stream,
        )
    }
}

/// # Safety
/// All non-null pointers must conform to goose.h and the Arrow C Data Interface.
/// Parameter descriptors and `options` (including any table bindings) are borrowed for
/// this call only. A non-null `out_stream` must point to writable storage without a live
/// stream. On failure the slot holds an empty stream with a null release callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_query_arrow_stream_with_options(
    session: *mut GooseSession,
    sql: *const c_char,
    params_schema: *const ArrowSchema,
    params_row: *const ArrowArray,
    query_options: *const GooseQueryOptions,
    out_stream: *mut ArrowArrayStream,
) -> c_int {
    if !out_stream.is_null() {
        // SAFETY: The output slot may be uninitialized, so write without dropping its contents.
        unsafe { out_stream.write(ArrowArrayStream::empty()) };
    }
    // SAFETY: Optional descriptors are borrowed, with live Arrow buffers for this call only.
    unsafe {
        run(session.as_ref(), |handle| {
            let s = &handle.session;
            if out_stream.is_null() {
                exn::bail!(DataFrameError::invalid_sql("Missing Arrow output slot"));
            }
            let sql =
                optional_text(sql)?.ok_or_else(|| DataFrameError::invalid_sql("Missing SQL"))?;
            let mut epoch = s.cancel_epoch();
            let mut query_timeout_ms = None;
            let mut tables = Vec::new();
            if let Some(opts) = options(query_options, V1_QUERY_OPTIONS_SIZE)? {
                if opts.has_cancel_epoch != 0 {
                    epoch = opts.cancel_epoch;
                } else if opts.cancel_epoch != 0 {
                    exn::bail!(DataFrameError::invalid_sql(
                        "GooseQueryOptions.cancel_epoch requires has_cancel_epoch != 0"
                    ));
                }
                query_timeout_ms = (opts.timeout_ms != 0).then_some(opts.timeout_ms);
                tables = import_table_bindings(s, &opts)?;
            }
            let batch = match (params_schema.as_ref(), params_row.as_ref()) {
                (None, None) => None,
                (Some(schema), Some(row)) if row.length == 1 => {
                    let batch = goose_io::arrow_ffi::import_arrow_parameter_row(schema, row)
                        .map_err(DataFrameError::from_io)?;
                    Some(batch)
                }
                _ => exn::bail!(DataFrameError::invalid_sql(
                    "Parameters require a schema and a one-row Arrow struct"
                )),
            };
            let values = batch.as_ref().map(|b| b.get_row(0)).unwrap_or_default();
            let params = batch
                .iter()
                .flat_map(|b| &b.schema.fields)
                .map(|f| f.name.as_str())
                .zip(values)
                .collect::<Vec<_>>();
            let query_stream =
                s.query_with_tables(&sql, &params, tables, epoch, query_timeout_ms)?;
            let stream =
                export_session_arrow_stream(query_stream, Arc::downgrade(&handle.last_error));
            out_stream.write(stream);
            Ok(())
        })
    }
}

/// # Safety
/// session must be null or a live handle. May run concurrently with query execution.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_cancel(session: *mut GooseSession) -> c_int {
    catch_ffi_panic(
        || {
            // SAFETY: The caller retains the session during this call.
            let Some(handle) = (unsafe { session.as_ref() }) else {
                record_null_session_error();
                return -1;
            };
            handle.session.cancel();
            0
        },
        // SAFETY: session is null or live for the duration of this FFI call.
        |msg| unsafe { record_session_panic(session, msg) },
    )
}

/// # Safety
/// `session` must be null or live; `out` must point to an initialized output struct whose
/// leading `struct_size` word satisfies the `write_output_struct` contract.
unsafe fn write_session_progress<T: Copy>(
    session: *const GooseSession,
    out: *mut T,
    min_size: usize,
    label: &str,
    build: impl FnOnce(&Session) -> T,
) -> c_int {
    catch_ffi_panic(
        || {
            // SAFETY: Non-null pointers obey the size and lifetime contract above.
            unsafe {
                let Some(s) = session.as_ref() else {
                    record_null_session_error();
                    return -1;
                };
                // Atomic loads only: a statement running on another thread holds the
                // session context and may hold the database catalog.
                let snapshot = build(&s.session);
                if let Err(err) = write_output_struct(out, snapshot, min_size, label) {
                    s.last_error.set(format_exn_error(&err));
                    return -1;
                }
            }
            0
        },
        // SAFETY: session is null or live for the duration of this FFI call.
        |msg| unsafe { record_session_panic(session, msg) },
    )
}

/// # Safety
/// session must be null or live. out must point to an initialized GooseProgress
/// with struct_size set to a supported output size from goose.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_progress(
    session: *const GooseSession,
    out: *mut GooseProgress,
) -> c_int {
    // SAFETY: Caller upholds the session and GooseProgress pointer contracts.
    unsafe {
        write_session_progress(
            session,
            out,
            V1_PROGRESS_SIZE,
            "Progress",
            snapshot_progress,
        )
    }
}

/// # Safety
/// session must be null or live. out must point to an initialized GooseJobProgress
/// with progress.struct_size set to a supported output size from goose.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_job_progress(
    session: *const GooseSession,
    out: *mut GooseJobProgress,
) -> c_int {
    // SAFETY: Caller upholds the session and GooseJobProgress pointer contracts.
    unsafe {
        write_session_progress(session, out, V1_JOB_PROGRESS_SIZE, "Job progress", |s| {
            GooseJobProgress {
                progress: snapshot_progress(s),
                abi_version: u64::from(GOOSE_ABI_VERSION),
                cancel_epoch: s.cancel_epoch(),
            }
        })
    }
}

/// # Safety
/// session must be null or a live handle. The returned text is thread-local.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_last_error(session: *const GooseSession) -> *const c_char {
    // SAFETY: The caller retains the session while obtaining the error snapshot.
    unsafe { session_error_slot(session, &ERROR, |pair| &pair.0) }
}

/// # Safety
/// session must be null or a live handle. The returned JSON string is thread-local.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn goose_session_last_error_json(
    session: *const GooseSession,
) -> *const c_char {
    // SAFETY: The caller retains the session while obtaining the error snapshot.
    unsafe { session_error_slot(session, &ERROR_JSON, |pair| &pair.1) }
}

/// Returns the thread-local structured JSON error from the last `goose_db_open`,
/// `goose_session_open`, or NULL-session failure on the current thread, or NULL if none.
#[unsafe(no_mangle)]
pub extern "C" fn goose_last_error_json() -> *const c_char {
    catch_ffi_panic(|| read_thread_cstring(&ERROR_JSON), |_| ptr::null())
}

#[cfg(feature = "test-utils")]
impl GooseDatabase {
    pub fn from_database_for_test(db: Arc<Database>) -> Self {
        Self(db)
    }
}

#[cfg(feature = "test-utils")]
impl GooseSession {
    pub fn session_for_test(&self) -> &Session {
        &self.session
    }
}

#[cfg(feature = "test-utils")]
pub const V1_SESSION_OPTIONS_SIZE_FOR_TEST: usize = V1_SESSION_OPTIONS_SIZE;

#[cfg(feature = "test-utils")]
pub const V1_PROGRESS_SIZE_FOR_TEST: usize = V1_PROGRESS_SIZE;

/// # Safety
/// Caller must uphold the C options pointer and size layout contract of `options`.
#[cfg(feature = "test-utils")]
pub unsafe fn read_options_for_test<T: Copy>(
    pointer: *const T,
    min_size: usize,
) -> exn::Result<Option<T>, DataFrameError> {
    // SAFETY: Caller upholds the C options layout contract.
    unsafe { options(pointer, min_size) }
}

/// # Safety
/// Caller must uphold the C output struct layout contract of `write_output_struct`.
#[cfg(feature = "test-utils")]
pub unsafe fn write_output_struct_for_test<T: Copy>(
    out: *mut T,
    value: T,
    min_size: usize,
) -> exn::Result<(), DataFrameError> {
    // SAFETY: Caller upholds the C output struct layout contract.
    unsafe { write_output_struct(out, value, min_size, "Progress") }
}
