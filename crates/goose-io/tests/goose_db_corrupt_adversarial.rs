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

//! Corrupt, truncated, bit-flipped and maliciously re-sealed `.goose` v3 inputs.
//!
//! Every test writes valid multi-stripe `.goose` v3 files through the public writer, mutates
//! the bytes, and reads them back through the local-file reader and an in-memory
//! [`ObjectStore`]. A read must either fail with an error or return exactly the original rows.
//! It must never panic, hang or abort on an oversized allocation.
//!
//! Footer mutations decompress the rkyv footer, overwrite fields in place, and re-seal
//! the footer checksum and 56-byte tail trailer so the corruption reaches the stripe, page and
//! statistics decoders instead of stopping at the footer checksum.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::mem::size_of_val;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;

use bytes::Bytes;
use goose_format::file::FILE_HEADER_BYTES;
use goose_format::file::FILE_TRAILER_BYTES;
use goose_format::file::FILE_VERSION;
use goose_format::file::GooseFileView;
use goose_io::BoxFuture;
use goose_io::GooseColumnWriteOptions;
use goose_io::GooseFile;
use goose_io::GooseFileWriter;
use goose_io::GooseSortKey;
use goose_io::GooseWriteOptions;
use goose_io::IoError;
use goose_io::ObjectStore;
use goose_io::SinkWriteMode;
use goose_io::credentials::StorageCredentials;
use goose_io::test_utils::stage_scan::decode_stage_source;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

/// Upper bound for one corrupted read. A decoder that loops on corrupt input trips this.
const CASE_DEADLINE: Duration = Duration::from_secs(120);
const TRAILER_BYTES: usize = FILE_TRAILER_BYTES;
const DATA_START: usize = FILE_HEADER_BYTES;

// ---------------------------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------------------------

struct TestDir(PathBuf);

impl TestDir {
    fn new(label: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "goose-corrupt-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn file(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn batch(schema: &Schema, columns: &[Vec<ScalarValue>]) -> RowVector {
    let vectors = schema
        .fields
        .iter()
        .zip(columns)
        .map(|(field, values)| Vector::from_scalars(&field.data_type, values).unwrap())
        .collect();
    RowVector::new(Arc::new(schema.clone()), vectors).unwrap()
}

fn wide_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("run", DataType::Int64, true),
        Field::new("category", DataType::Utf8, true),
        Field::new("amount", DataType::Decimal(18, 3), true),
        Field::new("label", DataType::Utf8, true),
        Field::new("ratio", DataType::Float64, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new("day", DataType::Date32, true),
    ])
}

fn wide_rows(rows: usize) -> Vec<Vec<ScalarValue>> {
    let categories = ["alpha", "beta", "", "gamma-long-category-value"];
    let mut columns: Vec<Vec<ScalarValue>> = (0..8).map(|_| Vec::with_capacity(rows)).collect();
    for i in 0..rows {
        let n = i as i64;
        columns[0].push(ScalarValue::Int64(n));
        columns[1].push(if i % 11 == 0 {
            ScalarValue::Null(DataType::Int64)
        } else {
            // Long runs of repeated values for run-length encoding.
            ScalarValue::Int64(n / 64 - 5)
        });
        columns[2].push(if i % 7 == 0 {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(categories[i % categories.len()].into())
        });
        columns[3].push(match i % 9 {
            0 => ScalarValue::Null(DataType::Decimal(18, 3)),
            1 => ScalarValue::Decimal128(999_999_999_999_999_999, 18, 3),
            2 => ScalarValue::Decimal128(-999_999_999_999_999_999, 18, 3),
            _ => ScalarValue::Decimal128(i128::from(n) * 1_001 - 7_777, 18, 3),
        });
        columns[4].push(if i % 13 == 0 {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(format!(
                "label {i:05} 🦢 payload that is longer than inline"
            ))
        });
        columns[5].push(match i % 10 {
            0 => ScalarValue::Null(DataType::Float64),
            1 => ScalarValue::Float64(f64::NAN),
            2 => ScalarValue::Float64(-0.0),
            3 => ScalarValue::Float64(f64::INFINITY),
            4 => ScalarValue::Float64(f64::NEG_INFINITY),
            _ => ScalarValue::Float64(n as f64 / 8.0),
        });
        columns[6].push(if i % 5 == 0 {
            ScalarValue::Null(DataType::Boolean)
        } else {
            ScalarValue::Boolean(i % 3 == 0)
        });
        columns[7].push(if i % 17 == 0 {
            ScalarValue::Null(DataType::Date32)
        } else {
            ScalarValue::Date32(19_000 + (i % 400) as i32)
        });
    }
    columns
}

fn column_option(encoding: Option<&str>, compression: Option<&str>) -> GooseColumnWriteOptions {
    GooseColumnWriteOptions {
        encoding: encoding.map(str::to_owned),
        compression: compression.map(str::to_owned),
    }
}

/// Writes a multi-stripe, multi-page single-table `.goose` v3 file with explicit encodings and a
/// declared sort key.
fn write_multi_stripe_fixture(path: &Path, rows: usize) {
    let schema = wide_schema();
    let data = wide_rows(rows);
    let options = GooseWriteOptions {
        column_options: BTreeMap::from([
            ("run".into(), column_option(Some("rle"), None)),
            ("category".into(), column_option(Some("dictionary"), None)),
            ("amount".into(), column_option(Some("plain"), Some("lz4"))),
            ("label".into(), column_option(None, Some("zstd"))),
            (
                "ratio".into(),
                column_option(Some("byte_stream_split"), None),
            ),
        ]),
        stripe_rows: Some(rows / 3 + 1),
        page_rows: Some(128),
        ..GooseWriteOptions::default()
    };
    let mut writer = GooseFileWriter::create_with_options(
        path,
        &schema,
        options,
        &[GooseSortKey::asc("id")],
        SinkWriteMode::Overwrite,
    )
    .unwrap();
    for chunk_start in (0..rows).step_by(250) {
        let end = (chunk_start + 250).min(rows);
        let chunk: Vec<Vec<ScalarValue>> = data
            .iter()
            .map(|column| column[chunk_start..end].to_vec())
            .collect();
        writer.write_batch(&batch(&schema, &chunk)).unwrap();
    }
    assert_eq!(writer.finish().unwrap().rows, rows as u64);
}

/// A valid multi-stripe file shared by the tests.
fn fixture() -> &'static Fixture {
    static FIXTURE: OnceLock<Fixture> = OnceLock::new();
    FIXTURE.get_or_init(|| {
        let dir = TestDir::new("fixture");
        let path = dir.file("fixture.goose");
        write_multi_stripe_fixture(&path, 1_500);
        Fixture::new(std::fs::read(&path).unwrap())
    })
}

/// A valid file whose single stripe stores under 1 KiB of column data.
fn tiny_fixture() -> &'static Fixture {
    static FIXTURE: OnceLock<Fixture> = OnceLock::new();
    FIXTURE.get_or_init(|| {
        let dir = TestDir::new("tiny");
        let path = dir.file("tiny.goose");
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]);
        let data = batch(
            &schema,
            &[
                (1..=5).map(ScalarValue::Int64).collect(),
                vec![
                    ScalarValue::Utf8("a".into()),
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Utf8("".into()),
                    ScalarValue::Utf8("dd".into()),
                    ScalarValue::Utf8("a".into()),
                ],
            ],
        );
        let mut writer =
            GooseFileWriter::create(&path, &schema, GooseWriteOptions::default()).unwrap();
        writer.write_batch(&data).unwrap();
        writer.finish().unwrap();
        let bytes = std::fs::read(&path).unwrap();
        let data_bytes = trailer(&bytes).footer_offset as usize - DATA_START;
        assert!(
            data_bytes <= 1024,
            "tiny fixture stores {data_bytes} data bytes"
        );
        assert!(
            bytes.len() <= 4096,
            "tiny fixture grew to {} bytes",
            bytes.len()
        );
        Fixture::new(bytes)
    })
}

struct Fixture {
    bytes: Arc<Vec<u8>>,
    /// Rows of every table read from the unmodified file, rendered for exact comparison.
    expected: Vec<String>,
}

impl Fixture {
    fn new(bytes: Vec<u8>) -> Self {
        let expected = match read_in_memory(&bytes) {
            Ok(rows) => rows,
            Err(error) => panic!("valid fixture failed to read: {error:?}"),
        };
        let local = TestDir::new("expected");
        let path = local.file("expected.goose");
        std::fs::write(&path, &bytes).unwrap();
        assert_eq!(read_local(&path, true).unwrap(), expected);
        assert!(!expected.is_empty());
        Self {
            bytes: Arc::new(bytes),
            expected,
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Readers
// ---------------------------------------------------------------------------------------------

/// Minimal object store that serves immutable in-memory objects and rejects short reads.
struct MemoryStore {
    objects: Mutex<HashMap<String, Bytes>>,
}

impl MemoryStore {
    fn with(key: &str, bytes: &[u8]) -> Arc<Self> {
        Arc::new(Self {
            objects: Mutex::new(HashMap::from([(
                key.to_owned(),
                Bytes::copy_from_slice(bytes),
            )])),
        })
    }

    fn object(&self, key: &str) -> exn::Result<Bytes, IoError> {
        self.objects
            .lock()
            .unwrap()
            .get(key)
            .cloned()
            .ok_or_else(|| IoError::table_not_found(format!("missing object {key}")).into())
    }
}

impl ObjectStore for MemoryStore {
    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async move { Ok(self.object(key)?.len() as u64) })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let object = self.object(key)?;
            let start = usize::try_from(start).ok();
            match start.and_then(|s| Some(s..s.checked_add(len)?)) {
                Some(range) if range.end <= object.len() => Ok(object.slice(range)),
                _ => exn::bail!(IoError::transport(format!(
                    "range {start:?}+{len} outside object of {} bytes",
                    object.len()
                ))),
            }
        })
    }
}

fn render(batches: &[RowVector], out: &mut Vec<String>, table: &str) {
    for batch in batches {
        for row in batch.active_indices() {
            out.push(format!("{table}:{:?}", batch.get_row(row)));
        }
    }
}

/// Exercises every read entry point of the file: statistics, a full scan, a projected and
/// filtered scan, a streaming scan, and optionally a stage-scan round trip.
fn drain(file: &GooseFile, stage: bool) -> exn::Result<Vec<String>, IoError> {
    let name = "events";
    let schema = file.schema().clone();
    let _ = file.file_bytes();
    let _ = file.page_index_bytes();
    let _ = file.sort_keys();
    let source = file.open_table(name);
    let _ = source.prepare_statistics();
    let _ = source.estimated_row_count();
    let _ = source.row_count_upper_bound();
    let _ = source.estimated_size_bytes();
    for field in &schema.fields {
        let _ = source.column_stats(&field.name);
        let _ = source.integer_bounds(&field.name);
        let _ = source.distinct_estimate(&field.name);
    }

    let (morsels, _) = source.plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4_096))?;
    let mut rows = Vec::new();
    for morsel in &morsels {
        render(&source.read_morsel(morsel, 1_000)?, &mut rows, name);
    }

    let filter = goose_ir::col("id").gt(Expr::Literal(ScalarValue::Int64(10)));
    let (morsels, _) = source.plan_morsels(goose_vector::ScanPlanRequest::new(
        Some(&[0]),
        std::slice::from_ref(&filter),
        512,
    ))?;
    for morsel in &morsels {
        source.read_morsel(morsel, 97)?;
    }

    let (morsels, _) = source.plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4_096))?;
    for morsel in &morsels {
        source.read_morsel_streaming(morsel, 333, 64 * 1024, &mut |_| Ok(true))?;
    }

    if stage && let Some(payload) = source.encode_stage_source(&[])? {
        let remote = decode_stage_source(name, &schema, &payload, Vec::new())?;
        let (morsels, _) =
            remote.plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4_096))?;
        for morsel in &morsels {
            remote.read_morsel(morsel, 1_000)?;
        }
    }
    Ok(rows)
}

#[test]
fn truncated_footer_names_the_file() {
    let root = TestDir::new("short");
    let path = root.file("broken.goose");
    std::fs::write(&path, b"short").unwrap();
    assert!(
        read_local(&path, false)
            .unwrap_err()
            .message
            .contains("broken.goose")
    );
    assert!(
        read_in_memory(b"short")
            .unwrap_err()
            .message
            .contains("memory/corrupt.goose")
    );
}

fn read_local(path: &Path, stage: bool) -> exn::Result<Vec<String>, IoError> {
    let file = GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default())?;
    drain(&file, stage)
}

fn read_in_memory(bytes: &[u8]) -> exn::Result<Vec<String>, IoError> {
    let key = "memory/corrupt.goose";
    let file = GooseFile::open_with_store(key, MemoryStore::with(key, bytes))?;
    drain(&file, false)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Path_ {
    Local,
    Memory,
}

#[derive(Debug)]
enum Outcome {
    Rows(Vec<String>),
    Error(ErrorCode, String),
    Panicked(String),
}

/// Reads `bytes` on a separate thread so that a panic or a hang is reported against the case
/// instead of taking down the whole test.
fn guarded_read(label: &str, bytes: Arc<Vec<u8>>, path: Path_, dir: &TestDir) -> Outcome {
    let file = match path {
        Path_::Local => {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let file = dir.file(&format!(
                "case-{}.goose",
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::write(&file, bytes.as_slice()).unwrap();
            Some(file)
        }
        Path_::Memory => None,
    };
    let (tx, rx) = mpsc::channel();
    let worker_file = file.clone();
    let handle = std::thread::Builder::new()
        .name(format!("corrupt-{label}"))
        .spawn(move || {
            let result = match &worker_file {
                Some(file) => read_local(file, true),
                None => read_in_memory(&bytes),
            };
            let _ = tx.send(result.map_err(|error| (error.code, error.message.clone())));
        })
        .unwrap();
    let outcome = match rx.recv_timeout(CASE_DEADLINE) {
        Ok(Ok(rows)) => Outcome::Rows(rows),
        Ok(Err((code, message))) => Outcome::Error(code, message),
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            let payload = handle.join().err();
            let message = payload
                .as_ref()
                .and_then(|p| {
                    p.downcast_ref::<String>()
                        .cloned()
                        .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                })
                .unwrap_or_else(|| "non-string panic payload".into());
            if let Some(file) = &file {
                let _ = std::fs::remove_file(file);
            }
            return Outcome::Panicked(message);
        }
        Err(mpsc::RecvTimeoutError::Timeout) => {
            panic!("{label} ({path:?}): read did not finish within {CASE_DEADLINE:?}")
        }
    };
    handle.join().unwrap();
    if let Some(file) = &file {
        let _ = std::fs::remove_file(file);
    }
    outcome
}

/// What a corrupted read is allowed to produce.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Expect {
    /// The corruption must be detected.
    Error,
    /// The read may fail, or it may succeed only with exactly the original rows.
    ErrorOrOriginal,
    /// The read may fail or succeed with any rows, but must not panic, hang or abort.
    NoPanic,
}

#[derive(Default)]
struct Report {
    cases: usize,
    errors: BTreeMap<String, usize>,
    clean_reads: usize,
    failures: Vec<String>,
}

impl Report {
    fn check(&mut self, label: &str, bytes: Vec<u8>, expect: Expect, paths: &[Path_]) {
        self.check_against(label, bytes, expect, paths, &fixture().expected);
    }

    fn check_against(
        &mut self,
        label: &str,
        bytes: Vec<u8>,
        expect: Expect,
        paths: &[Path_],
        expected: &[String],
    ) {
        let dir = TestDir::new("case");
        let bytes = Arc::new(bytes);
        for &path in paths {
            self.cases += 1;
            match guarded_read(label, Arc::clone(&bytes), path, &dir) {
                Outcome::Panicked(message) => self
                    .failures
                    .push(format!("{label} ({path:?}): panicked: {message}")),
                Outcome::Error(code, message) => {
                    if message.is_empty() {
                        self.failures
                            .push(format!("{label} ({path:?}): empty {code:?} error message"));
                    }
                    *self.errors.entry(format!("{code:?}")).or_default() += 1;
                }
                Outcome::Rows(rows) => {
                    self.clean_reads += 1;
                    match expect {
                        Expect::Error => self.failures.push(format!(
                            "{label} ({path:?}): corruption went undetected ({} rows)",
                            rows.len()
                        )),
                        Expect::ErrorOrOriginal if rows != expected => self.failures.push(format!(
                            "{label} ({path:?}): silently returned different rows ({} vs {} \
                                 expected)",
                            rows.len(),
                            expected.len()
                        )),
                        _ => {}
                    }
                }
            }
        }
    }

    fn finish(self, suite: &str) {
        eprintln!(
            "{suite}: {} reads, {} clean, errors by code {:?}",
            self.cases, self.clean_reads, self.errors
        );
        assert!(
            self.failures.is_empty(),
            "{suite}: {} of {} reads misbehaved:\n{}",
            self.failures.len(),
            self.cases,
            self.failures.join("\n")
        );
    }
}

const BOTH: &[Path_] = &[Path_::Local, Path_::Memory];
const MEMORY: &[Path_] = &[Path_::Memory];

// ---------------------------------------------------------------------------------------------
// Trailer and footer helpers. The layout mirrors the documented 56-byte v3 FileTrailer.
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
struct RawTrailer {
    footer_offset: u64,
    comp_len: u32,
    uncomp_len: u32,
    footer_crc: u32,
    codec: u8,
    reserved: u8,
    version: u16,
    incompat: u64,
    ro_compat: u64,
    reserved2: u32,
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())
}

impl RawTrailer {
    fn decode(bytes: &[u8]) -> Self {
        Self {
            footer_offset: u64_at(bytes, 0),
            comp_len: u32_at(bytes, 8),
            uncomp_len: u32_at(bytes, 12),
            footer_crc: u32_at(bytes, 16),
            codec: bytes[20],
            reserved: bytes[21],
            version: u16::from_le_bytes([bytes[22], bytes[23]]),
            incompat: u64_at(bytes, 24),
            ro_compat: u64_at(bytes, 32),
            reserved2: u32_at(bytes, 40),
        }
    }

    fn encode(&self) -> [u8; TRAILER_BYTES] {
        let mut out = [0u8; TRAILER_BYTES];
        out[0..8].copy_from_slice(&self.footer_offset.to_le_bytes());
        out[8..12].copy_from_slice(&self.comp_len.to_le_bytes());
        out[12..16].copy_from_slice(&self.uncomp_len.to_le_bytes());
        out[16..20].copy_from_slice(&self.footer_crc.to_le_bytes());
        out[20] = self.codec;
        out[21] = self.reserved;
        out[22..24].copy_from_slice(&self.version.to_le_bytes());
        out[24..32].copy_from_slice(&self.incompat.to_le_bytes());
        out[32..40].copy_from_slice(&self.ro_compat.to_le_bytes());
        out[40..44].copy_from_slice(&self.reserved2.to_le_bytes());
        let crc = crc32fast::hash(&out[0..44]);
        out[44..48].copy_from_slice(&crc.to_le_bytes());
        out[48..56].copy_from_slice(b"GOOSEDB1");
        out
    }
}

type TrailerEdit = Box<dyn Fn(&mut RawTrailer)>;

fn trailer(file: &[u8]) -> RawTrailer {
    RawTrailer::decode(&file[file.len() - TRAILER_BYTES..])
}

/// Writes `t` as the trailing 56-byte trailer, re-sealing its trailer checksum.
fn reseal_trailer(file: &[u8], t: RawTrailer) -> Vec<u8> {
    let mut out = file.to_vec();
    let len = out.len();
    out[len - TRAILER_BYTES..].copy_from_slice(&t.encode());
    out
}

fn with_trailer(file: &[u8], edit: impl FnOnce(&mut RawTrailer)) -> Vec<u8> {
    let mut t = trailer(file);
    edit(&mut t);
    reseal_trailer(file, t)
}

/// Returns the uncompressed rkyv footer of a v3 file.
fn footer_bytes(file: &[u8]) -> Vec<u8> {
    let t = trailer(file);
    let start = t.footer_offset as usize;
    let raw = &file[start..start + t.comp_len as usize];
    match t.codec {
        0 => raw.to_vec(),
        1 => lz4_flex::block::decompress(raw, t.uncomp_len as usize).unwrap(),
        other => panic!("unexpected footer codec {other}"),
    }
}

/// Replaces the footer with `archive` stored uncompressed and re-seals the footer checksum and
/// 56-byte tail trailer.
fn with_footer(file: &[u8], archive: &[u8]) -> Vec<u8> {
    let mut t = trailer(file);
    let mut out = file[..t.footer_offset as usize].to_vec();
    out.extend_from_slice(archive);
    out.extend_from_slice(&[0; TRAILER_BYTES]);
    t.codec = 0;
    t.comp_len = archive.len() as u32;
    t.uncomp_len = archive.len() as u32;
    t.footer_crc = crc32fast::hash(archive);
    reseal_trailer(&out, t)
}

/// One mutable scalar slot inside the footer.
#[derive(Clone, Debug)]
struct Slot {
    label: String,
    at: usize,
    width: usize,
    kind: SlotKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SlotKind {
    /// Row counts for a stripe or the file.
    Rows,
    /// Byte offset of a physical span.
    SpanOffset,
    /// Byte length of a physical span.
    SpanLen,
    /// Page count of a column chunk.
    PageCount,
    /// Statistics, identifiers, checksums and other fields with no allocation role.
    Other,
}

/// Picks the first, middle and last element of a vector.
fn sample(count: usize) -> Vec<usize> {
    let mut picks = vec![0, count / 2, count.saturating_sub(1)];
    picks.retain(|&i| i < count);
    picks.dedup();
    picks
}

fn view_from_footer(bytes: &[u8]) -> GooseFileView {
    GooseFileView::from_footer_bytes(bytes, u64::MAX / 2).unwrap()
}

/// Compute offsets from a checked aligned copy of the same archive. Mutations
/// target the original file bytes, never the validated references.
fn offset<T>(view: &GooseFileView, value: &T) -> usize {
    std::ptr::from_ref(value) as usize - view.raw_footer_bytes().as_ptr() as usize
}

fn footer_slots(bytes: &[u8]) -> Vec<Slot> {
    use SlotKind::*;
    let view = view_from_footer(bytes);
    let archived = view.archived_footer();
    let mut slots = Vec::new();
    macro_rules! scalar {
        ($field:expr, $label:expr, $kind:expr) => {{
            let value = &$field;
            slots.push(Slot {
                label: $label,
                at: offset(&view, value),
                width: size_of_val(value),
                kind: $kind,
            });
        }};
    }
    let prefix = "file";
    scalar!(archived.total_rows, format!("{prefix}.total_rows"), Rows);
    scalar!(
        archived.total_storage_bytes,
        format!("{prefix}.total_storage_bytes"),
        Other
    );
    for (i, summary) in archived.column_summaries.iter().enumerate() {
        scalar!(
            summary.null_count,
            format!("{prefix}.summary[{i}].null_count"),
            Other
        );
        for (key, bytes) in [
            ("min", &summary.min_scalar),
            ("max", &summary.max_scalar),
            ("hll", &summary.hll_registers),
        ] {
            for j in sample(bytes.len()) {
                scalar!(bytes[j], format!("{prefix}.summary[{i}].{key}[{j}]"), Other);
            }
        }
    }
    let b = &archived.stripes;
    scalar!(b.num_columns, format!("{prefix}.num_columns"), Other);
    macro_rules! vector {
        ($field:ident,$kind:expr) => {
            for i in sample(b.$field.len()) {
                scalar!(
                    b.$field[i],
                    format!("{prefix}.{}[{i}]", stringify!($field)),
                    $kind
                );
            }
        };
    }
    vector!(stripe_ids, Other);
    vector!(stripe_rows, Rows);
    vector!(uncompressed_len, Other);
    vector!(logical_bytes, Other);
    vector!(null_count, Other);
    vector!(distinct_kind, Other);
    vector!(distinct_value, Other);
    vector!(paged_data_offset, SpanOffset);
    vector!(paged_data_len, SpanLen);
    vector!(paged_page_count, PageCount);
    vector!(paged_physical_type, Other);
    for (key, pool) in [("min", &b.min_scalars), ("max", &b.max_scalars)] {
        for i in sample(pool.offsets.len()) {
            scalar!(
                pool.offsets[i],
                format!("{prefix}.{key}.offsets[{i}]"),
                Other
            );
        }
        for i in sample(pool.data.len()) {
            scalar!(pool.data[i], format!("{prefix}.{key}.data[{i}]"), Other);
        }
    }
    let mut span_slots = |span: &goose_format::stripe::ArchivedBlockSpan, name: String| {
        scalar!(span.offset, format!("{name}.offset"), SpanOffset);
        scalar!(
            span.compressed_len,
            format!("{name}.compressed_len"),
            SpanLen
        );
        scalar!(
            span.uncompressed_len,
            format!("{name}.uncompressed_len"),
            SpanLen
        );
        scalar!(span.crc32, format!("{name}.crc32"), Other);
    };
    for i in sample(b.paged_page_index.len()) {
        span_slots(&b.paged_page_index[i], format!("{prefix}.page_index[{i}]"));
    }
    for (key, spans) in [
        ("dict", &b.dict_spans),
        ("fsst", &b.fsst_spans),
        ("zstd", &b.zstd_dict_spans),
    ] {
        for i in sample(spans.len()) {
            span_slots(&spans[i].span, format!("{prefix}.{key}[{i}]"));
        }
    }
    slots
}

fn write_slot(archive: &mut [u8], slot: &Slot, value: u64) {
    let bytes = value.to_le_bytes();
    archive[slot.at..slot.at + slot.width].copy_from_slice(&bytes[..slot.width]);
}

fn read_slot(archive: &[u8], slot: &Slot) -> u64 {
    let mut bytes = [0; 8];
    bytes[..slot.width].copy_from_slice(&archive[slot.at..slot.at + slot.width]);
    u64::from_le_bytes(bytes)
}

/// Adversarial values for a slot, each with the expectation it must meet.
fn hostile_values(slot: &Slot, original: u64, file_len: u64) -> Vec<(u64, Expect)> {
    let max = if slot.width == 8 {
        u64::MAX
    } else {
        (1u64 << (8 * slot.width)) - 1
    };
    let mut values = vec![
        (0, Expect::NoPanic),
        (max, Expect::NoPanic),
        (max - 7, Expect::NoPanic),
        (original ^ 1, Expect::NoPanic),
    ];
    if slot.width >= 4 {
        values.push((u64::from(u32::MAX >> 1) + 1, Expect::NoPanic));
        values.push((file_len.min(max), Expect::NoPanic));
        values.push((file_len.saturating_sub(1).min(max), Expect::NoPanic));
    }
    if slot.width == 8 {
        values.push((1 << 33, Expect::NoPanic));
        values.push((i64::MAX as u64, Expect::NoPanic));
        values.push((original.wrapping_add(file_len), Expect::NoPanic));
    }
    let must_fail = |value: u64| match slot.kind {
        // Billions of rows can never be backed by a file of a few kilobytes.
        SlotKind::Rows => value >= 1 << 32,
        // Spans that begin or end beyond the file, or whose end wraps, cannot be read.
        SlotKind::SpanOffset => value >= file_len,
        SlotKind::SpanLen => slot.width == 8 && value >= file_len,
        SlotKind::PageCount => value >= u64::from(u32::MAX >> 1),
        SlotKind::Other => false,
    };
    for (value, expect) in &mut values {
        if *value != original && must_fail(*value) {
            *expect = Expect::Error;
        }
    }
    values.retain(|(value, _)| *value != original);
    values
}

// ---------------------------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------------------------

#[test]
fn valid_fixtures_round_trip_through_every_reader() {
    let fixture = fixture();
    assert_eq!(fixture.expected.len(), 1_500);
    assert!(
        fixture
            .expected
            .iter()
            .any(|row| row.contains("NaN") && row.starts_with("events:"))
    );
    let tiny = tiny_fixture();
    assert_eq!(tiny.expected.len(), 5);

    // The fixture must cover several stripes, paged columns and page indexes.
    let archive = footer_bytes(&fixture.bytes);
    let slots = footer_slots(&archive);
    for needle in [
        "stripe_rows[2]",
        "page_index",
        "paged_data_offset",
        "paged_page_count",
    ] {
        assert!(
            slots.iter().any(|slot| slot.label.contains(needle)),
            "fixture footer lacks {needle}: {:?}",
            slots.iter().map(|s| &s.label).collect::<Vec<_>>()
        );
    }
    let db_dir = TestDir::new("stats");
    let path = db_dir.file("stats.goose");
    std::fs::write(&path, fixture.bytes.as_slice()).unwrap();
    let file =
        GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap();
    assert_eq!(file.format_version(), FILE_VERSION);
    assert!(file.page_index_bytes() > 0);
    assert!(file.view().num_stripes() >= 3);
}

#[test]
fn truncation_at_every_offset_is_rejected() {
    let mut report = Report::default();
    for (name, fixture) in [("tiny", tiny_fixture()), ("multi", fixture())] {
        let bytes = &fixture.bytes;
        let t = trailer(bytes);
        // Every prefix through the in-memory store, including zero bytes and a partial magic.
        for len in 0..bytes.len() {
            report.check_against(
                &format!("{name} truncated to {len}"),
                bytes[..len].to_vec(),
                Expect::Error,
                MEMORY,
                &fixture.expected,
            );
        }
        // Critical boundaries and a stride through the local-file reader.
        let f_off = t.footer_offset as usize;
        let mut cuts = vec![
            0,
            1,
            4,
            7,
            8,
            DATA_START - 1,
            DATA_START,
            DATA_START + 1,
            (DATA_START + f_off) / 2,
            f_off - 1,
            f_off,
            f_off + 1,
            bytes.len() - TRAILER_BYTES - 1,
            bytes.len() - TRAILER_BYTES,
            bytes.len() - 8,
            bytes.len() - 1,
        ];
        cuts.extend((0..bytes.len()).step_by(211));
        cuts.sort_unstable();
        cuts.dedup();
        for len in cuts {
            report.check_against(
                &format!("{name} truncated to {len}"),
                bytes[..len].to_vec(),
                Expect::Error,
                &[Path_::Local],
                &fixture.expected,
            );
        }
        // Removing the committed trailer but keeping the length (zeroed tail).
        let mut zeroed = bytes.to_vec();
        let len = zeroed.len();
        zeroed[len - TRAILER_BYTES..].fill(0);
        report.check_against(
            &format!("{name} zeroed trailer"),
            zeroed,
            Expect::Error,
            BOTH,
            &fixture.expected,
        );
        // Removing the footer bytes but keeping the trailer.
        let mut no_footer = bytes[..f_off].to_vec();
        no_footer.extend_from_slice(&bytes[len - TRAILER_BYTES..]);
        report.check_against(
            &format!("{name} footer removed"),
            no_footer,
            Expect::Error,
            BOTH,
            &fixture.expected,
        );
        // Removing a slice of stripe data shifts every later span.
        let mut hole = bytes[..DATA_START + 64].to_vec();
        hole.extend_from_slice(&bytes[DATA_START + 128..]);
        report.check_against(
            &format!("{name} stripe data hole"),
            hole,
            Expect::Error,
            BOTH,
            &fixture.expected,
        );
    }
    report.finish("truncation");
}

#[test]
fn trailing_garbage_is_rejected() {
    let fixture = fixture();
    let mut report = Report::default();
    for extra in [1usize, 7, TRAILER_BYTES, 4_096, 70_000] {
        let mut bytes = fixture.bytes.to_vec();
        bytes.extend((0..extra).map(|i| (i * 31 + 7) as u8));
        report.check(
            &format!("{extra} trailing bytes"),
            bytes,
            Expect::Error,
            BOTH,
        );
    }
    // A duplicated copy of the trailer appended past EOF.
    let mut bytes = fixture.bytes.to_vec();
    bytes.extend_from_slice(&fixture.bytes[fixture.bytes.len() - TRAILER_BYTES..]);
    report.check("duplicated trailer", bytes, Expect::Error, BOTH);
    report.finish("trailing garbage");
}

#[test]
fn bit_flips_are_detected_or_harmless() {
    let mut report = Report::default();
    for (name, fixture) in [("tiny", tiny_fixture()), ("multi", fixture())] {
        let bytes = &fixture.bytes;
        let t = trailer(bytes);
        let f_off = t.footer_offset as usize;
        let len = bytes.len();
        let mut positions: Vec<usize> = (0..DATA_START).collect();
        positions.extend(f_off.saturating_sub(16)..len);
        // Data and page-index bytes: a stride plus a seeded scatter.
        positions.extend((DATA_START..f_off).step_by(if len > 4_096 { 37 } else { 1 }));
        let mut state = 0x005E_ED0F_C0DE_u64;
        for _ in 0..400 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            positions.push(DATA_START + (state >> 17) as usize % (f_off - DATA_START));
        }
        positions.sort_unstable();
        positions.dedup();
        for (n, at) in positions.into_iter().enumerate() {
            let mut flipped = bytes.to_vec();
            flipped[at] ^= 1 << (n % 8);
            report.check_against(
                &format!("{name} bit {} of byte {at}", n % 8),
                flipped.clone(),
                Expect::ErrorOrOriginal,
                MEMORY,
                &fixture.expected,
            );
            if n % 5 == 0 || at < DATA_START || at >= len - TRAILER_BYTES {
                report.check_against(
                    &format!("{name} bit {} of byte {at}", n % 8),
                    flipped,
                    Expect::ErrorOrOriginal,
                    &[Path_::Local],
                    &fixture.expected,
                );
            }
        }
    }
    report.finish("bit flips");
}

#[test]
fn magic_version_feature_and_checksum_corruption_is_rejected() {
    let fixture = fixture();
    let bytes: &[u8] = &fixture.bytes;
    let len = bytes.len();
    let mut report = Report::default();

    // Flipped magic in header and trailer.
    for at in 0..8 {
        let mut flipped = bytes.to_vec();
        flipped[at] ^= 0x20;
        flipped[len - 8 + at] ^= 0x20;
        report.check(&format!("magic byte {at}"), flipped, Expect::Error, BOTH);
    }
    // Wrong magic family.
    let mut foreign = bytes.to_vec();
    foreign[0..8].copy_from_slice(b"PAR1PAR1");
    foreign[len - 8..].copy_from_slice(b"PAR1PAR1");
    report.check("foreign magic", foreign, Expect::Error, BOTH);
    // Trailer checksum alone.
    let mut bad_crc = bytes.to_vec();
    bad_crc[len - TRAILER_BYTES + 44] ^= 0xFF;
    report.check("trailer crc", bad_crc, Expect::Error, BOTH);

    // Re-sealed trailers with unsupported or inconsistent contents.
    let reseal_cases: Vec<(&str, TrailerEdit)> = vec![
        ("version 0", Box::new(|t: &mut RawTrailer| t.version = 0)),
        ("version 2", Box::new(|t: &mut RawTrailer| t.version = 2)),
        ("version 3", Box::new(|t: &mut RawTrailer| t.version = 3)),
        (
            "version u16::MAX",
            Box::new(|t: &mut RawTrailer| t.version = u16::MAX),
        ),
        ("footer codec 2", Box::new(|t: &mut RawTrailer| t.codec = 2)),
        (
            "footer codec 255",
            Box::new(|t: &mut RawTrailer| t.codec = 255),
        ),
        (
            "reserved byte",
            Box::new(|t: &mut RawTrailer| t.reserved = 1),
        ),
        (
            "reserved2 dword",
            Box::new(|t: &mut RawTrailer| t.reserved2 = 1),
        ),
        (
            "incompat bit 0",
            Box::new(|t: &mut RawTrailer| t.incompat = 1),
        ),
        (
            "incompat all bits",
            Box::new(|t: &mut RawTrailer| t.incompat = u64::MAX),
        ),
        (
            "footer_offset 0",
            Box::new(|t: &mut RawTrailer| t.footer_offset = 0),
        ),
        (
            "footer_offset inside header",
            Box::new(|t: &mut RawTrailer| t.footer_offset = DATA_START as u64 - 1),
        ),
        (
            "footer_offset u64::MAX",
            Box::new(|t: &mut RawTrailer| t.footer_offset = u64::MAX),
        ),
        (
            "footer offset+len wraps",
            Box::new(|t: &mut RawTrailer| {
                t.footer_offset = u64::MAX - 10;
                t.comp_len = 100;
            }),
        ),
        ("comp_len 0", Box::new(|t: &mut RawTrailer| t.comp_len = 0)),
        (
            "comp_len u32::MAX",
            Box::new(|t: &mut RawTrailer| t.comp_len = u32::MAX),
        ),
        (
            "footer shifted left",
            Box::new(|t: &mut RawTrailer| {
                t.footer_offset -= 8;
                t.comp_len += 8;
            }),
        ),
        (
            "uncomp_len 0",
            Box::new(|t: &mut RawTrailer| t.uncomp_len = 0),
        ),
        (
            "uncomp_len u32::MAX",
            Box::new(|t: &mut RawTrailer| t.uncomp_len = u32::MAX),
        ),
        (
            "uncomp_len above 64 MiB limit",
            Box::new(|t: &mut RawTrailer| t.uncomp_len = (64 << 20) + 1),
        ),
        (
            "uncomp_len at 64 MiB limit",
            Box::new(|t: &mut RawTrailer| t.uncomp_len = 64 << 20),
        ),
        (
            "uncomp_len off by one",
            Box::new(|t: &mut RawTrailer| t.uncomp_len += 1),
        ),
        (
            "footer crc",
            Box::new(|t: &mut RawTrailer| t.footer_crc ^= 1),
        ),
        (
            "lz4 codec over plain footer",
            Box::new(|t: &mut RawTrailer| {
                t.codec = 1 - t.codec.min(1);
            }),
        ),
    ];
    for (name, edit) in &reseal_cases {
        report.check(name, with_trailer(bytes, edit), Expect::Error, BOTH);
    }

    // Front header destroyed: local reads check header; remote reads may still open from tail.
    let mut no_header = bytes.to_vec();
    no_header[..DATA_START].fill(0xAA);
    report.check(
        "front header destroyed",
        no_header,
        Expect::ErrorOrOriginal,
        BOTH,
    );
    // Unknown read-only-compatible features still allow reads.
    report.check(
        "unknown ro-compat feature",
        with_trailer(bytes, |t| t.ro_compat = 1 << 63),
        Expect::ErrorOrOriginal,
        BOTH,
    );
    report.finish("trailer corruption");

    // Unknown read-only-compatible features must keep returning the original rows.
    let compat = with_trailer(bytes, |t| t.ro_compat = 1 << 40);
    assert_eq!(read_in_memory(&compat).unwrap(), fixture.expected);
}

#[test]
fn resealed_footer_garbage_is_rejected() {
    let fixture = fixture();
    let bytes: &[u8] = &fixture.bytes;
    let archive = footer_bytes(bytes);
    let mut report = Report::default();
    // An empty, a random and a truncated footer that each pass the footer checksum.
    report.check("empty footer", with_footer(bytes, &[]), Expect::Error, BOTH);
    let mut state = 0x00DD_BA11_u64;
    let random: Vec<u8> = (0..512)
        .map(|_| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as u8
        })
        .collect();
    report.check(
        "random footer",
        with_footer(bytes, &random),
        Expect::Error,
        BOTH,
    );
    for cut in [
        4,
        8,
        archive.len() / 3,
        archive.len() / 2,
        archive.len() - 1,
        archive.len() - 4,
    ] {
        report.check(
            &format!("footer truncated to {cut}"),
            with_footer(bytes, &archive[..cut]),
            Expect::Error,
            BOTH,
        );
    }
    let view = view_from_footer(&archive);
    let archived = view.archived_footer();
    let fields = offset(&view, &archived.schema.fields);
    let tag = offset(&view, &archived.schema.fields[0].physical_type);
    let name = archived.schema.fields[0].name.as_str().as_ptr() as usize
        - view.raw_footer_bytes().as_ptr() as usize;
    for (label, at, data) in [
        (
            "out of bounds relative pointer",
            fields,
            &i32::MAX.to_le_bytes()[..],
        ),
        ("huge field count", fields + 4, &u32::MAX.to_le_bytes()),
        ("invalid physical type", tag, &[255]),
        ("invalid UTF-8", name, &[0x80]),
    ] {
        let mut mutated = archive.clone();
        mutated[at..at + data.len()].copy_from_slice(data);
        report.check(label, with_footer(bytes, &mutated), Expect::Error, BOTH);
    }
    // Unchanged footer re-sealed uncompressed still reads the original rows.
    report.check(
        "re-sealed footer",
        with_footer(bytes, &archive),
        Expect::ErrorOrOriginal,
        BOTH,
    );
    report.finish("footer garbage");
    assert_eq!(
        read_in_memory(&with_footer(bytes, &archive)).unwrap(),
        fixture.expected
    );

    // Seeded multi-byte mutations of the re-sealed footer never panic.
    let mut report = Report::default();
    for i in 0..300usize {
        let mut mutated = archive.clone();
        for _ in 0..1 + i % 4 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let at = (state >> 20) as usize % mutated.len();
            mutated[at] ^= (state >> 7) as u8 | 1;
        }
        report.check(
            &format!("footer mutation {i}"),
            with_footer(bytes, &mutated),
            Expect::NoPanic,
            if i % 10 == 0 { BOTH } else { MEMORY },
        );
    }
    report.finish("footer mutations");
}

#[test]
fn out_of_bounds_overlapping_and_overflowing_spans_are_rejected() {
    let fixture = fixture();
    let bytes: &[u8] = &fixture.bytes;
    let archive = footer_bytes(bytes);
    let slots = footer_slots(&archive);
    let file_len = bytes.len() as u64;
    let mut report = Report::default();
    for slot in &slots {
        let original = read_slot(&archive, slot);
        for (value, expect) in hostile_values(slot, original, file_len) {
            let mut mutated = archive.clone();
            write_slot(&mut mutated, slot, value);
            report.check(
                &format!("{} = {value:#x} (was {original:#x})", slot.label),
                with_footer(bytes, &mutated),
                expect,
                MEMORY,
            );
        }
    }
    report.finish("footer slots (memory)");

    // Local-file reads of the span-shaped slots, plus targeted overlaps.
    let mut report = Report::default();
    for slot in slots
        .iter()
        .filter(|slot| matches!(slot.kind, SlotKind::SpanOffset | SlotKind::SpanLen))
    {
        let original = read_slot(&archive, slot);
        for (value, expect) in hostile_values(slot, original, file_len) {
            let mut mutated = archive.clone();
            write_slot(&mut mutated, slot, value);
            report.check(
                &format!("{} = {value:#x} (was {original:#x})", slot.label),
                with_footer(bytes, &mutated),
                expect,
                &[Path_::Local],
            );
        }
    }
    // Overlapping spans: point every paged column chunk of the first stripe at the first one,
    // and point a page index at the footer and at the front header.
    let view = view_from_footer(&archive);
    let archived = view.archived_footer();
    let stripes = &archived.stripes;
    if !stripes.paged_data_offset.is_empty() {
        let n = stripes.paged_data_offset.len();
        let offsets = offset(&view, &stripes.paged_data_offset[0]);
        let lens = offset(&view, &stripes.paged_data_len[0]);
        let mut overlap = archive.clone();
        let first = u64_at(&archive, offsets);
        let first_len = u64_at(&archive, lens);
        for i in 1..n {
            overlap[offsets + 8 * i..offsets + 8 * i + 8].copy_from_slice(&first.to_le_bytes());
            overlap[lens + 8 * i..lens + 8 * i + 8].copy_from_slice(&first_len.to_le_bytes());
        }
        report.check(
            "all paged chunks alias the first",
            with_footer(bytes, &overlap),
            Expect::NoPanic,
            BOTH,
        );
        let mut shifted = archive.clone();
        let half = first_len / 2;
        shifted[offsets..offsets + 8].copy_from_slice(&(first + half).to_le_bytes());
        report.check(
            "paged chunk starts mid-chunk",
            with_footer(bytes, &shifted),
            Expect::Error,
            BOTH,
        );
        for (name, target, len) in [
            ("paged chunk inside front header", 0u64, first_len),
            (
                "paged chunk overlapping the footer",
                trailer(bytes).footer_offset - 4,
                first_len,
            ),
            ("paged chunk offset+len wraps", u64::MAX - 3, 64),
        ] {
            let mut moved = archive.clone();
            moved[offsets..offsets + 8].copy_from_slice(&target.to_le_bytes());
            moved[lens..lens + 8].copy_from_slice(&len.to_le_bytes());
            report.check(name, with_footer(bytes, &moved), Expect::Error, BOTH);
        }
    }
    if !stripes.paged_page_index.is_empty() {
        let f_off = trailer(bytes).footer_offset;
        for (name, off, len) in [
            ("page index inside front header", 0u64, 64u32),
            ("page index over the footer", f_off, 64),
            ("page index offset+len wraps", u64::MAX - 7, 64),
            ("page index absurd length", DATA_START as u64, u32::MAX),
        ] {
            let mut moved = archive.clone();
            for entry in stripes.paged_page_index.iter() {
                let span = self::offset(&view, &entry.offset);
                moved[span..span + 8].copy_from_slice(&off.to_le_bytes());
                moved[span + 8..span + 12].copy_from_slice(&len.to_le_bytes());
                moved[span + 12..span + 16].copy_from_slice(&len.to_le_bytes());
            }
            report.check(name, with_footer(bytes, &moved), Expect::Error, BOTH);
        }
    }
    report.finish("footer spans (local)");
}

#[test]
fn absurd_row_count_metadata_on_tiny_file() {
    let tiny = tiny_fixture();
    let bytes: &[u8] = &tiny.bytes;
    assert!(trailer(bytes).footer_offset as usize - DATA_START <= 1024);
    let archive = footer_bytes(bytes);
    let slots = footer_slots(&archive);
    let mut report = Report::default();
    for claimed in [3_000_000_000u64, 1 << 40, u64::MAX / 2, u64::MAX] {
        for slot in slots.iter().filter(|slot| slot.kind == SlotKind::Rows) {
            let mut mutated = archive.clone();
            write_slot(&mut mutated, slot, claimed);
            report.check_against(
                &format!("{} claims {claimed} rows", slot.label),
                with_footer(bytes, &mutated),
                Expect::Error,
                BOTH,
                &tiny.expected,
            );
        }
        // Every row, byte and page count at once.
        let mut all = archive.clone();
        for slot in &slots {
            if matches!(slot.kind, SlotKind::Rows | SlotKind::PageCount)
                || slot.label.contains("logical_bytes")
                || slot.label.contains("uncompressed_len")
            {
                write_slot(&mut all, slot, claimed);
            }
        }
        report.check_against(
            &format!("all counts claim {claimed}"),
            with_footer(bytes, &all),
            Expect::Error,
            BOTH,
            &tiny.expected,
        );
    }
    // Zero-row stripes backed by real pages.
    for slot in slots.iter().filter(|slot| slot.kind == SlotKind::Rows) {
        let mut mutated = archive.clone();
        write_slot(&mut mutated, slot, 0);
        report.check_against(
            &format!("{} claims zero rows", slot.label),
            with_footer(bytes, &mutated),
            Expect::NoPanic,
            BOTH,
            &tiny.expected,
        );
    }
    // Decoded sizes far beyond the file: allocations must stay bounded by the real payload.
    for slot in slots.iter().filter(|slot| {
        slot.label.contains("uncompressed_len") || slot.label.contains("logical_bytes")
    }) {
        for claimed in [1u64 << 31, 1 << 40, u64::MAX] {
            let mut mutated = archive.clone();
            write_slot(&mut mutated, slot, claimed);
            report.check_against(
                &format!("{} claims {claimed} bytes", slot.label),
                with_footer(bytes, &mutated),
                Expect::NoPanic,
                BOTH,
                &tiny.expected,
            );
        }
    }
    report.finish("absurd row counts");
}

/// Re-runs the absurd-metadata cases in a child process whose address space is capped at
/// 2 GiB, so that any allocation sized from untrusted counts aborts the child and fails here.
#[cfg(target_os = "linux")]
#[test]
fn absurd_metadata_stays_within_a_two_gib_address_space() {
    let exe = std::env::current_exe().unwrap();
    let status = std::process::Command::new("bash")
        .arg("-c")
        .arg(
            "ulimit -v 2097152 && exec \"$0\" --exact absurd_row_count_metadata_on_tiny_file \
             --test-threads=1 --quiet",
        )
        .arg(&exe)
        .status()
        .unwrap();
    assert!(
        status.success(),
        "absurd metadata under a 2 GiB address-space limit exited with {status}"
    );
}
