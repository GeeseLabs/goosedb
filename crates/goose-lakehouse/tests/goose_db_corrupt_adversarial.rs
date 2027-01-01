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
use goose_io::IoError;
use goose_io::ObjectStore;
use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::GooseColumnWriteOptions;
use goose_lakehouse::GooseFile;
use goose_lakehouse::GooseFileWriter;
use goose_lakehouse::GooseSortKey;
use goose_lakehouse::GooseWriteOptions;
use goose_lakehouse::SinkWriteMode;
use goose_lakehouse::test_utils::stage_scan::decode_stage_source;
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
    /// Byte offset of a required physical span.
    SpanOffset,
    /// Byte length of a required physical span.
    SpanLen,
    /// Byte offset or length of an advisory skip-index span (bloom / page_dict_mask), which
    /// falls back to absent when out of bounds and must still return exact original rows or fail.
    AdvisorySpan,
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
    for i in sample(b.streams.len()) {
        let entry = &b.streams[i];
        if (entry.flags.to_native() & goose_format::stripe::STREAM_FLAG_ADVISORY) == 0 {
            let kind = entry.kind.to_native();
            span_slots(&entry.span, format!("{prefix}.stream[{i}:k{kind}]"));
        }
    }
    drop(span_slots);
    for i in sample(b.streams.len()) {
        let entry = &b.streams[i];
        if (entry.flags.to_native() & goose_format::stripe::STREAM_FLAG_ADVISORY) != 0 {
            let kind = entry.kind.to_native();
            let label = format!("{prefix}.stream[{i}:k{kind}]");
            let span = &entry.span;
            scalar!(span.offset, format!("{label}.offset"), AdvisorySpan);
            scalar!(
                span.compressed_len,
                format!("{label}.compressed_len"),
                AdvisorySpan
            );
            scalar!(
                span.uncompressed_len,
                format!("{label}.uncompressed_len"),
                AdvisorySpan
            );
            scalar!(span.crc32, format!("{label}.crc32"), AdvisorySpan);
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
        SlotKind::AdvisorySpan => false,
        SlotKind::PageCount => value >= u64::from(u32::MAX >> 1),
        SlotKind::Other => false,
    };
    for (value, expect) in &mut values {
        if *value != original {
            if slot.kind == SlotKind::AdvisorySpan {
                *expect = Expect::ErrorOrOriginal;
            } else if must_fail(*value) {
                *expect = Expect::Error;
            }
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

// ---------------------------------------------------------------------------------------------
// Seeded differential, pruning, pushed-aggregate and structured-corruption fuzzer
// ---------------------------------------------------------------------------------------------

mod differential_fuzzer {
    use std::collections::BTreeMap;
    use std::panic::AssertUnwindSafe;
    use std::panic::catch_unwind;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_format::paged::PageCodec;
    use goose_format::paged::PageDecompressor;
    use goose_format::paged::PageEncoding;
    use goose_format::paged::PageIndex;
    use goose_format::paged::PageLayout;
    use goose_format::paged::StripeDecomp;
    use goose_format::stripe::BlockSpan;
    use goose_io::IoError;
    use goose_io::credentials::StorageCredentials;
    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::ErrorCode;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::GlobalContext;
    use goose_ir::ScalarFunc;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::UnaryOp;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::variant::VariantRef;
    use goose_lakehouse::GooseColumnWriteOptions;
    use goose_lakehouse::GooseFile;
    use goose_lakehouse::GooseFileWriter;
    use goose_lakehouse::GooseSortKey;
    use goose_lakehouse::GooseWriteOptions;
    use goose_lakehouse::SinkWriteMode;
    use goose_lakehouse::test_utils::goose_db::scan::with_goose_delete_positions;
    use goose_lakehouse::test_utils::stage_scan::decode_stage_source;
    use goose_vector::IoMorsel;
    use goose_vector::RowVector;
    use goose_vector::RuntimeFilter;
    use goose_vector::ScanAggAdjOp;
    use goose_vector::ScanAggOp;
    use goose_vector::ScanAggSpec;
    use goose_vector::ScanAggStateKind;
    use goose_vector::ScanPlanRequest;
    use goose_vector::TableSource;
    use goose_vector::Vector;
    use roaring::RoaringTreemap;

    use super::MemoryStore;
    use super::TestDir;
    use super::batch;
    use super::footer_bytes;
    use super::footer_slots;
    use super::hostile_values;
    use super::offset;
    use super::read_slot;
    use super::reseal_trailer;
    use super::trailer;
    use super::view_from_footer;
    use super::with_footer;
    use super::write_slot;

    const DEFAULT_SEEDS: usize = 64;
    const DEFAULT_BASE_SEED: u64 = 0x474F_4F53_4546_3700;
    const WIDE_DECIMAL_RADIX: i128 = 10_000_000_000_000_000_000;

    #[derive(Clone)]
    struct Rng(u64);

    impl Rng {
        fn new(seed: u64) -> Self {
            Self(seed ^ 0x9E37_79B9_7F4A_7C15)
        }

        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        fn range(&mut self, upper: usize) -> usize {
            if upper <= 1 {
                0
            } else {
                (self.next_u64() as usize) % upper
            }
        }

        fn range_inclusive(&mut self, lo: usize, hi: usize) -> usize {
            lo + self.range(hi - lo + 1)
        }

        fn chance(&mut self, num: usize, den: usize) -> bool {
            self.range(den) < num
        }

        fn choose<'a, T>(&mut self, slice: &'a [T]) -> &'a T {
            &slice[self.range(slice.len())]
        }
    }

    fn replay_hint(seed: u64) -> String {
        format!(
            "replay=GOOSE_FORMAT_FUZZ_SEED={seed} GOOSE_FORMAT_FUZZ_SEEDS=1 cargo test --locked \
             -p goose-io --test goose_db_corrupt_adversarial \
             goose_format_differential_and_corruption_fuzzer -- --nocapture"
        )
    }

    fn seed_list() -> Vec<u64> {
        let ctx = GlobalContext::current();
        if let Some(raw) = ctx.env_var("GOOSE_FORMAT_FUZZ_SEED") {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                let seed = trimmed
                    .parse::<u64>()
                    .unwrap_or_else(|e| panic!("invalid GOOSE_FORMAT_FUZZ_SEED '{trimmed}': {e}"));
                return vec![seed];
            }
        }
        let count = ctx
            .env_var("GOOSE_FORMAT_FUZZ_SEEDS")
            .and_then(|s| s.trim().parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_SEEDS);
        let base = ctx
            .env_var("GOOSE_FORMAT_FUZZ_BASE_SEED")
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_BASE_SEED);
        (0..count).map(|i| base.wrapping_add(i as u64)).collect()
    }

    #[derive(Clone, Copy, Debug)]
    enum ColKind {
        Boolean,
        Int8,
        Int16,
        Int32,
        Int64,
        UInt8,
        UInt16,
        UInt32,
        UInt64,
        Float32,
        Float64,
        Date32,
        TimestampMicros,
        Decimal9,
        Decimal18,
        Decimal38,
        Utf8,
        Binary,
        Variant,
    }

    const ALL_COL_KINDS: &[ColKind] = &[
        ColKind::Boolean,
        ColKind::Int8,
        ColKind::Int16,
        ColKind::Int32,
        ColKind::Int64,
        ColKind::UInt8,
        ColKind::UInt16,
        ColKind::UInt32,
        ColKind::UInt64,
        ColKind::Float32,
        ColKind::Float64,
        ColKind::Date32,
        ColKind::TimestampMicros,
        ColKind::Decimal9,
        ColKind::Decimal18,
        ColKind::Decimal38,
        ColKind::Utf8,
        ColKind::Binary,
        ColKind::Variant,
    ];

    impl ColKind {
        fn data_type(self) -> DataType {
            match self {
                Self::Boolean => DataType::Boolean,
                Self::Int8 => DataType::Int8,
                Self::Int16 => DataType::Int16,
                Self::Int32 => DataType::Int32,
                Self::Int64 => DataType::Int64,
                Self::UInt8 => DataType::UInt8,
                Self::UInt16 => DataType::UInt16,
                Self::UInt32 => DataType::UInt32,
                Self::UInt64 => DataType::UInt64,
                Self::Float32 => DataType::Float32,
                Self::Float64 => DataType::Float64,
                Self::Date32 => DataType::Date32,
                Self::TimestampMicros => DataType::TimestampMicros,
                Self::Decimal9 => DataType::Decimal(9, 2),
                Self::Decimal18 => DataType::Decimal(18, 3),
                Self::Decimal38 => DataType::Decimal(38, 6),
                Self::Utf8 => DataType::Utf8,
                Self::Binary => DataType::Binary,
                Self::Variant => DataType::Variant,
            }
        }
    }

    fn compatible_encodings(ty: &DataType) -> &'static [&'static str] {
        let int64_backed = matches!(
            ty,
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::Date32
                | DataType::TimestampMicros
        ) || matches!(ty, DataType::Decimal(p, _) if *p <= 18);
        if int64_backed {
            &[
                "auto",
                "plain",
                "dictionary",
                "for",
                "delta",
                "rle",
                "byte_stream_split",
            ]
        } else if *ty == DataType::UInt64 {
            &["auto", "plain", "dictionary", "for", "byte_stream_split"]
        } else if matches!(
            ty,
            DataType::Float32 | DataType::Float64 | DataType::Decimal(..)
        ) {
            &["auto", "plain", "dictionary", "byte_stream_split"]
        } else if matches!(ty, DataType::Variant | DataType::Null) {
            &["auto", "plain"]
        } else {
            &["auto", "plain", "dictionary"]
        }
    }

    const CODECS: &[&str] = &["auto", "uncompressed", "lz4", "snappy", "zstd", "zstd(1)"];

    #[derive(Clone, Copy)]
    enum ColumnRegime {
        Normal,
        Constant,
        AllNull,
        PageAlignedSkew,
        Monotonic,
        HighSkewOutliers,
    }

    fn gen_non_null_scalar(rng: &mut Rng, kind: ColKind, row: usize, regime: usize) -> ScalarValue {
        match kind {
            ColKind::Boolean => ScalarValue::Boolean(match regime % 3 {
                0 => rng.chance(1, 2),
                1 => (row / 32).is_multiple_of(2),
                _ => row.is_multiple_of(7),
            }),
            ColKind::Int8 => match regime % 4 {
                0 => ScalarValue::Int8(rng.next_u64() as i8),
                1 => ScalarValue::Int8(((row as i64 / 16) % 10 - 5) as i8),
                2 => ScalarValue::Int8(*rng.choose(&[i8::MIN, -1, 0, 1, 42, i8::MAX])),
                _ => {
                    if rng.chance(1, 32) {
                        ScalarValue::Int8(i8::MAX)
                    } else {
                        ScalarValue::Int8((rng.range(8) as i8) - 4)
                    }
                }
            },
            ColKind::Int16 => match regime % 4 {
                0 => ScalarValue::Int16(rng.next_u64() as i16),
                1 => ScalarValue::Int16(((row as i64 * 3) % 500 - 250) as i16),
                2 => ScalarValue::Int16(*rng.choose(&[i16::MIN, -100, -1, 0, 1, 100, i16::MAX])),
                _ => {
                    if rng.chance(1, 25) {
                        ScalarValue::Int16(i16::MIN)
                    } else {
                        ScalarValue::Int16(1000 + rng.range(16) as i16)
                    }
                }
            },
            ColKind::Int32 => match regime % 5 {
                0 => ScalarValue::Int32((rng.range(40) as i32) - 20),
                1 => ScalarValue::Int32(10_000 + (row as i32) * 3),
                2 => ScalarValue::Int32(rng.next_u64() as i32),
                3 => ScalarValue::Int32(*rng.choose(&[i32::MIN, -1_000_000, -1, 0, 1, i32::MAX])),
                _ => {
                    // Clustered base + rare huge outliers for PFOR exception lanes.
                    if rng.chance(1, 20) {
                        ScalarValue::Int32(rng.next_u64() as i32)
                    } else {
                        ScalarValue::Int32(50_000 + rng.range(32) as i32)
                    }
                }
            },
            ColKind::Int64 => match regime % 5 {
                0 => ScalarValue::Int64((rng.range(64) as i64) - 32),
                1 => ScalarValue::Int64(1_000_000 + (row as i64) * 7),
                2 => ScalarValue::Int64(rng.next_u64() as i64),
                3 => ScalarValue::Int64(*rng.choose(&[
                    i64::MIN,
                    -100_000_000_000,
                    -1,
                    0,
                    1,
                    100_000_000_000,
                    i64::MAX,
                ])),
                _ => {
                    if rng.chance(1, 24) {
                        ScalarValue::Int64(rng.next_u64() as i64)
                    } else {
                        ScalarValue::Int64(-500 + rng.range(64) as i64)
                    }
                }
            },
            ColKind::UInt8 => match regime % 3 {
                0 => ScalarValue::UInt8(rng.range(256) as u8),
                1 => ScalarValue::UInt8(*rng.choose(&[0, 1, 127, 128, 255])),
                _ => ScalarValue::UInt8((row % 16) as u8),
            },
            ColKind::UInt16 => match regime % 3 {
                0 => ScalarValue::UInt16(rng.next_u64() as u16),
                1 => ScalarValue::UInt16(*rng.choose(&[0, 1, 32767, 32768, u16::MAX])),
                _ => ScalarValue::UInt16((row % 32) as u16 + 500),
            },
            ColKind::UInt32 => match regime % 3 {
                0 => ScalarValue::UInt32(rng.next_u64() as u32),
                1 => ScalarValue::UInt32(*rng.choose(&[
                    0,
                    1,
                    i32::MAX as u32,
                    i32::MAX as u32 + 1,
                    u32::MAX,
                ])),
                _ => ScalarValue::UInt32(1_000 + rng.range(48) as u32),
            },
            ColKind::UInt64 => match regime % 4 {
                0 => ScalarValue::UInt64(rng.range(128) as u64),
                1 => ScalarValue::UInt64(rng.next_u64()),
                2 => ScalarValue::UInt64(*rng.choose(&[
                    0,
                    1,
                    i64::MAX as u64,
                    i64::MAX as u64 + 1,
                    u64::MAX - 1,
                    u64::MAX,
                ])),
                _ => ScalarValue::UInt64((i64::MAX as u64).wrapping_add(rng.range(64) as u64)),
            },
            ColKind::Float32 => match regime % 4 {
                0 => {
                    // Decimal-scaled values that trigger ALP float encoding.
                    let n = (rng.range(2_000) as i32) - 1_000;
                    ScalarValue::Float32(n as f32 / 100.0)
                }
                1 => ScalarValue::Float32(*rng.choose(&[
                    f32::NAN,
                    -0.0,
                    0.0,
                    f32::INFINITY,
                    f32::NEG_INFINITY,
                    -1.25,
                    1.25,
                    f32::MIN_POSITIVE,
                ])),
                2 => {
                    if rng.chance(1, 16) {
                        ScalarValue::Float32(*rng.choose(&[f32::NAN, -0.0, f32::INFINITY]))
                    } else {
                        ScalarValue::Float32((rng.range(500) as f32 - 250.0) / 10.0)
                    }
                }
                _ => ScalarValue::Float32((row as f32) * 0.5 - 10.0),
            },
            ColKind::Float64 => match regime % 4 {
                0 => {
                    // Decimal-scaled values that trigger ALP float encoding.
                    let n = (rng.range(20_000) as i64) - 10_000;
                    ScalarValue::Float64(n as f64 / 100.0)
                }
                1 => ScalarValue::Float64(*rng.choose(&[
                    f64::NAN,
                    -0.0,
                    0.0,
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                    -1e-9,
                    1e9,
                    f64::MIN_POSITIVE / 2.0,
                ])),
                2 => {
                    if rng.chance(1, 16) {
                        ScalarValue::Float64(*rng.choose(&[
                            f64::NAN,
                            -0.0,
                            f64::INFINITY,
                            f64::NEG_INFINITY,
                        ]))
                    } else {
                        ScalarValue::Float64((rng.range(1000) as f64 - 500.0) / 100.0)
                    }
                }
                _ => ScalarValue::Float64((row as f64) * 0.25 - 50.0),
            },
            ColKind::Date32 => match regime % 4 {
                0 => ScalarValue::Date32(18_000 + rng.range(1_500) as i32),
                1 => ScalarValue::Date32(-5_000 + (row as i32) * 2),
                2 => ScalarValue::Date32(*rng.choose(&[
                    -719_162,
                    -1,
                    0,
                    1,
                    19_500,
                    2_932_896,
                    i32::MIN / 2,
                    i32::MAX / 2,
                ])),
                _ => ScalarValue::Date32(20_000 + (rng.range(16) as i32)),
            },
            ColKind::TimestampMicros => match regime % 5 {
                0 => ScalarValue::TimestampMicros(
                    1_700_000_000_000_000 + (rng.range(100_000) as i64) * 1_000,
                ),
                1 => ScalarValue::TimestampMicros(-1_000_000 + (row as i64) * 1_000_000),
                2 => ScalarValue::TimestampMicros(*rng.choose(&[
                    -9_000_000_000_000_000,
                    -1_000_000,
                    -1,
                    0,
                    1,
                    1_700_000_000_000_000,
                    9_000_000_000_000_000,
                ])),
                3 => ScalarValue::TimestampMicros(*rng.choose(&[
                    -62_135_596_800_000_000,
                    -9_223_372_036_854_776,
                    -9_223_372_036_854_775,
                    0,
                    9_223_372_036_854_775,
                    9_223_372_036_854_776,
                    253_402_300_799_999_999,
                ])),
                _ => ScalarValue::TimestampMicros(1_600_000_000_000_000 + (rng.range(32) as i64)),
            },
            ColKind::Decimal9 => {
                let v = match regime % 4 {
                    0 => (rng.range(20_000) as i128) - 10_000,
                    1 => *rng.choose(&[-999_999_999, -10_000, -1, 0, 1, 10_000, 999_999_999]),
                    2 => (row as i128) * 17 - 500,
                    _ => (rng.range(24) as i128) - 12,
                };
                ScalarValue::Decimal128(v, 9, 2)
            }
            ColKind::Decimal18 => {
                let v = match regime % 4 {
                    0 => (rng.range(200_000) as i128) - 100_000,
                    1 => *rng.choose(&[
                        -999_999_999_999_999_999,
                        -1_000_000,
                        -1,
                        0,
                        1,
                        1_000_000,
                        999_999_999_999_999_999,
                    ]),
                    2 => (row as i128) * 1_001 - 7_777,
                    _ => (rng.range(16) as i128) - 8,
                };
                ScalarValue::Decimal128(v, 18, 3)
            }
            ColKind::Decimal38 => {
                let huge = 10_i128.pow(30);
                let v = match regime % 4 {
                    0 => ((rng.range(20_000) as i128) - 10_000) * 1_000_000,
                    1 => *rng.choose(&[
                        -huge,
                        i128::from(i64::MIN) * 100,
                        -1,
                        0,
                        1,
                        i128::from(i64::MAX) * 100,
                        huge,
                    ]),
                    2 => i128::from(row as i64) * 123_456_789_012,
                    _ => (rng.range(16) as i128) - 8,
                };
                ScalarValue::Decimal128(v, 38, 6)
            }
            ColKind::Utf8 => {
                let s = match regime % 6 {
                    // Low-cardinality dictionary & page dict mask regime.
                    0 => {
                        const VOCAB: &[&str] = &[
                            "",
                            "alpha",
                            "beta",
                            "gamma",
                            "PROMO_A",
                            "PROMO_B",
                            "a%b_c\\d",
                            "鹅🦆中文",
                            "\x01low",
                            "\x7fhigh",
                        ];
                        (*rng.choose(VOCAB)).to_owned()
                    }
                    // Long >64B strings sharing identical 64-byte prefix to trigger ZoneMap
                    // truncation flags!
                    1 => {
                        let prefix = "p".repeat(64);
                        let suffix_id = rng.range(12);
                        format!("{prefix}-{suffix_id:02}-tail-{}", rng.range(8))
                    }
                    // FSST-friendly structured URL / log strings.
                    2 => format!(
                        "https://events.example.org/v2/region=us-east-{}/item={:04}/status={}",
                        rng.range(4),
                        rng.range(200),
                        *rng.choose(&["ok", "warn", "err", "PROMO"])
                    ),
                    // LIKE & escape edge cases + CJK/emoji.
                    3 => {
                        let tag = *rng.choose(&[
                            "PROMO",
                            "PROMP",
                            "pre_fix",
                            "pre%fix",
                            "pre\\fix",
                            "中文前缀",
                            "🚀rocket",
                            "",
                        ]);
                        format!("{tag}_{}", rng.range(16))
                    }
                    // Ordered prefix strings (tests tautology pure_like_prefix & sorted bounds).
                    4 => format!("PROMO_{:05}", row % 50),
                    // High-cardinality unique strings (forces Plain/FSST instead of Dict).
                    _ => format!("uniq-{row:06}-{:08x}", rng.next_u64() as u32),
                };
                ScalarValue::Utf8(s)
            }
            ColKind::Binary => {
                let b = match regime % 4 {
                    0 => Vec::new(),
                    1 => {
                        let mut v = vec![0xAB; 64];
                        v.push(rng.range(8) as u8);
                        v.push(0xFF);
                        v
                    }
                    2 => {
                        let len = rng.range_inclusive(1, 24);
                        (0..len).map(|_| rng.next_u64() as u8).collect()
                    }
                    _ => (*rng.choose(&[
                        vec![0x00],
                        vec![0x00, 0x01],
                        vec![0x7F],
                        vec![0x80],
                        vec![0xFF, 0xFF],
                    ]))
                    .clone(),
                };
                ScalarValue::Binary(b)
            }
            ColKind::Variant => {
                // Regime 0..=3 emit shreddable typed objects (including binary Variant UINT and
                // DECIMAL lanes, explicit JSON nulls, type mismatches, and residuals) to exercise
                // every VariantShredded lane; Regime 4 emits heterogeneous values.
                match regime % 5 {
                    0 | 1 => {
                        let k_int = (rng.range(20) as i64) - 10;
                        let k_str = *rng.choose(&["red", "green", "blue", "鹅", ""]);
                        let k_bool = rng.chance(1, 2);
                        let k_flt = (rng.range(100) as f64 - 50.0) / 10.0;
                        let json = match rng.range(10) {
                            0 => format!(
                                r#"{{"k_int":{k_int},"k_str":"{k_str}","k_bool":{k_bool},"k_flt":{k_flt},"extra":[1,null,"z"]}}"#
                            ),
                            1 => format!(r#"{{"k_int":null,"k_str":"{k_str}","k_bool":{k_bool}}}"#),
                            2 => format!(r#"{{"k_int":"not-an-int","k_str":{k_int}}}"#),
                            3 => "{}".to_owned(),
                            _ => format!(
                                r#"{{"k_int":{k_int},"k_str":"{k_str}","k_bool":{k_bool},"k_flt":{k_flt}}}"#
                            ),
                        };
                        ScalarValue::Variant(goose_ir::variant::parse_json(&json).unwrap())
                    }
                    2 => {
                        let mut vb = goose_ir::VariantBuilder::new();
                        vb.begin_object();
                        vb.add_string("k_uint").unwrap();
                        vb.add_u64((i64::MAX as u64).wrapping_add(rng.range(64) as u64));
                        vb.add_string("k_dec").unwrap();
                        vb.add_decimal128((rng.range(10_000) as i128) - 5_000, 2);
                        vb.add_string("k_str").unwrap();
                        vb.add_string(rng.choose(&["a", "b", "c", "鹅"])).unwrap();
                        if rng.chance(1, 5) {
                            vb.add_string("res").unwrap();
                            vb.add_i64(row as i64);
                        }
                        vb.end_object().unwrap();
                        ScalarValue::Variant(vb.finish().unwrap())
                    }
                    3 => {
                        let k_str = *rng.choose(&["a", "b", "c"]);
                        let json = if rng.chance(1, 5) {
                            format!(r#"{{"k_str":"{k_str}","nested":{{"x":{}}}}}"#, rng.range(5))
                        } else {
                            format!(r#"{{"k_str":"{k_str}","k_int":{}}}"#, rng.range(10))
                        };
                        ScalarValue::Variant(goose_ir::variant::parse_json(&json).unwrap())
                    }
                    _ => {
                        let json = match rng.range(6) {
                            0 => "null".to_owned(),
                            1 => format!("{}", (rng.range(100) as i64) - 50),
                            2 => format!(r#""str-{}""#, rng.range(8)),
                            3 => format!("[{},null,true]", rng.range(10)),
                            4 => format!(r#"{{"k_str":"{}","arr":[1,2]}}"#, rng.range(4)),
                            _ => "false".to_owned(),
                        };
                        ScalarValue::Variant(goose_ir::variant::parse_json(&json).unwrap())
                    }
                }
            }
        }
    }

    struct GeneratedFile {
        schema: Schema,
        kinds: Vec<ColKind>,
        rows: Vec<Vec<ScalarValue>>,
        bytes: Vec<u8>,
        sort_keys: Vec<GooseSortKey>,
    }

    fn sort_rows_by_keys(
        schema: &Schema,
        rows: &mut [Vec<ScalarValue>],
        sort_keys: &[GooseSortKey],
    ) {
        if sort_keys.is_empty() {
            return;
        }
        let specs: Vec<(usize, bool, bool)> = sort_keys
            .iter()
            .map(|k| {
                (
                    schema.index_of(&k.column).unwrap(),
                    k.descending,
                    k.nulls_first,
                )
            })
            .collect();
        rows.sort_by(|a, b| {
            for &(idx, desc, nulls_first) in &specs {
                let ord = match (a[idx].is_null(), b[idx].is_null()) {
                    (true, true) => std::cmp::Ordering::Equal,
                    (true, false) => {
                        if nulls_first {
                            std::cmp::Ordering::Less
                        } else {
                            std::cmp::Ordering::Greater
                        }
                    }
                    (false, true) => {
                        if nulls_first {
                            std::cmp::Ordering::Greater
                        } else {
                            std::cmp::Ordering::Less
                        }
                    }
                    (false, false) => {
                        let base = a[idx]
                            .sql_partial_cmp(&b[idx])
                            .unwrap_or(std::cmp::Ordering::Equal);
                        if desc { base.reverse() } else { base }
                    }
                };
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
            }
            // Deterministic tie-breaker on row_id (col 0).
            a[0].sql_partial_cmp(&b[0])
                .unwrap_or(std::cmp::Ordering::Equal)
        });
    }

    fn generate_random_file(seed: u64, dir: &TestDir) -> GeneratedFile {
        let mut rng = Rng::new(seed);

        let trigger_sub_blocks = rng.chance(1, 25);
        // 10% of seeds create >= 8 stripes with sorted keys to hit `sorted_stripe_bounds` binary
        // search in `planning.rs`.
        let trigger_many_stripes = !trigger_sub_blocks && rng.chance(1, 10);
        // ~3% of seeds create a 4,096-row structured binary stripe with 64-row pages to trigger
        // cross-page `PageCodec::ZstdDict` dictionary training and sidecar validation.
        let trigger_zstd_dict = !trigger_sub_blocks && !trigger_many_stripes && rng.chance(1, 30);
        let num_rows = if trigger_sub_blocks {
            rng.range_inclusive(64, 96)
        } else if trigger_many_stripes {
            rng.range_inclusive(180, 260)
        } else if trigger_zstd_dict {
            4_096
        } else {
            match rng.range(100) {
                0..=4 => 0,
                5..=19 => rng.range_inclusive(1, 16),
                20..=59 => rng.range_inclusive(32, 320),
                60..=89 => rng.range_inclusive(1_024, 2_400),
                _ => rng.range_inclusive(64, 256),
            }
        };

        let page_rows = if trigger_sub_blocks {
            64
        } else if trigger_many_stripes {
            8
        } else if trigger_zstd_dict {
            64
        } else if num_rows >= 1_024 {
            *rng.choose(&[64usize, 128, 256, 512, 1024, 1024])
        } else {
            *rng.choose(&[8usize, 16, 32, 64, 128])
        };
        let stripe_rows = if trigger_sub_blocks {
            128
        } else if trigger_many_stripes {
            16
        } else if trigger_zstd_dict {
            4_096
        } else if num_rows >= 1_024 {
            *rng.choose(&[1024usize, 1500, 2048, 2400])
        } else {
            *rng.choose(&[17usize, 32, 64, 128, 256])
        };

        // Always keep `row_id` at col 0 for exact identity tracking, plus 4..=8 typed columns.
        let extra_cols = rng.range_inclusive(4, 8);
        let mut kinds = Vec::with_capacity(1 + extra_cols);
        let mut fields = Vec::with_capacity(1 + extra_cols);
        kinds.push(ColKind::Int64);
        fields.push(Field::new("row_id", DataType::Int64, false));

        // Rotate a guaranteed-coverage kind so every seed exercises distinct types, plus random
        // draws.
        let guaranteed = if trigger_sub_blocks {
            if rng.chance(1, 2) {
                ColKind::Utf8
            } else {
                ColKind::Binary
            }
        } else if trigger_zstd_dict {
            ColKind::Binary
        } else {
            ALL_COL_KINDS[(seed as usize) % ALL_COL_KINDS.len()]
        };
        for c in 0..extra_cols {
            let kind = if c == 0 {
                guaranteed
            } else {
                *rng.choose(ALL_COL_KINDS)
            };
            let nullable = rng.chance(4, 5);
            kinds.push(kind);
            fields.push(Field::new(format!("c{c}"), kind.data_type(), nullable));
        }
        let schema = Schema::new(fields);

        let mut col_data: Vec<Vec<ScalarValue>> = Vec::with_capacity(schema.len());
        // col 0: unique row_id 0..num_rows
        col_data.push(
            (0..num_rows)
                .map(|i| ScalarValue::Int64(i as i64))
                .collect(),
        );

        for (c, &kind) in kinds.iter().enumerate().skip(1) {
            let dt = schema.field(c).data_type.clone();
            let nullable = schema.field(c).nullable;
            let regime_style = match rng.range(12) {
                0 => ColumnRegime::Constant,
                1 if nullable => ColumnRegime::AllNull,
                2 => ColumnRegime::PageAlignedSkew,
                3 => ColumnRegime::Monotonic,
                4 => ColumnRegime::HighSkewOutliers,
                _ => ColumnRegime::Normal,
            };
            let value_regime = rng.range(6);
            let null_pct = if !nullable {
                0
            } else {
                match rng.range(5) {
                    0 => 0,
                    1 => 5,
                    2 => 20,
                    3 => 50,
                    _ => 85,
                }
            };
            let const_val = gen_non_null_scalar(&mut rng, kind, 0, value_regime);
            // High-entropy shared templates for triggering cross-page `PageCodec::ZstdDict`.
            let zstd_templates: Vec<Vec<u8>> = if trigger_zstd_dict && c == 1 {
                (0..16usize)
                    .map(|_| (0..96).map(|_| rng.next_u64() as u8).collect())
                    .collect()
            } else {
                Vec::new()
            };
            let mut vals = Vec::with_capacity(num_rows);
            for r in 0..num_rows {
                let page_idx = r / page_rows.max(1);
                if trigger_sub_blocks && c == 1 {
                    if nullable && r % 19 == 0 {
                        vals.push(ScalarValue::Null(dt.clone()));
                    } else {
                        let tag = format!("sb-{r:04}-");
                        match kind {
                            ColKind::Utf8 => {
                                let mut s = String::with_capacity(20_480);
                                s.push_str(&tag);
                                while s.len() < 20_480 {
                                    s.push_str("goose-sub-block-payload-");
                                }
                                vals.push(ScalarValue::Utf8(s));
                            }
                            ColKind::Binary => {
                                let mut b = vec![(r % 251) as u8; 20_480];
                                b[..tag.len()].copy_from_slice(tag.as_bytes());
                                vals.push(ScalarValue::Binary(b));
                            }
                            _ => unreachable!(),
                        }
                    }
                    continue;
                }
                if trigger_zstd_dict && c == 1 {
                    let mut row_bytes = Vec::with_capacity(114);
                    row_bytes.extend_from_slice(&[0x0a, 0x60]);
                    row_bytes.extend_from_slice(&zstd_templates[rng.range(zstd_templates.len())]);
                    row_bytes.extend_from_slice(&rng.next_u64().to_le_bytes());
                    row_bytes.extend_from_slice(&(r as u64).to_le_bytes());
                    vals.push(ScalarValue::Binary(row_bytes));
                    continue;
                }
                let val = match regime_style {
                    ColumnRegime::AllNull => ScalarValue::Null(dt.clone()),
                    ColumnRegime::Constant => {
                        if nullable && rng.chance(1, 20) {
                            ScalarValue::Null(dt.clone())
                        } else {
                            const_val.clone()
                        }
                    }
                    ColumnRegime::PageAlignedSkew => match page_idx % 4 {
                        0 if nullable => ScalarValue::Null(dt.clone()),
                        1 => const_val.clone(),
                        2 => gen_non_null_scalar(&mut rng, kind, r, value_regime),
                        _ => {
                            if nullable && rng.range(100) < null_pct {
                                ScalarValue::Null(dt.clone())
                            } else {
                                gen_non_null_scalar(&mut rng, kind, r, value_regime)
                            }
                        }
                    },
                    ColumnRegime::Monotonic => {
                        if nullable && rng.chance(1, 25) {
                            ScalarValue::Null(dt.clone())
                        } else {
                            gen_non_null_scalar(&mut rng, kind, r, 1)
                        }
                    }
                    ColumnRegime::HighSkewOutliers => {
                        if nullable && rng.range(100) < null_pct {
                            ScalarValue::Null(dt.clone())
                        } else {
                            gen_non_null_scalar(&mut rng, kind, r, 4)
                        }
                    }
                    ColumnRegime::Normal => {
                        if nullable && rng.range(100) < null_pct {
                            ScalarValue::Null(dt.clone())
                        } else {
                            gen_non_null_scalar(&mut rng, kind, r, value_regime)
                        }
                    }
                };
                vals.push(val);
            }
            col_data.push(vals);
        }

        let mut rows: Vec<Vec<ScalarValue>> = (0..num_rows)
            .map(|r| (0..schema.len()).map(|c| col_data[c][r].clone()).collect())
            .collect();

        // Optional declared sort key (only on orderable non-Variant columns), with rows sorted to
        // match.
        let mut sort_keys = Vec::new();
        if num_rows > 0 && (trigger_many_stripes || rng.chance(1, 2)) {
            let candidates: Vec<usize> = (0..schema.len())
                .filter(|&c| {
                    !matches!(
                        schema.field(c).data_type,
                        DataType::Variant | DataType::Float32 | DataType::Float64
                    )
                })
                .collect();
            if !candidates.is_empty() {
                let first = *rng.choose(&candidates);
                let desc = rng.chance(1, 3);
                let key = if desc {
                    GooseSortKey {
                        column: schema.field(first).name.clone(),
                        descending: true,
                        nulls_first: rng.chance(1, 2),
                    }
                } else {
                    GooseSortKey::asc(&schema.field(first).name)
                };
                sort_keys.push(key);
                if candidates.len() >= 2 && rng.chance(1, 3) {
                    let second = *rng.choose(&candidates);
                    if second != first {
                        sort_keys.push(GooseSortKey::asc(&schema.field(second).name));
                    }
                }
                sort_rows_by_keys(&schema, &mut rows, &sort_keys);
            }
        }

        // Rebuild column-major vectors after any sorting.
        // Keep ~55% of columns on `"auto"` so adaptive encodings (PforFastLanes1024, AlpFloat,
        // Fsst, VariantShredded, ZstdDict, SubBlocks, Bloom, PageDictMask) trigger heavily!
        let mut column_options = BTreeMap::new();
        for (c_idx, field) in schema.fields.iter().enumerate() {
            let enc_choices = compatible_encodings(&field.data_type);
            let enc = if (trigger_zstd_dict || trigger_sub_blocks) && c_idx == 1 {
                Some("auto".to_owned())
            } else if rng.chance(45, 100) {
                Some((*rng.choose(enc_choices)).to_owned())
            } else {
                None
            };
            let comp = if trigger_zstd_dict && c_idx == 1 {
                Some("auto".to_owned())
            } else if rng.chance(1, 2) {
                Some((*rng.choose(CODECS)).to_owned())
            } else {
                None
            };
            if enc.is_some() || comp.is_some() {
                column_options.insert(
                    field.name.clone(),
                    GooseColumnWriteOptions {
                        encoding: enc,
                        compression: comp,
                    },
                );
            }
        }
        let default_comp = if !trigger_zstd_dict && rng.chance(1, 2) {
            Some((*rng.choose(CODECS)).to_owned())
        } else {
            None
        };
        let write_opts = GooseWriteOptions {
            compression: default_comp,
            column_options,
            stripe_rows: Some(stripe_rows),
            page_rows: Some(page_rows),
            ..GooseWriteOptions::default()
        };

        let path = dir.file(&format!("fuzz-{seed}.goose"));
        let mut writer = GooseFileWriter::create_with_options(
            &path,
            &schema,
            write_opts,
            &sort_keys,
            SinkWriteMode::Overwrite,
        )
        .unwrap_or_else(|e| {
            panic!(
                "seed={seed} writer create failed: {e:?}\n{}",
                replay_hint(seed)
            )
        });

        // Write in variable chunks (including occasional 0-row batch).
        let mut pos = 0usize;
        if rng.chance(1, 4) {
            let empty: Vec<Vec<ScalarValue>> = (0..schema.len()).map(|_| Vec::new()).collect();
            writer.write_batch(&batch(&schema, &empty)).unwrap();
        }
        while pos < num_rows {
            let step = rng.range_inclusive(1, 137).min(num_rows - pos);
            let cols: Vec<Vec<ScalarValue>> = (0..schema.len())
                .map(|c| {
                    rows[pos..pos + step]
                        .iter()
                        .map(|row| row[c].clone())
                        .collect()
                })
                .collect();
            writer
                .write_batch(&batch(&schema, &cols))
                .unwrap_or_else(|e| {
                    panic!(
                        "seed={seed} write_batch failed: {e:?}\n{}",
                        replay_hint(seed)
                    )
                });
            pos += step;
        }
        let stats = writer
            .finish()
            .unwrap_or_else(|e| panic!("seed={seed} finish failed: {e:?}\n{}", replay_hint(seed)));
        assert_eq!(
            stats.rows,
            num_rows as u64,
            "seed={seed} row count mismatch\n{}",
            replay_hint(seed)
        );
        let bytes = std::fs::read(&path).unwrap();
        GeneratedFile {
            schema,
            kinds,
            rows,
            bytes,
            sort_keys,
        }
    }

    fn scalar_eq(a: &ScalarValue, b: &ScalarValue) -> bool {
        match (a, b) {
            (ScalarValue::Null(ta), ScalarValue::Null(tb)) => ta == tb,
            (ScalarValue::Float32(x), ScalarValue::Float32(y)) => {
                if x.is_nan() && y.is_nan() {
                    true
                } else {
                    x.to_bits() == y.to_bits()
                }
            }
            (ScalarValue::Float64(x), ScalarValue::Float64(y)) => {
                if x.is_nan() && y.is_nan() {
                    true
                } else {
                    x.to_bits() == y.to_bits()
                }
            }
            (ScalarValue::Variant(va), ScalarValue::Variant(vb)) => {
                va == vb || va.to_json_string() == vb.to_json_string()
            }
            _ => a == b,
        }
    }

    fn row_eq(a: &[ScalarValue], b: &[ScalarValue]) -> bool {
        a.len() == b.len() && a.iter().zip(b).all(|(x, y)| scalar_eq(x, y))
    }

    /// Independent SQL `LIKE` matcher (`%` any sequence, `_` any single char, no default escape).
    fn sql_like(text: &str, pattern: &str) -> bool {
        let t: Vec<char> = text.chars().collect();
        let p: Vec<char> = pattern.chars().collect();
        let (mut ti, mut pi) = (0usize, 0usize);
        let mut star_pi: Option<usize> = None;
        let mut star_ti = 0usize;
        while ti < t.len() {
            if pi < p.len() && (p[pi] == '_' || p[pi] == t[ti]) {
                ti += 1;
                pi += 1;
            } else if pi < p.len() && p[pi] == '%' {
                star_pi = Some(pi);
                star_ti = ti;
                pi += 1;
            } else if let Some(sp) = star_pi {
                star_ti += 1;
                ti = star_ti;
                pi = sp + 1;
            } else {
                return false;
            }
        }
        while pi < p.len() && p[pi] == '%' {
            pi += 1;
        }
        pi == p.len()
    }

    fn eval_scalar_expr(expr: &Expr, schema: &Schema, row: &[ScalarValue]) -> ScalarValue {
        match expr {
            Expr::Column { name, .. } => row[schema.index_of(name).unwrap()].clone(),
            Expr::Literal(sv) => sv.clone(),
            Expr::ScalarFunction {
                func: ScalarFunc::VariantGetFieldStr,
                args,
                ..
            } => {
                let target = eval_scalar_expr(&args[0], schema, row);
                let field_sv = eval_scalar_expr(&args[1], schema, row);
                let (ScalarValue::Variant(v), ScalarValue::Utf8(key)) = (target, field_sv) else {
                    return ScalarValue::Null(DataType::Utf8);
                };
                match v.as_ref() {
                    VariantRef::Object(obj) => match obj.get(&key) {
                        Some(VariantRef::String(s)) => ScalarValue::Utf8(s.to_owned()),
                        _ => ScalarValue::Null(DataType::Utf8),
                    },
                    _ => ScalarValue::Null(DataType::Utf8),
                }
            }
            other => panic!("unsupported scalar expr in oracle: {other:?}"),
        }
    }

    /// Evaluates a predicate under SQL 3-valued logic (`Some(true)`, `Some(false)`, `None` =
    /// UNKNOWN).
    fn eval_pred_3vl(expr: &Expr, schema: &Schema, row: &[ScalarValue]) -> Option<bool> {
        match expr {
            Expr::Literal(ScalarValue::Boolean(b)) => Some(*b),
            Expr::Literal(ScalarValue::Null(_)) => None,
            Expr::IsNull(inner) => Some(eval_scalar_expr(inner, schema, row).is_null()),
            Expr::IsNotNull(inner) => Some(!eval_scalar_expr(inner, schema, row).is_null()),
            Expr::UnaryExpr {
                op: UnaryOp::Not,
                expr: inner,
                ..
            } => eval_pred_3vl(inner, schema, row).map(|b| !b),
            Expr::ScalarFunction {
                func:
                    func @ (ScalarFunc::Like
                    | ScalarFunc::StartsWith
                    | ScalarFunc::EndsWith
                    | ScalarFunc::Contains),
                args,
                ..
            } => {
                let lv = eval_scalar_expr(&args[0], schema, row);
                let rv = eval_scalar_expr(&args[1], schema, row);
                match (lv, rv) {
                    (ScalarValue::Utf8(s), ScalarValue::Utf8(pat)) => Some(match func {
                        ScalarFunc::Like => sql_like(&s, &pat),
                        ScalarFunc::StartsWith => s.starts_with(pat.as_str()),
                        ScalarFunc::EndsWith => s.ends_with(pat.as_str()),
                        ScalarFunc::Contains => s.contains(pat.as_str()),
                        _ => unreachable!(),
                    }),
                    _ => None,
                }
            }
            Expr::BinaryExpr {
                left, op, right, ..
            } => match op {
                BinaryOp::And => match (
                    eval_pred_3vl(left, schema, row),
                    eval_pred_3vl(right, schema, row),
                ) {
                    (Some(false), _) | (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                },
                BinaryOp::Or => match (
                    eval_pred_3vl(left, schema, row),
                    eval_pred_3vl(right, schema, row),
                ) {
                    (Some(true), _) | (_, Some(true)) => Some(true),
                    (Some(false), Some(false)) => Some(false),
                    _ => None,
                },
                BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Lt
                | BinaryOp::LtEq
                | BinaryOp::Gt
                | BinaryOp::GtEq => {
                    let lv = eval_scalar_expr(left, schema, row);
                    let rv = eval_scalar_expr(right, schema, row);
                    let ord = lv.sql_partial_cmp(&rv)?;
                    Some(match op {
                        BinaryOp::Eq => ord.is_eq(),
                        BinaryOp::NotEq => ord.is_ne(),
                        BinaryOp::Lt => ord.is_lt(),
                        BinaryOp::LtEq => ord.is_le(),
                        BinaryOp::Gt => ord.is_gt(),
                        BinaryOp::GtEq => ord.is_ge(),
                        _ => unreachable!(),
                    })
                }
                other => panic!("unsupported binary op in oracle: {other:?}"),
            },
            Expr::Between {
                expr: inner,
                negated,
                low,
                high,
            } => {
                let v = eval_scalar_expr(inner, schema, row);
                let lo = eval_scalar_expr(low, schema, row);
                let hi = eval_scalar_expr(high, schema, row);
                let ge = v.sql_partial_cmp(&lo).map(|o| o.is_ge());
                let le = v.sql_partial_cmp(&hi).map(|o| o.is_le());
                let inside = match (ge, le) {
                    (Some(false), _) | (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                };
                if *negated { inside.map(|b| !b) } else { inside }
            }
            Expr::InList {
                expr: inner,
                list,
                negated,
            } => {
                let v = eval_scalar_expr(inner, schema, row);
                if list.is_empty() {
                    return Some(*negated);
                }
                if v.is_null() {
                    return None;
                }
                let mut saw_null = false;
                for item in list {
                    let iv = eval_scalar_expr(item, schema, row);
                    if iv.is_null() {
                        saw_null = true;
                        continue;
                    }
                    if v.sql_partial_cmp(&iv).is_some_and(|o| o.is_eq()) {
                        return Some(!*negated);
                    }
                }
                if saw_null { None } else { Some(*negated) }
            }
            other => panic!("unsupported predicate in oracle: {other:?}"),
        }
    }

    fn collect_batches_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
        let mut out = Vec::new();
        for b in batches {
            for r in b.active_indices() {
                out.push(b.get_row(r));
            }
        }
        out
    }

    fn split_all(source: &dyn TableSource, morsels: Vec<IoMorsel>, grain: usize) -> Vec<IoMorsel> {
        let mut out = Vec::new();
        let mut queue = std::collections::VecDeque::from(morsels);
        while let Some(m) = queue.pop_front() {
            if out.len() + queue.len() < 128
                && let Some((head, tail)) = source.split_scan_tail(&m, grain).unwrap()
            {
                queue.push_front(tail);
                queue.push_front(head);
                continue;
            }
            out.push(m);
        }
        out
    }

    fn read_morsels_rows(
        source: &dyn TableSource,
        morsels: &[IoMorsel],
        batch_size: usize,
    ) -> exn::Result<Vec<Vec<ScalarValue>>, IoError> {
        let mut out = Vec::new();
        for m in morsels {
            let batches = source.read_morsel(m, batch_size)?;
            out.extend(collect_batches_rows(&batches));
        }
        Ok(out)
    }

    fn pick_sample_literal(
        rng: &mut Rng,
        kind: ColKind,
        col_idx: usize,
        rows: &[Vec<ScalarValue>],
    ) -> ScalarValue {
        if !rows.is_empty() && rng.chance(3, 4) {
            for _ in 0..8 {
                let row = &rows[rng.range(rows.len())];
                if !row[col_idx].is_null() {
                    return row[col_idx].clone();
                }
            }
        }
        let row = rng.range(256);
        let regime = rng.range(6);
        gen_non_null_scalar(rng, kind, row, regime)
    }

    fn pick_predicate_literal(
        rng: &mut Rng,
        kind: ColKind,
        col_idx: usize,
        rows: &[Vec<ScalarValue>],
    ) -> ScalarValue {
        // 20% of the time emit a cross-type literal supported by exact pushdown
        // (Int64 against Int32, Int64/Float32 against Float64, widened-precision Decimal,
        // or special float NaN / -0.0 / Inf) to stress pruning, tautology, and Bloom hashing.
        if rng.chance(1, 5) {
            match kind {
                ColKind::Int32 => {
                    return ScalarValue::Int64(*rng.choose(&[
                        i64::MIN,
                        i64::from(i32::MIN) - 1,
                        i64::from(i32::MIN),
                        -1,
                        0,
                        1,
                        i64::from(i32::MAX),
                        i64::from(i32::MAX) + 1,
                        i64::MAX,
                    ]));
                }
                ColKind::Int64 => {
                    return ScalarValue::Int32(*rng.choose(&[i32::MIN, -1, 0, 1, 42, i32::MAX]));
                }
                ColKind::Float64 => {
                    return match rng.range(3) {
                        0 => ScalarValue::Float32(*rng.choose(&[
                            f32::NAN,
                            -0.0,
                            0.0,
                            f32::INFINITY,
                            f32::NEG_INFINITY,
                            1.25,
                        ])),
                        1 => ScalarValue::Int64(*rng.choose(&[
                            i64::MIN,
                            -1,
                            0,
                            1,
                            9_007_199_254_740_992,
                            9_007_199_254_740_993,
                            i64::MAX,
                        ])),
                        _ => ScalarValue::Float64(*rng.choose(&[
                            f64::NAN,
                            -0.0,
                            0.0,
                            f64::INFINITY,
                            f64::NEG_INFINITY,
                        ])),
                    };
                }
                ColKind::Float32 => {
                    return ScalarValue::Float32(*rng.choose(&[
                        f32::NAN,
                        -0.0,
                        0.0,
                        f32::INFINITY,
                        f32::NEG_INFINITY,
                    ]));
                }
                ColKind::Decimal9 => {
                    return ScalarValue::Decimal128(
                        *rng.choose(&[
                            -10_000_000_000,
                            -999_999_999,
                            -1,
                            0,
                            1,
                            999_999_999,
                            10_000_000_000,
                        ]),
                        18,
                        2,
                    );
                }
                ColKind::Decimal18 => {
                    return ScalarValue::Decimal128(
                        *rng.choose(&[
                            i128::from(i64::MIN) * 10,
                            -1,
                            0,
                            1,
                            i128::from(i64::MAX) * 10,
                        ]),
                        38,
                        3,
                    );
                }
                _ => {}
            }
        }
        pick_sample_literal(rng, kind, col_idx, rows)
    }

    fn gen_exact_predicate(
        rng: &mut Rng,
        schema: &Schema,
        kinds: &[ColKind],
        rows: &[Vec<ScalarValue>],
    ) -> Expr {
        let eligible: Vec<usize> = (0..schema.len())
            .filter(|&c| !matches!(kinds[c], ColKind::Variant))
            .collect();
        let c = *rng.choose(&eligible);
        let name = &schema.field(c).name;
        let dt = &schema.field(c).data_type;
        let kind = kinds[c];

        match rng.range(11) {
            0 => Expr::IsNull(Box::new(col(name))),
            1 => Expr::IsNotNull(Box::new(col(name))),
            2..=5 => {
                let op = *rng.choose(&[
                    BinaryOp::Eq,
                    BinaryOp::NotEq,
                    BinaryOp::Lt,
                    BinaryOp::LtEq,
                    BinaryOp::Gt,
                    BinaryOp::GtEq,
                ]);
                let lit_val = if rng.chance(1, 20) {
                    ScalarValue::Null(dt.clone())
                } else {
                    pick_predicate_literal(rng, kind, c, rows)
                };
                Expr::BinaryExpr {
                    left: Box::new(col(name)),
                    op,
                    right: Box::new(lit(lit_val)),
                    data_type: DataType::Boolean,
                }
            }
            6 => {
                let mut a = pick_predicate_literal(rng, kind, c, rows);
                let mut b = pick_predicate_literal(rng, kind, c, rows);
                if rng.chance(4, 5) && a.sql_partial_cmp(&b).is_some_and(|o| o.is_gt()) {
                    std::mem::swap(&mut a, &mut b);
                }
                Expr::Between {
                    expr: Box::new(col(name)),
                    negated: false,
                    low: Box::new(lit(a)),
                    high: Box::new(lit(b)),
                }
            }
            7 => {
                let n = rng.range_inclusive(0, 6);
                let mut list = Vec::with_capacity(n);
                for _ in 0..n {
                    let v = if rng.chance(1, 10) {
                        ScalarValue::Null(dt.clone())
                    } else {
                        pick_predicate_literal(rng, kind, c, rows)
                    };
                    list.push(lit(v));
                }
                Expr::InList {
                    expr: Box::new(col(name)),
                    list,
                    negated: false,
                }
            }
            8 if *dt == DataType::Utf8 => {
                let pat = match rng.range(9) {
                    0 => "PROMO%".to_owned(),
                    1 => "%item=%".to_owned(),
                    2 => "a%b_c\\d".to_owned(),
                    3 => "鹅%".to_owned(),
                    4 => format!("{}%", "p".repeat(64)),
                    5 => "\x7f%".to_owned(),
                    6 => "pre\\%fix%".to_owned(),
                    7 => "_lpha".to_owned(),
                    _ => "%".to_owned(),
                };
                let like_expr = Expr::ScalarFunction {
                    func: ScalarFunc::Like,
                    args: vec![col(name), lit(ScalarValue::Utf8(pat))],
                    data_type: DataType::Boolean,
                };
                if rng.chance(2, 3) {
                    like_expr
                } else {
                    Expr::UnaryExpr {
                        op: UnaryOp::Not,
                        expr: Box::new(like_expr),
                        data_type: DataType::Boolean,
                    }
                }
            }
            9 if *dt == DataType::Utf8 => {
                let func = *rng.choose(&[
                    ScalarFunc::StartsWith,
                    ScalarFunc::EndsWith,
                    ScalarFunc::Contains,
                ]);
                let long_p = "p".repeat(65);
                let needle =
                    (*rng.choose(&["PROMO", "item=", "鹅", long_p.as_str(), "%", "_", "\\", ""]))
                        .to_owned();
                let expr = Expr::ScalarFunction {
                    func,
                    args: vec![col(name), lit(ScalarValue::Utf8(needle))],
                    data_type: DataType::Boolean,
                };
                if rng.chance(2, 3) {
                    expr
                } else {
                    Expr::UnaryExpr {
                        op: UnaryOp::Not,
                        expr: Box::new(expr),
                        data_type: DataType::Boolean,
                    }
                }
            }
            _ => {
                // Conjunction of two exact predicates.
                let l = Expr::BinaryExpr {
                    left: Box::new(col(name)),
                    op: BinaryOp::GtEq,
                    right: Box::new(lit(pick_predicate_literal(rng, kind, c, rows))),
                    data_type: DataType::Boolean,
                };
                let r = Expr::IsNotNull(Box::new(col(name)));
                Expr::BinaryExpr {
                    left: Box::new(l),
                    op: BinaryOp::And,
                    right: Box::new(r),
                    data_type: DataType::Boolean,
                }
            }
        }
    }

    fn gen_non_exact_predicate(
        rng: &mut Rng,
        schema: &Schema,
        kinds: &[ColKind],
        rows: &[Vec<ScalarValue>],
    ) -> Expr {
        let variant_cols: Vec<usize> = (0..schema.len())
            .filter(|&c| matches!(kinds[c], ColKind::Variant))
            .collect();
        match rng.range(5) {
            0 => {
                let a = gen_exact_predicate(rng, schema, kinds, rows);
                let b = gen_exact_predicate(rng, schema, kinds, rows);
                Expr::BinaryExpr {
                    left: Box::new(a),
                    op: BinaryOp::Or,
                    right: Box::new(b),
                    data_type: DataType::Boolean,
                }
            }
            1 => {
                let inner = gen_exact_predicate(rng, schema, kinds, rows);
                Expr::UnaryExpr {
                    op: UnaryOp::Not,
                    expr: Box::new(inner),
                    data_type: DataType::Boolean,
                }
            }
            2 => {
                let eligible: Vec<usize> = (0..schema.len())
                    .filter(|&c| !matches!(kinds[c], ColKind::Variant))
                    .collect();
                let c = *rng.choose(&eligible);
                let list = (0..rng.range_inclusive(1, 4))
                    .map(|_| lit(pick_sample_literal(rng, kinds[c], c, rows)))
                    .collect();
                Expr::InList {
                    expr: Box::new(col(&schema.field(c).name)),
                    list,
                    negated: true,
                }
            }
            3 if !variant_cols.is_empty() => {
                let c = *rng.choose(&variant_cols);
                let extract = Expr::ScalarFunction {
                    func: ScalarFunc::VariantGetFieldStr,
                    args: vec![
                        col(&schema.field(c).name),
                        lit(ScalarValue::Utf8("k_str".into())),
                    ],
                    data_type: DataType::Utf8,
                };
                if rng.chance(1, 2) {
                    Expr::BinaryExpr {
                        left: Box::new(extract),
                        op: BinaryOp::Eq,
                        right: Box::new(lit(ScalarValue::Utf8(
                            (*rng.choose(&["red", "green", "blue", "a", "b", "鹅"])).into(),
                        ))),
                        data_type: DataType::Boolean,
                    }
                } else {
                    Expr::IsNotNull(Box::new(extract))
                }
            }
            _ => {
                let eligible: Vec<usize> = (0..schema.len())
                    .filter(|&c| !matches!(kinds[c], ColKind::Variant))
                    .collect();
                let c = *rng.choose(&eligible);
                let mut a = pick_sample_literal(rng, kinds[c], c, rows);
                let mut b = pick_sample_literal(rng, kinds[c], c, rows);
                if a.sql_partial_cmp(&b).is_some_and(|o| o.is_gt()) {
                    std::mem::swap(&mut a, &mut b);
                }
                Expr::Between {
                    expr: Box::new(col(&schema.field(c).name)),
                    negated: true,
                    low: Box::new(lit(a)),
                    high: Box::new(lit(b)),
                }
            }
        }
    }

    struct GeneratedRf {
        rf: RuntimeFilter,
        /// Exact ground-truth key membership (`Some(keys)`) when built from a key list,
        /// or `None` when the filter is purely exact/range-based (`Empty`, `RangeOnly`, `Range`).
        exact_keys: Option<Vec<ScalarValue>>,
    }

    impl GeneratedRf {
        fn is_strictly_exact(&self) -> bool {
            if self.rf.is_advisory() {
                return false;
            }
            self.rf.is_exact()
                || matches!(
                    self.rf.kind,
                    goose_vector::RuntimeFilterKind::Int {
                        membership: goose_vector::IntMembership::RangeOnly,
                        ..
                    } | goose_vector::RuntimeFilterKind::Range { .. }
                )
        }
    }

    fn gen_runtime_filter(
        rng: &mut Rng,
        schema: &Schema,
        kinds: &[ColKind],
        rows: &[Vec<ScalarValue>],
        require_exact: bool,
    ) -> Option<GeneratedRf> {
        let candidates: Vec<usize> = (0..schema.len())
            .filter(|&c| {
                matches!(
                    kinds[c],
                    ColKind::Int8
                        | ColKind::Int16
                        | ColKind::Int32
                        | ColKind::Int64
                        | ColKind::UInt8
                        | ColKind::UInt16
                        | ColKind::UInt32
                        | ColKind::UInt64
                        | ColKind::Date32
                        | ColKind::TimestampMicros
                        | ColKind::Decimal9
                        | ColKind::Decimal18
                        | ColKind::Utf8
                        | ColKind::Binary
                )
            })
            .collect();
        if candidates.is_empty() {
            return None;
        }
        let c = *rng.choose(&candidates);
        let name = schema.field(c).name.clone();
        let dt = &schema.field(c).data_type;
        if rng.chance(1, 10) {
            return Some(GeneratedRf {
                rf: RuntimeFilter::empty_for_type(name, dt),
                exact_keys: None,
            });
        }

        let sample_count = rng.range_inclusive(1, 12);
        let mut scalars = Vec::with_capacity(sample_count);
        for _ in 0..sample_count {
            scalars.push(pick_sample_literal(rng, kinds[c], c, rows));
        }

        let (mut rf, exact_keys) = match kinds[c] {
            ColKind::Int32 => {
                let keys: Vec<i32> = scalars
                    .iter()
                    .filter_map(|s| match s {
                        ScalarValue::Int32(v) => Some(*v),
                        _ => None,
                    })
                    .collect();
                if keys.is_empty() {
                    (RuntimeFilter::empty(name), None)
                } else if require_exact || rng.chance(1, 3) {
                    let lo = *keys.iter().min().unwrap();
                    let hi = *keys.iter().max().unwrap();
                    (RuntimeFilter::from_i32_range(name, lo, hi, 0.25), None)
                } else {
                    (RuntimeFilter::from_i32_keys(name, &keys), Some(scalars))
                }
            }
            ColKind::Int64 => {
                let keys: Vec<i64> = scalars
                    .iter()
                    .filter_map(|s| match s {
                        ScalarValue::Int64(v) => Some(*v),
                        _ => None,
                    })
                    .collect();
                if keys.is_empty() {
                    (RuntimeFilter::empty(name), None)
                } else if require_exact || rng.chance(1, 3) {
                    let lo = *keys.iter().min().unwrap();
                    let hi = *keys.iter().max().unwrap();
                    (RuntimeFilter::from_i64_range(name, lo, hi, 0.25), None)
                } else {
                    (RuntimeFilter::from_i64_keys(name, &keys), Some(scalars))
                }
            }
            ColKind::Date32 => {
                let keys: Vec<i32> = scalars
                    .iter()
                    .filter_map(|s| match s {
                        ScalarValue::Date32(v) => Some(*v),
                        _ => None,
                    })
                    .collect();
                if keys.is_empty() {
                    (RuntimeFilter::empty_for_type(name, dt), None)
                } else if require_exact {
                    let lo = *keys.iter().min().unwrap();
                    let hi = *keys.iter().max().unwrap();
                    (
                        RuntimeFilter::from_i32_range(name, lo, hi, 0.25)
                            .with_logical_type(DataType::Date32),
                        None,
                    )
                } else {
                    (RuntimeFilter::from_date32_keys(name, &keys), Some(scalars))
                }
            }
            ColKind::Utf8 => {
                if require_exact {
                    return Some(GeneratedRf {
                        rf: RuntimeFilter::empty_for_type(name, dt),
                        exact_keys: None,
                    });
                }
                let keys: Vec<&str> = scalars
                    .iter()
                    .filter_map(|s| match s {
                        ScalarValue::Utf8(v) => Some(v.as_str()),
                        _ => None,
                    })
                    .collect();
                if keys.is_empty() {
                    (RuntimeFilter::empty(name), None)
                } else {
                    (
                        RuntimeFilter::from_str_keys(name, keys.into_iter()),
                        Some(scalars),
                    )
                }
            }
            _ => {
                let flat = Vector::from_scalars(dt, &scalars).ok()?.to_flat();
                let built = RuntimeFilter::from_key_vectors(&name, dt, &[flat])?;
                let is_range_or_exact = built.is_exact()
                    || matches!(
                        built.kind,
                        goose_vector::RuntimeFilterKind::Range { .. }
                            | goose_vector::RuntimeFilterKind::Int {
                                membership: goose_vector::IntMembership::RangeOnly,
                                ..
                            }
                    );
                if require_exact && !is_range_or_exact {
                    return Some(GeneratedRf {
                        rf: RuntimeFilter::empty_for_type(name, dt),
                        exact_keys: None,
                    });
                }
                (
                    built,
                    if is_range_or_exact {
                        None
                    } else {
                        Some(scalars)
                    },
                )
            }
        };
        if !require_exact && rng.chance(1, 3) {
            rf = rf.advisory();
        }
        Some(GeneratedRf { rf, exact_keys })
    }

    fn gen_delete_positions(rng: &mut Rng, num_rows: usize) -> Option<Arc<RoaringTreemap>> {
        if num_rows == 0 || rng.chance(3, 5) {
            return None;
        }
        let mut deleted = RoaringTreemap::new();
        match rng.range(6) {
            0 => {} // Empty DV
            1 => {
                // Delete all rows
                for r in 0..num_rows {
                    deleted.insert(r as u64);
                }
            }
            2 => {
                // Delete contiguous prefix + suffix (kills full pages/stripes)
                let cut = rng.range_inclusive(1, num_rows);
                for r in 0..cut {
                    deleted.insert(r as u64);
                }
            }
            3 => {
                // Delete middle range
                let a = rng.range(num_rows);
                let b = rng.range_inclusive(a, num_rows);
                for r in a..b {
                    deleted.insert(r as u64);
                }
            }
            _ => {
                // Random sparse/dense deletes
                let pct = *rng.choose(&[5usize, 25, 50, 90]);
                for r in 0..num_rows {
                    if rng.range(100) < pct {
                        deleted.insert(r as u64);
                    }
                }
            }
        }
        Some(Arc::new(deleted))
    }

    fn eval_rf_masks(
        gen_rf: &GeneratedRf,
        schema: &Schema,
        rows: &[Vec<ScalarValue>],
    ) -> (Vec<bool>, Vec<bool>) {
        if rows.is_empty() {
            return (Vec::new(), Vec::new());
        }
        let col_idx = schema.index_of(&gen_rf.rf.column_name).unwrap();
        let dt = &schema.field(col_idx).data_type;
        let col_vals: Vec<ScalarValue> = rows.iter().map(|r| r[col_idx].clone()).collect();
        let vec = Vector::from_scalars(dt, &col_vals).unwrap();
        let sel = gen_rf.rf.eval_on_vector(&vec, None);
        let may_match: Vec<bool> = (0..rows.len()).map(|i| sel.is_selected(i)).collect();
        let must_match: Vec<bool> = if let Some(keys) = &gen_rf.exact_keys {
            rows.iter()
                .map(|row| {
                    let v = &row[col_idx];
                    !v.is_null()
                        && keys.iter().any(|k| {
                            !k.is_null() && v.sql_partial_cmp(k).is_some_and(|o| o.is_eq())
                        })
                })
                .collect()
        } else {
            may_match.clone()
        };
        (must_match, may_match)
    }

    fn verify_metadata_invariants(seed: u64, source: &dyn TableSource, generated: &GeneratedFile) {
        let hint = replay_hint(seed);
        assert_eq!(
            source.estimated_row_count(),
            Some(goose_ir::stats::Estimate::Exact {
                value: generated.rows.len() as u64,
                source: goose_ir::stats::Provenance::NativeCatalog,
            }),
            "seed={seed}: exact row count mismatch\n{hint}"
        );
        for (c, field) in generated.schema.fields.iter().enumerate() {
            let expected_nulls = generated.rows.iter().filter(|r| r[c].is_null()).count() as u64;
            if let Some(stats) = source.column_stats(&field.name) {
                assert_eq!(
                    stats.null_count,
                    Some(expected_nulls),
                    "seed={seed} col={} null_count mismatch\n{hint}",
                    field.name
                );
                if matches!(
                    field.data_type,
                    DataType::Float32 | DataType::Float64 | DataType::Variant
                ) {
                    continue;
                }
                if let Some(min_v) = &stats.min_value {
                    for (r_idx, row) in generated.rows.iter().enumerate() {
                        if !row[c].is_null() {
                            assert!(
                                !row[c].sql_partial_cmp(min_v).is_some_and(|o| o.is_lt()),
                                "seed={seed} col={} row={r_idx} val={:?} < stats.min={:?}\n{hint}",
                                field.name,
                                row[c],
                                min_v
                            );
                        }
                    }
                }
                if let Some(max_v) = &stats.max_value {
                    for (r_idx, row) in generated.rows.iter().enumerate() {
                        if !row[c].is_null() {
                            assert!(
                                !row[c].sql_partial_cmp(max_v).is_some_and(|o| o.is_gt()),
                                "seed={seed} col={} row={r_idx} val={:?} > stats.max={:?}\n{hint}",
                                field.name,
                                row[c],
                                max_v
                            );
                        }
                    }
                }
            }
        }
    }

    fn verify_unfiltered_scans(
        seed: u64,
        local_source: &dyn TableSource,
        mem_source: &dyn TableSource,
        generated: &GeneratedFile,
        rng: &mut Rng,
    ) {
        let hint = replay_hint(seed);
        let bs = *rng.choose(&[1usize, 7, 19, 63, 257]);

        // Local full scan
        let (local_morsels, _) = local_source
            .plan_morsels(ScanPlanRequest::new(None, &[], 4_096))
            .unwrap();
        let local_rows = read_morsels_rows(local_source, &local_morsels, bs).unwrap();
        assert_eq!(
            local_rows.len(),
            generated.rows.len(),
            "seed={seed} local full scan row count mismatch\n{hint}"
        );
        for (i, (got, exp)) in local_rows.iter().zip(&generated.rows).enumerate() {
            assert!(
                row_eq(got, exp),
                "seed={seed} local full scan mismatch at row {i}:\n  got={got:?}\n  exp={exp:?}\n{hint}"
            );
        }

        // MemoryStore full scan
        let (mem_morsels, _) = mem_source
            .plan_morsels(ScanPlanRequest::new(None, &[], 4_096))
            .unwrap();
        let mem_rows = read_morsels_rows(mem_source, &mem_morsels, bs).unwrap();
        assert_eq!(
            mem_rows.len(),
            generated.rows.len(),
            "seed={seed} memory full scan row count mismatch\n{hint}"
        );
        for (i, (got, exp)) in mem_rows.iter().zip(&generated.rows).enumerate() {
            assert!(
                row_eq(got, exp),
                "seed={seed} memory full scan mismatch at row {i}:\n  got={got:?}\n  exp={exp:?}\n{hint}"
            );
        }

        // Work-stealing `split_scan_tail` on local morsels
        let grain = *rng.choose(&[1usize, 2]);
        let split_morsels = split_all(local_source, local_morsels, grain);
        let split_rows = read_morsels_rows(local_source, &split_morsels, bs).unwrap();
        assert_eq!(
            split_rows.len(),
            generated.rows.len(),
            "seed={seed} split_scan_tail row count mismatch\n{hint}"
        );
        for (i, (got, exp)) in split_rows.iter().zip(&generated.rows).enumerate() {
            assert!(
                row_eq(got, exp),
                "seed={seed} split_scan_tail mismatch at row {i}:\n  got={got:?}\n  exp={exp:?}\n{hint}"
            );
        }

        // Streaming scan + early stop
        let (stream_morsels, _) = mem_source
            .plan_morsels(ScanPlanRequest::new(None, &[], 4_096))
            .unwrap();
        let mut streamed = Vec::new();
        for m in &stream_morsels {
            mem_source
                .read_morsel_streaming(m, 23, 4 * 1024 * 1024, &mut |b| {
                    streamed.extend(collect_batches_rows(&[b]));
                    Ok(true)
                })
                .unwrap();
        }
        assert_eq!(
            streamed.len(),
            generated.rows.len(),
            "seed={seed} streaming scan row count mismatch\n{hint}"
        );
        for (i, (got, exp)) in streamed.iter().zip(&generated.rows).enumerate() {
            assert!(
                row_eq(got, exp),
                "seed={seed} streaming scan mismatch at row {i}\n{hint}"
            );
        }
        if !generated.rows.is_empty() {
            let mut prefix = Vec::new();
            'outer: for m in &stream_morsels {
                let mut stopped = false;
                mem_source
                    .read_morsel_streaming(m, 5, 4 * 1024 * 1024, &mut |b| {
                        prefix.extend(collect_batches_rows(&[b]));
                        if prefix.len() >= 3 {
                            stopped = true;
                            Ok(false)
                        } else {
                            Ok(true)
                        }
                    })
                    .unwrap();
                if stopped {
                    break 'outer;
                }
            }
            assert!(prefix.len() <= generated.rows.len());
            for (i, got) in prefix.iter().enumerate() {
                assert!(
                    row_eq(got, &generated.rows[i]),
                    "seed={seed} streaming early-stop prefix mismatch at row {i}\n{hint}"
                );
            }
        }

        // Distributed `plan_worker_files` stripe partitioning across 3 workers
        if !generated.rows.is_empty() {
            let mut combined_worker_rows = Vec::new();
            for worker in 0..3usize {
                let mut assign = |stripes: &[(&str, u64)]| -> Option<Vec<bool>> {
                    Some((0..stripes.len()).map(|i| i % 3 == worker).collect())
                };
                if let Some((w_morsels, _)) = local_source
                    .plan_worker_files(ScanPlanRequest::new(None, &[], 4_096), 0, &mut assign)
                    .unwrap()
                {
                    combined_worker_rows
                        .extend(read_morsels_rows(local_source, &w_morsels, 41).unwrap());
                }
            }
            assert_eq!(
                combined_worker_rows.len(),
                generated.rows.len(),
                "seed={seed} plan_worker_files row count mismatch\n{hint}"
            );
            // Sort by row_id (col 0) to compare worker union against ground truth.
            let mut got_by_id: Vec<(i64, Vec<ScalarValue>)> = combined_worker_rows
                .into_iter()
                .map(|r| match r[0] {
                    ScalarValue::Int64(id) => (id, r),
                    _ => unreachable!(),
                })
                .collect();
            got_by_id.sort_by_key(|(id, _)| *id);
            let mut exp_by_id: Vec<(i64, &Vec<ScalarValue>)> = generated
                .rows
                .iter()
                .map(|r| match r[0] {
                    ScalarValue::Int64(id) => (id, r),
                    _ => unreachable!(),
                })
                .collect();
            exp_by_id.sort_by_key(|(id, _)| *id);
            for ((gid, g), (eid, e)) in got_by_id.iter().zip(&exp_by_id) {
                assert_eq!(
                    gid, eid,
                    "seed={seed} plan_worker_files row_id mismatch\n{hint}"
                );
                assert!(
                    row_eq(g, e),
                    "seed={seed} plan_worker_files row value mismatch for row_id={gid}\n{hint}"
                );
            }
        }

        // Stage scan round-trip
        if let Some(payload) = local_source.encode_stage_source(&[]).unwrap() {
            let remote =
                decode_stage_source("fuzz", &generated.schema, &payload, Vec::new()).unwrap();
            let (stage_morsels, _) = remote
                .plan_morsels(ScanPlanRequest::new(None, &[], 4_096))
                .unwrap();
            let stage_rows = read_morsels_rows(remote.as_ref(), &stage_morsels, 53).unwrap();
            assert_eq!(
                stage_rows.len(),
                generated.rows.len(),
                "seed={seed} stage_source row count mismatch\n{hint}"
            );
            for (i, (got, exp)) in stage_rows.iter().zip(&generated.rows).enumerate() {
                assert!(
                    row_eq(got, exp),
                    "seed={seed} stage_source mismatch at row {i}\n{hint}"
                );
            }
        }
    }

    fn verify_filtered_queries(
        seed: u64,
        local_source: &dyn TableSource,
        mem_source: &dyn TableSource,
        generated: &GeneratedFile,
        rng: &mut Rng,
        checks_counter: &mut usize,
    ) {
        let hint = replay_hint(seed);
        let num_queries = 6;
        for q_idx in 0..num_queries {
            *checks_counter += 1;
            let include_non_exact = q_idx % 3 == 2;
            let num_filters = rng.range_inclusive(1, 3);
            let mut filters = Vec::with_capacity(num_filters);
            for f_i in 0..num_filters {
                if include_non_exact && f_i == 0 {
                    filters.push(gen_non_exact_predicate(
                        rng,
                        &generated.schema,
                        &generated.kinds,
                        &generated.rows,
                    ));
                } else {
                    filters.push(gen_exact_predicate(
                        rng,
                        &generated.schema,
                        &generated.kinds,
                        &generated.rows,
                    ));
                }
            }
            let mut gen_rfs = Vec::new();
            if rng.chance(2, 3) {
                let rf_count = rng.range_inclusive(1, 2);
                for _ in 0..rf_count {
                    if let Some(rf) = gen_runtime_filter(
                        rng,
                        &generated.schema,
                        &generated.kinds,
                        &generated.rows,
                        false,
                    ) {
                        gen_rfs.push(rf);
                    }
                }
            }
            let rfs: Vec<RuntimeFilter> = gen_rfs.iter().map(|g| g.rf.clone()).collect();
            let deleted = gen_delete_positions(rng, generated.rows.len());

            // `strict_exact`: every SQL filter is exact AND every RF is exact/range non-advisory.
            let all_sql_exact = filters
                .iter()
                .all(|f| local_source.supports_exact_filter(f));
            let all_rf_exact = gen_rfs.iter().all(GeneratedRf::is_strictly_exact);
            let strict_exact = all_sql_exact && all_rf_exact;

            // Projection shapes: full, reversed, subset (often unprojected filter cols!), or empty.
            let proj_mode = rng.range(5);
            let proj_vec: Option<Vec<usize>> = match proj_mode {
                0 => None,
                1 => Some((0..generated.schema.len()).rev().collect()),
                2 => Some(Vec::new()), // empty projection (row count only)
                _ => {
                    // Pick 1..=3 columns; when non-exact filters exist, include col 0 (row_id)
                    // so we can verify exact residual-filtered identity without losing row mapping.
                    let mut p = Vec::new();
                    if !strict_exact {
                        p.push(0);
                    }
                    let extra = rng.range_inclusive(1, generated.schema.len().min(3));
                    for _ in 0..extra {
                        let c = rng.range(generated.schema.len());
                        if !p.contains(&c) {
                            p.push(c);
                        }
                    }
                    Some(p)
                }
            };
            let effective_proj: Vec<usize> = proj_vec
                .clone()
                .unwrap_or_else(|| (0..generated.schema.len()).collect());

            // Compute exact ground-truth masks (must-match lower bound vs may-match upper bound).
            let rf_evals: Vec<(Vec<bool>, Vec<bool>)> = gen_rfs
                .iter()
                .map(|g| eval_rf_masks(g, &generated.schema, &generated.rows))
                .collect();

            // Ground-truth surviving rows matching ALL predicates + ALL true RF keys + NOT deleted.
            let mut must_match_rows = Vec::new();
            // Upper-bound surviving rows matching all EXACT SQL filters + non-advisory RF may-match
            // + NOT deleted.
            let mut exact_only_rows = Vec::new();

            for (r_idx, row) in generated.rows.iter().enumerate() {
                if deleted.as_ref().is_some_and(|dv| dv.contains(r_idx as u64)) {
                    continue;
                }
                let exact_sql_ok = filters
                    .iter()
                    .filter(|f| local_source.supports_exact_filter(f))
                    .all(|f| eval_pred_3vl(f, &generated.schema, row) == Some(true));
                let non_adv_rf_ok = gen_rfs
                    .iter()
                    .enumerate()
                    .filter(|(_, g)| !g.rf.is_advisory())
                    .all(|(i, _)| rf_evals[i].1[r_idx]);
                if exact_sql_ok && non_adv_rf_ok {
                    exact_only_rows.push(r_idx);
                }

                let all_sql_ok = filters
                    .iter()
                    .all(|f| eval_pred_3vl(f, &generated.schema, row) == Some(true));
                let all_rf_must_ok = rf_evals.iter().all(|(must, _)| must[r_idx]);
                if all_sql_ok && all_rf_must_ok {
                    must_match_rows.push(r_idx);
                }
            }

            let narrow_slots: Vec<usize> = effective_proj
                .iter()
                .enumerate()
                .filter_map(|(slot, &orig)| {
                    matches!(generated.schema.field(orig).data_type, DataType::Decimal(p, _) if p <= 18)
                        .then_some(slot)
                })
                .collect();
            let use_narrow = !narrow_slots.is_empty() && rng.chance(1, 2);
            let do_split = rng.chance(1, 2);
            let bs = *rng.choose(&[1usize, 11, 64, 512]);

            let project_expected = |r_idx: usize| -> Vec<ScalarValue> {
                effective_proj
                    .iter()
                    .enumerate()
                    .map(|(slot, &c)| {
                        let sv = &generated.rows[r_idx][c];
                        if use_narrow && narrow_slots.contains(&slot) {
                            match sv {
                                ScalarValue::Decimal128(v, _, _) => ScalarValue::Int64(*v as i64),
                                ScalarValue::Null(_) => ScalarValue::Null(DataType::Int64),
                                other => other.clone(),
                            }
                        } else {
                            sv.clone()
                        }
                    })
                    .collect()
            };

            for (reader_name, source) in [("local", local_source), ("memory", mem_source)] {
                let mut req = ScanPlanRequest::new(proj_vec.as_deref(), &filters, 2_048);
                req.runtime_filters = &rfs;
                req.drivers = Some(*rng.choose(&[1usize, 2, 4]));
                let (mut morsels, _) = source.plan_morsels(req).unwrap_or_else(|e| {
                    panic!(
                        "seed={seed} q={q_idx} ({reader_name}) plan_morsels failed: {e:?}\n{hint}"
                    )
                });
                if let Some(dv) = &deleted {
                    morsels = morsels
                        .into_iter()
                        .map(|m| with_goose_delete_positions(&m, Arc::clone(dv)).unwrap_or(m))
                        .collect();
                }
                if use_narrow {
                    morsels = morsels
                        .into_iter()
                        .map(|m| m.with_narrow_decimal_outputs(&narrow_slots).unwrap_or(m))
                        .collect();
                }
                if do_split && reader_name == "local" {
                    morsels = split_all(source, morsels, 1);
                }
                let got_rows = read_morsels_rows(source, &morsels, bs).unwrap_or_else(|e| {
                    panic!(
                        "seed={seed} q={q_idx} ({reader_name}) read_morsel failed: {e:?}\n{hint}"
                    )
                });

                if strict_exact {
                    let expected: Vec<Vec<ScalarValue>> = must_match_rows
                        .iter()
                        .map(|&r| project_expected(r))
                        .collect();
                    assert_eq!(
                        got_rows.len(),
                        expected.len(),
                        "seed={seed} q={q_idx} ({reader_name}) exact filter row count mismatch \
                         (got {}, exp {})\nfilters={filters:?}\nrfs={rfs:?}\nproj={proj_vec:?}\n\
                         use_narrow={use_narrow} deleted={} sort={:?}\n{hint}",
                        got_rows.len(),
                        expected.len(),
                        deleted.as_ref().map_or(0, |d| d.len()),
                        generated.sort_keys,
                    );
                    for (i, (g, e)) in got_rows.iter().zip(&expected).enumerate() {
                        assert!(
                            row_eq(g, e),
                            "seed={seed} q={q_idx} ({reader_name}) exact filter row {i} mismatch:\n\
                             got={g:?}\nexp={e:?}\nfilters={filters:?}\nrfs={rfs:?}\n\
                             use_narrow={use_narrow}\n{hint}"
                        );
                    }
                } else {
                    // Non-exact or advisory-RF scan: MUST NEVER drop any ground-truth matching row,
                    // AND every emitted row MUST satisfy all exact SQL predicates, non-advisory
                    // RFs, and Deletion Vectors.
                    assert!(
                        got_rows.len() >= must_match_rows.len(),
                        "seed={seed} q={q_idx} ({reader_name}) FALSE NEGATIVE: got {} rows < {} \
                         must-match rows\nfilters={filters:?}\nrfs={rfs:?}\n{hint}",
                        got_rows.len(),
                        must_match_rows.len(),
                    );
                    assert!(
                        got_rows.len() <= exact_only_rows.len(),
                        "seed={seed} q={q_idx} ({reader_name}) emitted {} rows > {} exact-eligible \
                         rows\nfilters={filters:?}\nrfs={rfs:?}\n{hint}",
                        got_rows.len(),
                        exact_only_rows.len(),
                    );
                    // When col 0 (`row_id`) is projected, verify exact subset & zero false
                    // negatives.
                    if let Some(id_slot) = effective_proj.iter().position(|&c| c == 0) {
                        let got_ids: Vec<i64> = got_rows
                            .iter()
                            .map(|r| match &r[id_slot] {
                                ScalarValue::Int64(v) => *v,
                                other => panic!("expected Int64 row_id, got {other:?}"),
                            })
                            .collect();
                        let got_set: std::collections::HashSet<i64> =
                            got_ids.iter().copied().collect();
                        assert_eq!(
                            got_set.len(),
                            got_ids.len(),
                            "seed={seed} q={q_idx} ({reader_name}) duplicate row_id in scan\n{hint}"
                        );
                        for &r_idx in &must_match_rows {
                            let ScalarValue::Int64(exp_id) = generated.rows[r_idx][0] else {
                                unreachable!()
                            };
                            assert!(
                                got_set.contains(&exp_id),
                                "seed={seed} q={q_idx} ({reader_name}) FALSE NEGATIVE: missing \
                                 matching row_id={exp_id}\nfilters={filters:?}\nrfs={rfs:?}\n{hint}"
                            );
                        }
                        let exact_id_set: std::collections::HashSet<i64> = exact_only_rows
                            .iter()
                            .map(|&r_idx| match generated.rows[r_idx][0] {
                                ScalarValue::Int64(v) => v,
                                _ => unreachable!(),
                            })
                            .collect();
                        for &gid in &got_ids {
                            assert!(
                                exact_id_set.contains(&gid),
                                "seed={seed} q={q_idx} ({reader_name}) leaked excluded row_id={gid}\n\
                                 filters={filters:?}\nrfs={rfs:?}\n{hint}"
                            );
                        }
                        // Residual filter on returned rows must match ground truth 100%!
                        let row_by_id: std::collections::HashMap<i64, usize> = generated
                            .rows
                            .iter()
                            .enumerate()
                            .map(|(idx, r)| match r[0] {
                                ScalarValue::Int64(v) => (v, idx),
                                _ => unreachable!(),
                            })
                            .collect();
                        let mut residual_kept = Vec::new();
                        for (g_row, &gid) in got_rows.iter().zip(&got_ids) {
                            let r_idx = row_by_id[&gid];
                            let sql_ok = filters.iter().all(|f| {
                                eval_pred_3vl(f, &generated.schema, &generated.rows[r_idx])
                                    == Some(true)
                            });
                            let rf_ok = rf_evals.iter().all(|(must, _)| must[r_idx]);
                            if sql_ok && rf_ok {
                                assert!(
                                    row_eq(g_row, &project_expected(r_idx)),
                                    "seed={seed} q={q_idx} ({reader_name}) projected value mismatch \
                                     for row_id={gid}\n{hint}"
                                );
                                residual_kept.push(r_idx);
                            }
                        }
                        assert_eq!(
                            residual_kept, must_match_rows,
                            "seed={seed} q={q_idx} ({reader_name}) residual-filtered row set mismatch\n{hint}"
                        );
                    }
                }
            }
        }
    }

    #[derive(Clone, Debug)]
    enum MergedAgg {
        Count(i64),
        SignedSum(Option<i128>),
        DecSum(Option<i128>, u8, i8),
        WideDecSum(i64, i128), // (non_null_count, combined i128 when fits)
        Min(Option<ScalarValue>),
        Max(Option<ScalarValue>),
    }

    fn extract_i128_truth(sv: &ScalarValue) -> Option<i128> {
        match sv {
            ScalarValue::Int8(v) => Some(i128::from(*v)),
            ScalarValue::Int16(v) => Some(i128::from(*v)),
            ScalarValue::Int32(v) | ScalarValue::Date32(v) => Some(i128::from(*v)),
            ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => Some(i128::from(*v)),
            ScalarValue::UInt8(v) => Some(i128::from(*v)),
            ScalarValue::UInt16(v) => Some(i128::from(*v)),
            ScalarValue::UInt32(v) => Some(i128::from(*v)),
            ScalarValue::UInt64(v) => Some(i128::from(*v)),
            ScalarValue::Decimal128(v, _, _) => Some(*v),
            _ => None,
        }
    }

    fn verify_pushed_aggregates(
        seed: u64,
        local_source: &dyn TableSource,
        mem_source: &dyn TableSource,
        generated: &GeneratedFile,
        rng: &mut Rng,
        agg_checks: &mut usize,
    ) {
        let hint = replay_hint(seed);
        let all_cols: Vec<usize> = (0..generated.schema.len()).collect();

        for q_idx in 0..3 {
            *agg_checks += 1;
            let mut filters: Vec<Expr> = if q_idx == 0 {
                Vec::new()
            } else {
                vec![gen_exact_predicate(
                    rng,
                    &generated.schema,
                    &generated.kinds,
                    &generated.rows,
                )]
            };
            // Pushed scan aggregates only apply when every scan filter is exact-pushable.
            filters.retain(|f| local_source.supports_exact_filter(f));
            let gen_rfs: Vec<GeneratedRf> = if q_idx == 2 {
                gen_runtime_filter(
                    rng,
                    &generated.schema,
                    &generated.kinds,
                    &generated.rows,
                    true,
                )
                .into_iter()
                .collect()
            } else {
                Vec::new()
            };
            let rfs: Vec<RuntimeFilter> = gen_rfs.iter().map(|g| g.rf.clone()).collect();
            let deleted = gen_delete_positions(rng, generated.rows.len());
            let rf_masks: Vec<Vec<bool>> = gen_rfs
                .iter()
                .map(|g| eval_rf_masks(g, &generated.schema, &generated.rows).0)
                .collect();

            let surviving: Vec<usize> = (0..generated.rows.len())
                .filter(|&r_idx| {
                    if deleted.as_ref().is_some_and(|dv| dv.contains(r_idx as u64)) {
                        return false;
                    }
                    filters.iter().all(|f| {
                        eval_pred_3vl(f, &generated.schema, &generated.rows[r_idx]) == Some(true)
                    }) && rf_masks.iter().all(|m| m[r_idx])
                })
                .collect();

            // Build a rich batch of ScanAggSpecs compatible with this schema.
            let mut specs = Vec::new();
            let mut partial_fields = Vec::new();

            // 1. CountStar
            specs.push(ScanAggSpec {
                op: ScanAggOp::CountStar,
                state_kind: ScanAggStateKind::CountI64,
            });
            partial_fields.push(Field::new("cnt_star", DataType::Int64, false));

            // 2. CountCol on a random column (any type, incl. Utf8/Variant)
            let cnt_c = rng.range(generated.schema.len());
            specs.push(ScanAggSpec {
                op: ScanAggOp::CountCol { output_slot: cnt_c },
                state_kind: ScanAggStateKind::CountI64,
            });
            partial_fields.push(Field::new("cnt_col", DataType::Int64, false));

            // 3. MinCol / MaxCol on a random integral / date / timestamp / narrow-decimal col
            let minmax_cols: Vec<usize> = (0..generated.schema.len())
                .filter(|&c| {
                    matches!(
                        generated.schema.field(c).data_type,
                        DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Date32
                            | DataType::TimestampMicros
                            | DataType::Decimal(9, 2)
                            | DataType::Decimal(18, 3)
                    )
                })
                .collect();
            if !minmax_cols.is_empty() {
                let mc = *rng.choose(&minmax_cols);
                let dt = generated.schema.field(mc).data_type.clone();
                specs.push(ScanAggSpec {
                    op: ScanAggOp::MinCol { output_slot: mc },
                    state_kind: ScanAggStateKind::MinMaxScalar {
                        output_type: dt.clone(),
                    },
                });
                partial_fields.push(Field::new("min_col", dt.clone(), true));
                specs.push(ScanAggSpec {
                    op: ScanAggOp::MaxCol { output_slot: mc },
                    state_kind: ScanAggStateKind::MinMaxScalar {
                        output_type: dt.clone(),
                    },
                });
                partial_fields.push(Field::new("max_col", dt, true));
            }

            // 4. SumCol on a signed int or narrow decimal
            let sum_cols: Vec<usize> = (0..generated.schema.len())
                .filter(|&c| {
                    matches!(
                        generated.schema.field(c).data_type,
                        DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::Decimal(9, 2)
                            | DataType::Decimal(18, 3)
                    )
                })
                .collect();
            if !sum_cols.is_empty() {
                let sc = *rng.choose(&sum_cols);
                match generated.schema.field(sc).data_type {
                    DataType::Decimal(p, s) => {
                        if rng.chance(1, 2) {
                            specs.push(ScanAggSpec {
                                op: ScanAggOp::SumCol { output_slot: sc },
                                state_kind: ScanAggStateKind::DecimalSum1 {
                                    precision: 38,
                                    scale: s,
                                },
                            });
                            partial_fields.push(Field::new(
                                "dec_sum",
                                DataType::Decimal(38, s),
                                true,
                            ));
                        } else {
                            let _ = p;
                            specs.push(ScanAggSpec {
                                op: ScanAggOp::SumCol { output_slot: sc },
                                state_kind: ScanAggStateKind::WideDecimalSum3 { scale: s },
                            });
                            partial_fields.push(Field::new("w_cnt", DataType::Int64, false));
                            partial_fields.push(Field::new(
                                "w_lo",
                                DataType::Decimal(38, s),
                                false,
                            ));
                            partial_fields.push(Field::new(
                                "w_hi",
                                DataType::Decimal(38, 0),
                                false,
                            ));
                        }
                    }
                    _ => {
                        specs.push(ScanAggSpec {
                            op: ScanAggOp::SumCol { output_slot: sc },
                            state_kind: ScanAggStateKind::SignedIntSum2,
                        });
                        partial_fields.push(Field::new("sum_lo", DataType::Int64, true));
                        partial_fields.push(Field::new("sum_hi", DataType::Int64, true));
                    }
                }
            }

            // 5. SumAdjustedProduct on two int/narrow-decimal columns when values are small enough
            //    not to overflow i128.
            let prod_cols: Vec<usize> = (0..generated.schema.len())
                .filter(|&c| {
                    matches!(
                        generated.schema.field(c).data_type,
                        DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Decimal(9, 2)
                    )
                })
                .collect();
            if !prod_cols.is_empty() {
                let lc = *rng.choose(&prod_cols);
                let rc = *rng.choose(&prod_cols);
                let adj = match rng.range(4) {
                    0 => None,
                    1 => Some((ScanAggAdjOp::Add, 100i64)),
                    2 => Some((ScanAggAdjOp::ConstSub, 1_000i64)),
                    _ => Some((ScanAggAdjOp::SubConst, 50i64)),
                };
                specs.push(ScanAggSpec {
                    op: ScanAggOp::SumAdjustedProduct {
                        left_slot: lc,
                        right_slot: rc,
                        right_adj: adj,
                    },
                    state_kind: ScanAggStateKind::WideDecimalSum3 { scale: 0 },
                });
                partial_fields.push(Field::new("p_cnt", DataType::Int64, false));
                partial_fields.push(Field::new("p_lo", DataType::Decimal(38, 0), false));
                partial_fields.push(Field::new("p_hi", DataType::Decimal(38, 0), false));
            }

            let partial_schema = Arc::new(Schema::new(partial_fields));

            // Compute ground-truth expected aggregates over surviving rows.
            let mut expected_aggs: Vec<Result<MergedAgg, ()>> = Vec::with_capacity(specs.len());
            for spec in &specs {
                let res = match (&spec.op, &spec.state_kind) {
                    (ScanAggOp::CountStar, ScanAggStateKind::CountI64) => {
                        Ok(MergedAgg::Count(surviving.len() as i64))
                    }
                    (ScanAggOp::CountCol { output_slot }, ScanAggStateKind::CountI64) => {
                        let n = surviving
                            .iter()
                            .filter(|&&r| !generated.rows[r][*output_slot].is_null())
                            .count() as i64;
                        Ok(MergedAgg::Count(n))
                    }
                    (ScanAggOp::MinCol { output_slot }, _) => {
                        let mut best: Option<ScalarValue> = None;
                        for &r in &surviving {
                            let v = &generated.rows[r][*output_slot];
                            if v.is_null() {
                                continue;
                            }
                            if best
                                .as_ref()
                                .is_none_or(|b| v.sql_partial_cmp(b).is_some_and(|o| o.is_lt()))
                            {
                                best = Some(v.clone());
                            }
                        }
                        Ok(MergedAgg::Min(best))
                    }
                    (ScanAggOp::MaxCol { output_slot }, _) => {
                        let mut best: Option<ScalarValue> = None;
                        for &r in &surviving {
                            let v = &generated.rows[r][*output_slot];
                            if v.is_null() {
                                continue;
                            }
                            if best
                                .as_ref()
                                .is_none_or(|b| v.sql_partial_cmp(b).is_some_and(|o| o.is_gt()))
                            {
                                best = Some(v.clone());
                            }
                        }
                        Ok(MergedAgg::Max(best))
                    }
                    (ScanAggOp::SumCol { output_slot }, ScanAggStateKind::SignedIntSum2) => {
                        let mut sum: Option<i128> = None;
                        let mut overflow = false;
                        for &r in &surviving {
                            if let Some(v) = extract_i128_truth(&generated.rows[r][*output_slot]) {
                                match sum.unwrap_or(0).checked_add(v) {
                                    Some(next) => sum = Some(next),
                                    None => {
                                        overflow = true;
                                        break;
                                    }
                                }
                            }
                        }
                        if overflow {
                            Err(())
                        } else {
                            Ok(MergedAgg::SignedSum(sum))
                        }
                    }
                    (
                        ScanAggOp::SumCol { output_slot },
                        ScanAggStateKind::DecimalSum1 { precision, scale },
                    ) => {
                        let mut sum: Option<i128> = None;
                        let mut overflow = false;
                        for &r in &surviving {
                            if let Some(v) = extract_i128_truth(&generated.rows[r][*output_slot]) {
                                match sum.unwrap_or(0).checked_add(v) {
                                    Some(next) => sum = Some(next),
                                    None => {
                                        overflow = true;
                                        break;
                                    }
                                }
                            }
                        }
                        if overflow
                            || sum.is_some_and(|s| {
                                goose_ir::decimal::checked_coefficient(s, *precision, *scale)
                                    .is_err()
                            })
                        {
                            Err(())
                        } else {
                            Ok(MergedAgg::DecSum(sum, *precision, *scale))
                        }
                    }
                    (
                        ScanAggOp::SumCol { output_slot },
                        ScanAggStateKind::WideDecimalSum3 { .. },
                    ) => {
                        let mut cnt = 0i64;
                        let mut sum = 0i128;
                        let mut overflow = false;
                        for &r in &surviving {
                            if let Some(v) = extract_i128_truth(&generated.rows[r][*output_slot]) {
                                cnt += 1;
                                match sum.checked_add(v) {
                                    Some(next) => sum = next,
                                    None => {
                                        overflow = true;
                                        break;
                                    }
                                }
                            }
                        }
                        if overflow {
                            Err(())
                        } else {
                            Ok(MergedAgg::WideDecSum(cnt, sum))
                        }
                    }
                    (
                        ScanAggOp::SumAdjustedProduct {
                            left_slot,
                            right_slot,
                            right_adj,
                        },
                        ScanAggStateKind::WideDecimalSum3 { .. },
                    ) => {
                        let mut cnt = 0i64;
                        let mut sum = 0i128;
                        let mut overflow = false;
                        for &r in &surviving {
                            let (Some(a), Some(b)) = (
                                extract_i128_truth(&generated.rows[r][*left_slot]),
                                extract_i128_truth(&generated.rows[r][*right_slot]),
                            ) else {
                                continue;
                            };
                            let adj_b = match right_adj {
                                None => b,
                                Some((ScanAggAdjOp::Add, k)) => b + i128::from(*k),
                                Some((ScanAggAdjOp::ConstSub, k)) => i128::from(*k) - b,
                                Some((ScanAggAdjOp::SubConst, k)) => b - i128::from(*k),
                            };
                            match a.checked_mul(adj_b).and_then(|p| sum.checked_add(p)) {
                                Some(next) => {
                                    cnt += 1;
                                    sum = next;
                                }
                                None => {
                                    overflow = true;
                                    break;
                                }
                            }
                        }
                        if overflow {
                            Err(())
                        } else {
                            Ok(MergedAgg::WideDecSum(cnt, sum))
                        }
                    }
                    _ => unreachable!(),
                };
                expected_aggs.push(res);
            }

            if expected_aggs.iter().any(Result::is_err) {
                continue;
            }

            for (reader_name, source) in [("local", local_source), ("memory", mem_source)] {
                let mut req = ScanPlanRequest::new(Some(&all_cols), &filters, 2_048);
                req.runtime_filters = &rfs;
                let (mut morsels, _) = source.plan_morsels(req).unwrap();
                if let Some(dv) = &deleted {
                    morsels = morsels
                        .into_iter()
                        .map(|m| with_goose_delete_positions(&m, Arc::clone(dv)).unwrap_or(m))
                        .collect();
                }
                let mut pushed_morsels = Vec::with_capacity(morsels.len());
                let mut all_pushed = true;
                for m in &morsels {
                    if let Some(pm) = m.with_pushed_aggregates(&specs, Arc::clone(&partial_schema))
                    {
                        pushed_morsels.push(pm);
                    } else {
                        all_pushed = false;
                        break;
                    }
                }
                if !all_pushed {
                    continue;
                }
                if reader_name == "local" && rng.chance(1, 2) {
                    pushed_morsels = split_all(source, pushed_morsels, 1);
                }

                // Read and merge all 1-row partial aggregate states.
                let mut merged: Vec<MergedAgg> = specs
                    .iter()
                    .map(|s| match (&s.op, &s.state_kind) {
                        (_, ScanAggStateKind::CountI64) => MergedAgg::Count(0),
                        (_, ScanAggStateKind::SignedIntSum2) => MergedAgg::SignedSum(None),
                        (_, ScanAggStateKind::DecimalSum1 { precision, scale }) => {
                            MergedAgg::DecSum(None, *precision, *scale)
                        }
                        (_, ScanAggStateKind::WideDecimalSum3 { .. }) => {
                            MergedAgg::WideDecSum(0, 0)
                        }
                        (ScanAggOp::MinCol { .. }, ScanAggStateKind::MinMaxScalar { .. }) => {
                            MergedAgg::Min(None)
                        }
                        (ScanAggOp::MaxCol { .. }, ScanAggStateKind::MinMaxScalar { .. }) => {
                            MergedAgg::Max(None)
                        }
                        _ => unreachable!(),
                    })
                    .collect();

                let mut saw_overflow = false;
                for pm in &pushed_morsels {
                    let batches = match source.read_morsel(pm, 1_024) {
                        Ok(b) => b,
                        Err(e) if e.code == ErrorCode::Overflow => {
                            saw_overflow = true;
                            break;
                        }
                        Err(e) => panic!(
                            "seed={seed} agg_q={q_idx} ({reader_name}) pushed agg read failed: \
                             {e:?}\n{hint}"
                        ),
                    };
                    for row in collect_batches_rows(&batches) {
                        let mut col_off = 0usize;
                        for (i, spec) in specs.iter().enumerate() {
                            match (&spec.state_kind, &mut merged[i]) {
                                (ScanAggStateKind::CountI64, MergedAgg::Count(acc)) => {
                                    let ScalarValue::Int64(v) = row[col_off] else {
                                        panic!("expected CountI64");
                                    };
                                    *acc += v;
                                    col_off += 1;
                                }
                                (ScanAggStateKind::SignedIntSum2, MergedAgg::SignedSum(acc)) => {
                                    match (&row[col_off], &row[col_off + 1]) {
                                        (ScalarValue::Null(_), ScalarValue::Null(_)) => {}
                                        (ScalarValue::Int64(lo), ScalarValue::Int64(hi)) => {
                                            let part =
                                                (i128::from(*hi) << 64) | i128::from(*lo as u64);
                                            *acc = Some(acc.unwrap_or(0) + part);
                                        }
                                        pair => panic!("unexpected SignedIntSum2 pair: {pair:?}"),
                                    }
                                    col_off += 2;
                                }
                                (
                                    ScanAggStateKind::DecimalSum1 { .. },
                                    MergedAgg::DecSum(acc, _, _),
                                ) => {
                                    match row[col_off] {
                                        ScalarValue::Null(_) => {}
                                        ScalarValue::Decimal128(v, _, _) => {
                                            *acc = Some(acc.unwrap_or(0) + v);
                                        }
                                        ref other => panic!("unexpected DecimalSum1: {other:?}"),
                                    }
                                    col_off += 1;
                                }
                                (
                                    ScanAggStateKind::WideDecimalSum3 { .. },
                                    MergedAgg::WideDecSum(cnt, acc),
                                ) => {
                                    let ScalarValue::Int64(c) = row[col_off] else {
                                        panic!("expected wide count");
                                    };
                                    let ScalarValue::Decimal128(lo, _, _) = row[col_off + 1] else {
                                        panic!("expected wide lo");
                                    };
                                    let ScalarValue::Decimal128(hi, _, _) = row[col_off + 2] else {
                                        panic!("expected wide hi");
                                    };
                                    *cnt += c;
                                    *acc += hi * WIDE_DECIMAL_RADIX + lo;
                                    col_off += 3;
                                }
                                (ScanAggStateKind::MinMaxScalar { .. }, MergedAgg::Min(acc)) => {
                                    let v = &row[col_off];
                                    if !v.is_null()
                                        && acc.as_ref().is_none_or(|b| {
                                            v.sql_partial_cmp(b).is_some_and(|o| o.is_lt())
                                        })
                                    {
                                        *acc = Some(v.clone());
                                    }
                                    col_off += 1;
                                }
                                (ScanAggStateKind::MinMaxScalar { .. }, MergedAgg::Max(acc)) => {
                                    let v = &row[col_off];
                                    if !v.is_null()
                                        && acc.as_ref().is_none_or(|b| {
                                            v.sql_partial_cmp(b).is_some_and(|o| o.is_gt())
                                        })
                                    {
                                        *acc = Some(v.clone());
                                    }
                                    col_off += 1;
                                }
                                _ => unreachable!(),
                            }
                        }
                    }
                }
                if saw_overflow {
                    continue;
                }

                for (i, (got, exp)) in merged.iter().zip(&expected_aggs).enumerate() {
                    let exp = exp.as_ref().unwrap();
                    let ok = match (got, exp) {
                        (MergedAgg::Count(a), MergedAgg::Count(b)) => a == b,
                        (MergedAgg::SignedSum(a), MergedAgg::SignedSum(b)) => a == b,
                        (MergedAgg::DecSum(a, pa, sa), MergedAgg::DecSum(b, pb, sb)) => {
                            a == b && pa == pb && sa == sb
                        }
                        (MergedAgg::WideDecSum(ca, sa), MergedAgg::WideDecSum(cb, sb)) => {
                            ca == cb && sa == sb
                        }
                        (MergedAgg::Min(a), MergedAgg::Min(b))
                        | (MergedAgg::Max(a), MergedAgg::Max(b)) => match (a, b) {
                            (None, None) => true,
                            (Some(x), Some(y)) => scalar_eq(x, y),
                            _ => false,
                        },
                        _ => false,
                    };
                    assert!(
                        ok,
                        "seed={seed} agg_q={q_idx} spec[{i}]={:?} ({reader_name}) pushed aggregate \
                         mismatch:\n  got={got:?}\n  exp={exp:?}\n  filters={filters:?}\n  \
                         rfs={rfs:?}\n  deleted={}\n{hint}",
                        specs[i],
                        deleted.as_ref().map_or(0, |d| d.len()),
                    );
                }
            }
        }
    }

    fn archived_span(s: &goose_format::stripe::ArchivedBlockSpan) -> BlockSpan {
        BlockSpan {
            offset: s.offset.to_native(),
            compressed_len: s.compressed_len.to_native(),
            uncompressed_len: s.uncompressed_len.to_native(),
            crc32: s.crc32.to_native(),
        }
    }

    fn write_u32_le(buf: &mut [u8], at: usize, val: u32) {
        buf[at..at + 4].copy_from_slice(&val.to_le_bytes());
    }

    fn write_u64_le(buf: &mut [u8], at: usize, val: u64) {
        buf[at..at + 8].copy_from_slice(&val.to_le_bytes());
    }

    /// Mutates a real `BlockSpan` sidecar (`PGI1`, `dict`, `fsst`, `zstd_dict`, `bloom`, or
    /// `page_dict_mask`) in place and re-seals BOTH its `BlockSpan::crc32` AND the footer/trailer
    /// so the inner decoder must parse the corrupted payload cleanly.
    fn mutate_resealed_sidecar(bytes: &[u8], rng: &mut Rng) -> Option<(String, Vec<u8>)> {
        let archive = footer_bytes(bytes);
        let view = view_from_footer(&archive);
        let b = &view.archived_footer().stripes;

        let mut candidates: Vec<(String, BlockSpan, usize)> = Vec::new();
        for (i, sp) in b.paged_page_index.iter().enumerate() {
            candidates.push((
                format!("page_index[{i}]"),
                archived_span(sp),
                offset(&view, &sp.crc32),
            ));
        }
        for (i, entry) in b.streams.iter().enumerate() {
            let kind = entry.kind.to_native();
            candidates.push((
                format!("stream_k{kind}[{i}]"),
                archived_span(&entry.span),
                offset(&view, &entry.span.crc32),
            ));
        }
        if candidates.is_empty() {
            return None;
        }
        let (label, span, crc_off) = rng.choose(&candidates).clone();
        let start = usize::try_from(span.offset).ok()?;
        let len = span.compressed_len as usize;
        let end = start.checked_add(len)?;
        if len == 0 || end > bytes.len() {
            return None;
        }

        let mut mutated_file = bytes.to_vec();
        let slice = &mut mutated_file[start..end];
        match rng.range(4) {
            0 if label.starts_with("dict[") && len >= 4 => {
                // Hostile Zstd dictionary entry bomb: set DICT_ENTRIES_ZSTD bit + huge raw len.
                slice[0..4].copy_from_slice(&(0x8000_0001u32).to_le_bytes());
                if len >= 8 {
                    slice[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
                }
            }
            1 if label.starts_with("page_index[") && len >= 20 => {
                // Corrupt PGI1 header / fixed entry bytes / counts.
                let target_off = *rng.choose(&[4usize, 6, 8, 12, 16]).min(&(len - 4));
                let hostile = *rng.choose(&[0u32, 1, 0xFFFF, u32::MAX]);
                slice[target_off..target_off + 4].copy_from_slice(&hostile.to_le_bytes());
            }
            2 => {
                // Flip 1..=6 random bytes.
                for _ in 0..rng.range_inclusive(1, 6) {
                    let at = rng.range(len);
                    slice[at] ^= (rng.next_u64() as u8) | 1;
                }
            }
            _ => {
                // Overwrite a random 4-byte word with an extreme integer.
                let at = rng.range(len.saturating_sub(3).max(1));
                let hostile = *rng.choose(&[0u32, 0x7FFF_FFFF, 0x8000_0000, u32::MAX]);
                let raw = hostile.to_le_bytes();
                let copy = (len - at).min(4);
                slice[at..at + copy].copy_from_slice(&raw[..copy]);
            }
        }
        let new_crc = crc32fast::hash(&mutated_file[start..end]);
        let mut mutated_archive = archive.clone();
        write_u32_le(&mut mutated_archive, crc_off, new_crc);
        Some((
            format!("resealed sidecar {label}"),
            with_footer(&mutated_file, &mutated_archive),
        ))
    }

    /// Decompresses a real encoded data page (`VariantShredded`, `AlpFloat`, `PforFastLanes1024`,
    /// `Fsst`, `DictBitPack`, `Rle`, `DeltaBitPack`, `ForBitPack`, `ByteStreamSplit`, `Frame`,
    /// `Plain`, `SubBlocks`, `Constant`), mutates its raw encoding payload, appends the mutated
    /// uncompressed page + re-encoded `PGI1` page index before the footer, re-seals BOTH
    /// `PageEntry::crc32` AND `BlockSpan::crc32`, and re-seals the footer & trailer.
    #[derive(Clone, Copy)]
    enum PageMutationMode {
        Payload,
        AllocBombPgi,
        EncodingConfusion,
    }

    fn mutate_resealed_page_payload(
        bytes: &[u8],
        rng: &mut Rng,
        mode: PageMutationMode,
    ) -> Option<(String, Vec<u8>)> {
        let t = trailer(bytes);
        let f_off = t.footer_offset as usize;
        if f_off > bytes.len() {
            return None;
        }
        let archive = footer_bytes(bytes);
        let view = view_from_footer(&archive);
        let b = &view.archived_footer().stripes;
        let num_chunks = b.paged_page_index.len();
        if num_chunks == 0 {
            return None;
        }
        let chunk_idx = rng.range(num_chunks);
        let data_offset = b.paged_data_offset[chunk_idx].to_native();
        let data_len = b.paged_data_len[chunk_idx].to_native();
        let page_count = b.paged_page_count[chunk_idx].to_native();
        let pi_span = archived_span(&b.paged_page_index[chunk_idx]);
        let pi_start = usize::try_from(pi_span.offset).ok()?;
        let pi_end = pi_start.checked_add(pi_span.compressed_len as usize)?;
        let pi_bytes = bytes.get(pi_start..pi_end)?;
        let mut page_index = PageIndex::decode(pi_bytes, page_count, data_len).ok()?;
        if page_index.pages.is_empty() {
            return None;
        }

        let zstd_dict_bytes = b
            .streams
            .iter()
            .find(|e| {
                e.chunk_idx.to_native() as usize == chunk_idx
                    && e.kind.to_native() == goose_format::stripe::StreamKind::ZstdDict.as_u16()
            })
            .and_then(|e| {
                let sp = archived_span(&e.span);
                let s = usize::try_from(sp.offset).ok()?;
                bytes.get(s..s.checked_add(sp.compressed_len as usize)?)
            });

        let p_idx = rng.range(page_index.pages.len());
        let enc = page_index.pages[p_idx].encoding();
        let mut out_prefix = bytes[..f_off].to_vec();
        let mut mutated_archive = archive.clone();

        match mode {
            PageMutationMode::AllocBombPgi => {
                let entry = &mut page_index.pages[p_idx];
                match rng.range(3) {
                    0 => entry.uncompressed_len = u32::MAX,
                    1 => entry.num_rows = u32::MAX,
                    _ => entry.null_count = entry.num_rows.saturating_add(1),
                }
            }
            PageMutationMode::EncodingConfusion => {
                let entry = &mut page_index.pages[p_idx];
                if let PageLayout::Single { encoding, .. } = &mut entry.layout {
                    const ALL_ENCODINGS: &[PageEncoding] = &[
                        PageEncoding::Constant,
                        PageEncoding::Plain,
                        PageEncoding::ForBitPack,
                        PageEncoding::DeltaBitPack,
                        PageEncoding::Rle,
                        PageEncoding::DictBitPack,
                        PageEncoding::Fsst,
                        PageEncoding::ByteStreamSplit,
                        PageEncoding::PforFastLanes1024,
                        PageEncoding::AlpFloat,
                        PageEncoding::VariantShredded,
                    ];
                    *encoding = *rng.choose(ALL_ENCODINGS);
                }
            }
            PageMutationMode::Payload => {
                let entry = &mut page_index.pages[p_idx];
                match &mut entry.layout {
                    PageLayout::Single { encoding, codec } => {
                        let abs_start =
                            usize::try_from(data_offset.checked_add(u64::from(entry.rel_offset))?)
                                .ok()?;
                        let abs_end = abs_start.checked_add(entry.compressed_len as usize)?;
                        let comp_bytes = bytes.get(abs_start..abs_end)?;
                        let mut decomp = PageDecompressor::new(zstd_dict_bytes).ok()?;
                        let mut stripe_decomp = StripeDecomp::new();
                        let mut raw = decomp
                            .decompress_owned(
                                comp_bytes,
                                entry.uncompressed_len as usize,
                                *codec,
                                &mut stripe_decomp,
                            )
                            .ok()?;

                        // Mutate raw encoding payload (truncate, flip headers/lengths, or inject
                        // huge counts).
                        match rng.range(4) {
                            0 if !raw.is_empty() => {
                                let cut = rng.range(raw.len());
                                raw.truncate(cut);
                            }
                            1 if raw.len() >= 4 => {
                                let at = rng.range(raw.len().min(32).saturating_sub(3).max(1));
                                let hostile = *rng.choose(&[0u32, 0xFFFF, 0x7FFF_FFFF, u32::MAX]);
                                let h = hostile.to_le_bytes();
                                let copy = (raw.len() - at).min(4);
                                raw[at..at + copy].copy_from_slice(&h[..copy]);
                            }
                            2 if !raw.is_empty() => {
                                for _ in 0..rng.range_inclusive(1, 8) {
                                    let at = rng.range(raw.len());
                                    raw[at] ^= (rng.next_u64() as u8) | 1;
                                }
                            }
                            _ => {
                                // Overwrite leading bytes (e.g. null header, VariantShredded col
                                // count, PFOR bitwidth, ALP scale/factor, RLE run count).
                                for b_i in 0..raw.len().min(8) {
                                    raw[b_i] = *rng.choose(&[0x00, 0x01, 0x7F, 0x80, 0xFF]);
                                }
                            }
                        }

                        let new_page_off = out_prefix.len() as u64;
                        let rel_off = u32::try_from(new_page_off.checked_sub(data_offset)?).ok()?;
                        let new_len = u32::try_from(raw.len()).ok()?;
                        let new_crc = crc32fast::hash(&raw);
                        out_prefix.extend_from_slice(&raw);

                        entry.rel_offset = rel_off;
                        entry.compressed_len = new_len;
                        entry.uncompressed_len = new_len;
                        entry.crc32 = new_crc;
                        *codec = PageCodec::None;
                        let _ = encoding;

                        // Extend paged_data_len to cover the appended page payload.
                        let new_data_len = (out_prefix.len() as u64).checked_sub(data_offset)?;
                        let data_len_off = offset(&view, &b.paged_data_len[chunk_idx]);
                        write_u64_le(&mut mutated_archive, data_len_off, new_data_len);
                    }
                    PageLayout::SubBlocks(sub_blocks) => {
                        if let Some(sb) = sub_blocks.first_mut() {
                            sb.uncompressed_len = u32::MAX;
                            sb.num_rows = sb.num_rows.saturating_add(17);
                        }
                    }
                }
            }
        }

        // Append re-encoded PGI1 page index and update its BlockSpan in the footer.
        let new_pi = page_index.encode().ok()?;
        let new_pi_off = out_prefix.len() as u64;
        let new_pi_len = u32::try_from(new_pi.len()).ok()?;
        let new_pi_crc = crc32fast::hash(&new_pi);
        out_prefix.extend_from_slice(&new_pi);

        let pi_entry = &b.paged_page_index[chunk_idx];
        write_u64_le(
            &mut mutated_archive,
            offset(&view, &pi_entry.offset),
            new_pi_off,
        );
        write_u32_le(
            &mut mutated_archive,
            offset(&view, &pi_entry.compressed_len),
            new_pi_len,
        );
        write_u32_le(
            &mut mutated_archive,
            offset(&view, &pi_entry.uncompressed_len),
            new_pi_len,
        );
        write_u32_le(
            &mut mutated_archive,
            offset(&view, &pi_entry.crc32),
            new_pi_crc,
        );

        // Append uncompressed footer + re-sealed trailer.
        let new_footer_off = out_prefix.len() as u64;
        out_prefix.extend_from_slice(&mutated_archive);
        out_prefix.extend_from_slice(&[0u8; super::TRAILER_BYTES]);
        let mut new_t = t;
        new_t.footer_offset = new_footer_off;
        new_t.codec = 0;
        new_t.comp_len = mutated_archive.len() as u32;
        new_t.uncomp_len = mutated_archive.len() as u32;
        new_t.footer_crc = crc32fast::hash(&mutated_archive);
        let final_bytes = reseal_trailer(&out_prefix, new_t);
        let tag = match mode {
            PageMutationMode::AllocBombPgi => {
                format!("resealed pgi1 alloc-bomb chunk[{chunk_idx}] page[{p_idx}] ({enc:?})")
            }
            PageMutationMode::EncodingConfusion => {
                format!("resealed encoding-confusion chunk[{chunk_idx}] page[{p_idx}] ({enc:?})")
            }
            PageMutationMode::Payload => {
                format!("resealed inner page payload chunk[{chunk_idx}] page[{p_idx}] ({enc:?})")
            }
        };
        Some((tag, final_bytes))
    }

    fn exercise_corrupt_file(
        bytes: &[u8],
        local_dir: &TestDir,
        case_idx: usize,
        filters: &[Expr],
        specs: &[ScanAggSpec],
        partial_schema: &Arc<Schema>,
    ) -> Result<(), String> {
        let run_source = |source: &dyn TableSource| -> exn::Result<(), IoError> {
            let _ = source.prepare_statistics();
            let _ = source.estimated_row_count();
            for f in &source.schema().fields {
                let _ = source.column_stats(&f.name);
            }
            let (morsels, _) = source.plan_morsels(ScanPlanRequest::new(None, &[], 4_096))?;
            for m in &morsels {
                let _ = source.read_morsel(m, 128)?;
            }
            if !filters.is_empty() {
                let (fmorsels, _) =
                    source.plan_morsels(ScanPlanRequest::new(None, filters, 2_048))?;
                for m in &fmorsels {
                    let _ = source.read_morsel(m, 64)?;
                }
            }
            if !specs.is_empty() {
                let all_cols: Vec<usize> = (0..source.schema().len()).collect();
                let (amorsels, _) =
                    source.plan_morsels(ScanPlanRequest::new(Some(&all_cols), &[], 4_096))?;
                for m in &amorsels {
                    if let Some(pm) = m.with_pushed_aggregates(specs, Arc::clone(partial_schema)) {
                        let _ = source.read_morsel(&pm, 128)?;
                    }
                }
            }
            Ok(())
        };

        // MemoryStore read
        let mem_res = catch_unwind(AssertUnwindSafe(|| {
            let key = "memory/fuzz-corrupt.goose";
            if let Ok(file) = GooseFile::open_with_store(key, MemoryStore::with(key, bytes)) {
                let src = file.open_table("corrupt");
                let _ = run_source(&src);
            }
        }));
        if let Err(payload) = mem_res {
            let msg = payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_else(|| "non-string panic".into());
            return Err(format!("MemoryStore panicked: {msg}"));
        }

        // Local file read
        let path = local_dir.file(&format!("corrupt-{case_idx}.goose"));
        std::fs::write(&path, bytes).unwrap();
        let loc_res = catch_unwind(AssertUnwindSafe(|| {
            if let Ok(file) =
                GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default())
            {
                let src = file.open_table("corrupt");
                let _ = run_source(&src);
            }
        }));
        let _ = std::fs::remove_file(&path);
        if let Err(payload) = loc_res {
            let msg = payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_else(|| "non-string panic".into());
            return Err(format!("Local reader panicked: {msg}"));
        }
        Ok(())
    }

    fn verify_structured_corruption(
        seed: u64,
        generated: &GeneratedFile,
        dir: &TestDir,
        rng: &mut Rng,
        corrupt_counter: &mut usize,
    ) {
        let hint = replay_hint(seed);
        let bytes = &generated.bytes;
        let sample_filters = vec![
            gen_exact_predicate(rng, &generated.schema, &generated.kinds, &generated.rows),
            gen_exact_predicate(rng, &generated.schema, &generated.kinds, &generated.rows),
        ];
        let agg_specs = vec![
            ScanAggSpec {
                op: ScanAggOp::CountStar,
                state_kind: ScanAggStateKind::CountI64,
            },
            ScanAggSpec {
                op: ScanAggOp::CountCol { output_slot: 0 },
                state_kind: ScanAggStateKind::CountI64,
            },
            ScanAggSpec {
                op: ScanAggOp::MinCol { output_slot: 0 },
                state_kind: ScanAggStateKind::MinMaxScalar {
                    output_type: DataType::Int64,
                },
            },
        ];
        let agg_schema = Arc::new(Schema::new(vec![
            Field::new("cnt", DataType::Int64, false),
            Field::new("cnt0", DataType::Int64, false),
            Field::new("min0", DataType::Int64, true),
        ]));

        let mut cases: Vec<(String, Vec<u8>)> = Vec::new();

        // 1. Random truncation.
        if bytes.len() > 1 {
            let cut = rng.range(bytes.len());
            cases.push((format!("truncate to {cut}"), bytes[..cut].to_vec()));
        }

        // 2. Random bit flip.
        if !bytes.is_empty() {
            let mut flipped = bytes.clone();
            let at = rng.range(flipped.len());
            let bit = rng.range(8);
            flipped[at] ^= 1 << bit;
            cases.push((format!("bit flip byte {at} bit {bit}"), flipped));
        }

        // 3. Re-sealed hostile footer slot mutation (incl. bloom & page_dict_mask spans).
        let archive = footer_bytes(bytes);
        let slots = footer_slots(&archive);
        if !slots.is_empty() {
            let slot = rng.choose(&slots);
            let orig = read_slot(&archive, slot);
            let hostiles = hostile_values(slot, orig, bytes.len() as u64);
            if !hostiles.is_empty() {
                let (val, _) = *rng.choose(&hostiles);
                let mut mutated = archive.clone();
                write_slot(&mut mutated, slot, val);
                cases.push((
                    format!("resealed footer {}={val:#x}", slot.label),
                    with_footer(bytes, &mutated),
                ));
            }
        }

        // 4. Re-sealed sidecar BlockSpan mutation (PGI1/dict/fsst/zstd_dict/bloom/page_dict_mask).
        if let Some(case) = mutate_resealed_sidecar(bytes, rng) {
            cases.push(case);
        }

        // 5. Re-sealed inner data-page payload mutation (punches past PageEntry::crc32!).
        if let Some(case) = mutate_resealed_page_payload(bytes, rng, PageMutationMode::Payload) {
            cases.push(case);
        }

        // 6. Re-sealed PGI1 allocation-bomb mutation.
        if let Some(case) = mutate_resealed_page_payload(bytes, rng, PageMutationMode::AllocBombPgi)
        {
            cases.push(case);
        }

        // 7. Re-sealed encoding type-confusion mutation.
        if let Some(case) =
            mutate_resealed_page_payload(bytes, rng, PageMutationMode::EncodingConfusion)
        {
            cases.push(case);
        }

        for (idx, (label, mutated)) in cases.into_iter().enumerate() {
            *corrupt_counter += 1;
            if let Err(err) =
                exercise_corrupt_file(&mutated, dir, idx, &sample_filters, &agg_specs, &agg_schema)
            {
                panic!("seed={seed} structured corruption '{label}' failed: {err}\n{hint}");
            }
        }
    }

    #[derive(Default)]
    struct CoverageStats {
        encodings: BTreeMap<&'static str, usize>,
        codecs: BTreeMap<&'static str, usize>,
        sidecars: BTreeMap<&'static str, usize>,
    }

    fn record_file_coverage(bytes: &[u8], stats: &mut CoverageStats) {
        let archive = footer_bytes(bytes);
        let view = view_from_footer(&archive);
        let b = &view.archived_footer().stripes;
        for entry in b.streams.iter() {
            let label = match goose_format::stripe::StreamKind::from_u16(entry.kind.to_native()) {
                Some(goose_format::stripe::StreamKind::Dictionary) => "dict",
                Some(goose_format::stripe::StreamKind::FsstTable) => "fsst",
                Some(goose_format::stripe::StreamKind::ZstdDict) => "zstd_dict",
                Some(goose_format::stripe::StreamKind::BloomFilter) => "bloom",
                Some(goose_format::stripe::StreamKind::PageDictMask) => "page_dict_mask",
                Some(goose_format::stripe::StreamKind::VarlenOffsets) => "varlen_offsets",
                None => "unknown_advisory",
            };
            *stats.sidecars.entry(label).or_default() += 1;
        }
        for i in 0..b.paged_page_index.len() {
            let pi_span = archived_span(&b.paged_page_index[i]);
            let data_len = b.paged_data_len[i].to_native();
            let page_count = b.paged_page_count[i].to_native();
            let start = pi_span.offset as usize;
            let end = start + pi_span.compressed_len as usize;
            if let Some(pi_bytes) = bytes.get(start..end)
                && let Ok(index) = PageIndex::decode(pi_bytes, page_count, data_len)
            {
                for p in &index.pages {
                    let enc_name = match p.encoding() {
                        PageEncoding::Constant => "Constant",
                        PageEncoding::Plain => "Plain",
                        PageEncoding::ForBitPack => "ForBitPack",
                        PageEncoding::DeltaBitPack => "DeltaBitPack",
                        PageEncoding::Rle => "Rle",
                        PageEncoding::DictBitPack => "DictBitPack",
                        PageEncoding::Fsst => "Fsst",
                        PageEncoding::SubBlocks => "SubBlocks",
                        PageEncoding::ByteStreamSplit => "ByteStreamSplit",
                        PageEncoding::PforFastLanes1024 => "PforFastLanes1024",
                        PageEncoding::AlpFloat => "AlpFloat",
                        PageEncoding::VariantShredded => "VariantShredded",
                        PageEncoding::DictRle => "DictRle",
                    };
                    *stats.encodings.entry(enc_name).or_default() += 1;
                    let codec_name = match p.codec() {
                        PageCodec::None => "None",
                        PageCodec::Lz4 => "Lz4",
                        PageCodec::Zstd => "Zstd",
                        PageCodec::ZstdDict => "ZstdDict",
                        PageCodec::Snappy => "Snappy",
                    };
                    *stats.codecs.entry(codec_name).or_default() += 1;
                }
            }
        }
    }

    fn run_one_seed(seed: u64) -> (usize, usize, usize, CoverageStats) {
        let dir = TestDir::new(&format!("fuzz-{seed}"));
        let generated = generate_random_file(seed, &dir);
        let mut cov = CoverageStats::default();
        record_file_coverage(&generated.bytes, &mut cov);
        let mut rng = Rng::new(seed ^ 0xA5A5_5A5A_1234_5678);

        let local_path = dir.file("target.goose");
        std::fs::write(&local_path, &generated.bytes).unwrap();
        let local_file =
            GooseFile::open_location(&local_path.to_string_lossy(), StorageCredentials::default())
                .unwrap_or_else(|e| {
                    panic!(
                        "seed={seed} open_location failed: {e:?}\n{}",
                        replay_hint(seed)
                    )
                });
        let local_source = local_file.open_table("fuzz");

        let mem_key = format!("memory/fuzz-{seed}.goose");
        let mem_file =
            GooseFile::open_with_store(&mem_key, MemoryStore::with(&mem_key, &generated.bytes))
                .unwrap_or_else(|e| {
                    panic!(
                        "seed={seed} open_with_store failed: {e:?}\n{}",
                        replay_hint(seed)
                    )
                });
        let mem_source = mem_file.open_table("fuzz");

        verify_metadata_invariants(seed, &local_source, &generated);
        verify_metadata_invariants(seed, &mem_source, &generated);
        verify_unfiltered_scans(seed, &local_source, &mem_source, &generated, &mut rng);

        let mut filter_checks = 0usize;
        verify_filtered_queries(
            seed,
            &local_source,
            &mem_source,
            &generated,
            &mut rng,
            &mut filter_checks,
        );

        let mut agg_checks = 0usize;
        verify_pushed_aggregates(
            seed,
            &local_source,
            &mem_source,
            &generated,
            &mut rng,
            &mut agg_checks,
        );

        let mut corrupt_checks = 0usize;
        verify_structured_corruption(seed, &generated, &dir, &mut rng, &mut corrupt_checks);

        (filter_checks, agg_checks, corrupt_checks, cov)
    }

    pub(super) fn run_all() {
        let seeds = seed_list();
        let total = seeds.len();
        let workers = GlobalContext::current()
            .available_parallelism()
            .clamp(1, 8)
            .min(total);
        let next = AtomicUsize::new(0);
        let failed = AtomicBool::new(false);
        let first_error: Mutex<Option<String>> = Mutex::new(None);
        let total_filters = AtomicUsize::new(0);
        let total_aggs = AtomicUsize::new(0);
        let total_corrupt = AtomicUsize::new(0);
        let total_cov: Mutex<CoverageStats> = Mutex::new(CoverageStats::default());

        std::thread::scope(|s| {
            for _ in 0..workers {
                let seeds = &seeds;
                let next = &next;
                let failed = &failed;
                let first_error = &first_error;
                let total_filters = &total_filters;
                let total_aggs = &total_aggs;
                let total_corrupt = &total_corrupt;
                let total_cov = &total_cov;
                s.spawn(move || {
                    let mut local_cov = CoverageStats::default();
                    loop {
                        if failed.load(Ordering::Acquire) {
                            break;
                        }
                        let idx = next.fetch_add(1, Ordering::Relaxed);
                        if idx >= seeds.len() {
                            break;
                        }
                        let seed = seeds[idx];
                        match catch_unwind(AssertUnwindSafe(|| run_one_seed(seed))) {
                            Ok((fc, ac, cc, cov)) => {
                                total_filters.fetch_add(fc, Ordering::Relaxed);
                                total_aggs.fetch_add(ac, Ordering::Relaxed);
                                total_corrupt.fetch_add(cc, Ordering::Relaxed);
                                for (k, v) in cov.encodings {
                                    *local_cov.encodings.entry(k).or_default() += v;
                                }
                                for (k, v) in cov.codecs {
                                    *local_cov.codecs.entry(k).or_default() += v;
                                }
                                for (k, v) in cov.sidecars {
                                    *local_cov.sidecars.entry(k).or_default() += v;
                                }
                            }
                            Err(payload) => {
                                let msg = payload
                                    .downcast_ref::<String>()
                                    .cloned()
                                    .or_else(|| {
                                        payload.downcast_ref::<&str>().map(|s| (*s).to_owned())
                                    })
                                    .unwrap_or_else(|| "non-string panic".into());
                                let mut slot = first_error.lock().unwrap();
                                if slot.is_none() {
                                    *slot = Some(format!(
                                        "seed={seed} failed:\n{msg}\n{}",
                                        replay_hint(seed)
                                    ));
                                }
                                failed.store(true, Ordering::Release);
                                break;
                            }
                        }
                    }
                    let mut merged = total_cov.lock().unwrap();
                    for (k, v) in local_cov.encodings {
                        *merged.encodings.entry(k).or_default() += v;
                    }
                    for (k, v) in local_cov.codecs {
                        *merged.codecs.entry(k).or_default() += v;
                    }
                    for (k, v) in local_cov.sidecars {
                        *merged.sidecars.entry(k).or_default() += v;
                    }
                });
            }
        });

        if let Some(err) = first_error.into_inner().unwrap() {
            panic!("{err}");
        }
        let cov = total_cov.into_inner().unwrap();
        eprintln!(
            "goose format differential & corruption fuzzer: {total}/{total} seeds passed \
             (filter_queries={}, pushed_agg_queries={}, structured_corruptions={})\n\
             encodings={:?}\ncodecs={:?}\nsidecars={:?}",
            total_filters.load(Ordering::Relaxed),
            total_aggs.load(Ordering::Relaxed),
            total_corrupt.load(Ordering::Relaxed),
            cov.encodings,
            cov.codecs,
            cov.sidecars,
        );
    }
}

#[test]
fn narrow_decimal_outputs_match_across_page_encodings() {
    for encoding in ["byte_stream_split", "dictionary", "plain"] {
        check_narrow_decimal_outputs(encoding);
    }
}

/// Reads narrow decimal outputs and pushed aggregates from `encoding` decimal pages beside a
/// `SubBlocks` string column. The last stripe is an all-NULL decimal page.
fn check_narrow_decimal_outputs(encoding: &str) {
    use goose_vector::ScanAggAdjOp;
    use goose_vector::ScanAggOp;
    use goose_vector::ScanAggSpec;
    use goose_vector::ScanAggStateKind;
    use goose_vector::ScanPlanRequest;

    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("price", DataType::Decimal(9, 2), true),
        Field::new("qty", DataType::Decimal(18, 3), true),
        Field::new("blob", DataType::Utf8, false),
    ]);
    let rows = [
        [
            ScalarValue::Int64(1),
            ScalarValue::Decimal128(1_250, 9, 2),
            ScalarValue::Decimal128(3_000, 18, 3),
        ],
        [
            ScalarValue::Int64(2),
            ScalarValue::Null(DataType::Decimal(9, 2)),
            ScalarValue::Decimal128(5_000, 18, 3),
        ],
        [
            ScalarValue::Int64(3),
            ScalarValue::Decimal128(-750, 9, 2),
            ScalarValue::Decimal128(-2_000, 18, 3),
        ],
        [
            ScalarValue::Int64(4),
            ScalarValue::Decimal128(999_999_999, 9, 2),
            ScalarValue::Null(DataType::Decimal(18, 3)),
        ],
        [
            ScalarValue::Int64(5),
            ScalarValue::Decimal128(500, 9, 2),
            ScalarValue::Decimal128(4_000, 18, 3),
        ],
        [
            ScalarValue::Int64(6),
            ScalarValue::Decimal128(-250, 9, 2),
            ScalarValue::Decimal128(1_000, 18, 3),
        ],
        [
            ScalarValue::Int64(7),
            ScalarValue::Null(DataType::Decimal(9, 2)),
            ScalarValue::Null(DataType::Decimal(18, 3)),
        ],
    ];
    // Two of these exceed the sub-block target, so the string pages are `SubBlocks`.
    let blobs: Vec<ScalarValue> = (0..rows.len())
        .map(|r| ScalarValue::Utf8(r.to_string().repeat(600_000)))
        .collect();
    let mut cols: Vec<Vec<ScalarValue>> = (0..3)
        .map(|c| rows.iter().map(|r| r[c].clone()).collect())
        .collect();
    cols.push(blobs.clone());

    let dir = TestDir::new("narrow-frame-dec");
    let path = dir.file("frame_decimal.goose");
    let opts = GooseWriteOptions {
        column_options: BTreeMap::from([
            ("price".into(), column_option(Some(encoding), Some("lz4"))),
            ("qty".into(), column_option(Some(encoding), Some("none"))),
        ]),
        stripe_rows: Some(3),
        page_rows: Some(2),
        ..GooseWriteOptions::default()
    };
    let mut writer =
        GooseFileWriter::create_with_options(&path, &schema, opts, &[], SinkWriteMode::Overwrite)
            .unwrap();
    writer.write_batch(&batch(&schema, &cols)).unwrap();
    writer.finish().unwrap();

    let bytes = std::fs::read(&path).unwrap();
    let local_file =
        GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap();
    let mem_file = GooseFile::open_with_store(
        "memory/frame_dec.goose",
        MemoryStore::with("memory/frame_dec.goose", &bytes),
    )
    .unwrap();

    for source in [local_file.open_table("t"), mem_file.open_table("t")] {
        // 1. Narrow decimal outputs (unfiltered + sparse filtered).
        let (morsels, _) = source
            .plan_morsels(ScanPlanRequest::new(None, &[], 1_024))
            .unwrap();
        let mut got_prices = Vec::new();
        let mut got_qtys = Vec::new();
        let mut got_blobs = Vec::new();
        for m in &morsels {
            let narrowed = m.with_narrow_decimal_outputs(&[1, 2]).unwrap();
            for b in source.read_morsel(&narrowed, 16).unwrap() {
                for r in b.active_indices() {
                    let row = b.get_row(r);
                    got_prices.push(row[1].clone());
                    got_qtys.push(row[2].clone());
                    got_blobs.push(row[3].clone());
                }
            }
        }
        assert_eq!(
            got_prices,
            vec![
                ScalarValue::Int64(1_250),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(-750),
                ScalarValue::Int64(999_999_999),
                ScalarValue::Int64(500),
                ScalarValue::Int64(-250),
                ScalarValue::Null(DataType::Int64),
            ]
        );
        assert_eq!(
            got_qtys,
            vec![
                ScalarValue::Int64(3_000),
                ScalarValue::Int64(5_000),
                ScalarValue::Int64(-2_000),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(4_000),
                ScalarValue::Int64(1_000),
                ScalarValue::Null(DataType::Int64),
            ]
        );
        assert_eq!(got_blobs, blobs);

        // Sparse filter selecting only id = 5 (tests selective narrow decimal decode).
        let filter = goose_ir::col("id").eq(Expr::Literal(ScalarValue::Int64(5)));
        let (fmorsels, _) = source
            .plan_morsels(ScanPlanRequest::new(
                Some(&[1, 2]),
                std::slice::from_ref(&filter),
                1_024,
            ))
            .unwrap();
        let mut sparse_rows = Vec::new();
        for m in &fmorsels {
            let narrowed = m.with_narrow_decimal_outputs(&[0, 1]).unwrap();
            for b in source.read_morsel(&narrowed, 16).unwrap() {
                for r in b.active_indices() {
                    sparse_rows.push(b.get_row(r));
                }
            }
        }
        assert_eq!(
            sparse_rows,
            vec![vec![ScalarValue::Int64(500), ScalarValue::Int64(4_000)]]
        );

        // 2. Pushed aggregates (SumCol, MinCol, MaxCol, SumAdjustedProduct) over narrow decimals.
        let specs = vec![
            ScanAggSpec {
                op: ScanAggOp::CountStar,
                state_kind: ScanAggStateKind::CountI64,
            },
            ScanAggSpec {
                op: ScanAggOp::SumCol { output_slot: 1 },
                state_kind: ScanAggStateKind::DecimalSum1 {
                    precision: 38,
                    scale: 2,
                },
            },
            ScanAggSpec {
                op: ScanAggOp::MinCol { output_slot: 1 },
                state_kind: ScanAggStateKind::MinMaxScalar {
                    output_type: DataType::Decimal(9, 2),
                },
            },
            ScanAggSpec {
                op: ScanAggOp::MaxCol { output_slot: 1 },
                state_kind: ScanAggStateKind::MinMaxScalar {
                    output_type: DataType::Decimal(9, 2),
                },
            },
            ScanAggSpec {
                op: ScanAggOp::SumAdjustedProduct {
                    left_slot: 1,
                    right_slot: 2,
                    right_adj: Some((ScanAggAdjOp::Add, 100)),
                },
                state_kind: ScanAggStateKind::WideDecimalSum3 { scale: 0 },
            },
        ];
        let partial_schema = Arc::new(Schema::new(vec![
            Field::new("cnt", DataType::Int64, false),
            Field::new("sum_p", DataType::Decimal(38, 2), true),
            Field::new("min_p", DataType::Decimal(9, 2), true),
            Field::new("max_p", DataType::Decimal(9, 2), true),
            Field::new("prod_cnt", DataType::Int64, false),
            Field::new("prod_lo", DataType::Decimal(38, 0), false),
            Field::new("prod_hi", DataType::Decimal(38, 0), false),
        ]));
        let (amorsels, _) = source
            .plan_morsels(ScanPlanRequest::new(Some(&[0, 1, 2]), &[], 1_024))
            .unwrap();
        let (mut cnt, mut sum_p, mut min_p, mut max_p, mut prod_cnt, mut prod_sum) =
            (0i64, 0i128, None::<i128>, None::<i128>, 0i64, 0i128);
        for m in &amorsels {
            let pushed = m
                .with_pushed_aggregates(&specs, Arc::clone(&partial_schema))
                .unwrap();
            for b in source.read_morsel(&pushed, 16).unwrap() {
                for r in b.active_indices() {
                    let row = b.get_row(r);
                    if let ScalarValue::Int64(c) = row[0] {
                        cnt += c;
                    }
                    if let ScalarValue::Decimal128(s, _, _) = row[1] {
                        sum_p += s;
                    }
                    if let ScalarValue::Decimal128(v, _, _) = row[2] {
                        min_p = Some(min_p.map_or(v, |cur| cur.min(v)));
                    }
                    if let ScalarValue::Decimal128(v, _, _) = row[3] {
                        max_p = Some(max_p.map_or(v, |cur| cur.max(v)));
                    }
                    if let ScalarValue::Int64(pc) = row[4] {
                        prod_cnt += pc;
                    }
                    if let (ScalarValue::Decimal128(lo, _, _), ScalarValue::Decimal128(hi, _, _)) =
                        (&row[5], &row[6])
                    {
                        prod_sum += hi * 10_000_000_000_000_000_000i128 + lo;
                    }
                }
            }
        }
        assert_eq!(cnt, 7);
        assert_eq!(sum_p, 1_250 - 750 + 999_999_999 + 500 - 250);
        assert_eq!(min_p, Some(-750));
        assert_eq!(max_p, Some(999_999_999));
        assert_eq!(prod_cnt, 4);
        assert_eq!(
            prod_sum,
            1_250 * 3_100 + (-750) * (-1_900) + 500 * 4_100 + (-250) * 1_100
        );
    }
}

#[test]
fn goose_format_differential_and_corruption_fuzzer() {
    differential_fuzzer::run_all();
}
