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

//! Native `.goose` file decoding: header, footer, stripes, page indexes, pages, and
//! statistics, through both the local-file and the object-store readers.
//!
//! Nearly every byte of a `.goose` file is covered by a CRC32, so plain byte mutations stop at the
//! first checksum. Inputs are therefore applied as edits to a valid seed file whose checksums are
//! then re-sealed with [`reseal_trailer_checksums`], so the edited bytes reach the decoders behind
//! them.

use std::path::Path;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_io::IoError;
use goose_io::SimulatedObjectStore;
use goose_io::SimulatedObjectStoreConfig;
use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::GooseFile;
use goose_lakehouse::GooseWriteOptions;
use goose_lakehouse::goose_format::file::DEFAULT_TAIL_READ_BYTES;
use goose_lakehouse::goose_format::file::FileHeader;
use goose_lakehouse::goose_format::file::reseal_trailer_checksums;
use goose_lakehouse::sink::SinkWriteMode;
use goose_vector::RowVector;
use goose_vector::ScanPlanRequest;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::ResultPolicy;
use crate::comparison::compare_rows;
use crate::fixtures::TestDir;

/// Rows per seed table: page data dominates the file, so most edits land in pages and their
/// indexes rather than in the catalog.
const SEED_ROWS: usize = 2000;
/// Morsels read per table, bounding work when a corrupt catalog declares many stripes.
const MAX_MORSELS: usize = 16;
const BATCH_ROWS: usize = 1024;
const MAGIC: &[u8] = b"GOOSEDB1";
/// An edit is a little-endian `u32` position followed by an XOR mask.
const EDIT_BYTES: usize = 5;
const MAX_EDITS: usize = 64;

/// How far one input got through the reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Depth {
    /// No root, catalog, or table decoded.
    Rejected,
    /// The footer decoded but no pages were read successfully.
    Opened,
    /// At least one morsel was read, decoding page indexes and pages.
    Scanned,
}

/// Decodes one input; see [`decode_depth`].
pub fn fuzz_once(data: &[u8]) {
    decode_depth(data);
}

/// Reads one input and reports the deepest stage it reached.
///
/// An input that starts with the file magic is a whole file. It is read as is, which exercises
/// checksum rejection, and again after its checksums are re-sealed. Any other input is a list of
/// edits to the seed file: each 5-byte record XORs its mask into the byte at its position modulo
/// the file length. The edited file is re-sealed and read.
pub fn decode_depth(data: &[u8]) -> Depth {
    let dir = TestDir::new("fuzz-goose");
    let (raw, image) = if data.starts_with(MAGIC) {
        (read_image(&dir.join("raw.goose"), data), data.to_vec())
    } else {
        (Depth::Rejected, apply_edits(seed_file(), data))
    };
    let sealed = reseal_trailer_checksums(&image).map_or(Depth::Rejected, |sealed| {
        read_image(&dir.join("sealed.goose"), &sealed)
    });
    raw.max(sealed)
}

fn apply_edits(seed: &[u8], edits: &[u8]) -> Vec<u8> {
    let mut image = seed.to_vec();
    for edit in edits.as_chunks::<EDIT_BYTES>().0.iter().take(MAX_EDITS) {
        let [a, b, c, d, mask] = *edit;
        let position = u32::from_le_bytes([a, b, c, d]);
        let at = position as usize % image.len();
        image[at] ^= mask;
    }
    image
}

/// Compare both readers at open and at each scan, including failures.
fn read_image(path: &Path, bytes: &[u8]) -> Depth {
    std::fs::write(path, bytes).expect("write fuzz input");
    let location = path.to_string_lossy();
    let local = GooseFile::open_location(&location, StorageCredentials::default());
    let store = Arc::new(SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        ttfb_ms: 0.0,
        ttfb_jitter_ms: 0.0,
        per_stream_mb_s: 0.0,
        total_bandwidth_mb_s: 0.0,
        ..SimulatedObjectStoreConfig::default()
    }));
    let remote = GooseFile::open_with_store(&location, store);
    // A suffix GET omits the front header of large objects.
    if bytes.len() as u64 > DEFAULT_TAIL_READ_BYTES && FileHeader::decode(bytes).is_err() {
        assert_eq!(local.err().unwrap().code, ErrorCode::DataCorruption);
        if let Err(error) = remote {
            assert_ne!(error.code, ErrorCode::Internal, "{error}");
        }
        return Depth::Rejected;
    }
    let Some((local, remote)) = paired(local, remote) else {
        return Depth::Rejected;
    };
    assert_eq!(local.schema(), remote.schema());
    let schema = local.schema();
    let mut depth = Depth::Opened;
    let Some((local, remote)) = paired(prepare(&local), prepare(&remote)) else {
        return depth;
    };
    let mut scan = |request: ScanPlanRequest<'_>| {
        let (left, right) = paired(
            read_rows(&local, request, &mut depth),
            read_rows(&remote, request, &mut depth),
        )?;
        compare_rows(&left, &right, &ResultPolicy::ordered().bitwise())
            .unwrap_or_else(|err| panic!("{err}"));
        Some(left)
    };
    let full = scan(ScanPlanRequest::new(None, &[], BATCH_ROWS));
    if let Some(field) = schema.fields.first()
        && field.data_type == DataType::Int64
    {
        let cutoff = SEED_ROWS as i64 / 2;
        let filter = goose_ir::col(&field.name).gt(Expr::Literal(ScalarValue::Int64(cutoff)));
        let projected = scan(ScanPlanRequest::new(Some(&[0]), &[filter], BATCH_ROWS));
        if let (Some(rows), Some(actual)) = (full, projected) {
            let expected: Vec<_> = rows
                .into_iter()
                .filter(|row| matches!(row[0], ScalarValue::Int64(id) if id > cutoff))
                .map(|row| vec![row[0].clone()])
                .collect();
            compare_rows(&expected, &actual, &ResultPolicy::unordered())
                .unwrap_or_else(|err| panic!("{err}"));
        }
    }
    depth
}

fn paired<T>(local: exn::Result<T, IoError>, remote: exn::Result<T, IoError>) -> Option<(T, T)> {
    match (local, remote) {
        (Ok(left), Ok(right)) => Some((left, right)),
        (Err(left), Err(right)) => {
            // Short reads of corrupt spans can surface at either I/O layer.
            let class = |error: &IoError| match error.code {
                ErrorCode::Transport => ErrorCode::DataCorruption,
                ErrorCode::Internal => panic!("{error}"),
                code => code,
            };
            assert_eq!(class(&left), class(&right), "{left} vs {right}");
            None
        }
        (Err(error), Ok(_)) => panic!("only local failed: {error}"),
        (Ok(_), Err(error)) => panic!("only remote failed: {error}"),
    }
}

fn prepare(file: &GooseFile) -> exn::Result<goose_lakehouse::GooseTableSource, IoError> {
    let _ = file.sort_keys();
    let _ = file.page_index_bytes();
    let source = file.open_table("seed");
    assert_eq!(source.schema(), file.schema());
    source.prepare_statistics()?;
    let _ = source.estimated_row_count();
    for field in &file.schema().fields {
        let _ = source.column_stats(&field.name);
        let _ = source.integer_bounds(&field.name);
        let _ = source.distinct_estimate(&field.name);
    }
    Ok(source)
}

fn read_rows(
    source: &dyn TableSource,
    request: ScanPlanRequest<'_>,
    depth: &mut Depth,
) -> exn::Result<Vec<Vec<ScalarValue>>, IoError> {
    let (morsels, _) = source.plan_morsels(request)?;
    let width = request
        .projection
        .map_or(source.schema().len(), <[usize]>::len);
    let mut rows = Vec::new();
    for morsel in morsels.iter().take(MAX_MORSELS) {
        for batch in source.read_morsel(morsel, BATCH_ROWS)? {
            assert_eq!(batch.columns.len(), width);
            if width > 0 && batch.active_rows() > 0 {
                *depth = Depth::Scanned;
            }
            rows.extend(batch.active_indices().map(|row| batch.get_row(row)));
        }
    }
    // Pruning can change which stripes fall in a bounded prefix.
    if morsels.len() > MAX_MORSELS {
        exn::bail!(IoError::overflow("fuzz scan exceeds morsel budget"));
    }
    Ok(rows)
}

fn seed_file() -> &'static [u8] {
    static SEED: OnceLock<Vec<u8>> = OnceLock::new();
    SEED.get_or_init(|| {
        let dir = TestDir::new("fuzz-goose-seed");
        let path = dir.join("seed.goose");
        let (schema, batch) = seed_batch(SEED_ROWS);
        GooseFile::write_batches(
            &path,
            &schema,
            &[batch.clone(), batch.slice(0, 64)],
            GooseWriteOptions::default(),
            SinkWriteMode::Overwrite,
        )
        .expect("write seed file");
        std::fs::read(&path).expect("read seed file")
    })
}

/// The whole seed file, its truncated first half, and edit lists spread across the file.
pub fn corpus() -> Vec<Vec<u8>> {
    let seed = seed_file();
    let mut corpus = vec![seed.to_vec(), seed[..seed.len() / 2].to_vec()];
    for script in 0..12u32 {
        let edits = (0..1 + script % 4).flat_map(|edit| {
            let position = (script * 7919 + edit * 104_729).wrapping_mul(2_654_435_761);
            let mut record = position.to_le_bytes().to_vec();
            record.push(1 << ((script + edit) % 8));
            record
        });
        corpus.push(edits.collect());
    }
    corpus
}

/// Nullable columns of the types the native file and wire chunk encoders specialize.
pub(crate) fn seed_batch(rows: usize) -> (Schema, RowVector) {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("small", DataType::Int8, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("score", DataType::Float64, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new("day", DataType::Date32, true),
        Field::new("amount", DataType::Decimal(18, 2), true),
    ]);
    let rows = 0..rows as i64;
    let nullable = |row: i64, data_type: DataType, value: ScalarValue| {
        if row % 7 == 3 {
            ScalarValue::Null(data_type)
        } else {
            value
        }
    };
    let columns: [(DataType, Vec<ScalarValue>); 7] = [
        (
            DataType::Int64,
            rows.clone().map(ScalarValue::Int64).collect(),
        ),
        (
            DataType::Int8,
            rows.clone()
                .map(|r| nullable(r, DataType::Int8, ScalarValue::Int8((r % 256 - 128) as i8)))
                .collect(),
        ),
        (
            DataType::Utf8,
            rows.clone()
                .map(|r| {
                    let text = ["héllo", "日本語", "", "goose"][(r % 4) as usize];
                    nullable(
                        r,
                        DataType::Utf8,
                        ScalarValue::Utf8(format!("{text}{}", r % 10)),
                    )
                })
                .collect(),
        ),
        (
            DataType::Float64,
            rows.clone()
                .map(|r| {
                    let value = [f64::NAN, -0.0, f64::INFINITY, r as f64 / 3.0][(r % 4) as usize];
                    nullable(r, DataType::Float64, ScalarValue::Float64(value))
                })
                .collect(),
        ),
        (
            DataType::Boolean,
            rows.clone()
                .map(|r| nullable(r, DataType::Boolean, ScalarValue::Boolean(r % 3 == 0)))
                .collect(),
        ),
        (
            DataType::Date32,
            rows.clone()
                .map(|r| {
                    nullable(
                        r,
                        DataType::Date32,
                        ScalarValue::Date32(r as i32 * 97 - 10_000),
                    )
                })
                .collect(),
        ),
        (
            DataType::Decimal(18, 2),
            rows.map(|r| {
                nullable(
                    r,
                    DataType::Decimal(18, 2),
                    ScalarValue::Decimal128(i128::from(r) * 12_345 - 1_000_000, 18, 2),
                )
            })
            .collect(),
        ),
    ];
    let vectors = columns
        .iter()
        .map(|(data_type, values)| Vector::from_scalars(data_type, values).expect("seed column"))
        .collect();
    let batch = RowVector::new(Arc::new(schema.clone()), vectors).expect("seed batch");
    (schema, batch)
}
