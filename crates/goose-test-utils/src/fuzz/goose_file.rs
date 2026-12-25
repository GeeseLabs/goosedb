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

//! Native `.goose` file decoding: superblock slots, catalog, stripes, page indexes, pages, and
//! statistics, through both the local-file and the object-store readers.
//!
//! Nearly every byte of a `.goose` file is covered by a CRC32, so plain byte mutations stop at the
//! first checksum. Inputs are therefore applied as edits to a valid seed file whose checksums are
//! then re-sealed with [`reseal_trailer_checksums`], so the edited bytes reach the decoders behind
//! them.

use std::path::Path;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_io::GooseFile;
use goose_io::GooseWriteOptions;
use goose_io::IoError;
use goose_io::SimulatedObjectStore;
use goose_io::SimulatedObjectStoreConfig;
use goose_io::credentials::StorageCredentials;
use goose_io::goose_format::file::reseal_trailer_checksums;
use goose_io::sink::SinkWriteMode;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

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
    /// The catalog decoded but no morsel was planned.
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

/// Reads the image through the local-file reader and through the object-store reader, which
/// locates the committed root from the file tail instead of the header slots.
fn read_image(path: &Path, bytes: &[u8]) -> Depth {
    std::fs::write(path, bytes).expect("write fuzz input");
    let location = path.to_string_lossy();
    let local = read_all(GooseFile::open_location(
        &location,
        StorageCredentials::default(),
    ));
    let store = Arc::new(SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        ttfb_ms: 0.0,
        ttfb_jitter_ms: 0.0,
        per_stream_mb_s: 0.0,
        total_bandwidth_mb_s: 0.0,
        ..SimulatedObjectStoreConfig::default()
    }));
    let remote = read_all(GooseFile::open_with_store(&location, store));
    local.max(remote)
}

fn read_all(file: exn::Result<GooseFile, IoError>) -> Depth {
    let Ok(file) = file else {
        return Depth::Rejected;
    };
    let schema = file.schema().clone();
    let _ = file.sort_keys();
    let _ = file.page_index_bytes();
    let mut depth = Depth::Opened;
    let source = file.open_table("seed");
    assert_eq!(source.schema(), &schema);
    let _ = source.prepare_statistics();
    let _ = source.estimated_row_count();
    for field in &schema.fields {
        let _ = source.column_stats(&field.name);
        let _ = source.integer_bounds(&field.name);
        let _ = source.distinct_estimate(&field.name);
    }
    if let Ok((morsels, _)) =
        source.plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], BATCH_ROWS))
    {
        for morsel in morsels.iter().take(MAX_MORSELS) {
            depth = Depth::Scanned;
            if let Ok(batches) = source.read_morsel(morsel, BATCH_ROWS) {
                for batch in batches {
                    assert_eq!(batch.columns.len(), schema.len());
                    for row in batch.active_indices().take(4) {
                        let _ = batch.get_row(row);
                    }
                }
            }
        }
    }
    // A projected scan with a pushed-down filter takes the page-pruning and selective
    // decoding paths.
    if !schema.fields.is_empty() && schema.fields[0].data_type == DataType::Int64 {
        let filter = goose_ir::col(&schema.fields[0].name)
            .gt(Expr::Literal(ScalarValue::Int64(SEED_ROWS as i64 / 2)));
        if let Ok((morsels, _)) = source.plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[0]),
            std::slice::from_ref(&filter),
            BATCH_ROWS,
        )) {
            for morsel in morsels.iter().take(MAX_MORSELS) {
                let _ = source.read_morsel(morsel, BATCH_ROWS);
            }
        }
    }
    depth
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
pub(super) fn seed_batch(rows: usize) -> (Schema, RowVector) {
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
