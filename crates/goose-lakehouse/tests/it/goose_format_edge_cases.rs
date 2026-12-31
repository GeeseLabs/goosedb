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

//! Edge cases for the native `.goose` container through its public API: exact round trips
//! across encodings, codecs and data shapes, sound stripe and page pruning, clean errors for
//! corrupted or truncated files, and atomic replacement on failed writes.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_format::file::FILE_HEADER_BYTES;
use goose_format::file::FILE_TRAILER_BYTES;
use goose_format::file::FILE_VERSION;
use goose_format::file::FileTrailer;
use goose_format::test_utils::DATA_START;
use goose_io::IoError;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::is_not_null;
use goose_ir::is_null;
use goose_ir::lit;
use goose_lakehouse::GooseColumnWriteOptions;
use goose_lakehouse::GooseFile;
use goose_lakehouse::GooseFileWriter;
use goose_lakehouse::GooseTableSource;
use goose_lakehouse::GooseWriteOptions;
use goose_lakehouse::SinkWriteMode;
use goose_vector::RowVector;
use goose_vector::Vector;

const TABLE: &str = "t";
const BATCH_ROWS: usize = 65_536;

/// Removes its directory when the test exits, including after a panic.
struct Scratch(PathBuf);

impl Scratch {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "goose-native-edge-{label}-{}",
            goose_io::new_run_id()
        ));
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn file(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    fn leftover_staging_files(&self) -> Vec<String> {
        fs::read_dir(&self.0)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with(".goose-tmp-"))
            .collect()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn schema_of(fields: &[(&str, DataType)]) -> Schema {
    Schema::new(
        fields
            .iter()
            .map(|(name, ty)| Field::new(*name, ty.clone(), true))
            .collect(),
    )
}

fn batch(schema: &Schema, columns: &[Vec<ScalarValue>]) -> RowVector {
    let vectors = schema
        .fields
        .iter()
        .zip(columns)
        .map(|(f, values)| Vector::from_scalars(&f.data_type, values).unwrap())
        .collect();
    RowVector::new(Arc::new(schema.clone()), vectors).unwrap()
}

/// Writes one immutable v3 `.goose` file through the streaming writer.
fn write_file(path: &Path, schema: &Schema, batches: &[RowVector], options: GooseWriteOptions) {
    let mut writer = GooseFileWriter::create(path, schema, options).unwrap();
    for b in batches {
        writer.write_batch(b).unwrap();
    }
    writer.finish().unwrap();
}

fn open(path: &Path) -> exn::Result<GooseTableSource, IoError> {
    Ok(
        GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default())?
            .open_table(TABLE),
    )
}

fn open_err(path: &Path, context: &str) -> exn::Exn<IoError> {
    match open(path) {
        Ok(_) => panic!("{context}: opened successfully"),
        Err(err) => err,
    }
}

fn read_rows(
    source: &GooseTableSource,
    projection: Option<&[usize]>,
    filters: &[Expr],
) -> exn::Result<Vec<Vec<ScalarValue>>, IoError> {
    let (morsels, _) = source.plan_morsels(goose_vector::ScanPlanRequest::new(
        projection, filters, BATCH_ROWS,
    ))?;
    let mut rows = Vec::new();
    for morsel in &morsels {
        for b in source.read_morsel(morsel, BATCH_ROWS)? {
            rows.extend(b.active_indices().map(|r| b.get_row(r)));
        }
    }
    Ok(rows)
}

fn rows_of(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    batches
        .iter()
        .flat_map(|b| b.active_indices().map(|r| b.get_row(r)).collect::<Vec<_>>())
        .collect()
}

/// A bit-exact rendering: `ScalarValue` equality treats `-0.0 == 0.0`, all NaNs as equal and
/// decimals of different scales as equal, which would hide storage-level corruption.
fn exact(row: &[ScalarValue]) -> Vec<String> {
    row.iter()
        .map(|v| match v {
            ScalarValue::Float32(f) => format!("f32:{:08x}", f.to_bits()),
            ScalarValue::Float64(f) => format!("f64:{:016x}", f.to_bits()),
            ScalarValue::Decimal128(v, p, s) => format!("dec({p},{s}):{v}"),
            other => format!("{other:?}"),
        })
        .collect()
}

fn exact_rows(rows: &[Vec<ScalarValue>]) -> Vec<Vec<String>> {
    rows.iter().map(|r| exact(r)).collect()
}

fn with_columns(
    options: &[(&str, Option<&str>, Option<&str>)],
) -> BTreeMap<String, GooseColumnWriteOptions> {
    options
        .iter()
        .map(|(name, encoding, compression)| {
            (
                (*name).to_owned(),
                GooseColumnWriteOptions {
                    encoding: encoding.map(str::to_owned),
                    compression: compression.map(str::to_owned),
                },
            )
        })
        .collect()
}

/// Extreme and awkward values for every native type, with a NULL row in between.
fn extremes() -> (Schema, Vec<Vec<ScalarValue>>) {
    let max38 = 10_i128.pow(38) - 1;
    let variant = |json: &str| ScalarValue::Variant(goose_ir::variant::parse_json(json).unwrap());
    let columns: Vec<(&str, DataType, Vec<ScalarValue>)> = vec![
        (
            "b",
            DataType::Boolean,
            vec![true.into(), false.into(), true.into(), false.into()],
        ),
        (
            "i8",
            DataType::Int8,
            vec![
                ScalarValue::Int8(i8::MIN),
                ScalarValue::Int8(i8::MAX),
                ScalarValue::Int8(0),
                ScalarValue::Int8(-1),
            ],
        ),
        (
            "i16",
            DataType::Int16,
            vec![
                ScalarValue::Int16(i16::MIN),
                ScalarValue::Int16(i16::MAX),
                ScalarValue::Int16(0),
                ScalarValue::Int16(-1),
            ],
        ),
        (
            "i32",
            DataType::Int32,
            vec![
                ScalarValue::Int32(i32::MIN),
                ScalarValue::Int32(i32::MAX),
                ScalarValue::Int32(0),
                ScalarValue::Int32(-1),
            ],
        ),
        (
            "i64",
            DataType::Int64,
            vec![
                ScalarValue::Int64(i64::MIN),
                ScalarValue::Int64(i64::MAX),
                ScalarValue::Int64(0),
                ScalarValue::Int64(-1),
            ],
        ),
        (
            "u8",
            DataType::UInt8,
            vec![
                ScalarValue::UInt8(u8::MAX),
                ScalarValue::UInt8(0),
                ScalarValue::UInt8(128),
                ScalarValue::UInt8(1),
            ],
        ),
        (
            "u16",
            DataType::UInt16,
            vec![
                ScalarValue::UInt16(u16::MAX),
                ScalarValue::UInt16(0),
                ScalarValue::UInt16(1 << 15),
                ScalarValue::UInt16(1),
            ],
        ),
        (
            "u32",
            DataType::UInt32,
            vec![
                ScalarValue::UInt32(u32::MAX),
                ScalarValue::UInt32(0),
                ScalarValue::UInt32(1 << 31),
                ScalarValue::UInt32(1),
            ],
        ),
        (
            "u64",
            DataType::UInt64,
            vec![
                ScalarValue::UInt64(u64::MAX),
                ScalarValue::UInt64(0),
                ScalarValue::UInt64(1 << 63),
                ScalarValue::UInt64(1),
            ],
        ),
        (
            "f32",
            DataType::Float32,
            vec![
                ScalarValue::Float32(f32::NAN),
                ScalarValue::Float32(-0.0),
                ScalarValue::Float32(f32::NEG_INFINITY),
                ScalarValue::Float32(f32::INFINITY),
            ],
        ),
        (
            "f64",
            DataType::Float64,
            vec![
                ScalarValue::Float64(-0.0),
                ScalarValue::Float64(f64::NAN),
                ScalarValue::Float64(f64::MIN_POSITIVE / 2.0),
                ScalarValue::Float64(f64::NEG_INFINITY),
            ],
        ),
        (
            "d38",
            DataType::Decimal(38, 10),
            vec![
                ScalarValue::Decimal128(max38, 38, 10),
                ScalarValue::Decimal128(-max38, 38, 10),
                ScalarValue::Decimal128(0, 38, 10),
                ScalarValue::Decimal128(-1, 38, 10),
            ],
        ),
        (
            "d5",
            DataType::Decimal(5, 2),
            vec![
                ScalarValue::Decimal128(-99_999, 5, 2),
                ScalarValue::Decimal128(99_999, 5, 2),
                ScalarValue::Decimal128(1, 5, 2),
                ScalarValue::Decimal128(-1, 5, 2),
            ],
        ),
        (
            "date",
            DataType::Date32,
            vec![
                ScalarValue::Date32(-719_162),
                ScalarValue::Date32(2_932_896),
                ScalarValue::Date32(-1),
                ScalarValue::Date32(0),
            ],
        ),
        (
            "ts",
            DataType::TimestampMicros,
            vec![
                ScalarValue::TimestampMicros(-62_135_596_800_000_000),
                ScalarValue::TimestampMicros(253_402_300_799_999_999),
                ScalarValue::TimestampMicros(-1),
                ScalarValue::TimestampMicros(0),
            ],
        ),
        (
            "s",
            DataType::Utf8,
            vec![
                ScalarValue::Utf8(String::new()),
                ScalarValue::Utf8("Ünïcødé 🦀 \u{10FFFF}".into()),
                ScalarValue::Utf8("\u{0}embedded nul".into()),
                ScalarValue::Utf8("x".repeat(300)),
            ],
        ),
        (
            "bin",
            DataType::Binary,
            vec![
                ScalarValue::Binary(Vec::new()),
                ScalarValue::Binary(vec![0xFF; 70]),
                ScalarValue::Binary(vec![0, 0, 0]),
                ScalarValue::Binary(vec![0x80, 0x7F]),
            ],
        ),
        (
            "v",
            DataType::Variant,
            vec![
                variant(r#"{"a":[1,null,"x"]}"#),
                variant("null"),
                variant("-1.5e300"),
                variant(r#""""#),
            ],
        ),
        (
            "n",
            DataType::Null,
            vec![ScalarValue::Null(DataType::Null); 4],
        ),
    ];
    let schema = Schema::new(
        columns
            .iter()
            .map(|(name, ty, _)| Field::new(*name, ty.clone(), true))
            .collect(),
    );
    let data = columns
        .into_iter()
        .map(|(_, ty, mut values)| {
            // A NULL between the extremes exercises validity handling in every encoding.
            values.insert(2, ScalarValue::Null(ty));
            values
        })
        .collect();
    (schema, data)
}

mod round_trips {
    //! Every value must read back bit-exactly, whatever encoding, codec and layout wrote it.

    use super::*;

    fn assert_round_trip(label: &str, options: GooseWriteOptions) {
        let dir = Scratch::new("roundtrip");
        let path = dir.file("t.goose");
        let (schema, columns) = extremes();
        let data = batch(&schema, &columns);
        // Two copies make the second stripe identical in shape but not in position.
        write_file(&path, &schema, &[data.clone(), data.clone()], options);
        let source = open(&path).unwrap();
        let expected = exact_rows(&rows_of(&[data.clone(), data]));
        assert_eq!(
            exact_rows(&read_rows(&source, None, &[]).unwrap()),
            expected,
            "{label}"
        );
    }

    #[test]
    fn extremes_survive_every_codec_and_table_encoding() {
        for codec in ["none", "lz4", "zstd", "snappy", "zstd(19)"] {
            for encoding in ["auto", "plain", "dictionary"] {
                let (schema, _) = extremes();
                let column_options: BTreeMap<String, GooseColumnWriteOptions> = schema
                    .fields
                    .iter()
                    .filter(|f| {
                        encoding != "dictionary"
                            || !matches!(f.data_type, DataType::Null | DataType::Variant)
                    })
                    .map(|f| {
                        (
                            f.name.clone(),
                            GooseColumnWriteOptions {
                                encoding: Some(encoding.into()),
                                compression: Some(codec.into()),
                            },
                        )
                    })
                    .collect();
                for (stripe_rows, page_rows) in
                    [(None, None), (Some(3), Some(2)), (Some(5), Some(1))]
                {
                    assert_round_trip(
                        &format!("{codec}/{encoding}/{stripe_rows:?}/{page_rows:?}"),
                        GooseWriteOptions {
                            column_options: column_options.clone(),
                            stripe_rows,
                            page_rows,
                            ..GooseWriteOptions::default()
                        },
                    );
                }
            }
        }
    }

    #[test]
    fn extremes_survive_physical_encodings_on_compatible_columns() {
        // Integer encodings apply to types stored as physical Int64; frame-of-reference also
        // covers UInt64, and byte-stream splitting covers every fixed-width numeric type.
        let int64_backed = [
            "i8", "i16", "i32", "i64", "u8", "u16", "u32", "date", "ts", "d5",
        ];
        let with = |extra: &[&'static str]| -> Vec<&str> {
            int64_backed.iter().chain(extra).copied().collect()
        };
        let cases: Vec<(&str, Vec<&str>)> = vec![
            ("for", with(&["u64"])),
            ("delta", with(&[])),
            ("rle", with(&[])),
            ("byte_stream_split", with(&["u64", "f32", "f64", "d38"])),
        ];
        for (encoding, columns) in cases {
            for codec in [None, Some("none"), Some("lz4"), Some("zstd")] {
                let options: Vec<_> = columns
                    .iter()
                    .map(|c| (*c, Some(encoding), codec))
                    .collect();
                for (stripe_rows, page_rows) in [(None, None), (Some(3), Some(2))] {
                    assert_round_trip(
                        &format!("{encoding}/{codec:?}/{stripe_rows:?}"),
                        GooseWriteOptions {
                            column_options: with_columns(&options),
                            stripe_rows,
                            page_rows,
                            ..GooseWriteOptions::default()
                        },
                    );
                }
            }
        }
    }

    #[test]
    fn null_free_stripes_cut_from_a_nullable_batch_round_trip_in_explicit_encodings() {
        // Stripes are slices of the written batch and keep its validity bitmap, so the stripes
        // after the NULL carry a bitmap with every bit set.
        let dir = Scratch::new("validity");
        let path = dir.file("t.goose");
        let schema = schema_of(&[
            ("i", DataType::Int64),
            ("d", DataType::Date32),
            ("u", DataType::UInt16),
            ("f", DataType::Float64),
            ("dec", DataType::Decimal(12, 2)),
        ]);
        let rows = 6;
        let column = |ty: DataType, value: fn(i64) -> ScalarValue| -> Vec<ScalarValue> {
            (0..rows)
                .map(|i| {
                    if i == 1 {
                        ScalarValue::Null(ty.clone())
                    } else {
                        value(i)
                    }
                })
                .collect()
        };
        let data = batch(
            &schema,
            &[
                column(DataType::Int64, |i| ScalarValue::Int64(i * 1_000 - 2_000)),
                column(DataType::Date32, |i| ScalarValue::Date32(i as i32 - 3)),
                column(DataType::UInt16, |i| ScalarValue::UInt16(i as u16 * 999)),
                column(DataType::Float64, |i| ScalarValue::Float64(i as f64 - 0.5)),
                column(DataType::Decimal(12, 2), |i| {
                    ScalarValue::Decimal128(i128::from(i) - 4, 12, 2)
                }),
            ],
        );
        write_file(
            &path,
            &schema,
            std::slice::from_ref(&data),
            GooseWriteOptions {
                stripe_rows: Some(2),
                column_options: with_columns(&[
                    ("i", Some("for"), Some("snappy")),
                    ("d", Some("delta"), Some("snappy")),
                    ("u", Some("byte_stream_split"), None),
                    ("f", Some("byte_stream_split"), Some("lz4")),
                    ("dec", Some("byte_stream_split"), Some("zstd")),
                ]),
                ..GooseWriteOptions::default()
            },
        );
        let source = open(&path).unwrap();
        assert_eq!(
            exact_rows(&read_rows(&source, None, &[]).unwrap()),
            exact_rows(&rows_of(&[data]))
        );
    }

    #[test]
    fn every_profile_round_trips_extremes() {
        for profile in [
            goose_io::EncoderProfile::FastQuery,
            goose_io::EncoderProfile::Balanced,
            goose_io::EncoderProfile::CompactArchive,
        ] {
            assert_round_trip(
                &format!("{profile:?}"),
                GooseWriteOptions {
                    profile,
                    page_rows: Some(2),
                    ..GooseWriteOptions::default()
                },
            );
        }
    }

    #[test]
    fn large_columns_cross_page_and_stripe_boundaries_with_mixed_distributions() {
        let dir = Scratch::new("mixed");
        let path = dir.file("t.goose");
        let schema = schema_of(&[
            ("seq", DataType::Int64),
            ("constant", DataType::Utf8),
            ("sparse", DataType::Float64),
            ("lowcard", DataType::Utf8),
            ("wide", DataType::UInt64),
            ("dec", DataType::Decimal(38, 0)),
        ]);
        let rows = 20_000usize;
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let columns = vec![
            (0..rows)
                .map(|i| ScalarValue::Int64(i as i64 - 10_000))
                .collect(),
            vec![ScalarValue::Utf8("same".into()); rows],
            (0..rows)
                .map(|i| {
                    if i % 97 == 0 {
                        ScalarValue::Float64(f64::from_bits(next()))
                    } else {
                        ScalarValue::Null(DataType::Float64)
                    }
                })
                .collect(),
            (0..rows)
                .map(|i| ScalarValue::Utf8(["αβγ", "", "dé", "🦀🦀"][i % 4].into()))
                .collect(),
            (0..rows).map(|_| ScalarValue::UInt64(next())).collect(),
            (0..rows)
                .map(|i| ScalarValue::Decimal128(i128::from(next()) * (i as i128 - 9_000), 38, 0))
                .collect(),
        ];
        let data = batch(&schema, &columns);
        // Flushing each half as its own stripe gives each stripe independent encoding decisions.
        let halves = [data.slice(0, 7_000), data.slice(7_000, 13_000)];
        let mut writer =
            GooseFileWriter::create(&path, &schema, GooseWriteOptions::default()).unwrap();
        for half in &halves {
            writer.write_batch(half).unwrap();
            writer.flush_stripe().unwrap();
        }
        writer.finish().unwrap();
        let source = open(&path).unwrap();
        assert_eq!(
            exact_rows(&read_rows(&source, None, &[]).unwrap()),
            exact_rows(&rows_of(&[data]))
        );
    }
}

mod shapes {
    //! Zero, one and all-NULL rows, wide tables, empty and reordered projections.

    use super::*;

    #[test]
    fn empty_table_scans_and_counts_zero_rows() {
        let dir = Scratch::new("empty");
        let path = dir.file("t.goose");
        let (schema, _) = extremes();
        write_file(&path, &schema, &[], GooseWriteOptions::default());
        let source = open(&path).unwrap();
        assert!(read_rows(&source, None, &[]).unwrap().is_empty());
        assert!(read_rows(&source, Some(&[]), &[]).unwrap().is_empty());
        let filter = binary(col("i64"), BinaryOp::Gt, lit(ScalarValue::Int64(0)));
        assert!(
            read_rows(&source, Some(&[4]), &[filter])
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn single_row_and_all_null_columns_round_trip_for_every_type() {
        let dir = Scratch::new("single");
        let (schema, columns) = extremes();
        for (label, data) in [
            (
                "one row",
                columns
                    .iter()
                    .map(|c| vec![c[0].clone()])
                    .collect::<Vec<_>>(),
            ),
            (
                "all null",
                columns.iter().map(|c| vec![c[2].clone(); 9_000]).collect(),
            ),
            (
                "one null",
                columns.iter().map(|c| vec![c[2].clone()]).collect(),
            ),
        ] {
            let path = dir.file(&format!("{}.goose", label.replace(' ', "-")));
            let data = batch(&schema, &data);
            write_file(
                &path,
                &schema,
                std::slice::from_ref(&data),
                GooseWriteOptions {
                    page_rows: Some(1_000),
                    ..GooseWriteOptions::default()
                },
            );
            let source = open(&path).unwrap();
            assert_eq!(
                exact_rows(&read_rows(&source, None, &[]).unwrap()),
                exact_rows(&rows_of(std::slice::from_ref(&data))),
                "{label}"
            );
            let all = read_rows(&source, Some(&[]), &[]).unwrap();
            assert_eq!(all.len(), data.num_rows, "{label}: COUNT(*) projection");
            assert!(
                all.iter().all(Vec::is_empty),
                "{label}: empty projection has no columns"
            );
        }
    }

    #[test]
    fn count_star_projection_matches_row_count_across_stripes() {
        let dir = Scratch::new("count");
        let path = dir.file("t.goose");
        let schema = schema_of(&[("k", DataType::Int64), ("s", DataType::Utf8)]);
        let rows = 10_001;
        let data = batch(
            &schema,
            &[
                (0..rows).map(|i| ScalarValue::Int64(i as i64)).collect(),
                (0..rows)
                    .map(|i| ScalarValue::Utf8(format!("row {i}")))
                    .collect(),
            ],
        );
        write_file(
            &path,
            &schema,
            &[data],
            GooseWriteOptions {
                stripe_rows: Some(1_000),
                page_rows: Some(128),
                ..GooseWriteOptions::default()
            },
        );
        let source = open(&path).unwrap();
        assert_eq!(read_rows(&source, Some(&[]), &[]).unwrap().len(), rows);
        let filter = binary(col("k"), BinaryOp::GtEq, lit(ScalarValue::Int64(9_990)));
        let filtered = read_rows(&source, Some(&[]), &[filter]).unwrap();
        assert!(
            (11..=1_001).contains(&filtered.len()),
            "a filtered COUNT(*) keeps every match and prunes non-matching stripes, got {}",
            filtered.len()
        );
    }

    #[test]
    fn reordered_projection_returns_columns_in_requested_order() {
        let dir = Scratch::new("projection");
        let path = dir.file("t.goose");
        let (schema, columns) = extremes();
        let data = batch(&schema, &columns);
        write_file(
            &path,
            &schema,
            std::slice::from_ref(&data),
            GooseWriteOptions::default(),
        );
        let source = open(&path).unwrap();
        let expected = rows_of(&[data]);
        let projection = [16usize, 0, 11, 4];
        let rows = read_rows(&source, Some(&projection), &[]).unwrap();
        let wanted: Vec<Vec<ScalarValue>> = expected
            .iter()
            .map(|r| projection.iter().map(|&c| r[c].clone()).collect())
            .collect();
        assert_eq!(exact_rows(&rows), exact_rows(&wanted));
    }

    #[test]
    fn wide_table_projects_its_last_column() {
        let dir = Scratch::new("wide");
        let path = dir.file("t.goose");
        let width = 400;
        let names: Vec<String> = (0..width).map(|i| format!("c{i}")).collect();
        let fields: Vec<(&str, DataType)> = names
            .iter()
            .enumerate()
            .map(|(i, n)| {
                (
                    n.as_str(),
                    if i % 2 == 0 {
                        DataType::Int32
                    } else {
                        DataType::Utf8
                    },
                )
            })
            .collect();
        let schema = schema_of(&fields);
        let columns: Vec<Vec<ScalarValue>> = (0..width)
            .map(|c| {
                (0..3)
                    .map(|r| {
                        if c % 2 == 0 {
                            ScalarValue::Int32((c * 10 + r) as i32)
                        } else {
                            ScalarValue::Utf8(format!("{c}:{r}"))
                        }
                    })
                    .collect()
            })
            .collect();
        let data = batch(&schema, &columns);
        write_file(
            &path,
            &schema,
            std::slice::from_ref(&data),
            GooseWriteOptions::default(),
        );
        let source = open(&path).unwrap();
        assert_eq!(read_rows(&source, None, &[]).unwrap(), rows_of(&[data]));
        assert_eq!(
            read_rows(&source, Some(&[width - 1]), &[]).unwrap(),
            (0..3)
                .map(|r| vec![ScalarValue::Utf8(format!("{}:{r}", width - 1))])
                .collect::<Vec<_>>()
        );
    }
}

mod pruning {
    //! Stripe and page statistics may skip only storage that provably holds no match.

    use std::cmp::Ordering;

    use super::*;

    const OPS: [BinaryOp; 6] = [
        BinaryOp::Eq,
        BinaryOp::NotEq,
        BinaryOp::Lt,
        BinaryOp::LtEq,
        BinaryOp::Gt,
        BinaryOp::GtEq,
    ];

    fn holds(op: BinaryOp, ord: Ordering) -> bool {
        match op {
            BinaryOp::Eq => ord.is_eq(),
            BinaryOp::NotEq => ord.is_ne(),
            BinaryOp::Lt => ord.is_lt(),
            BinaryOp::LtEq => ord.is_le(),
            BinaryOp::Gt => ord.is_gt(),
            BinaryOp::GtEq => ord.is_ge(),
            _ => unreachable!(),
        }
    }

    /// Every row whose value satisfies `value <op> literal` must survive the scan. NaN ordering
    /// is left out because SQL comparison semantics for NaN differ from storage order.
    fn assert_sound(
        source: &GooseTableSource,
        all: &[Vec<ScalarValue>],
        column: usize,
        literals: &[ScalarValue],
    ) {
        let name = &source.schema().fields[column].name;
        let is_nan = |v: &ScalarValue| {
            matches!(v, ScalarValue::Float32(f) if f.is_nan())
                || matches!(v, ScalarValue::Float64(f) if f.is_nan())
        };
        let key = |row: &Vec<ScalarValue>| exact(row);
        let mut checked = 0;
        for literal in literals {
            for op in OPS {
                let filter = binary(col(name.as_str()), op, lit(literal.clone()));
                let returned: Vec<Vec<String>> = read_rows(source, None, &[filter])
                    .unwrap()
                    .iter()
                    .map(key)
                    .collect();
                for row in all {
                    let value = &row[column];
                    if value.is_null() || is_nan(value) || is_nan(literal) {
                        continue;
                    }
                    if holds(op, value.cmp(literal)) {
                        checked += 1;
                        assert!(
                            returned.contains(&key(row)),
                            "{name} {op:?} {literal:?} dropped row {row:?}"
                        );
                    }
                }
            }
        }
        for filter in [is_null(col(name.as_str())), is_not_null(col(name.as_str()))] {
            let want_null = matches!(filter, Expr::IsNull(_));
            let returned: Vec<Vec<String>> = read_rows(source, None, std::slice::from_ref(&filter))
                .unwrap()
                .iter()
                .map(key)
                .collect();
            for row in all.iter().filter(|r| r[column].is_null() == want_null) {
                checked += 1;
                assert!(
                    returned.contains(&key(row)),
                    "{filter:?} dropped row {row:?}"
                );
            }
        }
        assert!(checked > 0, "{name}: no row was checked");
    }

    /// Each stripe holds a tight cluster of values so stripe and page bounds actually prune.
    fn clustered(values: &[ScalarValue], ty: &DataType) -> Vec<ScalarValue> {
        let mut out = Vec::new();
        for v in values {
            out.extend(std::iter::repeat_n(v.clone(), 3));
            out.push(ScalarValue::Null(ty.clone()));
        }
        out
    }

    #[test]
    fn no_matching_row_is_pruned_for_signed_unsigned_float_decimal_and_temporal_bounds() {
        let floats = [
            -0.0,
            0.0,
            f64::NAN,
            -1.5,
            f64::INFINITY,
            f64::NEG_INFINITY,
            2.5,
        ];
        let cases: Vec<(DataType, Vec<ScalarValue>, Vec<ScalarValue>)> = vec![
            (
                DataType::Int64,
                [i64::MIN, -5, -1, 0, 7, i64::MAX]
                    .map(ScalarValue::Int64)
                    .to_vec(),
                [i64::MIN, -6, -5, -2, 0, 6, 8, i64::MAX]
                    .map(ScalarValue::Int64)
                    .to_vec(),
            ),
            (
                DataType::Int8,
                [i8::MIN, -1, 0, i8::MAX].map(ScalarValue::Int8).to_vec(),
                [i8::MIN, -2, 0, 1, i8::MAX].map(ScalarValue::Int8).to_vec(),
            ),
            (
                DataType::UInt64,
                [0, 1, 1 << 63, u64::MAX - 1, u64::MAX]
                    .map(ScalarValue::UInt64)
                    .to_vec(),
                [0, 2, (1 << 63) - 1, 1 << 63, (1 << 63) + 1, u64::MAX]
                    .map(ScalarValue::UInt64)
                    .to_vec(),
            ),
            (
                DataType::UInt32,
                [0, 1 << 31, u32::MAX].map(ScalarValue::UInt32).to_vec(),
                [0, (1 << 31) - 1, 1 << 31, u32::MAX]
                    .map(ScalarValue::UInt32)
                    .to_vec(),
            ),
            (
                DataType::Float64,
                floats.map(ScalarValue::Float64).to_vec(),
                [-0.0, 0.0, -1.5, -1.0, 3.0, f64::INFINITY, f64::NEG_INFINITY]
                    .map(ScalarValue::Float64)
                    .to_vec(),
            ),
            (
                DataType::Float32,
                floats.map(|f| ScalarValue::Float32(f as f32)).to_vec(),
                [-0.0f32, 0.0, -1.5, 2.5, f32::INFINITY]
                    .map(ScalarValue::Float32)
                    .to_vec(),
            ),
            (
                DataType::Decimal(38, 4),
                [
                    -(10_i128.pow(38) - 1),
                    -12_345,
                    0,
                    10_000,
                    10_i128.pow(38) - 1,
                ]
                .map(|v| ScalarValue::Decimal128(v, 38, 4))
                .to_vec(),
                [
                    -(10_i128.pow(38) - 1),
                    -12_345,
                    -1,
                    0,
                    10_000,
                    10_i128.pow(38) - 1,
                ]
                .map(|v| ScalarValue::Decimal128(v, 38, 4))
                .to_vec(),
            ),
            (
                DataType::Date32,
                [-719_162, -1, 0, 19_000].map(ScalarValue::Date32).to_vec(),
                [-719_163, -719_162, -1, 0, 19_000, 19_001]
                    .map(ScalarValue::Date32)
                    .to_vec(),
            ),
            (
                DataType::TimestampMicros,
                [-62_135_596_800_000_000, -1, 0, 1_700_000_000_000_000]
                    .map(ScalarValue::TimestampMicros)
                    .to_vec(),
                [-62_135_596_800_000_001, -1, 0, 1, 1_700_000_000_000_000]
                    .map(ScalarValue::TimestampMicros)
                    .to_vec(),
            ),
            (
                DataType::Utf8,
                [
                    "",
                    "a",
                    "é",
                    "\u{10FFFF}",
                    &"z".repeat(100),
                    &format!("{}a", "\u{10FFFF}".repeat(20)),
                ]
                .map(|s| ScalarValue::Utf8(s.to_owned()))
                .to_vec(),
                [
                    "",
                    "a",
                    "b",
                    "é",
                    "\u{10FFFF}",
                    &"z".repeat(100),
                    &"z".repeat(99),
                    &"z".repeat(101),
                ]
                .map(|s| ScalarValue::Utf8(s.to_owned()))
                .to_vec(),
            ),
            (
                DataType::Binary,
                [vec![], vec![0], vec![0xFF; 80], vec![0x7F, 0xFF]]
                    .map(ScalarValue::Binary)
                    .to_vec(),
                [
                    vec![],
                    vec![0],
                    vec![0xFF; 79],
                    vec![0xFF; 80],
                    vec![0xFF; 81],
                    vec![0x80],
                ]
                .map(ScalarValue::Binary)
                .to_vec(),
            ),
        ];
        let dir = Scratch::new("prune");
        for (i, (ty, values, literals)) in cases.into_iter().enumerate() {
            let schema = schema_of(&[("x", ty.clone()), ("id", DataType::Int64)]);
            let xs = clustered(&values, &ty);
            let ids = (0..xs.len())
                .map(|i| ScalarValue::Int64(i as i64))
                .collect();
            let data = batch(&schema, &[xs, ids]);
            for (layout, options) in [
                (
                    "paged",
                    GooseWriteOptions {
                        stripe_rows: Some(4),
                        page_rows: Some(2),
                        ..GooseWriteOptions::default()
                    },
                ),
                (
                    "blocks",
                    GooseWriteOptions {
                        stripe_rows: Some(4),
                        column_options: with_columns(&[("x", Some("plain"), None)]),
                        ..GooseWriteOptions::default()
                    },
                ),
            ] {
                let path = dir.file(&format!("{i}-{layout}.goose"));
                write_file(&path, &schema, std::slice::from_ref(&data), options);
                let source = open(&path).unwrap();
                let all = read_rows(&source, None, &[]).unwrap();
                assert_eq!(
                    exact_rows(&all),
                    exact_rows(&rows_of(std::slice::from_ref(&data)))
                );
                assert_sound(&source, &all, 0, &literals);
            }
        }
    }
}

mod corruption {
    //! Corrupted or truncated bytes must fail with a typed error; a successful read must return
    //! exactly what was written.

    use super::*;

    fn fixture(dir: &Scratch) -> (PathBuf, Vec<Vec<String>>) {
        let path = dir.file("fixture.goose");
        let schema = schema_of(&[
            ("i", DataType::Int64),
            ("s", DataType::Utf8),
            ("f", DataType::Float64),
            ("d", DataType::Decimal(20, 3)),
            ("u", DataType::UInt16),
        ]);
        let rows = 40;
        let data = batch(
            &schema,
            &[
                (0..rows)
                    .map(|i| ScalarValue::Int64(i * 1_000 - 7))
                    .collect(),
                (0..rows)
                    .map(|i| ScalarValue::Utf8(["ab", "çd", "ab"][i as usize % 3].into()))
                    .collect(),
                (0..rows)
                    .map(|i| {
                        if i % 5 == 0 {
                            ScalarValue::Null(DataType::Float64)
                        } else {
                            ScalarValue::Float64(i as f64 / 3.0)
                        }
                    })
                    .collect(),
                (0..rows)
                    .map(|i| ScalarValue::Decimal128(i128::from(i) * 12_345, 20, 3))
                    .collect(),
                (0..rows)
                    .map(|i| ScalarValue::UInt16(i as u16 * 1_000))
                    .collect(),
            ],
        );
        write_file(
            &path,
            &schema,
            std::slice::from_ref(&data),
            GooseWriteOptions {
                stripe_rows: Some(20),
                page_rows: Some(8),
                column_options: with_columns(&[
                    ("u", Some("plain"), Some("lz4")),
                    ("d", None, Some("zstd")),
                ]),
                ..GooseWriteOptions::default()
            },
        );
        (path, exact_rows(&rows_of(&[data])))
    }

    fn read_exact(path: &Path) -> exn::Result<Vec<Vec<String>>, IoError> {
        let source = open(path)?;
        // Every row satisfies the filter, so stripe and page pruning must keep all of them.
        let filter = binary(col("i"), BinaryOp::GtEq, lit(ScalarValue::Int64(-7)));
        let filtered = read_rows(&source, None, &[filter])?;
        let all = read_rows(&source, None, &[])?;
        assert_eq!(
            exact_rows(&filtered),
            exact_rows(&all),
            "filtered scan disagrees on a valid read"
        );
        Ok(exact_rows(&all))
    }

    fn assert_detected_or_harmless(label: &str, path: &Path, expected: &[Vec<String>]) -> bool {
        match read_exact(path) {
            Ok(rows) => {
                assert_eq!(rows, expected, "{label}: silently returned different rows");
                false
            }
            Err(err) => {
                assert!(
                    matches!(err.code, ErrorCode::DataCorruption | ErrorCode::Overflow),
                    "{label}: unexpected error code {:?}: {}",
                    err.code,
                    err.message
                );
                true
            }
        }
    }

    #[test]
    fn every_single_byte_flip_is_detected_or_harmless() {
        let dir = Scratch::new("flip");
        let (path, expected) = fixture(&dir);
        let original = fs::read(&path).unwrap();
        let mut detected = 0;
        for offset in 0..original.len() {
            for mask in [0xFF_u8, 0x01] {
                let mut bytes = original.clone();
                bytes[offset] ^= mask;
                // A fresh path per flip keeps a cached catalog of an earlier probe, whose file
                // could share this probe's length and modification time, from answering it.
                let probe = dir.file(&format!("probe-{offset}-{mask:02x}.goose"));
                fs::write(&probe, &bytes).unwrap();
                if assert_detected_or_harmless(
                    &format!("byte {offset} ^ {mask:#04x}"),
                    &probe,
                    &expected,
                ) {
                    detected += 1;
                }
                fs::remove_file(&probe).unwrap();
            }
        }
        assert!(
            detected > original.len(),
            "expected most flips to be detected, got {detected} of {}",
            2 * original.len()
        );
    }

    #[test]
    fn every_truncation_and_trailing_garbage_fail() {
        let dir = Scratch::new("truncate");
        let (path, _) = fixture(&dir);
        let original = fs::read(&path).unwrap();
        let probe = dir.file("probe.goose");
        for len in 0..original.len() {
            fs::write(&probe, &original[..len]).unwrap();
            let err = read_exact(&probe).expect_err(&format!("truncated to {len} bytes"));
            assert_eq!(
                err.code,
                ErrorCode::DataCorruption,
                "len {len}: {}",
                err.message
            );
        }
        let mut extended = original.clone();
        extended.extend_from_slice(&[0xA5; 4_099]);
        fs::write(&probe, &extended).unwrap();
        let err = read_exact(&probe).expect_err("trailing garbage must fail in v3");
        assert_eq!(err.code, ErrorCode::DataCorruption);
    }

    /// Writes a v3 56-byte trailer with a valid trailer CRC around attacker-chosen fields.
    fn forge_trailer(
        bytes: &mut [u8],
        footer_offset: u64,
        comp_len: u32,
        uncomp_len: u32,
        codec: u8,
        version: u16,
    ) {
        let trailer = FileTrailer {
            footer_offset,
            footer_comp_len: comp_len,
            footer_uncomp_len: uncomp_len,
            footer_crc32: 0,
            footer_codec: codec,
            version,
            incompat_features: 0,
            ro_compat_features: 0,
        }
        .encode();
        let len = bytes.len();
        bytes[len - FILE_TRAILER_BYTES..].copy_from_slice(&trailer);
    }

    #[test]
    fn forged_trailers_with_valid_checksums_are_rejected_without_large_allocations() {
        let dir = Scratch::new("forged");
        let (path, _) = fixture(&dir);
        let original = fs::read(&path).unwrap();
        let len = original.len() as u64;
        let probe = dir.file("probe.goose");
        let footer_end = len - FILE_TRAILER_BYTES as u64;
        let cases: [(&str, u64, u32, u32, u8); 7] = [
            ("huge uncompressed footer", footer_end - 16, 16, u32::MAX, 1),
            ("u32::MAX footer length", DATA_START, u32::MAX, u32::MAX, 0),
            ("offset overflow", u64::MAX - 8, 16, 16, 0),
            ("footer past EOF", footer_end, 16, 16, 0),
            ("footer inside front header", 4, 16, 16, 0),
            ("zero-length footer", footer_end, 0, 0, 0),
            ("footer codec mismatch", footer_end - 16, 16, 16, 1),
        ];
        for (label, offset, comp_len, uncomp_len, codec) in cases {
            let mut bytes = original.clone();
            forge_trailer(
                &mut bytes,
                offset,
                comp_len,
                uncomp_len,
                codec,
                FILE_VERSION,
            );
            fs::write(&probe, &bytes).unwrap();
            let err = open_err(&probe, label);
            assert_eq!(
                err.code,
                ErrorCode::DataCorruption,
                "{label}: {}",
                err.message
            );
        }
    }

    #[test]
    fn unknown_version_with_valid_checksum_is_rejected() {
        let dir = Scratch::new("version");
        let (path, _) = fixture(&dir);
        let original = fs::read(&path).unwrap();
        let trailer = FileTrailer::decode(&original, original.len() as u64).unwrap();
        for version in [0u16, 2, FILE_VERSION + 1] {
            let mut bytes = original.clone();
            bytes[8..10].copy_from_slice(&version.to_le_bytes());
            forge_trailer(
                &mut bytes,
                trailer.footer_offset,
                trailer.footer_comp_len,
                trailer.footer_uncomp_len,
                trailer.footer_codec,
                version,
            );
            fs::write(&path, &bytes).unwrap();
            let err = open_err(&path, "unsupported version");
            assert_eq!(err.code, ErrorCode::DataCorruption);
            assert!(
                err.message.contains(&format!("version {version}")),
                "unexpected error: {}",
                err.message
            );
        }
        // Corrupting only the front header version while keeping a valid v3 trailer must also fail.
        let mut header_only = original;
        header_only[8..10].copy_from_slice(&2u16.to_le_bytes());
        assert!(header_only.len() >= FILE_HEADER_BYTES + FILE_TRAILER_BYTES);
        fs::write(&path, &header_only).unwrap();
        let err = open_err(&path, "mismatched header version");
        assert_eq!(err.code, ErrorCode::DataCorruption);
    }

    #[cfg(feature = "test-utils")]
    #[test]
    fn remote_reads_detect_flips_in_every_region() {
        use goose_io::SimulatedObjectStore;
        use goose_io::SimulatedObjectStoreConfig;

        let dir = Scratch::new("remote-flip");
        let (path, expected) = fixture(&dir);
        let original = fs::read(&path).unwrap();
        let unthrottled = || {
            Arc::new(SimulatedObjectStore::new(SimulatedObjectStoreConfig {
                ttfb_ms: 0.0,
                ttfb_jitter_ms: 0.0,
                per_stream_mb_s: 0.0,
                total_bandwidth_mb_s: 0.0,
                ..SimulatedObjectStoreConfig::default()
            }))
        };
        let read = |probe: &Path| -> exn::Result<Vec<Vec<String>>, IoError> {
            let db = GooseFile::open_with_store(&probe.to_string_lossy(), unthrottled())?;
            let source = db.open_table(TABLE);
            Ok(exact_rows(&read_rows(&source, None, &[])?))
        };
        assert_eq!(read(&path).unwrap(), expected);
        let mut detected = 0;
        // A prime stride visits the roots, every stripe, page index and the catalog.
        for offset in (0..original.len()).step_by(7) {
            let probe = dir.file(&format!("remote-{offset}.goose"));
            let mut bytes = original.clone();
            bytes[offset] ^= 0xFF;
            fs::write(&probe, &bytes).unwrap();
            match read(&probe) {
                Ok(rows) => assert_eq!(
                    rows, expected,
                    "byte {offset}: silently returned different rows"
                ),
                Err(err) => {
                    assert_eq!(
                        err.code,
                        ErrorCode::DataCorruption,
                        "byte {offset}: {}",
                        err.message
                    );
                    detected += 1;
                }
            }
            fs::remove_file(&probe).unwrap();
        }
        assert!(
            detected > original.len() / 14,
            "only {detected} remote flips were detected"
        );
        for len in (0..original.len()).step_by(13) {
            let probe = dir.file(&format!("remote-trunc-{len}.goose"));
            fs::write(&probe, &original[..len]).unwrap();
            let err = read(&probe).expect_err(&format!("remote truncated to {len} bytes"));
            assert_eq!(
                err.code,
                ErrorCode::DataCorruption,
                "len {len}: {}",
                err.message
            );
        }
    }
}

mod durability {
    //! Writers replace files atomically and leave nothing behind when they fail.

    use super::*;

    fn ints(values: &[i64]) -> (Schema, RowVector) {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let data = batch(
            &schema,
            &[values.iter().copied().map(ScalarValue::Int64).collect()],
        );
        (schema, data)
    }

    #[test]
    fn abandoned_writer_keeps_the_previous_file_and_cleans_up_staging() {
        let dir = Scratch::new("abandon");
        let path = dir.file("t.goose");
        let (schema, data) = ints(&[1, 2, 3]);
        write_file(
            &path,
            &schema,
            std::slice::from_ref(&data),
            GooseWriteOptions::default(),
        );
        let before = fs::read(&path).unwrap();
        {
            let mut writer =
                GooseFileWriter::create(&path, &schema, GooseWriteOptions::default()).unwrap();
            writer.write_batch(&ints(&[9; 5_000]).1).unwrap();
            assert_eq!(
                dir.leftover_staging_files().len(),
                1,
                "writes go to a staging file"
            );
        }
        assert_eq!(fs::read(&path).unwrap(), before);
        assert!(dir.leftover_staging_files().is_empty());
        assert_eq!(
            read_rows(&open(&path).unwrap(), None, &[]).unwrap(),
            rows_of(&[data])
        );
    }

    #[test]
    fn invalid_targets_fail_cleanly() {
        let dir = Scratch::new("invalid");
        let (schema, data) = ints(&[1]);
        let blocker = dir.file("plain-file");
        fs::write(&blocker, b"not a directory").unwrap();
        assert!(
            GooseFileWriter::create(
                blocker.join("t.goose"),
                &schema,
                GooseWriteOptions::default()
            )
            .is_err()
        );
        assert!(
            GooseFile::write_batches(
                blocker.join("t.goose"),
                &schema,
                std::slice::from_ref(&data),
                GooseWriteOptions::default(),
                SinkWriteMode::Overwrite,
            )
            .is_err()
        );
        // Publishing over a directory fails and leaves the directory and no staging file behind.
        let target_dir = dir.file("occupied.goose");
        fs::create_dir(&target_dir).unwrap();
        let mut writer =
            GooseFileWriter::create(&target_dir, &schema, GooseWriteOptions::default()).unwrap();
        writer.write_batch(&data).unwrap();
        assert!(writer.finish().is_err());
        assert!(target_dir.is_dir());
        assert!(dir.leftover_staging_files().is_empty());
        // Opening a directory or a non-Goose file is a clean error.
        assert!(open(&target_dir).is_err());
        assert_eq!(
            open_err(&blocker, "plain file").code,
            ErrorCode::DataCorruption
        );
        assert!(open(&dir.file("missing.goose")).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn file_writer_refuses_to_replace_a_symlink() {
        let dir = Scratch::new("symlink");
        let (schema, data) = ints(&[1]);
        let real = dir.file("real.goose");
        write_file(
            &real,
            &schema,
            std::slice::from_ref(&data),
            GooseWriteOptions::default(),
        );
        let before = fs::read(&real).unwrap();
        let link = dir.file("link.goose");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let mut writer =
            GooseFileWriter::create(&link, &schema, GooseWriteOptions::default()).unwrap();
        writer.write_batch(&ints(&[2]).1).unwrap();
        assert!(writer.finish().is_err());
        assert!(
            fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(fs::read(&real).unwrap(), before);
        assert!(dir.leftover_staging_files().is_empty());
    }

    #[test]
    fn failed_overwrite_keeps_committed_file_and_single_file_rejects_append() {
        let dir = Scratch::new("overwrite");
        let path = dir.file("t.goose");
        let (schema, first) = ints(&[1, 2]);
        write_file(
            &path,
            &schema,
            std::slice::from_ref(&first),
            GooseWriteOptions::default(),
        );
        let original = fs::read(&path).unwrap();
        // A batch with a NULL in a non-nullable column fails without modifying the committed file.
        let bad = RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Vector::from_scalars(
                    &DataType::Int64,
                    &[ScalarValue::Int64(5), ScalarValue::Null(DataType::Int64)],
                )
                .unwrap(),
            ],
        )
        .unwrap();
        assert!(
            GooseFile::write_batches(
                &path,
                &schema,
                &[first.clone(), bad],
                GooseWriteOptions::default(),
                SinkWriteMode::Overwrite,
            )
            .is_err()
        );
        assert_eq!(fs::read(&path).unwrap(), original);
        // Single .goose files are strictly immutable and reject APPEND.
        let err = GooseFile::write_batches(
            &path,
            &schema,
            std::slice::from_ref(&first),
            GooseWriteOptions::default(),
            SinkWriteMode::Append,
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSql);
        assert_eq!(fs::read(&path).unwrap(), original);
        assert_eq!(
            read_rows(&open(&path).unwrap(), None, &[]).unwrap(),
            rows_of(std::slice::from_ref(&first))
        );
        let (_, second) = ints(&[3]);
        write_file(
            &path,
            &schema,
            &[first.clone(), second.clone()],
            GooseWriteOptions::default(),
        );
        assert_eq!(
            read_rows(&open(&path).unwrap(), None, &[]).unwrap(),
            rows_of(&[first, second])
        );
        assert!(dir.leftover_staging_files().is_empty());
    }
}
