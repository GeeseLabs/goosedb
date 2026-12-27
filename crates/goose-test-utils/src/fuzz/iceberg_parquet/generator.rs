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

//! Seeded Parquet layout generator spanning multi-row-group, multi-page, dictionary-fallback,
//! delta/byte-stream-split encodings, truncated statistics, Bloom filters, and nested types.

use std::collections::HashMap;
use std::sync::Arc;

use goose_io::test_utils::parquet_reader::arrow_array::Array;
use goose_io::test_utils::parquet_reader::arrow_array::ArrayRef;
use goose_io::test_utils::parquet_reader::arrow_array::BinaryArray;
use goose_io::test_utils::parquet_reader::arrow_array::BooleanArray;
use goose_io::test_utils::parquet_reader::arrow_array::Date32Array;
use goose_io::test_utils::parquet_reader::arrow_array::Decimal32Array;
use goose_io::test_utils::parquet_reader::arrow_array::Decimal64Array;
use goose_io::test_utils::parquet_reader::arrow_array::Decimal128Array;
use goose_io::test_utils::parquet_reader::arrow_array::FixedSizeBinaryArray;
use goose_io::test_utils::parquet_reader::arrow_array::Float32Array;
use goose_io::test_utils::parquet_reader::arrow_array::Float64Array;
use goose_io::test_utils::parquet_reader::arrow_array::Int32Array;
use goose_io::test_utils::parquet_reader::arrow_array::Int64Array;
use goose_io::test_utils::parquet_reader::arrow_array::RecordBatch;
use goose_io::test_utils::parquet_reader::arrow_array::StringArray;
use goose_io::test_utils::parquet_reader::arrow_array::StructArray;
use goose_io::test_utils::parquet_reader::arrow_array::TimestampMicrosecondArray;
use goose_io::test_utils::parquet_reader::arrow_array::builder::Int32Builder;
use goose_io::test_utils::parquet_reader::arrow_array::builder::ListBuilder;
use goose_io::test_utils::parquet_reader::arrow_array::builder::MapBuilder;
use goose_io::test_utils::parquet_reader::arrow_array::builder::StringBuilder;
use goose_io::test_utils::parquet_reader::arrow_array::builder::StructBuilder;
use goose_io::test_utils::parquet_reader::arrow_buffer::NullBuffer;
use goose_io::test_utils::parquet_reader::arrow_schema::DataType as ArrowDataType;
use goose_io::test_utils::parquet_reader::arrow_schema::Field as ArrowField;
use goose_io::test_utils::parquet_reader::arrow_schema::Fields as ArrowFields;
use goose_io::test_utils::parquet_reader::arrow_schema::Schema as ArrowSchema;
use goose_io::test_utils::parquet_reader::arrow_schema::TimeUnit;
use goose_io::test_utils::parquet_reader::bytes::Bytes;
use goose_io::test_utils::parquet_reader::parquet::arrow::ArrowWriter;
use goose_io::test_utils::parquet_reader::parquet::basic::Compression;
use goose_io::test_utils::parquet_reader::parquet::basic::Encoding;
use goose_io::test_utils::parquet_reader::parquet::basic::ZstdLevel;
use goose_io::test_utils::parquet_reader::parquet::file::metadata::ParquetMetaData;
use goose_io::test_utils::parquet_reader::parquet::file::properties::BloomFilterPosition;
use goose_io::test_utils::parquet_reader::parquet::file::properties::EnabledStatistics;
use goose_io::test_utils::parquet_reader::parquet::file::properties::WriterProperties;
use goose_io::test_utils::parquet_reader::parquet::file::properties::WriterVersion;
use goose_io::test_utils::parquet_reader::parquet::schema::types::ColumnPath;
use goose_ir::runtime::SplitMix64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColKind {
    Boolean,
    Int32,
    Int64,
    Float32,
    Float64,
    Decimal32 { precision: u8, scale: i8 },
    Decimal64 { precision: u8, scale: i8 },
    Decimal128 { precision: u8, scale: i8 },
    Date32,
    TimestampMicros { utc: bool },
    Utf8,
    Binary,
    FixedSizeBinary16,
    Uuid,
    StructProfile,
    ListInt32,
    ListStruct,
    MapInt32Utf8,
    MapUtf8Int32,
}

impl ColKind {
    pub fn is_nested(&self) -> bool {
        matches!(
            self,
            Self::StructProfile
                | Self::ListInt32
                | Self::ListStruct
                | Self::MapInt32Utf8
                | Self::MapUtf8Int32
        )
    }
}

#[derive(Clone, Debug)]
pub struct GeneratedColSpec {
    pub name: String,
    pub kind: ColKind,
    pub nullable: bool,
}

pub struct GeneratedParquetFile {
    pub file_seed: u64,
    pub summary: String,
    pub bytes: Bytes,
    pub metadata: ParquetMetaData,
    pub row_count: usize,
    pub has_nested: bool,
    pub columns: Vec<GeneratedColSpec>,
}

#[derive(Clone, Copy)]
enum NullMode {
    None,
    Sparse,
    PageRuns,
    AllNull,
}

#[derive(Clone, Copy)]
enum ValueDist {
    Uniform,
    Clustered,
    LowCardinality,
    DictBurstFallback,
}

struct Rng(SplitMix64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(SplitMix64::new(seed))
    }

    fn u64(&mut self) -> u64 {
        self.0.next_u64()
    }

    fn below(&mut self, n: usize) -> usize {
        if n == 0 {
            0
        } else {
            (self.u64() % n as u64) as usize
        }
    }

    fn bool(&mut self) -> bool {
        self.u64() & 1 == 1
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len())]
    }
}

pub fn pre_mix_seed(base_seed: u64, case_idx: usize) -> u64 {
    base_seed ^ (case_idx as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

pub fn derive_file_seed(base_seed: u64, case_idx: usize) -> u64 {
    SplitMix64::new(pre_mix_seed(base_seed, case_idx)).next_u64()
}

pub fn generate_parquet_file(file_seed: u64) -> GeneratedParquetFile {
    let mut rng = Rng::new(file_seed);

    let row_count = if rng.below(12) == 0 {
        rng.pick(&[0usize, 1, 2, 3, 5])
    } else {
        rng.pick(&[
            7usize, 15, 16, 17, 31, 32, 33, 48, 63, 64, 65, 97, 128, 129, 193,
        ])
    };

    // ~40% flat-only schemas (to hammer FlatGroup native page-index/Bloom/staged filter),
    // ~60% mixed primitive + nested Struct/List/Map schemas.
    let include_nested = rng.below(10) >= 4;

    let mut specs = Vec::new();
    let id_kind = if rng.below(3) == 0 {
        ColKind::Int32
    } else {
        ColKind::Int64
    };
    let id_nullable = rng.below(4) == 0;
    specs.push(GeneratedColSpec {
        name: "id".to_owned(),
        kind: id_kind,
        nullable: id_nullable,
    });

    const PRIMITIVE_POOL: &[ColKind] = &[
        ColKind::Boolean,
        ColKind::Int32,
        ColKind::Int64,
        ColKind::Float32,
        ColKind::Float64,
        ColKind::Decimal32 {
            precision: 9,
            scale: 2,
        },
        ColKind::Decimal32 {
            precision: 5,
            scale: 0,
        },
        ColKind::Decimal64 {
            precision: 18,
            scale: 3,
        },
        ColKind::Decimal64 {
            precision: 12,
            scale: 0,
        },
        ColKind::Decimal128 {
            precision: 28,
            scale: 4,
        },
        ColKind::Decimal128 {
            precision: 38,
            scale: 2,
        },
        ColKind::Date32,
        ColKind::TimestampMicros { utc: false },
        ColKind::TimestampMicros { utc: true },
        ColKind::Utf8,
        ColKind::Binary,
        ColKind::FixedSizeBinary16,
        ColKind::Uuid,
    ];

    let num_prims = 2 + rng.below(5);
    let mut used = vec![false; PRIMITIVE_POOL.len()];
    for slot in 0..num_prims {
        let mut pick = rng.below(PRIMITIVE_POOL.len());
        for _ in 0..PRIMITIVE_POOL.len() {
            if !used[pick] {
                break;
            }
            pick = (pick + 1) % PRIMITIVE_POOL.len();
        }
        used[pick] = true;
        let kind = PRIMITIVE_POOL[pick].clone();
        let nullable = rng.below(5) != 0;
        specs.push(GeneratedColSpec {
            name: format!("c{slot}_{}", kind_short_tag(&kind)),
            kind,
            nullable,
        });
    }

    if include_nested {
        const NESTED_POOL: &[(&str, ColKind)] = &[
            ("s_obj", ColKind::StructProfile),
            ("l_arr", ColKind::ListInt32),
            ("l_struct", ColKind::ListStruct),
            ("m_int", ColKind::MapInt32Utf8),
            ("m_str", ColKind::MapUtf8Int32),
        ];
        let nested_count = 1 + rng.below(3);
        let start = rng.below(NESTED_POOL.len());
        for i in 0..nested_count {
            let (base_name, kind) = &NESTED_POOL[(start + i * 2) % NESTED_POOL.len()];
            let insert_at = rng.below(specs.len() + 1);
            specs.insert(
                insert_at,
                GeneratedColSpec {
                    name: (*base_name).to_owned(),
                    kind: kind.clone(),
                    nullable: rng.below(6) != 0,
                },
            );
        }
    }

    let mut fields = Vec::with_capacity(specs.len());
    let mut arrays = Vec::with_capacity(specs.len());
    let mut leaf_encodings: Vec<(ColumnPath, bool, Option<usize>, Option<Encoding>)> = Vec::new();

    let version = if rng.bool() {
        WriterVersion::PARQUET_2_0
    } else {
        WriterVersion::PARQUET_1_0
    };

    for spec in &specs {
        let (field, array) = build_column(&mut rng, spec, row_count);
        plan_column_encodings(
            &mut rng,
            version,
            &spec.name,
            &spec.kind,
            &mut leaf_encodings,
        );
        fields.push(field);
        arrays.push(array);
    }

    let arrow_schema = Arc::new(ArrowSchema::new(fields));
    let batch = if row_count == 0 && arrays.is_empty() {
        RecordBatch::new_empty(Arc::clone(&arrow_schema))
    } else {
        RecordBatch::try_new(Arc::clone(&arrow_schema), arrays)
            .expect("valid generated Arrow RecordBatch")
    };

    let rg_limit = rng.pick(&[1usize, 3, 17, 128]);
    let page_row_limit = rng.pick(&[1usize, 2, 5, 16, 33, 64]);
    let page_size_limit = rng.pick(&[32usize, 64, 192, 512, 4096]);
    let write_batch_size = rng.pick(&[1usize, 3, 7, 16, 64]);
    let stats_mode = rng.pick(&[
        EnabledStatistics::None,
        EnabledStatistics::Chunk,
        EnabledStatistics::Page,
        EnabledStatistics::Page,
    ]);
    let stats_trunc = rng.pick(&[
        None,
        None,
        Some(1usize),
        Some(2),
        Some(4),
        Some(8),
        Some(16),
    ]);
    let col_idx_trunc = rng.pick(&[
        None,
        None,
        Some(1usize),
        Some(2),
        Some(4),
        Some(8),
        Some(16),
    ]);
    let bloom_enabled = rng.bool();
    let bloom_pos = if rng.bool() {
        BloomFilterPosition::AfterRowGroup
    } else {
        BloomFilterPosition::End
    };
    let bloom_for_dict = rng.bool();
    let compression = match rng.below(7) {
        0..=2 => Compression::UNCOMPRESSED,
        3..=4 => Compression::SNAPPY,
        5 => Compression::ZSTD(ZstdLevel::try_new(1).expect("zstd level 1")),
        _ => Compression::LZ4_RAW,
    };
    let offset_idx_disabled = rng.below(10) == 0;
    let page_header_stats = rng.below(3) == 0;

    let mut builder = WriterProperties::builder()
        .set_writer_version(version)
        .set_max_row_group_row_count(Some(rg_limit))
        .set_data_page_row_count_limit(page_row_limit)
        .set_data_page_size_limit(page_size_limit)
        .set_write_batch_size(write_batch_size)
        .set_statistics_enabled(stats_mode)
        .set_statistics_truncate_length(stats_trunc)
        .set_column_index_truncate_length(col_idx_trunc)
        .set_write_page_header_statistics(page_header_stats)
        .set_offset_index_disabled(offset_idx_disabled)
        .set_bloom_filter_enabled(bloom_enabled)
        .set_bloom_filter_position(bloom_pos)
        .set_bloom_filter_for_dictionary_encoded_chunks(bloom_for_dict)
        .set_bloom_filter_fpp(0.01)
        .set_bloom_filter_max_ndv(256)
        .set_compression(compression)
        .set_dictionary_enabled(true)
        .set_dictionary_page_size_limit(256);

    for (path, dict_on, dict_limit, enc) in &leaf_encodings {
        builder = builder.set_column_dictionary_enabled(path.clone(), *dict_on);
        if let Some(limit) = dict_limit {
            builder = builder.set_column_dictionary_page_size_limit(path.clone(), *limit);
        }
        if let Some(enc) = enc {
            builder = builder.set_column_encoding(path.clone(), *enc);
        }
    }

    let props = builder.build();
    let mut raw = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut raw, Arc::clone(&arrow_schema), Some(props))
        .expect("ArrowWriter::try_new");

    if row_count == 0 {
        if rng.bool() {
            writer.write(&batch).expect("write empty batch");
        }
    } else {
        let splits = 1 + rng.below(3);
        let mut cursor = 0usize;
        for part in 0..splits {
            if cursor >= row_count {
                break;
            }
            let rem = row_count - cursor;
            let take = if part + 1 == splits {
                rem
            } else {
                1 + rng.below(rem)
            };
            let slice = batch.slice(cursor, take);
            writer.write(&slice).expect("write batch slice");
            cursor += take;
        }
    }
    let metadata = writer.close().expect("ArrowWriter::close");
    let has_nested = specs.iter().any(|s| s.kind.is_nested());
    let summary = format!(
        "seed={file_seed:#018x} rows={row_count} rgs={} ver={version:?} rg_lim={rg_limit} \
         page_rows={page_row_limit} page_bytes={page_size_limit} stats={stats_mode:?} \
         trunc=({stats_trunc:?},{col_idx_trunc:?}) bloom={bloom_enabled} comp={compression:?} \
         nested={has_nested} cols={:?}",
        metadata.num_row_groups(),
        specs
            .iter()
            .map(|c| format!("{}:{:?}(null={})", c.name, c.kind, c.nullable))
            .collect::<Vec<_>>(),
    );

    GeneratedParquetFile {
        file_seed,
        summary,
        bytes: Bytes::from(raw),
        metadata,
        row_count,
        has_nested,
        columns: specs,
    }
}

fn kind_short_tag(kind: &ColKind) -> &'static str {
    match kind {
        ColKind::Boolean => "bool",
        ColKind::Int32 => "i32",
        ColKind::Int64 => "i64",
        ColKind::Float32 => "f32",
        ColKind::Float64 => "f64",
        ColKind::Decimal32 { .. } => "d32",
        ColKind::Decimal64 { .. } => "d64",
        ColKind::Decimal128 { .. } => "d128",
        ColKind::Date32 => "date",
        ColKind::TimestampMicros { utc: false } => "ts",
        ColKind::TimestampMicros { utc: true } => "tstz",
        ColKind::Utf8 => "str",
        ColKind::Binary => "bin",
        ColKind::FixedSizeBinary16 => "fsb16",
        ColKind::Uuid => "uuid",
        ColKind::StructProfile => "struct",
        ColKind::ListInt32 => "list",
        ColKind::ListStruct => "lstruct",
        ColKind::MapInt32Utf8 => "mapi",
        ColKind::MapUtf8Int32 => "maps",
    }
}

fn plan_column_encodings(
    rng: &mut Rng,
    version: WriterVersion,
    name: &str,
    kind: &ColKind,
    out: &mut Vec<(ColumnPath, bool, Option<usize>, Option<Encoding>)>,
) {
    if kind.is_nested() {
        return;
    }
    let path = ColumnPath::from(name);
    // Boolean does not support dictionary encoding in Parquet.
    if matches!(kind, ColKind::Boolean) {
        let enc = if version == WriterVersion::PARQUET_2_0 && rng.bool() {
            Encoding::RLE
        } else {
            Encoding::PLAIN
        };
        out.push((path, false, None, Some(enc)));
        return;
    }

    let fallback_enc = choose_non_dict_encoding(rng, kind);
    match rng.below(5) {
        // Pure non-dictionary explicit encoding (PLAIN / DELTA_* / BYTE_STREAM_SPLIT).
        0 | 1 => out.push((path, false, None, Some(fallback_enc))),
        // Tiny dictionary limit -> forces mixed RLE_DICTIONARY -> fallback pages in one chunk!
        2 | 3 => {
            let limit = rng.pick(&[16usize, 32, 64]);
            let fb = if rng.bool() {
                Some(Encoding::PLAIN)
            } else {
                Some(fallback_enc)
            };
            out.push((path, true, Some(limit), fb));
        }
        // Standard dictionary page limit.
        _ => out.push((path, true, Some(16_384), None)),
    }
}

fn choose_non_dict_encoding(rng: &mut Rng, kind: &ColKind) -> Encoding {
    match kind {
        ColKind::Boolean => Encoding::PLAIN,
        ColKind::Int32
        | ColKind::Int64
        | ColKind::Date32
        | ColKind::TimestampMicros { .. }
        | ColKind::Decimal32 { .. }
        | ColKind::Decimal64 { .. } => rng.pick(&[
            Encoding::PLAIN,
            Encoding::DELTA_BINARY_PACKED,
            Encoding::BYTE_STREAM_SPLIT,
        ]),
        ColKind::Float32 | ColKind::Float64 => {
            rng.pick(&[Encoding::PLAIN, Encoding::BYTE_STREAM_SPLIT])
        }
        ColKind::Utf8 | ColKind::Binary => rng.pick(&[
            Encoding::PLAIN,
            Encoding::DELTA_BYTE_ARRAY,
            Encoding::DELTA_LENGTH_BYTE_ARRAY,
        ]),
        ColKind::FixedSizeBinary16 | ColKind::Uuid | ColKind::Decimal128 { .. } => rng.pick(&[
            Encoding::PLAIN,
            Encoding::DELTA_BYTE_ARRAY,
            Encoding::BYTE_STREAM_SPLIT,
        ]),
        ColKind::StructProfile
        | ColKind::ListInt32
        | ColKind::ListStruct
        | ColKind::MapInt32Utf8
        | ColKind::MapUtf8Int32 => Encoding::PLAIN,
    }
}

fn choose_null_mask(rng: &mut Rng, nullable: bool, rows: usize) -> Vec<bool> {
    if !nullable || rows == 0 {
        return vec![true; rows];
    }
    let mode = match rng.below(12) {
        0..=1 => NullMode::None,
        2 => NullMode::AllNull,
        3..=6 => NullMode::PageRuns,
        _ => NullMode::Sparse,
    };
    match mode {
        NullMode::None => vec![true; rows],
        NullMode::AllNull => vec![false; rows],
        NullMode::Sparse => {
            let rate = 2 + rng.below(7);
            (0..rows).map(|_| rng.below(rate) != 0).collect()
        }
        NullMode::PageRuns => {
            let run_len = rng.pick(&[3usize, 5, 8, 16]);
            let mut valid = Vec::with_capacity(rows);
            let mut cur_valid = rng.bool();
            while valid.len() < rows {
                let take = (1 + rng.below(run_len)).min(rows - valid.len());
                valid.extend(std::iter::repeat_n(cur_valid, take));
                cur_valid = !cur_valid;
            }
            valid
        }
    }
}

fn choose_dist(rng: &mut Rng) -> ValueDist {
    match rng.below(4) {
        0 => ValueDist::Uniform,
        1 => ValueDist::Clustered,
        2 => ValueDist::LowCardinality,
        _ => ValueDist::DictBurstFallback,
    }
}

fn decimal_bound(precision: u8) -> i128 {
    10_i128.pow(u32::from(precision)) - 1
}

fn gen_i32_val(rng: &mut Rng, dist: ValueDist, row: usize) -> i32 {
    match dist {
        ValueDist::Clustered => (row as i32).saturating_mul(10) - 250 + (rng.below(5) as i32),
        ValueDist::LowCardinality => rng.pick(&[-100, -1, 0, 1, 7, 42, 1000]),
        ValueDist::DictBurstFallback => {
            if row < 12 {
                rng.pick(&[10, 20, 30])
            } else {
                (row as i32).wrapping_mul(7919) ^ (rng.u64() as i32)
            }
        }
        ValueDist::Uniform => {
            let sample = (rng.u64() % 2000) as i32 - 1000;
            rng.pick(&[
                i32::MIN,
                i32::MIN + 1,
                -10_000,
                -17,
                -1,
                0,
                1,
                17,
                255,
                10_000,
                i32::MAX - 1,
                i32::MAX,
                sample,
            ])
        }
    }
}

fn gen_i64_val(rng: &mut Rng, dist: ValueDist, row: usize) -> i64 {
    match dist {
        ValueDist::Clustered => (row as i64).saturating_mul(100) - 1000 + (rng.below(9) as i64),
        ValueDist::LowCardinality => rng.pick(&[-999, -1, 0, 1, 42, 10_000]),
        ValueDist::DictBurstFallback => {
            if row < 10 {
                rng.pick(&[1, 2, 3])
            } else {
                (row as i64).wrapping_mul(1_000_003) ^ ((rng.u64() & 0xFFFF_FFFF) as i64)
            }
        }
        ValueDist::Uniform => {
            let sample = (rng.u64() % 4096) as i64 - 2048;
            rng.pick(&[
                i64::MIN + 8,
                -1_000_000_000_000,
                -42,
                -1,
                0,
                1,
                42,
                117,
                1_000_000_000_000,
                i64::MAX - 8,
                sample,
            ])
        }
    }
}

fn build_column(rng: &mut Rng, spec: &GeneratedColSpec, rows: usize) -> (ArrowField, ArrayRef) {
    let valid = choose_null_mask(rng, spec.nullable, rows);
    let dist = choose_dist(rng);

    match &spec.kind {
        ColKind::Boolean => {
            let arr: BooleanArray = (0..rows)
                .map(|r| {
                    valid[r].then(|| match dist {
                        ValueDist::Clustered => r >= rows / 2,
                        _ => rng.bool(),
                    })
                })
                .collect();
            (
                ArrowField::new(&spec.name, ArrowDataType::Boolean, spec.nullable),
                Arc::new(arr),
            )
        }
        ColKind::Int32 => {
            let arr: Int32Array = (0..rows)
                .map(|r| valid[r].then(|| gen_i32_val(rng, dist, r)))
                .collect();
            (
                ArrowField::new(&spec.name, ArrowDataType::Int32, spec.nullable),
                Arc::new(arr),
            )
        }
        ColKind::Int64 => {
            let arr: Int64Array = (0..rows)
                .map(|r| valid[r].then(|| gen_i64_val(rng, dist, r)))
                .collect();
            (
                ArrowField::new(&spec.name, ArrowDataType::Int64, spec.nullable),
                Arc::new(arr),
            )
        }
        ColKind::Float32 => {
            let all_nan_page = rng.below(5) == 0;
            let specials = [
                0.0_f32,
                -0.0_f32,
                1.0,
                -1.0,
                3.5,
                -42.25,
                f32::INFINITY,
                f32::NEG_INFINITY,
                f32::NAN,
                f32::from_bits(0x7fc1_2345),
            ];
            let arr: Float32Array = (0..rows)
                .map(|r| {
                    valid[r].then(|| {
                        if all_nan_page && r < 6 {
                            f32::NAN
                        } else if matches!(dist, ValueDist::Clustered) {
                            (r as f32) * 1.5 - 20.0
                        } else if matches!(dist, ValueDist::DictBurstFallback) && r >= 10 {
                            (r as f32) * 0.125 + (rng.below(1024) as f32)
                        } else {
                            rng.pick(&specials)
                        }
                    })
                })
                .collect();
            (
                ArrowField::new(&spec.name, ArrowDataType::Float32, spec.nullable),
                Arc::new(arr),
            )
        }
        ColKind::Float64 => {
            let all_nan_page = rng.below(5) == 0;
            let specials = [
                0.0_f64,
                -0.0_f64,
                1.0,
                -1.0,
                2.75,
                -128.125,
                1e18,
                -1e18,
                f64::INFINITY,
                f64::NEG_INFINITY,
                f64::NAN,
                f64::from_bits(0x7ff8_0000_0000_1234),
            ];
            let arr: Float64Array = (0..rows)
                .map(|r| {
                    valid[r].then(|| {
                        if all_nan_page && r < 6 {
                            f64::NAN
                        } else if matches!(dist, ValueDist::Clustered) {
                            (r as f64) * 2.25 - 30.0
                        } else if matches!(dist, ValueDist::DictBurstFallback) && r >= 10 {
                            (r as f64) * 0.0625 + (rng.below(4096) as f64)
                        } else {
                            rng.pick(&specials)
                        }
                    })
                })
                .collect();
            (
                ArrowField::new(&spec.name, ArrowDataType::Float64, spec.nullable),
                Arc::new(arr),
            )
        }
        ColKind::Decimal32 { precision, scale } => {
            let max_v = decimal_bound(*precision) as i32;
            let arr = Decimal32Array::from(
                (0..rows)
                    .map(|r| {
                        valid[r].then(|| {
                            let raw = gen_i32_val(rng, dist, r);
                            raw.checked_rem(max_v).unwrap_or(0)
                        })
                    })
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(*precision, *scale)
            .expect("valid Decimal32");
            (
                ArrowField::new(
                    &spec.name,
                    ArrowDataType::Decimal32(*precision, *scale),
                    spec.nullable,
                ),
                Arc::new(arr),
            )
        }
        ColKind::Decimal64 { precision, scale } => {
            let max_v = decimal_bound(*precision) as i64;
            let arr = Decimal64Array::from(
                (0..rows)
                    .map(|r| {
                        valid[r].then(|| {
                            let raw = gen_i64_val(rng, dist, r);
                            raw.checked_rem(max_v).unwrap_or(0)
                        })
                    })
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(*precision, *scale)
            .expect("valid Decimal64");
            (
                ArrowField::new(
                    &spec.name,
                    ArrowDataType::Decimal64(*precision, *scale),
                    spec.nullable,
                ),
                Arc::new(arr),
            )
        }
        ColKind::Decimal128 { precision, scale } => {
            let max_v = decimal_bound(*precision);
            let limit = max_v.min(10_i128.pow(24));
            let arr = Decimal128Array::from(
                (0..rows)
                    .map(|r| {
                        valid[r].then(|| {
                            let base = i128::from(gen_i64_val(rng, dist, r));
                            let wide = if rng.below(4) == 0 {
                                base.saturating_mul(1_000_000_000)
                            } else {
                                base
                            };
                            wide.checked_rem(limit).unwrap_or(0)
                        })
                    })
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(*precision, *scale)
            .expect("valid Decimal128");
            (
                ArrowField::new(
                    &spec.name,
                    ArrowDataType::Decimal128(*precision, *scale),
                    spec.nullable,
                ),
                Arc::new(arr),
            )
        }
        ColKind::Date32 => {
            let arr: Date32Array = (0..rows)
                .map(|r| {
                    valid[r].then(|| {
                        let raw = gen_i32_val(rng, dist, r);
                        raw.rem_euclid(40_000) - 10_000
                    })
                })
                .collect();
            (
                ArrowField::new(&spec.name, ArrowDataType::Date32, spec.nullable),
                Arc::new(arr),
            )
        }
        ColKind::TimestampMicros { utc } => {
            let base_arr: TimestampMicrosecondArray = (0..rows)
                .map(|r| {
                    valid[r].then(|| {
                        let step = gen_i64_val(rng, dist, r) % 10_000_000;
                        1_700_000_000_000_000_i64 + step.saturating_mul(1_000)
                    })
                })
                .collect();
            let (dt, arr): (ArrowDataType, ArrayRef) = if *utc {
                (
                    ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    Arc::new(base_arr.with_timezone("UTC")),
                )
            } else {
                (
                    ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
                    Arc::new(base_arr),
                )
            };
            (ArrowField::new(&spec.name, dt, spec.nullable), arr)
        }
        ColKind::Utf8 => {
            let vocab = [
                "",
                "a",
                "ab",
                "abc",
                "prefix_aaaa_0001_long_view",
                "prefix_aaaa_0002_long_view",
                "prefix_aaab_9999_long_view",
                "héllo_世界",
                "日本語_parquet_fuzz",
                "goose_42",
                "\u{10ffff}tail",
            ];
            let values: Vec<Option<String>> = (0..rows)
                .map(|r| {
                    valid[r].then(|| match dist {
                        ValueDist::Clustered => format!("ord_{r:05}_payload_string"),
                        ValueDist::LowCardinality => rng.pick(&vocab[..5]).to_owned(),
                        ValueDist::DictBurstFallback => {
                            if r < 8 {
                                "shared_dict_entry".to_owned()
                            } else {
                                format!("burst_unique_{r:04}_{:08x}", rng.u64() as u32)
                            }
                        }
                        ValueDist::Uniform => rng.pick(&vocab).to_owned(),
                    })
                })
                .collect();
            let arr = StringArray::from(values);
            (
                ArrowField::new(&spec.name, ArrowDataType::Utf8, spec.nullable),
                Arc::new(arr),
            )
        }
        ColKind::Binary => {
            let samples: &[&[u8]] = &[
                b"",
                b"\x00",
                b"\x00\x00",
                b"\x7f\x80",
                b"\x80\x00",
                b"\xff",
                b"\xff\xff\x01",
                b"long_binary_payload_over_twelve_bytes_01",
                b"long_binary_payload_over_twelve_bytes_02",
            ];
            let owned: Vec<Option<Vec<u8>>> = (0..rows)
                .map(|r| {
                    valid[r].then(|| match dist {
                        ValueDist::Clustered => format!("bin_{r:05}_long_bytes").into_bytes(),
                        ValueDist::DictBurstFallback if r >= 8 => {
                            let mut v = vec![0xab; 16];
                            v[0..8].copy_from_slice(&rng.u64().to_le_bytes());
                            v[8..16].copy_from_slice(&(r as u64).to_le_bytes());
                            v
                        }
                        _ => rng.pick(samples).to_vec(),
                    })
                })
                .collect();
            let arr = BinaryArray::from_opt_vec(
                owned
                    .iter()
                    .map(|opt| opt.as_deref())
                    .collect::<Vec<Option<&[u8]>>>(),
            );
            (
                ArrowField::new(&spec.name, ArrowDataType::Binary, spec.nullable),
                Arc::new(arr),
            )
        }
        ColKind::FixedSizeBinary16 | ColKind::Uuid => {
            let items: Vec<Option<[u8; 16]>> = (0..rows)
                .map(|r| {
                    valid[r].then(|| {
                        let mut b = [0u8; 16];
                        match dist {
                            ValueDist::LowCardinality => {
                                let k = rng.pick(&[0u8, 1, 2, 0x7f, 0x80, 0xff]);
                                b.fill(k);
                            }
                            ValueDist::Clustered => {
                                b[0..8].copy_from_slice(&(r as u64).to_be_bytes());
                                b[8..16].copy_from_slice(&0x0123_4567_89ab_cdef_u64.to_be_bytes());
                            }
                            _ => {
                                b[0..8].copy_from_slice(&rng.u64().to_le_bytes());
                                b[8..16].copy_from_slice(&rng.u64().to_le_bytes());
                            }
                        }
                        b
                    })
                })
                .collect();
            let arr = if rows == 0 {
                FixedSizeBinaryArray::new_null(16, 0)
            } else {
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                    items
                        .iter()
                        .map(|opt| opt.as_ref().map(<[u8; 16]>::as_slice)),
                    16,
                )
                .expect("valid FixedSizeBinary(16)")
            };
            let mut field = ArrowField::new(
                &spec.name,
                ArrowDataType::FixedSizeBinary(16),
                spec.nullable,
            );
            if matches!(spec.kind, ColKind::Uuid) {
                let mut meta = HashMap::new();
                meta.insert("ARROW:extension:name".to_owned(), "arrow.uuid".to_owned());
                field = field.with_metadata(meta);
            }
            (field, Arc::new(arr))
        }
        ColKind::StructProfile => {
            build_struct_profile(rng, &spec.name, spec.nullable, &valid, rows)
        }
        ColKind::ListInt32 => build_list_i32(rng, &spec.name, spec.nullable, &valid, rows),
        ColKind::ListStruct => build_list_struct(rng, &spec.name, spec.nullable, &valid, rows),
        ColKind::MapInt32Utf8 => build_map_i32_utf8(rng, &spec.name, spec.nullable, &valid, rows),
        ColKind::MapUtf8Int32 => build_map_utf8_i32(rng, &spec.name, spec.nullable, &valid, rows),
    }
}

fn build_struct_profile(
    rng: &mut Rng,
    name: &str,
    nullable: bool,
    outer_valid: &[bool],
    rows: usize,
) -> (ArrowField, ArrayRef) {
    let b_nullable = rng.below(4) != 0;
    let b_arr: Int32Array = (0..rows)
        .map(|r| {
            if b_nullable && rng.below(5) == 0 {
                None
            } else {
                Some(((r as i32) * 7 - 21) ^ (rng.below(16) as i32))
            }
        })
        .collect();

    let labels = ["10", "-5", "42", "0", "alpha", "beta", ""];
    let label_arr: StringArray = (0..rows)
        .map(|r| (rng.below(4) != 0 || r % 3 == 0).then(|| rng.pick(&labels)))
        .collect();

    let flag_arr: BooleanArray = (0..rows)
        .map(|_| (rng.below(5) != 0).then(|| rng.bool()))
        .collect();

    // Inner nested struct with its own independent validity bitmap!
    let nested_fields = ArrowFields::from(vec![
        ArrowField::new("x", ArrowDataType::Int64, true),
        ArrowField::new("tag", ArrowDataType::Utf8, true),
    ]);
    let x_arr: Int64Array = (0..rows)
        .map(|r| (rng.below(4) != 0).then(|| (r as i64) * 100 - 500))
        .collect();
    let tag_arr: StringArray = (0..rows)
        .map(|_| (rng.below(4) != 0).then(|| rng.pick(&["t0", "t1", "long_nested_tag_value"])))
        .collect();
    let inner_nulls = NullBuffer::from((0..rows).map(|_| rng.below(4) != 0).collect::<Vec<bool>>());
    let inner_struct = StructArray::try_new(
        nested_fields.clone(),
        vec![Arc::new(x_arr), Arc::new(tag_arr)],
        Some(inner_nulls),
    )
    .expect("valid inner StructArray");

    let fields = ArrowFields::from(vec![
        ArrowField::new("b", ArrowDataType::Int32, b_nullable),
        ArrowField::new("label", ArrowDataType::Utf8, true),
        ArrowField::new("flag", ArrowDataType::Boolean, true),
        ArrowField::new("nested", ArrowDataType::Struct(nested_fields), true),
    ]);
    let outer_nulls = nullable.then(|| NullBuffer::from(outer_valid.to_vec()));
    let arr = StructArray::try_new(
        fields.clone(),
        vec![
            Arc::new(b_arr),
            Arc::new(label_arr),
            Arc::new(flag_arr),
            Arc::new(inner_struct),
        ],
        outer_nulls,
    )
    .expect("valid outer StructArray");
    (
        ArrowField::new(name, ArrowDataType::Struct(fields), nullable),
        Arc::new(arr),
    )
}

fn build_list_i32(
    rng: &mut Rng,
    name: &str,
    nullable: bool,
    outer_valid: &[bool],
    rows: usize,
) -> (ArrowField, ArrayRef) {
    let mut builder = ListBuilder::new(Int32Builder::new());
    for &is_valid in outer_valid.iter().take(rows) {
        if nullable && !is_valid {
            builder.append(false);
            continue;
        }
        // Covers empty list `[]`, `[None]`, `[None, 1]`, and multi-element lists.
        let len = rng.pick(&[0usize, 1, 1, 2, 3, 5]);
        for _ in 0..len {
            if rng.below(4) == 0 {
                builder.values().append_null();
            } else {
                builder
                    .values()
                    .append_value(rng.pick(&[-10, -1, 0, 1, 7, 42, 999]));
            }
        }
        builder.append(true);
    }
    let arr = builder.finish();
    let field = ArrowField::new(name, arr.data_type().clone(), nullable);
    (field, Arc::new(arr))
}

fn build_list_struct(
    rng: &mut Rng,
    name: &str,
    nullable: bool,
    outer_valid: &[bool],
    rows: usize,
) -> (ArrowField, ArrayRef) {
    let item_fields = vec![
        ArrowField::new("k", ArrowDataType::Int32, true),
        ArrowField::new("v", ArrowDataType::Utf8, true),
    ];
    let struct_builder = StructBuilder::new(
        item_fields,
        vec![
            Box::new(Int32Builder::new()),
            Box::new(StringBuilder::new()),
        ],
    );
    let mut builder = ListBuilder::new(struct_builder);
    for &is_valid in outer_valid.iter().take(rows) {
        if nullable && !is_valid {
            builder.append(false);
            continue;
        }
        let len = rng.pick(&[0usize, 1, 2, 3]);
        for idx in 0..len {
            let elem_valid = rng.below(5) != 0;
            {
                let kb = builder
                    .values()
                    .field_builder::<Int32Builder>(0)
                    .expect("k builder");
                if elem_valid && rng.below(4) != 0 {
                    kb.append_value((idx as i32) * 10 + (rng.below(5) as i32));
                } else {
                    kb.append_null();
                }
            }
            {
                let vb = builder
                    .values()
                    .field_builder::<StringBuilder>(1)
                    .expect("v builder");
                if elem_valid && rng.below(4) != 0 {
                    vb.append_value(rng.pick(&["x", "yy", "long_elem_string_val"]));
                } else {
                    vb.append_null();
                }
            }
            builder.values().append(elem_valid);
        }
        builder.append(true);
    }
    let arr = builder.finish();
    let field = ArrowField::new(name, arr.data_type().clone(), nullable);
    (field, Arc::new(arr))
}

fn build_map_i32_utf8(
    rng: &mut Rng,
    name: &str,
    nullable: bool,
    outer_valid: &[bool],
    rows: usize,
) -> (ArrowField, ArrayRef) {
    let mut builder = MapBuilder::new(None, Int32Builder::new(), StringBuilder::new());
    let candidate_keys = [1_i32, 2, 3, -1, 0, 42];
    for &is_valid in outer_valid.iter().take(rows) {
        if nullable && !is_valid {
            builder.append(false).expect("append null map");
            continue;
        }
        let count = rng.pick(&[0usize, 1, 2, 3]);
        let offset = rng.below(candidate_keys.len());
        for i in 0..count {
            let key = candidate_keys[(offset + i) % candidate_keys.len()];
            builder.keys().append_value(key);
            if rng.below(4) == 0 {
                builder.values().append_null();
            } else {
                builder
                    .values()
                    .append_value(rng.pick(&["v1", "v2", "", "long_map_value_entry"]));
            }
        }
        builder.append(true).expect("append map entry");
    }
    let arr = builder.finish();
    let field = ArrowField::new(name, arr.data_type().clone(), nullable);
    (field, Arc::new(arr))
}

fn build_map_utf8_i32(
    rng: &mut Rng,
    name: &str,
    nullable: bool,
    outer_valid: &[bool],
    rows: usize,
) -> (ArrowField, ArrayRef) {
    let mut builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    let candidate_keys = ["k1", "k2", "k3", "tier", "score"];
    for &is_valid in outer_valid.iter().take(rows) {
        if nullable && !is_valid {
            builder.append(false).expect("append null map");
            continue;
        }
        let count = rng.pick(&[0usize, 1, 2, 3]);
        let offset = rng.below(candidate_keys.len());
        for i in 0..count {
            let key = candidate_keys[(offset + i) % candidate_keys.len()];
            builder.keys().append_value(key);
            if rng.below(4) == 0 {
                builder.values().append_null();
            } else {
                builder.values().append_value(rng.pick(&[-7, 0, 1, 10, 99]));
            }
        }
        builder.append(true).expect("append map entry");
    }
    let arr = builder.finish();
    let field = ArrowField::new(name, arr.data_type().clone(), nullable);
    (field, Arc::new(arr))
}
