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

use std::collections::BTreeMap;
use std::io::Cursor;
use std::io::Seek;
use std::io::SeekFrom;
use std::sync::Arc;

use bytes::Bytes;
use goose_format::FormatErrorKind;
use goose_format::MAGIC;
use goose_format::catalog::SortKey;
use goose_format::file::DEFAULT_TAIL_READ_BYTES;
use goose_format::file::FILE_HEADER_BYTES;
use goose_format::file::FILE_TRAILER_BYTES;
use goose_format::file::FILE_VERSION;
use goose_format::file::FileHeader;
use goose_format::file::FileTrailer;
use goose_format::file::MAX_FOOTER_BYTES;
use goose_format::fsst::FsstTable;
use goose_format::paged::PageDecompressor;
use goose_format::paged::PageIndex;
use goose_format::paged::StripeDecomp;
use goose_format::test_utils::DATA_START;
use goose_format::test_utils::FOOTER_CODEC_LZ4;
use goose_format::test_utils::FOOTER_CODEC_NONE;
use goose_format::test_utils::rkyv;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::GooseWriteOptions as WriteOptions;
use goose_lakehouse::test_utils::goose_db::codec::ColumnDecodeContext;
use goose_lakehouse::test_utils::goose_db::codec::DecodedPageOffsetsExt as _;
use goose_lakehouse::test_utils::goose_db::codec::GooseFileView;
use goose_lakehouse::test_utils::goose_db::codec::GooseFileWriter;
use goose_lakehouse::test_utils::goose_db::codec::PageDecodeScratch;
use goose_lakehouse::test_utils::goose_db::codec::PagedColumnMetaExt as _;
use goose_lakehouse::test_utils::goose_db::codec::SharedDict;
use goose_lakehouse::test_utils::goose_db::codec::decode_dict_vector;
use goose_lakehouse::test_utils::goose_db::codec::decode_page;
use goose_vector::RowVector;
use goose_vector::Vector;

fn resign_trailer(buf: &mut [u8]) {
    let start = buf.len() - FILE_TRAILER_BYTES;
    let crc = crc32fast::hash(&buf[start..start + 44]);
    buf[start + 44..start + 48].copy_from_slice(&crc.to_le_bytes());
}

fn sample_schema() -> Schema {
    Schema::new(vec![
        Field::new("flag", DataType::Boolean, true),
        Field::new("i32_col", DataType::Int32, true),
        Field::new("i64_col", DataType::Int64, false),
        Field::new("f64_col", DataType::Float64, true),
        Field::new("date_col", DataType::Date32, true),
        Field::new("ts_col", DataType::TimestampMicros, true),
        Field::new("dec_narrow", DataType::Decimal(10, 2), true),
        Field::new("dec_wide", DataType::Decimal(28, 4), true),
        Field::new("str_col", DataType::Utf8, true),
        Field::new("bin_col", DataType::Binary, true),
    ])
}

fn make_batch(schema: &Schema, start: i64, len: usize) -> RowVector {
    let mut flags = Vec::with_capacity(len);
    let mut i32s = Vec::with_capacity(len);
    let mut i64s = Vec::with_capacity(len);
    let mut f64s = Vec::with_capacity(len);
    let mut dates = Vec::with_capacity(len);
    let mut tss = Vec::with_capacity(len);
    let mut dec_narrow = Vec::with_capacity(len);
    let mut dec_wide = Vec::with_capacity(len);
    let mut strs = Vec::with_capacity(len);
    let mut bins = Vec::with_capacity(len);

    for offset in 0..len {
        let v = start + offset as i64;
        let is_null = v % 7 == 0;
        flags.push(if is_null {
            ScalarValue::Null(DataType::Boolean)
        } else {
            ScalarValue::Boolean(v % 2 == 0)
        });
        i32s.push(if is_null {
            ScalarValue::Null(DataType::Int32)
        } else {
            ScalarValue::Int32(v as i32)
        });
        i64s.push(ScalarValue::Int64(v * 10));
        f64s.push(if is_null {
            ScalarValue::Null(DataType::Float64)
        } else {
            ScalarValue::Float64(v as f64 * 0.25)
        });
        dates.push(if is_null {
            ScalarValue::Null(DataType::Date32)
        } else {
            ScalarValue::Date32(19_000 + v as i32)
        });
        tss.push(if is_null {
            ScalarValue::Null(DataType::TimestampMicros)
        } else {
            ScalarValue::TimestampMicros(1_700_000_000_000_000 + v * 1_000)
        });
        dec_narrow.push(if is_null {
            ScalarValue::Null(DataType::Decimal(10, 2))
        } else {
            ScalarValue::Decimal128(i128::from(v) * 125, 10, 2)
        });
        dec_wide.push(if is_null {
            ScalarValue::Null(DataType::Decimal(28, 4))
        } else {
            ScalarValue::Decimal128(i128::from(v) * 1_000_000_000_000_000_000i128 + 7, 28, 4)
        });
        strs.push(if is_null {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(format!("row-{v:05}"))
        });
        bins.push(if is_null {
            ScalarValue::Null(DataType::Binary)
        } else {
            ScalarValue::Binary(vec![(v & 0xff) as u8, ((v >> 8) & 0xff) as u8, 0xAB])
        });
    }

    let cols = vec![
        Vector::from_scalars(&DataType::Boolean, &flags).unwrap(),
        Vector::from_scalars(&DataType::Int32, &i32s).unwrap(),
        Vector::from_scalars(&DataType::Int64, &i64s).unwrap(),
        Vector::from_scalars(&DataType::Float64, &f64s).unwrap(),
        Vector::from_scalars(&DataType::Date32, &dates).unwrap(),
        Vector::from_scalars(&DataType::TimestampMicros, &tss).unwrap(),
        Vector::from_scalars(&DataType::Decimal(10, 2), &dec_narrow).unwrap(),
        Vector::from_scalars(&DataType::Decimal(28, 4), &dec_wide).unwrap(),
        Vector::from_scalars(&DataType::Utf8, &strs).unwrap(),
        Vector::from_scalars(&DataType::Binary, &bins).unwrap(),
    ];
    RowVector::new(Arc::new(schema.clone()), cols).unwrap()
}

#[test]
fn narrow_decimal_stripes_match_wide_coefficients() {
    let decimal = DataType::Decimal(18, 2);
    let schema = Schema::new(vec![Field::new("d", decimal.clone(), true)]);
    let encode = |physical: DataType, value: ScalarValue, split: bool| {
        let values = [value.clone(), ScalarValue::Null(physical.clone()), value];
        let column = Vector::from_scalars(&physical, &values).unwrap();
        let batch = RowVector::new(
            Arc::new(Schema::new(vec![Field::new("d", physical, true)])),
            vec![column],
        )
        .unwrap();
        let mut writer = GooseFileWriter::new_stream(
            Vec::new(),
            &schema,
            WriteOptions::default(),
            vec![],
            BTreeMap::new(),
        )
        .unwrap();
        if split {
            writer.write_batch(&batch.slice(0, 1)).unwrap();
            writer.write_batch(&batch.slice(1, 2)).unwrap();
        } else {
            writer.write_batch(&batch).unwrap();
        }
        writer.finish().unwrap().0
    };
    let wide = encode(decimal, ScalarValue::Decimal128(-123, 18, 2), false);
    for split in [false, true] {
        assert_eq!(
            encode(DataType::Int64, ScalarValue::Int64(-123), split),
            wide
        );
        assert_eq!(
            encode(DataType::Int32, ScalarValue::Int32(-123), split),
            wide
        );
    }
}

#[test]
fn single_batch_null_column_widens_to_target_field_type() {
    let target = DataType::Int64;
    let schema = Schema::new(vec![Field::new("n", target.clone(), true)]);
    let encode = |physical: DataType| {
        let column = Vector::new_null(physical.clone(), 3);
        let batch = RowVector::new(
            Arc::new(Schema::new(vec![Field::new("n", physical, true)])),
            vec![column],
        )
        .unwrap();
        let mut writer = GooseFileWriter::new_stream(
            Vec::new(),
            &schema,
            WriteOptions::default(),
            vec![],
            BTreeMap::new(),
        )
        .unwrap();
        writer.write_batch(&batch).unwrap();
        writer.finish().unwrap().0
    };
    assert_eq!(encode(DataType::Null), encode(target));
}

fn write_sample(rows: usize, target_stripe_rows: usize) -> Vec<u8> {
    let schema = sample_schema();
    let opts = WriteOptions {
        stripe_rows: Some(target_stripe_rows),
        ..WriteOptions::default()
    };
    let sort_keys = vec![SortKey {
        field_id: 2,
        descending: false,
        nulls_first: false,
    }];
    let mut metadata = BTreeMap::new();
    metadata.insert("writer".into(), "fmt1-test".into());

    let field_ids: Vec<i32> = (101..101 + schema.len() as i32).collect();
    let mut writer =
        GooseFileWriter::new(Cursor::new(Vec::new()), &schema, opts, sort_keys, metadata)
            .unwrap()
            .with_assigned_field_ids(&field_ids)
            .unwrap();

    if rows > 0 {
        let mut written = 0usize;
        while written < rows {
            let chunk = (rows - written).min(53);
            let batch = make_batch(&schema, written as i64, chunk);
            writer.write_batch(&batch).unwrap();
            written += chunk;
        }
    }

    let (cursor, receipt) = writer.finish().unwrap();
    let bytes = cursor.into_inner();
    assert_eq!(receipt.rows, rows as u64);
    assert_eq!(receipt.file_bytes, bytes.len() as u64);
    bytes
}

#[test]
fn writer_rejects_rewound_nonempty_output() {
    let mut output = Cursor::new(write_sample(256, 64));
    assert!(
        GooseFileWriter::new(
            &mut output,
            &sample_schema(),
            WriteOptions::default(),
            Vec::new(),
            BTreeMap::new(),
        )
        .is_err()
    );
}

#[test]
fn empty_table_round_trip() {
    let bytes = write_sample(0, 64);
    assert!(bytes.len() as u64 >= (FILE_HEADER_BYTES + FILE_TRAILER_BYTES) as u64);
    assert_eq!(&bytes[0..8], MAGIC);

    let header = FileHeader::decode(&bytes).unwrap();
    assert_eq!(header, FileHeader::v1());

    let view = GooseFileView::open_bytes(&bytes).unwrap();
    assert_eq!(view.trailer.version, FILE_VERSION);
    assert_eq!(view.trailer.footer_offset, DATA_START);
    assert_eq!(view.trailer.footer_codec, FOOTER_CODEC_NONE);
    assert_eq!(view.total_rows, 0);
    assert_eq!(view.num_stripes(), 0);
    assert_eq!(
        view.metadata.get("writer").map(String::as_str),
        Some("fmt1-test")
    );
    assert_eq!(
        view.assigned_field_ids(),
        Some((101..111).collect::<Vec<u32>>())
    );
    view.validate_all_stripes().unwrap();

    // 1-GET open from tail must never call read_range when the whole file fits in tail.
    let view_tail = GooseFileView::open_from_tail(bytes.len() as u64, &bytes, |_, _| {
        panic!("1-GET open must not issue a second range read");
    })
    .unwrap();
    assert_eq!(view_tail.total_rows, 0);
}

#[test]
fn multi_stripe_all_types_round_trip_and_page_decode() {
    let total_rows = 200;
    let bytes = write_sample(total_rows, 64);
    let view = GooseFileView::open_bytes(&bytes).unwrap();
    assert_eq!(view.total_rows, total_rows as u64);
    assert!(
        view.num_stripes() >= 3,
        "expected multiple stripes, got {}",
        view.num_stripes()
    );
    assert_eq!(view.sort_keys.len(), 1);
    assert_eq!(view.sort_keys[0].field_id, 2);
    view.validate_all_stripes().unwrap();

    // Verify stripe 0 begins right at or after DATA_START (12), never wasting 160B v2 roots.
    let s0 = view.stripe(0).unwrap();
    let c0_meta = s0.column(0).unwrap().paged_meta().unwrap();
    assert!(
        c0_meta.data_offset >= DATA_START && c0_meta.data_offset < 160,
        "expected v3 stripe 0 data near offset 12, got {}",
        c0_meta.data_offset
    );

    // Decode all stripes & columns back via PageIndex + decode_v2_page and verify exact values.
    let mut row_cursor = 0i64;
    let mut scratch = PageDecodeScratch::default();
    for s_idx in 0..view.num_stripes() {
        let stripe = view.stripe(s_idx).unwrap();
        let expected_batch = make_batch(&view.ir_schema, row_cursor, stripe.num_rows() as usize);
        for (col_idx, field) in view.ir_schema.fields.iter().enumerate() {
            let chunk = stripe.column(col_idx).unwrap();
            let meta = chunk.paged_meta().unwrap();
            let pi_span = meta.page_index;
            let pi_slice = &bytes[pi_span.offset as usize
                ..(pi_span.offset + u64::from(pi_span.compressed_len)) as usize];
            let page_index = PageIndex::decode(pi_slice, meta.page_count, meta.data_len).unwrap();

            let narrow_dec = meta.is_narrow_decimal(&field.data_type);
            let dict = meta.dict.map(|span| {
                let raw = &bytes
                    [span.offset as usize..(span.offset + u64::from(span.compressed_len)) as usize];
                SharedDict::from_vector(
                    decode_dict_vector(raw, &field.data_type, narrow_dec).unwrap(),
                )
            });
            let fsst = meta.fsst.map(|span| {
                let raw = &bytes
                    [span.offset as usize..(span.offset + u64::from(span.compressed_len)) as usize];
                FsstTable::deserialize(raw).unwrap()
            });
            let zstd_dict = meta.zstd_dict.map(|span| {
                &bytes
                    [span.offset as usize..(span.offset + u64::from(span.compressed_len)) as usize]
            });
            let offsets = meta.offsets.map(|span| {
                let raw = bytes::Bytes::copy_from_slice(
                    &bytes[span.offset as usize
                        ..(span.offset + u64::from(span.compressed_len)) as usize],
                );
                goose_format::paged::OffsetsBlock::decode(
                    raw,
                    meta.page_count,
                    field.data_type == DataType::Utf8,
                )
                .unwrap()
            });
            let mut decomp = PageDecompressor::new(zstd_dict).unwrap();
            let mut ctx = StripeDecomp::new();

            let mut decoded_rows = 0usize;
            for (page_idx, entry) in page_index.pages.iter().enumerate() {
                let page_offsets = offsets.as_ref().map(|ob| {
                    ob.decode_page(
                        page_idx,
                        entry.num_rows as usize,
                        entry.null_count,
                        &mut decomp,
                        &mut ctx,
                        &mut scratch.tmp_u64,
                    )
                    .unwrap()
                });
                let decode_ctx = ColumnDecodeContext {
                    field,
                    physical_type: meta.physical_type,
                    emit_narrow_i64: false,
                    dict: dict.as_ref(),
                    fsst: fsst.as_ref(),
                    page_offsets: page_offsets.as_ref(),
                };
                let page_start = (meta.data_offset + u64::from(entry.rel_offset)) as usize;
                let page_end = page_start + entry.compressed_len as usize;
                let raw = decomp
                    .decompress(
                        &bytes[page_start..page_end],
                        entry.uncompressed_len as usize,
                        entry.codec(),
                        &mut ctx,
                    )
                    .unwrap();
                let vec = decode_page(raw, entry, decode_ctx, &mut scratch).unwrap();
                for r in 0..vec.len() {
                    let got = vec.get_scalar(r);
                    let want = expected_batch.columns[col_idx].get_scalar(decoded_rows + r);
                    assert_eq!(
                        got,
                        want,
                        "mismatch at stripe={s_idx} col={} row={}",
                        field.name,
                        decoded_rows + r
                    );
                }
                decoded_rows += vec.len();
            }
            assert_eq!(decoded_rows, stripe.num_rows() as usize);
        }
        row_cursor += stripe.num_rows() as i64;
    }
    assert_eq!(row_cursor, total_rows as i64);
}

#[test]
fn open_from_tail_one_get_and_two_get_paths() {
    let bytes = write_sample(180, 64);
    let file_len = bytes.len() as u64;

    // 1-GET path: 64 KiB tail window covers the entire footer.
    let tail_len = (file_len.min(DEFAULT_TAIL_READ_BYTES)) as usize;
    let tail_64k = &bytes[bytes.len() - tail_len..];
    let mut range_calls = 0usize;
    let view1 = GooseFileView::open_from_tail(file_len, tail_64k, |_, _| {
        range_calls += 1;
        panic!("footer fits in 64 KiB tail; expected 0 range reads");
    })
    .unwrap();
    assert_eq!(range_calls, 0);
    assert_eq!(view1.total_rows, 180);

    // 2-GET path: only the 56-byte trailer was pre-fetched.
    let tail_56 = &bytes[bytes.len() - FILE_TRAILER_BYTES..];
    let mut fetched_spans = Vec::new();
    let view2 = GooseFileView::open_from_tail(file_len, tail_56, |offset, size| {
        fetched_spans.push((offset, size));
        Ok(Bytes::copy_from_slice(
            &bytes[offset as usize..offset as usize + size],
        ))
    })
    .unwrap();
    assert_eq!(
        fetched_spans,
        vec![(
            view2.trailer.footer_offset,
            view2.trailer.footer_comp_len as usize
        )]
    );
    assert_eq!(view2.total_rows, 180);

    // Short read from read_range must fail with DataCorruption.
    let err = GooseFileView::open_from_tail(file_len, tail_56, |offset, size| {
        Ok(Bytes::copy_from_slice(
            &bytes[offset as usize..offset as usize + size - 1],
        ))
    })
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn large_footer_uses_lz4_and_round_trips() {
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let mut metadata = BTreeMap::new();
    // Push uncompressed footer cleanly past 64 KiB with repetitive compressible metadata.
    for i in 0..800 {
        metadata.insert(
            format!("meta_key_{i:04}"),
            format!("compressible_metadata_value_for_fmt1_lz4_footer_test_{i:04}_padding_padding"),
        );
    }
    let mut writer = GooseFileWriter::new(
        Cursor::new(Vec::new()),
        &schema,
        WriteOptions::default(),
        Vec::new(),
        metadata,
    )
    .unwrap();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(3),
                    ScalarValue::Int64(4),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    writer.write_batch(&batch).unwrap();
    let (cursor, receipt) = writer.finish().unwrap();
    let bytes = cursor.into_inner();
    assert!(receipt.footer_uncompressed_bytes > 64 * 1024);

    let view = GooseFileView::open_bytes(&bytes).unwrap();
    assert_eq!(view.trailer.footer_codec, FOOTER_CODEC_LZ4);
    assert!(view.trailer.footer_comp_len < view.trailer.footer_uncomp_len);
    assert_eq!(view.total_rows, 4);
    assert_eq!(view.metadata.len(), 800);
    view.validate_all_stripes().unwrap();

    // Verify 2-GET open from 56-byte tail also decompresses LZ4 footer cleanly.
    let tail_56 = &bytes[bytes.len() - FILE_TRAILER_BYTES..];
    {
        let host = goose_ir::GlobalContext::isolated()
            .cgroup_memory_limit_bytes(Some(64 << 10))
            .build();
        let err = GooseFileView::open_from_tail_with_reserve(
            bytes.len() as u64,
            tail_56,
            |_, _| panic!("oversized decompression must be rejected before fetching"),
            |n| {
                goose_vector::eval_memory::ReadBudget::current_for_host(&host)
                    .reserve(n, "Goose footer")
            },
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    }
    let view2 = GooseFileView::open_from_tail(bytes.len() as u64, tail_56, |offset, size| {
        Ok(Bytes::copy_from_slice(
            &bytes[offset as usize..offset as usize + size],
        ))
    })
    .unwrap();
    assert_eq!(view2.metadata.len(), 800);
    assert_eq!(view2.total_rows, 4);
}

#[test]
fn trailer_and_header_fail_closed_validation_matrix() {
    let valid = write_sample(32, 32);
    let len = valid.len() as u64;

    // 1. File too small (< 68 bytes).
    assert_eq!(
        FileTrailer::decode(&valid[valid.len() - FILE_TRAILER_BYTES..], 67)
            .unwrap_err()
            .kind,
        FormatErrorKind::DataCorruption
    );
    assert_eq!(
        FileTrailer::decode(&valid[valid.len() - 55..], len)
            .unwrap_err()
            .kind,
        FormatErrorKind::DataCorruption
    );

    // 2. Bad trailer magic.
    let mut bad_magic = valid.clone();
    *bad_magic.last_mut().unwrap() ^= 0xFF;
    assert_eq!(
        GooseFileView::open_bytes(&bad_magic).unwrap_err().code,
        ErrorCode::DataCorruption
    );

    // 3. Bad trailer CRC32 (flip a bit in [0..44] without re-signing).
    let mut bad_crc = valid.clone();
    let t_start = bad_crc.len() - FILE_TRAILER_BYTES;
    bad_crc[t_start] ^= 0x01;
    assert_eq!(
        GooseFileView::open_bytes(&bad_crc).unwrap_err().code,
        ErrorCode::DataCorruption
    );

    // 4. Unsupported version (v2 and v4) fail closed even with valid trailer CRC.
    for bad_ver in [0u16, 2u16, 3u16] {
        let mut buf = valid.clone();
        buf[t_start + 22..t_start + 24].copy_from_slice(&bad_ver.to_le_bytes());
        resign_trailer(&mut buf);
        let err = FileTrailer::decode(&buf, len).unwrap_err();
        assert_eq!(err.kind, FormatErrorKind::DataCorruption);
        assert!(
            err.to_string().contains(&format!("version {bad_ver}")),
            "expected version diagnostic for v{bad_ver}, got: {err}"
        );
    }

    // 5. Non-zero reserved byte (21) and reserved2 (40..44) fail closed.
    for (rel, val) in [(21usize, 1u8), (40usize, 1u8)] {
        let mut buf = valid.clone();
        buf[t_start + rel] = val;
        resign_trailer(&mut buf);
        assert_eq!(
            FileTrailer::decode(&buf, len).unwrap_err().kind,
            FormatErrorKind::DataCorruption
        );
    }

    // 6. Unknown incompat_features fails closed; unknown ro_compat_features is allowed on read.
    let mut incompat = valid.clone();
    incompat[t_start + 24..t_start + 32].copy_from_slice(&1u64.to_le_bytes());
    resign_trailer(&mut incompat);
    assert_eq!(
        GooseFileView::open_bytes(&incompat).unwrap_err().code,
        ErrorCode::DataCorruption
    );

    let mut ro_compat = valid.clone();
    ro_compat[t_start + 32..t_start + 40].copy_from_slice(&(1u64 << 3).to_le_bytes());
    resign_trailer(&mut ro_compat);
    let ro_view = GooseFileView::open_bytes(&ro_compat).unwrap();
    assert_eq!(ro_view.trailer.ro_compat_features, 1u64 << 3);

    // 7. Invalid footer codec (2).
    let mut bad_codec = valid.clone();
    bad_codec[t_start + 20] = 2;
    resign_trailer(&mut bad_codec);
    assert_eq!(
        FileTrailer::decode(&bad_codec, len).unwrap_err().kind,
        FormatErrorKind::DataCorruption
    );

    // 8. Footer offset < 12 or not ending at file_len - 56.
    let mut bad_offset = valid.clone();
    bad_offset[t_start..t_start + 8].copy_from_slice(&8u64.to_le_bytes());
    resign_trailer(&mut bad_offset);
    assert_eq!(
        FileTrailer::decode(&bad_offset, len).unwrap_err().kind,
        FormatErrorKind::DataCorruption
    );

    // 9. Zip-bomb: footer_uncomp_len > MAX_FOOTER_BYTES rejected BEFORE read_range is called.
    let mut zip_bomb = valid.clone();
    zip_bomb[t_start + 20] = FOOTER_CODEC_LZ4;
    zip_bomb[t_start + 12..t_start + 16]
        .copy_from_slice(&((MAX_FOOTER_BYTES as u32) + 1).to_le_bytes());
    resign_trailer(&mut zip_bomb);
    let err = GooseFileView::open_from_tail(len, &zip_bomb[t_start..], |_, _| {
        panic!("zip-bomb must be rejected before issuing read_range");
    })
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 10. LZ4 compressed length exceeding max output bound for declared uncompressed length.
    let mut huge_lz4 = valid.clone();
    huge_lz4[t_start + 20] = FOOTER_CODEC_LZ4;
    huge_lz4[t_start + 12..t_start + 16].copy_from_slice(&1u32.to_le_bytes());
    resign_trailer(&mut huge_lz4);
    assert_eq!(
        FileTrailer::decode(&huge_lz4, len).unwrap_err().kind,
        FormatErrorKind::DataCorruption
    );

    // 11. Uncompressed codec with footer_comp_len != footer_uncomp_len.
    let mut len_mismatch = valid.clone();
    len_mismatch[t_start + 12..t_start + 16].copy_from_slice(&1u32.to_le_bytes());
    resign_trailer(&mut len_mismatch);
    assert_eq!(
        FileTrailer::decode(&len_mismatch, len).unwrap_err().kind,
        FormatErrorKind::DataCorruption
    );

    // 12. Bad footer CRC32.
    let mut bad_footer_crc = valid.clone();
    bad_footer_crc[t_start + 16] ^= 0x01;
    resign_trailer(&mut bad_footer_crc);
    assert_eq!(
        GooseFileView::open_bytes(&bad_footer_crc).unwrap_err().code,
        ErrorCode::DataCorruption
    );

    // 13. Corrupted rkyv payload with valid footer_crc32 and trailer_crc32.
    let orig_view = GooseFileView::open_bytes(&valid).unwrap();
    let f_start = orig_view.trailer.footer_offset as usize;
    let f_len = orig_view.trailer.footer_comp_len as usize;
    let mut bad_rkyv = valid.clone();
    bad_rkyv[f_start..f_start + f_len].fill(0xA5);
    let new_fcrc = crc32fast::hash(&bad_rkyv[f_start..f_start + f_len]);
    bad_rkyv[t_start + 16..t_start + 20].copy_from_slice(&new_fcrc.to_le_bytes());
    resign_trailer(&mut bad_rkyv);
    assert_eq!(
        GooseFileView::open_bytes(&bad_rkyv).unwrap_err().code,
        ErrorCode::DataCorruption
    );

    // 14. Corrupt front FileHeader rejected by both open_bytes and open_from_tail (tail_start ==
    //     0).
    let mut bad_hdr = valid.clone();
    bad_hdr[8..10].copy_from_slice(&2u16.to_le_bytes()); // v2 header
    assert_eq!(
        GooseFileView::open_bytes(&bad_hdr).unwrap_err().code,
        ErrorCode::DataCorruption
    );
    assert_eq!(
        GooseFileView::open_from_tail(len, &bad_hdr, |_, _| unreachable!())
            .unwrap_err()
            .code,
        ErrorCode::DataCorruption
    );

    let mut bad_hdr_flags = valid.clone();
    bad_hdr_flags[10..12].copy_from_slice(&1u16.to_le_bytes());
    assert_eq!(
        FileHeader::decode(&bad_hdr_flags).unwrap_err().kind,
        FormatErrorKind::DataCorruption
    );

    // 15. GooseFileWriter requires output positioned at offset 0.
    let mut cursor = Cursor::new(vec![0u8; 4]);
    cursor.seek(SeekFrom::Start(4)).unwrap();
    assert!(
        GooseFileWriter::new(
            cursor,
            &sample_schema(),
            WriteOptions::default(),
            Vec::new(),
            BTreeMap::new(),
        )
        .is_err()
    );
}

#[test]
fn truncation_and_bit_flip_fuzz_never_panics() {
    let valid = write_sample(64, 32);
    let view = GooseFileView::open_bytes(&valid).unwrap();
    let f_start = view.trailer.footer_offset as usize;
    let t_start = valid.len() - FILE_TRAILER_BYTES;

    // Every truncation length < full length must fail cleanly without panicking.
    for trunc in 0..valid.len() {
        let err = GooseFileView::open_bytes(&valid[..trunc]).unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption, "trunc={trunc}");
    }

    // Flip every byte in header and trailer -> must reject cleanly.
    for pos in (0..FILE_HEADER_BYTES).chain(t_start..valid.len()) {
        let mut buf = valid.clone();
        buf[pos] ^= 0x55;
        let err = GooseFileView::open_bytes(&buf).unwrap_err();
        assert_eq!(
            err.code,
            ErrorCode::DataCorruption,
            "header/trailer flip pos={pos}"
        );
    }

    // Flip footer bytes and re-sign CRCs -> rkyv validation + semantic checks must never panic.
    let step = ((t_start - f_start) / 64).max(1);
    for pos in (f_start..t_start).step_by(step) {
        let mut buf = valid.clone();
        buf[pos] ^= 0x80;
        let fcrc = crc32fast::hash(&buf[f_start..t_start]);
        buf[t_start + 16..t_start + 20].copy_from_slice(&fcrc.to_le_bytes());
        resign_trailer(&mut buf);
        if let Ok(v) = GooseFileView::open_bytes(&buf) {
            let _ = v.validate_all_stripes();
        }
    }
}

#[test]
fn large_page_rows_fsst_sub_blocks_stay_compressed() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "comment",
        DataType::Utf8,
        false,
    )]));
    let rows = 32_768usize;
    let phrases = [
        "carefully slyly ironic packages wake quickly around the ",
        "furiously regular deposits haggle boldly across special ",
        "blithely pending accounts sleep silently along express ",
        "quietly unusual instructions boost swiftly beside bold ",
    ];
    let strings: Vec<ScalarValue> = (0..rows)
        .map(|i| ScalarValue::Utf8(format!("{}{:06}", phrases[i % phrases.len()], i)))
        .collect();
    let raw_bytes: usize = strings
        .iter()
        .map(|s| match s {
            ScalarValue::Utf8(v) => v.len(),
            _ => 0,
        })
        .sum();
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![Vector::from_scalars(&DataType::Utf8, &strings).unwrap()],
    )
    .unwrap();

    let encode = |page_rows: usize| {
        let mut writer = GooseFileWriter::new(
            Cursor::new(Vec::new()),
            &schema,
            WriteOptions {
                page_rows: Some(page_rows),
                ..Default::default()
            },
            Vec::new(),
            BTreeMap::new(),
        )
        .unwrap();
        writer.write_batch(&batch).unwrap();
        let (cursor, receipt) = writer.finish().unwrap();
        assert_eq!(receipt.rows, rows as u64);
        cursor.into_inner()
    };

    let bytes_4k = encode(4_096);
    let bytes_64k = encode(65_536);
    assert!(
        bytes_64k.len() * 2 < raw_bytes,
        "expected 64K sub-block page to stay compressed: {} vs raw {}",
        bytes_64k.len(),
        raw_bytes
    );
    assert!(
        bytes_64k.len() <= bytes_4k.len() * 115 / 100,
        "64K page regressed sharply vs 4K: 64K={} vs 4K={}",
        bytes_64k.len(),
        bytes_4k.len()
    );
    let view = GooseFileView::open_bytes(&bytes_64k).unwrap();
    view.validate_all_stripes().unwrap();
    assert_eq!(view.options.page_rows, Some(65_536));

    // Explicit encode parallelism produces byte-identical stripes across multi-column >= 4K
    // batches.
    let multi_schema = sample_schema();
    let multi_batch = make_batch(&multi_schema, 0, 4_096);
    let encode_parallel = |parallelism: usize| {
        let active = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut writer = GooseFileWriter::new_stream(
            Vec::new(),
            &multi_schema,
            WriteOptions::default(),
            Vec::new(),
            BTreeMap::new(),
        )
        .unwrap()
        .with_parallelism(parallelism, Some(std::sync::Arc::clone(&active)));
        writer.write_batch(&multi_batch).unwrap();
        let bytes = writer.finish().unwrap().0;
        assert_eq!(active.load(std::sync::atomic::Ordering::SeqCst), 0);
        bytes
    };
    assert_eq!(encode_parallel(1), encode_parallel(4));
}

#[test]
fn footer_envelope_contiguous_trailing_pgi1_and_stream_span_flags() {
    use goose_format::stripe::STREAM_FLAG_ADVISORY;
    use goose_format::stripe::STREAM_FLAG_REQUIRED;
    use goose_format::test_utils::ArchivedFooterEnvelope;

    let bytes = write_sample(180, 64);
    let view = GooseFileView::open_bytes(&bytes).unwrap();
    view.validate_all_stripes().unwrap();

    // 1. Raw footer payload decodes zero-copy as versioned `FooterEnvelope::V1`.
    let envelope =
        rkyv::access::<ArchivedFooterEnvelope, rkyv::rancor::Error>(view.raw_footer_bytes())
            .expect("FooterEnvelope::V1 zero-copy access");
    let ArchivedFooterEnvelope::V1(archived) = envelope;
    assert_eq!(archived.total_rows.to_native(), 180);

    // 2. All chunks' `PGI1` page indexes sit contiguously right before `footer_offset`, and the
    //    single 64 KiB tail read populates `cached_page_index_bytes` with 0 extra I/O.
    let (pgi_start, pgi_end) = view.page_index_region().expect("trailing PGI1 region");
    assert_eq!(pgi_end, view.trailer.footer_offset);
    let mut cursor = pgi_start;
    for sp in archived.stripes.paged_page_index.iter() {
        let off = sp.offset.to_native();
        let len = u64::from(sp.compressed_len.to_native());
        assert_eq!(off, cursor, "PGI1 blocks must be tightly packed in order");
        let native_span = goose_format::stripe::BlockSpan {
            offset: off,
            compressed_len: sp.compressed_len.to_native(),
            uncompressed_len: sp.uncompressed_len.to_native(),
            crc32: sp.crc32.to_native(),
        };
        let cached = view
            .cached_page_index_bytes(&native_span)
            .unwrap()
            .expect("64 KiB tail read hits trailing PGI1");
        assert_eq!(cached.as_ref(), &bytes[off as usize..(off + len) as usize]);
        cursor += len;
    }
    assert_eq!(cursor, pgi_end);

    // 3. StreamSpan flags strictly enforce mutually exclusive REQUIRED / ADVISORY and reject
    //    unknown flag bits on REQUIRED streams.
    assert!(!archived.stripes.streams.is_empty());
    let first_req = archived
        .stripes
        .streams
        .iter()
        .find(|s| (s.flags.to_native() & STREAM_FLAG_REQUIRED) != 0)
        .expect("at least one required stream");
    let base_ptr = view.raw_footer_bytes().as_ptr() as usize;
    let flags_off = (&first_req.flags as *const _ as usize) - base_ptr;
    for bad_flags in [
        0u16,
        STREAM_FLAG_REQUIRED | STREAM_FLAG_ADVISORY,
        STREAM_FLAG_REQUIRED | (1 << 7),
    ] {
        let mut bad_footer = view.raw_footer_bytes().to_vec();
        bad_footer[flags_off..flags_off + 2].copy_from_slice(&bad_flags.to_le_bytes());
        let err =
            GooseFileView::from_footer_bytes(&bad_footer, view.trailer.footer_offset).unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption);
    }

    // 4. Forward-compatibility of unknown `StreamSpan::kind` (`u16 = 99`):
    //    - `STREAM_FLAG_REQUIRED` fails closed (`DataCorruption`).
    //    - `STREAM_FLAG_ADVISORY` fails open (file opens and validates cleanly).
    let mut footer = rkyv::deserialize::<
        goose_format::test_utils::GooseFileFooter,
        rkyv::rancor::Error,
    >(archived)
    .unwrap();
    let mut req_footer = rkyv::deserialize::<
        goose_format::test_utils::GooseFileFooter,
        rkyv::rancor::Error,
    >(archived)
    .unwrap();
    let dummy_span = goose_format::stripe::BlockSpan {
        offset: 12,
        compressed_len: 1,
        uncompressed_len: 1,
        crc32: 0,
    };
    let last_chunk_idx = (footer.stripes.stripe_ids.len() * footer.schema.fields.len() - 1) as u32;
    req_footer
        .stripes
        .streams
        .push(goose_format::stripe::StreamSpan {
            chunk_idx: last_chunk_idx,
            kind: 99,
            flags: STREAM_FLAG_REQUIRED,
            span: dummy_span,
        });
    let req_raw = req_footer.encode_raw().unwrap();
    let err = GooseFileView::from_footer_bytes(&req_raw, view.trailer.footer_offset).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    footer
        .stripes
        .streams
        .push(goose_format::stripe::StreamSpan {
            chunk_idx: last_chunk_idx,
            kind: 99,
            flags: STREAM_FLAG_ADVISORY,
            span: dummy_span,
        });
    let adv_raw = footer.encode_raw().unwrap();
    let adv_view = GooseFileView::from_footer_bytes(&adv_raw, view.trailer.footer_offset).unwrap();
    adv_view.validate_all_stripes().unwrap();
    assert_eq!(adv_view.total_rows, 180);
}

#[test]
fn split_varlen_offsets_roundtrip_predicates_and_zero_overhead_for_dict_const_null() {
    use goose_format::catalog::ColumnWriteOptions;
    use goose_format::paged::OffsetsBlock;
    use goose_format::paged::PageEncoding;
    use goose_function::predicate::EarlyPredicate;
    use goose_ir::BinaryOp;
    use goose_lakehouse::test_utils::goose_db::codec::decode_sub_blocks;
    use goose_lakehouse::test_utils::goose_db::codec::eval_page_predicates;
    use goose_lakehouse::test_utils::goose_db::codec::predicates_supported_by_offsets;
    use goose_vector::FlatVector;

    let num_rows = 240usize;
    let words = [
        "https://example.com/search?q=",
        "https://geeselabs.dev/docs/format/",
        "https://cdn.example.org/assets/page/",
    ];
    let mut plain_zstd = Vec::with_capacity(num_rows);
    let mut fsst_col = Vec::with_capacity(num_rows);
    let mut sub_blocks_col = Vec::with_capacity(num_rows);
    let mut binary_col = Vec::with_capacity(num_rows);
    let mut dict_col = Vec::with_capacity(num_rows);
    let mut const_col = Vec::with_capacity(num_rows);
    let mut all_null_col = Vec::with_capacity(num_rows);

    for i in 0..num_rows {
        let p = match i % 11 {
            0 => ScalarValue::Null(DataType::Utf8),
            1 => ScalarValue::Utf8(String::new()),
            2 => ScalarValue::Utf8(format!("café-東京-🚀-{i:04}")),
            _ => ScalarValue::Utf8(format!("ascii-row-payload-{i:05}")),
        };
        plain_zstd.push(p);

        let f = if i < 64 {
            ScalarValue::Utf8(format!("{}item_{:06}_alpha", words[i % words.len()], i))
        } else if i % 13 == 0 {
            ScalarValue::Null(DataType::Utf8)
        } else if i % 17 == 0 {
            ScalarValue::Utf8(String::new())
        } else if i % 19 == 0 {
            ScalarValue::Utf8(format!("{}検索_🎉_{i}", words[i % words.len()]))
        } else {
            ScalarValue::Utf8(format!("{}item_{:06}_delta", words[i % words.len()], i))
        };
        fsst_col.push(f);

        let sb = if i < 4 || i >= num_rows - 4 {
            if i % 2 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(String::new())
            }
        } else if i % 7 == 0 {
            ScalarValue::Utf8(format!("日本語{}", "x".repeat(48 * 1024)))
        } else {
            ScalarValue::Utf8(format!("blob-{i:04}-{}", "a".repeat(32 * 1024)))
        };
        sub_blocks_col.push(sb);

        binary_col.push(match i % 7 {
            0 => ScalarValue::Null(DataType::Binary),
            1 => ScalarValue::Binary(Vec::new()),
            _ => ScalarValue::Binary(vec![0xFF, 0xFE, (i & 0xFF) as u8, 0x80]),
        });
        dict_col.push(match i % 4 {
            0 => ScalarValue::Null(DataType::Utf8),
            1 => ScalarValue::Utf8(String::new()),
            2 => ScalarValue::Utf8("café".to_owned()),
            _ => ScalarValue::Utf8("alpha".to_owned()),
        });
        const_col.push(ScalarValue::Utf8("constant-value".to_owned()));
        all_null_col.push(ScalarValue::Null(DataType::Utf8));
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("plain_zstd", DataType::Utf8, true),
        Field::new("fsst_col", DataType::Utf8, true),
        Field::new("sub_blocks_col", DataType::Utf8, true),
        Field::new("binary_col", DataType::Binary, true),
        Field::new("dict_col", DataType::Utf8, true),
        Field::new("const_col", DataType::Utf8, true),
        Field::new("all_null_col", DataType::Utf8, true),
    ]));
    let batch = RowVector::new_with_rows(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(&DataType::Utf8, &plain_zstd).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &fsst_col).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &sub_blocks_col).unwrap(),
            Vector::from_scalars(&DataType::Binary, &binary_col).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &dict_col).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &const_col).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &all_null_col).unwrap(),
        ],
        num_rows,
    )
    .unwrap();

    let mut column_options = BTreeMap::new();
    column_options.insert(
        "plain_zstd".to_owned(),
        ColumnWriteOptions {
            encoding: Some("plain".to_owned()),
            compression: Some("zstd".to_owned()),
        },
    );
    column_options.insert(
        "sub_blocks_col".to_owned(),
        ColumnWriteOptions {
            encoding: Some("plain".to_owned()),
            compression: Some("lz4".to_owned()),
        },
    );
    column_options.insert(
        "binary_col".to_owned(),
        ColumnWriteOptions {
            encoding: Some("plain".to_owned()),
            compression: Some("snappy".to_owned()),
        },
    );
    column_options.insert(
        "dict_col".to_owned(),
        ColumnWriteOptions {
            encoding: Some("dictionary".to_owned()),
            compression: None,
        },
    );

    let mut writer = GooseFileWriter::new(
        Cursor::new(Vec::new()),
        &schema,
        WriteOptions {
            column_options,
            page_rows: Some(64),
            ..WriteOptions::default()
        },
        Vec::new(),
        BTreeMap::new(),
    )
    .unwrap();
    writer.write_batch(&batch).unwrap();
    let (cursor, _) = writer.finish().unwrap();
    let bytes = cursor.into_inner();

    let view = GooseFileView::open_bytes(&bytes).unwrap();
    view.validate_all_stripes().unwrap();
    let sv = view.stripe(0).unwrap();

    // Non-dict variable-width columns carry StreamKind::VarlenOffsets; Dict/Const/AllNull carry 0
    // bytes.
    for col in 0..4 {
        assert!(sv.column(col).unwrap().has_offsets(), "col {col}");
    }
    assert!(sv.column(4).unwrap().has_dict());
    assert!(!sv.column(4).unwrap().has_offsets());
    assert!(!sv.column(5).unwrap().has_offsets());
    assert!(!sv.column(6).unwrap().has_offsets());

    let mut scratch = PageDecodeScratch::new();
    for (col_idx, expected_col) in batch.columns.iter().enumerate() {
        let field = schema.field(col_idx);
        let meta = sv.column(col_idx).unwrap().paged_meta().unwrap();
        let idx_raw = &bytes[meta.page_index.offset as usize
            ..(meta.page_index.offset + u64::from(meta.page_index.compressed_len)) as usize];
        let page_index = PageIndex::decode(idx_raw, meta.page_count, meta.data_len).unwrap();
        assert_eq!(page_index.split_offsets, meta.offsets.is_some());

        let dict = meta.dict.map(|s| {
            let raw = &bytes[s.offset as usize..(s.offset + u64::from(s.compressed_len)) as usize];
            SharedDict::from_vector(decode_dict_vector(raw, &field.data_type, false).unwrap())
        });
        if let Some(d) = &dict {
            let bl = d.length_values(false).unwrap().unwrap();
            let cl = d.length_values(true).unwrap().unwrap();
            let FlatVector::Int32 { values: bl_v, .. } = bl.as_ref() else {
                panic!("expected Int32 byte length dict");
            };
            let FlatVector::Int32 { values: cl_v, .. } = cl.as_ref() else {
                panic!("expected Int32 char length dict");
            };
            for j in 0..d.len() {
                let ScalarValue::Utf8(s) = d.vector().get_scalar(j) else {
                    panic!("expected Utf8 dict entry");
                };
                assert_eq!(bl_v[j], s.len() as i32);
                assert_eq!(cl_v[j], s.chars().count() as i32);
            }
        }
        let fsst = meta.fsst.map(|s| {
            let raw = &bytes[s.offset as usize..(s.offset + u64::from(s.compressed_len)) as usize];
            FsstTable::deserialize(raw).unwrap()
        });
        let zstd_dict = meta
            .zstd_dict
            .map(|s| &bytes[s.offset as usize..(s.offset + u64::from(s.compressed_len)) as usize]);
        let offsets = meta.offsets.map(|s| {
            let raw = bytes::Bytes::copy_from_slice(
                &bytes[s.offset as usize..(s.offset + u64::from(s.compressed_len)) as usize],
            );
            OffsetsBlock::decode(raw, meta.page_count, field.data_type == DataType::Utf8).unwrap()
        });

        let mut decomp = PageDecompressor::new(zstd_dict).unwrap();
        let mut dctx = StripeDecomp::new();
        let mut row_base = 0usize;
        for (page_idx, entry) in page_index.pages.iter().enumerate() {
            let p_rows = entry.num_rows as usize;
            let page_offsets = offsets.as_ref().map(|ob| {
                ob.decode_page(
                    page_idx,
                    p_rows,
                    entry.null_count,
                    &mut decomp,
                    &mut dctx,
                    &mut scratch.tmp_u64,
                )
                .unwrap()
            });
            let p_start = (meta.data_offset + u64::from(entry.rel_offset)) as usize;
            let p_end = p_start + entry.compressed_len as usize;
            let vec = if entry.encoding() == PageEncoding::SubBlocks {
                decode_sub_blocks(
                    &bytes[p_start..p_end],
                    entry,
                    field,
                    page_offsets.as_ref(),
                    &mut decomp,
                    &mut dctx,
                    &mut scratch,
                )
                .unwrap()
            } else {
                let raw = decomp
                    .decompress(
                        &bytes[p_start..p_end],
                        entry.uncompressed_len as usize,
                        entry.codec(),
                        &mut dctx,
                    )
                    .unwrap();
                let decode_ctx = ColumnDecodeContext {
                    field,
                    physical_type: meta.physical_type,
                    emit_narrow_i64: false,
                    dict: dict.as_ref(),
                    fsst: fsst.as_ref(),
                    page_offsets: page_offsets.as_ref(),
                };
                if let Some(po) = page_offsets.as_ref() {
                    let bl = po.eval_length_vector(false, None).unwrap();
                    let cl = po.eval_length_vector(true, None).unwrap();
                    let is_empty = po.eval_is_empty_vector(false, None);
                    let is_null = po.eval_is_null_vector(false, None);
                    for r in 0..p_rows {
                        let expected = expected_col.get_scalar(row_base + r);
                        match expected {
                            ScalarValue::Null(_) => {
                                assert!(bl.is_null(r));
                                assert!(cl.is_null(r));
                                assert!(is_empty.is_null(r));
                                assert_eq!(is_null.get_scalar(r), ScalarValue::Boolean(true));
                            }
                            ScalarValue::Utf8(ref s) => {
                                assert_eq!(bl.get_scalar(r), ScalarValue::Int32(s.len() as i32));
                                assert_eq!(
                                    cl.get_scalar(r),
                                    ScalarValue::Int32(s.chars().count() as i32)
                                );
                                assert_eq!(
                                    is_empty.get_scalar(r),
                                    ScalarValue::Boolean(s.is_empty())
                                );
                                assert_eq!(is_null.get_scalar(r), ScalarValue::Boolean(false));
                            }
                            ScalarValue::Binary(ref b) => {
                                assert_eq!(bl.get_scalar(r), ScalarValue::Int32(b.len() as i32));
                                assert_eq!(
                                    is_empty.get_scalar(r),
                                    ScalarValue::Boolean(b.is_empty())
                                );
                                assert_eq!(is_null.get_scalar(r), ScalarValue::Boolean(false));
                            }
                            other => panic!("unexpected {other:?}"),
                        }
                    }
                    let empty_lit = if field.data_type == DataType::Utf8 {
                        ScalarValue::Utf8(String::new())
                    } else {
                        ScalarValue::Binary(Vec::new())
                    };
                    let preds = [EarlyPredicate::Cmp {
                        op: BinaryOp::Eq,
                        lit: empty_lit,
                    }];
                    assert!(predicates_supported_by_offsets(&preds, &field.data_type));
                    let (sel, _) = eval_page_predicates(
                        raw,
                        entry,
                        decode_ctx,
                        goose_lakehouse::test_utils::goose_db::codec::PagePredicates {
                            preds: &preds,
                            dict_match_mask: None,
                            initial_active: None,
                            need_output_vector: false,
                        },
                        &mut scratch,
                    )
                    .unwrap();
                    for r in 0..p_rows {
                        let expected_hit = matches!(
                            expected_col.get_scalar(row_base + r),
                            ScalarValue::Utf8(ref s) if s.is_empty()
                        ) || matches!(
                            expected_col.get_scalar(row_base + r),
                            ScalarValue::Binary(ref b) if b.is_empty()
                        );
                        assert_eq!(sel.is_selected(r), expected_hit);
                    }
                }
                decode_page(raw, entry, decode_ctx, &mut scratch).unwrap()
            };
            for r in 0..p_rows {
                assert_eq!(
                    vec.get_scalar(r),
                    expected_col.get_scalar(row_base + r),
                    "col={} row={}",
                    field.name,
                    row_base + r
                );
            }
            row_base += p_rows;
        }
        assert_eq!(row_base, num_rows);
    }
}
