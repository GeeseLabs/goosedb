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

use std::sync::Arc;

use bytes::Bytes;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_parquet::ColumnChunkSlice;
use goose_parquet::decoder::test_utils::page_cursor::*;
use goose_parquet::decoder::test_utils::rle_bitpack::*;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::RowGroupMetaData;

#[test]
fn repeated_long_dictionary_values_share_one_payload() {
    let text = "a repeated non-inline UTF-8 value 🪲";
    let mut bytes = Vec::from((text.len() as u32).to_le_bytes());
    bytes.extend_from_slice(text.as_bytes());
    let dict = DictionaryValues::Bytes {
        buf: DictBytes::Chunk(&bytes),
        offsets: vec![bytes.len() as u32],
    };
    let mut ids = [0; 257];
    let result = dict.take(&ids, &DataType::Utf8, &[]).unwrap();
    assert_eq!(result.get_scalar(256), ScalarValue::Utf8(text.into()));
    let Vector::Flat(FlatVector::Utf8 { buffers, .. }) = result else {
        panic!("expected string views")
    };
    assert_eq!(buffers.iter().map(|b| b.len()).sum::<usize>(), text.len());
    ids[144] = 1;
    assert!(dict.take(&ids, &DataType::Utf8, &[]).is_err());
}

#[test]
fn expand_plain_with_nulls_shares_utf8_buffers_and_rejects_short_values() {
    let long = "long_non_inline_string_payload_for_zero_copy_scatter";
    let mut sb = StringViewBuilder::with_capacity(2);
    sb.try_append_str("tiny").unwrap();
    sb.try_append_str(long).unwrap();
    let dense = Vector::Flat(sb.finish());

    let mut valid = MutableBitmap::new_all_unset(4);
    valid.set(1);
    valid.set(3);
    let valid_bm = valid.freeze();
    let expanded = expand_plain_with_nulls(&dense, &valid_bm, 4, &DataType::Utf8).unwrap();
    assert_eq!(expanded.get_scalar(0), ScalarValue::Null(DataType::Utf8));
    assert_eq!(expanded.get_scalar(1), ScalarValue::Utf8("tiny".into()));
    assert_eq!(expanded.get_scalar(2), ScalarValue::Null(DataType::Utf8));
    assert_eq!(expanded.get_scalar(3), ScalarValue::Utf8(long.into()));

    // Valid bitmap with more set bits than dense values must return an error instead of
    // panicking.
    let mut too_many = MutableBitmap::new_all_set(3);
    too_many.set(0);
    assert!(expand_plain_with_nulls(&dense, &too_many.freeze(), 3, &DataType::Utf8).is_err());
}

#[test]
fn expand_plain_with_nulls_preserves_logical_types_and_checks_boolean_len() {
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;

    let ty = parse_message_type(
        "message root { OPTIONAL INT32 d; OPTIONAL INT64 ts; OPTIONAL INT64 dec; }",
    )
    .unwrap();
    let desc = Arc::new(SchemaDescriptor::new(Arc::new(ty)));
    let col = |i| {
        ColumnChunkMetaData::builder(desc.column(i))
            .build()
            .unwrap()
    };
    let mut valid = MutableBitmap::new_all_unset(4);
    valid.set(0);
    valid.set(2);
    let valid_bm = valid.freeze();

    let date_bytes: Vec<u8> = [100_i32, 200]
        .into_iter()
        .flat_map(i32::to_le_bytes)
        .collect();
    let date_dense = decode_plain_values(&date_bytes, 2, &DataType::Date32, &col(0)).unwrap();
    let date_out = expand_plain_with_nulls(&date_dense, &valid_bm, 4, &DataType::Date32).unwrap();
    assert_eq!(date_out.data_type(), DataType::Date32);
    assert_eq!(date_out.get_scalar(0), ScalarValue::Date32(100));
    assert_eq!(date_out.get_scalar(1), ScalarValue::Null(DataType::Date32));
    assert_eq!(date_out.get_scalar(2), ScalarValue::Date32(200));

    let ts_bytes: Vec<u8> = [1_000_i64, 2_000]
        .into_iter()
        .flat_map(i64::to_le_bytes)
        .collect();
    let ts_dense = decode_plain_values(&ts_bytes, 2, &DataType::TimestampMicros, &col(1)).unwrap();
    let ts_out =
        expand_plain_with_nulls(&ts_dense, &valid_bm, 4, &DataType::TimestampMicros).unwrap();
    assert_eq!(ts_out.data_type(), DataType::TimestampMicros);
    assert_eq!(ts_out.get_scalar(2), ScalarValue::TimestampMicros(2_000));

    let dec_dt = DataType::Decimal(10, 2);
    let dec_bytes: Vec<u8> = [1234_i64, 5678]
        .into_iter()
        .flat_map(i64::to_le_bytes)
        .collect();
    let dec_dense = decode_plain_values(&dec_bytes, 2, &dec_dt, &col(2)).unwrap();
    let dec_out = expand_plain_with_nulls(&dec_dense, &valid_bm, 4, &dec_dt).unwrap();
    assert_eq!(dec_out.data_type(), dec_dt);
    assert_eq!(dec_out.get_scalar(0), ScalarValue::Decimal128(1234, 10, 2));
    assert_eq!(dec_out.get_scalar(1), ScalarValue::Null(dec_dt.clone()));
    assert_eq!(dec_out.get_scalar(2), ScalarValue::Decimal128(5678, 10, 2));

    // Type mismatch must error rather than silently emitting the wrong logical variant.
    assert!(expand_plain_with_nulls(&date_dense, &valid_bm, 4, &DataType::Int32).is_err());

    // Short Boolean dense values must error instead of panicking on out-of-bounds bit read.
    let mut short_bool = MutableBitmap::new_all_set(1);
    short_bool.set(0);
    let bool_dense = Vector::Flat(FlatVector::Boolean {
        values: short_bool.freeze(),
        nulls: None,
        len: 1,
    });
    assert!(expand_plain_with_nulls(&bool_dense, &valid_bm, 4, &DataType::Boolean).is_err());
}

#[test]
fn chunk_page_cursor_handles_offset_index_gaps_late_dict_and_empty_pages() {
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;

    fn push_zigzag_i32(out: &mut Vec<u8>, v: i32) {
        let mut u = ((v << 1) ^ (v >> 31)) as u32;
        loop {
            let mut b = (u & 0x7F) as u8;
            u >>= 7;
            if u != 0 {
                b |= 0x80;
            }
            out.push(b);
            if u == 0 {
                break;
            }
        }
    }
    fn push_data_v1_page(out: &mut Vec<u8>, num_values: i32, payload: &[u8]) {
        let len = payload.len() as i32;
        out.push((1 << 4) | 5);
        push_zigzag_i32(out, 0); // DATA_PAGE
        out.push((1 << 4) | 5);
        push_zigzag_i32(out, len);
        out.push((1 << 4) | 5);
        push_zigzag_i32(out, len);
        out.push((2 << 4) | 12); // field 5 = DataPageHeader
        out.push((1 << 4) | 5);
        push_zigzag_i32(out, num_values);
        out.push((1 << 4) | 5);
        push_zigzag_i32(out, 0); // PLAIN
        out.push((1 << 4) | 5);
        push_zigzag_i32(out, 3); // RLE def
        out.push((1 << 4) | 5);
        push_zigzag_i32(out, 3); // RLE rep
        out.push(0); // end DataPageHeader
        out.push(0); // end PageHeader
        out.extend_from_slice(payload);
    }
    fn push_dict_page(out: &mut Vec<u8>, num_values: i32, payload: &[u8]) {
        let len = payload.len() as i32;
        out.push((1 << 4) | 5);
        push_zigzag_i32(out, 2); // DICTIONARY_PAGE
        out.push((1 << 4) | 5);
        push_zigzag_i32(out, len);
        out.push((1 << 4) | 5);
        push_zigzag_i32(out, len);
        out.push((4 << 4) | 12); // field 7 = DictionaryPageHeader
        out.push((1 << 4) | 5);
        push_zigzag_i32(out, num_values);
        out.push((1 << 4) | 5);
        push_zigzag_i32(out, 0); // PLAIN
        out.push(0); // end DictionaryPageHeader
        out.push(0); // end PageHeader
        out.extend_from_slice(payload);
    }

    let ty = parse_message_type("message root { REQUIRED INT32 k; }").unwrap();
    let desc = Arc::new(SchemaDescriptor::new(Arc::new(ty)));
    let col_meta = ColumnChunkMetaData::builder(desc.column(0))
        .build()
        .unwrap();
    let rg_meta = RowGroupMetaData::builder(desc)
        .set_num_rows(100)
        .set_column_metadata(vec![col_meta.clone()])
        .build()
        .unwrap();

    // 1) Empty data page (0 rows), then data page (3 rows), then late dict page, then data page (2
    //    rows).
    let mut buf = Vec::new();
    push_data_v1_page(&mut buf, 0, &[]);
    push_data_v1_page(&mut buf, 3, &[0u8; 12]);
    push_dict_page(&mut buf, 2, &[0u8; 8]);
    push_data_v1_page(&mut buf, 2, &[0u8; 8]);

    let len = buf.len() as u64;
    let chunk = ColumnChunkSlice::from_bytes(Bytes::from(buf), 0, len);
    let mut cursor =
        ChunkPageCursor::new(&chunk, &rg_meta, &col_meta, 0, 0..5, None, DictMode::Defer)
            .unwrap()
            .unwrap();
    let PageStep::Data(first) = cursor.next_step().unwrap() else {
        panic!("expected first non-empty data page");
    };
    assert_eq!((first.page_row_base, first.page_rows), (0, 3));
    assert!(cursor.take_pending_dict().is_none());
    let PageStep::Data(second) = cursor.next_step().unwrap() else {
        panic!("expected second data page after late dictionary");
    };
    assert_eq!((second.page_row_base, second.page_rows), (3, 2));
    assert_eq!(cursor.take_pending_dict().unwrap().num_values, 2);
    assert!(matches!(cursor.next_step().unwrap(), PageStep::Done));

    // 2) OffsetIndex with a gap (pages at 10..13 and 50..52) aligns page_row_base across gaps.
    let mut gapped = Vec::new();
    push_data_v1_page(&mut gapped, 3, &[0u8; 12]);
    push_data_v1_page(&mut gapped, 2, &[0u8; 8]);
    let gapped_len = gapped.len() as u64;
    let indexed = ColumnChunkSlice::from_bytes(Bytes::from(gapped), 0, gapped_len)
        .with_indexed_rows(vec![10..13, 50..52]);
    let mut cursor = ChunkPageCursor::new(
        &indexed,
        &rg_meta,
        &col_meta,
        0,
        40..60,
        None,
        DictMode::Skip,
    )
    .unwrap()
    .unwrap();
    let PageStep::Data(p) = cursor.next_step().unwrap() else {
        panic!("expected gapped page at 50..52");
    };
    assert_eq!((p.page_row_base, p.ov_start, p.ov_end), (50, 50, 52));
    assert!(matches!(cursor.next_step().unwrap(), PageStep::Done));
}

#[test]
fn fast_page_scanner_verifies_crc32_without_fallback() {
    use goose_parquet::decoder::test_utils::thrift_scan::FastPageError;
    use goose_parquet::decoder::test_utils::thrift_scan::FastPageScanner;
    use goose_parquet::decoder::test_utils::thrift_scan::crc32_ieee;

    assert_eq!(crc32_ieee(b""), 0);
    assert_eq!(crc32_ieee(b"123456789"), 0xCBF4_3926);
    for len in [1usize, 7, 8, 9, 31, 64, 257] {
        let data: Vec<u8> = (0..len).map(|i| (i * 37 + 11) as u8).collect();
        let mut bitwise = !0u32;
        for &b in &data {
            bitwise ^= u32::from(b);
            for _ in 0..8 {
                bitwise = if bitwise & 1 != 0 {
                    (bitwise >> 1) ^ 0xEDB8_8320
                } else {
                    bitwise >> 1
                };
            }
        }
        assert_eq!(crc32_ieee(&data), !bitwise, "len={len}");
    }

    let payload = [0x11u8, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99];
    let len = (payload.len() as i32) * 2;
    let mut with_crc = vec![
        (1 << 4) | 5,
        0, // DATA_PAGE
        (1 << 4) | 5,
        len as u8, // uncompressed_page_size = 9 (zigzag 18)
        (1 << 4) | 5,
        len as u8, // compressed_page_size = 9 (zigzag 18)
        (2 << 4) | 12,
        (1 << 4) | 5,
        6, // num_values = 3 (zigzag 6)
        (1 << 4) | 5,
        0, // PLAIN
        (1 << 4) | 5,
        6, // RLE def (3 -> zigzag 6)
        (1 << 4) | 5,
        6, // RLE rep (3 -> zigzag 6)
        0, // end DataPageHeader
        5,
        8, // field 4 (crc)
    ];
    let crc = crc32_ieee(&payload) as i32;
    let mut zigzag = ((crc << 1) ^ (crc >> 31)) as u32;
    while zigzag >= 128 {
        with_crc.push(zigzag as u8 | 128);
        zigzag >>= 7;
    }
    with_crc.extend_from_slice(&[zigzag as u8, 0]);
    with_crc.extend_from_slice(&payload);

    let mut scanner = FastPageScanner::new(&with_crc);
    let decoded = scanner
        .next_page()
        .expect("valid CRC stays on FastPageScanner")
        .unwrap();
    assert_eq!(decoded.compressed, &payload);
    assert!(scanner.next_page().unwrap().is_none());

    let mut corrupted = with_crc;
    *corrupted.last_mut().unwrap() ^= 0x01;
    let mut bad_scanner = FastPageScanner::new(&corrupted);
    match bad_scanner.next_page() {
        Err(FastPageError::Invalid(msg)) => assert!(msg.contains("CRC"), "{msg}"),
        Err(FastPageError::Fallback) => panic!("unexpected FastPageError::Fallback on CRC error"),
        Ok(_) => panic!("expected FastPageError::Invalid CRC mismatch"),
    }
}
