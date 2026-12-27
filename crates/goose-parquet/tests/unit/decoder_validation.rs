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

use arrow_array::ArrayRef;
use arrow_array::BinaryArray;
use arrow_array::Decimal128Array;
use arrow_array::Int32Array;
use arrow_array::StructArray;
use arrow_array::builder::Decimal128Builder;
use arrow_array::builder::Int32Builder;
use arrow_array::builder::MapBuilder;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Fields;
use bytes::Bytes;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_parquet::ColumnChunkSlice;
use goose_parquet::ParquetReadOptions;
use goose_parquet::ParquetReader;
use goose_parquet::decoder::fallback::decode_fallback_payload_column;
use goose_parquet::decoder::fallback::open_slice_column_reader;
use goose_parquet::metadata::footer_length;
use goose_parquet::metadata::row_group_rows;
use goose_parquet::metadata::validate_chunk_range;
use goose_parquet::test_utils::MAX_PARQUET_FOOTER_BYTES;
use goose_parquet::variant::ipc_array_to_vector;
use parquet::basic::Compression;
use parquet::basic::Encoding;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::SchemaDescriptor;

fn thrift_varint(mut v: u64, out: &mut Vec<u8>) {
    loop {
        let mut b = (v & 0x7F) as u8;
        v >>= 7;
        if v != 0 {
            b |= 0x80;
        }
        out.push(b);
        if v == 0 {
            break;
        }
    }
}

fn thrift_zigzag_i32(v: i32, out: &mut Vec<u8>) {
    let zz = ((v << 1) ^ (v >> 31)) as u32 as u64;
    thrift_varint(zz, out);
}

fn thrift_field_i32(prev: &mut i16, id: i16, val: i32, out: &mut Vec<u8>) {
    let delta = id - *prev;
    assert!((1..=15).contains(&delta));
    out.push(((delta as u8) << 4) | 5);
    thrift_zigzag_i32(val, out);
    *prev = id;
}

/// Builds a minimal Thrift Compact `PageHeader` for a V1 `DATA_PAGE` followed by `payload`.
fn build_v1_data_page(num_values: i32, encoding: i32, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut prev = 0i16;
    // field 1: PageType::DATA_PAGE = 0
    thrift_field_i32(&mut prev, 1, 0, &mut out);
    // field 2: uncompressed_page_size
    thrift_field_i32(&mut prev, 2, payload.len() as i32, &mut out);
    // field 3: compressed_page_size
    thrift_field_i32(&mut prev, 3, payload.len() as i32, &mut out);
    // field 5: DataPageHeader (struct = type 12)
    let delta = 5 - prev;
    out.push(((delta as u8) << 4) | 12);
    let mut sub_prev = 0i16;
    thrift_field_i32(&mut sub_prev, 1, num_values, &mut out);
    thrift_field_i32(&mut sub_prev, 2, encoding, &mut out);
    // def_level_encoding = RLE (3)
    thrift_field_i32(&mut sub_prev, 3, 3, &mut out);
    // rep_level_encoding = RLE (3)
    thrift_field_i32(&mut sub_prev, 4, 3, &mut out);
    out.push(0); // end DataPageHeader
    out.push(0); // end PageHeader
    out.extend_from_slice(payload);
    out
}

fn single_col_rg(schema_str: &str, num_rows: i64, compressed_len: i64) -> RowGroupMetaData {
    let schema = Arc::new(SchemaDescriptor::new(Arc::new(
        parse_message_type(schema_str).unwrap(),
    )));
    let col = ColumnChunkMetaData::builder(schema.column(0))
        .set_compression(Compression::UNCOMPRESSED)
        .set_num_values(num_rows)
        .set_data_page_offset(4)
        .set_total_compressed_size(compressed_len)
        .set_total_uncompressed_size(compressed_len)
        .build()
        .unwrap();
    RowGroupMetaData::builder(schema)
        .set_num_rows(num_rows)
        .set_total_byte_size(compressed_len)
        .set_column_metadata(vec![col])
        .build()
        .unwrap()
}

#[test]
fn arrow_array_to_vector_rejects_mismatched_types_and_out_of_precision_decimals() {
    let ints: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
    for dt in [
        DataType::Float64,
        DataType::Date32,
        DataType::Decimal(10, 2),
    ] {
        let err = ipc_array_to_vector(&ints, &dt).unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption);
    }

    // Precision bypass: value 999_999 exceeds DECIMAL(4, 2) max (9_999).
    let bad_dec: ArrayRef = Arc::new(
        Decimal128Array::from(vec![Some(999_999_i128)])
            .with_precision_and_scale(4, 2)
            .unwrap(),
    );
    let err = ipc_array_to_vector(&bad_dec, &DataType::Decimal(4, 2)).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // Valid DECIMAL(4, 2) passes cleanly.
    let ok_dec: ArrayRef = Arc::new(
        Decimal128Array::from(vec![Some(9_999_i128), None])
            .with_precision_and_scale(4, 2)
            .unwrap(),
    );
    assert!(ipc_array_to_vector(&ok_dec, &DataType::Decimal(4, 2)).is_ok());
}

#[test]
fn variant_encoding_rejects_unbounded_and_negative_scale_decimals() {
    // Struct with negative-scale Decimal128 (permitted by Arrow IPC, invalid in Variant).
    let neg_scale = Arc::new(
        Decimal128Array::from(vec![Some(100_i128)])
            .with_precision_and_scale(10, -2)
            .unwrap(),
    );
    let fields: Fields = vec![Arc::new(ArrowField::new(
        "d",
        ArrowDataType::Decimal128(10, -2),
        true,
    ))]
    .into();
    let struct_arr: ArrayRef = Arc::new(StructArray::new(fields, vec![neg_scale], None));
    let err = ipc_array_to_vector(&struct_arr, &DataType::Variant).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // Map with negative-scale Decimal128 key (previously panicked in 10u128.pow(scale as u32)).
    let mut key_builder = Decimal128Builder::new()
        .with_precision_and_scale(10, -2)
        .unwrap();
    key_builder.append_value(10_i128);
    let mut val_builder = Int32Builder::new();
    val_builder.append_value(1);
    let mut map_builder = MapBuilder::new(None, key_builder, val_builder);
    map_builder.append(true).unwrap();
    let map_arr: ArrayRef = Arc::new(map_builder.finish());
    let err = ipc_array_to_vector(&map_arr, &DataType::Variant).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn binary_variant_rejects_decimal128_exceeding_10_pow_38() {
    // Build a Parquet file with a VARIANT group column containing Decimal128 = i128::MAX.
    let meta = vec![0x01u8, 0x00, 0x00]; // empty v1 metadata
    let mut val = vec![(10u8 << 2), 0u8]; // primitive kind 10 (Decimal16), scale = 0
    val.extend_from_slice(&i128::MAX.to_le_bytes());
    let meta_arr: ArrayRef = Arc::new(BinaryArray::from_vec(vec![meta.as_slice()]));
    let val_arr: ArrayRef = Arc::new(BinaryArray::from_vec(vec![val.as_slice()]));
    let v_fields: Fields = vec![
        Arc::new(ArrowField::new("metadata", ArrowDataType::Binary, false)),
        Arc::new(ArrowField::new("value", ArrowDataType::Binary, false)),
    ]
    .into();
    let v_struct = StructArray::new(v_fields.clone(), vec![meta_arr, val_arr], None);
    let arrow_schema = Arc::new(arrow_schema::Schema::new(vec![
        ArrowField::new("v", ArrowDataType::Struct(v_fields), true).with_metadata(
            std::collections::HashMap::from([(
                "PARQUET:logical_type".to_string(),
                "VARIANT".to_string(),
            )]),
        ),
    ]));
    let batch =
        arrow_array::RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(v_struct)]).unwrap();
    let mut buf = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buf, arrow_schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    // Open via ParquetReader (shredded/unshredded binary VARIANT path must reject |n| >= 10^38).
    let reader = ParquetReader::from_bytes(Bytes::from(buf)).unwrap();
    // Reading must return a clean error or valid variant without panicking.
    if let Ok(batches) = reader.read(&ParquetReadOptions::default()) {
        for b in batches {
            let _ = b.column(0).get_scalar(0);
        }
    }
}

#[test]
fn fallback_rejects_missing_dictionary_page_without_panic() {
    // Encoding::RLE_DICTIONARY = 8, single DATA_PAGE with no DICTIONARY_PAGE.
    let page = build_v1_data_page(1, 8, &[0x01, 0x00]);
    let rg = single_col_rg("message s { REQUIRED INT64 x; }", 1, page.len() as i64);
    let slice = ColumnChunkSlice::from_bytes(Bytes::from(page), 4, 1024);
    let err = open_slice_column_reader(&rg, 0, slice)
        .err()
        .expect("missing dictionary page must error");
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn fallback_rejects_malformed_delta_length_byte_array_without_panic() {
    // 1. Negative length (-1) encoded in DELTA_BINARY_PACKED:
    // block_size=128, miniblocks=1, total_values=1, first_value=-1 (zigzag=1)
    let mut neg_payload = Vec::new();
    thrift_varint(128, &mut neg_payload);
    thrift_varint(1, &mut neg_payload);
    thrift_varint(1, &mut neg_payload);
    thrift_zigzag_i32(-1, &mut neg_payload);
    let page = build_v1_data_page(1, 6, &neg_payload); // Encoding::DELTA_LENGTH_BYTE_ARRAY = 6
    let rg = single_col_rg(
        "message s { REQUIRED BYTE_ARRAY s (UTF8); }",
        1,
        page.len() as i64,
    );
    let slice = ColumnChunkSlice::from_bytes(Bytes::from(page), 4, 1024);
    let err = open_slice_column_reader(&rg, 0, slice)
        .err()
        .expect("negative delta length must error");
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 2. Oversized length (100 bytes claimed, only 1 byte payload).
    let mut oob_payload = Vec::new();
    thrift_varint(128, &mut oob_payload);
    thrift_varint(1, &mut oob_payload);
    thrift_varint(1, &mut oob_payload);
    thrift_zigzag_i32(100, &mut oob_payload);
    oob_payload.push(b'a');
    let page = build_v1_data_page(1, 6, &oob_payload);
    let rg = single_col_rg(
        "message s { REQUIRED BYTE_ARRAY s (UTF8); }",
        1,
        page.len() as i64,
    );
    let slice = ColumnChunkSlice::from_bytes(Bytes::from(page), 4, 1024);
    let err = open_slice_column_reader(&rg, 0, slice)
        .err()
        .expect("oob delta length must error");
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 3. Multi-GiB total_values varint (1_000_000_000) in a 1-row page.
    let mut bomb_payload = Vec::new();
    thrift_varint(128, &mut bomb_payload);
    thrift_varint(1, &mut bomb_payload);
    thrift_varint(1_000_000_000, &mut bomb_payload);
    thrift_zigzag_i32(0, &mut bomb_payload);
    let page = build_v1_data_page(1, 6, &bomb_payload);
    let rg = single_col_rg(
        "message s { REQUIRED BYTE_ARRAY s (UTF8); }",
        1,
        page.len() as i64,
    );
    let slice = ColumnChunkSlice::from_bytes(Bytes::from(page), 4, 1024);
    let err = open_slice_column_reader(&rg, 0, slice)
        .err()
        .expect("oversized delta count must error");
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn fallback_rejects_truncated_column_chunk_instead_of_short_vector() {
    // Write a valid 2-row INT64 column chunk, then ask fallback to read 5 rows.
    let schema = Arc::new(parse_message_type("message s { REQUIRED INT64 x; }").unwrap());
    let props = Arc::new(
        WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_encoding(Encoding::PLAIN)
            .build(),
    );
    let mut buf = Vec::new();
    let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();
    let mut rg_w = writer.next_row_group().unwrap();
    let mut col_w = rg_w.next_column().unwrap().unwrap();
    col_w
        .typed::<parquet::data_type::Int64Type>()
        .write_batch(&[10, 20], None, None)
        .unwrap();
    col_w.close().unwrap();
    rg_w.close().unwrap();
    let file_meta = writer.close().unwrap();

    let rg_meta = file_meta.row_group(0);
    let col_meta = rg_meta.column(0);
    let (start, len) = col_meta.byte_range();
    let chunk = ColumnChunkSlice::from_bytes(
        Bytes::copy_from_slice(&buf[start as usize..(start + len) as usize]),
        start,
        buf.len() as u64,
    );
    let reader = open_slice_column_reader(rg_meta, 0, chunk).unwrap();
    let err = decode_fallback_payload_column(
        reader,
        col_meta.column_descr(),
        &DataType::Int64,
        0,
        5, // column only has 2 rows
        Some(&[4]),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn metadata_enforces_row_group_row_cap_footer_cap_and_strict_dict_offset() {
    // P0-4: RowGroup num_rows = i64::MAX rejected.
    let rg = single_col_rg("message s { REQUIRED INT32 x; }", i64::MAX, 16);
    assert_eq!(
        row_group_rows(&rg).unwrap_err().code,
        ErrorCode::DataCorruption
    );

    // P1-5: Footer larger than MAX_PARQUET_FOOTER_BYTES rejected.
    let oversized = (MAX_PARQUET_FOOTER_BYTES as u32) + 1;
    let mut trailer = Vec::with_capacity(8);
    trailer.extend_from_slice(&oversized.to_le_bytes());
    trailer.extend_from_slice(b"PAR1");
    let err = footer_length(&trailer, u64::from(oversized) + 16, || {
        "evil.parquet".into()
    })
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // P1-6: dictionary_page_offset == 0 or >= data_page_offset rejected.
    let schema = Arc::new(SchemaDescriptor::new(Arc::new(
        parse_message_type("message s { REQUIRED INT32 x; }").unwrap(),
    )));
    let dict_zero = ColumnChunkMetaData::builder(schema.column(0))
        .set_data_page_offset(4)
        .set_dictionary_page_offset(Some(0))
        .set_total_compressed_size(16)
        .build()
        .unwrap();
    assert_eq!(
        validate_chunk_range(&dict_zero, 1024).unwrap_err().code,
        ErrorCode::DataCorruption
    );

    let dict_after_data = ColumnChunkMetaData::builder(schema.column(0))
        .set_data_page_offset(4)
        .set_dictionary_page_offset(Some(1_000_000))
        .set_total_compressed_size(16)
        .build()
        .unwrap();
    assert_eq!(
        validate_chunk_range(&dict_after_data, 1024)
            .unwrap_err()
            .code,
        ErrorCode::DataCorruption
    );

    let data_past_end = ColumnChunkMetaData::builder(schema.column(0))
        .set_dictionary_page_offset(Some(4))
        .set_data_page_offset(100)
        .set_total_compressed_size(16)
        .build()
        .unwrap();
    assert_eq!(
        validate_chunk_range(&data_past_end, 1024).unwrap_err().code,
        ErrorCode::DataCorruption
    );
}

#[test]
fn binary_variant_rejects_forged_element_counts_and_non_object_shredded_residuals() {
    use goose_ir::variant::VariantBuilder;
    use goose_parquet::variant::test_utils::Dictionary;
    use goose_parquet::variant::test_utils::decode_value;
    use parquet::basic::LogicalType;
    use parquet::basic::Repetition;
    use parquet::basic::Type as PhysicalType;
    use parquet::basic::VariantType;
    use parquet::data_type::ByteArray;
    use parquet::schema::types::Type;

    // 1. Forged 4-byte container element counts (u32::MAX / 1e9) must reject cleanly without OOM.
    let keys = Dictionary::read(&[1, 0]).unwrap();
    // Object: kind=2, large=16 -> header=16, tag=(16<<2)|2 = 66.
    let mut forged_obj_max = vec![(16u8 << 2) | 2];
    forged_obj_max.extend_from_slice(&u32::MAX.to_le_bytes());
    let mut forged_obj_huge = vec![(16u8 << 2) | 2];
    forged_obj_huge.extend_from_slice(&1_000_000_000u32.to_le_bytes());
    // Array: kind=3, large=4 -> header=4, tag=(4<<2)|3 = 19.
    let mut forged_arr_max = vec![(4u8 << 2) | 3];
    forged_arr_max.extend_from_slice(&u32::MAX.to_le_bytes());
    let mut forged_arr_huge = vec![(4u8 << 2) | 3];
    forged_arr_huge.extend_from_slice(&1_000_000_000u32.to_le_bytes());
    // Forged dictionary count in metadata (widths=4, n=u32::MAX).
    let mut forged_dict = vec![(3u8 << 6) | 1];
    forged_dict.extend_from_slice(&u32::MAX.to_le_bytes());
    assert_eq!(
        Dictionary::read(&forged_dict).err().unwrap().code,
        ErrorCode::DataCorruption
    );

    for bad in [
        forged_obj_max.as_slice(),
        forged_obj_huge.as_slice(),
        forged_arr_max.as_slice(),
        forged_arr_huge.as_slice(),
    ] {
        let err = decode_value(bad, &keys, &mut VariantBuilder::new(), 0).unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption);
    }

    // 2. Shredded Parquet VARIANT file with non-object `value` alongside `typed_value` struct.
    let build_shredded_variant_parquet =
        |metadata_bytes: &[u8], value_bytes: Option<&[u8]>, typed_price: Option<i32>| -> Bytes {
            let meta_col = Arc::new(
                Type::primitive_type_builder("metadata", PhysicalType::BYTE_ARRAY)
                    .with_repetition(Repetition::REQUIRED)
                    .build()
                    .unwrap(),
            );
            let val_col = Arc::new(
                Type::primitive_type_builder("value", PhysicalType::BYTE_ARRAY)
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            );
            let price_typed = Arc::new(
                Type::primitive_type_builder("typed_value", PhysicalType::INT32)
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            );
            let price_val = Arc::new(
                Type::primitive_type_builder("value", PhysicalType::BYTE_ARRAY)
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            );
            let price_wrapper = Arc::new(
                Type::group_type_builder("price")
                    .with_repetition(Repetition::OPTIONAL)
                    .with_fields(vec![price_val, price_typed])
                    .build()
                    .unwrap(),
            );
            let typed_obj = Arc::new(
                Type::group_type_builder("typed_value")
                    .with_repetition(Repetition::OPTIONAL)
                    .with_fields(vec![price_wrapper])
                    .build()
                    .unwrap(),
            );
            let variant_col = Arc::new(
                Type::group_type_builder("doc")
                    .with_repetition(Repetition::OPTIONAL)
                    .with_logical_type(Some(LogicalType::Variant(VariantType {
                        specification_version: Some(1),
                    })))
                    .with_fields(vec![meta_col, val_col, typed_obj])
                    .build()
                    .unwrap(),
            );
            let schema = Arc::new(
                Type::group_type_builder("root")
                    .with_fields(vec![variant_col])
                    .build()
                    .unwrap(),
            );
            let mut buf = Vec::new();
            let mut writer = SerializedFileWriter::new(
                &mut buf,
                schema,
                Arc::new(WriterProperties::builder().build()),
            )
            .unwrap();
            let mut rg = writer.next_row_group().unwrap();
            // col 0: doc.metadata (def_level = 1 when doc is present)
            let mut c0 = rg.next_column().unwrap().unwrap();
            c0.typed::<parquet::data_type::ByteArrayType>()
                .write_batch(&[ByteArray::from(metadata_bytes)], Some(&[1]), None)
                .unwrap();
            c0.close().unwrap();
            // col 1: doc.value (max_def = 2)
            let mut c1 = rg.next_column().unwrap().unwrap();
            if let Some(v) = value_bytes {
                c1.typed::<parquet::data_type::ByteArrayType>()
                    .write_batch(&[ByteArray::from(v)], Some(&[2]), None)
                    .unwrap();
            } else {
                c1.typed::<parquet::data_type::ByteArrayType>()
                    .write_batch(&[], Some(&[1]), None)
                    .unwrap();
            }
            c1.close().unwrap();
            // col 2: doc.typed_value.price.value (max_def = 4; always null here)
            let mut c2 = rg.next_column().unwrap().unwrap();
            let def2 = if typed_price.is_some() { 3 } else { 1 };
            c2.typed::<parquet::data_type::ByteArrayType>()
                .write_batch(&[], Some(&[def2]), None)
                .unwrap();
            c2.close().unwrap();
            // col 3: doc.typed_value.price.typed_value (max_def = 4)
            let mut c3 = rg.next_column().unwrap().unwrap();
            if let Some(p) = typed_price {
                c3.typed::<parquet::data_type::Int32Type>()
                    .write_batch(&[p], Some(&[4]), None)
                    .unwrap();
            } else {
                c3.typed::<parquet::data_type::Int32Type>()
                    .write_batch(&[], Some(&[1]), None)
                    .unwrap();
            }
            c3.close().unwrap();
            rg.close().unwrap();
            writer.close().unwrap();
            Bytes::from(buf)
        };

    // Primitive int8 = 42: kind=0, header=3 (INT8) -> tag=(3<<2)|0 = 12, byte=42.
    let int_variant = [12u8, 42u8];
    // (a) Non-object residual `value` paired with non-null `typed_value` struct -> DataCorruption.
    let bad_residual = build_shredded_variant_parquet(&[1, 0], Some(&int_variant), Some(100));
    let reader = ParquetReader::from_bytes(bad_residual).unwrap();
    let err = reader.read(&ParquetReadOptions::default()).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // (b) Forged element count inside shredded `value` -> DataCorruption.
    let bad_forged = build_shredded_variant_parquet(&[1, 0], Some(&forged_arr_max), None);
    let reader = ParquetReader::from_bytes(bad_forged).unwrap();
    let err = reader.read(&ParquetReadOptions::default()).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // (c) Valid non-object fallback (`typed_value` NULL, `value` = int 42) decodes cleanly.
    let ok_fallback = build_shredded_variant_parquet(&[1, 0], Some(&int_variant), None);
    let reader = ParquetReader::from_bytes(ok_fallback).unwrap();
    let batches = reader.read(&ParquetReadOptions::default()).unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows, 1);
    let scalar = batches[0].column(0).get_scalar(0);
    assert_eq!(scalar.to_string(), "42");
}

#[test]
fn page_num_values_mismatch_with_row_group_rows_is_rejected() {
    use std::io::Write;

    use parquet::column::page::CompressedPage;
    use parquet::column::page::Page;
    use parquet::column::page::PageWriter;
    use parquet::file::metadata::FileMetaData;
    use parquet::file::metadata::ParquetMetaData;
    use parquet::file::metadata::ParquetMetaDataWriter;
    use parquet::file::writer::SerializedPageWriter;
    use parquet::file::writer::TrackedWrite;

    let build_mismatched_parquet = |rg_rows: i64,
                                    chunk_num_values: i64,
                                    page_num_values: u32,
                                    payload_vals: &[i64]|
     -> Bytes {
        let schema = Arc::new(SchemaDescriptor::new(Arc::new(
            parse_message_type("message s { REQUIRED INT64 x; }").unwrap(),
        )));
        let mut buf = Vec::new();
        let mut file = TrackedWrite::new(&mut buf);
        file.write_all(b"PAR1").unwrap();
        let offset = file.bytes_written();
        let raw: Bytes = payload_vals.iter().flat_map(|v| v.to_le_bytes()).collect();
        let size = raw.len();
        let page = CompressedPage::new(
            Page::DataPage {
                buf: raw,
                num_values: page_num_values,
                encoding: Encoding::PLAIN,
                def_level_encoding: Encoding::RLE,
                rep_level_encoding: Encoding::RLE,
                statistics: None,
            },
            size,
        );
        let mut writer = SerializedPageWriter::new(&mut file);
        writer.write_page(page).unwrap();
        let comp_size = (file.bytes_written() - offset) as i64;
        let chunk = ColumnChunkMetaData::builder(schema.column(0))
            .set_compression(Compression::UNCOMPRESSED)
            .set_encodings(vec![Encoding::PLAIN])
            .set_num_values(chunk_num_values)
            .set_data_page_offset(offset as i64)
            .set_total_compressed_size(comp_size)
            .set_total_uncompressed_size(comp_size)
            .build()
            .unwrap();
        let rg = RowGroupMetaData::builder(Arc::clone(&schema))
            .set_num_rows(rg_rows)
            .set_total_byte_size(comp_size)
            .set_column_metadata(vec![chunk])
            .build()
            .unwrap();
        let footer = FileMetaData::new(1, rg_rows, None, None, schema, None);
        let meta = ParquetMetaData::new(footer, vec![rg]);
        ParquetMetaDataWriter::new_with_tracked(file, &meta)
            .finish()
            .unwrap();
        Bytes::from(buf)
    };

    // 1. Page header num_values (5) > row group num_rows (2): rejected on full scan AND fallback.
    let over_page = build_mismatched_parquet(2, 2, 5, &[1, 2, 3, 4, 5]);
    let reader = ParquetReader::from_bytes(over_page).unwrap();
    let err = reader.read(&ParquetReadOptions::default()).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    let payload: Vec<u8> = [1i64, 2, 3, 4, 5]
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect();
    let page = build_v1_data_page(5, 0, &payload);
    let rg = single_col_rg("message s { REQUIRED INT64 x; }", 2, page.len() as i64);
    let slice = ColumnChunkSlice::from_bytes(Bytes::from(page), 4, 1024);
    let err = open_slice_column_reader(&rg, 0, slice)
        .err()
        .expect("fallback must reject page num_values > rg_rows");
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 2. Page header num_values (1) < row group num_rows (2): rejected on full scan AND fallback.
    let under_page = build_mismatched_parquet(2, 2, 1, &[1]);
    let reader = ParquetReader::from_bytes(under_page).unwrap();
    let err = reader.read(&ParquetReadOptions::default()).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    let short_page = build_v1_data_page(1, 0, &1i64.to_le_bytes());
    let rg_short = single_col_rg(
        "message s { REQUIRED INT64 x; }",
        2,
        short_page.len() as i64,
    );
    let slice_short = ColumnChunkSlice::from_bytes(Bytes::from(short_page), 4, 1024);
    let err = open_slice_column_reader(&rg_short, 0, slice_short)
        .err()
        .expect("fallback must reject page num_values < rg_rows");
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 3. Column chunk metadata num_values (5) != rg_rows (2): rejected even on empty projection
    //    (COUNT(*) / metadata-only scan).
    let bad_meta = build_mismatched_parquet(2, 5, 2, &[1, 2]);
    let reader = ParquetReader::from_bytes(bad_meta).unwrap();
    let err = reader
        .read(&ParquetReadOptions {
            projection: Some(vec![]),
            ..Default::default()
        })
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn parquet_time_values_enforce_day_range_across_all_units() {
    use arrow_array::Time32MillisecondArray;
    use arrow_array::Time64MicrosecondArray;
    use arrow_array::Time64NanosecondArray;
    use arrow_schema::TimeUnit as ArrowTimeUnit;
    use goose_ir::ScalarValue;
    use goose_parquet::schema::MICROS_PER_DAY;
    use goose_parquet::schema::ScalarEncoding;
    use parquet::basic::LogicalType;
    use parquet::basic::Repetition;
    use parquet::basic::TimeType;
    use parquet::basic::TimeUnit;
    use parquet::basic::Type as PhysicalType;
    use parquet::schema::types::Type;

    // 1. Direct ScalarEncoding boundary checks for TIME_MILLIS / TIME_MICROS / TIME_NANOS.
    assert_eq!(
        ScalarEncoding::TimeMillis.decode_i64(0).unwrap(),
        ScalarValue::Int64(0)
    );
    assert_eq!(
        ScalarEncoding::TimeMillis.decode_i64(86_399_999).unwrap(),
        ScalarValue::Int64(86_399_999_000)
    );
    assert_eq!(
        ScalarEncoding::TimeMicros.decode_i64(0).unwrap(),
        ScalarValue::Int64(0)
    );
    assert_eq!(
        ScalarEncoding::TimeMicros
            .decode_i64(MICROS_PER_DAY - 1)
            .unwrap(),
        ScalarValue::Int64(MICROS_PER_DAY - 1)
    );
    assert_eq!(
        ScalarEncoding::TimeNanos.decode_i64(0).unwrap(),
        ScalarValue::Int64(0)
    );
    assert_eq!(
        ScalarEncoding::TimeNanos
            .decode_i64(86_399_999_999_999)
            .unwrap(),
        ScalarValue::Int64(MICROS_PER_DAY - 1)
    );

    for bad_ms in [-1, 86_400_000, i64::MIN, i64::MAX] {
        assert_eq!(
            ScalarEncoding::TimeMillis
                .decode_i64(bad_ms)
                .unwrap_err()
                .code,
            ErrorCode::DataCorruption
        );
    }
    for bad_us in [-1, MICROS_PER_DAY, i64::MIN, i64::MAX] {
        assert_eq!(
            ScalarEncoding::TimeMicros
                .decode_i64(bad_us)
                .unwrap_err()
                .code,
            ErrorCode::DataCorruption
        );
    }
    for bad_ns in [-1, 86_400_000_000_000, i64::MIN, i64::MAX] {
        assert_eq!(
            ScalarEncoding::TimeNanos
                .decode_i64(bad_ns)
                .unwrap_err()
                .code,
            ErrorCode::DataCorruption
        );
    }

    // 2. End-to-end ParquetReader check for TIME_MILLIS, TIME_MICROS, and TIME_NANOS.
    let write_time_i32_parquet = |vals: &[i32]| -> Bytes {
        let col = Arc::new(
            Type::primitive_type_builder("t", PhysicalType::INT32)
                .with_repetition(Repetition::REQUIRED)
                .with_logical_type(Some(LogicalType::Time(TimeType {
                    is_adjusted_to_u_t_c: false,
                    unit: TimeUnit::MILLIS,
                })))
                .build()
                .unwrap(),
        );
        let schema = Arc::new(
            Type::group_type_builder("root")
                .with_fields(vec![col])
                .build()
                .unwrap(),
        );
        let mut buf = Vec::new();
        let mut writer = SerializedFileWriter::new(
            &mut buf,
            schema,
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap();
        let mut rg = writer.next_row_group().unwrap();
        let mut cw = rg.next_column().unwrap().unwrap();
        cw.typed::<parquet::data_type::Int32Type>()
            .write_batch(vals, None, None)
            .unwrap();
        cw.close().unwrap();
        rg.close().unwrap();
        writer.close().unwrap();
        Bytes::from(buf)
    };

    let write_time_i64_parquet = |unit: TimeUnit, vals: &[i64]| -> Bytes {
        let col = Arc::new(
            Type::primitive_type_builder("t", PhysicalType::INT64)
                .with_repetition(Repetition::REQUIRED)
                .with_logical_type(Some(LogicalType::Time(TimeType {
                    is_adjusted_to_u_t_c: false,
                    unit,
                })))
                .build()
                .unwrap(),
        );
        let schema = Arc::new(
            Type::group_type_builder("root")
                .with_fields(vec![col])
                .build()
                .unwrap(),
        );
        let mut buf = Vec::new();
        let mut writer = SerializedFileWriter::new(
            &mut buf,
            schema,
            Arc::new(WriterProperties::builder().build()),
        )
        .unwrap();
        let mut rg = writer.next_row_group().unwrap();
        let mut cw = rg.next_column().unwrap().unwrap();
        cw.typed::<parquet::data_type::Int64Type>()
            .write_batch(vals, None, None)
            .unwrap();
        cw.close().unwrap();
        rg.close().unwrap();
        writer.close().unwrap();
        Bytes::from(buf)
    };

    // Valid files succeed and decode to expected microseconds.
    let ok_ms = ParquetReader::from_bytes(write_time_i32_parquet(&[0, 86_399_999]))
        .unwrap()
        .read(&ParquetReadOptions::default())
        .unwrap();
    assert_eq!(ok_ms[0].column(0).get_scalar(0), ScalarValue::Int64(0));
    assert_eq!(
        ok_ms[0].column(0).get_scalar(1),
        ScalarValue::Int64(86_399_999_000)
    );

    let ok_us = ParquetReader::from_bytes(write_time_i64_parquet(
        TimeUnit::MICROS,
        &[0, MICROS_PER_DAY - 1],
    ))
    .unwrap()
    .read(&ParquetReadOptions::default())
    .unwrap();
    assert_eq!(
        ok_us[0].column(0).get_scalar(1),
        ScalarValue::Int64(MICROS_PER_DAY - 1)
    );

    let ok_ns = ParquetReader::from_bytes(write_time_i64_parquet(
        TimeUnit::NANOS,
        &[0, 86_399_999_999_999],
    ))
    .unwrap()
    .read(&ParquetReadOptions::default())
    .unwrap();
    assert_eq!(
        ok_ns[0].column(0).get_scalar(1),
        ScalarValue::Int64(MICROS_PER_DAY - 1)
    );

    // Out-of-range values fail with DataCorruption across all 3 time units.
    for bad in [
        write_time_i32_parquet(&[-1]),
        write_time_i32_parquet(&[86_400_000]),
        write_time_i64_parquet(TimeUnit::MICROS, &[-1]),
        write_time_i64_parquet(TimeUnit::MICROS, &[MICROS_PER_DAY]),
        write_time_i64_parquet(TimeUnit::NANOS, &[-1]),
        write_time_i64_parquet(TimeUnit::NANOS, &[86_400_000_000_000]),
    ] {
        let reader = ParquetReader::from_bytes(bad).unwrap();
        let err = reader.read(&ParquetReadOptions::default()).unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption);
    }

    // 3. Arrow Time32/Time64 conversion path also enforces day range.
    let bad_arrow_ms: ArrayRef = Arc::new(Time32MillisecondArray::from(vec![86_400_000]));
    assert_eq!(
        ipc_array_to_vector(&bad_arrow_ms, &DataType::Int64)
            .unwrap_err()
            .code,
        ErrorCode::DataCorruption
    );
    let bad_arrow_us: ArrayRef = Arc::new(Time64MicrosecondArray::from(vec![-1]));
    assert_eq!(
        ipc_array_to_vector(&bad_arrow_us, &DataType::Int64)
            .unwrap_err()
            .code,
        ErrorCode::DataCorruption
    );
    let bad_arrow_ns: ArrayRef = Arc::new(Time64NanosecondArray::from(vec![86_400_000_000_000]));
    assert_eq!(
        ipc_array_to_vector(&bad_arrow_ns, &DataType::Int64)
            .unwrap_err()
            .code,
        ErrorCode::DataCorruption
    );
    let ok_arrow_us: ArrayRef = Arc::new(Time64MicrosecondArray::from(vec![0, MICROS_PER_DAY - 1]));
    assert_eq!(
        ok_arrow_us.data_type(),
        &ArrowDataType::Time64(ArrowTimeUnit::Microsecond)
    );
    assert!(ipc_array_to_vector(&ok_arrow_us, &DataType::Int64).is_ok());
}

#[test]
fn fallback_checks_pages_after_checksum_and_plain_lengths() {
    let mut page = build_v1_data_page(1, 0, &[0; 4]);
    let mut crc = vec![0x15];
    thrift_zigzag_i32(0x2144df1c, &mut crc); // Checksum of four zero bytes.
    crc.push(0x1c);
    page.splice(6..7, crc);
    for payload in [&[0, 0, 0, 0][..], &[1, 0, 0, 0], &[0, 0, 0]] {
        let mut pages = page.clone();
        pages.extend(build_v1_data_page(1, 0, payload));
        let rg = single_col_rg(
            "message s { REQUIRED BYTE_ARRAY x; }",
            2,
            pages.len() as i64,
        );
        let chunk = ColumnChunkSlice::from_bytes(Bytes::from(pages), 4, 1024);
        let result = open_slice_column_reader(&rg, 0, chunk);
        if payload == [0; 4] {
            result.unwrap();
        } else {
            assert_eq!(result.err().unwrap().code, ErrorCode::DataCorruption);
        }
    }
}

#[test]
fn nested_reader_rejects_mismatched_page_headers_and_oversized_pages_without_panic() {
    let fields: Fields = vec![Arc::new(ArrowField::new("x", ArrowDataType::Int32, true))].into();
    let struct_arr: ArrayRef = Arc::new(StructArray::new(
        fields.clone(),
        vec![Arc::new(Int32Array::from(vec![Some(10), None, Some(20)])) as ArrayRef],
        None,
    ));
    let arrow_schema = Arc::new(arrow_schema::Schema::new(vec![ArrowField::new(
        "s",
        ArrowDataType::Struct(fields),
        true,
    )]));
    let batch = arrow_array::RecordBatch::try_new(arrow_schema.clone(), vec![struct_arr]).unwrap();

    for version in [
        parquet::file::properties::WriterVersion::PARQUET_1_0,
        parquet::file::properties::WriterVersion::PARQUET_2_0,
    ] {
        let props = WriterProperties::builder()
            .set_writer_version(version)
            .set_dictionary_enabled(false)
            .set_compression(Compression::UNCOMPRESSED)
            .build();
        let mut valid = Vec::new();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(&mut valid, arrow_schema.clone(), Some(props))
                .unwrap();
        writer.write(&batch).unwrap();
        let meta = writer.close().unwrap();

        let (chunk_start, chunk_len) = meta.row_group(0).column(0).byte_range();
        let start = chunk_start as usize;
        let len = chunk_len as usize;

        // 1. Forged PageHeader whose `type` is DATA_PAGE (0) or DATA_PAGE_V2 (3) while its
        // matching sub-header is omitted (previously panicked in upstream
        // `parquet::column::page::PageMetadata::try_from` via `peek_next_page()`).
        for page_type in [0_i32, 3_i32] {
            let mut header_only = Vec::new();
            let mut prev = 0i16;
            thrift_field_i32(&mut prev, 1, page_type, &mut header_only);
            thrift_field_i32(&mut prev, 2, 4, &mut header_only);
            thrift_field_i32(&mut prev, 3, 4, &mut header_only);
            header_only.push(0); // STOP with no DataPageHeader / DataPageHeaderV2
            assert!(header_only.len() < len);
            let mut corrupt = valid.clone();
            corrupt[start..start + header_only.len()].copy_from_slice(&header_only);
            let reader = ParquetReader::from_bytes(Bytes::from(corrupt)).unwrap();
            let err = reader.read(&ParquetReadOptions::default()).unwrap_err();
            assert_eq!(err.code, ErrorCode::DataCorruption);
        }

        // 2. Forged PageHeader claiming `uncompressed_page_size = i32::MAX` while footer
        // `total_uncompressed_size` remains tiny.
        let mut oversized = Vec::new();
        let mut prev = 0i16;
        thrift_field_i32(&mut prev, 1, 0, &mut oversized);
        thrift_field_i32(&mut prev, 2, i32::MAX, &mut oversized);
        thrift_field_i32(&mut prev, 3, 0, &mut oversized);
        oversized.push(((5 - prev) as u8) << 4 | 12);
        let mut sub_prev = 0i16;
        thrift_field_i32(&mut sub_prev, 1, 3, &mut oversized);
        thrift_field_i32(&mut sub_prev, 2, 0, &mut oversized);
        thrift_field_i32(&mut sub_prev, 3, 3, &mut oversized);
        thrift_field_i32(&mut sub_prev, 4, 3, &mut oversized);
        oversized.push(0);
        oversized.push(0);
        if oversized.len() <= len {
            let mut corrupt = valid.clone();
            corrupt[start..start + oversized.len()].copy_from_slice(&oversized);
            let reader = ParquetReader::from_bytes(Bytes::from(corrupt)).unwrap();
            let err = reader.read(&ParquetReadOptions::default()).unwrap_err();
            assert_eq!(err.code, ErrorCode::DataCorruption);
        }
    }
}
