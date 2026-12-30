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

use goose_format::paged::LengthRegion;
use goose_format::paged::encode_length_region;
use goose_ir::LengthKind;
use goose_vector::Bitmap;

#[test]
fn length_region_roundtrips_utf8_and_binary_pages() {
    let rows: Vec<Option<&[u8]>> = vec![
        Some(b"abc"),
        Some("你好".as_bytes()),
        Some(b""),
        None,
        Some("a😀b".as_bytes()),
        Some(b"abcdef"),
        Some("αβγ".as_bytes()),
        None,
        Some(b"z"),
        Some("中".as_bytes()),
        Some(b""),
        Some(b"the quick brown fox"),
        Some("日本語".as_bytes()),
        Some(b"x"),
        Some(b"xy"),
        Some(b"xyz"),
        None,
        Some(b""),
        Some("é".as_bytes()),
        Some(b"last"),
    ];
    let validity: Vec<bool> = rows.iter().map(Option::is_some).collect();
    let nulls = Bitmap::from_bools(&validity);
    let get_row = |i: usize| rows[i].unwrap_or(&[]);

    for is_utf8 in [true, false] {
        let region_bytes =
            encode_length_region(rows.len(), 7, Some(&nulls), is_utf8, &get_row).unwrap();
        let region = LengthRegion::parse(&region_bytes).unwrap();
        assert_eq!(region.page_count(), 3);
        for page in 0..region.page_count() {
            let start = page * 7;
            let num_rows = (rows.len() - start).min(7);
            let byte_page = region
                .decode_page(page, num_rows, LengthKind::Byte)
                .unwrap();
            assert_eq!(byte_page.values.len(), num_rows);
            for i in 0..num_rows {
                let row = start + i;
                if rows[row].is_none() {
                    assert!(byte_page.nulls.as_ref().unwrap().is_set(i) == false);
                } else {
                    assert_eq!(byte_page.values[i], rows[row].unwrap().len() as i32);
                }
            }
            if is_utf8 {
                let char_page = region
                    .decode_page(page, num_rows, LengthKind::Char)
                    .unwrap();
                for i in 0..num_rows {
                    let row = start + i;
                    if let Some(s) = rows[row] {
                        let text = std::str::from_utf8(s).unwrap();
                        assert_eq!(char_page.values[i], text.chars().count() as i32);
                    }
                }
            }
        }
        // Selected decode returns dense values for the requested rows only.
        let active: Vec<u32> = vec![1, 3, 4, 8, 11];
        let selected = region
            .decode_page_selected(0, 7, &[0, 1, 3, 4, 6], LengthKind::Byte)
            .unwrap();
        assert_eq!(selected.values.len(), 5);
        assert_eq!(selected.values[1], 6); // "你好"
        assert_eq!(selected.values[2], 0); // NULL slot
        let _ = active;
    }
}

#[test]
fn length_region_rejects_corruption() {
    let rows: Vec<&[u8]> = vec![b"aaa", b"bbbb", b"c", b"dddddd"];
    let get_row = |i: usize| rows[i];
    let region_bytes = encode_length_region(rows.len(), 2, None, true, &get_row).unwrap();
    let region = LengthRegion::parse(&region_bytes).unwrap();
    assert_eq!(region.page_count(), 2);

    // Corrupt a page block byte: the per-page CRC must reject it.
    let mut corrupt = region_bytes.clone();
    let desc_start = 12;
    let rel_offset = u32::from_le_bytes(corrupt[desc_start..desc_start + 4].try_into().unwrap());
    corrupt[rel_offset as usize + 1] ^= 0x55;
    let bad = LengthRegion::parse(&corrupt).unwrap();
    assert!(bad.decode_page(0, 2, LengthKind::Byte).is_err());

    // Truncated region is rejected at parse time.
    assert!(LengthRegion::parse(&region_bytes[..20]).is_err());

    // A page without a character stream cannot answer CharLength.
    let binary_bytes = encode_length_region(rows.len(), 2, None, false, &get_row).unwrap();
    let binary_region = LengthRegion::parse(&binary_bytes).unwrap();
    assert!(binary_region.decode_page(0, 2, LengthKind::Char).is_err());
    assert!(binary_region.decode_page(0, 2, LengthKind::Byte).is_ok());
}

#[test]
fn length_region_handles_all_null_and_empty_pages() {
    let validity: Vec<bool> = vec![false; 3];
    let nulls = Bitmap::from_bools(&validity);
    let get_row = |_: usize| &[][..];
    let region_bytes = encode_length_region(3, 4, Some(&nulls), true, &get_row).unwrap();
    let region = LengthRegion::parse(&region_bytes).unwrap();
    let page = region.decode_page(0, 3, LengthKind::Char).unwrap();
    assert!(page.nulls.as_ref().unwrap().count_ones() == 0);
    assert_eq!(page.values.as_slice(), &[0, 0, 0]);

    let empty: Vec<&[u8]> = Vec::new();
    let region_bytes = encode_length_region(0, 4, None, true, &|_| empty[0]).unwrap();
    let region = LengthRegion::parse(&region_bytes).unwrap();
    assert_eq!(region.page_count(), 0);
}

#[test]
fn paged_column_writes_length_span_for_byte_strings_only() {
    use std::io::Cursor;

    use goose_format::EncoderProfile;
    use goose_format::test_utils::CodecChoice;
    use goose_format::test_utils::EncodingChoice;
    use goose_format::test_utils::write_paged_column;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_vector::Vector;

    let values = vec![
        ScalarValue::Utf8("abc".into()),
        ScalarValue::Utf8("你好".into()),
        ScalarValue::Null(DataType::Utf8),
        ScalarValue::Utf8(String::new()),
        ScalarValue::Utf8("a😀b".into()),
        ScalarValue::Utf8("hello world".into()),
    ];
    let field = Field::new("s", DataType::Utf8, true);
    let vector = Vector::from_scalars(&field.data_type, &values).unwrap();
    let mut out = Cursor::new(Vec::new());
    let meta = write_paged_column(
        &mut out,
        &field,
        &vector,
        EncodingChoice::Auto,
        CodecChoice::default(),
        EncoderProfile::default(),
        4,
    )
    .unwrap()
    .meta;
    let span = meta.length.expect("Utf8 column must carry a length region");
    let bytes = out.into_inner();
    let region = LengthRegion::parse(
        &bytes[span.offset as usize..(span.offset + u64::from(span.compressed_len)) as usize],
    )
    .unwrap();
    assert_eq!(region.page_count(), meta.page_count as usize);
    for page in 0..region.page_count() {
        let start = page * 4;
        let num_rows = (values.len() - start).min(4);
        let bytes_page = region
            .decode_page(page, num_rows, LengthKind::Byte)
            .unwrap();
        let chars_page = region
            .decode_page(page, num_rows, LengthKind::Char)
            .unwrap();
        for i in 0..num_rows {
            let v = &values[start + i];
            if matches!(v, ScalarValue::Null(_)) {
                assert!(!bytes_page.nulls.as_ref().unwrap().is_set(i));
            } else if let ScalarValue::Utf8(text) = v {
                assert_eq!(bytes_page.values[i], text.len() as i32);
                assert_eq!(chars_page.values[i], text.chars().count() as i32);
            }
        }
    }

    let int_field = Field::new("n", DataType::Int32, false);
    let int_vector = Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(1)]).unwrap();
    let mut out = Cursor::new(Vec::new());
    let int_meta = write_paged_column(
        &mut out,
        &int_field,
        &int_vector,
        EncodingChoice::Auto,
        CodecChoice::default(),
        EncoderProfile::default(),
        4096,
    )
    .unwrap()
    .meta;
    assert!(int_meta.length.is_none());
}
