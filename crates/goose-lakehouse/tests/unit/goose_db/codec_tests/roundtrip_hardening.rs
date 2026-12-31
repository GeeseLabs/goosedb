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

use std::io::Cursor;

use goose_format::EncoderProfile;
use goose_format::fsst::FsstTable;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageIndex;
use goose_format::test_utils::CodecChoice;
use goose_format::test_utils::ColumnCodec;
use goose_format::test_utils::EncodingChoice;
use goose_format::test_utils::PackedLanes;
use goose_format::test_utils::decode_fastlanes_1024;
use goose_format::test_utils::encode_utf8_fsst_rows;
use goose_format::test_utils::pack_fastlanes_1024;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_lakehouse::test_utils::goose_db::codec::ColumnDecodeContext;
use goose_lakehouse::test_utils::goose_db::codec::PageDecodeScratch;
use goose_lakehouse::test_utils::goose_db::codec::decode_page;
use goose_lakehouse::test_utils::goose_db::codec::decode_page_selected;
use goose_lakehouse::test_utils::goose_db::codec::decode_utf8_fsst_to_vector;
use goose_lakehouse::test_utils::goose_db::codec::write_paged_column;
use goose_vector::Vector;

const ROWS: [usize; 8] = [0, 1, 63, 64, 65, 1023, 1024, 4096];

fn check_pages(
    ty: DataType,
    values: &[ScalarValue],
    choice: EncodingChoice,
    encoding: PageEncoding,
) {
    let rows = values.len();
    let field = Field::new("v", ty, false);
    let column = Vector::from_scalars(&field.data_type, values).unwrap();
    let mut out = Cursor::new(Vec::new());
    let meta = write_paged_column(
        &mut out,
        &field,
        &column,
        choice,
        CodecChoice::Explicit(ColumnCodec::Uncompressed),
        EncoderProfile::default(),
        4096,
    )
    .unwrap()
    .meta;
    let bytes = out.into_inner();
    let span = meta.page_index;
    let start = span.offset as usize;
    let index = PageIndex::decode(
        &bytes[start..start + span.compressed_len as usize],
        meta.page_count,
        meta.data_len,
    )
    .unwrap();
    assert_eq!(index.pages.len(), usize::from(rows != 0));
    for page in index.pages {
        assert_eq!(
            page.encoding(),
            if rows == 1 {
                PageEncoding::Constant
            } else {
                encoding
            }
        );
        let start = meta.data_offset as usize + page.rel_offset as usize;
        let raw = &bytes[start..start + page.compressed_len as usize];
        let mut scratch = PageDecodeScratch::new();
        let ctx = ColumnDecodeContext {
            field: &field,
            physical_type: meta.physical_type,
            emit_narrow_i64: false,
            dict: None,
            fsst: None,
            page_offsets: None,
        };
        let full = decode_page(raw, &page, ctx, &mut scratch).unwrap();
        assert_eq!(full.len(), rows);
        let active: Vec<_> = (0..rows as u32)
            .filter(|i| i % 13 == 0 || *i == rows as u32 - 1)
            .collect();
        let selected = decode_page_selected(raw, &page, ctx, &active, &mut scratch).unwrap();
        assert_eq!(selected.len(), active.len());
        let check = |actual: ScalarValue, row: usize| match (actual, &values[row]) {
            (ScalarValue::Float64(v), ScalarValue::Float64(want)) => {
                assert_eq!(v.to_bits(), want.to_bits())
            }
            (v, want) => assert_eq!(&v, want),
        };
        for i in 0..rows {
            check(full.get_scalar(i), i);
        }
        for (i, row) in active.into_iter().enumerate() {
            check(selected.get_scalar(i), row as usize);
        }
    }
}

#[test]
fn full_and_selected_pages_agree_at_tails() {
    for rows in ROWS {
        let runs: Vec<_> = (0..rows)
            .map(|i| ScalarValue::Int64((i / 7) as i64 - 40))
            .collect();
        check_pages(
            DataType::Int64,
            &runs,
            EncodingChoice::Rle,
            PageEncoding::Rle,
        );
        check_pages(
            DataType::Int64,
            &runs,
            EncodingChoice::ForBitPack,
            PageEncoding::ForBitPack,
        );
        let floats: Vec<_> = (0..rows)
            .map(|i| {
                ScalarValue::Float64(match i {
                    0 => -0.0,
                    62 => f64::from_bits(0x7ff8_0000_0000_1234),
                    _ => (i % 128) as f64 / 100.0,
                })
            })
            .collect();
        check_pages(
            DataType::Float64,
            &floats,
            EncodingChoice::Auto,
            PageEncoding::AlpFloat,
        );
    }
}

#[test]
fn transposed_lanes_with_negative_base() {
    for rows in ROWS {
        let deltas: Vec<_> = (0..rows).map(|i| (i * 17 % 512) as u64).collect();
        let mut body = Vec::new();
        pack_fastlanes_1024(&deltas, 9, &mut body);
        let lanes = PackedLanes::new(&body, rows, 9).unwrap();
        let mut decoded = vec![0i64; rows];
        decode_fastlanes_1024(lanes, -256, &mut decoded, |v| v).unwrap();
        for (i, delta) in deltas.iter().enumerate() {
            assert_eq!(decoded[i], *delta as i64 - 256);
        }
    }
}

#[test]
fn fsst_page_tails_with_inline_and_multibyte_strings() {
    let words = ["", "π", "repeated long string in a page"];
    let table = FsstTable::train(&[words[2].as_bytes(); 32]).unwrap();
    let reader = FsstTable::deserialize(&table.serialize()).unwrap();
    for rows in ROWS {
        let mut body = Vec::new();
        encode_utf8_fsst_rows(
            rows,
            |i| Some(words[i % words.len()].as_bytes()),
            &table,
            &mut body,
        );
        let page = decode_utf8_fsst_to_vector(&body, rows, None, &reader, &mut Vec::new()).unwrap();
        assert_eq!(page.len(), rows);
        for i in 0..rows {
            assert_eq!(
                page.get_scalar(i),
                ScalarValue::Utf8(words[i % words.len()].into())
            );
        }
    }
}
