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

use std::hint::black_box;
use std::io::Cursor;

use goose_format::EncoderProfile;
use goose_format::paged::PageDecompressor;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageEntry;
use goose_format::paged::PageIndex;
use goose_format::paged::StripeDecomp;
use goose_format::test_utils::CodecChoice;
use goose_format::test_utils::ColumnCodec;
use goose_format::test_utils::EncodingChoice;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::VariantBuilder;
use goose_ir::VariantRef;
use goose_lakehouse::test_utils::goose_db::codec::ColumnDecodeContext;
use goose_lakehouse::test_utils::goose_db::codec::PageDecodeScratch;
use goose_lakehouse::test_utils::goose_db::codec::decode_page;
use goose_lakehouse::test_utils::goose_db::codec::decode_page_selected;
use goose_lakehouse::test_utils::goose_db::codec::write_paged_column;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

const ROWS: usize = 4096;

fn field() -> Field {
    Field::new("events", DataType::Variant, true)
}

fn objects(mixed: bool) -> Vector {
    let mut out = VariantVectorBuilder::with_capacity(ROWS);
    let mut b = VariantBuilder::new();
    for row in 0..ROWS {
        if mixed && row < 4 {
            match row {
                0 => out.append_null(),
                1 => out.try_append_variant(VariantRef::JsonNull).unwrap(),
                2 => out.try_append_variant(VariantRef::String("other")).unwrap(),
                _ => {
                    b.begin_object();
                    b.end_object().unwrap();
                    out.try_append_builder(&mut b).unwrap();
                }
            }
            continue;
        }
        b.begin_object();
        b.add_string("id").unwrap();
        b.add_u64(u64::MAX - row as u64);
        b.add_string("active").unwrap();
        b.add_bool(row % 2 == 0);
        b.add_string("score").unwrap();
        b.add_f64(row as f64 + 0.125);
        b.add_string("delta").unwrap();
        b.add_i64(100 - row as i64);
        b.add_string("price").unwrap();
        b.add_decimal128(
            (1_i128 << 100) + row as i128,
            if row % 3 == 0 { 2 } else { 4 },
        );
        if !mixed || row != 4 {
            b.add_string("region").unwrap();
            match (mixed, row) {
                (true, 5) => b.add_json_null(),
                (true, 6) => b.add_i64(17),
                _ => b
                    .add_string(if row % 2 == 0 {
                        "北京"
                    } else {
                        "Northwest district"
                    })
                    .unwrap(),
            }
        }
        if mixed && row % 103 == 0 {
            b.add_string("rare").unwrap();
            b.begin_array();
            b.add_json_null();
            b.add_binary(&[0, 255]).unwrap();
            b.end_array().unwrap();
        }
        b.end_object().unwrap();
        out.try_append_builder(&mut b).unwrap();
    }
    Vector::Flat(out.finish())
}

struct Page {
    entry: PageEntry,
    bytes: Vec<u8>,
}

fn write(vector: &Vector, encoding: EncodingChoice, codec: CodecChoice) -> Page {
    let mut out = Cursor::new(Vec::new());
    let meta = write_paged_column(
        &mut out,
        &field(),
        vector,
        encoding,
        codec,
        EncoderProfile::default(),
        ROWS,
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
    assert_eq!(index.pages.len(), 1);
    let entry = index.pages.into_iter().next().unwrap();
    let start = (meta.data_offset + u64::from(entry.rel_offset)) as usize;
    let bytes = bytes[start..start + entry.compressed_len as usize].to_vec();
    assert_eq!(crc32fast::hash(&bytes), entry.crc32);
    Page { entry, bytes }
}

impl Page {
    fn read(&self, selected: Option<&[u32]>) -> Vector {
        let mut scratch = PageDecodeScratch::new();
        let mut decomp = PageDecompressor::new(None).unwrap();
        let mut ctx = StripeDecomp::new();
        let raw = decomp
            .decompress(
                &self.bytes,
                self.entry.uncompressed_len as usize,
                self.entry.codec(),
                &mut ctx,
            )
            .unwrap();
        let field = field();
        let decode_ctx = ColumnDecodeContext {
            field: &field,
            physical_type: goose_format::schema::PhysicalType::Binary,
            emit_narrow_i64: false,
            dict: None,
            fsst: None,
            page_offsets: None,
        };
        match selected {
            Some(rows) => decode_page_selected(raw, &self.entry, decode_ctx, rows, &mut scratch),
            None => decode_page(raw, &self.entry, decode_ctx, &mut scratch),
        }
        .unwrap()
    }
}

#[test]
fn typed_lanes_merge_with_sparse_residuals() {
    let input = objects(true);
    let plain = write(&input, EncodingChoice::Plain, CodecChoice::Auto);
    let page = write(&input, EncodingChoice::Auto, CodecChoice::Auto);
    assert_eq!(plain.entry.encoding(), PageEncoding::Plain);
    assert_eq!(page.entry.encoding(), PageEncoding::VariantShredded);
    assert!(page.bytes.len() < plain.bytes.len());
    assert_eq!(page.entry.null_count, 1);
    let rows = [0, 1, 2, 3, 4, 5, 6, 103, 1024, 4095];
    let selected = page.read(Some(&rows));
    let full = page.read(None);
    let old = plain.read(None);
    assert_eq!(full.len(), ROWS);
    for row in 0..ROWS {
        assert_eq!(full.get_scalar(row), input.get_scalar(row));
        assert_eq!(full.get_scalar(row), old.get_scalar(row));
    }
    assert_eq!(selected.len(), rows.len());
    for (i, row) in rows.into_iter().enumerate() {
        assert_eq!(selected.get_scalar(i), input.get_scalar(row as usize));
    }
    assert_eq!(page.read(Some(&[])).len(), 0);
    assert!(selected.variant_at(0).is_none());
    assert!(matches!(selected.variant_at(1), Some(VariantRef::JsonNull)));
    assert!(
        selected
            .variant_at(4)
            .unwrap()
            .get_field("region")
            .is_none()
    );
    assert!(matches!(
        selected.variant_at(5).unwrap().get_field("region"),
        Some(VariantRef::JsonNull)
    ));
    assert!(matches!(
        selected.variant_at(6).unwrap().get_field("region"),
        Some(VariantRef::Int(17))
    ));
    let row = selected.variant_at(9).unwrap();
    assert!(matches!(row.get_field("id"), Some(VariantRef::UInt(v)) if v == u64::MAX - 4095));
    assert!(matches!(
        row.get_field("delta"),
        Some(VariantRef::Int(-3995))
    ));
    assert!(
        matches!(row.get_field("score"), Some(VariantRef::Float(v)) if v.to_bits() == 4095.125f64.to_bits())
    );
    assert!(
        matches!(row.get_field("price"), Some(VariantRef::Decimal(v, 2)) if v == (1_i128 << 100) + 4095)
    );
}

#[test]
fn plain_wins_for_non_objects_and_misleading_samples() {
    for majority_scalar in [true, false] {
        let mut out = VariantVectorBuilder::with_capacity(ROWS);
        let mut b = VariantBuilder::new();
        for row in 0..ROWS {
            if majority_scalar && row % 3 != 0 {
                out.try_append_variant(VariantRef::Int(row as i64)).unwrap();
                continue;
            }
            b.begin_object();
            // In the second case the sample sees a frequent field, but the
            // residual row index alone costs more than removing the key.
            if majority_scalar || row % 32 == 0 {
                b.add_string("x").unwrap();
                b.add_i64(row as i64);
            }
            b.add_string("a").unwrap();
            b.begin_array();
            b.end_array().unwrap();
            b.end_object().unwrap();
            out.try_append_builder(&mut b).unwrap();
        }
        let input = Vector::Flat(out.finish());
        let page = write(
            &input,
            EncodingChoice::Auto,
            CodecChoice::Explicit(ColumnCodec::Uncompressed),
        );
        assert_eq!(page.entry.encoding(), PageEncoding::Plain);
        let selected = page.read(Some(&[1, 4095]));
        assert_eq!(selected.get_scalar(0), input.get_scalar(1));
        assert_eq!(selected.get_scalar(1), input.get_scalar(4095));
    }
}

#[test]
fn shredded_without_residual_rejects_invalid_headers() {
    let input = objects(false);
    let mut page = write(
        &input,
        EncodingChoice::Auto,
        CodecChoice::Explicit(ColumnCodec::Uncompressed),
    );
    assert_eq!(page.entry.encoding(), PageEncoding::VariantShredded);
    assert_eq!(page.read(Some(&[309])).get_scalar(0), input.get_scalar(309));
    let mut scratch = PageDecodeScratch::new();
    let field = field();
    let ctx = ColumnDecodeContext {
        field: &field,
        physical_type: goose_format::schema::PhysicalType::Binary,
        emit_narrow_i64: false,
        dict: None,
        fsst: None,
        page_offsets: None,
    };
    for len in [0, 1, 4, page.bytes.len() - 1] {
        assert!(decode_page(&page.bytes[..len], &page.entry, ctx, &mut scratch).is_err());
    }
    page.bytes[1] = 255;
    assert!(decode_page(&page.bytes, &page.entry, ctx, &mut scratch).is_err());
}

#[test]
#[ignore = "release comparison of stored bytes and end-to-end Variant page throughput"]
fn variant_shredded_release() {
    const RUNS: usize = 100;
    let clock = goose_ir::GlobalContext::current();
    let seconds = |start| (clock.monotonic_ns() - start) as f64 * 1e-9;
    let input = objects(true);
    let plain = write(&input, EncodingChoice::Plain, CodecChoice::Auto);
    let selected: Vec<_> = (0..ROWS as u32).step_by(64).collect();
    for encoding in [EncodingChoice::Plain, EncodingChoice::Auto] {
        let start = clock.monotonic_ns();
        for _ in 0..RUNS {
            black_box(write(&input, encoding, CodecChoice::Auto));
        }
        let write_rate = (ROWS * RUNS) as f64 / seconds(start);
        let page = write(&input, encoding, CodecChoice::Auto);
        let rate = |rows: Option<&[u32]>| {
            let start = clock.monotonic_ns();
            for _ in 0..RUNS {
                black_box(page.read(rows));
            }
            (rows.map_or(ROWS, <[u32]>::len) * RUNS) as f64 / seconds(start)
        };
        eprintln!(
            "{:?} stored={} plain/stored={:.2} write={write_rate:.0} full={:.0} selected={:.0} rows/s",
            page.entry.encoding(),
            page.bytes.len(),
            plain.bytes.len() as f64 / page.bytes.len() as f64,
            rate(None),
            rate(Some(&selected))
        );
    }
}
