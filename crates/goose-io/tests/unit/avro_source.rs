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

use std::io::Write;

use goose_io::AvroTableSource;
use goose_io::BuiltinFileFormat;
use goose_io::TableSource;
use goose_io::TextScanOptions;
use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::ScalarValue;

fn write_zigzag(out: &mut Vec<u8>, v: i64) {
    let mut n = ((v << 1) ^ (v >> 63)) as u64;
    loop {
        let mut b = (n & 0x7F) as u8;
        n >>= 7;
        if n != 0 {
            b |= 0x80;
        }
        out.push(b);
        if n == 0 {
            break;
        }
    }
}

fn write_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    write_zigzag(out, bytes.len() as i64);
    out.extend_from_slice(bytes);
}

fn write_str(out: &mut Vec<u8>, s: &str) {
    write_bytes(out, s.as_bytes());
}

fn compress_block(codec: &str, raw: &[u8]) -> Vec<u8> {
    match codec {
        "null" => raw.to_vec(),
        "deflate" => {
            let mut enc =
                flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::fast());
            enc.write_all(raw).unwrap();
            enc.finish().unwrap()
        }
        "snappy" => {
            let mut out = snap::raw::Encoder::new().compress_vec(raw).unwrap();
            let crc = crc32fast::hash(raw);
            out.extend_from_slice(&crc.to_be_bytes());
            out
        }
        "zstandard" => zstd::stream::encode_all(raw, 1).unwrap(),
        other => panic!("unexpected codec {other}"),
    }
}

fn build_ocf(schema_json: &str, codec: &str, blocks: &[(i64, Vec<u8>)]) -> Vec<u8> {
    let sync = *b"0123456789abcdef";
    let mut out = Vec::new();
    out.extend_from_slice(b"Obj\x01");
    write_zigzag(&mut out, 2);
    write_str(&mut out, "avro.schema");
    write_str(&mut out, schema_json);
    write_str(&mut out, "avro.codec");
    write_str(&mut out, codec);
    write_zigzag(&mut out, 0);
    out.extend_from_slice(&sync);
    for (count, raw) in blocks {
        let compressed = compress_block(codec, raw);
        write_zigzag(&mut out, *count);
        write_zigzag(&mut out, compressed.len() as i64);
        out.extend_from_slice(&compressed);
        out.extend_from_slice(&sync);
    }
    out
}

fn read_all_rows(source: &dyn TableSource, projection: Option<&[usize]>) -> Vec<Vec<ScalarValue>> {
    let (morsels, _) = source.plan_morsels(projection, &[], 1024).unwrap();
    let mut rows = Vec::new();
    for morsel in morsels {
        for batch in source.read_morsel(&morsel, 2).unwrap() {
            for r in 0..batch.num_rows {
                rows.push(batch.get_row(r));
            }
        }
    }
    rows
}

#[test]
fn avro_ocf_decodes_all_codecs_logical_types_nulls_and_complex_variants() {
    let schema_json = r#"{
        "type": "record",
        "name": "event",
        "fields": [
            {"name": "id", "type": "long"},
            {"name": "label", "type": ["null", "string"]},
            {"name": "ok", "type": "boolean"},
            {"name": "day", "type": {"type": "int", "logicalType": "date"}},
            {"name": "ts_ms", "type": {"type": "long", "logicalType": "timestamp-millis"}},
            {"name": "amount", "type": {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}},
            {"name": "tags", "type": {"type": "array", "items": "string"}}
        ]
    }"#;

    let mut raw_block = Vec::new();
    // Row 1: non-null label, positive decimal 123.45 (12345 = 0x3039), tags=["a","b"]
    write_zigzag(&mut raw_block, 1);
    write_zigzag(&mut raw_block, 1); // union branch 1 = string
    write_str(&mut raw_block, "alpha");
    raw_block.push(1);
    write_zigzag(&mut raw_block, 20000);
    write_zigzag(&mut raw_block, 1_700_000_000_123);
    write_bytes(&mut raw_block, &12345_i16.to_be_bytes());
    write_zigzag(&mut raw_block, 2);
    write_str(&mut raw_block, "a");
    write_str(&mut raw_block, "b");
    write_zigzag(&mut raw_block, 0);

    // Row 2: null label, negative decimal -0.50 (-50 = 0xCE), empty tags=[]
    write_zigzag(&mut raw_block, 2);
    write_zigzag(&mut raw_block, 0); // union branch 0 = null
    raw_block.push(0);
    write_zigzag(&mut raw_block, 20001);
    write_zigzag(&mut raw_block, 1_700_000_001_000);
    write_bytes(&mut raw_block, &(-50_i8).to_be_bytes());
    write_zigzag(&mut raw_block, 0);

    let dir = tempfile::tempdir().unwrap();
    for codec in ["null", "deflate", "snappy", "zstandard"] {
        let path = dir.path().join(format!("events_{codec}.avro"));
        let bytes = build_ocf(schema_json, codec, &[(2, raw_block.clone())]);
        std::fs::write(&path, bytes).unwrap();

        let source = BuiltinFileFormat::Avro
            .open(
                "events",
                path.to_str().unwrap(),
                StorageCredentials::default(),
                None,
                None,
                TextScanOptions::default(),
            )
            .unwrap();
        assert_eq!(goose_io::source_format_name(source.as_ref()), "avro");
        assert_eq!(source.schema().fields[0].data_type, DataType::Int64);
        assert_eq!(source.schema().fields[1].data_type, DataType::Utf8);
        assert!(source.schema().fields[1].nullable);
        assert_eq!(source.schema().fields[3].data_type, DataType::Date32);
        assert_eq!(
            source.schema().fields[4].data_type,
            DataType::TimestampMicros
        );
        assert_eq!(
            source.schema().fields[5].data_type,
            DataType::Decimal(10, 2)
        );
        assert_eq!(source.schema().fields[6].data_type, DataType::Variant);

        let rows = read_all_rows(source.as_ref(), None);
        assert_eq!(rows.len(), 2, "codec={codec}");
        assert_eq!(rows[0][0], ScalarValue::Int64(1));
        assert_eq!(rows[0][1], ScalarValue::Utf8("alpha".into()));
        assert_eq!(rows[0][2], ScalarValue::Boolean(true));
        assert_eq!(rows[0][3], ScalarValue::Date32(20000));
        assert_eq!(
            rows[0][4],
            ScalarValue::TimestampMicros(1_700_000_000_123_000)
        );
        assert_eq!(rows[0][5], ScalarValue::Decimal128(12345, 10, 2));
        assert_eq!(
            rows[0][6],
            ScalarValue::Variant(goose_ir::variant::parse_json(r#"["a","b"]"#).unwrap())
        );

        assert_eq!(rows[1][0], ScalarValue::Int64(2));
        assert_eq!(rows[1][1], ScalarValue::Null(DataType::Utf8));
        assert_eq!(rows[1][2], ScalarValue::Boolean(false));
        assert_eq!(rows[1][5], ScalarValue::Decimal128(-50, 10, 2));
        assert_eq!(
            rows[1][6],
            ScalarValue::Variant(goose_ir::variant::parse_json("[]").unwrap())
        );
    }

    // Glob + filename projection
    let glob = format!("{}/*.avro", dir.path().display());
    let source = AvroTableSource::open_locations(
        "glob_avro",
        vec![glob],
        StorageCredentials::default(),
        true,
    )
    .unwrap();
    let filename_col = source.schema().len() - 1;
    assert_eq!(source.schema().fields[filename_col].name, "filename");
    let projected = read_all_rows(&source, Some(&[0, filename_col]));
    assert_eq!(projected.len(), 8);
    assert!(
        projected
            .iter()
            .all(|row| matches!(&row[1], ScalarValue::Utf8(s) if s.ends_with(".avro")))
    );
}

#[test]
fn avro_ocf_rejects_corrupt_magic_sync_crc_and_amplification() {
    let dir = tempfile::tempdir().unwrap();
    let schema_json = r#"{"type":"record","name":"r","fields":[{"name":"id","type":"long"}]}"#;

    // 1. Bad magic
    let bad_magic = dir.path().join("bad_magic.avro");
    std::fs::write(&bad_magic, b"NOPE\x00\x00\x00\x00").unwrap();
    assert!(
        AvroTableSource::open_locations(
            "bad",
            vec![bad_magic.to_string_lossy().into_owned()],
            StorageCredentials::default(),
            false,
        )
        .is_err()
    );

    // 2. Sync marker mismatch
    let mut bad_sync_bytes = build_ocf(schema_json, "null", &[(1, vec![2])]);
    let last = bad_sync_bytes.len() - 1;
    bad_sync_bytes[last] ^= 0xFF;
    let bad_sync = dir.path().join("bad_sync.avro");
    std::fs::write(&bad_sync, bad_sync_bytes).unwrap();
    let src = AvroTableSource::open_locations(
        "bad_sync",
        vec![bad_sync.to_string_lossy().into_owned()],
        StorageCredentials::default(),
        false,
    )
    .unwrap();
    let (morsels, _) = src.plan_morsels(None, &[], 16).unwrap();
    assert!(src.read_morsel(&morsels[0], 16).is_err());

    // 3. Snappy CRC32 mismatch
    let mut bad_crc_bytes = build_ocf(schema_json, "snappy", &[(1, vec![2])]);
    let crc_pos = bad_crc_bytes.len() - 17;
    bad_crc_bytes[crc_pos] ^= 0x01;
    let bad_crc = dir.path().join("bad_crc.avro");
    std::fs::write(&bad_crc, bad_crc_bytes).unwrap();
    let src = AvroTableSource::open_locations(
        "bad_crc",
        vec![bad_crc.to_string_lossy().into_owned()],
        StorageCredentials::default(),
        false,
    )
    .unwrap();
    let (morsels, _) = src.plan_morsels(None, &[], 16).unwrap();
    assert!(src.read_morsel(&morsels[0], 16).is_err());

    // 4. Zero-byte amplification (claims records in 0 bytes)
    let amp_bytes = build_ocf(schema_json, "null", &[(1_000_000, Vec::new())]);
    let amp = dir.path().join("amp.avro");
    std::fs::write(&amp, amp_bytes).unwrap();
    let src = AvroTableSource::open_locations(
        "amp",
        vec![amp.to_string_lossy().into_owned()],
        StorageCredentials::default(),
        false,
    )
    .unwrap();
    let (morsels, _) = src.plan_morsels(None, &[], 16).unwrap();
    assert!(src.read_morsel(&morsels[0], 16).is_err());
}

#[test]
fn parse_byte_size_matches_bsize64_on_standard_units() {
    for raw in [
        "0", "1", "4096", "512B", "4KB", "4KiB", "16MB", "16MiB", "2GB", "2GiB", "1TB", "1TiB",
        "1.5MiB", "128 MiB", "64 k", "32 mi",
    ] {
        let ours = goose_ir::parse_byte_size(raw).unwrap_or_else(|e| panic!("{raw}: {e}"));
        let theirs = raw
            .trim()
            .parse::<bsize::BSize64>()
            .unwrap_or_else(|e| panic!("bsize {raw}: {e}"))
            .bytes();
        assert_eq!(ours, theirs, "mismatch on '{raw}'");
    }
    for bad in ["", "-1", "-1MiB", "abc", "10XB", "1.2.3MiB"] {
        assert!(goose_ir::parse_byte_size(bad).is_err(), "{bad}");
    }
}
