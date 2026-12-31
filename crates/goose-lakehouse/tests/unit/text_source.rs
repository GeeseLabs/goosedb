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

use goose_io::IoError;
use goose_io::TableSource;
use goose_io::object_store::ObjectStore;
use goose_io::test_utils::global::IoGlobalContextTestExt;
use goose_io::test_utils::text_source::CsvStripeScanner;
use goose_io::test_utils::text_source::infer::json_word;
use goose_io::test_utils::text_source::*;
use goose_ir::DataType;
use goose_ir::ScalarValue;

#[test]
fn unprojected_csv_spelling_proofs_preserve_overflow_and_calendar_errors() {
    let options = TextScanOptions::default();
    for (dt, spellings) in [
        (
            DataType::Int8,
            &["-99", "127", "128", "-129", "+", "0bad"][..],
        ),
        (DataType::UInt8, &["99", "255", "256", "-1"]),
        (DataType::Float64, &[".1", "-1.", "1.2.3", "-.", "+1e2"]),
        (
            DataType::Date32,
            &[
                "0000-02-28",
                "2026-02-29",
                "2024-02-29",
                "2026-0a-01",
                "2026-01-00",
            ],
        ),
    ] {
        for raw in spellings {
            if infer::csv_value_fits(raw.as_bytes(), &dt) {
                assert!(
                    infer::csv_word(raw, &dt, &options, None).is_ok(),
                    "{dt} {raw}"
                );
            }
        }
    }
}

#[test]
fn csv_float_overflow_rejects_the_same_rows_under_projection() {
    let data = b"id,x\n1,340000000000000000000000000000000000000\n2,-350000000000000000000000000000000000000\n3,inf\n";
    let source = TextTableSource::open_input_bytes(
        "t",
        data.to_vec().into(),
        Some(TextFormat::Csv),
        TextScanOptions {
            ignore_errors: true,
            column_types: [("x".into(), DataType::Float32)].into(),
            ..Default::default()
        },
    )
    .unwrap();
    for projection in [None, Some(&[0][..]), Some(&[][..])] {
        let (splits, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(projection, &[], 16))
            .unwrap();
        let rows: usize = splits
            .iter()
            .flat_map(|m| source.read_morsel(m, 16).unwrap())
            .map(|b| b.num_rows)
            .sum();
        assert_eq!(rows, 2, "{projection:?}");
    }
}

#[test]
fn jsonl_stripes_skip_records_once_and_preserve_decimal_digits() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("amounts.jsonl");
    let data = br#"{"header":1}

{"header":2}
{"x":0.12345678901234567890}
{"x":-1234567890123456789e-20}
"#;
    std::fs::write(&path, data).unwrap();
    let options = TextScanOptions {
        skip_leading_records: 2,
        column_types: [("x".into(), DataType::Decimal(21, 20))].into(),
        ..Default::default()
    };
    for stripe in [5, 1024] {
        let source = TextTableSource::open_locations_with_options(
            "t",
            vec![path.to_string_lossy().into()],
            None,
            options.clone(),
            Default::default(),
        )
        .unwrap()
        .with_stripe_bytes(stripe);
        assert_eq!(source.schema().field(0).name, "x");
        let (splits, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 1))
            .unwrap();
        let values: Vec<_> = splits
            .iter()
            .flat_map(|m| source.read_morsel(m, 1).unwrap())
            .map(|b| b.get_row(0)[0].clone())
            .collect();
        assert_eq!(
            values,
            [
                ScalarValue::Decimal128(12345678901234567890, 21, 20),
                ScalarValue::Decimal128(-1234567890123456789, 21, 20),
            ]
        );
    }
}

#[test]
fn json_schema_sampling_checks_nested_numbers_and_preserves_last_duplicate() {
    let bytes = br#"{"b":[{"nested":1e9999}],"bad":1}
{"a":1,"a":"text","b":[{"nested":1e100}]}
"#;
    let open = |ignore_errors| {
        TextTableSource::open_input_bytes(
            "t",
            bytes.to_vec().into(),
            Some(TextFormat::Jsonl),
            TextScanOptions {
                ignore_errors,
                ..Default::default()
            },
        )
    };
    assert!(open(false).is_err());
    let source = open(true).unwrap();
    assert_eq!(source.schema().field(0).name, "a");
    assert_eq!(source.schema().field(0).data_type, DataType::Utf8);
    assert_eq!(source.schema().field(1).data_type, DataType::Variant);
    assert!(source.schema().fields.iter().all(|f| f.name != "bad"));
}

#[test]
fn local_schema_samples_track_file_replacements_and_scan_options() {
    let host = goose_ir::GlobalContext::isolated().build();
    let _host = host.enter();
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("data.csv");
    let mut data = String::from("n,region\n");
    for _ in 0..4500 {
        data.push_str("1,east\n");
    }
    data.push_str("w,west\n");
    std::fs::write(&path, &data).unwrap();
    let scan = |options| {
        TextTableSource::open_locations_with_options(
            "t",
            vec![path.to_string_lossy().into()],
            Some(TextFormat::Csv),
            options,
            Default::default(),
        )
        .unwrap()
    };
    let narrow = TextScanOptions {
        sample_size: 10,
        ..Default::default()
    };
    for _ in 0..2 {
        assert_eq!(
            scan(Default::default()).schema().field(0).data_type,
            DataType::Utf8
        );
        assert_eq!(
            scan(narrow.clone()).schema().field(0).data_type,
            DataType::Int64
        );
    }
    let device =
        goose_io::test_utils::local_io::Device::for_file(&std::fs::metadata(&path).unwrap());
    let other = TextScanOptions {
        tenant: goose_ir::TenantTag::new("csv-sampler", 100).unwrap(),
        ..narrow
    };
    assert_eq!(scan(other).schema().field(0).data_type, DataType::Int64);
    assert!(
        device
            .shared
            .snapshot()
            .iter()
            .any(|row| row.tenant_id == "csv-sampler" && row.completed_ops > 0)
    );
    let replaced = dir.join("new.csv");
    std::fs::write(
        &replaced,
        data.replace(',', ";").replace("w;west", "9;west"),
    )
    .unwrap();
    std::fs::rename(replaced, &path).unwrap();
    let next = scan(Default::default());
    assert_eq!(next.schema().field(0).data_type, DataType::Int64);
    assert_eq!(next.options_ref().delimiter, Some(b';'));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn csv_dialect_matches_across_inference_frames_and_workers() {
    let data = b"id,note\n1,\"first\\\"\nline\"\n2,\"invalid\nline\"extra\n3,   \n4\n5,tail\n";
    let options = TextScanOptions {
        escape: Some(b'\\'),
        sample_size: 2,
        all_varchar: true,
        null_padding: false,
        ignore_errors: true,
        ..Default::default()
    };
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("escaped.csv");
    std::fs::write(&path, data).unwrap();
    let file = TextTableSource::open_locations_with_options(
        "t",
        vec![path.to_string_lossy().into()],
        Some(TextFormat::Csv),
        options.clone(),
        Default::default(),
    )
    .unwrap()
    .with_stripe_bytes(5);
    let wire = file.encode_stage_source(&[]).unwrap().unwrap();
    let worker = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "t",
        file.schema(),
        &wire,
        vec![],
    )
    .unwrap();
    let stdin =
        TextTableSource::open_input_bytes("t", data.to_vec().into(), None, options).unwrap();
    for src in [&file as &dyn TableSource, &stdin, worker.as_ref()] {
        let (splits, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 128))
            .unwrap();
        let mut rows = vec![];
        for split in splits {
            for batch in src.read_morsel(&split, 128).unwrap() {
                rows.extend((0..batch.num_rows).map(|i| batch.get_row(i)));
            }
        }
        assert_eq!(
            rows,
            vec![
                vec![
                    ScalarValue::Utf8("1".into()),
                    ScalarValue::Utf8("first\"\nline".into())
                ],
                vec![
                    ScalarValue::Utf8("3".into()),
                    ScalarValue::Utf8("   ".into())
                ],
                vec![
                    ScalarValue::Utf8("5".into()),
                    ScalarValue::Utf8("tail".into())
                ],
            ]
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn csv_whitespace_preserves_string_fields_and_nulls_numeric_fields() {
    let data = b"n,t\n1,text\n   ,   \n null , null \n,\n";
    let source = TextTableSource::open_input_bytes(
        "t",
        data.to_vec().into(),
        Some(TextFormat::Csv),
        Default::default(),
    )
    .unwrap();
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 100))
        .unwrap();
    let actual = morsels
        .iter()
        .flat_map(|m| source.read_morsel(m, 100).unwrap())
        .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)).collect::<Vec<_>>())
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("text".into())],
            vec![
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Utf8("   ".into())
            ],
            vec![
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Utf8(" null ".into())
            ],
            vec![
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Null(DataType::Utf8)
            ],
        ]
    );
}

#[test]
fn fixed_text_stripes_emit_batches_within_the_scan_window() {
    let dir = std::env::temp_dir().join(format!("text_window_{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    for (name, input) in [
        ("events.csv", "id\n1\n2\n3\n"),
        ("events.jsonl", "{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n"),
    ] {
        let path = dir.join(name);
        std::fs::write(&path, input).unwrap();
        let src = TextTableSource::open_paths("events", vec![path]).unwrap();
        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
            .unwrap();
        assert_eq!(morsels.len(), 1);
        let mut values = Vec::new();
        src.read_morsel_streaming(&morsels[0], 1024, 1, &mut |batch| {
            assert_eq!(batch.num_rows, 1);
            values.push(batch.get_row(0)[0].clone());
            Ok(true)
        })
        .unwrap();
        assert_eq!(values, (1..=3).map(ScalarValue::Int64).collect::<Vec<_>>());
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn jsonl_variant_builder_recovers_after_a_rejected_row() {
    let dtype = DataType::Variant;
    let mut column = column::Column::new(&dtype, 4);
    let raw = |text: &str| serde_json::from_str::<Box<serde_json::value::RawValue>>(text).unwrap();
    let first = raw(r#"{"z":1,"a":[2],"z":3}"#);
    column.json(Some(&first), &dtype, None).unwrap();
    // A syntactically valid JSON number exceeds Variant's finite number range.
    let rejected = raw(r#"{"partial":[true,1e9999]}"#);
    assert!(column.json(Some(&rejected), &dtype, None).is_err());
    column.json(None, &dtype, None).unwrap();
    let last = raw(r#"[null,{"b":2,"a":1}]"#);
    column.json(Some(&last), &dtype, None).unwrap();
    column.truncate(2);
    column.json(Some(&last), &dtype, None).unwrap();
    let result = column.take(&dtype, 0);
    assert_eq!(result.len(), 3);
    assert_eq!(result.get_scalar(1), ScalarValue::Null(dtype));
    for (row, json) in [(0, r#"{"a":[2],"z":3}"#), (2, last.get())] {
        assert_eq!(
            result.get_scalar(row),
            ScalarValue::Variant(goose_ir::variant::parse_json(json).unwrap())
        );
    }
}

#[test]
fn jsonl_scalar_leaf_observes_duplicates_unicode_numbers_and_nulls() {
    let root = DataType::Variant;
    for text in [false, true] {
        let leaf = goose_vector::VariantLeaf {
            output: 0,
            path: vec!["a".into(), "x".into()].into(),
            text,
        };
        let mut column = column::Column::leaf(&leaf, 8);
        let rows = [
            r#"{"a":{"x":7},"a":{"y":9}}"#,
            r#"{"a":{"x":3},"a":null}"#,
            r#"{"A":{"x":false}}"#,
            r#"{"\u0061":{"x":null}}"#,
            r#"{"a":{"x":"a\u2603"}}"#,
            r#"{"a":{"x":1.20e2}}"#,
            r#"{"a":{"x":-0}}"#,
            r#"{"a":{"x":-0.0000}}"#,
            r#"{"a":{"x":0.0000123400}}"#,
            r#"{"a":{"x":-1073741824.75}}"#,
            r#"{"a":{"x":999999999999998.25}}"#,
            r#"{"a":{"x":1.7976931348623157e308}}"#,
            r#"{"a":{"x":{"z":3,"b":4}}}"#,
        ];
        for raw in rows {
            let raw = serde_json::from_str::<&serde_json::value::RawValue>(raw).unwrap();
            column.json(Some(raw), &root, None).unwrap();
        }
        for bad in [
            r#"{"a":{"x":1},"d":[1e999]}"#,
            r#"{"a":{"x":"\uD800"},"a":{"x":1}}"#,
        ] {
            let raw = serde_json::from_str::<&serde_json::value::RawValue>(bad).unwrap();
            assert!(column.json(Some(raw), &root, None).is_err());
        }
        let result = column.take(&leaf.data_type(), 0);
        for (i, raw) in rows.iter().enumerate() {
            let full = goose_ir::variant::parse_json(raw).unwrap();
            let found = full
                .as_ref()
                .get_field("a")
                .and_then(|v| v.get_field("x"))
                .filter(|v| !v.is_json_null());
            let expected = if text {
                found
                    .and_then(|v| v.to_display_string())
                    .map(ScalarValue::Utf8)
            } else {
                found.map(|v| ScalarValue::Variant(v.to_owned()))
            };
            assert_eq!(
                result.get_scalar(i),
                expected.unwrap_or(ScalarValue::Null(leaf.data_type()))
            );
        }
    }
}

#[test]
fn sibling_leaves_validate_overwritten_objects_and_reset_missing_descendants() {
    let root = DataType::Variant;
    let leaves =
        [("a", false), ("a.b", true), ("a.c", false), ("a.c", true)].map(|(path, text)| {
            goose_vector::VariantLeaf {
                output: 0,
                path: path.split('.').map(str::to_owned).collect(),
                text,
            }
        });
    let mut builder = column::Column::leaves(&leaves.iter().collect::<Vec<_>>(), 3);
    let rows = [
        r#"{"a":{"b":1,"c":2},"\u0061":{"c":null}}"#,
        r#"{"a":{"b":1},"a":[2]}"#,
        r#"{"a":{"b":"fine","c":4}}"#,
    ];
    for row in rows {
        let raw = serde_json::from_str::<&serde_json::value::RawValue>(row).unwrap();
        builder.json(Some(raw), &root, None).unwrap();
    }
    for raw in [
        r#"{"a":{"b":"\uD800"},"a":{}}"#,
        r#"{"a":{},"unused":[1e999]}"#,
    ] {
        let raw = serde_json::from_str::<&serde_json::value::RawValue>(raw).unwrap();
        assert!(builder.json(Some(raw), &root, None).is_err());
        builder.truncate(rows.len());
    }
    for (i, leaf) in leaves.iter().enumerate() {
        let out = builder.take_leaf(i, &leaf.data_type(), 0);
        for (r, raw) in rows.iter().enumerate() {
            let full = goose_ir::variant::parse_json(raw).unwrap();
            let found = leaf
                .path
                .iter()
                .try_fold(full.as_ref(), |v, k| v.get_field(k))
                .filter(|v| !v.is_json_null());
            let expected = if leaf.text {
                found
                    .and_then(|v| v.to_display_string())
                    .map(ScalarValue::Utf8)
            } else {
                found.map(|v| ScalarValue::Variant(v.to_owned()))
            };
            assert_eq!(
                out.get_scalar(r),
                expected.unwrap_or(ScalarValue::Null(leaf.data_type()))
            );
        }
    }
}

#[test]
fn jsonl_projected_variant_validates_skipped_values_and_decodes_selected_keys() {
    let dtype = DataType::Variant;
    let keep = goose_ir::variant::json::FieldProjection::new([&[String::from("a")][..]]);
    let mut column = column::Column::new(&dtype, 2);
    let raw = |text: &str| serde_json::from_str::<Box<serde_json::value::RawValue>>(text).unwrap();
    let row = raw(r#"{"a":1,"skip":{"nested":[1,2]},"\u0061":{"x":2,"y":3}}"#);
    column.json(Some(&row), &dtype, Some(&keep)).unwrap();
    for bad in [r#"{"a":1,"skip":[1e999]}"#, r#"{"skip":{"x":"\uD800"}}"#] {
        assert!(column.json(Some(&raw(bad)), &dtype, Some(&keep)).is_err());
    }
    let nested =
        goose_ir::variant::json::FieldProjection::new([&["a".to_string(), "y".to_string()][..]]);
    column.json(Some(&row), &dtype, Some(&nested)).unwrap();
    let missing = raw(r#"{"A":5}"#);
    column.json(Some(&missing), &dtype, Some(&keep)).unwrap();
    let result = column.take(&dtype, 0);
    for (idx, json) in [
        (0, r#"{"a":{"x":2,"y":3}}"#),
        (1, r#"{"a":{"y":3}}"#),
        (2, "{}"),
    ] {
        assert_eq!(
            result.get_scalar(idx),
            ScalarValue::Variant(goose_ir::variant::parse_json(json).unwrap())
        );
    }
}

#[test]
fn non_null_jsonl_values_require_a_successful_conversion() {
    let invalid = r#""not an integer""#;
    let error = json_word(invalid, &DataType::Int64, None).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption);
    let missing = json_word("null", &DataType::Int64, None).unwrap();
    assert_eq!(missing, None);
    assert_eq!(
        json_word("18446744073709551615", &DataType::UInt64, None).unwrap(),
        Some(u128::from(u64::MAX))
    );
    for bad in ["-0", "1.0", "-129", "128"] {
        assert!(json_word(bad, &DataType::Int8, None).is_err(), "{bad}");
    }
    assert_eq!(
        json_word("-0.0", &DataType::Float32, None).unwrap(),
        Some(u128::from((-0.0f32).to_bits()))
    );
}

#[test]
fn compressed_scan_charges_decompressed_bytes() {
    use std::io::Write;
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("input.csv.gz");
    let mut writer = flate2::write::GzEncoder::new(
        std::fs::File::create(&path).unwrap(),
        flate2::Compression::fast(),
    );
    writer.write_all(b"x\n").unwrap();
    for _ in 0..4_000 {
        writer
            .write_all(b"some repeatedly compressed text\n")
            .unwrap();
    }
    writer.finish().unwrap();
    assert!(path.metadata().unwrap().len() < 4096);
    let source = TextTableSource::open_locations(
        "data",
        vec![path.to_str().unwrap().to_owned()],
        Default::default(),
    )
    .unwrap();
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4096))
        .unwrap();
    assert_eq!(morsels.len(), 1);
    let budget = goose_vector::ScanByteBudget::new(Some(4096));
    let _budget = budget.enter();
    let err = source
        .read_morsel_streaming(&morsels[0], 256, 16_384, &mut |_| Ok(true))
        .unwrap_err();
    assert!(err.message.contains("max_scan_bytes"), "{err}");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn stdin_aliases_require_an_explicit_session() {
    for location in [
        "-",
        "/dev/stdin",
        "/dev/fd/0",
        "/proc/self/fd/0",
        "/proc/thread-self/fd/0",
        "/proc/42/fd/0",
        "FILE://LOCALHOST/%64ev/fd/0",
        "file:///%64ev/%73tdin",
    ] {
        assert!(is_stdin_location(location), "{location}");
        let result =
            TextTableSource::open_locations("data", vec![location.into()], Default::default());
        assert!(result.is_err(), "{location}");
    }
    assert!(capture_input(&b"12345"[..], 4).is_err());
    assert_eq!(&*capture_input(&b"1234"[..], 4).unwrap(), b"1234");
}

#[cfg(unix)]
#[test]
fn stdin_aliases_follow_links_in_the_path() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&root).unwrap();
    std::os::unix::fs::symlink("/dev", root.join("devices")).unwrap();
    std::os::unix::fs::symlink("devices/stdin", root.join("input.csv")).unwrap();
    assert!(is_stdin_location(root.join("input.csv").to_str().unwrap()));
    assert!(is_stdin_location(
        root.join("devices/fd/0").to_str().unwrap()
    ));
    assert!(!is_stdin_location(
        root.join("devices/fd/1").to_str().unwrap()
    ));
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn compressed_text_streams_one_morsel_and_roundtrips_worker_source() {
    use std::io::Write;

    fn gzip(bytes: &[u8]) -> Vec<u8> {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(bytes).unwrap();
        encoder.finish().unwrap()
    }

    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let mut csv = gzip(b"id;note\r\n1;\"first\n");
    csv.extend(gzip(b"line\"\r\n2;second\r3;last"));
    let json = zstd::stream::encode_all(&b"\xef\xbb\xbf{\"id\":1}\n{\"id\":2}\n{\"id\":3}"[..], 0)
        .unwrap();
    for (ext, bytes, expected_first) in [
        (
            "csv.gz",
            &csv,
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Utf8("first\nline".into()),
            ],
        ),
        // Detect compression by magic when the filename has no compression suffix.
        ("jsonl", &json, vec![ScalarValue::Int64(1)]),
    ] {
        let file = dir.join(format!("rows.{ext}"));
        std::fs::write(&file, bytes).unwrap();
        let src = TextTableSource::open_paths("rows", vec![file])
            .unwrap()
            .with_stripe_bytes(1);
        let wire = src.encode_stage_source(&[]).unwrap().unwrap();
        let worker = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
            "rows",
            src.schema(),
            &wire,
            vec![],
        )
        .unwrap();
        let (morsels, _) = worker
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1))
            .unwrap();
        assert_eq!(morsels.len(), 1);
        let mut first = Vec::new();
        worker
            .read_morsel_streaming(&morsels[0], 1, 4096, &mut |batch| {
                first.push(batch.get_row(0));
                Ok(false)
            })
            .unwrap();
        assert_eq!(first, vec![expected_first]);
        let all = worker.read_morsel(&morsels[0], 1).unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(all[2].get_row(0)[0], ScalarValue::Int64(3));
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn reader_sniffs_compressed_json_with_bom_and_can_replay() {
    let input = zstd::stream::encode_all(&b"\xef\xbb\xbf  {\"n\":2}\n"[..], 0).unwrap();
    let src =
        TextTableSource::open_reader("stdin", input.as_slice(), None, Default::default()).unwrap();
    assert_eq!(src.format(), TextFormat::Jsonl);
    assert!(!src.supports_distributed_scan());
    assert!(src.encode_stage_source(&[]).unwrap().is_none());
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1))
        .unwrap();
    for _ in 0..2 {
        let batches = src.read_morsel(&morsels[0], 1).unwrap();
        assert_eq!(batches[0].get_row(0), vec![ScalarValue::Int64(2)]);
    }
}

#[test]
fn sniffed_csv_worker_preserves_headerless_rows_and_custom_quotes() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("rows.csv");
    std::fs::write(&file, "\u{feff}1;'a;b'\nNA;'a\nb'\n3;'a''b'\n").unwrap();
    let src = TextTableSource::open_locations_with_options(
        "rows",
        vec![file.to_string_lossy().into_owned()],
        None,
        TextScanOptions {
            has_header: Some(false),
            quote: b'\'',
            null_strings: Some(vec!["NA".into()]),
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .with_stripe_bytes(1);
    assert_eq!(src.options_ref().delimiter, Some(b';'));
    assert_eq!(src.schema().field(0).name, "column0");
    assert_eq!(src.schema().field(0).data_type, DataType::Int64);
    let wire = src.encode_stage_source(&[]).unwrap().unwrap();
    let worker = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "rows",
        src.schema(),
        &wire,
        vec![],
    )
    .unwrap();
    let (splits, _) = worker
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1))
        .unwrap();
    assert_eq!(splits.len(), 3);
    let rows: Vec<_> = splits
        .iter()
        .map(|m| worker.read_morsel(m, 1).unwrap()[0].get_row(0))
        .collect();
    assert_eq!(
        rows[0],
        vec![ScalarValue::Int64(1), ScalarValue::Utf8("a;b".into())]
    );
    assert!(rows[1][0].is_null());
    assert_eq!(rows[1][1], ScalarValue::Utf8("a\nb".into()));
    assert_eq!(rows[2][1], ScalarValue::Utf8("a'b".into()));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn dirty_text_records_are_atomic_across_inference_and_decoding() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    for (ext, prefix, dirty) in [
        (
            "csv",
            "k,v\n1,2\n",
            &b"3,4,extra\n5,\xff\n\"unfinished\n7,8\n"[..],
        ),
        (
            "jsonl",
            "{\"k\":1,\"v\":2}\n",
            &b"{\xff}\ninvalid\n4\n{\"k\":7,\"v\":8}\n"[..],
        ),
    ] {
        let file = dir.join(format!("rows.{ext}"));
        let open = |ignore_errors| {
            TextTableSource::open_locations_with_options(
                "rows",
                vec![file.to_string_lossy().into_owned()],
                None,
                TextScanOptions {
                    ignore_errors,
                    ..Default::default()
                },
                Default::default(),
            )
        };
        let mut bytes = prefix.as_bytes().to_vec();
        bytes.extend_from_slice(dirty);
        std::fs::write(&file, bytes).unwrap();
        assert!(open(false).is_err());
        let src = open(true).unwrap();
        let (splits, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 100))
            .unwrap();
        let batch = src.read_morsel(&splits[0], 100).unwrap();
        assert_eq!(batch[0].num_rows, 2);
        assert_eq!(
            batch[0].get_row(1),
            vec![ScalarValue::Int64(7), ScalarValue::Int64(8)]
        );
    }
    for (filename, content) in [
        (
            "typed.csv",
            format!(
                "a,b\n{}3,bad\n4,5\n",
                "1,2\n".repeat(SCHEMA_INFER_MAX_RECORDS)
            ),
        ),
        (
            "repeated-date.csv",
            format!(
                "a,b\n{}3,2025-02-29\n4,2024-02-29\n",
                "1,2024-02-29\n".repeat(SCHEMA_INFER_MAX_RECORDS)
            ),
        ),
        (
            "typed.jsonl",
            format!(
                "{}{}\n{}\n",
                "{\"a\":1,\"b\":2}\n".repeat(SCHEMA_INFER_MAX_RECORDS),
                r#"{"a":3,"b":"bad"}"#,
                r#"{"a":4,"b":5}"#
            ),
        ),
    ] {
        let file = dir.join(filename);
        std::fs::write(&file, content).unwrap();
        for ignore_errors in [false, true] {
            let src = TextTableSource::open_locations_with_options(
                "typed",
                vec![file.to_string_lossy().into_owned()],
                None,
                TextScanOptions {
                    ignore_errors,
                    ..Default::default()
                },
                Default::default(),
            )
            .unwrap();
            for projection in [None, Some(&[][..]), Some(&[0][..])] {
                let (splits, _) = src
                    .plan_morsels(goose_vector::ScanPlanRequest::new(projection, &[], 10000))
                    .unwrap();
                let result = src.read_morsel(&splits[0], 10000);
                if ignore_errors {
                    assert_eq!(result.unwrap()[0].num_rows, SCHEMA_INFER_MAX_RECORDS + 1);
                } else {
                    assert!(result.is_err());
                }
            }
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn columns_sampled_across_files_keep_non_date_strings() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let a = dir.join("a.csv");
    let b = dir.join("b.csv");
    std::fs::write(&a, "v\n2026-01-01\n").unwrap();
    std::fs::write(&b, "v\nunknown\n").unwrap();
    let src = TextTableSource::open_paths("sample", vec![a, b]).unwrap();
    assert_eq!(src.schema().field(0).data_type, DataType::Utf8);
    let (m, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 10))
        .unwrap();
    assert_eq!(
        src.read_morsel(&m[1], 10).unwrap()[0].get_row(0)[0],
        ScalarValue::Utf8("unknown".into())
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn multi_file_text_schema_and_stripes_preserve_values() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    for (ext, a, b) in [
        ("csv", "x,y\n1,a\n", "z,x\nb,2.5\n"),
        (
            "jsonl",
            r#"{"x":1,"y":"a"}
"#,
            r#"{"z":"b","x":2.5}
"#,
        ),
    ] {
        let first = dir.join(format!("a.{ext}"));
        let last = dir.join(format!("b.{ext}"));
        std::fs::write(&first, a).unwrap();
        if ext == "csv" {
            std::fs::write(&last, format!("z,x\n{}", "b,2.5\n".repeat(32))).unwrap();
        } else {
            std::fs::write(&last, b.repeat(32)).unwrap();
        }
        let src = TextTableSource::open_paths("sample", vec![first, last]).unwrap();
        assert_eq!(src.schema().fields[0].data_type, DataType::Float64);
        assert!(src.schema().fields[1].nullable && src.schema().fields[2].nullable);
        let plan = |rows| {
            src.plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], rows).with_drivers(2))
                .unwrap()
                .0
        };
        let small = plan(1);
        assert!(small.len() > plan(1024).len());
        let rows: Vec<_> = small
            .iter()
            .flat_map(|m| src.read_morsel(m, 10).unwrap())
            .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)).collect::<Vec<_>>())
            .collect();
        assert_eq!(rows.len(), 33);
        assert!(rows[0][2].is_null() && rows[1][1].is_null());
        assert_eq!(rows[1][0], ScalarValue::Float64(2.5));
        assert_eq!(rows[1][2], ScalarValue::Utf8("b".into()));
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn csv_multiline_quotes_and_multi_stripe_parallel_scan() {
    let dir = std::env::temp_dir().join(format!("goose_csv_test_{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let csv_path = dir.join("events.csv");
    let content = "id,note,score,active,day\r\n\
        1,\"hello \"\"world\"\"\nline two\",12.5,true,2026-11-24\r\n\
        2,\"plain, comma\",42,false,2026-11-25\r\n\
        3,\"multi\r\nline\r\nquoted\",,true,2026-11-25\r\n\
        4,simple,99.25,false,2026-11-26\r\n";
    std::fs::write(&csv_path, content).unwrap();

    let src = TextTableSource::open_paths("events", vec![csv_path])
        .unwrap()
        .with_stripe_bytes(48);
    assert_eq!(src.schema().fields[0].data_type, DataType::Int64);
    assert_eq!(src.schema().fields[1].data_type, DataType::Utf8);
    assert_eq!(src.schema().fields[2].data_type, DataType::Float64);
    assert!(src.schema().fields[2].nullable);
    assert_eq!(src.schema().fields[3].data_type, DataType::Boolean);
    assert_eq!(src.schema().fields[4].data_type, DataType::Date32);

    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[0, 1, 2]),
            &[],
            1024,
        ))
        .unwrap();
    assert!(
        morsels.len() >= 2,
        "expected multiple stripes, got {}",
        morsels.len()
    );

    let mut rows = Vec::new();
    for m in &morsels {
        for b in src.read_morsel(m, 1024).unwrap() {
            for r in 0..b.num_rows {
                rows.push(b.get_row(r));
            }
        }
    }
    assert_eq!(rows.len(), 4);
    assert_eq!(
        rows[0][1],
        ScalarValue::Utf8("hello \"world\"\nline two".into())
    );
    assert_eq!(rows[1][1], ScalarValue::Utf8("plain, comma".into()));
    assert_eq!(
        rows[2][1],
        ScalarValue::Utf8("multi\r\nline\r\nquoted".into())
    );
    assert!(rows[2][2].is_null());
    assert_eq!(rows[3][0], ScalarValue::Int64(4));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn jsonl_schema_inference_missing_keys_and_multi_stripe() {
    let dir = std::env::temp_dir().join(format!("goose_jsonl_test_{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let jsonl_path = dir.join("logs.jsonl");
    let content = concat!(
        "{\"id\": 1, \"val\": 10, \"ts\": \"2026-11-24T10:00:00Z\"}\n",
        "{\"id\": 2, \"val\": 12.5, \"extra\": \"hi\", \"ts\": \"2026-11-25T11:30:00Z\"}\n",
        "{\"id\": 3, \"ts\": \"2026-11-26T12:00:00Z\"}\n",
    );
    std::fs::write(&jsonl_path, content).unwrap();

    let src = TextTableSource::open_paths("logs", vec![jsonl_path])
        .unwrap()
        .with_stripe_bytes(50);
    let id_f = src.schema().field(src.schema().index_of("id").unwrap());
    assert_eq!(id_f.data_type, DataType::Int64);
    let val_f = src.schema().field(src.schema().index_of("val").unwrap());
    assert_eq!(val_f.data_type, DataType::Float64);
    assert!(val_f.nullable);
    let ts_f = src.schema().field(src.schema().index_of("ts").unwrap());
    assert_eq!(ts_f.data_type, DataType::TimestampMicros);
    let extra_f = src.schema().field(src.schema().index_of("extra").unwrap());
    assert_eq!(extra_f.data_type, DataType::Utf8);
    assert!(extra_f.nullable);

    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    assert!(morsels.len() >= 2);
    let mut total = 0usize;
    for m in &morsels {
        for b in src.read_morsel(m, 1024).unwrap() {
            total += b.num_rows;
        }
    }
    assert_eq!(total, 3);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn streaming_csv_stripe_scanner_matches_across_arbitrary_chunk_boundaries() {
    // Include UTF-8 BOM, quoted header, escaped `""`, multiline quoted strings, and `\r\n`.
    let mut payload = vec![0xEF, 0xBB, 0xBF];
    payload.extend_from_slice(
        b"\"id\",\"note\"\r\n1,\"hello \"\"world\"\"\nline two\"\r\n2,\"plain, comma\"\n3,\"end\"\"quote\"\r\n4,tail",
    );

    let run_with_chunk = |chunk_sz: usize| {
        let mut scanner = CsvStripeScanner::new(24, b',', &TextScanOptions::default(), 1);
        for chunk in payload.chunks(chunk_sz) {
            scanner.feed(chunk);
        }
        scanner.finish_checked().unwrap()
    };

    let expected = run_with_chunk(payload.len());
    assert_eq!(expected.0, payload.len() as u64);
    assert!(expected.1.len() >= 2);
    for chunk_sz in [1usize, 2, 3, 5, 7, 13] {
        assert_eq!(
            run_with_chunk(chunk_sz),
            expected,
            "stripe boundaries drifted for chunk_sz={chunk_sz}"
        );
    }
}

#[test]
fn hive_pruned_text_and_worker_plan_identical_driver_stripes() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    for part in ["keep", "skip"] {
        let dir = root.join(format!("part={part}"));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("rows.csv"),
            format!("value\n{}", "abcdefghijklmno\n".repeat(100_000)),
        )
        .unwrap();
    }
    let src = TextTableSource::open_locations(
        "events",
        vec![format!("{}/*/*.csv", root.display())],
        Default::default(),
    )
    .unwrap();
    let field = &src.schema().fields[src.schema().index_of("part").unwrap()];
    let filters = [goose_ir::col_ref(field).eq(goose_ir::lit("keep"))];
    let plan = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &filters, 1_000_000).with_drivers(1))
        .unwrap();
    assert_eq!(plan.1.pruned_files, 1);
    assert!(plan.0.len() > 1);
    assert_eq!(
        src.estimated_scan_input_bytes(Some(&[]), &filters),
        Some(plan.1.bytes_scanned)
    );
    assert_eq!(
        src.estimated_scan_input_bytes(None, &[]),
        Some(2 * plan.1.bytes_scanned)
    );
    let wire = src.encode_stage_source(&filters).unwrap().unwrap();
    let worker = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "events",
        src.schema(),
        &wire,
        vec![],
    )
    .unwrap();
    let remote = worker
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &filters, 1_000_000).with_drivers(1))
        .unwrap();
    let planned = |ranges: &[goose_vector::IoMorsel]| {
        ranges
            .iter()
            .map(|m| m.planned_scan_bytes().unwrap())
            .sum::<u64>()
    };
    assert_eq!(planned(&plan.0), planned(&remote.0));
    // The file total includes the header consumed while finding CSV boundaries.
    assert_eq!(
        planned(&plan.0),
        plan.1.bytes_scanned - b"value\n".len() as u64
    );
    assert_eq!(plan.0.len(), remote.0.len());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn csv_local_drivers_claim_each_remote_byte_once() {
    use bytes::Bytes;
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let io = Arc::new(goose_io::IoGlobalContext::default().with_io_concurrency(1));
    host.set_extension(io.clone());
    let _host = host.enter();

    use goose_io::object_store::BoxFuture;

    struct CountedCsv {
        data: Bytes,
        ranges: std::sync::Mutex<Vec<(u64, usize)>>,
    }
    impl ObjectStore for CountedCsv {
        fn file_len<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
            Box::pin(async { Ok(self.data.len() as u64) })
        }
        fn get_range<'a>(
            &'a self,
            _key: &'a str,
            start: u64,
            len: usize,
        ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
            Box::pin(async move {
                self.ranges.lock().unwrap().push((start, len));
                Ok(self.data.slice(start as usize..start as usize + len))
            })
        }
    }

    let mut raw = Vec::from(b"\xef\xbb\xbfskip;this\r\nid;note\r\n".as_slice());
    for i in 0..256 {
        raw.extend_from_slice(format!("{i};\"two\r\nlines and \"\"quotes\"\"\"").as_bytes());
        if i != 255 {
            raw.extend_from_slice(if i % 2 == 0 { b"\r" } else { b"\r\n" });
        }
    }
    let options = TextScanOptions {
        delimiter: Some(b';'),
        skip_leading_records: 1,
        ..Default::default()
    };
    let mut source =
        TextTableSource::open_input_bytes("t", raw.clone().into(), Some(TextFormat::Csv), options)
            .unwrap();
    *source.stdin_mut() = None;
    *source.stripe_bytes_mut() = 113;
    source.set_first_file_key("s3://bucket/rows.csv".into());
    let store = Arc::new(CountedCsv {
        data: raw.into(),
        ranges: Default::default(),
    });
    *source.store_mut() = Some(store.clone());
    {
        let _slot = io.io_semaphore_ref().try_acquire(1).unwrap();
        let _deadline = goose_vector::QueryDeadline::after_ms(Some(25)).enter();
        let key = source.first_file_key();
        let err = read_byte_range(key, source.store_ref(), 0, 4).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::Cancelled);
        let mut stream = open_text_file(key, source.store_ref(), store.data.len() as u64).unwrap();
        let err = stream.read(&mut [0; 4]).unwrap_err();
        assert_eq!(
            goose_io::test_utils::text_stream::text_read_error(err).code,
            goose_ir::ErrorCode::Cancelled
        );
        assert!(store.ranges.lock().unwrap().is_empty());
    }

    assert!(
        source
            .estimated_split_count(goose_vector::ScanPlanRequest::new(None, &[], 100))
            .unwrap()
            > 1
    );
    let (goose_vector::ScanMorsels::Deferred(cursor), stats) = source
        .plan_local_morsels(goose_vector::ScanPlanRequest::new(None, &[], 100).with_drivers(4))
        .unwrap()
    else {
        panic!("expected a deferred CSV scan");
    };
    assert_eq!(stats.bytes_scanned, store.data.len() as u64);
    assert!(store.ranges.lock().unwrap().is_empty());
    let decode = |driver| {
        let mut rows = Vec::new();
        while let Some((morsel, _)) = cursor.next(driver, 256, &|| false).unwrap() {
            for batch in source.read_morsel(&morsel, 16).unwrap() {
                for i in 0..batch.num_rows {
                    assert_eq!(
                        batch.columns[1].get_scalar(i),
                        ScalarValue::Utf8("two\r\nlines and \"quotes\"".into())
                    );
                    let ScalarValue::Int64(id) = batch.columns[0].get_scalar(i) else {
                        panic!("expected integer ID")
                    };
                    rows.push(id);
                }
            }
        }
        rows
    };
    let mut rows = std::thread::scope(|threads| {
        let workers: Vec<_> = (0..4)
            .map(|driver| threads.spawn(move || decode(driver)))
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>()
    });
    rows.sort_unstable();
    assert_eq!(rows, (0..256).collect::<Vec<_>>());
    let mut next = 0;
    for &(start, len) in store.ranges.lock().unwrap().iter() {
        assert_eq!(start, next);
        assert!(len <= 113);
        next += len as u64;
    }
    assert_eq!(next, store.data.len() as u64);
}

#[test]
fn csv_local_cursor_checks_cancellation_and_limits_during_record_framing() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("large.csv");
    let raw = format!("column\n\"{}\"\n", "a\n".repeat(400));
    std::fs::write(&path, &raw).unwrap();
    let mut source = TextTableSource::open_paths("csv", vec![path]).unwrap();
    *source.stripe_bytes_mut() = 8;
    let cursor = || match source
        .plan_local_morsels(goose_vector::ScanPlanRequest::new(None, &[], 100).with_drivers(4))
        .unwrap()
        .0
    {
        goose_vector::ScanMorsels::Deferred(cursor) => cursor,
        _ => panic!("expected a deferred CSV scan"),
    };
    let calls = std::cell::Cell::new(0);
    let error = cursor()
        .next(0, 1024, &|| {
            calls.set(calls.get() + 1);
            calls.get() == 3
        })
        .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
    let error = cursor().next(0, 128, &|| false).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    let budget = goose_vector::ScanByteBudget::new(Some(64));
    let _scope = budget.enter();
    let error = cursor().next(0, 1024, &|| false).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::QuotaExceeded);
    assert!(error.message.contains("max_scan_bytes"));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn single_csv_driver_preserves_headerless_file_and_record_order() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&dir).unwrap();
    let mut paths = Vec::new();
    for n in 0..5 {
        let path = dir.join(format!("{n}.tsv"));
        std::fs::write(
            &path,
            format!("skip this row\n{}\tfirst\n{}\tlast", n * 2, n * 2 + 1),
        )
        .unwrap();
        paths.push(path.to_string_lossy().into_owned());
    }
    let options = TextScanOptions {
        has_header: Some(false),
        skip_leading_records: 1,
        ..Default::default()
    };
    let mut source = TextTableSource::open_locations_with_options(
        "t",
        paths,
        Some(TextFormat::Tsv),
        options,
        Default::default(),
    )
    .unwrap();
    *source.stripe_bytes_mut() = 5;
    let (goose_vector::ScanMorsels::Deferred(cursor), _) = source
        .plan_local_morsels(
            goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 100).with_drivers(4),
        )
        .unwrap()
    else {
        panic!("expected a deferred TSV scan");
    };
    let mut values = Vec::new();
    while let Some((morsel, _)) = cursor.next(0, 128, &|| false).unwrap() {
        for batch in source.read_morsel(&morsel, 8).unwrap() {
            values.extend((0..batch.num_rows).map(|i| batch.columns[0].get_scalar(i)));
        }
    }
    assert_eq!(values, (0..10).map(ScalarValue::Int64).collect::<Vec<_>>());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn json_array_and_pretty_objects_retain_records_across_scan_modes() {
    let input = b"\xef\xbb\xbf[\n{ \"n\": 1, \"s\": \"}]\" },\n{\n \"n\": 2,\n \"s\":\"[{\"\n}\n]";
    let stdin =
        TextTableSource::open_reader("stdin", input.as_slice(), None, Default::default()).unwrap();
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("objects.json");
    std::fs::write(
        &path,
        b"{\n\"n\":1,\"s\":\"}]\"\n}\n{\n\"n\":2,\"s\":\"[{\"\n}",
    )
    .unwrap();
    let file = TextTableSource::open_paths("file", vec![path])
        .unwrap()
        .with_stripe_bytes(2);
    let wire = file.encode_stage_source(&[]).unwrap().unwrap();
    let worker = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "file",
        file.schema(),
        &wire,
        vec![],
    )
    .unwrap();
    for source in [&stdin as &dyn TableSource, &file, worker.as_ref()] {
        let (splits, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(&[source.schema().index_of("n").unwrap()]),
                &[],
                1,
            ))
            .unwrap();
        let rows: Vec<_> = splits
            .iter()
            .flat_map(|split| source.read_morsel(split, 1).unwrap())
            .map(|b| b.get_row(0))
            .collect();
        assert_eq!(
            rows,
            vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]]
        );
    }
    for bad in [r#"[{"n":1},]"#, r#"[{"n":1}{"n":2}]"#, r#"[{"n":1}] {}"#] {
        assert!(
            TextTableSource::open_reader("stdin", bad.as_bytes(), None, Default::default())
                .is_err()
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn mixed_json_sequence_retains_multiline_records_across_stripes_and_stdin() {
    let input = br#"{"n":1}
{"nested":[{}
,{"x":"}"}],
"n":2}
{"n":3}
"#;
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&dir).unwrap();
    let options = TextScanOptions {
        sample_size: 1,
        ..Default::default()
    };
    let stdin = TextTableSource::open_reader("t", input.as_slice(), None, options.clone()).unwrap();
    let path = dir.join("mixed.jsonl");
    std::fs::write(&path, input).unwrap();
    let file = TextTableSource::open_locations_with_options(
        "t",
        vec![path.to_string_lossy().into()],
        None,
        options.clone(),
        Default::default(),
    )
    .unwrap()
    .with_stripe_bytes(3);
    let wire = file.encode_stage_source(&[]).unwrap().unwrap();
    let worker = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "t",
        file.schema(),
        &wire,
        vec![],
    )
    .unwrap();
    for source in [&stdin as &dyn TableSource, &file, worker.as_ref()] {
        let (splits, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 1))
            .unwrap();
        let values: Vec<_> = splits
            .iter()
            .flat_map(|m| source.read_morsel(m, 1).unwrap())
            .map(|b| b.get_row(0)[0].clone())
            .collect();
        assert_eq!(values, (1..=3).map(ScalarValue::Int64).collect::<Vec<_>>());
    }
    let path = dir.join("mixed.jsonl.zst");
    std::fs::write(
        &path,
        zstd::stream::encode_all(input.as_slice(), 1).unwrap(),
    )
    .unwrap();
    let compressed = TextTableSource::open_locations_with_options(
        "t",
        vec![path.to_string_lossy().into()],
        None,
        options,
        Default::default(),
    )
    .unwrap();
    let (goose_vector::ScanMorsels::Deferred(cursor), _) = compressed
        .plan_local_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 1).with_drivers(4))
        .unwrap()
    else {
        panic!("expected deferred compressed parser")
    };
    let mut values = Vec::new();
    while let Some((split, _)) = cursor.next(0, 256, &|| false).unwrap() {
        for b in compressed.read_morsel(&split, 1).unwrap() {
            values.push(b.get_row(0)[0].clone());
        }
    }
    assert_eq!(values, (1..=3).map(ScalarValue::Int64).collect::<Vec<_>>());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn json_suffix_recovers_line_errors_and_documents_consume_shared_scan_budget() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("rows.json");
    std::fs::write(
        &path,
        b"{\"n\":1}\n\nbad\n{\"bad\":\n{\"n\":2}\n{\"n\":3}{\"n\":4}\n",
    )
    .unwrap();
    let source = TextTableSource::open_locations_with_options(
        "t",
        vec![path.to_string_lossy().into()],
        None,
        TextScanOptions {
            ignore_errors: true,
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    let (splits, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 10))
        .unwrap();
    let rows: Vec<_> = source
        .read_morsel(&splits[0], 10)
        .unwrap()
        .into_iter()
        .flat_map(|b| {
            (0..b.num_rows)
                .map(|i| b.get_row(i)[0].clone())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(rows, (1..=4).map(ScalarValue::Int64).collect::<Vec<_>>());
    let doc = br#"[{"n":1},{"n":2}]"#;
    std::fs::write(&path, doc).unwrap();
    let source = TextTableSource::open_paths("t", vec![path]).unwrap();
    let (splits, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 10))
        .unwrap();
    let budget = goose_vector::ScanByteBudget::new(Some((2 * doc.len() - 1) as u64));
    let _entered = budget.enter();
    source.read_morsel(&splits[0], 10).unwrap();
    assert_eq!(budget.remaining(), Some((doc.len() - 1) as u64));
    assert!(source.read_morsel(&splits[0], 10).is_err());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn compressed_and_positional_drivers_parse_bounded_blocks_once() {
    use std::io::Write;
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let mut csv = String::from("\u{feff}id,note\r\n");
    let mut jsonl = String::new();
    for id in 0..500 {
        if id % 37 == 0 {
            csv.push_str(&format!("{id},\"multi\n{}\nline\"\r\n", "x".repeat(94)));
        } else {
            csv.push_str(&format!("{id},note-{id}\r\n"));
        }
        jsonl.push_str(&format!("{{\"id\":{id},\"note\":\"multi\\nline\"}}\n"));
    }
    for format in ["csv", "jsonl"] {
        let raw = if format == "csv" { &csv } else { &jsonl };
        for suffix in ["", "gz", "zst"] {
            if format == "jsonl" && suffix.is_empty() {
                continue;
            }
            let path = dir.join(format!(
                "input.{format}{}",
                if suffix.is_empty() {
                    String::new()
                } else {
                    format!(".{suffix}")
                }
            ));
            let bytes = match suffix {
                "gz" => {
                    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), Default::default());
                    encoder.write_all(raw.as_bytes()).unwrap();
                    encoder.finish().unwrap()
                }
                "zst" => zstd::stream::encode_all(raw.as_bytes(), 1).unwrap(),
                _ => raw.as_bytes().to_vec(),
            };
            std::fs::write(&path, bytes).unwrap();
            let source = TextTableSource::open_paths("t", vec![path])
                .unwrap()
                .with_stripe_bytes(53);
            let id = source.schema().index_of("id").unwrap();
            let (goose_vector::ScanMorsels::Deferred(cursor), _) = source
                .plan_local_morsels(
                    goose_vector::ScanPlanRequest::new(Some(&[id]), &[], 64).with_drivers(4),
                )
                .unwrap()
            else {
                panic!("expected concurrent cursor");
            };
            assert!(cursor.estimated_splits() > 1);
            let decode = |driver: usize| {
                let mut ids = Vec::new();
                while let Some((split, len)) = cursor.next(driver, 512, &|| false).unwrap() {
                    assert!(len > 0 && len <= 512);
                    for batch in source.read_morsel(&split, 64).unwrap() {
                        for r in 0..batch.num_rows {
                            let ScalarValue::Int64(id) = batch.get_row(r)[0] else {
                                panic!("expected ID");
                            };
                            ids.push(id);
                        }
                    }
                }
                ids
            };
            let mut all = std::thread::scope(|scope| {
                let jobs = (0..4)
                    .map(|driver| scope.spawn(move || decode(driver)))
                    .collect::<Vec<_>>();
                jobs.into_iter()
                    .flat_map(|job| job.join().unwrap())
                    .collect::<Vec<_>>()
            });
            all.sort_unstable();
            assert_eq!(all, (0..500).collect::<Vec<_>>());
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn unsampled_json_files_detect_array_framing_on_coordinator_and_worker() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let paths = (0..9)
        .map(|i| {
            let path = dir.join(format!("{i}.jsonl"));
            let data = if i == 7 {
                r#"[{"id":7},{"id":8}]"#
            } else {
                r#"{"id":1}"#
            };
            std::fs::write(&path, data).unwrap();
            path
        })
        .collect();
    let local = TextTableSource::open_paths("d", paths).unwrap();
    let wire = local.encode_stage_source(&[]).unwrap().unwrap();
    let worker = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "d",
        local.schema(),
        &wire,
        vec![],
    )
    .unwrap();
    for source in [&local as &dyn TableSource, worker.as_ref()] {
        let (splits, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4))
            .unwrap();
        let mut ids = Vec::new();
        for split in splits {
            for batch in source.read_morsel(&split, 8).unwrap() {
                ids.extend((0..batch.num_rows).map(|i| batch.column(0).get_scalar(i)));
            }
        }
        ids.sort();
        let mut expected = vec![ScalarValue::Int64(1); 8];
        expected.extend([ScalarValue::Int64(7), ScalarValue::Int64(8)]);
        assert_eq!(ids, expected);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn compressed_csv_framing_respects_escapes_boundaries_and_record_budget() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("mixed.csv.zst");
    let mut input = Vec::from(
        &b"\xef\xbb\xbfskip\r\nid,note\r\n1,plain\r\n2,\"literal \\\" and\r\nnewline\"\r\n3,tail"[..],
    );
    std::fs::write(
        &path,
        zstd::stream::encode_all(input.as_slice(), 1).unwrap(),
    )
    .unwrap();
    let options = TextScanOptions {
        escape: Some(b'\\'),
        skip_leading_records: 1,
        ..Default::default()
    };
    let open_source = || {
        TextTableSource::open_locations_with_options(
            "t",
            vec![path.to_string_lossy().into_owned()],
            Some(TextFormat::Csv),
            options.clone(),
            Default::default(),
        )
        .unwrap()
        .with_stripe_bytes(5)
    };
    let cursor = |source: &TextTableSource| {
        let (goose_vector::ScanMorsels::Deferred(c), _) = source
            .plan_local_morsels(goose_vector::ScanPlanRequest::new(None, &[], 100).with_drivers(16))
            .unwrap()
        else {
            panic!("expected deferred blocks")
        };
        c
    };
    let source = open_source();
    let c = cursor(&source);
    assert!(c.estimated_splits() >= 16);
    let mut rows = Vec::new();
    while let Some((split, _)) = c.next(0, 1024, &|| false).unwrap() {
        for batch in source.read_morsel(&split, 8).unwrap() {
            rows.extend((0..batch.num_rows).map(|i| batch.get_row(i)));
        }
    }
    assert_eq!(
        rows,
        [(1, "plain"), (2, "literal \" and\r\nnewline"), (3, "tail")]
            .map(|(id, note)| vec![ScalarValue::Int64(id), ScalarValue::Utf8(note.into())])
    );
    input.clear();
    input.extend_from_slice(b"skip\nid,note\n1,\"");
    input.extend_from_slice(&[b'a'; 128]);
    input.extend_from_slice(b"\"\n");
    std::fs::write(
        &path,
        zstd::stream::encode_all(input.as_slice(), 1).unwrap(),
    )
    .unwrap();
    let source = open_source();
    let c = cursor(&source);
    let error = loop {
        match c.next(0, 128, &|| false) {
            Ok(Some(_)) => {}
            Err(err) => break err,
            Ok(None) => panic!("oversized row must fail"),
        }
    };
    assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn local_text_inference_and_compressed_rows_share_the_spill_device_gate() {
    use std::io::Write;
    let host = goose_ir::GlobalContext::builder_from_host().build();
    host.set_extension(Arc::new(
        goose_io::IoGlobalContext::default().with_local_io_concurrency(1),
    ));
    let _host = host.enter();
    let path = std::env::temp_dir().join(format!("{}.csv.gz", goose_io::new_run_id()));
    let mut writer = flate2::write::GzEncoder::new(
        std::fs::File::create(&path).unwrap(),
        flate2::Compression::default(),
    );
    writer.write_all(b"x\n17\n42\n").unwrap();
    writer.finish().unwrap();
    let device = goose_io::test_utils::local_io::Device::for_file(&path.metadata().unwrap());
    let open = || {
        TextTableSource::open_locations(
            "t",
            vec![path.to_string_lossy().into_owned()],
            Default::default(),
        )
    };
    {
        let _slot = device.acquire(1).unwrap();
        let _deadline = goose_vector::QueryDeadline::after_ms(Some(25)).enter();
        assert_eq!(open().err().unwrap().code, goose_ir::ErrorCode::Cancelled);
    }
    let source = open().unwrap();
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4096))
        .unwrap();
    {
        let _slot = device.acquire(1).unwrap();
        let _deadline = goose_vector::QueryDeadline::after_ms(Some(25)).enter();
        let err = source
            .read_morsel_streaming(&morsels[0], 4096, 1 << 20, &mut |_| Ok(true))
            .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::Cancelled);
    }
    let mut rows = 0;
    source
        .read_morsel_streaming(&morsels[0], 4096, 1 << 20, &mut |batch| {
            rows += batch.num_rows;
            Ok(true)
        })
        .unwrap();
    assert_eq!(rows, 2);
    std::fs::remove_file(path).unwrap();
}

mod infer_tests {
    use goose_io::test_utils::text_source::infer::*;

    #[test]
    fn timestamp_text_round_trips_at_microsecond_limits() {
        for micros in [i64::MIN, -1, 0, 120_000, i64::MAX] {
            let text = goose_ir::format_timestamp_micros(micros);
            assert_eq!(parse_iso_timestamp_micros(&text), Some(micros));
        }
        assert_eq!(
            parse_iso_timestamp_micros("1969-12-31T23:59:59.999999999Z[UTC]"),
            Some(-1)
        );
        assert_eq!(parse_iso_timestamp_micros("+294247-02-30 04:00:54"), None);
    }
}

mod jsonl_tests {
    use goose_io::test_utils::text_source::jsonl::*;

    #[test]
    fn sparse_projection_validates_skipped_objects_and_resolves_case_collisions() {
        let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
            "Id",
            goose_ir::DataType::Int64,
            true,
        )]);
        let proj = Projection::new(&schema, &[0]);
        let wide = (0..60)
            .map(|n| format!(r#""extra_{n}":{{"unused":[null,true]}}"#))
            .collect::<Vec<_>>()
            .join(",");
        let read = |body: &str| {
            let mut cells = [Cell::default()];
            proj.read(body, &mut cells, &mut String::new())
                .map(|()| cells[0].get().map(|v| v.get().to_owned()))
        };
        assert_eq!(
            read(&format!(r#"{{{wide},"id":42}}"#)).unwrap().as_deref(),
            Some("42")
        );
        assert!(read(r#"{"id":1,"ID":2}"#).is_err());
        assert_eq!(
            read(r#"{"ID":2,"Id":3,"id":1}"#).unwrap().as_deref(),
            Some("3")
        );
        for bad in [
            r#"{"Id":1,"extra":[false,]}"#,
            r#"{"Id":1,"extra":[1e999]}"#,
            r#"{"Id":1,"extra":{"x":"\uD800"}}"#,
            r#"{"id":1e999,"Id":1}"#,
        ] {
            assert!(read(bad).is_err(), "{bad}");
        }
    }
}

#[test]
fn csv_lossless_inference_column_types_and_default_nullable() {
    let data = concat!(
        "quoted_zip,raw_zip,phone,order_id,bare_zero,decimal_val,iso_date\n",
        "\"01234\",02139,+8613800138000,12345678901234567890123,0,0.25,0001-01-01\n",
        "\"56789\",00420,+14155552671,12345678901234567890124,-0,-0.50,2026-01-15\n",
        "\"00001\",10001,8613800138001,42,7,1.75,2026-02-20\n",
    );
    let source = TextTableSource::open_input_bytes(
        "ids",
        data.as_bytes().to_vec().into(),
        Some(TextFormat::Csv),
        TextScanOptions::default(),
    )
    .unwrap();
    let schema = source.schema();
    assert_eq!(
        schema
            .fields
            .iter()
            .map(|f| (&f.name[..], f.data_type.clone(), f.nullable))
            .collect::<Vec<_>>(),
        vec![
            ("quoted_zip", DataType::Utf8, true),
            ("raw_zip", DataType::Utf8, true),
            ("phone", DataType::Utf8, true),
            ("order_id", DataType::Utf8, true),
            ("bare_zero", DataType::Int64, true),
            ("decimal_val", DataType::Float64, true),
            ("iso_date", DataType::Date32, true),
        ]
    );
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 64))
        .unwrap();
    let rows: Vec<_> = morsels
        .iter()
        .flat_map(|m| source.read_morsel(m, 64).unwrap())
        .flat_map(|b| (0..b.num_rows).map(move |i| b.get_row(i)))
        .collect();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0][0], ScalarValue::Utf8("01234".into()));
    assert_eq!(rows[0][1], ScalarValue::Utf8("02139".into()));
    assert_eq!(rows[0][2], ScalarValue::Utf8("+8613800138000".into()));
    assert_eq!(
        rows[0][3],
        ScalarValue::Utf8("12345678901234567890123".into())
    );
    assert_eq!(
        rows[1][3],
        ScalarValue::Utf8("12345678901234567890124".into())
    );
    assert_ne!(rows[0][3], rows[1][3]);

    // Explicit per-column overrides parse VARCHAR and DECIMAL losslessly without f64 roundtrip.
    let mut opts = TextScanOptions::default();
    opts.column_types.insert("bare_zero".into(), DataType::Utf8);
    opts.column_types
        .insert("DECIMAL_VAL".into(), DataType::Decimal(18, 4));
    let typed_data = "bare_zero,decimal_val\n02139,123456789012.3456\n";
    let typed = TextTableSource::open_input_bytes(
        "typed",
        typed_data.as_bytes().to_vec().into(),
        Some(TextFormat::Csv),
        opts,
    )
    .unwrap();
    assert_eq!(typed.schema().field(0).data_type, DataType::Utf8);
    assert_eq!(typed.schema().field(1).data_type, DataType::Decimal(18, 4));
    let (morsels, _) = typed
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 64))
        .unwrap();
    let batch = &typed.read_morsel(&morsels[0], 64).unwrap()[0];
    assert_eq!(batch.get_row(0)[0], ScalarValue::Utf8("02139".into()));
    assert_eq!(
        batch.get_row(0)[1],
        ScalarValue::Decimal128(1_234_567_890_123_456, 18, 4)
    );
}

#[test]
fn csv_null_padding_default_false_and_errors_report_file_and_line() {
    assert!(!TextScanOptions::default().null_padding);
    let dir = std::env::temp_dir().join(format!("csv_line_err_{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();

    // 1. Short row fails during inference by default with file path and 1-based line 3.
    let short_path = dir.join("short.csv");
    std::fs::write(&short_path, "a,b,c,d\n1,2,3,4\n5,6\n7,8,9,10\n").unwrap();
    let short_str = short_path.to_string_lossy().into_owned();
    let err = TextTableSource::open_locations_with_options(
        "short",
        vec![short_str.clone()],
        Some(TextFormat::Csv),
        TextScanOptions::default(),
        Default::default(),
    )
    .err()
    .expect("short row should fail by default");
    assert!(
        err.message.contains(&short_str) && err.message.contains("at line 3"),
        "{err}"
    );
    assert!(
        err.message.contains("record has 2 columns, expected 4"),
        "{err}"
    );

    // 2. Short row beyond sample_size=1 fails during execution on the exact physical line even
    //    after multiline quoted fields and across multiple stripes.
    let multi_path = dir.join("multiline_short.csv");
    std::fs::write(
        &multi_path,
        "id,note,val\n1,\"hello\nworld\",10\n2,ok,20\n3,only_two\n",
    )
    .unwrap();
    let multi_str = multi_path.to_string_lossy().into_owned();
    let source = TextTableSource::open_locations_with_options(
        "multi",
        vec![multi_str.clone()],
        Some(TextFormat::Csv),
        TextScanOptions {
            sample_size: 1,
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap()
    .with_stripe_bytes(16);
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 64))
        .unwrap();
    let exec_err = morsels
        .iter()
        .try_for_each(|m| source.read_morsel(m, 64).map(|_| ()))
        .unwrap_err();
    assert!(
        exec_err.message.contains(&multi_str) && exec_err.message.contains("at line 5"),
        "{exec_err}"
    );

    // 3. Explicit null_padding=true pads short rows with trailing NULLs.
    let padded = TextTableSource::open_locations_with_options(
        "padded",
        vec![short_str.clone()],
        Some(TextFormat::Csv),
        TextScanOptions {
            null_padding: true,
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    let (morsels, _) = padded
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 64))
        .unwrap();
    let rows: Vec<_> = morsels
        .iter()
        .flat_map(|m| padded.read_morsel(m, 64).unwrap())
        .flat_map(|b| (0..b.num_rows).map(move |i| b.get_row(i)))
        .collect();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[1][2], ScalarValue::Null(DataType::Int64));
    assert_eq!(rows[1][3], ScalarValue::Null(DataType::Int64));

    // 4. Bad typed cell beyond sample reports file path and exact 1-based line 4.
    let bad_type_path = dir.join("bad_type.csv");
    std::fs::write(&bad_type_path, "id,n\n1,10\n2,20\n3,not_an_int\n").unwrap();
    let bad_type_str = bad_type_path.to_string_lossy().into_owned();
    let bad_type = TextTableSource::open_locations_with_options(
        "bad_type",
        vec![bad_type_str.clone()],
        Some(TextFormat::Csv),
        TextScanOptions {
            sample_size: 2,
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    let (morsels, _) = bad_type
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 64))
        .unwrap();
    let type_err = morsels
        .iter()
        .try_for_each(|m| bad_type.read_morsel(m, 64).map(|_| ()))
        .unwrap_err();
    assert!(
        type_err.message.contains(&bad_type_str) && type_err.message.contains("at line 4"),
        "{type_err}"
    );

    // 5. Distributed TextStageFile preserves stripe start lines for non-first stripes; legacy
    //    frames without start lines omit `at line` instead of fabricating `at line 1`.
    let _ = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 64))
        .unwrap();
    let wire = source.encode_stage_source(&[]).unwrap().unwrap();
    let worker = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "multi",
        source.schema(),
        &wire,
        vec![],
    )
    .unwrap();
    let (worker_morsels, _) = worker
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 64))
        .unwrap();
    assert!(worker_morsels.len() >= 2, "expected multiple stripes");
    let worker_err = worker_morsels
        .iter()
        .try_for_each(|m| worker.read_morsel(m, 64).map(|_| ()))
        .unwrap_err();
    assert!(
        worker_err.message.contains(&multi_str) && worker_err.message.contains("at line 5"),
        "{worker_err}"
    );

    let (mut payload, blobs, http) =
        goose_lakehouse::test_utils::stage_scan::decode_io_stage_scan(&wire).unwrap();
    let goose_lakehouse::test_utils::stage_scan::IoStageScanPayload::Text(ref mut text_scan) =
        payload
    else {
        panic!("expected TextStageScan payload");
    };
    assert!(
        text_scan.files[0]
            .csv_stripe_start_lines
            .as_ref()
            .is_some_and(|lines| lines.len() >= 2),
        "expected serialized csv_stripe_start_lines"
    );
    text_scan.files[0].csv_stripe_start_lines = None;
    let legacy_wire =
        goose_lakehouse::test_utils::stage_scan::encode_io_stage_scan(&payload, &blobs, http)
            .unwrap();
    let legacy_worker = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "multi",
        source.schema(),
        &legacy_wire,
        vec![],
    )
    .unwrap();
    let (legacy_morsels, _) = legacy_worker
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 64))
        .unwrap();
    let legacy_err = legacy_morsels
        .iter()
        .try_for_each(|m| legacy_worker.read_morsel(m, 64).map(|_| ()))
        .unwrap_err();
    assert!(
        legacy_err.message.contains(&multi_str) && !legacy_err.message.contains("at line "),
        "{legacy_err}"
    );

    // 6. Explicit column_types fail closed when a column name does not match the CSV schema
    //    (including header=false with custom names), while allow_unmatched_column_types opts out.
    let ids_path = dir.join("ids.csv");
    std::fs::write(&ids_path, "order_no,amount\n02139,10.25\n").unwrap();
    let ids_str = ids_path.to_string_lossy().into_owned();
    let mut bad_override = TextScanOptions::default();
    bad_override
        .column_types
        .insert("order_id".into(), DataType::Utf8);
    let unknown_file_err = TextTableSource::open_locations_with_options(
        "ids",
        vec![ids_str.clone()],
        Some(TextFormat::Csv),
        bad_override.clone(),
        Default::default(),
    )
    .err()
    .expect("unknown column override should fail closed");
    assert_eq!(unknown_file_err.code, goose_ir::ErrorCode::InvalidSql);
    assert!(
        unknown_file_err.message.contains("order_id")
            && unknown_file_err.message.contains("order_no")
            && unknown_file_err.message.contains("amount"),
        "{unknown_file_err}"
    );
    let unknown_bytes_err = TextTableSource::open_input_bytes(
        "ids_bytes",
        b"order_no,amount\n02139,10.25\n".as_slice().into(),
        Some(TextFormat::Csv),
        bad_override.clone(),
    )
    .err()
    .expect("unknown column override on bytes should fail closed");
    assert_eq!(unknown_bytes_err.code, goose_ir::ErrorCode::InvalidSql);
    assert!(
        unknown_bytes_err.message.contains("order_id"),
        "{unknown_bytes_err}"
    );

    let mut no_header_bad = TextScanOptions {
        has_header: Some(false),
        ..Default::default()
    };
    no_header_bad
        .column_types
        .insert("order_no".into(), DataType::Utf8);
    let no_header_err = TextTableSource::open_locations_with_options(
        "ids_no_header",
        vec![ids_str.clone()],
        Some(TextFormat::Csv),
        no_header_bad,
        Default::default(),
    )
    .err()
    .expect("header=false with non-columnN override should fail closed");
    assert_eq!(no_header_err.code, goose_ir::ErrorCode::InvalidSql);
    assert!(
        no_header_err.message.contains("order_no") && no_header_err.message.contains("column0"),
        "{no_header_err}"
    );

    bad_override.allow_unmatched_column_types = true;
    assert!(
        TextTableSource::open_locations_with_options(
            "ids_hint",
            vec![ids_str],
            Some(TextFormat::Csv),
            bad_override,
            Default::default(),
        )
        .is_ok()
    );

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn csv_inferred_int_rejects_leading_zero_and_plus_beyond_sample_window() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();

    // Repro: schema-less CSV with > 8,192 numeric rows followed by leading-zero zip code.
    let zz_path = dir.join("zz.csv");
    let mut body = String::from("zip\n");
    for n in 10_000..=20_000 {
        body.push_str(&format!("{n}\n"));
    }
    body.push_str("02139\n");
    std::fs::write(&zz_path, &body).unwrap();
    let zz_str = zz_path.to_string_lossy().into_owned();

    let src = TextTableSource::open_locations_with_options(
        "zz",
        vec![zz_str.clone()],
        Some(TextFormat::Csv),
        TextScanOptions::default(),
        Default::default(),
    )
    .unwrap();
    assert_eq!(src.schema().field(0).data_type, DataType::Int64);

    // Both projected and unprojected (e.g. COUNT(*)) scans must fail with file:line + hint.
    for proj in [Some(vec![0]), Some(vec![])] {
        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                proj.as_deref(),
                &[],
                4096,
            ))
            .unwrap();
        let err = morsels
            .iter()
            .try_for_each(|m| src.read_morsel_streaming(m, 4096, 1 << 20, &mut |_| Ok(true)))
            .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
        assert!(
            err.message.contains("zz.csv")
                && err.message.contains("at line 10003")
                && err.message.contains("02139")
                && err.message.contains("types => {'zip': 'VARCHAR'}")
                && err.message.contains("sample_size"),
            "unexpected error for proj={proj:?}: {err}"
        );
    }

    // Explicit BIGINT override (e.g. COPY t (zip BIGINT) FROM ...) preserves compatibility.
    let mut explicit_int = TextScanOptions::default();
    explicit_int
        .column_types
        .insert("zip".into(), DataType::Int64);
    let src_int = TextTableSource::open_locations_with_options(
        "zz_int",
        vec![zz_str.clone()],
        Some(TextFormat::Csv),
        explicit_int,
        Default::default(),
    )
    .unwrap();
    let (morsels, _) = src_int
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 4096))
        .unwrap();
    let mut last_val = None;
    for m in &morsels {
        src_int
            .read_morsel_streaming(m, 4096, 1 << 20, &mut |batch| {
                if batch.num_rows > 0 {
                    last_val = Some(batch.get_row(batch.num_rows - 1)[0].clone());
                }
                Ok(true)
            })
            .unwrap();
    }
    assert_eq!(last_val, Some(goose_ir::ScalarValue::Int64(2139)));

    // Explicit VARCHAR override preserves "02139" verbatim.
    let mut explicit_str = TextScanOptions::default();
    explicit_str
        .column_types
        .insert("zip".into(), DataType::Utf8);
    let src_str = TextTableSource::open_locations_with_options(
        "zz_str",
        vec![zz_str],
        Some(TextFormat::Csv),
        explicit_str,
        Default::default(),
    )
    .unwrap();
    let (morsels, _) = src_str
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 4096))
        .unwrap();
    let mut last_str = None;
    for m in &morsels {
        src_str
            .read_morsel_streaming(m, 4096, 1 << 20, &mut |batch| {
                if batch.num_rows > 0 {
                    last_str = Some(batch.get_row(batch.num_rows - 1)[0].clone());
                }
                Ok(true)
            })
            .unwrap();
    }
    assert_eq!(last_str, Some(goose_ir::ScalarValue::Utf8("02139".into())));

    // Leading '+' and negative leading zero ('-012') outside sample_size also error; bare 0 / -0
    // pass.
    for (bad_val, label) in [("+15551234567", "plus"), ("-012", "neg_zero")] {
        let p = dir.join(format!("{label}.csv"));
        std::fs::write(&p, format!("code\n1\n2\n3\n0\n-0\n{bad_val}\n")).unwrap();
        let opts = TextScanOptions {
            sample_size: 2,
            ..Default::default()
        };
        let s = TextTableSource::open_locations_with_options(
            label,
            vec![p.to_string_lossy().into_owned()],
            Some(TextFormat::Csv),
            opts,
            Default::default(),
        )
        .unwrap();
        assert_eq!(s.schema().field(0).data_type, DataType::Int64);
        let (ms, _) = s
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 64))
            .unwrap();
        let err = s
            .read_morsel_streaming(&ms[0], 64, 1 << 20, &mut |_| Ok(true))
            .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
        assert!(
            err.message.contains("at line 7") && err.message.contains(bad_val),
            "{label}: {err}"
        );
    }

    let zeros_path = dir.join("bare_zeros.csv");
    std::fs::write(&zeros_path, "n\n1\n2\n0\n-0\n").unwrap();
    let zeros_src = TextTableSource::open_locations_with_options(
        "zeros",
        vec![zeros_path.to_string_lossy().into_owned()],
        Some(TextFormat::Csv),
        TextScanOptions {
            sample_size: 2,
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    let (ms, _) = zeros_src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 64))
        .unwrap();
    let mut vals = Vec::new();
    zeros_src
        .read_morsel_streaming(&ms[0], 64, 1 << 20, &mut |batch| {
            for row in 0..batch.num_rows {
                vals.push(batch.get_row(row)[0].clone());
            }
            Ok(true)
        })
        .unwrap();
    assert_eq!(
        vals,
        vec![
            goose_ir::ScalarValue::Int64(1),
            goose_ir::ScalarValue::Int64(2),
            goose_ir::ScalarValue::Int64(0),
            goose_ir::ScalarValue::Int64(0),
        ]
    );
}

#[test]
fn csv_timestamp_accepts_hour_minute_without_seconds() {
    use goose_io::test_utils::text_source::infer::parse_iso_timestamp_micros;

    let expected = parse_iso_timestamp_micros("2024-01-02 03:04:00").unwrap();
    assert_eq!(
        parse_iso_timestamp_micros("2024-01-02 03:04"),
        Some(expected)
    );
    assert_eq!(
        parse_iso_timestamp_micros("2024-01-02T03:04Z"),
        Some(expected)
    );
    assert_eq!(
        parse_iso_timestamp_micros("2024-01-02 11:04+08:00"),
        Some(expected)
    );
    // Date-only values must stay Date32 during inference.
    assert_eq!(parse_iso_timestamp_micros("2024-01-02"), None);

    let raw = b"ts,tstz\n2024-01-02 03:04,2024-01-02 11:04+08:00\n2024-01-02T03:04:00,2024-01-02T03:04Z\n";
    let inferred = TextTableSource::open_input_bytes(
        "ts_csv",
        raw.as_slice().into(),
        Some(TextFormat::Csv),
        TextScanOptions::default(),
    )
    .unwrap();
    assert_eq!(
        inferred.schema().field(0).data_type,
        DataType::TimestampMicros
    );
    assert_eq!(
        inferred.schema().field(1).data_type,
        DataType::TimestampMicros
    );
    let (ms, _) = inferred
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 64))
        .unwrap();
    let mut rows = Vec::new();
    inferred
        .read_morsel_streaming(&ms[0], 64, 1 << 20, &mut |batch| {
            for row in 0..batch.num_rows {
                rows.push(batch.get_row(row));
            }
            Ok(true)
        })
        .unwrap();
    let exp = goose_ir::ScalarValue::TimestampMicros(expected);
    assert_eq!(
        rows,
        vec![vec![exp.clone(), exp.clone()], vec![exp.clone(), exp]]
    );
}

#[test]
fn jsonl_schema_inference_preserves_first_seen_key_order_across_records_chunks_and_duplicates() {
    use std::io::Write;

    let dir = tempfile::tempdir().unwrap();

    // 1. Single-file NDJSON, top-level JSON array, compressed `.jsonl.gz`, and positional type
    //    overrides preserve natural first-seen key order (`cust_id, c_name, segment, balance`)
    //    rather than alphabetical `BTreeMap` order.
    let obj0 = r#"{"cust_id":101,"c_name":"Alice","segment":"GOLD","balance":500.0}"#;
    let obj1 = r#"{"segment":"SILVER","cust_id":102,"balance":125,"c_name":"Bob","vip":true}"#;
    let ndjson = format!("\u{feff}{obj0}\n{obj1}\n");
    let json_array = format!("[{obj0},\n{obj1}]");
    let ndjson_path = dir.path().join("customers.jsonl");
    let array_path = dir.path().join("customers.json");
    let gz_path = dir.path().join("customers.jsonl.gz");
    std::fs::write(&ndjson_path, &ndjson).unwrap();
    std::fs::write(&array_path, &json_array).unwrap();
    {
        let mut enc = flate2::write::GzEncoder::new(
            std::fs::File::create(&gz_path).unwrap(),
            flate2::Compression::fast(),
        );
        enc.write_all(ndjson.as_bytes()).unwrap();
        enc.finish().unwrap();
    }

    let expected_cols = vec![
        ("cust_id", DataType::Int64),
        ("c_name", DataType::Utf8),
        ("segment", DataType::Utf8),
        ("balance", DataType::Float64),
        ("vip", DataType::Boolean),
    ];
    for src in [
        TextTableSource::open_paths("ndjson", vec![ndjson_path.clone()]).unwrap(),
        TextTableSource::open_paths("array", vec![array_path]).unwrap(),
        TextTableSource::open_paths("gz", vec![gz_path]).unwrap(),
        TextTableSource::open_input_bytes(
            "stdin",
            ndjson.as_bytes().into(),
            Some(TextFormat::Jsonl),
            TextScanOptions::default(),
        )
        .unwrap(),
    ] {
        let cols: Vec<(&str, DataType)> = src
            .schema()
            .fields
            .iter()
            .map(|f| (f.name.as_str(), f.data_type.clone()))
            .collect();
        assert_eq!(cols, expected_cols);
    }

    // Positional column type override index 3 targets `balance` (first-seen position 3), not
    // `segment`.
    let pos_opts = TextScanOptions {
        positional_column_types: vec![
            DataType::Int64,
            DataType::Utf8,
            DataType::Utf8,
            DataType::Decimal(12, 2),
        ],
        ..Default::default()
    };
    let overridden = TextTableSource::open_input_bytes(
        "pos_override",
        format!("{obj0}\n").into_bytes().into(),
        Some(TextFormat::Jsonl),
        pos_opts,
    )
    .unwrap();
    assert_eq!(overridden.schema().field(3).name, "balance");
    assert_eq!(
        overridden.schema().field(3).data_type,
        DataType::Decimal(12, 2)
    );

    // 2. Multi-file / multi-chunk merging + parallel multi-stripe scan: chunk 0 keys in appearance
    //    order, then new keys first seen in chunk 1 in appearance order, then chunk 2.
    let chunk_dir = dir.path().join("chunks");
    std::fs::create_dir_all(&chunk_dir).unwrap();
    let c0 = chunk_dir.join("part-00.jsonl");
    let c1 = chunk_dir.join("part-01.jsonl");
    let c2 = chunk_dir.join("part-02.jsonl");
    std::fs::write(
        &c0,
        "{\"d\":10,\"b\":\"x0\"}\n{\"b\":\"x1\",\"d\":20,\"f\":1.5}\n",
    )
    .unwrap();
    std::fs::write(&c1, "{\"b\":\"y0\",\"c\":true,\"a\":99}\n").unwrap();
    std::fs::write(&c2, "{\"e\":\"2026-01-02\",\"a\":100}\n").unwrap();

    let multi = TextTableSource::open_paths("chunks", vec![c0, c1, c2])
        .unwrap()
        .with_stripe_bytes(18);
    let multi_names: Vec<&str> = multi
        .schema()
        .fields
        .iter()
        .map(|f| f.name.as_str())
        .collect();
    assert_eq!(multi_names, vec!["d", "b", "f", "c", "a", "e"]);
    let (morsels, _) = multi
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 64))
        .unwrap();
    assert!(morsels.len() >= 3);
    let mut rows: Vec<Vec<ScalarValue>> = morsels
        .iter()
        .flat_map(|m| multi.read_morsel(m, 64).unwrap())
        .flat_map(|b| (0..b.num_rows).map(move |r| b.get_row(r)))
        .collect();
    assert_eq!(rows.len(), 4);
    rows.sort_by_key(|r| format!("{:?}", r[1]));
    // First sorted row has b = NULL (from part-02: {"e": "2026-01-02", "a": 100}).
    assert_eq!(rows[0][4], ScalarValue::Int64(100));

    // 3. Wide JSON object (> 16 keys, crossing the in-object HashMap threshold) & duplicate keys
    //    within a single JSON object.
    let wide_keys: Vec<String> = (0..24).rev().map(|i| format!("col_{i:02}")).collect();
    let wide_line = format!(
        "{{{}}}\n",
        wide_keys
            .iter()
            .enumerate()
            .map(|(i, k)| format!("\"{k}\":{i}"))
            .collect::<Vec<_>>()
            .join(",")
    );
    let wide_src = TextTableSource::open_input_bytes(
        "wide",
        wide_line.into_bytes().into(),
        Some(TextFormat::Jsonl),
        TextScanOptions::default(),
    )
    .unwrap();
    let inferred_wide: Vec<String> = wide_src
        .schema()
        .fields
        .iter()
        .map(|f| f.name.clone())
        .collect();
    assert_eq!(inferred_wide, wide_keys);

    let dup_src = TextTableSource::open_input_bytes(
        "dup",
        b"{\"z\":1,\"a\":\"ok\",\"z\":2.5}\n{\"a\":\"only\"}\n"
            .as_slice()
            .into(),
        Some(TextFormat::Jsonl),
        TextScanOptions::default(),
    )
    .unwrap();
    assert_eq!(
        dup_src
            .schema()
            .fields
            .iter()
            .map(|f| (f.name.as_str(), f.data_type.clone(), f.nullable))
            .collect::<Vec<_>>(),
        vec![("z", DataType::Float64, true), ("a", DataType::Utf8, true),]
    );

    assert!(
        TextTableSource::open_input_bytes(
            "bad_dup",
            b"{\"z\":1e999,\"z\":2}\n".as_slice().into(),
            Some(TextFormat::Jsonl),
            TextScanOptions::default(),
        )
        .is_err()
    );
}
