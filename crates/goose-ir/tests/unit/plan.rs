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

mod sink_format_tests {
    use goose_ir::*;

    #[test]
    fn sink_format_parses_builtins_and_canonical_custom_names() {
        for (input, builtin) in [
            (" Parquet ", SinkFormat::Parquet),
            ("ICEBERG", SinkFormat::Iceberg),
            ("CSV", SinkFormat::Csv),
            ("jsonl", SinkFormat::Jsonl),
            ("ndjson", SinkFormat::Jsonl),
            ("JSON", SinkFormat::Jsonl),
            ("goose", SinkFormat::Goose),
            ("memory", SinkFormat::Memory),
        ] {
            assert_eq!(SinkFormat::from_str_or_custom(input).unwrap(), builtin);
            assert_eq!(builtin.custom_driver(), None);
        }
        for (input, canonical) in [(" Ab_1-c ", "ab_1-c"), ("7", "7")] {
            let custom = SinkFormat::from_str_or_custom(input).unwrap();
            assert_eq!(custom.custom_driver(), Some(canonical));
            assert_eq!(custom.as_str(), canonical);
            assert!(SinkFormat::from_str_name(input).is_err());
        }
        let boundary = "x".repeat(64);
        assert_eq!(
            SinkFormat::from_str_or_custom(&boundary).unwrap().as_str(),
            boundary
        );
        for invalid in [
            "",
            "a b",
            "a/b",
            "a.b",
            "á",
            "tsv",
            "RANGE",
            "generate_series",
            &"x".repeat(65),
        ] {
            assert!(
                SinkFormat::from_str_or_custom(invalid).is_err(),
                "{invalid:?}"
            );
        }
    }
}

mod sink_options_tests {
    use std::collections::BTreeMap;

    use goose_ir::SinkOptions;
    use goose_ir::WriteOriginWire;

    fn round_trip(options: &SinkOptions) -> SinkOptions {
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(options).unwrap();
        rkyv::from_bytes::<SinkOptions, rkyv::rancor::Error>(&bytes).unwrap()
    }

    #[test]
    fn write_origin_and_table_properties_cross_the_wire() {
        let defaults = SinkOptions::default();
        assert!(defaults.write_origin.is_adhoc());
        assert!(defaults.table_properties.is_empty());
        assert_eq!(round_trip(&defaults), defaults);

        for origin in [
            WriteOriginWire::Managed("postberg".into()),
            WriteOriginWire::Override,
        ] {
            let mut options = SinkOptions::new()
                .with_write_origin(origin.clone())
                .with_table_property("goose.managed_by", "team")
                .with_table_properties(BTreeMap::from([("owner".to_owned(), "ops".to_owned())]))
                .with_expected_version(goose_ir::CommitPrecondition::RequireVersion(7))
                .with_commit_property("watermark", "42")
                .with_idempotency_key("idem-7");
            options.table_properties.insert("retired".into(), None);
            options.sort_order.push(goose_ir::SinkSortField {
                name: "id".into(),
                asc: false,
                nulls_first: true,
            });
            let decoded = round_trip(&options);
            assert_eq!(decoded.sort_order, options.sort_order);
            assert_eq!(decoded.write_origin, origin);
            assert_eq!(
                decoded.expected_version,
                goose_ir::CommitPrecondition::RequireVersion(7)
            );
            assert_eq!(decoded.idempotency_key(), Some("idem-7"));
            assert_eq!(
                decoded
                    .commit_properties
                    .get("watermark")
                    .map(String::as_str),
                Some("42")
            );

            assert_eq!(
                decoded.table_properties,
                BTreeMap::from([
                    ("goose.managed_by".to_owned(), Some("team".to_owned())),
                    ("owner".to_owned(), Some("ops".to_owned())),
                    ("retired".to_owned(), None),
                ])
            );
            assert_eq!(decoded, options);
        }
    }

    #[test]
    fn write_origin_labels_name_the_writer() {
        assert_eq!(WriteOriginWire::Adhoc.label(), "adhoc");
        assert_eq!(
            WriteOriginWire::Managed("gooseflow".into()).label(),
            "gooseflow"
        );
        assert_eq!(WriteOriginWire::Override.label(), "override");
        assert!(!WriteOriginWire::Override.is_adhoc());
    }

    #[test]
    fn typed_csv_and_iceberg_format_options_round_trip_and_reserve_format_options_for_custom() {
        use goose_ir::CsvSinkOptions;
        use goose_ir::IcebergDataFormat;
        use goose_ir::SinkFormat;

        let csv_opts = CsvSinkOptions {
            delimiter: b'|',
            header: false,
            quote: b'\'',
        };
        let options = SinkOptions::new()
            .with_csv_options(csv_opts)
            .with_iceberg_data_format(IcebergDataFormat::Goose);
        assert!(options.format_options.is_empty());
        let decoded = round_trip(&options);
        assert_eq!(decoded.csv, csv_opts);
        assert_eq!(decoded.iceberg_data_format, Some(IcebergDataFormat::Goose));
        assert_eq!(decoded, options);

        let csv_only = SinkOptions::new().with_csv_options(csv_opts);
        csv_only.validate_format_options(&SinkFormat::Csv).unwrap();
        assert!(
            csv_only
                .validate_format_options(&SinkFormat::Parquet)
                .is_err()
        );

        let ice_only = SinkOptions::new().with_iceberg_data_format(IcebergDataFormat::Goose);
        ice_only
            .validate_format_options(&SinkFormat::Iceberg)
            .unwrap();
        assert!(
            ice_only
                .validate_format_options(&SinkFormat::Parquet)
                .is_err()
        );

        let mut string_bag = SinkOptions::new();
        string_bag
            .format_options
            .insert("tag".into(), "value".into());
        for builtin in [
            SinkFormat::Parquet,
            SinkFormat::Iceberg,
            SinkFormat::Csv,
            SinkFormat::Jsonl,
            SinkFormat::Goose,
            SinkFormat::Memory,
        ] {
            assert!(
                string_bag.validate_format_options(&builtin).is_err(),
                "{builtin:?} must reject raw format_options"
            );
        }
        string_bag
            .validate_format_options(&SinkFormat::from_str_or_custom("bcol").unwrap())
            .unwrap();
    }
}
