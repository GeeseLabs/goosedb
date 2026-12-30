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

use goose_ir::RelationRef;

#[test]
fn relation_ref_preserves_plain_names_and_round_trips_quoted_segments() {
    let cases: &[(&[&str], &str)] = &[
        (&["orders"], "orders"),
        (&["wh", "default", "orders"], "wh.default.orders"),
        (
            &["wh", "nested1", "nested2", "nested_tbl"],
            "wh.nested1.nested2.nested_tbl",
        ),
        (&["wh", "default", "odd.tbl"], r#"wh.default."odd.tbl""#),
        (&["wh", "a.b", "t1"], r#"wh."a.b".t1"#),
        (&["literal.dot"], r#""literal.dot""#),
        (&["wh", "a\"b", "odd.tbl"], r#"wh."a""b"."odd.tbl""#),
        (&["lake", "a B", "UpperIce"], "lake.a B.UpperIce"),
        (&["system", "catalogs"], "system.catalogs"),
        (&["wh", "日本語.表", "🚀"], r#"wh."日本語.表".🚀"#),
    ];

    for &(parts, expected) in cases {
        let formatted = RelationRef::format_parts(parts.iter().copied());
        assert_eq!(formatted, expected);
        let rel = RelationRef::from_parts(parts.iter().copied());
        assert_eq!(rel.to_string(), expected);
        assert_eq!(rel.len(), parts.len());
        assert!(!rel.is_empty());

        let parsed = RelationRef::parse(&formatted).expect("canonical form must parse");
        assert_eq!(parsed, rel);
        assert_eq!(parsed.parts(), parts);
    }
}

#[test]
fn relation_ref_parses_explicitly_quoted_plain_segments() {
    let parsed = RelationRef::parse(r#""wh"."nested1.nested2"."nested_tbl""#).unwrap();
    assert_eq!(parsed.parts(), &["wh", "nested1.nested2", "nested_tbl"]);

    let quoted_builtin = RelationRef::parse(r#""system"."catalogs""#).unwrap();
    assert_eq!(quoted_builtin.parts(), &["system", "catalogs"]);
}

#[test]
fn relation_ref_rejects_paths_uris_and_malformed_inputs() {
    for invalid in [
        "",
        ".",
        "..",
        ".wh",
        "wh.",
        "wh..tbl",
        r#"wh."unterminated"#,
        r#"wh."a"b"#,
        r#"wh.a"b"#,
        "/tmp/data.parquet",
        r"C:\data\file.parquet",
        "s3://bucket/table",
        "goose_scan://parquet?uri=file:///tmp/x.parquet",
        "wh\0tbl",
    ] {
        assert_eq!(
            RelationRef::parse(invalid),
            None,
            "expected invalid relation ref for {invalid:?}"
        );
    }
}
