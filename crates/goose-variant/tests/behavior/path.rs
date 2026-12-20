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

use goose_variant::PathSegment;
use goose_variant::VariantPath;

#[test]
fn strict_paths_accept_double_quoted_and_mixed_literal_keys() {
    let path = VariantPath::parse_strict_json_path(
        r#"$["a.b"]["a\"b"][0]['single']["it's"]["\uD83D\uDE80"]"#,
    )
    .unwrap();
    assert_eq!(
        path.segments(),
        &[
            PathSegment::Field("a.b".into()),
            PathSegment::Field("a\"b".into()),
            PathSegment::Index(0),
            PathSegment::Field("single".into()),
            PathSegment::Field("it's".into()),
            PathSegment::Field("🚀".into()),
        ],
    );
    for invalid in [
        r#"$["x']"#,
        r#"$["bad\q"]"#,
        r#"$["bad\uD800"]"#,
        r#"$["x" ]"#,
    ] {
        assert!(
            VariantPath::parse_strict_json_path(invalid).is_err(),
            "{invalid}"
        );
    }
}

#[test]
fn strict_path_rejects_ambiguous_segments_and_decodes_quoted_keys() {
    let parsed =
        VariantPath::parse_strict_json_path(r"$['a.b']['it\'s \\'][12].緑['\uD83D\uDE80']")
            .unwrap();
    assert_eq!(
        parsed.segments(),
        &[
            PathSegment::Field("a.b".into()),
            PathSegment::Field("it's \\".into()),
            PathSegment::Index(12),
            PathSegment::Field("緑".into()),
            PathSegment::Field("🚀".into()),
        ]
    );
    for invalid in [
        "a.b",
        "$a",
        "$.",
        "$..x",
        "$.[0]",
        "$.*",
        "$[ * ]",
        "$[-1]",
        "$[+1]",
        "$[0]at",
        "$[9223372036854775808]",
        "$['bad\\q']",
        "$['bad\\uD800']",
        "$.a-b",
        "$.has space",
        " $",
    ] {
        assert!(
            VariantPath::parse_strict_json_path(invalid).is_err(),
            "{invalid}"
        );
    }
}

#[test]
fn lenient_quoted_keys_decode_json_escapes() {
    let field = |text: &str| PathSegment::Field(text.into());
    for (input, key) in [
        (r#"$["\u00e9"]"#, "\u{e9}"),
        (r#"$['a\nb']"#, "a\nb"),
        (r#"$["\b\f\r\t"]"#, "\x08\x0c\r\t"),
        (r#"$["\uD83E\uDD80"]"#, "\u{1f980}"),
        (r#"$["a\"b"]"#, "a\"b"),
        (r#"$['it\'s']"#, "it's"),
        (r#"$["\\\/"]"#, "\\/"),
        (r#"$['a\.b']"#, "a.b"),
    ] {
        assert_eq!(
            VariantPath::parse(input).unwrap().segments(),
            &[field(key)],
            "{input}"
        );
    }
    for invalid in [
        r#"$["\uD800"]"#,
        r#"$["\uDC00"]"#,
        r#"$["\u12"]"#,
        r#"$["\uZZZZ"]"#,
    ] {
        assert!(VariantPath::parse(invalid).is_err(), "{invalid}");
    }
}

#[test]
fn lenient_paths_require_a_separator_after_a_bracket() {
    for invalid in ["$['a']b", "$[0]a", "a[0]b", r#"$["a"]x.y"#] {
        assert!(VariantPath::parse(invalid).is_err(), "{invalid}");
    }
    assert_eq!(
        VariantPath::parse("a[0]['b'].c").unwrap().segments(),
        &[
            PathSegment::Field("a".into()),
            PathSegment::Index(0),
            PathSegment::Field("b".into()),
            PathSegment::Field("c".into()),
        ]
    );
}

#[test]
fn double_quoted_dot_segments_match_bracket_semantics() {
    for (dot_path, bracket_path, expected) in [
        (
            r#"$."a.b""#,
            r#"$["a.b"]"#,
            vec![PathSegment::Field("a.b".into())],
        ),
        (
            r#"$.x."a.b".c"#,
            r#"$.x["a.b"].c"#,
            vec![
                PathSegment::Field("x".into()),
                PathSegment::Field("a.b".into()),
                PathSegment::Field("c".into()),
            ],
        ),
        (
            r#"$."a\"b"."c\\d"[0]"#,
            r#"$["a\"b"]["c\\d"][0]"#,
            vec![
                PathSegment::Field("a\"b".into()),
                PathSegment::Field("c\\d".into()),
                PathSegment::Index(0),
            ],
        ),
        (
            r#"$."""#,
            r#"$[""]"#,
            vec![PathSegment::Field(String::new())],
        ),
    ] {
        let lenient_dot = VariantPath::parse(dot_path).unwrap();
        let lenient_bracket = VariantPath::parse(bracket_path).unwrap();
        assert_eq!(lenient_dot.segments(), expected.as_slice(), "{dot_path}");
        assert_eq!(lenient_dot, lenient_bracket, "{dot_path}");

        let strict_dot = VariantPath::parse_strict_json_path(dot_path).unwrap();
        let strict_bracket = VariantPath::parse_strict_json_path(bracket_path).unwrap();
        assert_eq!(
            strict_dot.segments(),
            expected.as_slice(),
            "strict {dot_path}"
        );
        assert_eq!(strict_dot, strict_bracket, "strict {dot_path}");
    }

    for invalid in [
        r#"$."unterminated"#,
        r#"$."a.b"c"#,
        r#"$."a\"#,
        r#"$."\uD800""#,
    ] {
        assert!(VariantPath::parse(invalid).is_err(), "{invalid}");
        assert!(
            VariantPath::parse_strict_json_path(invalid).is_err(),
            "strict {invalid}"
        );
    }
}
